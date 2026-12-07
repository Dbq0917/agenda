/**
 * Lock ownership fencing suite.
 *
 * Verifies the distributed-lock safety contract across every JobRepository
 * implementation:
 * - every claim mints a fresh `lockOwner` token;
 * - a stale executor's token-guarded writes/releases match zero rows and
 *   cannot overwrite the new owner's state or lock;
 * - the legitimate owner can renew (touch/progress), finish (success/failure)
 *   and release normally;
 * - a stopping worker's owner-checked unlock never clears a lock taken over
 *   by another executor;
 * - the shared database connection keeps serving after a fenced-off write.
 *
 * The suite is mounted by `fullAgendaTestSuite` next to `repositoryTestSuite`,
 * so it runs against MongoDB, PostgreSQL and Redis.
 */

import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import type { JobParameters, JobRepository } from '../../src/index.js';
import type { RepositoryTestConfig } from './repository-test-suite.js';

const LOCK_LOST_CODE = 'AGENDA_JOB_LOCK_LOST';

export function lockOwnershipTestSuite(config: RepositoryTestConfig): void {
	describe(`${config.name} - lock ownership fencing`, () => {
		let repo: JobRepository;

		const clearJobs = async () => {
			if (config.clearJobs) {
				await config.clearJobs(repo);
			} else {
				const names = await repo.getDistinctJobNames();
				if (names.length > 0) {
					await repo.removeJobs({ names });
				}
			}
		};

		beforeEach(async () => {
			repo = await config.createRepository();
			await clearJobs();
		});

		afterEach(async () => {
			await clearJobs();
			await config.cleanupRepository(repo);
		});

		const createDueJob = async (name: string): Promise<JobParameters> =>
			repo.saveJob(
				{
					name,
					priority: 0,
					nextRunAt: new Date(Date.now() - 1000),
					type: 'normal',
					data: { batch: 1 }
				},
				undefined
			);

		/**
		 * Claim a job as worker A, then simulate A's lease expiring and worker B
		 * atomically claiming the same job. Returns both claims.
		 */
		const claimWithTakeover = async (
			name: string,
			saved: JobParameters
		): Promise<{ claimA: JobParameters; claimB: JobParameters }> => {
			const now = new Date();
			const nextScanAt = new Date(now.getTime() + 5000);
			const expiredDeadline = new Date(now.getTime() - 10 * 60 * 1000);

			const claimA = await repo.getNextJobToRun(name, nextScanAt, expiredDeadline, now, undefined);
			expect(claimA).toBeDefined();
			expect(claimA!._id?.toString()).toBe(saved._id!.toString());
			expect(claimA!.lockOwner).toBeTypeOf('string');
			expect(claimA!.lockOwner!.length).toBeGreaterThan(0);

			// Eleven minutes later A's lock is past the lifetime cutoff, so B's
			// atomic find-and-lock re-claims the document and mints a new token.
			const later = new Date(now.getTime() + 11 * 60 * 1000);
			const takeoverDeadline = new Date(later.getTime() - 10 * 60 * 1000);
			const claimB = await repo.getNextJobToRun(
				name,
				new Date(later.getTime() + 5000),
				takeoverDeadline,
				later,
				undefined
			);
			expect(claimB).toBeDefined();
			expect(claimB!._id?.toString()).toBe(saved._id!.toString());
			expect(claimB!.lockOwner).toBeTypeOf('string');
			expect(claimB!.lockOwner).not.toBe(claimA!.lockOwner);

			return { claimA: claimA!, claimB: claimB! };
		};

		it('mints a fresh owner token on every claim and persists the current one', async () => {
			const saved = await createDueJob('fence-token');
			const { claimA, claimB } = await claimWithTakeover('fence-token', saved);
			expect(claimA.lockOwner).not.toBe(claimB.lockOwner);

			const stored = await repo.getJobById(saved._id!.toString());
			expect(stored!.lockOwner).toBe(claimB.lockOwner);
		});

		it('rejects a stale owner state write without mutating the new owner state', async () => {
			const saved = await createDueJob('fence-stale-write');
			const { claimA, claimB } = await claimWithTakeover('fence-stale-write', saved);
			const jobId = saved._id!.toString();

			// A recovers and writes its whole terminal state back (success path).
			await expect(
				repo.saveJobState(
					{
						...claimA,
						lockedAt: undefined,
						progress: 99,
						lastFinishedAt: new Date(),
						failCount: 0,
						failReason: undefined,
						failedAt: undefined
					},
					undefined
				)
			).rejects.toMatchObject({ code: LOCK_LOST_CODE });

			// A's late progress/heartbeat write is fenced off too.
			await expect(
				repo.saveJobState({ ...claimA, lockedAt: new Date(), progress: 50 }, undefined)
			).rejects.toMatchObject({ code: LOCK_LOST_CODE });

			const afterStaleWrites = await repo.getJobById(jobId);
			// B's ownership and lock are untouched.
			expect(afterStaleWrites!.lockOwner).toBe(claimB.lockOwner);
			expect(afterStaleWrites!.lockedAt).toBeDefined();
			// None of A's payload landed.
			expect(afterStaleWrites!.progress == null).toBe(true);
			expect(afterStaleWrites!.lastFinishedAt == null).toBe(true);
			expect(afterStaleWrites!.failCount == null || afterStaleWrites!.failCount === 0).toBe(true);
			expect(afterStaleWrites!.failReason == null).toBe(true);
			expect(afterStaleWrites!.failedAt == null).toBe(true);
		});

		it('allows the current owner to renew the lock and finish normally', async () => {
			const saved = await createDueJob('fence-live-owner');
			const { claimB } = await claimWithTakeover('fence-live-owner', saved);
			const jobId = saved._id!.toString();

			// Legitimate heartbeat/progress renewal with B's token.
			await repo.saveJobState({ ...claimB, lockedAt: new Date(), progress: 42 }, undefined);
			const renewed = await repo.getJobById(jobId);
			expect(renewed!.progress).toBe(42);
			expect(renewed!.lockOwner).toBe(claimB.lockOwner);
			expect(renewed!.lockedAt).toBeDefined();

			// Normal terminal completion releases the lock and the token.
			await repo.saveJobState(
				{ ...claimB, lockedAt: undefined, lastFinishedAt: new Date() },
				undefined
			);
			const finished = await repo.getJobById(jobId);
			expect(finished!.lockedAt == null).toBe(true);
			expect(finished!.lockOwner == null).toBe(true);
			expect(finished!.lastFinishedAt).toBeDefined();
		});

		it('allows the current owner to record failure into the dead-letter state', async () => {
			const saved = await createDueJob('fence-dead-letter');
			const { claimB } = await claimWithTakeover('fence-dead-letter', saved);
			const jobId = saved._id!.toString();

			await repo.saveJobState(
				{
					...claimB,
					lockedAt: undefined,
					lastFinishedAt: new Date(),
					failedAt: new Date(),
					failCount: 1,
					failReason: 'batch items 7-12 failed'
				},
				undefined
			);

			const failed = await repo.getJobById(jobId);
			expect(failed!.lockedAt == null).toBe(true);
			expect(failed!.lockOwner == null).toBe(true);
			expect(failed!.failCount).toBe(1);
			expect(failed!.failReason).toBe('batch items 7-12 failed');
			expect(failed!.failedAt).toBeDefined();
		});

		it('does not let a stopping worker release a lock taken over by another worker', async () => {
			const saved = await createDueJob('fence-stop-release');
			const { claimA, claimB } = await claimWithTakeover('fence-stop-release', saved);
			const jobId = saved._id!.toString();

			// Worker A shuts down and releases the jobs it prefetched, but its
			// token is stale: both bulk owner-checked unlock and the single
			// job unlock must be no-ops.
			await repo.unlockJobs([saved._id!], {
				owners: new Map([[jobId, claimA.lockOwner!]])
			});
			await repo.unlockJob(claimA);

			let state = await repo.getJobById(jobId);
			expect(state!.lockedAt).toBeDefined();
			expect(state!.lockOwner).toBe(claimB.lockOwner);

			// The new owner releasing with its own token works.
			await repo.unlockJobs([saved._id!], {
				owners: new Map([[jobId, claimB.lockOwner!]])
			});
			state = await repo.getJobById(jobId);
			expect(state!.lockedAt == null).toBe(true);
			expect(state!.lockOwner == null).toBe(true);
		});

		it('keeps serving the current owner and new claims after a fenced-off write', async () => {
			const saved = await createDueJob('fence-connection-alive');
			const { claimA, claimB } = await claimWithTakeover('fence-connection-alive', saved);

			await expect(
				repo.saveJobState({ ...claimA, progress: 1, lockedAt: new Date() }, undefined)
			).rejects.toMatchObject({ code: LOCK_LOST_CODE });

			// The shared client/connection still serves the legitimate owner.
			await repo.saveJobState({ ...claimB, progress: 7, lockedAt: new Date() }, undefined);
			const after = await repo.getJobById(saved._id!.toString());
			expect(after!.progress).toBe(7);
			expect(after!.lockOwner).toBe(claimB.lockOwner);

			// And a brand-new job can still be saved and claimed.
			const next = await createDueJob('fence-connection-alive-next');
			const claim = await repo.getNextJobToRun(
				'fence-connection-alive-next',
				new Date(Date.now() + 5000),
				new Date(Date.now() - 600000),
				new Date(),
				undefined
			);
			expect(claim!._id?.toString()).toBe(next._id!.toString());
			expect(claim!.lockOwner).toBeTypeOf('string');
		});
	});
}
