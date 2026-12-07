import { describe, it, expect } from 'vitest';
import { randomUUID } from 'node:crypto';
import { Agenda, Job, JobLockLostError, computeJobState } from '../src/index.js';
import type {
	AgendaBackend,
	JobRepository,
	JobParameters,
	RemoveJobsOptions,
	JobsQueryOptions,
	JobsResult,
	JobsOverview,
	UnlockJobsOptions
} from '../src/index.js';

const delay = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms));

function deferred<T = void>() {
	let resolve!: (value: T | PromiseLike<T>) => void;
	let reject!: (reason?: unknown) => void;
	const promise = new Promise<T>((res, rej) => {
		resolve = res;
		reject = rej;
	});
	return { promise, resolve, reject };
}

/**
 * In-memory repository that implements the same owner-token fencing contract
 * as the real backends: every claim mints a `lockOwner`; state writes and
 * releases carrying a stale token affect nothing and throw JobLockLostError.
 */
class FencingInMemoryRepository implements JobRepository {
	private store = new Map<string, JobParameters>();

	readonly unlockCalls: Array<{ ids: string[]; owners?: Map<string, string> }> = [];
	readonly removeCalls: RemoveJobsOptions[] = [];

	async connect(): Promise<void> {}

	async queryJobs(options: JobsQueryOptions = {}): Promise<JobsResult> {
		let jobs = [...this.store.values()].map(job => ({ ...job }));
		if (options.id) {
			jobs = jobs.filter(job => job._id?.toString() === options.id?.toString());
		}
		if (options.name) {
			jobs = jobs.filter(job => job.name === options.name);
		}
		if (options.state) {
			jobs = jobs.filter(job => computeJobState(job) === options.state);
		}
		return { jobs: jobs as JobsResult['jobs'], total: jobs.length };
	}

	async getJobsOverview(): Promise<JobsOverview[]> {
		const byName = new Map<string, JobsOverview>();
		for (const job of this.store.values()) {
			const state = computeJobState(job);
			let overview = byName.get(job.name);
			if (!overview) {
				overview = {
					name: job.name,
					total: 0,
					running: 0,
					scheduled: 0,
					queued: 0,
					completed: 0,
					failed: 0,
					repeating: 0,
					paused: 0
				};
				byName.set(job.name, overview);
			}
			overview.total += 1;
			if (job.disabled === true) {
				overview.paused += 1;
			} else {
				overview[state] += 1;
			}
		}
		return [...byName.values()];
	}

	async getDistinctJobNames(): Promise<string[]> {
		return [...new Set([...this.store.values()].map(job => job.name))];
	}

	async getJobById(id: string): Promise<JobParameters | null> {
		const job = this.store.get(id);
		return job ? { ...job } : null;
	}

	async getQueueSize(): Promise<number> {
		const now = new Date();
		return [...this.store.values()].filter(job => job.nextRunAt && job.nextRunAt <= now).length;
	}

	async removeJobs(options: RemoveJobsOptions): Promise<number> {
		this.removeCalls.push(options);
		let removed = 0;
		for (const [key, job] of [...this.store.entries()]) {
			const matchesId = options.id !== undefined && job._id?.toString() === String(options.id);
			const matchesIds =
				options.ids !== undefined && options.ids.some(id => job._id?.toString() === id.toString());
			const matchesName = options.name !== undefined && job.name === options.name;
			if (matchesId || matchesIds || matchesName) {
				this.store.delete(key);
				removed += 1;
			}
		}
		return removed;
	}

	async saveJob<DATA = unknown>(job: JobParameters<DATA>): Promise<JobParameters<DATA>> {
		const copy = { ...job } as JobParameters<DATA>;
		if (!copy._id) {
			copy._id = randomUUID() as never;
		}
		this.store.set(copy._id.toString(), copy as JobParameters);
		return { ...copy };
	}

	private applyState(existing: JobParameters, job: JobParameters): void {
		existing.lockedAt = job.lockedAt ? new Date(job.lockedAt) : undefined;
		existing.nextRunAt = job.nextRunAt ? new Date(job.nextRunAt) : null;
		existing.lastRunAt = job.lastRunAt ? new Date(job.lastRunAt) : undefined;
		existing.lastFinishedAt = job.lastFinishedAt ? new Date(job.lastFinishedAt) : undefined;
		existing.progress = job.progress ?? undefined;
		existing.failReason = job.failReason ?? undefined;
		existing.failCount = job.failCount ?? undefined;
		existing.failedAt = job.failedAt ? new Date(job.failedAt) : undefined;
		existing.priority = job.priority;
		existing.data = job.data;
		if (!job.lockedAt && job.lockOwner) {
			existing.lockOwner = undefined;
		}
	}

	async saveJobState(job: JobParameters): Promise<void> {
		if (!job._id) {
			return;
		}
		const existing = this.store.get(job._id.toString());
		if (!existing) {
			throw new Error(`job ${job._id} does not exist`);
		}
		if (job.lockOwner && existing.lockOwner !== job.lockOwner) {
			throw new JobLockLostError(job._id.toString(), job.lockOwner);
		}
		this.applyState(existing, job);
	}

	async lockJob(job: JobParameters): Promise<JobParameters | undefined> {
		if (!job._id) {
			return undefined;
		}
		const existing = this.store.get(job._id.toString());
		if (!existing || existing.lockedAt != null || existing.disabled) {
			return undefined;
		}
		existing.lockedAt = new Date();
		existing.lockOwner = randomUUID();
		return { ...existing };
	}

	async unlockJob(job: JobParameters): Promise<void> {
		if (!job._id) {
			return;
		}
		const existing = this.store.get(job._id.toString());
		if (!existing) {
			return;
		}
		if (job.lockOwner && existing.lockOwner !== job.lockOwner) {
			return;
		}
		existing.lockedAt = undefined;
		existing.lockOwner = undefined;
	}

	async unlockJobs(jobIds: ReadonlyArray<string>, options?: UnlockJobsOptions): Promise<void> {
		const owners = options?.owners ? new Map(options.owners) : undefined;
		this.unlockCalls.push({ ids: jobIds.map(id => id.toString()), owners });
		for (const rawId of jobIds) {
			const id = rawId.toString();
			const existing = this.store.get(id);
			if (!existing) {
				continue;
			}
			const token = owners?.get(id);
			if (token && existing.lockOwner !== token) {
				continue;
			}
			existing.lockedAt = undefined;
			existing.lockOwner = undefined;
		}
	}

	async getNextJobToRun(
		name: string,
		nextScanAt: Date,
		lockDeadline: Date,
		now?: Date
	): Promise<JobParameters | undefined> {
		const lockTime = now ?? new Date();
		const candidates = [...this.store.values()].filter(job => {
			if (job.name !== name || job.disabled) {
				return false;
			}
			const freeAndDue =
				job.lockedAt == null && job.nextRunAt != null && job.nextRunAt <= nextScanAt;
			const lockExpired = job.lockedAt != null && job.lockedAt <= lockDeadline;
			return freeAndDue || lockExpired;
		});
		if (candidates.length === 0) {
			return undefined;
		}
		candidates.sort((a, b) => {
			const an = a.nextRunAt ? a.nextRunAt.getTime() : Infinity;
			const bn = b.nextRunAt ? b.nextRunAt.getTime() : Infinity;
			return an !== bn ? an - bn : (b.priority || 0) - (a.priority || 0);
		});
		const chosen = this.store.get(candidates[0]._id!.toString())!;
		chosen.lockedAt = lockTime;
		chosen.lockOwner = randomUUID();
		return { ...chosen };
	}

	async disableJobs(): Promise<number> {
		return 0;
	}

	async enableJobs(): Promise<number> {
		return 0;
	}

	async purgeAllJobs(): Promise<number> {
		const size = this.store.size;
		this.store.clear();
		return size;
	}

	// Test helpers
	seed(job: JobParameters): void {
		this.store.set(job._id!.toString(), { ...job });
	}

	getStored(id: string): JobParameters | undefined {
		const job = this.store.get(id);
		return job ? { ...job } : undefined;
	}

	/** Simulate another worker claiming the currently locked job after TTL expiry. */
	forceTakeover(id: string): string {
		const existing = this.store.get(id)!;
		existing.lockedAt = new Date(Date.now() - 1000);
		existing.lockOwner = randomUUID();
		return existing.lockOwner;
	}

	async waitForLock(id: string, timeoutMs = 5000): Promise<JobParameters> {
		const deadline = Date.now() + timeoutMs;
		while (Date.now() < deadline) {
			const job = this.store.get(id);
			if (job?.lockOwner) {
				return { ...job };
			}
			await delay(10);
		}
		throw new Error(`timed out waiting for job ${id} to be locked`);
	}
}

class FencingBackend implements AgendaBackend {
	readonly name = 'FencingInMemory';
	readonly repository: FencingInMemoryRepository;
	readonly ownsConnection = false;

	constructor(repository: FencingInMemoryRepository) {
		this.repository = repository;
	}

	async connect(): Promise<void> {}

	async disconnect(): Promise<void> {}
}

/** Claim a job as worker A (free and due). */
async function claimAsA(repo: FencingInMemoryRepository, name: string, id: string) {
	const now = new Date();
	const claimA = await repo.getNextJobToRun(
		name,
		new Date(now.getTime() + 5000),
		new Date(now.getTime() - 10 * 60 * 1000),
		now
	);
	expect(claimA).toBeDefined();
	expect(claimA!._id?.toString()).toBe(id);
	expect(claimA!.lockOwner).toBeTypeOf('string');
	return claimA!;
}

/** Simulate A's lease expiring and worker B atomically re-claiming the job. */
async function takeoverAsB(repo: FencingInMemoryRepository, name: string, id: string) {
	const now = new Date();
	const later = new Date(now.getTime() + 11 * 60 * 1000);
	const claimB = await repo.getNextJobToRun(
		name,
		new Date(later.getTime() + 5000),
		new Date(later.getTime() - 10 * 60 * 1000),
		later
	);
	expect(claimB).toBeDefined();
	expect(claimB!._id?.toString()).toBe(id);
	expect(claimB!.lockOwner).toBeTypeOf('string');
	return claimB!;
}

function seedBatchJob(repo: FencingInMemoryRepository, id: string, name = 'reconcile'): void {
	repo.seed({
		_id: id as never,
		name,
		priority: 0,
		type: 'normal',
		nextRunAt: new Date(Date.now() - 1000),
		data: { batch: 'nightly-reconciliation' }
	} as JobParameters);
}

describe('distributed lock ownership fencing (split-brain scenario)', () => {
	it('blocks the stale executor write-back while the live owner finishes successfully', async () => {
		const repo = new FencingInMemoryRepository();
		const agenda = new Agenda({ backend: new FencingBackend(repo) });
		await agenda.ready;
		agenda.on('error', () => {});

		const stallGate = deferred<void>();
		const aEntered = deferred<void>();
		const tokenA = { value: undefined as string | undefined };

		agenda.define('reconcile', async job => {
			if (job.attrs.lockOwner === tokenA.value) {
				aEntered.resolve();
				await stallGate.promise; // machine A is frozen for longer than lockLifetime
				return; // A recovers and believes it succeeded
			}
			// Worker B (the takeover owner) runs the same batch to completion.
		});

		seedBatchJob(repo, 'job-success');
		const claimA = await claimAsA(repo, 'reconcile', 'job-success');
		tokenA.value = claimA.lockOwner;
		const jobA = new Job(agenda, claimA, true);

		// A starts its execution while it still owns the lock.
		const runA = jobA.run();
		await aEntered.promise;

		// A's lease expires; B's scan atomically takes the job over.
		const claimB = await takeoverAsB(repo, 'reconcile', 'job-success');
		const tokenB = claimB.lockOwner!;
		const jobB = new Job(agenda, claimB, true);

		// A's late heartbeat/progress write lands in the void.
		await expect(jobA.touch(99)).rejects.toBeInstanceOf(JobLockLostError);
		expect(repo.getStored('job-success')?.progress).toBeUndefined();

		// A unwinds and writes its terminal success state - fenced off.
		stallGate.resolve();
		await runA;

		const whileBRunning = repo.getStored('job-success')!;
		expect(whileBRunning.lockOwner).toBe(tokenB);
		expect(whileBRunning.lockedAt).toBeDefined();
		expect(whileBRunning.lastFinishedAt).toBeUndefined();
		expect(whileBRunning.progress).toBeUndefined();

		// The legitimate owner B renews and finishes normally; its write lands.
		await jobB.touch(40);
		await jobB.run();

		const final = repo.getStored('job-success')!;
		expect(final.lockOwner).toBeUndefined();
		expect(final.lockedAt).toBeUndefined();
		expect(final.lastFinishedAt).toBeInstanceOf(Date);
		expect(final.progress).toBe(40);
		expect(computeJobState(final)).toBe('completed');

		await agenda.stop();
	});

	it('records the genuinely failed batch in the dead-letter list instead of A fake success', async () => {
		const repo = new FencingInMemoryRepository();
		const agenda = new Agenda({ backend: new FencingBackend(repo) });
		await agenda.ready;
		agenda.on('error', () => {});

		const stallGate = deferred<void>();
		const aEntered = deferred<void>();
		const tokenA = { value: undefined as string | undefined };

		agenda.define('reconcile', async job => {
			if (job.attrs.lockOwner === tokenA.value) {
				aEntered.resolve();
				await stallGate.promise;
				return; // stale A finishes "successfully" after recovery
			}
			throw new Error('对账未完成: 3 条记录核对失败');
		});

		seedBatchJob(repo, 'job-deadletter');
		const claimA = await claimAsA(repo, 'reconcile', 'job-deadletter');
		tokenA.value = claimA.lockOwner;
		const jobA = new Job(agenda, claimA, true);

		const runA = jobA.run();
		await aEntered.promise;

		const claimB = await takeoverAsB(repo, 'reconcile', 'job-deadletter');
		const jobB = new Job(agenda, claimB, true);
		stallGate.resolve();
		await runA;

		// B is the real executor: its failure must be persisted and visible.
		await jobB.run();

		const stored = repo.getStored('job-deadletter')!;
		expect(stored.lockOwner).toBeUndefined();
		expect(stored.lockedAt).toBeUndefined();
		expect(stored.failCount).toBe(1);
		expect(stored.failReason).toContain('对账未完成');
		expect(stored.failedAt).toBeInstanceOf(Date);

		const deadLetters = await agenda.queryJobs({ state: 'failed' });
		expect(deadLetters.jobs.map(job => job._id?.toString())).toContain('job-deadletter');

		const overview = await agenda.getJobsOverview();
		const reconcileOverview = overview.find(entry => entry.name === 'reconcile');
		expect(reconcileOverview?.failed).toBe(1);
		expect(reconcileOverview?.completed).toBe(0);

		await agenda.stop();
	});

	it('does not auto-remove a taken-over job when the zombie reports success', async () => {
		const repo = new FencingInMemoryRepository();
		const agenda = new Agenda({ backend: new FencingBackend(repo), removeOnComplete: true });
		await agenda.ready;
		agenda.on('error', () => {});

		const stallGate = deferred<void>();
		const aEntered = deferred<void>();
		const tokenA = { value: undefined as string | undefined };

		agenda.define('reconcile', async job => {
			if (job.attrs.lockOwner === tokenA.value) {
				aEntered.resolve();
				await stallGate.promise;
			}
		});

		seedBatchJob(repo, 'job-remove-guard');
		const claimA = await claimAsA(repo, 'reconcile', 'job-remove-guard');
		tokenA.value = claimA.lockOwner;
		const jobA = new Job(agenda, claimA, true);

		const runA = jobA.run();
		await aEntered.promise;

		const tokenB = repo.forceTakeover('job-remove-guard');
		stallGate.resolve();
		await runA;

		// The zombie's success must not delete the row the new owner holds.
		expect(repo.getStored('job-remove-guard')).toBeDefined();
		expect(repo.getStored('job-remove-guard')?.lockOwner).toBe(tokenB);
		expect(repo.removeCalls.some(call => call.id?.toString() === 'job-remove-guard')).toBe(false);

		await agenda.stop();
	});

	it('Agenda.stop() releases only this processor token and leaves a takeover lock intact', async () => {
		const repo = new FencingInMemoryRepository();
		const agenda = new Agenda({
			backend: new FencingBackend(repo),
			processEvery: 60000,
			maxConcurrency: 10,
			defaultConcurrency: 10,
			name: 'worker-A'
		});
		agenda.on('error', () => {});
		agenda.define(
			'reconcile-stop',
			async () => {
				await delay(30000); // never reached: the job stays queued with a near timer
			},
			{ lockLifetime: 600000 }
		);

		// Due within one processEvery window so the processor locks it and arms
		// a near-future timer instead of starting it immediately.
		repo.seed({
			_id: 'job-stop' as never,
			name: 'reconcile-stop',
			priority: 0,
			type: 'normal',
			nextRunAt: new Date(Date.now() + 45000),
			data: {}
		} as JobParameters);

		await agenda.start();
		const lockedByA = await repo.waitForLock('job-stop');
		const tokenA = lockedByA.lockOwner!;

		// Another machine takes the job after A's lease lapses.
		const tokenB = repo.forceTakeover('job-stop');

		// Manual stop of worker A must not clear B's fresh lock.
		await agenda.stop();

		const stored = repo.getStored('job-stop')!;
		expect(stored.lockOwner).toBe(tokenB);
		expect(stored.lockedAt).toBeDefined();

		// The stop path carried A's token with the release call.
		const stopCall = repo.unlockCalls.find(call => call.ids.includes('job-stop'));
		expect(stopCall?.owners?.get('job-stop')).toBe(tokenA);

		// B can still release its own lock afterwards.
		await repo.unlockJobs(['job-stop'], {
			owners: new Map([['job-stop', tokenB]])
		});
		expect(repo.getStored('job-stop')?.lockedAt).toBeUndefined();
		expect(repo.getStored('job-stop')?.lockOwner).toBeUndefined();
	});
});
