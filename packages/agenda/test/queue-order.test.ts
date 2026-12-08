import { describe, it, expect } from 'vitest';
import { JobProcessingQueue } from '../src/JobProcessingQueue.js';

function fakeAgenda(names: string[]) {
	const definitions: Record<string, unknown> = {};
	for (const n of names) {
		definitions[n] = { concurrency: 10, lockLimit: 0 };
	}
	// eslint-disable-next-line @typescript-eslint/no-explicit-any -- minimal stub for queue
	return { definitions } as any;
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any -- minimal job-like stub
function mkJob(id: string, name: string, nextRunAt: Date | null, priority: number): any {
	return { attrs: { _id: id, name, nextRunAt, priority } };
}

/** Drain the queue in the order the processor would actually run the jobs. */
function drainOrder(q: JobProcessingQueue, handled: string[] = []): string[] {
	const order: string[] = [];
	for (;;) {
		// eslint-disable-next-line @typescript-eslint/no-explicit-any -- private method access for test
		const job = (q as any).returnNextConcurrencyFreeJob({}, handled);
		if (!job) break;
		order.push(job.attrs._id);
		q.remove(job);
		handled.push(job.attrs._id);
	}
	return order;
}

function referenceOrder(jobs: ReturnType<typeof mkJob>[]): string[] {
	return jobs
		.map((job, index) => ({ job, index }))
		.sort((a, b) => {
			const aTime = a.job.attrs.nextRunAt?.getTime();
			const bTime = b.job.attrs.nextRunAt?.getTime();

			if (aTime !== undefined && bTime !== undefined) {
				if (aTime !== bTime) {
					return aTime - bTime;
				}
			} else if (aTime !== undefined) {
				return -1;
			} else if (bTime !== undefined) {
				return 1;
			}

			if (a.job.attrs.priority !== b.job.attrs.priority) {
				return b.job.attrs.priority - a.job.attrs.priority;
			}

			return a.index - b.index;
		})
		.map(({ job }) => job.attrs._id);
}

function seededRandom(seed: number): () => number {
	let state = seed >>> 0;
	return () => {
		state = (state * 1664525 + 1013904223) >>> 0;
		return state / 2 ** 32;
	};
}

describe('JobProcessingQueue insertion ordering', () => {
	it('runs the higher-priority job first for equal nextRunAt, regardless of insert order', () => {
		const agenda = fakeAgenda(['task']);
		const t = new Date('2024-01-01T00:00:00Z');

		const q1 = new JobProcessingQueue(agenda);
		q1.insert(mkJob('low', 'task', t, 0));
		q1.insert(mkJob('high', 'task', t, 10));

		const q2 = new JobProcessingQueue(agenda);
		q2.insert(mkJob('high', 'task', t, 10));
		q2.insert(mkJob('low', 'task', t, 0));

		expect(drainOrder(q1)[0]).toBe('high');
		expect(drainOrder(q2)[0]).toBe('high');
	});

	it('runs the earlier nextRunAt before the later one', () => {
		const agenda = fakeAgenda(['task']);
		const early = new Date('2024-01-01T00:00:00Z');
		const late = new Date('2024-01-01T01:00:00Z');

		const q = new JobProcessingQueue(agenda);
		q.insert(mkJob('late', 'task', late, 0));
		q.insert(mkJob('early', 'task', early, 0));

		expect(drainOrder(q)[0]).toBe('early');
	});

	it('runs same-time, same-priority jobs in insertion order', () => {
		const agenda = fakeAgenda(['task']);
		const t = new Date('2024-01-01T00:00:00Z');

		const q = new JobProcessingQueue(agenda);
		q.insert(mkJob('first', 'task', t, 0));
		q.insert(mkJob('second', 'task', t, 0));
		q.insert(mkJob('third', 'task', t, 0));

		expect(drainOrder(q)).toEqual(['first', 'second', 'third']);
	});

	it('puts jobs without nextRunAt after all dated jobs', () => {
		const agenda = fakeAgenda(['task']);
		const t = new Date('2024-01-01T00:00:00Z');

		const q = new JobProcessingQueue(agenda);
		q.insert(mkJob('undated-first-in', 'task', null, 20));
		q.insert(mkJob('dated-last-in', 'task', t, -20));
		q.insert(mkJob('undated-second-in', 'task', null, 0));

		expect(drainOrder(q)).toEqual(['dated-last-in', 'undated-first-in', 'undated-second-in']);
	});

	it('does not return a job that was already handled', () => {
		const agenda = fakeAgenda(['task']);
		const t = new Date('2024-01-01T00:00:00Z');

		const q = new JobProcessingQueue(agenda);
		q.insert(mkJob('first', 'task', t, 0));
		q.insert(mkJob('second', 'task', t, 0));

		// eslint-disable-next-line @typescript-eslint/no-explicit-any -- private method access for test
		const first = (q as any).returnNextConcurrencyFreeJob({}, []);
		// eslint-disable-next-line @typescript-eslint/no-explicit-any -- private method access for test
		const next = (q as any).returnNextConcurrencyFreeJob({}, [first.attrs._id]);

		expect(first.attrs._id).toBe('first');
		expect(next.attrs._id).toBe('second');
	});

	it('matches the reference ordering for 2000 randomized jobs', () => {
		const agenda = fakeAgenda(['task']);
		const random = seededRandom(0x5eed);
		const baseTime = new Date('2024-01-01T00:00:00Z').getTime();
		const priorityValues = [-20, -10, 0, 10, 20];
		const jobs = Array.from({ length: 2000 }, (_, index) => {
			const nextRunAt =
				random() < 0.1 ? null : new Date(baseTime + Math.floor(random() * 500) * 1000);
			const priority = priorityValues[Math.floor(random() * priorityValues.length)];
			return mkJob(`job-${index}`, 'task', nextRunAt, priority);
		});

		const q = new JobProcessingQueue(agenda);
		for (const job of jobs) {
			q.insert(job);
		}

		expect(drainOrder(q)).toEqual(referenceOrder(jobs));
	});

	it('bulk insert produces the same order as one-by-one insert', () => {
		const agenda = fakeAgenda(['task']);
		const random = seededRandom(0xb01c);
		const baseTime = new Date('2024-01-01T00:00:00Z').getTime();
		const jobs = Array.from({ length: 2000 }, (_, index) => {
			const nextRunAt =
				random() < 0.1 ? null : new Date(baseTime + Math.floor(random() * 500) * 1000);
			const priority = Math.floor(random() * 5) * 10 - 20;
			return mkJob(`job-${index}`, 'task', nextRunAt, priority);
		});

		const individual = new JobProcessingQueue(agenda);
		for (const job of jobs) {
			individual.insert(job);
		}

		const bulk = new JobProcessingQueue(agenda);
		bulk.insertMany(jobs);

		const bulkOrder = drainOrder(bulk);
		expect(bulkOrder).toEqual(drainOrder(individual));
		expect(bulkOrder).toEqual(referenceOrder(jobs));
	});

	it('loads and drains an 8000-job backlog within the startup budget', () => {
		const agenda = fakeAgenda(['task']);
		const t = new Date('2024-01-01T00:00:00Z');
		const jobs = Array.from({ length: 8000 }, (_, index) =>
			mkJob(`job-${index}`, 'task', t, index % 5)
		);

		const queue = new JobProcessingQueue(agenda);
		const startedAt = performance.now();
		for (const job of jobs) {
			queue.insert(job);
		}
		const order = drainOrder(queue);
		const elapsed = performance.now() - startedAt;

		expect(order).toHaveLength(8000);
		expect(elapsed).toBeLessThan(1500);
	});
});
