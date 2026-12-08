import type { Job, JobWithId } from './Job.js';
import type { JobParameters } from './types/JobParameters.js';
import type { Agenda } from './index.js';

/**
 * Local queue of jobs that have been locked but not started yet.
 *
 * The queue is an indexed binary heap ordered by:
 * 1. earliest nextRunAt
 * 2. highest priority
 * 3. first inserted (FIFO)
 *
 * Jobs without a nextRunAt sort after all dated jobs.
 *
 * This keeps single inserts and removals at O(log n), while allowing a whole
 * batch to be loaded with one O(n) heapify pass.
 */
export class JobProcessingQueue {
	private _queue: Job[] = [];

	/** Current heap index for each queued job, kept in sync by the swap helpers. */
	private readonly positions = new Map<Job, number>();

	/** Job id -> queued job, used by remove() when called with an equivalent job. */
	private readonly jobsById = new Map<string, Job>();

	/** Monotonic insertion order, used to break nextRunAt + priority ties. */
	private readonly insertionSequence = new Map<Job, number>();

	private nextInsertionSequence = 0;

	private readonly handledIdsCache = new WeakMap<
		readonly JobParameters['_id'][],
		{ length: number; ids: Set<string> }
	>();

	constructor(private agenda: Agenda) {}

	get length(): number {
		return this._queue.length;
	}

	/**
	 * Returns the queued jobs in the legacy left-to-right order (the next job to
	 * run is last). Callers only use this for inspection/status output.
	 */
	getQueue(): Job[] {
		return this._queue.slice().sort((a, b) => this.compareJobs(b, a));
	}

	/**
	 * Pops and returns the next queue element without checking concurrency.
	 * @returns {Job} Next Job to be processed
	 */
	pop(): Job | undefined {
		if (this._queue.length === 0) {
			return undefined;
		}

		return this.removeAt(0);
	}

	/**
	 * Inserts a single job into the heap.
	 * @param {Job} job job to add to queue
	 */
	insert(job: Job): void {
		this.removeExisting(job);
		this.addToHeap(job);
		this.siftUp(this._queue.length - 1);
	}

	/**
	 * Inserts a batch of jobs and restores heap order with a single linear
	 * bottom-up heapify. This is the fast path for startup/backlog fills.
	 * @param {Job[]} jobs jobs to add to queue
	 */
	insertMany(jobs: readonly Job[]): void {
		if (jobs.length === 0) {
			return;
		}

		for (const job of jobs) {
			this.removeExisting(job);
			this.addToHeap(job);
		}

		for (let i = (this._queue.length >> 1) - 1; i >= 0; i -= 1) {
			this.siftDown(i);
		}
	}

	/**
	 * Alias for insertMany().
	 */
	bulkInsert(jobs: readonly Job[]): void {
		this.insertMany(jobs);
	}

	remove(job: Job): void {
		let removeJobIndex = this.positions.get(job);

		if (removeJobIndex === undefined && job.attrs._id !== undefined) {
			const jobById = this.jobsById.get(job.attrs._id.toString());
			if (jobById) {
				removeJobIndex = this.positions.get(jobById);
			}
		}

		if (removeJobIndex === undefined) {
			// Last-resort fallback for job stubs without a stable identity map entry.
			removeJobIndex = this._queue.findIndex(
				queuedJob => queuedJob === job || this.haveSameId(queuedJob, job)
			);
		}

		if (removeJobIndex === undefined || removeJobIndex === -1) {
			throw new Error(`cannot find job ${job.attrs._id} in processing queue?`);
		}

		this.removeAt(removeJobIndex);
	}

	/**
	 * Returns (does not pop, element remains in queue) the next job that can be
	 * processed without being blocked by concurrency.
	 * @param {Object} jobStatus current status of jobs
	 * @param {Array} handledJobs jobs already handled in the current drain
	 * @returns {Job} Next Job to be processed
	 */
	returnNextConcurrencyFreeJob(
		jobStatus: {
			[jobName: string]:
				| {
						running: number;
				  }
				| undefined;
		},
		handledJobs: JobParameters['_id'][]
	): (JobWithId & { attrs: JobParameters & { nextRunAt?: Date | null } }) | undefined {
		if (this._queue.length === 0) {
			return undefined;
		}

		if (this.isEligible(0, jobStatus, handledJobs)) {
			return this._queue[0] as JobWithId & {
				attrs: JobParameters & { nextRunAt?: Date | null };
			};
		}

		let bestIndex: number | undefined;
		for (let i = 1; i < this._queue.length; i += 1) {
			if (!this.isEligible(i, jobStatus, handledJobs)) {
				continue;
			}

			if (bestIndex === undefined || this.compareJobs(this._queue[i], this._queue[bestIndex]) < 0) {
				bestIndex = i;
			}
		}

		return bestIndex === undefined
			? undefined
			: (this._queue[bestIndex] as JobWithId & {
					attrs: JobParameters & { nextRunAt?: Date | null };
				});
	}

	private isEligible(
		index: number,
		jobStatus: {
			[jobName: string]:
				| {
						running: number;
				  }
				| undefined;
		},
		handledJobs: JobParameters['_id'][]
	): boolean {
		const job = this._queue[index];
		const def = this.agenda.definitions[job.attrs.name];
		const status = jobStatus[job.attrs.name];

		// A queued job is eligible when its definition exists, it has not
		// already been handled in this drain, and its concurrency limit is free.
		return (
			def !== undefined &&
			!this.wasHandled(job.attrs._id, handledJobs) &&
			(!status || !def.concurrency || status.running < def.concurrency)
		);
	}

	private wasHandled(id: JobParameters['_id'], handledJobs: JobParameters['_id'][]): boolean {
		if (handledJobs.length === 0) {
			return false;
		}

		let cache = this.handledIdsCache.get(handledJobs);
		if (!cache || cache.length > handledJobs.length) {
			cache = { length: 0, ids: new Set() };
			this.handledIdsCache.set(handledJobs, cache);
		}

		// handledJobs is append-only during a drain, so only the new suffix needs
		// converting. This avoids O(n^2) id comparisons while draining a backlog.
		for (let i = cache.length; i < handledJobs.length; i += 1) {
			cache.ids.add(String(handledJobs[i]));
		}
		cache.length = handledJobs.length;

		return id !== undefined && cache.ids.has(String(id));
	}

	private removeExisting(job: Job): void {
		const existingIndex = this.positions.get(job);
		if (existingIndex !== undefined) {
			this.removeAt(existingIndex);
		}
	}

	private addToHeap(job: Job): void {
		const index = this._queue.length;
		const sequence = this.nextInsertionSequence;
		this.nextInsertionSequence += 1;

		this._queue.push(job);
		this.positions.set(job, index);
		this.insertionSequence.set(job, sequence);

		if (job.attrs._id !== undefined) {
			this.jobsById.set(job.attrs._id.toString(), job);
		}
	}

	private removeAt(index: number): Job {
		const removed = this._queue[index];
		this.positions.delete(removed);
		this.insertionSequence.delete(removed);

		if (
			removed.attrs._id !== undefined &&
			this.jobsById.get(removed.attrs._id.toString()) === removed
		) {
			this.jobsById.delete(removed.attrs._id.toString());
		}

		const last = this._queue.pop()!;
		if (index < this._queue.length) {
			this._queue[index] = last;
			this.positions.set(last, index);

			const parentIndex = (index - 1) >> 1;
			if (index > 0 && this.compareJobs(last, this._queue[parentIndex]) < 0) {
				this.siftUp(index);
			} else {
				this.siftDown(index);
			}
		}

		return removed;
	}

	private siftUp(startIndex: number): void {
		let index = startIndex;

		while (index > 0) {
			const parentIndex = (index - 1) >> 1;
			if (this.compareJobs(this._queue[index], this._queue[parentIndex]) >= 0) {
				return;
			}

			this.swap(index, parentIndex);
			index = parentIndex;
		}
	}

	private siftDown(startIndex: number): void {
		let index = startIndex;
		const length = this._queue.length;

		for (;;) {
			const leftIndex = index * 2 + 1;
			if (leftIndex >= length) {
				return;
			}

			let bestIndex = leftIndex;
			const rightIndex = leftIndex + 1;
			if (
				rightIndex < length &&
				this.compareJobs(this._queue[rightIndex], this._queue[leftIndex]) < 0
			) {
				bestIndex = rightIndex;
			}

			if (this.compareJobs(this._queue[bestIndex], this._queue[index]) >= 0) {
				return;
			}

			this.swap(index, bestIndex);
			index = bestIndex;
		}
	}

	private swap(firstIndex: number, secondIndex: number): void {
		const first = this._queue[firstIndex];
		const second = this._queue[secondIndex];

		this._queue[firstIndex] = second;
		this._queue[secondIndex] = first;
		this.positions.set(first, secondIndex);
		this.positions.set(second, firstIndex);
	}

	private compareJobs(a: Job, b: Job): number {
		const aTime = this.getRunTime(a);
		const bTime = this.getRunTime(b);

		if (aTime !== undefined && bTime !== undefined) {
			if (aTime !== bTime) {
				return aTime - bTime;
			}
		} else if (aTime !== undefined) {
			return -1;
		} else if (bTime !== undefined) {
			return 1;
		}

		const aPriority = this.getPriority(a);
		const bPriority = this.getPriority(b);
		if (aPriority !== bPriority) {
			return bPriority - aPriority;
		}

		return (
			(this.insertionSequence.get(a) ?? Number.MAX_SAFE_INTEGER) -
			(this.insertionSequence.get(b) ?? Number.MAX_SAFE_INTEGER)
		);
	}

	private getRunTime(job: Job): number | undefined {
		const time = job.attrs.nextRunAt?.getTime();
		return time !== undefined && Number.isFinite(time) ? time : undefined;
	}

	private getPriority(job: Job): number {
		const priority = job.attrs.priority;
		return typeof priority === 'number' && Number.isFinite(priority) ? priority : 0;
	}

	private haveSameId(a: Job, b: Job): boolean {
		return (
			a.attrs._id !== undefined &&
			b.attrs._id !== undefined &&
			a.attrs._id.toString() === b.attrs._id.toString()
		);
	}
}
