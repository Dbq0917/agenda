import type { JobParameters, JobId } from './JobParameters.js';
import type { JobsQueryOptions, JobsResult, JobsOverview } from './JobQuery.js';

/**
 * Options for {@link JobRepository.unlockJobs}.
 */
export interface UnlockJobsOptions {
	/**
	 * Optional lock-owner tokens keyed by job id (string form).
	 *
	 * For every id present in this map with a non-empty token, the unlock is a
	 * compare-and-delete: the lock is only cleared while the stored
	 * `lockOwner` still equals the token. Ids absent from the map (or with an
	 * empty token) are released unconditionally, preserving the legacy
	 * `unlockJobs(ids)` behaviour for direct callers and older drivers.
	 *
	 * Agenda's stop()/drain() pass the tokens of the jobs the local processor
	 * prefetched so stopping one worker never clears a lock another worker
	 * acquired after this worker's lease expired.
	 */
	owners?: ReadonlyMap<string, string>;
}

/**
 * Options passed to repository methods that modify jobs
 */
export interface JobRepositoryOptions {
	/** Name to set as lastModifiedBy on the job */
	lastModifiedBy?: string;
}

/**
 * Options for removing jobs (database-agnostic)
 */
export interface RemoveJobsOptions {
	/** Remove job by ID */
	id?: JobId | string;
	/** Remove jobs by IDs */
	ids?: (JobId | string)[];
	/** Remove jobs by name */
	name?: string;
	/** Remove jobs by names (include) */
	names?: string[];
	/** Remove jobs NOT matching these names (exclude) */
	notNames?: string[];
	/** Remove jobs matching data */
	data?: unknown;
}

/**
 * Database-agnostic job repository interface.
 * Implementations can be created for MongoDB, PostgreSQL, etc.
 */
export interface JobRepository {
	/**
	 * Connect to the database
	 */
	connect(): Promise<void>;

	/**
	 * Query jobs with filtering, pagination, and state computation
	 */
	queryJobs(options?: JobsQueryOptions): Promise<JobsResult>;

	/**
	 * Get overview statistics for all job types
	 */
	getJobsOverview(): Promise<JobsOverview[]>;

	/**
	 * Get all distinct job names
	 */
	getDistinctJobNames(): Promise<string[]>;

	/**
	 * Get a single job by ID
	 */
	getJobById(id: string): Promise<JobParameters | null>;

	/**
	 * Get count of jobs ready to run (nextRunAt < now)
	 */
	getQueueSize(): Promise<number>;

	/**
	 * Remove jobs matching the given options
	 * @returns Number of jobs removed
	 */
	removeJobs(options: RemoveJobsOptions): Promise<number>;

	/**
	 * Save a job (insert or update)
	 */
	saveJob<DATA = unknown>(
		job: JobParameters<DATA>,
		options: JobRepositoryOptions | undefined
	): Promise<JobParameters<DATA>>;

	/**
	 * Update job state fields (lockedAt, lastRunAt, progress, etc.)
	 *
	 * When `job.lockOwner` is set (the token returned by the claiming
	 * `lockJob` / `getNextJobToRun` call), the update MUST be conditional on
	 * the stored `lockOwner` matching it. If the token no longer matches
	 * (the lease expired and another executor claimed the job), the update
	 * matches zero rows and the implementation throws `JobLockLostError`
	 * instead of overwriting the new owner's state. When `job.lockOwner` is
	 * absent the legacy update-by-id behaviour applies (direct callers and
	 * test doubles).
	 */
	saveJobState(job: JobParameters, options: JobRepositoryOptions | undefined): Promise<void>;

	/**
	 * Attempt to lock a job for processing
	 * @returns The locked job data, or undefined if lock failed
	 */
	lockJob(
		job: JobParameters,
		options: JobRepositoryOptions | undefined
	): Promise<JobParameters | undefined>;

	/**
	 * Unlock a single job
	 */
	unlockJob(job: JobParameters): Promise<void>;

	/**
	 * Unlock multiple jobs by ID.
	 *
	 * With {@link UnlockJobsOptions.owners} the release for those ids is
	 * owner-checked (fencing); without it (or for ids missing from the map)
	 * the unlock is unconditional.
	 */
	unlockJobs(jobIds: ReadonlyArray<JobId | string>, options?: UnlockJobsOptions): Promise<void>;

	/**
	 * Find and lock the next job to run for a given job type
	 */
	getNextJobToRun(
		jobName: string,
		nextScanAt: Date,
		lockDeadline: Date,
		now: Date | undefined,
		options: JobRepositoryOptions | undefined
	): Promise<JobParameters | undefined>;

	/**
	 * Disable jobs matching the given options
	 * @returns Number of jobs disabled
	 */
	disableJobs(options: RemoveJobsOptions): Promise<number>;

	/**
	 * Enable jobs matching the given options
	 * @returns Number of jobs enabled
	 */
	enableJobs(options: RemoveJobsOptions): Promise<number>;

	/**
	 * Remove ALL jobs from the database unconditionally.
	 * @returns Number of jobs removed
	 */
	purgeAllJobs(): Promise<number>;
}
