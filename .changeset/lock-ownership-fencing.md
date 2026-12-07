---
"agenda": patch
"@agendajs/mongo-backend": patch
"@agendajs/postgres-backend": patch
"@agendajs/redis-backend": patch
---

Fix split-brain execution when a worker's lock expires and another machine claims the same job. Every claim now mints a unique `lockOwner` fencing token that all processor state writes (`touch`/progress, run start, success/failure completion) and lock releases are conditional on. A stale executor whose lease was taken over updates zero rows (and receives `JobLockLostError`) so it can no longer overwrite the new owner's progress, mark the job success, hide the real failure from the dead-letter state, or delete the row via `removeOnComplete`. `Agenda.stop()`/`drain()` release prefetched locks with their tokens, so stopping one worker never clears a lock another worker just acquired. The legitimate owner's renewals and normal completion still apply, and database/notification connections are never torn down by a fenced rejection. All three shipped backends (MongoDB, PostgreSQL, Redis) implement the conditional semantics; custom drivers can opt into the same contract via `JobParameters.lockOwner` and `unlockJobs(ids, { owners })`.
