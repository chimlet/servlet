WITH candidate AS (
    SELECT id, dispatch_attempt IS NULL AND attempt < $3 AS can_claim
    FROM servlet_jobs.jobs
    WHERE queue = $1
      AND status IN ('pending', 'running')
      AND (CASE WHEN status = 'pending' THEN available_at ELSE lease_expires_at END)
          <= statement_timestamp()
    ORDER BY (CASE WHEN status = 'pending' THEN available_at ELSE lease_expires_at END), id
    LIMIT 1 FOR UPDATE SKIP LOCKED
)
UPDATE servlet_jobs.jobs AS job
SET status = CASE
        WHEN job.dispatch_attempt IS NOT NULL THEN 'unknown'
        WHEN candidate.can_claim THEN 'running'
        ELSE 'failed'
    END,
    attempt = CASE WHEN candidate.can_claim THEN job.attempt + 1 ELSE job.attempt END,
    lease_expires_at = CASE WHEN candidate.can_claim
        THEN clock_timestamp() + $2::bigint * INTERVAL '1 millisecond' END,
    finished_at = CASE WHEN NOT candidate.can_claim THEN clock_timestamp() END,
    failure_reason = CASE
        WHEN job.dispatch_attempt IS NOT NULL THEN 'lease_expired_after_dispatch'
        WHEN candidate.can_claim THEN job.failure_reason
        WHEN job.status = 'running' THEN 'lease_expired'
        ELSE 'attempts_exhausted'
    END
FROM candidate
WHERE job.id = candidate.id
RETURNING job.id, job.attempt, CASE WHEN job.status = 'running' THEN job.payload END
