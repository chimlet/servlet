WITH candidate AS (
    SELECT id
    FROM servlet_jobs.jobs
    WHERE queue = $1
      AND status IN ('pending', 'running')
      AND (CASE WHEN status = 'pending' THEN available_at ELSE lease_expires_at END)
          <= statement_timestamp()
    ORDER BY (CASE WHEN status = 'pending' THEN available_at ELSE lease_expires_at END), id
    LIMIT 1 FOR UPDATE SKIP LOCKED
)
UPDATE servlet_jobs.jobs AS job
SET status = CASE WHEN job.attempt >= $3 THEN 'failed' ELSE 'running' END,
    attempt = CASE WHEN job.attempt >= $3 THEN job.attempt ELSE job.attempt + 1 END,
    lease_expires_at = CASE WHEN job.attempt < $3
        THEN clock_timestamp() + $2::bigint * INTERVAL '1 millisecond' END,
    finished_at = CASE WHEN job.attempt >= $3 THEN clock_timestamp() END,
    failure_reason = CASE
        WHEN job.attempt < $3 THEN job.failure_reason
        WHEN job.status = 'running' THEN 'lease_expired'
        ELSE 'attempts_exhausted'
    END
FROM candidate
WHERE job.id = candidate.id
RETURNING job.id, job.attempt, CASE WHEN job.status = 'running' THEN job.payload END
