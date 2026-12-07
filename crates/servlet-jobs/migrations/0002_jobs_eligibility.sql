CREATE INDEX jobs_eligible
    ON servlet_jobs.jobs (
        queue,
        (CASE WHEN status = 'pending' THEN available_at ELSE lease_expires_at END),
        id
    )
    WHERE status IN ('pending', 'running');
