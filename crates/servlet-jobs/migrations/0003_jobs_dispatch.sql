ALTER TABLE servlet_jobs.jobs
    ADD COLUMN dispatch_attempt integer,
    DROP CONSTRAINT jobs_status_check,
    DROP CONSTRAINT jobs_check1,
    DROP CONSTRAINT jobs_check2,
    ADD CONSTRAINT jobs_status_check
        CHECK (status IN ('pending', 'running', 'completed', 'failed', 'unknown')),
    ADD CONSTRAINT jobs_finished_at_check
        CHECK ((status IN ('completed', 'failed', 'unknown')) = (finished_at IS NOT NULL)),
    ADD CONSTRAINT jobs_failure_reason_check
        CHECK (status NOT IN ('failed', 'unknown') OR failure_reason IS NOT NULL),
    ADD CONSTRAINT jobs_dispatch_attempt_check
        CHECK (
            dispatch_attempt IS NULL OR (
                dispatch_attempt > 0
                AND dispatch_attempt = attempt
                AND status IN ('running', 'completed', 'unknown')
            )
        );
