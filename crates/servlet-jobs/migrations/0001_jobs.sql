CREATE SCHEMA servlet_jobs;

CREATE TABLE servlet_jobs.jobs (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    queue text NOT NULL CHECK (queue COLLATE "C" ~ '^[A-Za-z0-9._-]{1,64}$'),
    payload text NOT NULL CHECK (octet_length(payload) <= 65536),
    status text NOT NULL DEFAULT 'pending'
        CHECK (status IN ('pending', 'running', 'completed', 'failed')),
    attempt integer NOT NULL DEFAULT 0 CHECK (attempt >= 0),
    available_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lease_expires_at timestamptz,
    finished_at timestamptz,
    failure_reason text,
    CHECK ((status = 'running') = (lease_expires_at IS NOT NULL)),
    CHECK ((status IN ('completed', 'failed')) = (finished_at IS NOT NULL)),
    CHECK (status <> 'failed' OR failure_reason IS NOT NULL)
);

CREATE INDEX jobs_pending
    ON servlet_jobs.jobs (queue, available_at, id)
    WHERE status = 'pending';

CREATE INDEX jobs_leased
    ON servlet_jobs.jobs (queue, lease_expires_at, id)
    WHERE status = 'running';
