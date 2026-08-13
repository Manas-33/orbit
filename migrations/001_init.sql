CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TYPE job_state AS ENUM (
    'created',
    'queued',
    'processing',
    'retrying',
    'completed',
    'failed',
    'cancelled'
);

CREATE TYPE worker_status AS ENUM (
    'active',
    'stale',
    'draining',
    'offline'
);

CREATE TABLE jobs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    state job_state NOT NULL DEFAULT 'created',
    priority INTEGER NOT NULL DEFAULT 0,
    image TEXT NOT NULL,
    command JSONB NOT NULL,
    env JSONB NOT NULL DEFAULT '{}'::jsonb,
    timeout_seconds INTEGER NOT NULL DEFAULT 300,
    retry_max_attempts INTEGER NOT NULL DEFAULT 1,
    retry_backoff_seconds INTEGER NOT NULL DEFAULT 5,
    resource_cpu DOUBLE PRECISION NOT NULL DEFAULT 0,
    resource_memory_mb INTEGER NOT NULL DEFAULT 0,
    cancel_requested BOOLEAN NOT NULL DEFAULT FALSE,
    next_run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ
);

CREATE INDEX idx_jobs_queue ON jobs (state, priority DESC, next_run_at, created_at)
WHERE state IN ('queued', 'retrying');

CREATE TABLE workers (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    hostname TEXT NOT NULL,
    capacity INTEGER NOT NULL,
    running_tasks INTEGER NOT NULL DEFAULT 0,
    status worker_status NOT NULL DEFAULT 'active',
    api_key_hash TEXT NOT NULL,
    registered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_workers_active ON workers (status, last_heartbeat_at);

CREATE TABLE job_attempts (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    job_id UUID NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    worker_id UUID REFERENCES workers (id) ON DELETE SET NULL,
    attempt_number INTEGER NOT NULL,
    state job_state NOT NULL,
    lease_expires_at TIMESTAMPTZ NOT NULL,
    exit_code INTEGER,
    error_message TEXT,
    log_ref TEXT,
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (job_id, attempt_number)
);

CREATE INDEX idx_attempts_worker_state ON job_attempts (worker_id, state);
CREATE INDEX idx_attempts_job ON job_attempts (job_id, created_at DESC);

CREATE TABLE heartbeats (
    id BIGSERIAL PRIMARY KEY,
    worker_id UUID NOT NULL REFERENCES workers (id) ON DELETE CASCADE,
    active_attempt_ids JSONB NOT NULL DEFAULT '[]'::jsonb,
    running_tasks INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_heartbeats_worker ON heartbeats (worker_id, created_at DESC);

CREATE TABLE task_logs (
    id BIGSERIAL PRIMARY KEY,
    attempt_id UUID NOT NULL REFERENCES job_attempts (id) ON DELETE CASCADE,
    log_chunk TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE OR REPLACE FUNCTION set_updated_at() RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER jobs_set_updated_at
BEFORE UPDATE ON jobs
FOR EACH ROW
EXECUTE FUNCTION set_updated_at();

CREATE TRIGGER workers_set_updated_at
BEFORE UPDATE ON workers
FOR EACH ROW
EXECUTE FUNCTION set_updated_at();
