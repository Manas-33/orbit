-- DAG job dependencies: a job may depend on other jobs and only becomes runnable
-- once all of them complete. Jobs with unmet dependencies start in 'blocked'.

ALTER TYPE job_state ADD VALUE IF NOT EXISTS 'blocked';

CREATE TABLE job_dependencies (
    job_id            UUID NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    depends_on_job_id UUID NOT NULL REFERENCES jobs (id) ON DELETE CASCADE,
    PRIMARY KEY (job_id, depends_on_job_id),
    CHECK (job_id <> depends_on_job_id)
);

-- Look up dependents of a job quickly (used when a job completes/fails to promote
-- or cancel downstream work).
CREATE INDEX idx_job_dependencies_depends_on ON job_dependencies (depends_on_job_id);
