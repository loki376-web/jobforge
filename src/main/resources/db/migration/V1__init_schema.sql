CREATE TABLE jobs (
    id                    UUID         PRIMARY KEY,
    queue_name            VARCHAR(255) NOT NULL DEFAULT 'default',
    job_type              VARCHAR(255) NOT NULL,
    payload               JSONB        NOT NULL DEFAULT '{}'::jsonb,
    idempotency_key       VARCHAR(255),
    status                VARCHAR(32)  NOT NULL,
    priority              INT          NOT NULL DEFAULT 5,
    attempt_count         INT          NOT NULL DEFAULT 0,
    max_retries           INT          NOT NULL DEFAULT 3,
    scheduled_at          TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    started_at            TIMESTAMPTZ,
    completed_at          TIMESTAMPTZ,
    visibility_timeout_at TIMESTAMPTZ,
    locked_by             VARCHAR(255),
    last_error            TEXT,
    created_at            TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT chk_jobs_status
        CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'DEAD', 'CANCELLED')),
    CONSTRAINT chk_jobs_priority
        CHECK (priority BETWEEN 1 AND 10),
    CONSTRAINT chk_jobs_attempt_count
        CHECK (attempt_count >= 0),
    CONSTRAINT chk_jobs_max_retries
        CHECK (max_retries >= 0)
);

-- Enforce idempotency per queue when an idempotency key is provided
CREATE UNIQUE INDEX uq_jobs_queue_idempotency_key
    ON jobs (queue_name, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

-- Partial index for fast worker polling with SELECT ... FOR UPDATE SKIP LOCKED
CREATE INDEX idx_jobs_poll
    ON jobs (queue_name, priority ASC, scheduled_at ASC)
    WHERE status = 'PENDING';

-- Partial index for visibility timeout reaper lookups
CREATE INDEX idx_jobs_visibility_timeout
    ON jobs (visibility_timeout_at ASC)
    WHERE status = 'RUNNING';

CREATE TABLE job_execution_logs (
    id             UUID         PRIMARY KEY,
    job_id         UUID         NOT NULL,
    attempt_number INT          NOT NULL,
    worker_id      VARCHAR(255) NOT NULL,
    status         VARCHAR(32)  NOT NULL,
    duration_ms    BIGINT       NOT NULL,
    error_message  TEXT,
    executed_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT fk_job_execution_logs_job
        FOREIGN KEY (job_id) REFERENCES jobs (id) ON DELETE CASCADE,
    CONSTRAINT chk_job_execution_logs_status
        CHECK (status IN ('SUCCESS', 'FAILED', 'TIMED_OUT')),
    CONSTRAINT chk_job_execution_logs_attempt_number
        CHECK (attempt_number >= 1),
    CONSTRAINT chk_job_execution_logs_duration_ms
        CHECK (duration_ms >= 0)
);

CREATE INDEX idx_job_execution_logs_job_id
    ON job_execution_logs (job_id);

CREATE TABLE cron_schedules (
    id              UUID         PRIMARY KEY,
    name            VARCHAR(255) NOT NULL UNIQUE,
    queue_name      VARCHAR(255) NOT NULL DEFAULT 'default',
    job_type        VARCHAR(255) NOT NULL,
    payload         JSONB        NOT NULL DEFAULT '{}'::jsonb,
    cron_expression VARCHAR(255) NOT NULL,
    is_active       BOOLEAN      NOT NULL DEFAULT TRUE,
    last_run_at     TIMESTAMPTZ,
    next_run_at     TIMESTAMPTZ  NOT NULL,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_cron_schedules_due
    ON cron_schedules (next_run_at ASC)
    WHERE is_active = TRUE;
