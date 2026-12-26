-- DAG Scheduler schema. See KNOWLEDGE.md for why each piece exists.

-- DAG definitions, synced from the dags/ folder by the scheduler.
CREATE TABLE dags (
    name              VARCHAR(100) PRIMARY KEY,
    schedule          VARCHAR(100),                 -- cron expression, NULL = manual only
    paused            BOOLEAN NOT NULL DEFAULT FALSE,
    max_active_runs   INT NOT NULL DEFAULT 1 CHECK (max_active_runs > 0),
    tasks             JSONB NOT NULL,               -- [{id, upstream, retries, timeout, ...}]
    description       TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),  -- no scheduled runs before this
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One execution of a DAG for one logical date.
CREATE TABLE dag_runs (
    id            BIGSERIAL PRIMARY KEY,
    dag_name      VARCHAR(100) NOT NULL REFERENCES dags(name),
    logical_date  TIMESTAMPTZ NOT NULL,
    trigger       VARCHAR(20) NOT NULL CHECK (trigger IN ('schedule', 'manual')),
    state         VARCHAR(20) NOT NULL DEFAULT 'queued'
                  CHECK (state IN ('queued', 'running', 'success', 'failed')),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at    TIMESTAMPTZ,
    ended_at      TIMESTAMPTZ,
    -- One run per DAG per logical date: makes run creation idempotent (KNOWLEDGE.md section 10).
    UNIQUE (dag_name, logical_date)
);
CREATE INDEX idx_dag_runs_active ON dag_runs(dag_name, state) WHERE state IN ('queued', 'running');

CREATE TABLE workers (
    id              BIGSERIAL PRIMARY KEY,
    name            VARCHAR(100) NOT NULL,
    hostname        VARCHAR(255) NOT NULL,
    pid             INT NOT NULL,
    started_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_heartbeat  TIMESTAMPTZ NOT NULL DEFAULT now(),
    stopped_at      TIMESTAMPTZ,
    kill_requested  BOOLEAN NOT NULL DEFAULT FALSE   -- demo: worker SIGKILLs itself when set
);

-- One task inside one run. This row is also the queue entry (KNOWLEDGE.md section 4).
CREATE TABLE task_instances (
    id                BIGSERIAL PRIMARY KEY,
    run_id            BIGINT NOT NULL REFERENCES dag_runs(id) ON DELETE CASCADE,
    task_id           VARCHAR(100) NOT NULL,
    state             VARCHAR(20) NOT NULL DEFAULT 'pending'
                      CHECK (state IN ('pending', 'queued', 'running', 'success', 'failed', 'upstream_failed')),
    try_number        INT NOT NULL DEFAULT 0,       -- also the fencing token (section 6)
    max_tries         INT NOT NULL CHECK (max_tries >= 1),
    priority          INT NOT NULL DEFAULT 0,
    next_try_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    worker_id         BIGINT REFERENCES workers(id),
    lease_expires_at  TIMESTAMPTZ,
    started_at        TIMESTAMPTZ,
    ended_at          TIMESTAMPTZ,
    UNIQUE (run_id, task_id),
    CHECK (state <> 'running' OR (worker_id IS NOT NULL AND lease_expires_at IS NOT NULL))
);
-- The queue scan: only queued rows, in the order workers take them.
CREATE INDEX idx_ti_queue ON task_instances(priority DESC, id) WHERE state = 'queued';
-- The reaper scan: running rows by lease expiry.
CREATE INDEX idx_ti_leases ON task_instances(lease_expires_at) WHERE state = 'running';

-- Every attempt, kept for history and logs.
CREATE TABLE task_attempts (
    id           BIGSERIAL PRIMARY KEY,
    ti_id        BIGINT NOT NULL REFERENCES task_instances(id) ON DELETE CASCADE,
    try_number   INT NOT NULL,
    worker_id    BIGINT NOT NULL REFERENCES workers(id),
    state        VARCHAR(20) NOT NULL DEFAULT 'running'
                 CHECK (state IN ('running', 'success', 'failed', 'timeout', 'lost')),
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    ended_at     TIMESTAMPTZ,
    error        TEXT,
    log          TEXT,
    UNIQUE (ti_id, try_number)
);

-- Effects recorded by tasks with their idempotency key: at most one per key (section 7).
CREATE TABLE task_effects (
    idempotency_key  VARCHAR(300) PRIMARY KEY,
    ti_id            BIGINT NOT NULL REFERENCES task_instances(id) ON DELETE CASCADE,
    try_number       INT NOT NULL,
    payload          JSONB,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
