-- Ishikari's SQLite schema, the counterpart of Postgres's v01..v13.
--
-- Versioned by the Postgres version it matches, kept in `ishikari_schema` (`PRAGMA user_version`
-- is the host's), which `Sqlite::migrate` refuses to lower. Until the backend is released this one
-- file grows with it; once released, it is version 13's, never edited in a way that changes what
-- it creates, and a later version adds statements `migrate` runs on a file below it.
--
-- Timestamps are integer microseconds since the Unix epoch, so they compare as numbers; arrays and
-- objects are JSON text.

CREATE TABLE IF NOT EXISTS ishikari_schema (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    version INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS ishikari_jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    state TEXT NOT NULL DEFAULT 'available' CHECK (state IN (
        'pending', 'available', 'scheduled', 'executing',
        'retryable', 'completed', 'discarded', 'cancelled')),
    queue TEXT NOT NULL DEFAULT 'default' CHECK (length(queue) > 0 AND length(queue) < 128),
    worker TEXT NOT NULL CHECK (length(worker) > 0 AND length(worker) < 128),
    args TEXT NOT NULL DEFAULT '{}',
    errors TEXT NOT NULL DEFAULT '[]',
    attempt INTEGER NOT NULL DEFAULT 0,
    max_attempts INTEGER NOT NULL DEFAULT 20 CHECK (max_attempts > 0),
    attempted_by TEXT,
    priority INTEGER NOT NULL DEFAULT 0 CHECK (priority >= 0 AND priority <= 3),
    tags TEXT NOT NULL DEFAULT '[]',
    meta TEXT NOT NULL DEFAULT '{}',
    inserted_at INTEGER NOT NULL,
    scheduled_at INTEGER NOT NULL,
    attempted_at INTEGER,
    completed_at INTEGER,
    discarded_at INTEGER,
    cancelled_at INTEGER,
    workflow_id INTEGER,
    unique_key TEXT,
    unique_states TEXT,
    claims INTEGER NOT NULL DEFAULT 0,
    output TEXT,
    CONSTRAINT ishikari_jobs_attempt_range CHECK (attempt >= 0 AND attempt <= max_attempts)
);

CREATE INDEX IF NOT EXISTS ishikari_jobs_state_queue_priority_scheduled_at_id_index
    ON ishikari_jobs (state, queue, priority, scheduled_at, id);

CREATE UNIQUE INDEX IF NOT EXISTS ishikari_jobs_unique_key_index
    ON ishikari_jobs (unique_key) WHERE unique_key IS NOT NULL;

CREATE TABLE IF NOT EXISTS ishikari_nodes (
    name TEXT PRIMARY KEY,
    queues TEXT NOT NULL DEFAULT '[]',
    started_at INTEGER NOT NULL,
    heartbeat_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS ishikari_queues (
    name TEXT PRIMARY KEY CHECK (length(name) > 0 AND length(name) < 128),
    paused_at INTEGER,
    updated_at INTEGER NOT NULL
);

-- Workflows (Postgres's v02, v03, v05 and v06): pipelines, DAGs and sagas, the dependencies
-- between their steps' jobs, and each saga's steps with their compensations.

CREATE TABLE IF NOT EXISTS ishikari_workflows (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'running' CHECK (state IN (
        'running', 'completed', 'failed', 'cancelled', 'compensating', 'compensated')),
    metadata TEXT NOT NULL DEFAULT '{}',
    inserted_at INTEGER NOT NULL,
    completed_at INTEGER
);

CREATE INDEX IF NOT EXISTS ishikari_workflows_state_idx ON ishikari_workflows (state);

CREATE INDEX IF NOT EXISTS ishikari_jobs_workflow_id_idx
    ON ishikari_jobs (workflow_id) WHERE workflow_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS ishikari_job_dependencies (
    job_id INTEGER NOT NULL,
    depends_on_job_id INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'satisfied', 'failed')),
    PRIMARY KEY (job_id, depends_on_job_id)
);

CREATE INDEX IF NOT EXISTS ishikari_job_dependencies_depends_on_idx
    ON ishikari_job_dependencies (depends_on_job_id);

CREATE INDEX IF NOT EXISTS ishikari_job_dependencies_pending_idx
    ON ishikari_job_dependencies (job_id) WHERE state = 'pending';

-- A saga's steps, in order, each with its job and its compensation's. Deleted with its workflow
-- (the cascade needs foreign keys on; pruning deletes them itself too).
CREATE TABLE IF NOT EXISTS ishikari_saga_steps (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    workflow_id INTEGER NOT NULL REFERENCES ishikari_workflows (id) ON DELETE CASCADE,
    job_id INTEGER,
    compensation_job_id INTEGER,
    step_order INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN (
        'pending', 'executing', 'completed', 'failed',
        'compensating', 'compensated', 'compensation_failed'))
);

CREATE INDEX IF NOT EXISTS ishikari_saga_steps_workflow_idx ON ishikari_saga_steps (workflow_id);

CREATE INDEX IF NOT EXISTS ishikari_saga_steps_job_idx ON ishikari_saga_steps (job_id);

CREATE INDEX IF NOT EXISTS ishikari_saga_steps_compensation_idx
    ON ishikari_saga_steps (compensation_job_id);

-- Cron entries kept in the database (`ishikari::Crons`), Postgres's v11. `updated_at` is when the
-- entry last changed (or was paused or resumed): no slot before it is inserted, and a slot read
-- before it isn't. Each change moves it on by at least a microsecond, so it never repeats.

CREATE TABLE IF NOT EXISTS ishikari_crons (
    name TEXT PRIMARY KEY CHECK (length(name) > 0),
    pattern TEXT NOT NULL,
    timezone TEXT NOT NULL DEFAULT 'UTC',
    worker TEXT NOT NULL CHECK (length(worker) > 0 AND length(worker) < 128),
    args TEXT NOT NULL CHECK (json_valid(args)),
    queue TEXT NOT NULL CHECK (length(queue) > 0 AND length(queue) < 128),
    priority INTEGER NOT NULL DEFAULT 0
        CHECK (typeof(priority) = 'integer' AND priority >= 0 AND priority <= 3),
    max_attempts INTEGER NOT NULL CHECK (typeof(max_attempts) = 'integer' AND max_attempts > 0),
    tags TEXT NOT NULL DEFAULT '[]' CHECK (json_valid(tags) AND json_type(tags) = 'array'),
    catch_up TEXT NOT NULL DEFAULT 'all' CHECK (catch_up IN ('all', 'latest', 'none')),
    paused INTEGER NOT NULL DEFAULT 0 CHECK (typeof(paused) = 'integer' AND paused IN (0, 1)),
    inserted_at INTEGER NOT NULL CHECK (typeof(inserted_at) = 'integer'),
    updated_at INTEGER NOT NULL CHECK (typeof(updated_at) = 'integer')
);

-- No tag is NULL or over 255 characters, as on Postgres (`VARCHAR(255)[]`, no NULL in it). A
-- CHECK can't read the array (`json_each` is a subquery), so triggers refuse the row.
CREATE TRIGGER IF NOT EXISTS ishikari_crons_tags_insert
BEFORE INSERT ON ishikari_crons
WHEN EXISTS (SELECT 1 FROM json_each(NEW.tags)
             WHERE type = 'null' OR (type = 'text' AND length(value) > 255))
BEGIN
    SELECT RAISE(ABORT, 'ishikari_crons: a tag is NULL or over 255 characters');
END;

CREATE TRIGGER IF NOT EXISTS ishikari_crons_tags_update
BEFORE UPDATE OF tags ON ishikari_crons
WHEN EXISTS (SELECT 1 FROM json_each(NEW.tags)
             WHERE type = 'null' OR (type = 'text' AND length(value) > 255))
BEGIN
    SELECT RAISE(ABORT, 'ishikari_crons: a tag is NULL or over 255 characters');
END;
