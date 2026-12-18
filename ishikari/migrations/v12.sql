-- Ishikari Migration V12: queues paused and resumed while engines run (`Postgres::pause_queue`).
-- A paused queue's jobs stay where they are (available ones stay available) but no node claims
-- them until the queue is resumed. A queue with no row here, or with a NULL `paused_at`, runs.

CREATE TABLE IF NOT EXISTS {SCHEMA}.ishikari_queues (
    name TEXT PRIMARY KEY CHECK (char_length(name) > 0 AND char_length(name) < 128),
    paused_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
