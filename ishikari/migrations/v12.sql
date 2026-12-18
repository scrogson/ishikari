-- Ishikari Migration V12: job outputs. What a job's run returned with `Complete::output`, as
-- JSON, kept with the job once it completes; null for a job that hasn't, or returned none.

ALTER TABLE {SCHEMA}.ishikari_jobs ADD COLUMN IF NOT EXISTS output JSONB;
