//! Job storage in Postgres.
//!
//! Every statement goes through [`Postgres`], which knows the schema the jobs live in, so an
//! engine configured with a schema never writes anywhere else.
//!
//! Writes that record a job's outcome are fenced on the claim they belong to:
//! `WHERE id = $1 AND state = 'executing' AND claims = $2`. A run whose job was rescued,
//! cancelled or retried in the meantime (and claimed again, perhaps at the same attempt) finds no
//! row to update, and its result is dropped rather than overwriting the newer state.

use crate::Job;
use chrono::{DateTime, Utc};
use sqlx::{FromRow, Row};
use std::sync::Arc;

mod runs;
mod saga;

/// Postgres-backed job storage, optionally in a schema other than the connection's default.
#[derive(Clone, Debug)]
pub struct Postgres {
    pub pool: Arc<sqlx::PgPool>,
    schema: Option<String>,
}

impl Postgres {
    pub fn new(pool: sqlx::PgPool) -> Self {
        Self {
            pool: Arc::new(pool),
            schema: None,
        }
    }

    /// Keep jobs in `schema` rather than the connection's search path.
    ///
    /// Panics unless `schema` is [valid](crate::migrations::is_valid_schema).
    pub fn with_schema(mut self, schema: impl Into<String>) -> Self {
        self.schema = Some(crate::migrations::checked_schema(schema));
        self
    }

    /// The schema jobs are kept in, when one is set.
    pub fn schema(&self) -> Option<&str> {
        self.schema.as_deref()
    }

    pub fn pool(&self) -> &sqlx::PgPool {
        &self.pool
    }

    /// The channel the jobs table notifies when jobs become available: `{schema}.ishikari_insert`,
    /// for the schema set, else the one `ishikari_jobs` is found in on the search path.
    pub(crate) async fn channel(&self) -> Result<String, sqlx::Error> {
        let schema = match &self.schema {
            Some(schema) => schema.clone(),
            None => sqlx::query_scalar(
                "SELECT n.nspname::text FROM pg_class c \
                 JOIN pg_namespace n ON n.oid = c.relnamespace \
                 WHERE c.oid = to_regclass('ishikari_jobs')",
            )
            .fetch_optional(&*self.pool)
            .await?
            .ok_or_else(|| {
                sqlx::Error::Configuration("no ishikari_jobs table on the search path".into())
            })?,
        };
        Ok(format!("{schema}.ishikari_insert"))
    }

    /// A table or type name, qualified with the schema when one is set.
    pub(crate) fn name(&self, name: &str) -> String {
        qualified(self.schema.as_deref(), name)
    }

    /// Mark up to `limit` available jobs in `queue` as executing by `node` and return them. The
    /// claim is committed before the rows are read as jobs, so one that can't be is discarded
    /// with why, rather than leaving the batch executing with no run.
    pub(crate) async fn claim(
        &self,
        queue: &str,
        node: &str,
        limit: i32,
    ) -> Result<Vec<Job>, sqlx::Error> {
        if limit <= 0 {
            return Ok(vec![]);
        }
        let (jobs, queues) = (self.name("ishikari_jobs"), self.name("ishikari_queues"));
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
            WITH subset AS (
                SELECT id
                FROM {jobs}
                WHERE state = 'available'
                  AND queue = $1
                  AND attempt < max_attempts
                  AND NOT EXISTS (SELECT 1 FROM {queues}
                                  WHERE name = $1 AND paused_at IS NOT NULL)
                ORDER BY priority ASC, scheduled_at ASC, id ASC
                LIMIT $2
                FOR UPDATE SKIP LOCKED
            )
            UPDATE {jobs} AS j
            SET state = 'executing',
                {release_executing},
                attempted_at = now(),
                attempted_by = array_append(coalesce(j.attempted_by, ARRAY[]::text[]), $3),
                attempt = j.attempt + 1,
                claims = j.claims + 1
            FROM subset
            WHERE j.id = subset.id
            RETURNING j.id, j.state, j.queue, j.worker, j.args, j.errors, j.attempt,
                j.max_attempts, j.priority,
                array_remove(coalesce(j.tags, ARRAY[]::varchar[]), NULL) AS tags,
                j.meta, j.attempted_by, j.inserted_at, j.scheduled_at, j.attempted_at,
                j.completed_at, j.discarded_at, j.cancelled_at, j.workflow_id, j.claims
            "#,
            release_executing = release("'executing'", "j."),
        )))
        .bind(queue)
        .bind(limit)
        .bind(node)
        .fetch_all(&*self.pool)
        .await?;
        let mut claimed = Vec::with_capacity(rows.len());
        for row in rows {
            // Tags another producer left NULL (or with NULLs in them) were read as none, above.
            match Job::from_row(&row) {
                Ok(job) => claimed.push(job),
                Err(e) => {
                    if let Err(write) = self.discard_unreadable(&row, &e).await {
                        tracing::error!(error = %write, "failed to discard a claimed row that can't be read as a job; it stays executing until its node stops");
                    }
                }
            }
        }
        Ok(claimed)
    }

    /// Discard a claimed row that can't be read as a job, with `why`.
    async fn discard_unreadable(
        &self,
        row: &sqlx::postgres::PgRow,
        why: &sqlx::Error,
    ) -> Result<(), sqlx::Error> {
        let (id, attempt, claims): (i64, i32, i64) = (
            row.try_get("id")?,
            row.try_get("attempt")?,
            row.try_get("claims")?,
        );
        tracing::error!(id, error = %why, "a claimed row can't be read as a job; discarding it");
        let jobs = self.name("ishikari_jobs");
        let error = format!("its row couldn't be read as a job: {why}");
        let mut tx = self.pool.begin().await?;
        let done: Option<Option<i64>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "UPDATE {jobs} SET state = 'discarded', discarded_at = now(), {release}, \
                 errors = errors || $3::jsonb \
             WHERE id = $1 AND state = 'executing' AND claims = $2 RETURNING workflow_id",
            release = release("'discarded'", ""),
        )))
        .bind(id)
        .bind(claims)
        .bind(error_record(attempt, ErrorKind::Error, &error))
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(workflow_id) = done {
            self.after_failed(&mut tx, id, workflow_id).await?;
        }
        tx.commit().await
    }

    /// Record a successful run, and in the same transaction release the jobs that were waiting
    /// only on it (and complete its workflow when it was the last step). False when the job had
    /// moved on.
    pub(crate) async fn complete(
        &self,
        job: &Job,
        output: Option<&serde_json::Value>,
    ) -> Result<bool, sqlx::Error> {
        let jobs = self.name("ishikari_jobs");
        let mut tx = self.pool.begin().await?;
        let done: Option<Option<i64>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "UPDATE {jobs} SET state = 'completed', completed_at = now(), output = $3, {release} \
             WHERE id = $1 AND state = 'executing' AND claims = $2 RETURNING workflow_id",
            release = release("'completed'", ""),
        )))
        .bind(job.id)
        .bind(job.claims)
        .bind(output)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(workflow_id) = done else {
            return Ok(false);
        };
        self.after_completed(&mut tx, job.id, workflow_id).await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Record a failed run: retryable at `retry_at`, or discarded when it was the last attempt.
    /// One statement, so a crash can't leave a job half-failed. False when the job had moved
    /// on.
    pub(crate) async fn error(
        &self,
        job: &Job,
        kind: ErrorKind,
        error: &str,
        retry_at: DateTime<Utc>,
    ) -> Result<bool, sqlx::Error> {
        let jobs = self.name("ishikari_jobs");
        let mut tx = self.pool.begin().await?;
        let done: Option<(String, Option<i64>)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            r#"
            UPDATE {jobs}
            SET state = CASE WHEN attempt >= max_attempts THEN 'discarded' ELSE 'retryable' END
                          ::{state},
                discarded_at = CASE WHEN attempt >= max_attempts THEN now() END,
                {release},
                errors = errors || $3::jsonb,
                scheduled_at = CASE WHEN attempt >= max_attempts THEN scheduled_at ELSE $4 END
            WHERE id = $1 AND state = 'executing' AND claims = $2
            RETURNING state::text, workflow_id
            "#,
            state = self.name("ishikari_job_state"),
            release = release(
                "CASE WHEN attempt >= max_attempts THEN 'discarded' ELSE 'retryable' END",
                ""
            ),
        )))
        .bind(job.id)
        .bind(job.claims)
        .bind(error_record(job.attempt, kind, error))
        .bind(retry_at)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((state, workflow_id)) = done else {
            return Ok(false);
        };
        if state == "discarded" {
            self.after_failed(&mut tx, job.id, workflow_id).await?;
        }
        tx.commit().await?;
        Ok(true)
    }

    /// Record that the run cancelled its job. False when the job had moved on.
    pub(crate) async fn cancel(
        &self,
        job: &Job,
        reason: Option<&str>,
    ) -> Result<bool, sqlx::Error> {
        let jobs = self.name("ishikari_jobs");
        let reason: Vec<serde_json::Value> = reason
            .map(|r| error_record(job.attempt, ErrorKind::Cancelled, r))
            .into_iter()
            .collect();
        let mut tx = self.pool.begin().await?;
        let done: Option<Option<i64>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "UPDATE {jobs} SET state = 'cancelled', cancelled_at = now(), {release}, \
                 errors = errors || $3::jsonb[] \
             WHERE id = $1 AND state = 'executing' AND claims = $2 RETURNING workflow_id",
            release = release("'cancelled'", ""),
        )))
        .bind(job.id)
        .bind(job.claims)
        .bind(reason)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(workflow_id) = done else {
            return Ok(false);
        };
        self.after_failed(&mut tx, job.id, workflow_id).await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Put the job back to run again in `seconds` (at most [`Backoff::MAX_DELAY`]), without
    /// using up an attempt. False when the job had moved on.
    pub(crate) async fn snooze(&self, job: &Job, seconds: u64) -> Result<bool, sqlx::Error> {
        let jobs = self.name("ishikari_jobs");
        let seconds = seconds.min(crate::Backoff::MAX_DELAY.as_secs());
        let done = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {jobs} SET state = 'scheduled', {release}, \
                 scheduled_at = now() + $3 * interval '1 second', max_attempts = max_attempts + 1 \
             WHERE id = $1 AND state = 'executing' AND claims = $2",
            release = release("'scheduled'", ""),
        )))
        .bind(job.id)
        .bind(job.claims)
        .bind(seconds as i64)
        .execute(&*self.pool)
        .await?;
        Ok(done.rows_affected() == 1)
    }

    /// After `id` completed: mark what depended on it satisfied, make available the dependents
    /// with nothing left to wait for, and complete the workflow when every job in it has (a
    /// saga moves on instead: see `saga.rs`). The dependents are locked first, so two upstreams
    /// finishing at once can't both leave the shared dependent waiting; the workflow is locked
    /// before its check for the same reason.
    async fn after_completed(
        &self,
        tx: &mut sqlx::PgConnection,
        id: i64,
        workflow_id: Option<i64>,
    ) -> Result<(), sqlx::Error> {
        let (jobs, deps) = (
            self.name("ishikari_jobs"),
            self.name("ishikari_job_dependencies"),
        );
        let dependents: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "UPDATE {deps} SET state = 'satisfied' \
             WHERE depends_on_job_id = $1 AND state = 'pending' RETURNING job_id"
        )))
        .bind(id)
        .fetch_all(&mut *tx)
        .await?;
        if !dependents.is_empty() {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT id FROM {jobs} WHERE id = ANY($1) ORDER BY id FOR UPDATE"
            )))
            .bind(&dependents)
            .execute(&mut *tx)
            .await?;
            let released = sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {jobs} AS j SET state = 'available', scheduled_at = now(), {release} \
                 WHERE j.id = ANY($1) AND j.state IN ('pending', 'scheduled') \
                   AND NOT EXISTS (SELECT 1 FROM {deps} d \
                                   WHERE d.job_id = j.id AND d.state <> 'satisfied')",
                release = release("'available'", "j."),
            )))
            .bind(&dependents)
            .execute(&mut *tx)
            .await?;
            if released.rows_affected() > 0 {
                tracing::debug!(
                    id,
                    released = released.rows_affected(),
                    "released dependents"
                );
            }
        }
        if let Some(workflow_id) = workflow_id {
            let workflows = self.name("ishikari_workflows");
            // Taken last, after the job rows. The last steps' completions wait here for each
            // other, so the last one's check sees every other step completed.
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT 1 FROM {workflows} WHERE id = $1 FOR NO KEY UPDATE"
            )))
            .bind(workflow_id)
            .execute(&mut *tx)
            .await?;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {workflows} SET state = 'completed', completed_at = now() \
                 WHERE id = $1 AND state = 'running' \
                   AND NOT EXISTS (SELECT 1 FROM {jobs} WHERE workflow_id = $1 AND state <> 'completed')"
            )))
            .bind(workflow_id)
            .execute(&mut *tx)
            .await?;
            self.advance_saga(tx, workflow_id).await?;
        }
        Ok(())
    }

    /// After `id` was discarded or cancelled: everything that depends on it, directly or not,
    /// can never run, so its dependencies are marked failed and those jobs cancelled. A workflow
    /// that isn't a saga is marked failed; a saga rolls back, or its rollback moves on. A node
    /// of a definition's run fails its run (see `runs.rs`).
    async fn after_failed(
        &self,
        tx: &mut sqlx::PgConnection,
        id: i64,
        workflow_id: Option<i64>,
    ) -> Result<(), sqlx::Error> {
        let (jobs, deps) = (
            self.name("ishikari_jobs"),
            self.name("ishikari_job_dependencies"),
        );
        let downstream: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            r#"
            WITH RECURSIVE down(id) AS (
                SELECT job_id FROM {deps} WHERE depends_on_job_id = $1
                UNION
                SELECT d.job_id FROM {deps} d JOIN down ON d.depends_on_job_id = down.id
            )
            SELECT id FROM down ORDER BY id
            "#
        )))
        .bind(id)
        .fetch_all(&mut *tx)
        .await?;
        if !downstream.is_empty() {
            let mut failed = downstream.clone();
            failed.push(id);
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {deps} SET state = 'failed' \
                 WHERE depends_on_job_id = ANY($1) AND state = 'pending'"
            )))
            .bind(&failed)
            .execute(&mut *tx)
            .await?;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {jobs} SET state = 'cancelled', cancelled_at = now(), {release} \
                 WHERE id = ANY($1) AND state IN ('pending', 'scheduled')",
                release = release("'cancelled'", ""),
            )))
            .bind(&downstream)
            .execute(&mut *tx)
            .await?;
        }
        if let Some(workflow_id) = workflow_id {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {workflows} SET state = 'failed', completed_at = now() \
                 WHERE id = $1 AND state = 'running' \
                   AND NOT EXISTS (SELECT 1 FROM {saga} WHERE workflow_id = $1)",
                workflows = self.name("ishikari_workflows"),
                saga = self.name("ishikari_saga_steps"),
            )))
            .bind(workflow_id)
            .execute(&mut *tx)
            .await?;
            self.advance_saga(tx, workflow_id).await?;
            self.fail_node_run(tx, id).await?;
        }
        Ok(())
    }

    /// Run a job again as soon as it can: a discarded, cancelled or retryable job starts over
    /// (its attempts reset, its errors kept), an executing one is given back (the interrupted
    /// attempt refunded; if its run is still going, its result is dropped), and a scheduled one
    /// runs now. A workflow step whose upstreams haven't all completed waits for them again,
    /// the steps its failure cancelled wait again too, and its workflow is running again, as is
    /// the definition run of a node's job.
    ///
    /// A saga's step runs again only while the saga is running, and a compensation only once
    /// its rollback has reached it: retrying one that failed resumes the rollback. Returns false
    /// when the job is pending (as a parked compensation is), available, completed or missing,
    /// or is a saga's job that can't run again.
    pub async fn retry_job(&self, id: i64) -> Result<bool, sqlx::Error> {
        let (jobs, deps, steps, workflows) = (
            self.name("ishikari_jobs"),
            self.name("ishikari_job_dependencies"),
            self.name("ishikari_saga_steps"),
            self.name("ishikari_workflows"),
        );
        let mut tx = self.pool.begin().await?;
        let found: Option<Option<i64>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            r#"
            UPDATE {jobs} AS j
            SET state = CASE WHEN EXISTS (SELECT 1 FROM {deps} d
                                          WHERE d.job_id = j.id AND d.state <> 'satisfied')
                             THEN 'pending' ELSE 'available' END::{state},
                attempt = CASE j.state WHEN 'executing' THEN j.attempt - 1
                                       WHEN 'scheduled' THEN j.attempt
                                       ELSE 0 END,
                scheduled_at = now(),
                discarded_at = NULL,
                cancelled_at = NULL
            WHERE j.id = $1 AND j.state IN ('discarded', 'cancelled', 'retryable', 'executing', 'scheduled')
              AND NOT EXISTS (SELECT 1 FROM {steps} s JOIN {workflows} w ON w.id = s.workflow_id
                              WHERE s.job_id = j.id AND w.state <> 'running')
              AND NOT EXISTS (SELECT 1 FROM {steps} s
                              WHERE s.compensation_job_id = j.id
                                AND s.state NOT IN ('compensating', 'compensation_failed'))
            RETURNING j.workflow_id
            "#,
            state = self.name("ishikari_job_state"),
        )))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(workflow_id) = found else {
            return Ok(false);
        };
        // What its failure cancelled waits again.
        let downstream: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            r#"
            WITH RECURSIVE down(id) AS (
                SELECT job_id FROM {deps} WHERE depends_on_job_id = $1
                UNION
                SELECT d.job_id FROM {deps} d JOIN down ON d.depends_on_job_id = down.id
            )
            SELECT id FROM down
            "#
        )))
        .bind(id)
        .fetch_all(&mut *tx)
        .await?;
        if !downstream.is_empty() {
            let mut upstreams = downstream.clone();
            upstreams.push(id);
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {deps} SET state = 'pending' \
                 WHERE depends_on_job_id = ANY($1) AND state = 'failed'"
            )))
            .bind(&upstreams)
            .execute(&mut *tx)
            .await?;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {jobs} SET state = 'pending', cancelled_at = NULL \
                 WHERE id = ANY($1) AND state = 'cancelled'"
            )))
            .bind(&downstream)
            .execute(&mut *tx)
            .await?;
        }
        if let Some(workflow_id) = workflow_id {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {workflows} SET state = 'running', completed_at = NULL \
                 WHERE id = $1 AND state IN ('failed', 'cancelled') \
                   AND NOT EXISTS (SELECT 1 FROM {steps} WHERE workflow_id = $1)"
            )))
            .bind(workflow_id)
            .execute(&mut *tx)
            .await?;
            self.revive_node_run(&mut tx, id).await?;
            // A failed compensation: its saga's rollback resumes.
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT 1 FROM {workflows} WHERE id = $1 FOR NO KEY UPDATE"
            )))
            .bind(workflow_id)
            .execute(&mut *tx)
            .await?;
            let resumed = sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {steps} SET state = 'compensating' \
                 WHERE compensation_job_id = $1 AND state = 'compensation_failed'"
            )))
            .bind(id)
            .execute(&mut *tx)
            .await?;
            if resumed.rows_affected() > 0 {
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "UPDATE {workflows} SET state = 'compensating', completed_at = NULL \
                     WHERE id = $1 AND state = 'failed'"
                )))
                .bind(workflow_id)
                .execute(&mut *tx)
                .await?;
            }
        }
        tx.commit().await?;
        Ok(true)
    }

    /// The job `id`, if there is one.
    pub async fn job(&self, id: i64) -> Result<Option<Job>, sqlx::Error> {
        let jobs = self.name("ishikari_jobs");
        // Tags another producer left NULL (or with NULLs in them) are read as none, as in claim.
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT id, state, queue, worker, args, errors, attempt, max_attempts, priority, \
                 array_remove(coalesce(tags, ARRAY[]::varchar[]), NULL) AS tags, meta, \
                 attempted_by, inserted_at, scheduled_at, attempted_at, completed_at, \
                 discarded_at, cancelled_at, workflow_id, claims, output \
             FROM {jobs} WHERE id = $1"
        )))
        .bind(id)
        .fetch_optional(&*self.pool)
        .await
    }

    /// The output the job `id` completed with ([`Complete::output`](crate::Complete::output)), as
    /// a `T`: none while it hasn't completed, when it returned none, or when it's missing (pruned).
    /// An output that doesn't fit `T` is a [decode error](sqlx::Error::Decode).
    pub async fn job_output<T: serde::de::DeserializeOwned>(
        &self,
        id: i64,
    ) -> Result<Option<T>, sqlx::Error> {
        crate::Backend::job_output_value(self, id)
            .await?
            .map(serde_json::from_value)
            .transpose()
            .map_err(|e| sqlx::Error::Decode(Box::new(e)))
    }

    /// Cancel a job that hasn't finished (waiting, available, scheduled, retryable or
    /// executing; an executing run's result is dropped), and everything that depends on it. A
    /// saga's step cancelled rolls the saga back; to cancel a saga without dropping a running
    /// step's result, see [`Postgres::cancel_saga`]. Returns false when the job had already
    /// finished or is missing.
    pub async fn cancel_job(&self, id: i64, reason: Option<&str>) -> Result<bool, sqlx::Error> {
        let jobs = self.name("ishikari_jobs");
        let mut tx = self.pool.begin().await?;
        let found: Option<(i32, Option<i64>)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT attempt, workflow_id FROM {jobs} WHERE id = $1 \
               AND state IN ('pending', 'available', 'scheduled', 'retryable', 'executing') \
             FOR UPDATE"
        )))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((attempt, workflow_id)) = found else {
            return Ok(false);
        };
        let reason: Vec<serde_json::Value> = reason
            .map(|r| error_record(attempt, ErrorKind::Cancelled, r))
            .into_iter()
            .collect();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {jobs} SET state = 'cancelled', cancelled_at = now(), {release}, \
                 errors = errors || $2::jsonb[] \
             WHERE id = $1",
            release = release("'cancelled'", ""),
        )))
        .bind(id)
        .bind(reason)
        .execute(&mut *tx)
        .await?;
        self.after_failed(&mut tx, id, workflow_id).await?;
        tx.commit().await?;
        Ok(true)
    }

    /// Pause `queue`: no node claims its jobs until it's [resumed](Postgres::resume_queue).
    /// They stay as they are, so jobs inserted, staged or retried into it wait as available;
    /// jobs already running finish. The pause is kept in the database (`ishikari_queues`), so it
    /// holds on every node, for engines started later too, until it's resumed. A queue needn't
    /// have jobs, or be run by any engine, to be paused.
    ///
    /// A claim already under way when the pause commits may still start its jobs; none starts
    /// after. Returns false when the queue was already paused.
    pub async fn pause_queue(&self, queue: &str) -> Result<bool, sqlx::Error> {
        let queues = self.name("ishikari_queues");
        let paused = sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {queues} AS q (name, paused_at) VALUES ($1, now()) \
             ON CONFLICT (name) DO UPDATE SET paused_at = now(), updated_at = now() \
             WHERE q.paused_at IS NULL"
        )))
        .bind(queue)
        .execute(&*self.pool)
        .await?;
        Ok(paused.rows_affected() > 0)
    }

    /// Resume a [paused](Postgres::pause_queue) queue: its jobs are claimed again, at once by
    /// engines listening for available jobs, else at their queue's next poll. Returns false when
    /// the queue wasn't paused.
    pub async fn resume_queue(&self, queue: &str) -> Result<bool, sqlx::Error> {
        let (queues, channel) = (self.name("ishikari_queues"), self.channel().await?);
        let resumed: Option<i32> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            r#"
            WITH resumed AS (
                UPDATE {queues} SET paused_at = NULL, updated_at = now()
                WHERE name = $1 AND paused_at IS NOT NULL
                RETURNING name
            )
            SELECT 1 FROM resumed, pg_notify($2, json_build_object('queue', resumed.name)::text)
            "#
        )))
        .bind(queue)
        .bind(channel)
        .fetch_optional(&*self.pool)
        .await?;
        Ok(resumed.is_some())
    }

    /// Whether `queue` is [paused](Postgres::pause_queue).
    pub async fn is_queue_paused(&self, queue: &str) -> Result<bool, sqlx::Error> {
        let queues = self.name("ishikari_queues");
        sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS (SELECT 1 FROM {queues} WHERE name = $1 AND paused_at IS NOT NULL)"
        )))
        .bind(queue)
        .fetch_one(&*self.pool)
        .await
    }

    /// The [paused](Postgres::pause_queue) queues, in order of their names.
    pub async fn paused_queues(&self) -> Result<Vec<PausedQueue>, sqlx::Error> {
        let queues = self.name("ishikari_queues");
        let rows: Vec<(String, DateTime<Utc>)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT name, paused_at FROM {queues} WHERE paused_at IS NOT NULL ORDER BY name"
        )))
        .fetch_all(&*self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(queue, paused_at)| PausedQueue { queue, paused_at })
            .collect())
    }

    /// Delete up to `limit` finished jobs (completed, cancelled or discarded) older than
    /// `older_than`, keeping jobs whose workflow hasn't finished, and remove their dependency
    /// rows. Then delete finished workflows left without jobs. Returns how many jobs were
    /// deleted.
    pub(crate) async fn prune(
        &self,
        older_than: std::time::Duration,
        limit: i64,
    ) -> Result<usize, sqlx::Error> {
        let (jobs, deps, workflows) = (
            self.name("ishikari_jobs"),
            self.name("ishikari_job_dependencies"),
            self.name("ishikari_workflows"),
        );
        let mut tx = self.pool.begin().await?;
        let deleted: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            r#"
            WITH doomed AS (
                SELECT j.id FROM {jobs} j
                WHERE j.state IN ('completed', 'cancelled', 'discarded')
                  AND coalesce(j.completed_at, j.cancelled_at, j.discarded_at, j.inserted_at)
                      < now() - $1 * interval '1 millisecond'
                  AND (j.workflow_id IS NULL OR EXISTS (
                        SELECT 1 FROM {workflows} w
                        WHERE w.id = j.workflow_id
                          AND w.state IN ('completed', 'failed', 'cancelled', 'compensated')))
                ORDER BY j.id
                LIMIT $2
                FOR UPDATE SKIP LOCKED
            )
            DELETE FROM {jobs} WHERE id IN (SELECT id FROM doomed) RETURNING id
            "#
        )))
        .bind(older_than.as_millis() as i64)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        if !deleted.is_empty() {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM {deps} WHERE job_id = ANY($1) OR depends_on_job_id = ANY($1)"
            )))
            .bind(&deleted)
            .execute(&mut *tx)
            .await?;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "DELETE FROM {workflows} w \
                 WHERE w.state IN ('completed', 'failed', 'cancelled', 'compensated') \
                   AND NOT EXISTS (SELECT 1 FROM {jobs} j WHERE j.workflow_id = w.id)"
            )))
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(deleted.len())
    }

    /// Make up to `limit` scheduled and retryable jobs that are due available. Returns how many.
    pub(crate) async fn stage(&self, limit: i32) -> Result<usize, sqlx::Error> {
        let jobs = self.name("ishikari_jobs");
        let staged = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
            WITH due AS (
                SELECT id
                FROM {jobs}
                WHERE state IN ('scheduled', 'retryable')
                  AND scheduled_at <= now()
                  -- A workflow step from before the pending state waits for its dependencies.
                  AND NOT EXISTS (
                      SELECT 1 FROM {deps} d
                      WHERE d.job_id = {jobs}.id AND d.state <> 'satisfied')
                ORDER BY scheduled_at, id
                LIMIT $1
                FOR UPDATE SKIP LOCKED
            )
            UPDATE {jobs} AS j
            SET state = 'available', {release}
            FROM due
            WHERE j.id = due.id
            "#,
            deps = self.name("ishikari_job_dependencies"),
            release = release("'available'", "j."),
        )))
        .bind(limit)
        .execute(&*self.pool)
        .await?;
        Ok(staged.rows_affected() as usize)
    }
}

impl Postgres {
    /// Record that `node` is alive and which queues it runs.
    pub(crate) async fn heartbeat(&self, node: &str, queues: &[String]) -> Result<(), sqlx::Error> {
        let nodes = self.name("ishikari_nodes");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "INSERT INTO {nodes} (name, queues) VALUES ($1, $2) \
             ON CONFLICT (name) DO UPDATE SET heartbeat_at = now(), queues = EXCLUDED.queues"
        )))
        .bind(node)
        .bind(queues)
        .execute(&*self.pool)
        .await?;
        Ok(())
    }

    /// Put interrupted jobs, given as (id, claims), back to available with the attempt
    /// refunded. Jobs that moved on meanwhile are left alone. Returns how many were put back.
    pub(crate) async fn give_back(&self, jobs: &[(i64, i64)]) -> Result<usize, sqlx::Error> {
        let table = self.name("ishikari_jobs");
        let (ids, claims): (Vec<i64>, Vec<i64>) = jobs.iter().copied().unzip();
        let done = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {table} AS j SET state = 'available', attempt = j.attempt - 1, {release} \
             FROM unnest($1::bigint[], $2::bigint[]) AS r(id, claims) \
             WHERE j.id = r.id AND j.state = 'executing' AND j.claims = r.claims",
            release = release("'available'", "j."),
        )))
        .bind(ids)
        .bind(claims)
        .execute(&*self.pool)
        .await?;
        Ok(done.rows_affected() as usize)
    }

    /// Of the claimed jobs `(id, claims)`, those no longer executing under that claim, with
    /// whether they were cancelled (rather than rescued, retried or deleted).
    pub(crate) async fn moved_on(
        &self,
        jobs: &[(i64, i64)],
    ) -> Result<Vec<(i64, i64, bool)>, sqlx::Error> {
        let table = self.name("ishikari_jobs");
        let (ids, claims): (Vec<i64>, Vec<i64>) = jobs.iter().copied().unzip();
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT r.id, r.claims, coalesce(j.state::text = 'cancelled', false) \
             FROM unnest($1::bigint[], $2::bigint[]) AS r(id, claims) \
             LEFT JOIN {table} AS j ON j.id = r.id \
             WHERE j.id IS NULL OR j.state::text <> 'executing' OR j.claims <> r.claims"
        )))
        .bind(ids)
        .bind(claims)
        .fetch_all(&*self.pool)
        .await
    }

    /// Remove `node`'s row (it is shutting down), and rows of nodes silent for a day.
    pub(crate) async fn forget_node(&self, node: &str) -> Result<(), sqlx::Error> {
        let nodes = self.name("ishikari_nodes");
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM {nodes} WHERE name = $1 OR heartbeat_at < now() - interval '1 day'"
        )))
        .bind(node)
        .execute(&*self.pool)
        .await?;
        Ok(())
    }

    /// Give back jobs whose node stopped: executing for longer than `node_timeout` on a node
    /// that hasn't heartbeated within it (or isn't known), or claimed by a node that didn't
    /// record itself (an older ishikari) more than `unowned_after` ago. Each becomes retryable
    /// with a "rescued" error, or discarded when it has no attempts left, failing the definition
    /// run of a node's job discarded (even one its node completed before it stopped) in the same
    /// transaction. Returns the rescued jobs' ids with the node they were taken from.
    pub(crate) async fn rescue(
        &self,
        node_timeout: std::time::Duration,
        unowned_after: std::time::Duration,
    ) -> Result<Vec<(i64, String)>, sqlx::Error> {
        let jobs = self.name("ishikari_jobs");
        let nodes = self.name("ishikari_nodes");
        let mut tx = self.pool.begin().await?;
        let rescued: Vec<(i64, String, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            r#"
            WITH lost AS (
                SELECT j.id, coalesce(j.attempted_by[cardinality(j.attempted_by)], 'unknown') AS node
                FROM {jobs} j
                WHERE j.state = 'executing'
                  AND (
                    (j.attempted_by IS NOT NULL
                     AND j.attempted_at < now() - $1 * interval '1 millisecond'
                     AND NOT EXISTS (
                        SELECT 1 FROM {nodes} n
                        WHERE n.name = j.attempted_by[cardinality(j.attempted_by)]
                          AND n.heartbeat_at > now() - $1 * interval '1 millisecond'))
                    OR (j.attempted_by IS NULL
                        AND j.attempted_at < now() - $2 * interval '1 millisecond')
                  )
                FOR UPDATE OF j SKIP LOCKED
            )
            UPDATE {jobs} AS j
            SET state = CASE WHEN j.attempt >= j.max_attempts THEN 'discarded' ELSE 'retryable' END
                          ::{state},
                discarded_at = CASE WHEN j.attempt >= j.max_attempts THEN now() END,
                {release},
                scheduled_at = now(),
                errors = j.errors || jsonb_build_object(
                    'attempt', j.attempt,
                    'at', now(),
                    'kind', 'rescued',
                    'error', 'rescued: node ' || lost.node || ' stopped heartbeating')
            FROM lost
            WHERE j.id = lost.id
            RETURNING j.id, lost.node, j.state = 'discarded'
            "#,
            state = self.name("ishikari_job_state"),
            release = release(
                "CASE WHEN j.attempt >= j.max_attempts THEN 'discarded' ELSE 'retryable' END",
                "j."
            ),
        )))
        .bind(node_timeout.as_millis() as i64)
        .bind(unowned_after.as_millis() as i64)
        .fetch_all(&mut *tx)
        .await?;
        for (id, _, discarded) in &rescued {
            if *discarded {
                self.fail_node_run(&mut tx, *id).await?;
            }
        }
        tx.commit().await?;
        Ok(rescued
            .into_iter()
            .map(|(id, node, _)| (id, node))
            .collect())
    }
}

/// Why an attempt ended without completing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorKind {
    /// The worker returned an error.
    Error,
    /// The worker panicked.
    Panic,
    /// The worker ran past its timeout.
    Timeout,
    /// The job's node stopped and it was given back.
    Rescued,
    /// The worker cancelled the job.
    Cancelled,
}

impl ErrorKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            ErrorKind::Error => "error",
            ErrorKind::Panic => "panic",
            ErrorKind::Timeout => "timeout",
            ErrorKind::Rescued => "rescued",
            ErrorKind::Cancelled => "cancelled",
        }
    }
}

/// An entry of a job's `errors`: `{attempt, at, kind, error}`. A NUL is left out of the
/// error: Postgres refuses one in jsonb, and the outcome couldn't be written.
/// A [paused](Postgres::pause_queue) queue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PausedQueue {
    /// The queue's name.
    pub queue: String,
    /// When it was paused.
    pub paused_at: DateTime<Utc>,
}

pub(crate) fn error_record(attempt: i32, kind: ErrorKind, error: &str) -> serde_json::Value {
    serde_json::json!({
        "attempt": attempt,
        "at": Utc::now(),
        "kind": kind.as_str(),
        "error": error.replace('\0', ""),
    })
}

impl From<sqlx::PgPool> for Postgres {
    fn from(pool: sqlx::PgPool) -> Self {
        Self::new(pool)
    }
}

impl From<Arc<sqlx::PgPool>> for Postgres {
    fn from(pool: Arc<sqlx::PgPool>) -> Self {
        Self { pool, schema: None }
    }
}

/// `unique_key = …`: keep the job's unique key when `new_state` (an SQL text expression, using
/// the row's old values) is one of its unique states, release it otherwise. `p` qualifies the
/// columns (`"j."` in an aliased update).
fn release(new_state: &str, p: &str) -> String {
    format!(
        "unique_key = CASE WHEN ({new_state})::text = ANY({p}unique_states::text[]) \
         THEN {p}unique_key END"
    )
}

/// `schema.name`, or `name` when no schema is set.
pub(crate) fn qualified(schema: Option<&str>, name: &str) -> String {
    match schema {
        Some(schema) => format!("{schema}.{name}"),
        None => name.to_string(),
    }
}

impl crate::Backend for Postgres {
    type Db = sqlx::Postgres;

    fn schema(&self) -> Option<&str> {
        Postgres::schema(self)
    }

    fn pool(&self) -> &sqlx::PgPool {
        Postgres::pool(self)
    }

    fn with_schema(self, schema: String) -> Self {
        Postgres::with_schema(self, schema)
    }

    fn insert_with<'c, J, A>(
        job: J,
        opts: crate::InsertOpts,
        conn: A,
    ) -> futures::future::BoxFuture<'c, Result<crate::Inserted, sqlx::Error>>
    where
        J: std::fmt::Debug + serde::Serialize + crate::Worker + Send + Sync + 'static,
        A: sqlx::Acquire<'c, Database = sqlx::Postgres> + Send + 'c,
    {
        crate::insert_with(job, opts, conn)
    }

    fn create_workflow<'a>(
        conn: &'a mut sqlx::PgConnection,
        name: &'a str,
        metadata: serde_json::Value,
        schema: Option<&'a str>,
    ) -> futures::future::BoxFuture<'a, crate::workflows::Result<crate::workflows::Workflow>> {
        Box::pin(crate::workflows::Workflow::create(
            conn, name, metadata, schema,
        ))
    }

    fn insert_step<'a>(
        conn: &'a mut sqlx::PgConnection,
        schema: Option<&'a str>,
        row: &'a crate::insert::Row,
        state: crate::JobState,
        workflow_id: i64,
    ) -> futures::future::BoxFuture<'a, Result<Job, sqlx::Error>> {
        Box::pin(async move {
            crate::insert::insert_row(conn, schema, row, Some((state, Some(workflow_id))))
                .await
                .map(crate::Inserted::into_job)
        })
    }

    fn add_dependency<'a>(
        conn: &'a mut sqlx::PgConnection,
        schema: Option<&'a str>,
        job_id: i64,
        depends_on_job_id: i64,
    ) -> futures::future::BoxFuture<'a, Result<(), sqlx::Error>> {
        Box::pin(async move {
            crate::dependencies::Dependencies::add(conn, job_id, depends_on_job_id, schema)
                .await
                .map_err(|e| match e {
                    crate::workflows::Error::Database(e) => e,
                    other => sqlx::Error::Protocol(other.to_string()),
                })
        })
    }

    async fn claim(&self, queue: &str, node: &str, limit: i32) -> Result<Vec<Job>, sqlx::Error> {
        Postgres::claim(self, queue, node, limit).await
    }

    async fn complete(
        &self,
        job: &Job,
        output: Option<&serde_json::Value>,
    ) -> Result<bool, sqlx::Error> {
        Postgres::complete(self, job, output).await
    }

    async fn error(
        &self,
        job: &Job,
        kind: ErrorKind,
        error: &str,
        retry_at: DateTime<Utc>,
    ) -> Result<bool, sqlx::Error> {
        Postgres::error(self, job, kind, error, retry_at).await
    }

    async fn cancel(&self, job: &Job, reason: Option<&str>) -> Result<bool, sqlx::Error> {
        Postgres::cancel(self, job, reason).await
    }

    async fn snooze(&self, job: &Job, seconds: u64) -> Result<bool, sqlx::Error> {
        Postgres::snooze(self, job, seconds).await
    }

    async fn prune(
        &self,
        older_than: std::time::Duration,
        limit: i64,
    ) -> Result<usize, sqlx::Error> {
        Postgres::prune(self, older_than, limit).await
    }

    async fn stage(&self, limit: i32) -> Result<usize, sqlx::Error> {
        Postgres::stage(self, limit).await
    }

    async fn retry_job(&self, id: i64) -> Result<bool, sqlx::Error> {
        Postgres::retry_job(self, id).await
    }

    async fn job(&self, id: i64) -> Result<Option<Job>, sqlx::Error> {
        Postgres::job(self, id).await
    }

    async fn job_output_value(&self, id: i64) -> Result<Option<serde_json::Value>, sqlx::Error> {
        let jobs = self.name("ishikari_jobs");
        let output: Option<Option<serde_json::Value>> = sqlx::query_scalar(sqlx::AssertSqlSafe(
            format!("SELECT output FROM {jobs} WHERE id = $1"),
        ))
        .bind(id)
        .fetch_optional(&*self.pool)
        .await?;
        Ok(output.flatten())
    }

    async fn cancel_job(&self, id: i64, reason: Option<&str>) -> Result<bool, sqlx::Error> {
        Postgres::cancel_job(self, id, reason).await
    }

    async fn pause_queue(&self, queue: &str) -> Result<bool, sqlx::Error> {
        Postgres::pause_queue(self, queue).await
    }

    async fn resume_queue(&self, queue: &str) -> Result<bool, sqlx::Error> {
        Postgres::resume_queue(self, queue).await
    }

    async fn paused_queues(&self) -> Result<Vec<PausedQueue>, sqlx::Error> {
        Postgres::paused_queues(self).await
    }

    async fn heartbeat(&self, node: &str, queues: &[String]) -> Result<(), sqlx::Error> {
        Postgres::heartbeat(self, node, queues).await
    }

    async fn give_back(&self, jobs: &[(i64, i64)]) -> Result<usize, sqlx::Error> {
        Postgres::give_back(self, jobs).await
    }

    async fn moved_on(&self, jobs: &[(i64, i64)]) -> Result<Vec<(i64, i64, bool)>, sqlx::Error> {
        Postgres::moved_on(self, jobs).await
    }

    async fn forget_node(&self, node: &str) -> Result<(), sqlx::Error> {
        Postgres::forget_node(self, node).await
    }

    async fn rescue(
        &self,
        node_timeout: std::time::Duration,
        unowned_after: std::time::Duration,
    ) -> Result<Vec<(i64, String)>, sqlx::Error> {
        Postgres::rescue(self, node_timeout, unowned_after).await
    }

    async fn listen(
        self: Arc<Self>,
        wakes: std::collections::HashMap<String, Arc<tokio::sync::Notify>>,
    ) {
        crate::engine::listener(self, wakes).await
    }

    fn start_resolver(&self, every: std::time::Duration) -> tokio::task::JoinHandle<()> {
        let mut resolver = crate::dependencies::DependencyResolver::new(self.pool.clone(), every);
        if let Some(schema) = &self.schema {
            resolver = resolver.schema(schema);
        }
        resolver.start()
    }

    async fn run_crons(
        self: Arc<Self>,
        crons: Arc<Vec<crate::Cron>>,
        every: std::time::Duration,
        catch_up: std::time::Duration,
    ) {
        crate::engine::cron_task(self, crons, every, catch_up).await
    }
}
