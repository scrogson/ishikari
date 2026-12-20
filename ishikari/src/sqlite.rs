//! Job storage in SQLite, for one host: an embedded app, a CLI, a desktop app, tests or a small
//! deployment. Processes on the same machine can share the file; a fleet needs [`Postgres`].
//!
//! SQLite has one writer, so claiming needs no `SKIP LOCKED`: a statement that picks and updates
//! rows is atomic by itself. Claim fencing stays (`state = 'executing' AND claims = n`), as it
//! protects a run's outcome from a rescue or retry that happened while it ran. Waking queues
//! can't use `LISTEN`: [`Sqlite`] watches `PRAGMA data_version`, which changes whenever another
//! connection (of this process or another) commits, and wakes every queue then.
//!
//! The schema is `schema.sql`, applied by [`Sqlite::migrate`]. Timestamps are integer
//! microseconds, and arrays and objects are JSON text.
//!
//! An engine's own [`Cron`](crate::Cron)s run here as on Postgres; entries kept with
//! [`Crons`](crate::Crons) are Postgres-only.

use crate::{Backend, ErrorKind, InsertOpts, Inserted, Job, JobState, PausedQueue, Worker};
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use serde::Serialize;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteRow};
use sqlx::{Acquire, Connection, Row, SqliteConnection, SqlitePool};
use std::{collections::HashMap, fmt::Debug, str::FromStr, sync::Arc, time::Duration};
use tokio::{sync::Notify, task::JoinHandle};
use tracing::debug;

/// The Postgres version this schema matches, kept in `PRAGMA user_version`.
const SCHEMA_VERSION: i64 = 13;

/// How often a connection checks whether another one has written.
const WATCH_EVERY: Duration = Duration::from_millis(50);

/// SQLite-backed job storage.
#[derive(Clone, Debug)]
pub struct Sqlite {
    pool: Arc<SqlitePool>,
}

impl Sqlite {
    /// Storage on `pool`. Its connections should use WAL and a busy timeout, as
    /// [`Sqlite::connect`]'s do; without them concurrent writers fail with `SQLITE_BUSY`.
    pub fn new(pool: SqlitePool) -> Self {
        Self {
            pool: Arc::new(pool),
        }
    }

    /// Open (creating it if need be) the database at `url`: a path or `sqlite:` URL. Uses WAL and
    /// a busy timeout, and enforces foreign keys.
    pub async fn connect(url: &str) -> Result<Self, sqlx::Error> {
        let options = SqliteConnectOptions::from_str(url)?
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .busy_timeout(Duration::from_secs(5))
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(8)
            .connect_with(options)
            .await?;
        Ok(Self::new(pool))
    }

    /// Create or update the tables (idempotent).
    pub async fn migrate(&self) -> Result<(), sqlx::Error> {
        let mut conn = self.pool.acquire().await?;
        sqlx::raw_sql(include_str!("sqlite/schema.sql"))
            .execute(&mut *conn)
            .await?;
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "PRAGMA user_version = {SCHEMA_VERSION}"
        )))
        .execute(&mut *conn)
        .await?;
        Ok(())
    }

    /// The pool the storage runs on.
    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    /// A transaction that takes the write lock at once, so it can't fail halfway when another
    /// connection writes first.
    async fn write_tx(&self) -> Result<sqlx::Transaction<'_, sqlx::Sqlite>, sqlx::Error> {
        self.pool.begin_with("BEGIN IMMEDIATE").await
    }

    /// Whether a job is paused out of being claimed.
    pub async fn is_queue_paused(&self, queue: &str) -> Result<bool, sqlx::Error> {
        sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM ishikari_queues WHERE name = ?1 AND paused_at IS NOT NULL)",
        )
        .bind(queue)
        .fetch_one(&*self.pool)
        .await
    }
}

fn us(at: DateTime<Utc>) -> i64 {
    at.timestamp_micros()
}

fn now_us() -> i64 {
    us(Utc::now())
}

fn from_us(us: i64) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(us).unwrap_or(DateTime::<Utc>::MAX_UTC)
}

fn decode<T: serde::de::DeserializeOwned>(text: &str) -> Result<T, sqlx::Error> {
    serde_json::from_str(text).map_err(|e| sqlx::Error::Decode(Box::new(e)))
}

fn json_text(value: &impl Serialize) -> Result<String, sqlx::Error> {
    serde_json::to_string(value).map_err(|e| sqlx::Error::Encode(Box::new(e)))
}

/// The job columns, as `job_from_row` reads them.
const COLUMNS: &str = "id, state, queue, worker, args, errors, attempt, max_attempts, priority, \
    tags, meta, attempted_by, inserted_at, scheduled_at, attempted_at, completed_at, \
    discarded_at, cancelled_at, workflow_id, claims, output";

fn job_from_row(row: &SqliteRow) -> Result<Job, sqlx::Error> {
    let state: String = row.try_get("state")?;
    let text = |column: &str| -> Result<Option<String>, sqlx::Error> { row.try_get(column) };
    let at = |column: &str| -> Result<Option<DateTime<Utc>>, sqlx::Error> {
        Ok(row.try_get::<Option<i64>, _>(column)?.map(from_us))
    };
    Ok(Job {
        id: row.try_get("id")?,
        state: state
            .parse::<JobState>()
            .map_err(|e| sqlx::Error::Decode(e.into()))?,
        queue: row.try_get("queue")?,
        worker: row.try_get("worker")?,
        args: decode(&row.try_get::<String, _>("args")?)?,
        errors: decode(&row.try_get::<String, _>("errors")?)?,
        attempt: row.try_get("attempt")?,
        max_attempts: row.try_get("max_attempts")?,
        priority: row.try_get("priority")?,
        tags: decode(&row.try_get::<String, _>("tags")?)?,
        meta: text("meta")?.map(|t| decode(&t)).transpose()?,
        attempted_by: text("attempted_by")?.map(|t| decode(&t)).transpose()?,
        inserted_at: from_us(row.try_get("inserted_at")?),
        scheduled_at: from_us(row.try_get("scheduled_at")?),
        attempted_at: at("attempted_at")?,
        completed_at: at("completed_at")?,
        discarded_at: at("discarded_at")?,
        cancelled_at: at("cancelled_at")?,
        workflow_id: row.try_get("workflow_id")?,
        claims: row.try_get("claims")?,
        output: text("output")?.map(|t| decode(&t)).transpose()?,
    })
}

/// `unique_key = …`: keep the job's unique key when `new_state` (an SQL expression, using the
/// row's old values) is one of its unique states, release it otherwise.
fn release(new_state: &str) -> String {
    format!(
        "unique_key = CASE WHEN EXISTS (SELECT 1 FROM json_each(unique_states) \
         WHERE value = ({new_state})) THEN unique_key END"
    )
}

/// An error record for `attempt`, as text.
fn error_text(attempt: i32, kind: ErrorKind, error: &str) -> Result<String, sqlx::Error> {
    json_text(&crate::engine::error_record(attempt, kind, error))
}

/// `(id, claims)` pairs as a JSON array of pairs, read with `json_each`.
fn pairs(jobs: &[(i64, i64)]) -> Result<String, sqlx::Error> {
    json_text(&jobs)
}

impl Sqlite {
    /// Discard a claimed row that can't be read as a job, with why.
    async fn discard_unreadable(
        &self,
        row: &SqliteRow,
        why: &sqlx::Error,
    ) -> Result<(), sqlx::Error> {
        let (id, attempt, claims): (i64, i32, i64) = (
            row.try_get("id")?,
            row.try_get("attempt")?,
            row.try_get("claims")?,
        );
        tracing::error!(id, error = %why, "a claimed row can't be read as a job; discarding it");
        let error = error_text(
            attempt,
            ErrorKind::Error,
            &format!("its row couldn't be read as a job: {why}"),
        )?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE ishikari_jobs SET state = 'discarded', discarded_at = ?4, {release}, \
                 errors = json_insert(errors, '$[#]', json(?3)) \
             WHERE id = ?1 AND state = 'executing' AND claims = ?2",
            release = release("'discarded'"),
        )))
        .bind(id)
        .bind(claims)
        .bind(error)
        .bind(now_us())
        .execute(&*self.pool)
        .await?;
        Ok(())
    }
}

impl Sqlite {
    /// After `id` completed: mark what depended on it satisfied, make available the dependents
    /// with nothing left to wait for, and complete the workflow when every job in it has.
    async fn after_completed(
        tx: &mut SqliteConnection,
        id: i64,
        workflow_id: Option<i64>,
    ) -> Result<(), sqlx::Error> {
        let now = now_us();
        let dependents: Vec<i64> = sqlx::query_scalar(
            "UPDATE ishikari_job_dependencies SET state = 'satisfied' \
             WHERE depends_on_job_id = ?1 AND state = 'pending' RETURNING job_id",
        )
        .bind(id)
        .fetch_all(&mut *tx)
        .await?;
        if !dependents.is_empty() {
            let released = sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE ishikari_jobs SET state = 'available', scheduled_at = ?2, {release} \
                 WHERE id IN (SELECT value FROM json_each(?1)) \
                   AND state IN ('pending', 'scheduled') \
                   AND NOT EXISTS (SELECT 1 FROM ishikari_job_dependencies d \
                                   WHERE d.job_id = ishikari_jobs.id AND d.state <> 'satisfied')",
                release = release("'available'"),
            )))
            .bind(json_text(&dependents)?)
            .bind(now)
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
            sqlx::query(
                "UPDATE ishikari_workflows SET state = 'completed', completed_at = ?2 \
                 WHERE id = ?1 AND state = 'running' \
                   AND NOT EXISTS (SELECT 1 FROM ishikari_jobs \
                                   WHERE workflow_id = ?1 AND state <> 'completed')",
            )
            .bind(workflow_id)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        Ok(())
    }

    /// After `id` was discarded or cancelled: everything that depends on it, directly or not,
    /// can never run, so its dependencies are marked failed and those jobs cancelled, and its
    /// workflow is marked failed.
    async fn after_failed(
        tx: &mut SqliteConnection,
        id: i64,
        workflow_id: Option<i64>,
    ) -> Result<(), sqlx::Error> {
        let now = now_us();
        let downstream: Vec<i64> = sqlx::query_scalar(
            "WITH RECURSIVE down(id) AS ( \
                 SELECT job_id FROM ishikari_job_dependencies WHERE depends_on_job_id = ?1 \
                 UNION \
                 SELECT d.job_id FROM ishikari_job_dependencies d \
                 JOIN down ON d.depends_on_job_id = down.id) \
             SELECT id FROM down ORDER BY id",
        )
        .bind(id)
        .fetch_all(&mut *tx)
        .await?;
        if !downstream.is_empty() {
            let mut failed = downstream.clone();
            failed.push(id);
            sqlx::query(
                "UPDATE ishikari_job_dependencies SET state = 'failed' \
                 WHERE depends_on_job_id IN (SELECT value FROM json_each(?1)) \
                   AND state = 'pending'",
            )
            .bind(json_text(&failed)?)
            .execute(&mut *tx)
            .await?;
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE ishikari_jobs SET state = 'cancelled', cancelled_at = ?2, {release} \
                 WHERE id IN (SELECT value FROM json_each(?1)) \
                   AND state IN ('pending', 'scheduled')",
                release = release("'cancelled'"),
            )))
            .bind(json_text(&downstream)?)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        if let Some(workflow_id) = workflow_id {
            sqlx::query(
                "UPDATE ishikari_workflows SET state = 'failed', completed_at = ?2 \
                 WHERE id = ?1 AND state = 'running'",
            )
            .bind(workflow_id)
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        Ok(())
    }
}

impl Sqlite {
    /// The safety-net sweep behind each job's own outcome write (see the Postgres
    /// `DependencyResolver`): what a job left behind, such as one rescued and discarded, whose
    /// dependents still wait. Marks dependencies by their upstream's state, releases the jobs
    /// with every dependency satisfied, cancels those with a failed one, and ends the workflows
    /// whose jobs have all ended. One write transaction, so no lock is needed against other nodes.
    pub async fn resolve(&self) -> Result<(), sqlx::Error> {
        let now = now_us();
        let mut tx = self.write_tx().await?;
        sqlx::query(
            "UPDATE ishikari_job_dependencies SET state = 'satisfied' \
             WHERE state = 'pending' AND depends_on_job_id IN \
                   (SELECT id FROM ishikari_jobs WHERE state = 'completed')",
        )
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE ishikari_job_dependencies SET state = 'failed' \
             WHERE state = 'pending' AND depends_on_job_id IN \
                   (SELECT id FROM ishikari_jobs WHERE state IN ('discarded', 'cancelled'))",
        )
        .execute(&mut *tx)
        .await?;
        let released = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE ishikari_jobs SET state = 'available', scheduled_at = ?1, {release} \
             WHERE state IN ('pending', 'scheduled') \
               AND EXISTS (SELECT 1 FROM ishikari_job_dependencies d \
                           WHERE d.job_id = ishikari_jobs.id) \
               AND NOT EXISTS (SELECT 1 FROM ishikari_job_dependencies d \
                               WHERE d.job_id = ishikari_jobs.id \
                                 AND d.state IN ('pending', 'failed'))",
            release = release("'available'"),
        )))
        .bind(now)
        .execute(&mut *tx)
        .await?;
        if released.rows_affected() > 0 {
            tracing::info!(
                released = released.rows_affected(),
                "released jobs with satisfied dependencies"
            );
        }
        let cancelled: Vec<Option<i64>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "UPDATE ishikari_jobs SET state = 'cancelled', cancelled_at = ?1, {release} \
             WHERE state IN ('pending', 'scheduled') \
               AND EXISTS (SELECT 1 FROM ishikari_job_dependencies d \
                           WHERE d.job_id = ishikari_jobs.id AND d.state = 'failed') \
             RETURNING workflow_id",
            release = release("'cancelled'"),
        )))
        .bind(now)
        .fetch_all(&mut *tx)
        .await?;
        if !cancelled.is_empty() {
            tracing::info!(
                cancelled = cancelled.len(),
                "cancelled jobs with failed dependencies"
            );
        }
        sqlx::query(
            "UPDATE ishikari_workflows SET state = 'failed', completed_at = ?1 \
             WHERE state = 'running' AND EXISTS (SELECT 1 FROM ishikari_jobs j \
                 WHERE j.workflow_id = ishikari_workflows.id \
                   AND j.state IN ('discarded', 'cancelled'))",
        )
        .bind(now)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "UPDATE ishikari_workflows SET state = 'completed', completed_at = ?1 \
             WHERE state = 'running' \
               AND EXISTS (SELECT 1 FROM ishikari_jobs j \
                           WHERE j.workflow_id = ishikari_workflows.id) \
               AND NOT EXISTS (SELECT 1 FROM ishikari_jobs j \
                               WHERE j.workflow_id = ishikari_workflows.id \
                                 AND j.state <> 'completed')",
        )
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await
    }
}

impl Backend for Sqlite {
    type Db = sqlx::Sqlite;

    fn schema(&self) -> Option<&str> {
        None
    }

    fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    fn with_schema(self, _schema: String) -> Self {
        panic!("SQLite has no schemas: use a database file of its own")
    }

    fn insert_with<'c, J, A>(
        job: J,
        opts: InsertOpts,
        conn: A,
    ) -> BoxFuture<'c, Result<Inserted, sqlx::Error>>
    where
        J: Debug + Serialize + Worker + Send + Sync + 'static,
        A: Acquire<'c, Database = sqlx::Sqlite> + Send + 'c,
    {
        let row = crate::insert::Row::new(&job, &opts);
        Box::pin(async move {
            let row = row?;
            let mut conn = conn.acquire().await?;
            insert_row(&mut conn, &row, None).await
        })
    }

    fn create_workflow<'a>(
        conn: &'a mut SqliteConnection,
        name: &'a str,
        metadata: serde_json::Value,
        schema: Option<&'a str>,
    ) -> BoxFuture<'a, crate::workflows::Result<crate::workflows::Workflow>> {
        debug_assert!(schema.is_none(), "SQLite has no schemas");
        Box::pin(async move {
            let row = sqlx::query(
                "INSERT INTO ishikari_workflows (name, state, metadata, inserted_at) \
                 VALUES (?1, 'running', ?2, ?3) \
                 RETURNING id, name, state, metadata, inserted_at, completed_at",
            )
            .bind(name)
            .bind(json_text(&metadata)?)
            .bind(now_us())
            .fetch_one(&mut *conn)
            .await?;
            let state: String = row.try_get("state")?;
            Ok(crate::workflows::Workflow {
                id: row.try_get("id")?,
                name: row.try_get("name")?,
                state: crate::workflows::WorkflowState::parse(&state).unwrap_or_default(),
                metadata: decode(&row.try_get::<String, _>("metadata")?)?,
                inserted_at: from_us(row.try_get("inserted_at")?),
                completed_at: row.try_get::<Option<i64>, _>("completed_at")?.map(from_us),
            })
        })
    }

    fn insert_step<'a>(
        conn: &'a mut SqliteConnection,
        _schema: Option<&'a str>,
        row: &'a crate::insert::Row,
        state: JobState,
        workflow_id: i64,
    ) -> BoxFuture<'a, Result<Job, sqlx::Error>> {
        Box::pin(async move {
            insert_row(conn, row, Some((state, Some(workflow_id))))
                .await
                .map(Inserted::into_job)
        })
    }

    fn add_dependency<'a>(
        conn: &'a mut SqliteConnection,
        _schema: Option<&'a str>,
        job_id: i64,
        depends_on_job_id: i64,
    ) -> BoxFuture<'a, Result<(), sqlx::Error>> {
        Box::pin(async move {
            sqlx::query(
                "INSERT INTO ishikari_job_dependencies (job_id, depends_on_job_id, state) \
                 VALUES (?1, ?2, 'pending')",
            )
            .bind(job_id)
            .bind(depends_on_job_id)
            .execute(&mut *conn)
            .await?;
            Ok(())
        })
    }

    async fn claim(&self, queue: &str, node: &str, limit: i32) -> Result<Vec<Job>, sqlx::Error> {
        if limit <= 0 {
            return Ok(vec![]);
        }
        // One statement picks and updates, which SQLite runs under its write lock.
        let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
            r#"
            UPDATE ishikari_jobs
            SET state = 'executing',
                {release},
                attempted_at = ?4,
                attempted_by = json_insert(coalesce(attempted_by, '[]'), '$[#]', ?3),
                attempt = attempt + 1,
                claims = claims + 1
            WHERE id IN (
                SELECT id FROM ishikari_jobs
                WHERE state = 'available'
                  AND queue = ?1
                  AND attempt < max_attempts
                  AND NOT EXISTS (SELECT 1 FROM ishikari_queues
                                  WHERE name = ?1 AND paused_at IS NOT NULL)
                ORDER BY priority ASC, scheduled_at ASC, id ASC
                LIMIT ?2)
            RETURNING {COLUMNS}
            "#,
            release = release("'executing'"),
        )))
        .bind(queue)
        .bind(limit)
        .bind(node)
        .bind(now_us())
        .fetch_all(&*self.pool)
        .await?;
        let mut claimed = Vec::with_capacity(rows.len());
        for row in &rows {
            match job_from_row(row) {
                Ok(job) => claimed.push(job),
                Err(e) => {
                    if let Err(write) = self.discard_unreadable(row, &e).await {
                        tracing::error!(error = %write, "failed to discard a claimed row that can't be read as a job; it stays executing until its node stops");
                    }
                }
            }
        }
        // RETURNING has no order.
        claimed.sort_by_key(|j| (j.priority, j.scheduled_at, j.id));
        Ok(claimed)
    }

    async fn complete(
        &self,
        job: &Job,
        output: Option<&serde_json::Value>,
    ) -> Result<bool, sqlx::Error> {
        let mut tx = self.write_tx().await?;
        let done: Option<Option<i64>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "UPDATE ishikari_jobs SET state = 'completed', completed_at = ?3, output = ?4, {release} \
             WHERE id = ?1 AND state = 'executing' AND claims = ?2 RETURNING workflow_id",
            release = release("'completed'"),
        )))
        .bind(job.id)
        .bind(job.claims)
        .bind(now_us())
        .bind(output.map(json_text).transpose()?)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(workflow_id) = done else {
            return Ok(false);
        };
        Self::after_completed(&mut tx, job.id, workflow_id).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn error(
        &self,
        job: &Job,
        kind: ErrorKind,
        error: &str,
        retry_at: DateTime<Utc>,
    ) -> Result<bool, sqlx::Error> {
        let last = "attempt >= max_attempts";
        let mut tx = self.write_tx().await?;
        let done: Option<(String, Option<i64>)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            r#"
            UPDATE ishikari_jobs
            SET state = CASE WHEN {last} THEN 'discarded' ELSE 'retryable' END,
                discarded_at = CASE WHEN {last} THEN ?5 END,
                {release},
                errors = json_insert(errors, '$[#]', json(?3)),
                scheduled_at = CASE WHEN {last} THEN scheduled_at ELSE ?4 END
            WHERE id = ?1 AND state = 'executing' AND claims = ?2
            RETURNING state, workflow_id
            "#,
            release = release(&format!(
                "CASE WHEN {last} THEN 'discarded' ELSE 'retryable' END"
            )),
        )))
        .bind(job.id)
        .bind(job.claims)
        .bind(error_text(job.attempt, kind, error)?)
        .bind(us(retry_at))
        .bind(now_us())
        .fetch_optional(&mut *tx)
        .await?;
        let Some((state, workflow_id)) = done else {
            return Ok(false);
        };
        if state == "discarded" {
            Self::after_failed(&mut tx, job.id, workflow_id).await?;
        }
        tx.commit().await?;
        Ok(true)
    }

    async fn cancel(&self, job: &Job, reason: Option<&str>) -> Result<bool, sqlx::Error> {
        let reason = reason
            .map(|r| error_text(job.attempt, ErrorKind::Cancelled, r))
            .transpose()?;
        let mut tx = self.write_tx().await?;
        let done: Option<Option<i64>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "UPDATE ishikari_jobs SET state = 'cancelled', cancelled_at = ?4, {release}, \
                 errors = CASE WHEN ?3 IS NULL THEN errors \
                          ELSE json_insert(errors, '$[#]', json(?3)) END \
             WHERE id = ?1 AND state = 'executing' AND claims = ?2 RETURNING workflow_id",
            release = release("'cancelled'"),
        )))
        .bind(job.id)
        .bind(job.claims)
        .bind(reason)
        .bind(now_us())
        .fetch_optional(&mut *tx)
        .await?;
        let Some(workflow_id) = done else {
            return Ok(false);
        };
        Self::after_failed(&mut tx, job.id, workflow_id).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn snooze(&self, job: &Job, seconds: u64) -> Result<bool, sqlx::Error> {
        let seconds = seconds.min(crate::Backoff::MAX_DELAY.as_secs()) as i64;
        let done = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE ishikari_jobs SET state = 'scheduled', {release}, \
                 scheduled_at = ?3 + ?4 * 1000000, max_attempts = max_attempts + 1 \
             WHERE id = ?1 AND state = 'executing' AND claims = ?2",
            release = release("'scheduled'"),
        )))
        .bind(job.id)
        .bind(job.claims)
        .bind(now_us())
        .bind(seconds)
        .execute(&*self.pool)
        .await?;
        Ok(done.rows_affected() == 1)
    }

    async fn prune(&self, older_than: Duration, limit: i64) -> Result<usize, sqlx::Error> {
        let cutoff = now_us() - older_than.as_micros().min(i64::MAX as u128) as i64;
        let mut tx = self.write_tx().await?;
        // A workflow's jobs go once the workflow is over, so it's never left with part of them.
        let deleted: Vec<i64> = sqlx::query_scalar(
            "DELETE FROM ishikari_jobs WHERE id IN ( \
                 SELECT j.id FROM ishikari_jobs j \
                 WHERE j.state IN ('completed', 'cancelled', 'discarded') \
                   AND coalesce(j.completed_at, j.cancelled_at, j.discarded_at, j.inserted_at) < ?1 \
                   AND (j.workflow_id IS NULL OR EXISTS ( \
                         SELECT 1 FROM ishikari_workflows w \
                         WHERE w.id = j.workflow_id \
                           AND w.state IN ('completed', 'failed', 'cancelled', 'compensated'))) \
                 ORDER BY j.id LIMIT ?2) \
             RETURNING id",
        )
        .bind(cutoff)
        .bind(limit)
        .fetch_all(&mut *tx)
        .await?;
        if !deleted.is_empty() {
            sqlx::query(
                "DELETE FROM ishikari_job_dependencies \
                 WHERE job_id IN (SELECT value FROM json_each(?1)) \
                    OR depends_on_job_id IN (SELECT value FROM json_each(?1))",
            )
            .bind(json_text(&deleted)?)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "DELETE FROM ishikari_workflows \
                 WHERE state IN ('completed', 'failed', 'cancelled', 'compensated') \
                   AND NOT EXISTS (SELECT 1 FROM ishikari_jobs j \
                                   WHERE j.workflow_id = ishikari_workflows.id)",
            )
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(deleted.len())
    }

    async fn stage(&self, limit: i32) -> Result<usize, sqlx::Error> {
        let done = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE ishikari_jobs SET state = 'available', {release} \
             WHERE id IN (SELECT id FROM ishikari_jobs \
                          WHERE state IN ('scheduled', 'retryable') AND scheduled_at <= ?1 \
                            AND NOT EXISTS (SELECT 1 FROM ishikari_job_dependencies d \
                                            WHERE d.job_id = ishikari_jobs.id \
                                              AND d.state <> 'satisfied') \
                          ORDER BY scheduled_at, id LIMIT ?2)",
            release = release("'available'"),
        )))
        .bind(now_us())
        .bind(limit)
        .execute(&*self.pool)
        .await?;
        Ok(done.rows_affected() as usize)
    }

    async fn retry_job(&self, id: i64) -> Result<bool, sqlx::Error> {
        let now = now_us();
        let mut tx = self.write_tx().await?;
        let found: Option<Option<i64>> = sqlx::query_scalar(
            "UPDATE ishikari_jobs SET \
                 state = CASE WHEN EXISTS (SELECT 1 FROM ishikari_job_dependencies d \
                                           WHERE d.job_id = ishikari_jobs.id \
                                             AND d.state <> 'satisfied') \
                              THEN 'pending' ELSE 'available' END, \
                 attempt = CASE state WHEN 'executing' THEN attempt - 1 \
                                      WHEN 'scheduled' THEN attempt ELSE 0 END, \
                 scheduled_at = ?2, discarded_at = NULL, cancelled_at = NULL \
             WHERE id = ?1 \
               AND state IN ('discarded', 'cancelled', 'retryable', 'executing', 'scheduled') \
             RETURNING workflow_id",
        )
        .bind(id)
        .bind(now)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(workflow_id) = found else {
            return Ok(false);
        };
        // What its failure cancelled waits again.
        let downstream: Vec<i64> = sqlx::query_scalar(
            "WITH RECURSIVE down(id) AS ( \
                 SELECT job_id FROM ishikari_job_dependencies WHERE depends_on_job_id = ?1 \
                 UNION \
                 SELECT d.job_id FROM ishikari_job_dependencies d \
                 JOIN down ON d.depends_on_job_id = down.id) \
             SELECT id FROM down",
        )
        .bind(id)
        .fetch_all(&mut *tx)
        .await?;
        if !downstream.is_empty() {
            let mut upstreams = downstream.clone();
            upstreams.push(id);
            sqlx::query(
                "UPDATE ishikari_job_dependencies SET state = 'pending' \
                 WHERE depends_on_job_id IN (SELECT value FROM json_each(?1)) \
                   AND state = 'failed'",
            )
            .bind(json_text(&upstreams)?)
            .execute(&mut *tx)
            .await?;
            sqlx::query(
                "UPDATE ishikari_jobs SET state = 'pending', cancelled_at = NULL \
                 WHERE id IN (SELECT value FROM json_each(?1)) AND state = 'cancelled'",
            )
            .bind(json_text(&downstream)?)
            .execute(&mut *tx)
            .await?;
        }
        if let Some(workflow_id) = workflow_id {
            sqlx::query(
                "UPDATE ishikari_workflows SET state = 'running', completed_at = NULL \
                 WHERE id = ?1 AND state IN ('failed', 'cancelled')",
            )
            .bind(workflow_id)
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(true)
    }

    async fn job(&self, id: i64) -> Result<Option<Job>, sqlx::Error> {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SELECT {COLUMNS} FROM ishikari_jobs WHERE id = ?1"
        )))
        .bind(id)
        .fetch_optional(&*self.pool)
        .await?
        .map(|row| job_from_row(&row))
        .transpose()
    }

    async fn job_output_value(&self, id: i64) -> Result<Option<serde_json::Value>, sqlx::Error> {
        let output: Option<Option<String>> =
            sqlx::query_scalar("SELECT output FROM ishikari_jobs WHERE id = ?1")
                .bind(id)
                .fetch_optional(&*self.pool)
                .await?;
        output.flatten().map(|t| decode(&t)).transpose()
    }

    async fn cancel_job(&self, id: i64, reason: Option<&str>) -> Result<bool, sqlx::Error> {
        let at = json_text(&Utc::now())?;
        let reason = reason.map(|r| r.replace('\0', ""));
        let mut tx = self.write_tx().await?;
        let done: Option<Option<i64>> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "UPDATE ishikari_jobs SET state = 'cancelled', cancelled_at = ?2, {release}, \
                 errors = CASE WHEN ?3 IS NULL THEN errors ELSE json_insert(errors, '$[#]', \
                     json_object('attempt', attempt, 'at', json(?4), 'kind', 'cancelled', \
                                 'error', ?3)) END \
             WHERE id = ?1 \
               AND state IN ('pending', 'available', 'scheduled', 'retryable', 'executing') \
             RETURNING workflow_id",
            release = release("'cancelled'"),
        )))
        .bind(id)
        .bind(now_us())
        .bind(reason)
        .bind(at)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(workflow_id) = done else {
            return Ok(false);
        };
        Self::after_failed(&mut tx, id, workflow_id).await?;
        tx.commit().await?;
        Ok(true)
    }

    async fn pause_queue(&self, queue: &str) -> Result<bool, sqlx::Error> {
        let paused = sqlx::query(
            "INSERT INTO ishikari_queues (name, paused_at, updated_at) VALUES (?1, ?2, ?2) \
             ON CONFLICT (name) DO UPDATE SET paused_at = ?2, updated_at = ?2 \
             WHERE ishikari_queues.paused_at IS NULL",
        )
        .bind(queue)
        .bind(now_us())
        .execute(&*self.pool)
        .await?;
        Ok(paused.rows_affected() > 0)
    }

    async fn resume_queue(&self, queue: &str) -> Result<bool, sqlx::Error> {
        let resumed = sqlx::query(
            "UPDATE ishikari_queues SET paused_at = NULL, updated_at = ?2 \
             WHERE name = ?1 AND paused_at IS NOT NULL",
        )
        .bind(queue)
        .bind(now_us())
        .execute(&*self.pool)
        .await?;
        Ok(resumed.rows_affected() > 0)
    }

    async fn paused_queues(&self) -> Result<Vec<PausedQueue>, sqlx::Error> {
        let rows: Vec<(String, i64)> = sqlx::query_as(
            "SELECT name, paused_at FROM ishikari_queues WHERE paused_at IS NOT NULL ORDER BY name",
        )
        .fetch_all(&*self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|(queue, paused_at)| PausedQueue {
                queue,
                paused_at: from_us(paused_at),
            })
            .collect())
    }

    async fn heartbeat(&self, node: &str, queues: &[String]) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO ishikari_nodes (name, queues, started_at, heartbeat_at) \
             VALUES (?1, ?2, ?3, ?3) \
             ON CONFLICT (name) DO UPDATE SET heartbeat_at = ?3, queues = excluded.queues",
        )
        .bind(node)
        .bind(json_text(&queues)?)
        .bind(now_us())
        .execute(&*self.pool)
        .await?;
        Ok(())
    }

    async fn give_back(&self, jobs: &[(i64, i64)]) -> Result<usize, sqlx::Error> {
        let done = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE ishikari_jobs SET state = 'available', attempt = attempt - 1, {release} \
             WHERE state = 'executing' AND EXISTS ( \
                 SELECT 1 FROM json_each(?1) r \
                 WHERE json_extract(r.value, '$[0]') = ishikari_jobs.id \
                   AND json_extract(r.value, '$[1]') = ishikari_jobs.claims)",
            release = release("'available'"),
        )))
        .bind(pairs(jobs)?)
        .execute(&*self.pool)
        .await?;
        Ok(done.rows_affected() as usize)
    }

    async fn moved_on(&self, jobs: &[(i64, i64)]) -> Result<Vec<(i64, i64, bool)>, sqlx::Error> {
        sqlx::query_as(
            "SELECT json_extract(r.value, '$[0]'), json_extract(r.value, '$[1]'), \
                    coalesce(j.state = 'cancelled', 0) \
             FROM json_each(?1) r \
             LEFT JOIN ishikari_jobs j ON j.id = json_extract(r.value, '$[0]') \
             WHERE j.id IS NULL OR j.state <> 'executing' \
                OR j.claims <> json_extract(r.value, '$[1]')",
        )
        .bind(pairs(jobs)?)
        .fetch_all(&*self.pool)
        .await
    }

    async fn forget_node(&self, node: &str) -> Result<(), sqlx::Error> {
        let day_ago = now_us() - 24 * 3600 * 1_000_000;
        sqlx::query("DELETE FROM ishikari_nodes WHERE name = ?1 OR heartbeat_at < ?2")
            .bind(node)
            .bind(day_ago)
            .execute(&*self.pool)
            .await?;
        Ok(())
    }

    async fn rescue(
        &self,
        node_timeout: Duration,
        unowned_after: Duration,
    ) -> Result<Vec<(i64, String)>, sqlx::Error> {
        let now = now_us();
        let ago = |d: Duration| now - d.as_micros().min(i64::MAX as u128 / 2) as i64;
        let last = "attempt >= max_attempts";
        let node = "coalesce(json_extract(attempted_by, '$[#-1]'), 'unknown')";
        let mut tx = self.write_tx().await?;
        let rescued: Vec<(i64, String)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            r#"
            UPDATE ishikari_jobs
            SET state = CASE WHEN {last} THEN 'discarded' ELSE 'retryable' END,
                discarded_at = CASE WHEN {last} THEN ?1 END,
                {release},
                scheduled_at = ?1,
                errors = json_insert(errors, '$[#]', json_object(
                    'attempt', attempt, 'at', json(?4), 'kind', 'rescued',
                    'error', 'rescued: node ' || {node} || ' stopped heartbeating'))
            WHERE state = 'executing'
              AND ((attempted_by IS NOT NULL
                    AND attempted_at < ?2
                    AND NOT EXISTS (SELECT 1 FROM ishikari_nodes n
                                    WHERE n.name = json_extract(attempted_by, '$[#-1]')
                                      AND n.heartbeat_at > ?2))
                   OR (attempted_by IS NULL AND attempted_at < ?3))
            RETURNING id, {node}
            "#,
            release = release(&format!(
                "CASE WHEN {last} THEN 'discarded' ELSE 'retryable' END"
            )),
        )))
        .bind(now)
        .bind(ago(node_timeout))
        .bind(ago(unowned_after))
        .bind(json_text(&Utc::now())?)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(rescued)
    }

    async fn listen(self: Arc<Self>, wakes: HashMap<String, Arc<Notify>>) {
        let wake_all = |wakes: &HashMap<String, Arc<Notify>>| {
            wakes.values().for_each(|wake| wake.notify_one());
        };
        let mut delay = Duration::from_millis(100);
        loop {
            // Its own connection: `data_version` changes only for writes by others.
            let mut conn = match SqliteConnection::connect_with(&self.pool.connect_options()).await
            {
                Ok(conn) => conn,
                Err(e) => {
                    tracing::warn!(error = %e, retry_in = ?delay, "failed to watch the database for available jobs; polling meanwhile");
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(30));
                    continue;
                }
            };
            delay = Duration::from_millis(100);
            wake_all(&wakes);
            let mut seen = None;
            loop {
                match sqlx::query_scalar::<_, i64>("PRAGMA data_version")
                    .fetch_one(&mut conn)
                    .await
                {
                    Ok(version) => {
                        if seen.is_some_and(|seen| seen != version) {
                            wake_all(&wakes);
                        }
                        seen = Some(version);
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "failed watching the database; reconnecting");
                        break;
                    }
                }
                tokio::time::sleep(WATCH_EVERY).await;
            }
        }
    }

    fn start_resolver(&self, every: Duration) -> JoinHandle<()> {
        let storage = self.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(every);
            loop {
                interval.tick().await;
                if let Err(e) = storage.resolve().await {
                    tracing::error!(error = %e, "dependency resolution failed");
                }
            }
        })
    }

    async fn run_crons(
        self: Arc<Self>,
        crons: Arc<Vec<crate::Cron>>,
        every: Duration,
        catch_up: Duration,
    ) {
        crate::engine::cron_task(self, crons, every, catch_up).await
    }
}

/// Insert one row, returning the existing job when its unique key is held.
async fn insert_row(
    conn: &mut sqlx::SqliteConnection,
    row: &crate::insert::Row,
    forced: Option<(JobState, Option<i64>)>,
) -> Result<Inserted, sqlx::Error> {
    let now = Utc::now();
    let scheduled = row.scheduled_at.map(us);
    let (forced, workflow_id) = match forced {
        Some((state, workflow_id)) => (Some(state), workflow_id),
        None => (None, None),
    };
    let state = forced.unwrap_or(match scheduled {
        Some(at) if at > us(now) => JobState::Scheduled,
        _ => JobState::Available,
    });
    let inserted = sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO ishikari_jobs (queue, worker, args, max_attempts, priority, tags, meta, \
             state, inserted_at, scheduled_at, unique_key, unique_states, workflow_id) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, coalesce(?10, ?9), ?11, ?12, ?13) \
         ON CONFLICT (unique_key) WHERE unique_key IS NOT NULL DO NOTHING \
         RETURNING {COLUMNS}"
    )))
    .bind(&row.queue)
    .bind(row.worker.as_ref())
    .bind(json_text(&row.args)?)
    .bind(row.max_attempts)
    .bind(row.priority)
    .bind(json_text(&row.tags)?)
    .bind(json_text(&row.meta)?)
    .bind(state.as_str())
    .bind(us(now))
    .bind(scheduled)
    .bind(&row.unique_key)
    .bind(row.unique_states.as_ref().map(json_text).transpose()?)
    .bind(workflow_id)
    .fetch_optional(&mut *conn)
    .await?;
    if let Some(inserted) = inserted {
        let job = job_from_row(&inserted)?;
        debug!(id = job.id, worker = %job.worker, queue = %job.queue, "job inserted");
        return Ok(Inserted::New(job));
    }
    let key = row.unique_key.as_ref().ok_or_else(|| {
        sqlx::Error::Protocol("a job without a unique key wasn't inserted".into())
    })?;
    let existing = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM ishikari_jobs WHERE unique_key = ?1"
    )))
    .bind(key)
    .fetch_one(&mut *conn)
    .await?;
    let job = job_from_row(&existing)?;
    debug!(id = job.id, worker = %job.worker, queue = %job.queue, "job not inserted: a duplicate");
    Ok(Inserted::Duplicate(job))
}

impl crate::cron::CronStore for Sqlite {
    async fn insert_cron_row(&self, row: crate::insert::Row) -> Result<Inserted, sqlx::Error> {
        let mut conn = self.pool.acquire().await?;
        insert_row(&mut conn, &row, None).await
    }

    async fn read_stored_crons(
        &self,
    ) -> Result<Vec<Result<crate::StoredCron, crate::UnreadableCron>>, sqlx::Error> {
        // `Crons` keeps entries in Postgres only, so there are none to read here.
        Ok(Vec::new())
    }

    async fn insert_stored_slot(
        &self,
        _cron: &crate::StoredCron,
        _slot: DateTime<Utc>,
    ) -> Result<Option<Inserted>, sqlx::Error> {
        // Never called: none are read (above). `None` reads as an entry since changed.
        Ok(None)
    }
}
