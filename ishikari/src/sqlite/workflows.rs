//! Workflows on SQLite: inserting [`Pipeline`](crate::workflows::Pipeline)s and
//! [`Dag`](crate::workflows::Dag)s, reading their progress, and what a step's end does to the
//! steps that wait for it, in the transaction that ends it:
//!
//! - completed: the steps waiting only on it are made available, and its workflow completes
//!   when every step has;
//! - discarded or cancelled: every step downstream of it is cancelled, and its workflow fails;
//! - retried: what its failure cancelled waits again, and its workflow runs again.
//!
//! The resolver's sweep ([`Sqlite::resolve_once`]) is the safety net for what a job left behind
//! (one rescued and discarded). SQLite has one writer, so it needs no lock of its own: its
//! writes are one `BEGIN IMMEDIATE` transaction, each guarded by the state it moves from, so two
//! engines on one file can both sweep.
//!
//! A [`Saga`](crate::workflows::Saga) moves on in the same transaction (`sagas.rs`): it isn't
//! failed or completed as a plain workflow is, and the sweep moves on sagas left behind too.

use super::{decode, from_us, json_text, now_us, release, Sqlite};
use crate::database::sealed::Store;
use crate::workflows::step::StepStart;
use crate::workflows::store::{Plan, SagaPlan};
use crate::workflows::{Result, StepProgress, Workflow, WorkflowProgress, WorkflowState};
use crate::JobState;
use futures::future::BoxFuture;
use sqlx::sqlite::SqliteRow;
use sqlx::{Connection, Row, SqliteConnection};

/// SQLite has no schemas: a job in one is refused rather than put where no engine on that
/// schema would look.
fn no_job_schema(schema: Option<&str>) -> std::result::Result<(), sqlx::Error> {
    match schema {
        Some(schema) => Err(sqlx::Error::Configuration(
            format!(
                "SQLite has no schemas, so a job can't be kept in {schema:?}: use a database \
                 file of its own"
            )
            .into(),
        )),
        None => Ok(()),
    }
}

/// SQLite has no schemas: a workflow in one is refused rather than put in the one database.
pub(super) fn no_schema(schema: Option<&str>) -> Result<()> {
    match schema {
        Some(schema) => Err(sqlx::Error::Configuration(
            format!(
                "SQLite has no schemas, so a workflow can't be kept in {schema:?}: use a \
                 database file of its own"
            )
            .into(),
        )
        .into()),
        None => Ok(()),
    }
}

pub(super) fn workflow_from_row(row: &SqliteRow) -> std::result::Result<Workflow, sqlx::Error> {
    Ok(Workflow {
        id: row.try_get("id")?,
        name: row.try_get("name")?,
        state: WorkflowState::parse(&row.try_get::<String, _>("state")?).unwrap_or_default(),
        metadata: decode(&row.try_get::<String, _>("metadata")?)?,
        inserted_at: from_us(row.try_get("inserted_at")?),
        completed_at: row.try_get::<Option<i64>, _>("completed_at")?.map(from_us),
    })
}

fn step_from_row(row: &SqliteRow) -> std::result::Result<StepProgress, sqlx::Error> {
    let at = |column: &str| -> std::result::Result<_, sqlx::Error> {
        Ok(row.try_get::<Option<i64>, _>(column)?.map(from_us))
    };
    Ok(StepProgress {
        name: row.try_get("name")?,
        job_id: row.try_get("job_id")?,
        worker: row.try_get("worker")?,
        state: row
            .try_get::<String, _>("state")?
            .parse::<JobState>()
            .map_err(|e| sqlx::Error::Decode(e.into()))?,
        attempt: row.try_get("attempt")?,
        max_attempts: row.try_get("max_attempts")?,
        errors: decode(&row.try_get::<String, _>("errors")?)?,
        depends_on: decode(&row.try_get::<String, _>("depends_on")?)?,
        inserted_at: from_us(row.try_get("inserted_at")?),
        scheduled_at: from_us(row.try_get("scheduled_at")?),
        attempted_at: at("attempted_at")?,
        completed_at: at("completed_at")?,
        discarded_at: at("discarded_at")?,
        cancelled_at: at("cancelled_at")?,
    })
}

pub(super) const WORKFLOW_COLUMNS: &str = "id, name, state, metadata, inserted_at, completed_at";

impl Store for sqlx::Sqlite {
    fn put_cron<'a>(
        conn: &'a mut SqliteConnection,
        schema: Option<&'a str>,
        entry: &'a crate::CronEntry,
    ) -> BoxFuture<'a, std::result::Result<crate::StoredCron, sqlx::Error>> {
        Box::pin(super::crons::put(conn, schema, entry))
    }

    fn delete_cron<'a>(
        conn: &'a mut SqliteConnection,
        schema: Option<&'a str>,
        name: &'a str,
    ) -> BoxFuture<'a, std::result::Result<bool, sqlx::Error>> {
        Box::pin(super::crons::delete(conn, schema, name))
    }

    fn set_cron_paused<'a>(
        conn: &'a mut SqliteConnection,
        schema: Option<&'a str>,
        name: &'a str,
        paused: bool,
    ) -> BoxFuture<'a, std::result::Result<bool, sqlx::Error>> {
        Box::pin(super::crons::set_paused(conn, schema, name, paused))
    }

    fn run_cron_now<'a>(
        conn: &'a mut SqliteConnection,
        schema: Option<&'a str>,
        name: &'a str,
    ) -> BoxFuture<'a, std::result::Result<Option<crate::Inserted>, sqlx::Error>> {
        Box::pin(super::crons::run_now(conn, schema, name))
    }

    fn read_crons<'a>(
        conn: &'a mut SqliteConnection,
        schema: Option<&'a str>,
        filter: crate::cron::Filter<'a>,
    ) -> BoxFuture<'a, crate::cron::ReadCrons> {
        Box::pin(super::crons::read(conn, schema, filter))
    }

    fn insert_row<'a>(
        conn: &'a mut SqliteConnection,
        schema: Option<&'a str>,
        row: crate::insert::Row,
    ) -> BoxFuture<'a, std::result::Result<crate::Inserted, sqlx::Error>> {
        Box::pin(async move {
            no_job_schema(schema)?;
            super::insert_row(conn, &row).await
        })
    }

    fn insert_rows<'a>(
        conn: &'a mut SqliteConnection,
        schema: Option<&'a str>,
        rows: Vec<crate::insert::Row>,
    ) -> BoxFuture<'a, std::result::Result<Vec<crate::Job>, sqlx::Error>> {
        Box::pin(async move {
            no_job_schema(schema)?;
            if rows.is_empty() {
                return Ok(vec![]);
            }
            // All or none: a transaction, or a savepoint of the caller's.
            let mut tx = conn.begin().await?;
            let mut inserted = Vec::with_capacity(rows.len());
            for row in &rows {
                if let crate::Inserted::New(job) = super::insert_row(&mut tx, row).await? {
                    inserted.push(job);
                }
            }
            tx.commit().await?;
            Ok(inserted)
        })
    }

    fn insert_plan(conn: &mut SqliteConnection, plan: Plan) -> BoxFuture<'_, Result<Workflow>> {
        Box::pin(async move {
            no_schema(plan.schema.as_deref())?;
            let now = now_us();
            // Its first statement writes, so it takes the write lock at once.
            let mut tx = conn.begin().await?;
            let row = sqlx::query(sqlx::AssertSqlSafe(format!(
                "INSERT INTO ishikari_workflows (name, state, metadata, inserted_at) \
                 VALUES (?1, 'running', ?2, ?3) RETURNING {WORKFLOW_COLUMNS}"
            )))
            .bind(&plan.name)
            .bind(json_text(&plan.metadata)?)
            .bind(now)
            .fetch_one(&mut *tx)
            .await?;
            let workflow = workflow_from_row(&row)?;
            let mut ids = Vec::with_capacity(plan.steps.len());
            for step in &plan.steps {
                ids.push(
                    insert_step_job(&mut tx, &step.row, step.start(), now, workflow.id).await?,
                );
            }
            for (step, &id) in plan.steps.iter().zip(&ids) {
                for &upstream in &step.upstreams {
                    sqlx::query(
                        "INSERT INTO ishikari_job_dependencies (job_id, depends_on_job_id, state) \
                         VALUES (?1, ?2, 'pending')",
                    )
                    .bind(id)
                    .bind(ids[upstream])
                    .execute(&mut *tx)
                    .await?;
                }
            }
            tx.commit().await?;
            Ok(workflow)
        })
    }

    fn insert_saga(conn: &mut SqliteConnection, plan: SagaPlan) -> BoxFuture<'_, Result<Workflow>> {
        Box::pin(super::sagas::insert(conn, plan))
    }

    fn read_progress<'a>(
        conn: &'a mut SqliteConnection,
        id: i64,
        schema: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Option<WorkflowProgress>>> {
        Box::pin(async move {
            no_schema(schema)?;
            let Some(row) = sqlx::query(sqlx::AssertSqlSafe(format!(
                "SELECT {WORKFLOW_COLUMNS} FROM ishikari_workflows WHERE id = ?1"
            )))
            .bind(id)
            .fetch_optional(&mut *conn)
            .await?
            else {
                return Ok(None);
            };
            let workflow = workflow_from_row(&row)?;
            let name = |t: &str| {
                format!("coalesce(json_extract({t}.meta, '$.ishikari_step'), CAST({t}.id AS TEXT))")
            };
            let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
                r#"
                SELECT {j} AS name,
                       j.id AS job_id, j.worker, j.state, j.attempt, j.max_attempts, j.errors,
                       (SELECT json_group_array({u} ORDER BY u.id)
                        FROM ishikari_job_dependencies d
                        JOIN ishikari_jobs u ON u.id = d.depends_on_job_id
                        WHERE d.job_id = j.id) AS depends_on,
                       j.inserted_at, j.scheduled_at, j.attempted_at, j.completed_at,
                       j.discarded_at, j.cancelled_at
                FROM ishikari_jobs j
                WHERE j.workflow_id = ?1
                ORDER BY j.id
                "#,
                j = name("j"),
                u = name("u"),
            )))
            .bind(id)
            .fetch_all(&mut *conn)
            .await?;
            let steps = rows
                .iter()
                .map(step_from_row)
                .collect::<std::result::Result<_, _>>()?;
            Ok(Some(WorkflowProgress { workflow, steps }))
        })
    }
}

/// Insert a step's job into workflow `workflow_id`, starting as `start` says: its id.
pub(super) async fn insert_step_job(
    tx: &mut SqliteConnection,
    row: &crate::insert::Row,
    start: StepStart,
    now: i64,
    workflow_id: i64,
) -> std::result::Result<i64, sqlx::Error> {
    sqlx::query_scalar(
        "INSERT INTO ishikari_jobs (queue, worker, args, max_attempts, priority, tags, \
             meta, state, inserted_at, scheduled_at, workflow_id) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, coalesce(?10, ?9), ?11) \
         RETURNING id",
    )
    .bind(&row.queue)
    .bind(row.worker.as_ref())
    .bind(json_text(&row.args)?)
    .bind(row.max_attempts)
    .bind(row.priority)
    .bind(json_text(&row.tags)?)
    .bind(json_text(&row.meta)?)
    .bind(start.state().as_str())
    .bind(now)
    .bind(row.scheduled_at.map(|at| at.timestamp_micros()))
    .bind(workflow_id)
    .fetch_one(&mut *tx)
    .await
}

/// The jobs downstream of `id`, directly or not, as a JSON array (read with `json_each`).
async fn downstream(
    tx: &mut SqliteConnection,
    id: i64,
) -> std::result::Result<String, sqlx::Error> {
    let ids: Vec<i64> = sqlx::query_scalar(
        "WITH RECURSIVE down(id) AS ( \
             SELECT job_id FROM ishikari_job_dependencies WHERE depends_on_job_id = ?1 \
             UNION \
             SELECT d.job_id FROM ishikari_job_dependencies d JOIN down ON d.depends_on_job_id = down.id) \
         SELECT id FROM down ORDER BY id",
    )
    .bind(id)
    .fetch_all(&mut *tx)
    .await?;
    json_text(&ids)
}

/// After `id` completed: mark what depended on it satisfied, make available the dependents
/// with nothing left to wait for, and complete its workflow when every job in it has. In the
/// transaction that completed it, which holds the write lock, so no other step's end runs
/// between these statements.
pub(super) async fn after_completed(
    tx: &mut SqliteConnection,
    id: i64,
    workflow_id: Option<i64>,
) -> std::result::Result<(), sqlx::Error> {
    let now = now_us();
    sqlx::query(
        "UPDATE ishikari_job_dependencies SET state = 'satisfied' \
         WHERE depends_on_job_id = ?1 AND state = 'pending'",
    )
    .bind(id)
    .execute(&mut *tx)
    .await?;
    let released = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE ishikari_jobs SET state = 'available', scheduled_at = ?2, {release} \
         WHERE id IN (SELECT job_id FROM ishikari_job_dependencies WHERE depends_on_job_id = ?1) \
           AND state IN ('pending', 'scheduled') \
           AND NOT EXISTS (SELECT 1 FROM ishikari_job_dependencies d \
                           WHERE d.job_id = ishikari_jobs.id AND d.state <> 'satisfied')",
        release = release("'available'"),
    )))
    .bind(id)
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
    if let Some(workflow_id) = workflow_id {
        // A saga is completed by `sagas::advance`, which settles its steps first: with no
        // compensations, all its jobs are steps, and this would complete it too early.
        sqlx::query(
            "UPDATE ishikari_workflows SET state = 'completed', completed_at = ?2 \
             WHERE id = ?1 AND state = 'running' \
               AND NOT EXISTS (SELECT 1 FROM ishikari_jobs \
                               WHERE workflow_id = ?1 AND state <> 'completed') \
               AND NOT EXISTS (SELECT 1 FROM ishikari_saga_steps WHERE workflow_id = ?1)",
        )
        .bind(workflow_id)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        super::sagas::advance(tx, workflow_id).await?;
    }
    Ok(())
}

/// After `id` was discarded or cancelled: everything downstream of it can never run, so its
/// dependencies are marked failed and those jobs cancelled, and its workflow fails.
pub(super) async fn after_failed(
    tx: &mut SqliteConnection,
    id: i64,
    workflow_id: Option<i64>,
) -> std::result::Result<(), sqlx::Error> {
    let now = now_us();
    let down = downstream(tx, id).await?;
    sqlx::query(
        "UPDATE ishikari_job_dependencies SET state = 'failed' \
         WHERE state = 'pending' \
           AND (depends_on_job_id = ?1 OR depends_on_job_id IN (SELECT value FROM json_each(?2)))",
    )
    .bind(id)
    .bind(&down)
    .execute(&mut *tx)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE ishikari_jobs SET state = 'cancelled', cancelled_at = ?2, {release} \
         WHERE id IN (SELECT value FROM json_each(?1)) AND state IN ('pending', 'scheduled')",
        release = release("'cancelled'"),
    )))
    .bind(&down)
    .bind(now)
    .execute(&mut *tx)
    .await?;
    if let Some(workflow_id) = workflow_id {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE ishikari_workflows SET state = 'failed', completed_at = ?2 \
             WHERE id = ?1 AND state = 'running' AND NOT {saga}",
            saga = super::sagas::is_saga("ishikari_workflows"),
        )))
        .bind(workflow_id)
        .bind(now)
        .execute(&mut *tx)
        .await?;
        super::sagas::advance(tx, workflow_id).await?;
    }
    Ok(())
}

/// After `id` was retried: the steps its failure cancelled wait again, and its workflow runs
/// again.
pub(super) async fn after_retried(
    tx: &mut SqliteConnection,
    id: i64,
    workflow_id: Option<i64>,
) -> std::result::Result<(), sqlx::Error> {
    let down = downstream(tx, id).await?;
    sqlx::query(
        "UPDATE ishikari_job_dependencies SET state = 'pending' \
         WHERE state = 'failed' \
           AND (depends_on_job_id = ?1 OR depends_on_job_id IN (SELECT value FROM json_each(?2)))",
    )
    .bind(id)
    .bind(&down)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE ishikari_jobs SET state = 'pending', cancelled_at = NULL \
         WHERE id IN (SELECT value FROM json_each(?1)) AND state = 'cancelled'",
    )
    .bind(&down)
    .execute(&mut *tx)
    .await?;
    if let Some(workflow_id) = workflow_id {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE ishikari_workflows SET state = 'running', completed_at = NULL \
             WHERE id = ?1 AND state IN ('failed', 'cancelled') AND NOT {saga}",
            saga = super::sagas::is_saga("ishikari_workflows"),
        )))
        .bind(workflow_id)
        .execute(&mut *tx)
        .await?;
        // A failed compensation: its saga's rollback resumes.
        super::sagas::resume(tx, id, workflow_id).await?;
    }
    Ok(())
}

/// A finished workflow's state.
const FINISHED: &str = "('completed', 'failed', 'cancelled', 'compensated')";

/// Remove the dependency rows of the jobs `deleted` (a JSON array), and the finished workflows
/// left without jobs.
pub(super) async fn after_pruned(
    tx: &mut SqliteConnection,
    deleted: &str,
) -> std::result::Result<(), sqlx::Error> {
    sqlx::query(
        "DELETE FROM ishikari_job_dependencies \
         WHERE job_id IN (SELECT value FROM json_each(?1)) \
            OR depends_on_job_id IN (SELECT value FROM json_each(?1))",
    )
    .bind(deleted)
    .execute(&mut *tx)
    .await?;
    let workflows: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "DELETE FROM ishikari_workflows \
         WHERE state IN {FINISHED} \
           AND NOT EXISTS (SELECT 1 FROM ishikari_jobs j WHERE j.workflow_id = ishikari_workflows.id) \
         RETURNING id"
    )))
    .fetch_all(&mut *tx)
    .await?;
    // Their saga steps go with them (whether or not the connection enforces foreign keys).
    if !workflows.is_empty() {
        sqlx::query(
            "DELETE FROM ishikari_saga_steps \
             WHERE workflow_id IN (SELECT value FROM json_each(?1))",
        )
        .bind(json_text(&workflows)?)
        .execute(&mut *tx)
        .await?;
    }
    Ok(())
}

/// `j` (a job) may be pruned: it has no workflow, or its workflow has finished.
pub(super) fn prunable(j: &str) -> String {
    format!(
        "({j}.workflow_id IS NULL OR EXISTS (SELECT 1 FROM ishikari_workflows w \
                                         WHERE w.id = {j}.workflow_id AND w.state IN {FINISHED}))"
    )
}

/// Dependencies whose upstream has finished but are still pending.
const UNRESOLVED: &str = "SELECT 1 FROM ishikari_job_dependencies d \
     JOIN ishikari_jobs u ON u.id = d.depends_on_job_id \
     WHERE d.state = 'pending' AND u.state IN ('completed', 'discarded', 'cancelled')";

/// Waiting jobs whose dependencies are all satisfied.
const READY: &str = "SELECT 1 FROM ishikari_jobs j \
     WHERE j.state = 'pending' \
       AND EXISTS (SELECT 1 FROM ishikari_job_dependencies d WHERE d.job_id = j.id) \
       AND NOT EXISTS (SELECT 1 FROM ishikari_job_dependencies d \
                       WHERE d.job_id = j.id AND d.state <> 'satisfied')";

/// Waiting jobs one of whose dependencies failed.
const DOOMED: &str = "SELECT 1 FROM ishikari_jobs j \
     WHERE j.state IN ('pending', 'scheduled') \
       AND EXISTS (SELECT 1 FROM ishikari_job_dependencies d \
                   WHERE d.job_id = j.id AND d.state = 'failed')";

/// Running workflows with a step discarded or cancelled. Not sagas: they roll back instead.
const FAILED: &str = "SELECT 1 FROM ishikari_workflows w \
     WHERE w.state = 'running' \
       AND NOT EXISTS (SELECT 1 FROM ishikari_saga_steps s WHERE s.workflow_id = w.id) \
       AND EXISTS (SELECT 1 FROM ishikari_jobs j \
                   WHERE j.workflow_id = w.id AND j.state IN ('discarded', 'cancelled'))";

/// Running workflows whose steps have all completed. Not sagas: they finish as they move on.
const COMPLETED: &str = "SELECT 1 FROM ishikari_workflows w \
     WHERE w.state = 'running' \
       AND NOT EXISTS (SELECT 1 FROM ishikari_saga_steps s WHERE s.workflow_id = w.id) \
       AND EXISTS (SELECT 1 FROM ishikari_jobs j WHERE j.workflow_id = w.id) \
       AND NOT EXISTS (SELECT 1 FROM ishikari_jobs j \
                       WHERE j.workflow_id = w.id AND j.state <> 'completed')";

impl Sqlite {
    /// One sweep of the resolver: settle the dependencies of jobs that finished, cancel the
    /// steps that can never run, release those with nothing left to wait for, and finish the
    /// workflows whose steps have. A read finds whether anything is left behind first, so a
    /// sweep with nothing to do doesn't take the write lock.
    pub(super) async fn resolve_once(&self) -> std::result::Result<(), sqlx::Error> {
        let behind: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT EXISTS ({UNRESOLVED}) OR EXISTS ({READY}) OR EXISTS ({DOOMED}) \
                 OR EXISTS ({FAILED}) OR EXISTS ({COMPLETED}) OR EXISTS ({SAGAS})",
            SAGAS = super::sagas::BEHIND,
        )))
        .fetch_one(self.pool())
        .await?;
        if !behind {
            return Ok(());
        }
        tracing::warn!("resolving workflow steps their jobs left behind");
        let now = now_us();
        let mut tx = self.write_tx().await?;
        sqlx::query(
            "UPDATE ishikari_job_dependencies SET state = 'satisfied' \
             WHERE state = 'pending' AND EXISTS (SELECT 1 FROM ishikari_jobs u \
                 WHERE u.id = depends_on_job_id AND u.state = 'completed')",
        )
        .execute(&mut *tx)
        .await?;
        // A step cancelled fails what waits for it in turn: one step further each round.
        loop {
            sqlx::query(
                "UPDATE ishikari_job_dependencies SET state = 'failed' \
                 WHERE state = 'pending' AND EXISTS (SELECT 1 FROM ishikari_jobs u \
                     WHERE u.id = depends_on_job_id AND u.state IN ('discarded', 'cancelled'))",
            )
            .execute(&mut *tx)
            .await?;
            let cancelled = sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE ishikari_jobs SET state = 'cancelled', cancelled_at = ?1, {release} \
                 WHERE id IN ({DOOMED_IDS})",
                release = release("'cancelled'"),
                DOOMED_IDS = DOOMED.replacen("SELECT 1", "SELECT j.id", 1),
            )))
            .bind(now)
            .execute(&mut *tx)
            .await?;
            if cancelled.rows_affected() == 0 {
                break;
            }
        }
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE ishikari_jobs SET state = 'available', scheduled_at = ?1, {release} \
             WHERE id IN ({READY_IDS})",
            release = release("'available'"),
            READY_IDS = READY.replacen("SELECT 1", "SELECT j.id", 1),
        )))
        .bind(now)
        .execute(&mut *tx)
        .await?;
        for (state, which) in [("failed", FAILED), ("completed", COMPLETED)] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE ishikari_workflows SET state = '{state}', completed_at = ?1 \
                 WHERE id IN ({ids})",
                ids = which.replacen("SELECT 1", "SELECT w.id", 1),
            )))
            .bind(now)
            .execute(&mut *tx)
            .await?;
        }
        // Sagas move on last, as their jobs' ends would have moved them.
        let sagas: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "{behind} ORDER BY w.id",
            behind = super::sagas::BEHIND
        )))
        .fetch_all(&mut *tx)
        .await?;
        for saga in sagas {
            tracing::warn!(workflow_id = saga, "moving on a saga its jobs left behind");
            super::sagas::advance(&mut tx, saga).await?;
        }
        tx.commit().await
    }
}
