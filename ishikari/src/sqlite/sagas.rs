//! Sagas on SQLite: inserting them, and their rollback, in the transaction that ends a saga's job
//! (Postgres's is `engine/postgres/saga.rs`, which this follows statement for statement).
//!
//! A saga's steps run one after another. When a step is discarded or cancelled, or the saga is
//! cancelled ([`Sqlite::cancel_saga`]), the steps that haven't started are cancelled and the
//! saga is `compensating`. Once no step is running, the completed steps are undone in reverse
//! order, one compensation at a time. Whatever a compensation's outcome, its end releases the
//! next: one that is discarded or cancelled leaves its step `compensation_failed` and the rest
//! still run. The rollback then ends the saga `compensated`, or `failed` when a compensation
//! failed. A saga whose steps all complete is `completed`, its compensations cancelled unused.
//!
//! Compensations wait parked in `pending`, with nothing to wait for, so neither the stager nor
//! a retry can run one before its rollback releases it.
//!
//! Every move is made by [`advance`] in the `BEGIN IMMEDIATE` transaction of the job whose end
//! caused it, which holds the write lock, so no other job's end runs between its statements; the
//! resolver's sweep calls it too, for a saga a job left behind (one rescued and discarded).

use super::workflows::{insert_step_job, no_schema, workflow_from_row, WORKFLOW_COLUMNS};
use super::{json_text, now_us, release, Sqlite};
use crate::workflows::step::StepStart;
use crate::workflows::store::SagaPlan;
use crate::workflows::{Result, Workflow};
use chrono::Utc;
use sqlx::{Connection, SqliteConnection};

/// A saga job's state once it has ended.
const ENDED: &str = "('completed', 'discarded', 'cancelled')";

/// Running or compensating sagas a job left behind: one that ended without recording its step or
/// compensation, a running saga whose steps all completed or one of which failed, and a rollback
/// with nothing running. A saga whose step or compensation is running is left alone.
pub(super) const BEHIND: &str = "SELECT w.id FROM ishikari_workflows w \
     WHERE w.state IN ('running', 'compensating') \
       AND EXISTS (SELECT 1 FROM ishikari_saga_steps s WHERE s.workflow_id = w.id) \
       AND ( \
         EXISTS (SELECT 1 FROM ishikari_saga_steps s JOIN ishikari_jobs j ON j.id = s.job_id \
                 WHERE s.workflow_id = w.id AND s.state = 'pending' \
                   AND j.state IN ('completed', 'discarded', 'cancelled')) \
         OR EXISTS (SELECT 1 FROM ishikari_saga_steps s \
                    JOIN ishikari_jobs j ON j.id = s.compensation_job_id \
                    WHERE s.workflow_id = w.id AND s.state = 'compensating' \
                      AND j.state IN ('completed', 'discarded', 'cancelled')) \
         OR (w.state = 'running' \
             AND NOT EXISTS (SELECT 1 FROM ishikari_saga_steps s \
                             WHERE s.workflow_id = w.id AND s.state <> 'completed')) \
         OR (w.state = 'running' \
             AND EXISTS (SELECT 1 FROM ishikari_saga_steps s \
                         WHERE s.workflow_id = w.id AND s.state = 'failed')) \
         OR (w.state = 'compensating' \
             AND NOT EXISTS (SELECT 1 FROM ishikari_saga_steps s \
                             WHERE s.workflow_id = w.id \
                               AND s.state IN ('pending', 'compensating'))))";

/// `w` (a workflow) is a saga.
pub(super) fn is_saga(w: &str) -> String {
    format!("EXISTS (SELECT 1 FROM ishikari_saga_steps s WHERE s.workflow_id = {w}.id)")
}

/// Insert the saga, all or none (in a transaction, or a savepoint of the caller's): its workflow,
/// then for each step its job (waiting for the one before it), its compensation's (parked) and its
/// saga step, in Postgres's order.
pub(super) async fn insert(conn: &mut SqliteConnection, plan: SagaPlan) -> Result<Workflow> {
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
    let mut prev: Option<i64> = None;
    for (order, step) in plan.steps.iter().enumerate() {
        let start = if prev.is_some() {
            StepStart::Waiting
        } else {
            StepStart::Ready
        };
        let forward = insert_step_job(&mut tx, &step.forward, start, now, workflow.id).await?;
        if let Some(prev) = prev {
            sqlx::query(
                "INSERT INTO ishikari_job_dependencies (job_id, depends_on_job_id, state) \
                 VALUES (?1, ?2, 'pending')",
            )
            .bind(forward)
            .bind(prev)
            .execute(&mut *tx)
            .await?;
        }
        // The compensation waits, parked, until a rollback releases it.
        let compensation = match &step.compensation {
            Some(row) => Some(
                insert_step_job(&mut tx, row, StepStart::Compensation, now, workflow.id).await?,
            ),
            None => None,
        };
        sqlx::query(
            "INSERT INTO ishikari_saga_steps \
                 (workflow_id, job_id, compensation_job_id, step_order, state) \
             VALUES (?1, ?2, ?3, ?4, 'pending')",
        )
        .bind(workflow.id)
        .bind(forward)
        .bind(compensation)
        .bind(order as i64)
        .execute(&mut *tx)
        .await?;
        prev = Some(forward);
    }
    tx.commit().await?;
    Ok(workflow)
}

/// Move the saga on from where its jobs are: steps and compensations that ended are recorded, a
/// saga whose steps all completed is completed, one with a failed step rolls back, and a rollback
/// with nothing running releases its next compensation or ends. Does nothing to a workflow that
/// isn't a saga or has finished. In a transaction holding the write lock.
pub(super) async fn advance(
    tx: &mut SqliteConnection,
    workflow: i64,
) -> std::result::Result<(), sqlx::Error> {
    let state: Option<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT state FROM ishikari_workflows w WHERE id = ?1 AND {saga}",
        saga = is_saga("w"),
    )))
    .bind(workflow)
    .fetch_optional(&mut *tx)
    .await?;
    match state.as_deref() {
        Some("running") => {
            settle(tx, workflow).await?;
            // `max` of none is NULL: no step failed, none waits.
            let (failed, waiting): (Option<bool>, Option<bool>) = sqlx::query_as(
                "SELECT max(state = 'failed'), max(state = 'pending') \
                 FROM ishikari_saga_steps WHERE workflow_id = ?1",
            )
            .bind(workflow)
            .fetch_one(&mut *tx)
            .await?;
            if failed == Some(true) {
                roll_back(tx, workflow, None).await?;
            } else if waiting != Some(true) {
                drop_compensations(tx, workflow).await?;
                sqlx::query(
                    "UPDATE ishikari_workflows SET state = 'completed', completed_at = ?2 \
                     WHERE id = ?1",
                )
                .bind(workflow)
                .bind(now_us())
                .execute(&mut *tx)
                .await?;
                return Ok(());
            } else {
                return Ok(());
            }
        }
        Some("compensating") => {}
        _ => return Ok(()),
    }

    settle(tx, workflow).await?;
    loop {
        // A step still running, or a compensation: the rollback waits for it.
        let busy: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM ishikari_saga_steps \
                            WHERE workflow_id = ?1 AND state IN ('pending', 'compensating'))",
        )
        .bind(workflow)
        .fetch_one(&mut *tx)
        .await?;
        if busy {
            return Ok(());
        }
        // The last completed step with something to undo.
        let next: Option<(i64, i64)> = sqlx::query_as(
            "SELECT id, compensation_job_id FROM ishikari_saga_steps \
             WHERE workflow_id = ?1 AND state = 'completed' \
               AND compensation_job_id IS NOT NULL \
             ORDER BY step_order DESC LIMIT 1",
        )
        .bind(workflow)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((step, compensation)) = next else {
            break;
        };
        let released = sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE ishikari_jobs SET state = 'available', scheduled_at = ?2, {release} \
             WHERE id = ?1 AND state IN ('pending', 'scheduled')",
            release = release("'available'"),
        )))
        .bind(compensation)
        .bind(now_us())
        .execute(&mut *tx)
        .await?;
        let job: Option<String> = if released.rows_affected() == 1 {
            Some("available".into())
        } else {
            sqlx::query_scalar("SELECT state FROM ishikari_jobs WHERE id = ?1")
                .bind(compensation)
                .fetch_optional(&mut *tx)
                .await?
        };
        // One cancelled by hand before its turn can't undo its step.
        let undo = match job.as_deref() {
            Some("completed") => "compensated",
            Some("discarded" | "cancelled") | None => "compensation_failed",
            Some(_) => "compensating",
        };
        sqlx::query("UPDATE ishikari_saga_steps SET state = ?2 WHERE id = ?1")
            .bind(step)
            .bind(undo)
            .execute(&mut *tx)
            .await?;
        if undo == "compensating" {
            tracing::debug!(workflow, compensation, "released a compensation");
            return Ok(());
        }
    }

    // Rolled back as far as it goes.
    drop_compensations(tx, workflow).await?;
    sqlx::query(
        "UPDATE ishikari_workflows SET completed_at = ?2, \
             state = CASE WHEN EXISTS (SELECT 1 FROM ishikari_saga_steps \
                                       WHERE workflow_id = ?1 AND state = 'compensation_failed') \
                          THEN 'failed' ELSE 'compensated' END \
         WHERE id = ?1",
    )
    .bind(workflow)
    .bind(now_us())
    .execute(&mut *tx)
    .await?;
    Ok(())
}

/// Record the saga's steps and compensations whose jobs have ended.
async fn settle(tx: &mut SqliteConnection, workflow: i64) -> std::result::Result<(), sqlx::Error> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE ishikari_saga_steps \
         SET state = CASE WHEN j.state = 'completed' THEN 'completed' ELSE 'failed' END \
         FROM ishikari_jobs j \
         WHERE j.id = ishikari_saga_steps.job_id AND ishikari_saga_steps.workflow_id = ?1 \
           AND ishikari_saga_steps.state = 'pending' AND j.state IN {ENDED}"
    )))
    .bind(workflow)
    .execute(&mut *tx)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE ishikari_saga_steps \
         SET state = CASE WHEN j.state = 'completed' THEN 'compensated' \
                          ELSE 'compensation_failed' END \
         FROM ishikari_jobs j \
         WHERE j.id = ishikari_saga_steps.compensation_job_id \
           AND ishikari_saga_steps.workflow_id = ?1 \
           AND ishikari_saga_steps.state = 'compensating' AND j.state IN {ENDED}"
    )))
    .bind(workflow)
    .execute(&mut *tx)
    .await?;
    Ok(())
}

/// Start the saga's rollback: its steps that haven't started (or are waiting to retry) are
/// cancelled, with `reason` recorded when given, and it is compensating. A running step is left
/// to finish.
async fn roll_back(
    tx: &mut SqliteConnection,
    workflow: i64,
    reason: Option<&str>,
) -> std::result::Result<(), sqlx::Error> {
    let at = json_text(&Utc::now())?;
    let reason = reason.map(|r| r.replace('\0', ""));
    let cancelled: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "UPDATE ishikari_jobs SET state = 'cancelled', cancelled_at = ?2, {release}, \
             errors = CASE WHEN ?3 IS NULL THEN errors ELSE json_insert(errors, '$[#]', \
                 json_object('attempt', attempt, 'at', json(?4), 'kind', 'cancelled', \
                             'error', ?3)) END \
         WHERE id IN (SELECT job_id FROM ishikari_saga_steps WHERE workflow_id = ?1) \
           AND state IN ('pending', 'available', 'scheduled', 'retryable') \
         RETURNING id",
        release = release("'cancelled'"),
    )))
    .bind(workflow)
    .bind(now_us())
    .bind(reason)
    .bind(at)
    .fetch_all(&mut *tx)
    .await?;
    if !cancelled.is_empty() {
        sqlx::query(
            "UPDATE ishikari_job_dependencies SET state = 'failed' \
             WHERE depends_on_job_id IN (SELECT value FROM json_each(?1)) AND state = 'pending'",
        )
        .bind(json_text(&cancelled)?)
        .execute(&mut *tx)
        .await?;
    }
    sqlx::query(
        "UPDATE ishikari_workflows SET state = 'compensating' WHERE id = ?1 AND state = 'running'",
    )
    .bind(workflow)
    .execute(&mut *tx)
    .await?;
    tracing::debug!(workflow, "rolling back a saga");
    settle(tx, workflow).await
}

/// Cancel the saga's compensations still parked: nothing will release them.
async fn drop_compensations(
    tx: &mut SqliteConnection,
    workflow: i64,
) -> std::result::Result<(), sqlx::Error> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE ishikari_jobs SET state = 'cancelled', cancelled_at = ?2, {release} \
         WHERE id IN (SELECT compensation_job_id FROM ishikari_saga_steps \
                      WHERE workflow_id = ?1 AND state <> 'compensating') \
           AND state IN ('pending', 'scheduled')",
        release = release("'cancelled'"),
    )))
    .bind(workflow)
    .bind(now_us())
    .execute(&mut *tx)
    .await?;
    Ok(())
}

/// After a retry of `id`: a failed compensation's step is compensating again, and its saga's
/// rollback resumes.
pub(super) async fn resume(
    tx: &mut SqliteConnection,
    id: i64,
    workflow: i64,
) -> std::result::Result<(), sqlx::Error> {
    let resumed = sqlx::query(
        "UPDATE ishikari_saga_steps SET state = 'compensating' \
         WHERE compensation_job_id = ?1 AND state = 'compensation_failed'",
    )
    .bind(id)
    .execute(&mut *tx)
    .await?;
    if resumed.rows_affected() > 0 {
        sqlx::query(
            "UPDATE ishikari_workflows SET state = 'compensating', completed_at = NULL \
             WHERE id = ?1 AND state = 'failed'",
        )
        .bind(workflow)
        .execute(&mut *tx)
        .await?;
    }
    Ok(())
}

impl Sqlite {
    /// Cancel a running saga: its steps that haven't started are cancelled (with `reason`
    /// recorded), a running step is left to finish, and then its completed steps are undone as
    /// when a step fails. Returns false when there is no such saga or it isn't running.
    pub async fn cancel_saga(
        &self,
        id: i64,
        reason: Option<&str>,
    ) -> std::result::Result<bool, sqlx::Error> {
        let mut tx = self.write_tx().await?;
        let running: Option<bool> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT state = 'running' FROM ishikari_workflows w WHERE id = ?1 AND {saga}",
            saga = is_saga("w"),
        )))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        if running != Some(true) {
            return Ok(false);
        }
        roll_back(&mut tx, id, reason).await?;
        advance(&mut tx, id).await?;
        tx.commit().await?;
        Ok(true)
    }
}
