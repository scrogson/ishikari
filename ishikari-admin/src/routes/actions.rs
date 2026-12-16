//! Workflow and job action handlers.

use axum::{
    extract::{Path, State},
    response::{IntoResponse, Redirect, Response},
};
use sqlx::{PgConnection, PgPool};
use tracing::{error, info};

use crate::AppState;

/// Cancel a workflow and all its pending jobs.
pub async fn cancel_workflow(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Redirect, Response> {
    let schema = state.schema();

    match cancel(&state.pool, schema, id).await {
        Ok(Outcome::Done) => {}
        Ok(Outcome::NotFound) => {
            return Err((axum::http::StatusCode::NOT_FOUND, "Workflow not found").into_response())
        }
        Ok(Outcome::Refused(workflow_state)) => {
            return Err((
                axum::http::StatusCode::BAD_REQUEST,
                format!("Cannot cancel workflow in state: {}", workflow_state),
            )
                .into_response())
        }
        Err(e) => {
            error!(workflow_id = id, error = %e, "failed to cancel workflow");
            return Err((
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to cancel workflow",
            )
                .into_response());
        }
    }

    info!(workflow_id = id, "workflow cancelled");
    Ok(Redirect::to(&format!(
        "{}/workflows/{}",
        state.base_path, id
    )))
}

/// Retry failed jobs in a workflow.
pub async fn retry_workflow(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Redirect, Response> {
    let schema = state.schema();

    match retry(&state.pool, schema, id).await {
        Ok(Outcome::Done) => {}
        Ok(Outcome::NotFound) => {
            return Err((axum::http::StatusCode::NOT_FOUND, "Workflow not found").into_response())
        }
        Ok(Outcome::Refused(workflow_state)) => {
            return Err((
                axum::http::StatusCode::BAD_REQUEST,
                format!("Cannot retry workflow in state: {}", workflow_state),
            )
                .into_response())
        }
        Err(e) => {
            error!(workflow_id = id, error = %e, "failed to retry workflow");
            return Err((
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to retry workflow",
            )
                .into_response());
        }
    }

    info!(workflow_id = id, "workflow jobs retried");
    Ok(Redirect::to(&format!(
        "{}/workflows/{}",
        state.base_path, id
    )))
}

/// Clone a workflow: a new one with the same jobs, run again from the start.
pub async fn clone_workflow(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Redirect, Response> {
    let cloned = match clone(&state.pool, state.schema(), id).await {
        Ok(Cloned::New(cloned)) => cloned,
        Ok(Cloned::NotFound) => {
            return Err((axum::http::StatusCode::NOT_FOUND, "Workflow not found").into_response())
        }
        Ok(Cloned::Refused(why)) => {
            return Err((axum::http::StatusCode::BAD_REQUEST, why).into_response())
        }
        Err(e) => {
            error!(workflow_id = id, error = %e, "failed to clone workflow");
            return Err((
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to clone workflow",
            )
                .into_response());
        }
    };

    info!(
        original_workflow_id = id,
        new_workflow_id = cloned,
        "workflow cloned"
    );
    Ok(Redirect::to(&format!(
        "{}/workflows/{}",
        state.base_path, cloned
    )))
}

/// Retry a single job.
pub async fn retry_job(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Redirect, Response> {
    let schema = state.schema();

    let retried = match storage(&state.pool, schema).retry_job(id).await {
        Ok(retried) => retried,
        Err(e) => {
            error!(job_id = id, error = %e, "failed to retry job");
            return Err((
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to retry job",
            )
                .into_response());
        }
    };

    if retried {
        info!(job_id = id, "job retried");
    }
    Ok(job_page(&state, id, retried, "retry"))
}

/// Cancel a single job.
pub async fn cancel_job(
    State(state): State<AppState>,
    Path(id): Path<i64>,
) -> Result<Redirect, Response> {
    let schema = state.schema();

    let cancelled = match storage(&state.pool, schema)
        .cancel_job(id, Some("cancelled from the admin"))
        .await
    {
        Ok(cancelled) => cancelled,
        Err(e) => {
            error!(job_id = id, error = %e, "failed to cancel job");
            return Err((
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to cancel job",
            )
                .into_response());
        }
    };

    if cancelled {
        info!(job_id = id, "job cancelled");
    }
    Ok(job_page(&state, id, cancelled, "cancel"))
}

/// Back to the job's page, which says when the action changed nothing (the job had moved on).
fn job_page(state: &AppState, id: i64, changed: bool, action: &str) -> Redirect {
    if changed {
        Redirect::to(&format!("{}/jobs/{}", state.base_path, id))
    } else {
        Redirect::to(&format!(
            "{}/jobs/{}?unchanged={}",
            state.base_path, id, action
        ))
    }
}

// Helper functions

/// What became of a workflow action.
enum Outcome {
    Done,
    NotFound,
    /// The workflow's state, which the action doesn't apply to.
    Refused(String),
}

/// Cancel the workflow's unfinished jobs, then the workflow, in one transaction. The workflow's
/// row is locked after the jobs' (the order the engine takes them in) and its state checked
/// then, so a last step completing meanwhile leaves it completed. A saga rolls back instead.
async fn cancel(pool: &PgPool, schema: Option<&str>, id: i64) -> Result<Outcome, sqlx::Error> {
    if is_saga(pool, schema, id).await? {
        return cancel_saga(pool, schema, id).await;
    }
    let mut tx = pool.begin().await?;
    cancel_workflow_jobs(&mut tx, schema, id).await?;
    let outcome = match lock_workflow(&mut tx, schema, id).await? {
        None => Outcome::NotFound,
        Some(state) if matches!(state.as_str(), "completed" | "cancelled" | "compensated") => {
            Outcome::Refused(state)
        }
        Some(_) => {
            set_workflow_state(&mut tx, schema, id, "cancelled").await?;
            fail_run(&mut tx, schema, id).await?;
            Outcome::Done
        }
    };
    // Otherwise dropped, so rolled back.
    if let Outcome::Done = outcome {
        tx.commit().await?;
    }
    Ok(outcome)
}

/// Reset the workflow's discarded and cancelled jobs, then set a failed workflow running, in
/// one transaction: the reset jobs can't run before the workflow is running again, so the last
/// of them to complete completes it. Locks as `cancel` does. A saga's steps don't run again:
/// see `retry_saga`.
async fn retry(pool: &PgPool, schema: Option<&str>, id: i64) -> Result<Outcome, sqlx::Error> {
    if is_saga(pool, schema, id).await? {
        return retry_saga(pool, schema, id).await;
    }
    let mut tx = pool.begin().await?;
    retry_workflow_jobs(&mut tx, schema, id).await?;
    let outcome = match lock_workflow(&mut tx, schema, id).await? {
        None => Outcome::NotFound,
        Some(state) if state == "failed" => {
            set_workflow_state(&mut tx, schema, id, "running").await?;
            revive_run(&mut tx, schema, id).await?;
            Outcome::Done
        }
        Some(state) if state == "running" => Outcome::Done,
        Some(state) => Outcome::Refused(state),
    };
    if let Outcome::Done = outcome {
        tx.commit().await?;
    }
    Ok(outcome)
}

/// The definition run of the workflow `id`, cancelled: failed, as its node's job's end would
/// fail it (and a node retried runs it again), whether it's running or its last node completed
/// it before that node's job's outcome was written.
async fn fail_run(tx: &mut PgConnection, schema: Option<&str>, id: i64) -> Result<(), sqlx::Error> {
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {} SET status = 'failed', error = 'Workflow cancelled from the admin', \
             outputs = NULL, completed_at = now() \
         WHERE workflow_id = $1 AND status IN ('running', 'completed')",
        qualified(schema, "ishikari_workflow_runs")
    )))
    .bind(id)
    .execute(&mut *tx)
    .await?;
    Ok(())
}

/// The failed definition run of the workflow `id`, running again when the retry left it a job
/// to run and each node that failed still has its job: its retried nodes complete it (or fail
/// it again), as when a node's job is retried. Otherwise (a failed node's job pruned) nothing
/// would ever finish it, so it stays failed.
async fn revive_run(
    tx: &mut PgConnection,
    schema: Option<&str>,
    id: i64,
) -> Result<(), sqlx::Error> {
    let (runs, jobs, nodes) = (
        qualified(schema, "ishikari_workflow_runs"),
        qualified(schema, "ishikari_jobs"),
        qualified(schema, "ishikari_node_executions"),
    );
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {runs} r SET status = 'running', error = NULL, outputs = NULL, completed_at = NULL \
         WHERE r.workflow_id = $1 AND r.status = 'failed' \
           AND EXISTS (SELECT 1 FROM {jobs} WHERE workflow_id = $1 \
                       AND state IN ('available', 'pending', 'scheduled', 'retryable')) \
           AND NOT EXISTS (SELECT 1 FROM {nodes} n WHERE n.workflow_run_id = r.id \
                           AND n.status = 'failed' \
                           AND NOT EXISTS (SELECT 1 FROM {jobs} j WHERE j.workflow_id = $1 \
                                           AND j.args->>'node_id' = n.node_id))"
    )))
    .bind(id)
    .execute(&mut *tx)
    .await?;
    Ok(())
}

async fn is_saga(pool: &PgPool, schema: Option<&str>, id: i64) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {} WHERE workflow_id = $1)",
        qualified(schema, "ishikari_saga_steps")
    )))
    .bind(id)
    .fetch_one(pool)
    .await
}

async fn workflow_state(
    pool: &PgPool,
    schema: Option<&str>,
    id: i64,
) -> Result<Option<String>, sqlx::Error> {
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT state FROM {} WHERE id = $1",
        qualified(schema, "ishikari_workflows")
    )))
    .bind(id)
    .fetch_optional(pool)
    .await
}

/// Cancel a running saga as the library does: its steps that haven't started are cancelled, a
/// running one finishes, and its completed steps are undone.
async fn cancel_saga(pool: &PgPool, schema: Option<&str>, id: i64) -> Result<Outcome, sqlx::Error> {
    if storage(pool, schema)
        .cancel_saga(id, Some("workflow cancelled from the admin"))
        .await?
    {
        return Ok(Outcome::Done);
    }
    Ok(match workflow_state(pool, schema, id).await? {
        None => Outcome::NotFound,
        Some(state) => Outcome::Refused(state),
    })
}

/// Retry a saga whose rollback failed: its failed compensations run again, last step first, and
/// the rollback resumes. Its steps don't run again, so a saga in any other state is refused.
async fn retry_saga(pool: &PgPool, schema: Option<&str>, id: i64) -> Result<Outcome, sqlx::Error> {
    match workflow_state(pool, schema, id).await? {
        None => return Ok(Outcome::NotFound),
        Some(state) if state != "failed" => return Ok(Outcome::Refused(state)),
        Some(_) => {}
    }
    let compensations: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT compensation_job_id FROM {} \
         WHERE workflow_id = $1 AND state = 'compensation_failed' \
         ORDER BY step_order DESC",
        qualified(schema, "ishikari_saga_steps")
    )))
    .bind(id)
    .fetch_all(pool)
    .await?;
    let storage = storage(pool, schema);
    let mut retried = false;
    for compensation in compensations {
        retried |= storage.retry_job(compensation).await?;
    }
    Ok(if retried {
        Outcome::Done
    } else {
        Outcome::Refused("failed".into())
    })
}

/// The workflow's state, with its row locked until the transaction ends. `NO KEY`, so inserts
/// of its jobs (whose foreign key checks take `KEY SHARE`) aren't held up.
async fn lock_workflow(
    tx: &mut PgConnection,
    schema: Option<&str>,
    id: i64,
) -> Result<Option<String>, sqlx::Error> {
    let workflows = qualified(schema, "ishikari_workflows");
    sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT state FROM {workflows} WHERE id = $1 FOR NO KEY UPDATE"
    )))
    .bind(id)
    .fetch_optional(&mut *tx)
    .await
}

async fn set_workflow_state(
    tx: &mut PgConnection,
    schema: Option<&str>,
    id: i64,
    state: &str,
) -> Result<(), sqlx::Error> {
    let table = qualified(schema, "ishikari_workflows");

    let query = if state == "completed"
        || state == "failed"
        || state == "cancelled"
        || state == "compensated"
    {
        format!(
            "UPDATE {} SET state = $1, completed_at = now() WHERE id = $2",
            table
        )
    } else {
        format!(
            "UPDATE {} SET state = $1, completed_at = NULL WHERE id = $2",
            table
        )
    };

    sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(state)
        .bind(id)
        .execute(&mut *tx)
        .await?;
    Ok(())
}

/// Cancel the workflow's unfinished jobs as `Postgres::cancel_job` cancels one: why recorded in
/// their errors, their unique keys released, the dependencies on them failed, and what depends
/// on them outside the workflow, which can never run now, cancelled too.
async fn cancel_workflow_jobs(
    tx: &mut PgConnection,
    schema: Option<&str>,
    workflow_id: i64,
) -> Result<(), sqlx::Error> {
    let (jobs, deps) = (
        qualified(schema, "ishikari_jobs"),
        qualified(schema, "ishikari_job_dependencies"),
    );

    // Locked in id order, as the engine locks a step's dependents.
    let ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"
        SELECT id FROM {jobs}
        WHERE workflow_id = $1
          AND state IN ('pending', 'available', 'scheduled', 'retryable', 'executing')
        ORDER BY id
        FOR UPDATE
        "#
    )))
    .bind(workflow_id)
    .fetch_all(&mut *tx)
    .await?;
    if ids.is_empty() {
        return Ok(());
    }
    // Each with an error record of why, as the engine's error records are made.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {jobs} SET state = 'cancelled', cancelled_at = now(), {release}, \
             errors = errors || jsonb_build_object('attempt', attempt, 'at', $2::jsonb, \
                                                   'kind', $3::text, 'error', $4::text) \
         WHERE id = ANY($1)",
        release = RELEASE_CANCELLED,
    )))
    .bind(&ids)
    .bind(serde_json::json!(chrono::Utc::now()))
    .bind(ishikari::ErrorKind::Cancelled.as_str())
    .bind("workflow cancelled from the admin")
    .execute(&mut *tx)
    .await?;

    let downstream: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"
        WITH RECURSIVE down(id) AS (
            SELECT job_id FROM {deps} WHERE depends_on_job_id = ANY($1)
            UNION
            SELECT d.job_id FROM {deps} d JOIN down ON d.depends_on_job_id = down.id
        )
        SELECT id FROM down ORDER BY id
        "#
    )))
    .bind(&ids)
    .fetch_all(&mut *tx)
    .await?;
    if !downstream.is_empty() {
        let mut failed = ids;
        failed.extend(&downstream);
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
            release = RELEASE_CANCELLED,
        )))
        .bind(&downstream)
        .execute(&mut *tx)
        .await?;
    }
    Ok(())
}

/// `unique_key = …` for a job being cancelled: kept when cancelled is one of its unique states,
/// released otherwise (as the engine does).
const RELEASE_CANCELLED: &str =
    "unique_key = CASE WHEN 'cancelled' = ANY(unique_states::text[]) THEN unique_key END";

async fn retry_workflow_jobs(
    tx: &mut PgConnection,
    schema: Option<&str>,
    workflow_id: i64,
) -> Result<(), sqlx::Error> {
    let jobs_table = qualified(schema, "ishikari_jobs");
    let deps_table = qualified(schema, "ishikari_job_dependencies");
    let enum_type = qualified(schema, "ishikari_job_state");

    // Locked in id order, as `cancel_workflow_jobs` does.
    let ids: Vec<i64> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        r#"
        SELECT id FROM {}
        WHERE workflow_id = $1
          AND state IN ('discarded', 'cancelled')
        ORDER BY id
        FOR UPDATE
        "#,
        jobs_table
    )))
    .bind(workflow_id)
    .fetch_all(&mut *tx)
    .await?;

    // Start them over as `Postgres::retry_job` does: attempts reset, errors kept as the history
    // of their earlier runs, no longer discarded or cancelled.
    let query = format!(
        r#"
        UPDATE {}
        SET state = CASE
            WHEN EXISTS (SELECT 1 FROM {} d WHERE d.job_id = id AND d.state != 'satisfied')
            THEN 'pending'
            ELSE 'available'
        END::{},
        attempt = 0,
        scheduled_at = now(),
        discarded_at = NULL,
        cancelled_at = NULL
        WHERE id = ANY($1)
        "#,
        jobs_table, deps_table, enum_type
    );

    sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(&ids)
        .execute(&mut *tx)
        .await?;

    // Also reset failed dependencies
    let reset_deps = format!(
        r#"
        UPDATE {} d
        SET state = 'pending'
        FROM {} j
        WHERE d.job_id = j.id
          AND j.workflow_id = $1
          AND d.state = 'failed'
        "#,
        deps_table, jobs_table
    );

    sqlx::query(sqlx::AssertSqlSafe(reset_deps.as_str()))
        .bind(workflow_id)
        .execute(&mut *tx)
        .await?;

    Ok(())
}

/// What became of a clone.
enum Cloned {
    /// The new workflow's id.
    New(i64),
    NotFound,
    /// Why the workflow can't be cloned.
    Refused(&'static str),
}

/// Clone the workflow `id` in one transaction, so no queue claims a step before what it waits
/// on is in: its jobs (queue, worker, args, attempts, priority, tags and meta) start over, those
/// with an upstream waiting in `pending` on the clones of their upstreams; a saga's steps start
/// over too, with their compensations parked until a rollback releases them. A definition's run
/// isn't cloned: its nodes' jobs write to the run they were inserted for.
async fn clone(pool: &PgPool, schema: Option<&str>, id: i64) -> Result<Cloned, sqlx::Error> {
    let (workflows, jobs, deps, steps, runs) = (
        qualified(schema, "ishikari_workflows"),
        qualified(schema, "ishikari_jobs"),
        qualified(schema, "ishikari_job_dependencies"),
        qualified(schema, "ishikari_saga_steps"),
        qualified(schema, "ishikari_workflow_runs"),
    );
    let state = qualified(schema, "ishikari_job_state");
    let mut tx = pool.begin().await?;

    let found: Option<(String, serde_json::Value, bool)> =
        sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT name, metadata, EXISTS (SELECT 1 FROM {runs} r WHERE r.workflow_id = w.id) \
             FROM {workflows} w WHERE id = $1"
        )))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
    let Some((name, metadata, is_run)) = found else {
        return Ok(Cloned::NotFound);
    };
    if is_run {
        return Ok(Cloned::Refused(
            "A definition's run can't be cloned; run its definition again",
        ));
    }
    // A saga some of whose jobs were pruned would clone with steps that run nothing.
    let pruned: bool = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT EXISTS (SELECT 1 FROM {steps} s WHERE s.workflow_id = $1 AND ( \
           (s.job_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM {jobs} WHERE id = s.job_id)) \
           OR (s.compensation_job_id IS NOT NULL \
               AND NOT EXISTS (SELECT 1 FROM {jobs} WHERE id = s.compensation_job_id))))"
    )))
    .bind(id)
    .fetch_one(&mut *tx)
    .await?;
    if pruned {
        return Ok(Cloned::Refused(
            "Some of this saga's jobs were pruned, so it can't be cloned",
        ));
    }
    let cloned: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {workflows} (name, state, metadata) VALUES ($1, 'running', $2) RETURNING id"
    )))
    .bind(&name)
    .bind(&metadata)
    .fetch_one(&mut *tx)
    .await?;

    // Each job, whether it waits: on an upstream in the workflow, or as a parked compensation.
    let originals: Vec<(i64, bool)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
        r#"
        SELECT j.id,
               EXISTS (SELECT 1 FROM {deps} d JOIN {jobs} u ON u.id = d.depends_on_job_id
                       WHERE d.job_id = j.id AND u.workflow_id = $1)
               OR EXISTS (SELECT 1 FROM {steps} s
                          WHERE s.workflow_id = $1 AND s.compensation_job_id = j.id)
        FROM {jobs} j WHERE j.workflow_id = $1 ORDER BY j.id
        "#
    )))
    .bind(id)
    .fetch_all(&mut *tx)
    .await?;
    let mut clones = std::collections::HashMap::with_capacity(originals.len());
    for (original, waits) in originals {
        let new: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            r#"
            INSERT INTO {jobs} (queue, worker, args, max_attempts, priority, tags, meta,
                                workflow_id, state)
            SELECT queue, worker, args, max_attempts, priority, tags,
                   CASE WHEN jsonb_typeof(meta) = 'object'
                        THEN meta - 'ishikari_module_version' ELSE meta END, $2,
                   CASE WHEN $3 THEN 'pending' ELSE 'available' END::{state}
            FROM {jobs} WHERE id = $1
            RETURNING id
            "#
        )))
        .bind(original)
        .bind(cloned)
        .bind(waits)
        .fetch_one(&mut *tx)
        .await?;
        clones.insert(original, new);
    }
    let (originals, news): (Vec<i64>, Vec<i64>) = clones.into_iter().unzip();

    // What each waits on, between the clones.
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
        WITH map(old, new) AS (SELECT * FROM unnest($1::bigint[], $2::bigint[]))
        INSERT INTO {deps} (job_id, depends_on_job_id, state)
        SELECT j.new, u.new, 'pending'
        FROM {deps} d JOIN map j ON j.old = d.job_id JOIN map u ON u.old = d.depends_on_job_id
        "#
    )))
    .bind(&originals)
    .bind(&news)
    .execute(&mut *tx)
    .await?;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        r#"
        WITH map(old, new) AS (SELECT * FROM unnest($1::bigint[], $2::bigint[]))
        INSERT INTO {steps} (workflow_id, job_id, compensation_job_id, step_order, state)
        SELECT $3, j.new, c.new, s.step_order, 'pending'
        FROM {steps} s
        LEFT JOIN map j ON j.old = s.job_id
        LEFT JOIN map c ON c.old = s.compensation_job_id
        WHERE s.workflow_id = $4
        ORDER BY s.step_order
        "#
    )))
    .bind(&originals)
    .bind(&news)
    .bind(cloned)
    .bind(id)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(Cloned::New(cloned))
}

/// `schema.name`, or `name` when no schema is set.
fn qualified(schema: Option<&str>, name: &str) -> String {
    match schema {
        Some(schema) => format!("{schema}.{name}"),
        None => name.to_string(),
    }
}

/// The jobs storage for the admin's pool and schema.
fn storage(pool: &PgPool, schema: Option<&str>) -> ishikari::Postgres {
    let storage = ishikari::Postgres::new(pool.clone());
    match schema {
        Some(schema) => storage.with_schema(schema),
        None => storage,
    }
}
