//! The workflow to insert ([`Plan`]), and Postgres's statements of
//! [`JobDatabase`](crate::JobDatabase) (SQLite's are in `sqlite/workflows.rs`).

use super::error::Result;
use super::step::{insert_step_row, StepStart};
use super::workflow::{StepProgress, Workflow, WorkflowProgress};
use crate::database::sealed::Store;
use crate::insert::Row;
use crate::{Inserted, Job};
use futures::future::BoxFuture;
use sqlx::Connection;

/// A workflow to insert: its steps, each a job row with the positions of the steps it waits
/// for.
pub struct Plan {
    pub(crate) name: String,
    pub(crate) metadata: serde_json::Value,
    pub(crate) schema: Option<String>,
    pub(crate) steps: Vec<PlannedStep>,
}

/// One step of a [`Plan`].
pub struct PlannedStep {
    pub(crate) row: Row,
    /// Positions in the plan of the steps this one waits for; each comes before it.
    pub(crate) upstreams: Vec<usize>,
}

impl PlannedStep {
    pub(crate) fn start(&self) -> StepStart {
        if self.upstreams.is_empty() {
            StepStart::Ready
        } else {
            StepStart::Waiting
        }
    }
}

/// A saga to insert: its steps in order, each a job row with its compensation's.
pub struct SagaPlan {
    pub(crate) name: String,
    pub(crate) metadata: serde_json::Value,
    pub(crate) schema: Option<String>,
    pub(crate) steps: Vec<PlannedSagaStep>,
}

/// One step of a [`SagaPlan`]: it waits for the one before it, and its compensation is parked
/// until a rollback releases it.
pub struct PlannedSagaStep {
    pub(crate) forward: Row,
    pub(crate) compensation: Option<Row>,
}

impl Store for sqlx::Postgres {
    fn put_cron<'a>(
        conn: &'a mut sqlx::PgConnection,
        schema: Option<&'a str>,
        entry: &'a crate::CronEntry,
    ) -> BoxFuture<'a, std::result::Result<crate::StoredCron, sqlx::Error>> {
        Box::pin(crate::cron::postgres::put(conn, schema, entry))
    }

    fn delete_cron<'a>(
        conn: &'a mut sqlx::PgConnection,
        schema: Option<&'a str>,
        name: &'a str,
    ) -> BoxFuture<'a, std::result::Result<bool, sqlx::Error>> {
        Box::pin(crate::cron::postgres::delete(conn, schema, name))
    }

    fn set_cron_paused<'a>(
        conn: &'a mut sqlx::PgConnection,
        schema: Option<&'a str>,
        name: &'a str,
        paused: bool,
    ) -> BoxFuture<'a, std::result::Result<bool, sqlx::Error>> {
        Box::pin(crate::cron::postgres::set_paused(
            conn, schema, name, paused,
        ))
    }

    fn run_cron_now<'a>(
        conn: &'a mut sqlx::PgConnection,
        schema: Option<&'a str>,
        name: &'a str,
    ) -> BoxFuture<'a, std::result::Result<Option<crate::Inserted>, sqlx::Error>> {
        Box::pin(crate::cron::postgres::run_now(conn, schema, name))
    }

    fn read_crons<'a>(
        conn: &'a mut sqlx::PgConnection,
        schema: Option<&'a str>,
        filter: crate::cron::Filter<'a>,
    ) -> BoxFuture<'a, crate::cron::ReadCrons> {
        Box::pin(crate::cron::postgres::read(conn, schema, filter))
    }

    fn insert_row<'a>(
        conn: &'a mut sqlx::PgConnection,
        schema: Option<&'a str>,
        row: Row,
    ) -> BoxFuture<'a, std::result::Result<Inserted, sqlx::Error>> {
        Box::pin(async move { crate::insert::insert_row(conn, schema, &row, None).await })
    }

    fn insert_rows<'a>(
        conn: &'a mut sqlx::PgConnection,
        schema: Option<&'a str>,
        rows: Vec<Row>,
    ) -> BoxFuture<'a, std::result::Result<Vec<Job>, sqlx::Error>> {
        Box::pin(crate::insert::insert_rows(conn, schema, rows))
    }

    fn insert_plan(conn: &mut sqlx::PgConnection, plan: Plan) -> BoxFuture<'_, Result<Workflow>> {
        Box::pin(async move {
            let schema = plan.schema.as_deref();
            let mut tx = conn.begin().await?;
            let workflow = Workflow::create(&mut *tx, &plan.name, plan.metadata, schema).await?;
            let mut ids = Vec::with_capacity(plan.steps.len());
            for step in &plan.steps {
                let job =
                    insert_step_row(&mut tx, schema, workflow.id, &step.row, step.start()).await?;
                ids.push(job.id);
            }
            for (step, &id) in plan.steps.iter().zip(&ids) {
                for &upstream in &step.upstreams {
                    crate::Dependencies::add(&mut *tx, id, ids[upstream], schema).await?;
                }
            }
            tx.commit().await?;
            Ok(workflow)
        })
    }

    fn insert_saga(
        conn: &mut sqlx::PgConnection,
        plan: SagaPlan,
    ) -> BoxFuture<'_, Result<Workflow>> {
        Box::pin(async move {
            let schema = plan.schema.as_deref();
            // One transaction (a savepoint inside the caller's): all of the saga, or none.
            let mut tx = conn.begin().await?;
            let workflow = Workflow::create(&mut *tx, &plan.name, plan.metadata, schema).await?;
            // Each forward step waits for the one before it.
            let mut prev_job_id: Option<i64> = None;
            for (step_order, step) in plan.steps.iter().enumerate() {
                let start = if prev_job_id.is_some() {
                    StepStart::Waiting
                } else {
                    StepStart::Ready
                };
                let forward_job =
                    insert_step_row(&mut tx, schema, workflow.id, &step.forward, start).await?;
                if let Some(prev_id) = prev_job_id {
                    crate::Dependencies::add(&mut *tx, forward_job.id, prev_id, schema).await?;
                }
                // The compensation waits, parked, until a rollback releases it.
                let compensation_job_id = match &step.compensation {
                    Some(row) => Some(
                        insert_step_row(&mut tx, schema, workflow.id, row, StepStart::Compensation)
                            .await?
                            .id,
                    ),
                    None => None,
                };
                insert_saga_step(
                    &mut tx,
                    workflow.id,
                    forward_job.id,
                    compensation_job_id,
                    step_order as i32,
                    schema,
                )
                .await?;
                prev_job_id = Some(forward_job.id);
            }
            tx.commit().await?;
            Ok(workflow)
        })
    }

    fn read_progress<'a>(
        conn: &'a mut sqlx::PgConnection,
        id: i64,
        schema: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Option<WorkflowProgress>>> {
        Box::pin(async move {
            let Some(workflow) = Workflow::get(&mut *conn, id, schema).await? else {
                return Ok(None);
            };
            let table = |t: &str| crate::engine::qualified(schema, t);
            let (jobs, deps) = (table("ishikari_jobs"), table("ishikari_job_dependencies"));
            let steps = sqlx::query_as::<_, StepProgress>(sqlx::AssertSqlSafe(format!(
                r#"
                SELECT coalesce(j.meta->>'ishikari_step', j.id::text) AS name,
                       j.id AS job_id, j.worker, j.state, j.attempt, j.max_attempts, j.errors,
                       coalesce(
                           (SELECT array_agg(coalesce(u.meta->>'ishikari_step', u.id::text) ORDER BY u.id)
                            FROM {deps} d JOIN {jobs} u ON u.id = d.depends_on_job_id
                            WHERE d.job_id = j.id),
                           ARRAY[]::text[]) AS depends_on,
                       j.inserted_at, j.scheduled_at, j.attempted_at, j.completed_at,
                       j.discarded_at, j.cancelled_at
                FROM {jobs} j
                WHERE j.workflow_id = $1
                ORDER BY j.id
                "#
            )))
            .bind(id)
            .fetch_all(&mut *conn)
            .await?;
            Ok(Some(WorkflowProgress { workflow, steps }))
        })
    }
}

/// Insert a saga step record.
async fn insert_saga_step(
    pool: &mut sqlx::PgConnection,
    workflow_id: i64,
    job_id: i64,
    compensation_job_id: Option<i64>,
    step_order: i32,
    schema: Option<&str>,
) -> Result<()> {
    let table = match schema {
        Some(s) => format!("{}.ishikari_saga_steps", s),
        None => "ishikari_saga_steps".to_string(),
    };

    let query = format!(
        r#"
        INSERT INTO {} (workflow_id, job_id, compensation_job_id, step_order, state)
        VALUES ($1, $2, $3, $4, 'pending')
        "#,
        table
    );

    sqlx::query(sqlx::AssertSqlSafe(query.as_str()))
        .bind(workflow_id)
        .bind(job_id)
        .bind(compensation_job_id)
        .bind(step_order)
        .execute(pool)
        .await?;

    Ok(())
}
