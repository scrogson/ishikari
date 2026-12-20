//! The databases workflows are kept in, and the statements each runs for
//! [`Pipeline`](super::Pipeline), [`Dag`](super::Dag) and [`Workflow::progress`].
//!
//! A workflow is inserted on the caller's connection or transaction, so these are chosen by the
//! connection's database rather than by a [`Backend`](crate::Backend).

use super::error::Result;
use super::step::{insert_step_row, StepStart};
use super::workflow::{StepProgress, Workflow, WorkflowProgress};
use crate::insert::Row;
use futures::future::BoxFuture;
use sqlx::Connection;

/// A database workflows can be kept in: Postgres, and SQLite with the `sqlite` feature.
///
/// Implemented for `sqlx::Postgres` and `sqlx::Sqlite` only; its methods are ishikari's own.
/// [`Saga`](super::Saga)s, [`Workflow::create`], [`Workflow::get`],
/// [`Dependencies`](crate::Dependencies) and the
/// [`DependencyResolver`](crate::dependencies::DependencyResolver) are Postgres's alone.
pub trait WorkflowDatabase: sqlx::Database + sealed::Store {}

impl<D: sqlx::Database + sealed::Store> WorkflowDatabase for D {}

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

pub(crate) mod sealed {
    use super::*;

    /// The statements of a [`WorkflowDatabase`](super::WorkflowDatabase).
    pub trait Store: sqlx::Database {
        /// Insert the workflow and its steps, all or none (in a transaction, or a savepoint of
        /// the caller's).
        #[doc(hidden)]
        fn insert_plan(conn: &mut Self::Connection, plan: Plan) -> BoxFuture<'_, Result<Workflow>>;

        /// The workflow `id` with each of its steps, in the order they were inserted.
        #[doc(hidden)]
        fn read_progress<'a>(
            conn: &'a mut Self::Connection,
            id: i64,
            schema: Option<&'a str>,
        ) -> BoxFuture<'a, Result<Option<WorkflowProgress>>>;
    }
}

impl sealed::Store for sqlx::Postgres {
    fn insert_plan(
        conn: &mut sqlx::PgConnection,
        plan: Plan,
    ) -> BoxFuture<'_, Result<Workflow>> {
        Box::pin(async move {
            let schema = plan.schema.as_deref();
            let mut tx = conn.begin().await?;
            let workflow = Workflow::create(&mut *tx, &plan.name, plan.metadata, schema).await?;
            let mut ids = Vec::with_capacity(plan.steps.len());
            for step in &plan.steps {
                let job = insert_step_row(&mut tx, schema, workflow.id, &step.row, step.start())
                    .await?;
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
