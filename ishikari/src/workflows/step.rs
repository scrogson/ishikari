//! Inserting a workflow's jobs.

use crate::insert::{insert_row, Row};
use crate::{InsertOpts, Job, JobState, Worker};
use serde::Serialize;
use sqlx::PgConnection;
use std::fmt::Debug;

/// How a step's job starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StepStart {
    /// No upstream: available at once.
    Ready,
    /// Waits in `pending` until every job it depends on has completed.
    Waiting,
    /// A saga compensation: parked in `pending`, with nothing to wait for, until its saga's
    /// rollback releases it.
    Compensation,
}

impl StepStart {
    /// The state its job is inserted in.
    pub(crate) fn state(self) -> JobState {
        match self {
            StepStart::Ready => JobState::Available,
            StepStart::Waiting | StepStart::Compensation => JobState::Pending,
        }
    }
}

/// A step's job with its type erased, so steps of different types go in one workflow.
pub(crate) trait ErasedStep: Debug + Send + Sync {
    /// The step's job as a row, named `name` (in its `meta`).
    fn step_row(&self, name: &str) -> Result<Row, sqlx::Error>;
}

impl<J> ErasedStep for J
where
    J: Debug + Serialize + Worker + Send + Sync + Clone + 'static,
{
    fn step_row(&self, name: &str) -> Result<Row, sqlx::Error> {
        let opts = InsertOpts::new().meta(serde_json::json!({ "ishikari_step": name }));
        // A step belongs to its workflow: the worker's uniqueness doesn't apply.
        Ok(Row::new(self, &opts)?.without_unique())
    }
}

impl dyn ErasedStep {
    /// Insert the step into workflow `workflow_id`, in Postgres.
    pub(crate) async fn insert_step(
        &self,
        conn: &mut PgConnection,
        schema: Option<&str>,
        workflow_id: i64,
        name: &str,
        start: StepStart,
    ) -> Result<Job, sqlx::Error> {
        insert_step_row(conn, schema, workflow_id, &self.step_row(name)?, start).await
    }
}

/// Insert a step's row into workflow `workflow_id`, in Postgres.
pub(crate) async fn insert_step_row(
    conn: &mut PgConnection,
    schema: Option<&str>,
    workflow_id: i64,
    row: &Row,
    start: StepStart,
) -> Result<Job, sqlx::Error> {
    insert_row(conn, schema, row, Some((start.state(), Some(workflow_id))))
        .await
        .map(crate::Inserted::into_job)
}
