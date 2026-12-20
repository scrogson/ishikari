//! Saga pattern for distributed transactions with compensation.
//!
//! Sagas provide a way to maintain data consistency across multiple steps
//! where each step can be compensated (rolled back) if a later step fails.
//!
//! How a saga rolls back is on [`Saga`].
//!
//! # Example
//!
//! ```rust,ignore
//! use ishikari::workflows::Saga;
//!
//! // Book a trip - if any step fails, previous steps are rolled back
//! let workflow = Saga::new("book-trip")
//!     .step(BookFlight { flight_id: "UA123" })
//!         .compensate(CancelFlight { flight_id: "UA123" })
//!     .step(BookHotel { hotel_id: "H456" })
//!         .compensate(CancelHotel { hotel_id: "H456" })
//!     .step(BookCar { car_id: "C789" })
//!         .compensate(CancelCar { car_id: "C789" })
//!     .run(&pool)
//!     .await?;
//!
//! // If BookCar fails:
//! // 1. CancelHotel runs
//! // 2. CancelFlight runs (even if CancelHotel failed)
//! // 3. Workflow marked as "compensated" ("failed" if a compensation failed)
//! ```

use super::error::{Error, Result};
use super::step::ErasedStep;
use super::store::{PlannedSagaStep, SagaPlan};
use super::workflow::Workflow;
use crate::database::sealed::Store;
use crate::{JobDatabase, Worker};
use serde::Serialize;
use std::fmt::Debug;
use tracing::info;

/// A step in a saga with optional compensation.
struct SagaStep {
    /// The forward job to execute.
    forward: Box<dyn ErasedStep>,
    /// The compensation job to run on rollback (optional).
    compensation: Option<Box<dyn ErasedStep>>,
}

impl Debug for SagaStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SagaStep")
            .field("forward", &self.forward)
            .field("has_compensation", &self.compensation.is_some())
            .finish()
    }
}

/// Builder for adding a compensation to the current step.
#[must_use = "SagaStepBuilder does nothing until run() is called"]
pub struct SagaStepBuilder {
    saga: Saga,
    forward: Box<dyn ErasedStep>,
}

impl SagaStepBuilder {
    /// Add a compensation job for this step.
    ///
    /// The compensation job will run if a later step fails.
    pub fn compensate<J>(mut self, job: J) -> Saga
    where
        J: Debug + Serialize + Worker + Send + Sync + Clone + 'static,
    {
        self.saga.steps.push(SagaStep {
            forward: self.forward,
            compensation: Some(Box::new(job)),
        });
        self.saga
    }

    /// Continue without a compensation job for this step.
    ///
    /// Use this when the step doesn't need rollback (e.g., read-only operations).
    pub fn no_compensate(mut self) -> Saga {
        self.saga.steps.push(SagaStep {
            forward: self.forward,
            compensation: None,
        });
        self.saga
    }

    /// Add another step to the saga.
    ///
    /// The current step will have no compensation.
    pub fn step<J>(self, job: J) -> SagaStepBuilder
    where
        J: Debug + Serialize + Worker + Send + Sync + Clone + 'static,
    {
        let mut saga = self.no_compensate();
        saga.step_impl(job)
    }

    /// Set the schema for multi-tenant support.
    ///
    /// Panics unless `schema` is [valid](crate::migrations::is_valid_schema).
    pub fn schema(self, schema: impl Into<String>) -> Saga {
        let mut saga = self.no_compensate();
        saga.schema = Some(crate::migrations::checked_schema(schema));
        saga
    }

    /// Execute the saga.
    pub fn run<'c, A>(self, conn: A) -> futures::future::BoxFuture<'c, Result<Workflow>>
    where
        A: sqlx::Acquire<'c> + Send + 'c,
        A::Database: JobDatabase,
    {
        self.no_compensate().run(conn)
    }
}

/// A builder for creating Saga workflows with compensation.
///
/// Sagas execute steps in sequence. If any step fails, compensation
/// jobs run in reverse order for all previously completed steps.
///
/// # Rollback
///
/// 1. Steps execute in order, each waiting for the previous to complete. Compensations wait,
///    parked in `pending`, until a rollback releases them.
/// 2. When every step completes, the saga is `completed` and its compensations are cancelled.
/// 3. When a step is discarded or cancelled, the transaction that ends it starts the rollback:
///    the saga is `compensating`, its steps that haven't started are cancelled, and once no
///    step is running the completed steps' compensations run in reverse order, one at a time.
///    The failed step, and steps that never ran, are not compensated.
/// 4. A compensation that is discarded or cancelled doesn't stop the rollback: its step is
///    `compensation_failed` and the compensations before it still run. The saga ends
///    `compensated` when every compensation completed, `failed` when one didn't. Retrying a
///    failed compensation ([`crate::Postgres::retry_job`]) resumes the rollback.
/// 5. Cancelling a saga ([`crate::Postgres::cancel_saga`], and `Sqlite::cancel_saga` with the
///    `sqlite` feature) rolls it back as a failed step does,
///    after letting a running step finish (and undoing it if it completed). Cancelling one of
///    its jobs ([`crate::Postgres::cancel_job`]) fails that step.
///
/// A step of a saga that is rolling back, or has finished, doesn't run again: a retry of one is
/// refused, as is a retry of a compensation its rollback hasn't reached. A saga is undone, not
/// resumed; run a new one to try again.
///
/// # Example
///
/// ```rust,ignore
/// use ishikari::workflows::Saga;
///
/// let workflow = Saga::new("transfer-funds")
///     .step(DebitAccount { account: "A", amount: 100 })
///         .compensate(CreditAccount { account: "A", amount: 100 })
///     .step(CreditAccount { account: "B", amount: 100 })
///         .compensate(DebitAccount { account: "B", amount: 100 })
///     .run(&pool)
///     .await?;
/// ```
#[derive(Debug)]
pub struct Saga {
    name: String,
    steps: Vec<SagaStep>,
    schema: Option<String>,
    metadata: serde_json::Value,
}

impl Saga {
    /// Create a new saga with the given name.
    ///
    /// # Arguments
    ///
    /// * `name` - A descriptive name for the saga workflow
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            steps: Vec::new(),
            schema: None,
            metadata: serde_json::Value::Object(serde_json::Map::new()),
        }
    }

    /// Add a step to the saga.
    ///
    /// Returns a builder that allows specifying a compensation job.
    ///
    /// # Arguments
    ///
    /// * `job` - The forward job to execute
    pub fn step<J>(mut self, job: J) -> SagaStepBuilder
    where
        J: Debug + Serialize + Worker + Send + Sync + Clone + 'static,
    {
        self.step_impl(job)
    }

    fn step_impl<J>(&mut self, job: J) -> SagaStepBuilder
    where
        J: Debug + Serialize + Worker + Send + Sync + Clone + 'static,
    {
        SagaStepBuilder {
            saga: std::mem::replace(
                self,
                Saga {
                    name: String::new(),
                    steps: Vec::new(),
                    schema: None,
                    metadata: serde_json::Value::Null,
                },
            ),
            forward: Box::new(job),
        }
    }

    /// Set the schema for multi-tenant support.
    ///
    /// Panics unless `schema` is [valid](crate::migrations::is_valid_schema).
    pub fn schema(mut self, schema: impl Into<String>) -> Self {
        self.schema = Some(crate::migrations::checked_schema(schema));
        self
    }

    /// Attach metadata to the workflow.
    pub fn metadata(mut self, metadata: serde_json::Value) -> Self {
        self.metadata = metadata;
        self
    }

    /// Execute the saga.
    ///
    /// This creates a workflow, inserts all forward jobs with dependencies,
    /// and records compensation jobs for potential rollback, on `conn` (a connection, pool or
    /// the caller's transaction) of Postgres or, with the `sqlite` feature, SQLite (which has no
    /// [schemas](Saga::schema): one set is an error). On SQLite, a transaction of the caller's
    /// that reads before this writes should begin with `BEGIN IMMEDIATE`
    /// (`pool.begin_with("BEGIN IMMEDIATE")`): a deferred one fails with "database is locked"
    /// when another connection wrote since it read.
    ///
    /// The first step starts immediately. Each subsequent step waits for
    /// the previous to complete. If any step fails, the completed steps'
    /// compensations run in reverse order (see [`Saga`]).
    ///
    /// # Returns
    ///
    /// Returns the created workflow on success.
    pub fn run<'c, A>(self, conn: A) -> futures::future::BoxFuture<'c, Result<Workflow>>
    where
        A: sqlx::Acquire<'c> + Send + 'c,
        A::Database: JobDatabase,
    {
        // Built first, so the future holds no job (a Send future, awaited inside a worker's
        // `perform`).
        let plan = self.plan();
        Box::pin(async move {
            let plan = plan?;
            let (name, steps) = (plan.name.clone(), plan.steps.len());
            let mut conn = conn.acquire().await?;
            let workflow = <A::Database as Store>::insert_saga(&mut *conn, plan).await?;
            info!(workflow_id = workflow.id, %name, steps, "inserted saga");
            Ok(workflow)
        })
    }

    /// The saga to insert: each step's job and its compensation's, as rows. Steps are named by
    /// position, from 1; a step's compensation is "compensate-{n}".
    fn plan(self) -> Result<SagaPlan> {
        if self.steps.is_empty() {
            return Err(Error::InvalidWorkflowState {
                id: 0,
                state: "empty".to_string(),
                expected: "at least one step".to_string(),
            });
        }
        let steps = self
            .steps
            .iter()
            .enumerate()
            .map(|(i, step)| {
                let name = (i + 1).to_string();
                Ok(PlannedSagaStep {
                    forward: step.forward.step_row(&name)?,
                    compensation: step
                        .compensation
                        .as_ref()
                        .map(|c| c.step_row(&format!("compensate-{name}")))
                        .transpose()?,
                })
            })
            .collect::<Result<_>>()?;
        Ok(SagaPlan {
            name: self.name,
            metadata: self.metadata,
            schema: self.schema,
            steps,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    // Dummy job for testing - only implements ErasedJob directly
    #[derive(Debug, Clone)]
    struct DummyJob;

    impl ErasedStep for DummyJob {
        fn step_row(&self, _name: &str) -> std::result::Result<crate::insert::Row, sqlx::Error> {
            unimplemented!("DummyJob is only for validation tests")
        }
    }

    fn step_with_compensation() -> SagaStep {
        SagaStep {
            forward: Box::new(DummyJob),
            compensation: Some(Box::new(DummyJob)),
        }
    }

    fn step_without_compensation() -> SagaStep {
        SagaStep {
            forward: Box::new(DummyJob),
            compensation: None,
        }
    }

    #[test]
    fn test_saga_new() {
        let saga = Saga::new("test-saga");

        assert_eq!(saga.name, "test-saga");
        assert!(saga.steps.is_empty());
        assert!(saga.schema.is_none());
    }

    #[test]
    fn test_saga_step_with_compensation() {
        let saga = Saga {
            name: "booking".to_string(),
            steps: vec![step_with_compensation()],
            schema: None,
            metadata: serde_json::Value::Null,
        };

        assert_eq!(saga.steps.len(), 1);
        assert!(saga.steps[0].compensation.is_some());
    }

    #[test]
    fn test_saga_step_without_compensation() {
        let saga = Saga {
            name: "notification".to_string(),
            steps: vec![step_without_compensation()],
            schema: None,
            metadata: serde_json::Value::Null,
        };

        assert_eq!(saga.steps.len(), 1);
        assert!(saga.steps[0].compensation.is_none());
    }

    #[test]
    fn test_saga_multiple_steps_mixed_compensation() {
        let saga = Saga {
            name: "trip-booking".to_string(),
            steps: vec![
                step_with_compensation(),    // flight - has compensation
                step_with_compensation(),    // hotel - has compensation
                step_without_compensation(), // notification - no compensation
            ],
            schema: None,
            metadata: serde_json::Value::Null,
        };

        assert_eq!(saga.steps.len(), 3);
        assert!(saga.steps[0].compensation.is_some());
        assert!(saga.steps[1].compensation.is_some());
        assert!(saga.steps[2].compensation.is_none());
    }

    #[test]
    fn test_saga_with_schema() {
        let saga = Saga {
            name: "tenant-saga".to_string(),
            steps: vec![step_with_compensation()],
            schema: Some("tenant_456".to_string()),
            metadata: serde_json::Value::Null,
        };

        assert_eq!(saga.schema.as_deref(), Some("tenant_456"));
    }

    #[test]
    fn test_saga_with_metadata() {
        let metadata = json!({
            "booking_ref": "ABC123",
            "customer": "john@example.com"
        });

        let saga = Saga {
            name: "booking".to_string(),
            steps: vec![step_with_compensation()],
            schema: None,
            metadata: metadata.clone(),
        };

        assert_eq!(saga.metadata, metadata);
    }

    #[test]
    fn test_saga_schema_method() {
        let saga = Saga::new("test").schema("my_schema");

        assert_eq!(saga.schema.as_deref(), Some("my_schema"));
    }

    #[test]
    fn test_saga_metadata_method() {
        let metadata = json!({"key": "value"});
        let saga = Saga::new("test").metadata(metadata.clone());

        assert_eq!(saga.metadata, metadata);
    }

    #[test]
    fn test_saga_full_construction() {
        let metadata = json!({"order_id": 123});
        let saga = Saga {
            name: "full-saga".to_string(),
            steps: vec![step_with_compensation(), step_without_compensation()],
            schema: Some("tenant_1".to_string()),
            metadata,
        };

        assert_eq!(saga.name, "full-saga");
        assert_eq!(saga.steps.len(), 2);
        assert_eq!(saga.schema.as_deref(), Some("tenant_1"));
        assert_eq!(saga.metadata, json!({"order_id": 123}));
    }
}
