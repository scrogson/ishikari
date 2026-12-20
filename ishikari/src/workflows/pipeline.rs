//! Linear job pipelines.
//!
//! Pipelines allow you to chain jobs together in a sequence, where each job
//! depends on the previous one completing successfully.
//!
//! # Example
//!
//! ```rust,ignore
//! use ishikari::workflows::Pipeline;
//!
//! // Define a pipeline that processes a video
//! let workflow = Pipeline::new("video-processing")
//!     .step(DownloadVideo { url: video_url })
//!     .step(TranscodeVideo { format: "mp4" })
//!     .step(UploadToCDN { bucket: "videos" })
//!     .run(&pool)
//!     .await?;
//! ```

use super::error::{Error, Result};
use super::step::ErasedStep;
use super::store::{Plan, PlannedStep};
use super::workflow::Workflow;
use crate::database::sealed::Store;
use crate::JobDatabase;
use crate::Worker;
use serde::Serialize;
use std::fmt::Debug;
use tracing::info;

/// A step in a pipeline, holding a boxed job.
struct PipelineStep {
    /// The job to execute for this step.
    job: Box<dyn ErasedStep>,
}

impl Debug for PipelineStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PipelineStep")
            .field("job", &self.job)
            .finish()
    }
}

/// A builder for creating linear job pipelines.
///
/// Pipelines execute jobs in sequence, where each job waits for the
/// previous job to complete before starting.
#[derive(Debug)]
pub struct Pipeline {
    /// The name of the pipeline/workflow.
    name: String,
    /// The steps in the pipeline, in order.
    steps: Vec<PipelineStep>,
    /// Optional schema for multi-tenant support.
    schema: Option<String>,
    /// Optional metadata to attach to the workflow.
    metadata: serde_json::Value,
}

impl Pipeline {
    /// Create a new pipeline with the given name.
    ///
    /// # Arguments
    ///
    /// * `name` - A descriptive name for the pipeline (e.g., "video-processing")
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            steps: Vec::new(),
            schema: None,
            metadata: serde_json::Value::Object(serde_json::Map::new()),
        }
    }

    /// Add a step to the pipeline.
    ///
    /// Steps are executed in the order they are added. Each step will wait
    /// for the previous step to complete before starting.
    ///
    /// # Arguments
    ///
    /// * `job` - The job to execute for this step
    pub fn step<J>(mut self, job: J) -> Self
    where
        J: Debug + Serialize + Worker + Send + Sync + Clone + 'static,
    {
        self.steps.push(PipelineStep { job: Box::new(job) });
        self
    }

    /// Set the schema for multi-tenant support.
    ///
    /// All jobs and the workflow will be created in this schema.
    ///
    /// Panics unless `schema` is [valid](crate::migrations::is_valid_schema).
    pub fn schema(mut self, schema: impl Into<String>) -> Self {
        self.schema = Some(crate::migrations::checked_schema(schema));
        self
    }

    /// Attach metadata to the workflow.
    ///
    /// This metadata is stored with the workflow and can be retrieved later.
    pub fn metadata(mut self, metadata: serde_json::Value) -> Self {
        self.metadata = metadata;
        self
    }

    /// Execute the pipeline.
    ///
    /// This creates a workflow and inserts all jobs with their dependencies, on `conn` (a
    /// connection, pool or the caller's transaction) of Postgres or, with the `sqlite`
    /// feature, SQLite (which has no [schemas](Pipeline::schema): one set is an error).
    /// On SQLite, a transaction of the caller's that reads before this writes should begin
    /// with `BEGIN IMMEDIATE` (`pool.begin_with("BEGIN IMMEDIATE")`): a deferred one fails with
    /// "database is locked" when another connection wrote since it read.
    /// The first job starts immediately, and each subsequent job waits for
    /// the previous one to complete.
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
            let workflow = <A::Database as Store>::insert_plan(&mut *conn, plan).await?;
            info!(workflow_id = workflow.id, %name, steps, "inserted pipeline");
            Ok(workflow)
        })
    }

    /// The workflow to insert: each step waits for the one before it. Steps are named by
    /// position, from 1.
    fn plan(self) -> Result<Plan> {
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
                Ok(PlannedStep {
                    row: step.job.step_row(&(i + 1).to_string())?,
                    upstreams: i.checked_sub(1).into_iter().collect(),
                })
            })
            .collect::<Result<_>>()?;
        Ok(Plan {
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

    // Dummy job for testing - only implements ErasedStep directly
    #[derive(Debug, Clone)]
    struct DummyJob;

    impl ErasedStep for DummyJob {
        fn step_row(&self, _name: &str) -> std::result::Result<crate::insert::Row, sqlx::Error> {
            unimplemented!("DummyJob is only for validation tests")
        }
    }

    fn dummy_step() -> PipelineStep {
        PipelineStep {
            job: Box::new(DummyJob),
        }
    }

    #[test]
    fn test_pipeline_new() {
        let pipeline = Pipeline::new("test-pipeline");

        assert_eq!(pipeline.name, "test-pipeline");
        assert!(pipeline.steps.is_empty());
        assert!(pipeline.schema.is_none());
    }

    #[test]
    fn test_pipeline_with_steps() {
        let pipeline = Pipeline {
            name: "multi-step".to_string(),
            steps: vec![dummy_step(), dummy_step(), dummy_step()],
            schema: None,
            metadata: serde_json::Value::Null,
        };

        assert_eq!(pipeline.steps.len(), 3);
    }

    #[test]
    fn test_pipeline_with_schema() {
        let pipeline = Pipeline {
            name: "tenant-pipeline".to_string(),
            steps: vec![dummy_step()],
            schema: Some("tenant_123".to_string()),
            metadata: serde_json::Value::Null,
        };

        assert_eq!(pipeline.schema.as_deref(), Some("tenant_123"));
    }

    #[test]
    fn test_pipeline_with_metadata() {
        let metadata = json!({
            "order_id": 12345,
            "priority": "high"
        });

        let pipeline = Pipeline {
            name: "order-processing".to_string(),
            steps: vec![dummy_step()],
            schema: None,
            metadata: metadata.clone(),
        };

        assert_eq!(pipeline.metadata, metadata);
    }

    #[test]
    fn test_pipeline_schema_method() {
        let pipeline = Pipeline::new("test").schema("my_schema");

        assert_eq!(pipeline.schema.as_deref(), Some("my_schema"));
    }

    #[test]
    fn test_pipeline_metadata_method() {
        let metadata = json!({"key": "value"});
        let pipeline = Pipeline::new("test").metadata(metadata.clone());

        assert_eq!(pipeline.metadata, metadata);
    }
}
