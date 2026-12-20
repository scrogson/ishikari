//! Directed Acyclic Graph (Dag) job orchestration.
//!
//! Dags allow complex job dependencies with fan-in and fan-out patterns.
//! Unlike pipelines (which are strictly linear), Dags can have jobs that
//! depend on multiple other jobs, and multiple jobs can depend on a single job.
//!
//! # Example
//!
//! ```rust,ignore
//! use ishikari::workflows::Dag;
//!
//! // ETL pipeline with parallel extraction
//! let workflow = Dag::new("etl-pipeline")
//!     .add("extract_s3", ExtractFromS3 { bucket: "data" })
//!     .add("extract_api", ExtractFromAPI { endpoint: "..." })
//!     .add_after("transform", Transform { ... }, &["extract_s3", "extract_api"])
//!     .add_after("load", Load { ... }, &["transform"])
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
use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt::Debug;
use tracing::info;

/// A step in a Dag, holding a job and its dependencies.
struct DagStep {
    /// The name of this step (for referencing in dependencies).
    name: String,
    /// The job to execute for this step.
    job: Box<dyn ErasedStep>,
    /// Names of steps this step depends on.
    depends_on: Vec<String>,
}

impl Debug for DagStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DagStep")
            .field("name", &self.name)
            .field("job", &self.job)
            .field("depends_on", &self.depends_on)
            .finish()
    }
}

/// A builder for creating Directed Acyclic Graph (Dag) job workflows.
///
/// Dags allow complex job dependencies where:
/// - Jobs can depend on multiple other jobs (fan-in)
/// - Multiple jobs can depend on a single job (fan-out)
/// - Jobs are identified by names within the Dag
///
/// # Example
///
/// ```rust,ignore
/// use ishikari::workflows::Dag;
///
/// let workflow = Dag::new("etl")
///     .add("extract_s3", ExtractFromS3 { ... })
///     .add("extract_api", ExtractFromAPI { ... })
///     .add_after("transform", Transform { ... }, &["extract_s3", "extract_api"])
///     .add_after("load", Load { ... }, &["transform"])
///     .run(&pool)
///     .await?;
/// ```
#[derive(Debug)]
pub struct Dag {
    name: String,
    steps: Vec<DagStep>,
    schema: Option<String>,
    metadata: serde_json::Value,
}

impl Dag {
    /// Create a new Dag with the given name.
    ///
    /// # Arguments
    ///
    /// * `name` - A descriptive name for the Dag workflow
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            steps: Vec::new(),
            schema: None,
            metadata: serde_json::Value::Object(serde_json::Map::new()),
        }
    }

    /// Add a step to the Dag with no dependencies.
    ///
    /// This step will start executing immediately when the Dag runs.
    ///
    /// # Arguments
    ///
    /// * `name` - A unique name for this step (used for dependency references)
    /// * `job` - The job to execute for this step
    pub fn add<J>(mut self, name: impl Into<String>, job: J) -> Self
    where
        J: Debug + Serialize + Worker + Send + Sync + Clone + 'static,
    {
        self.steps.push(DagStep {
            name: name.into(),
            job: Box::new(job),
            depends_on: Vec::new(),
        });
        self
    }

    /// Add a step to the Dag with dependencies.
    ///
    /// This step will not execute until all specified dependencies have completed.
    ///
    /// # Arguments
    ///
    /// * `name` - A unique name for this step (used for dependency references)
    /// * `job` - The job to execute for this step
    /// * `after` - Names of steps this step depends on
    pub fn add_after<J, I, S>(mut self, name: impl Into<String>, job: J, after: I) -> Self
    where
        J: Debug + Serialize + Worker + Send + Sync + Clone + 'static,
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.steps.push(DagStep {
            name: name.into(),
            job: Box::new(job),
            depends_on: after.into_iter().map(|s| s.into()).collect(),
        });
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

    /// Validate the Dag has no cycles and all dependencies exist.
    fn validate(&self) -> Result<()> {
        let step_names: HashSet<&str> = self.steps.iter().map(|s| s.name.as_str()).collect();

        // Check for duplicate step names
        if step_names.len() != self.steps.len() {
            return Err(Error::InvalidWorkflowState {
                id: 0,
                state: "duplicate step names".to_string(),
                expected: "unique step names".to_string(),
            });
        }

        // Check all dependencies exist
        for step in &self.steps {
            for dep in &step.depends_on {
                if !step_names.contains(dep.as_str()) {
                    return Err(Error::DependencyNotFound(0));
                }
            }
        }

        // Check for cycles using Kahn's algorithm
        let mut in_degree: HashMap<&str, usize> = HashMap::new();
        let mut adjacency: HashMap<&str, Vec<&str>> = HashMap::new();

        for step in &self.steps {
            in_degree.entry(step.name.as_str()).or_insert(0);
            adjacency.entry(step.name.as_str()).or_default();

            for dep in &step.depends_on {
                *in_degree.entry(step.name.as_str()).or_insert(0) += 1;
                adjacency
                    .entry(dep.as_str())
                    .or_default()
                    .push(step.name.as_str());
            }
        }

        let mut queue: VecDeque<&str> = in_degree
            .iter()
            .filter(|(_, &deg)| deg == 0)
            .map(|(&name, _)| name)
            .collect();

        let mut visited = 0;

        while let Some(node) = queue.pop_front() {
            visited += 1;
            if let Some(neighbors) = adjacency.get(node) {
                for &neighbor in neighbors {
                    if let Some(deg) = in_degree.get_mut(neighbor) {
                        *deg -= 1;
                        if *deg == 0 {
                            queue.push_back(neighbor);
                        }
                    }
                }
            }
        }

        if visited != self.steps.len() {
            return Err(Error::CircularDependency);
        }

        Ok(())
    }

    /// Execute the Dag.
    ///
    /// This validates the Dag, creates a workflow, inserts all jobs with their dependencies on
    /// `conn` (a connection, pool or the caller's transaction) of Postgres or, with the
    /// `sqlite` feature, SQLite (which has no [schemas](Dag::schema): one set is an error), and
    /// returns the workflow.
    ///
    /// On SQLite, a transaction of the caller's that reads before this writes should begin
    /// with `BEGIN IMMEDIATE` (`pool.begin_with("BEGIN IMMEDIATE")`): a deferred one fails with
    /// "database is locked" when another connection wrote since it read.
    ///
    /// Jobs without dependencies will start immediately. Jobs with dependencies wait in
    /// `pending` until every job they depend on has completed.
    ///
    /// # Returns
    ///
    /// Returns the created workflow on success.
    ///
    /// # Errors
    ///
    /// Returns an error if:
    /// - The Dag is empty
    /// - A dependency references a non-existent step
    /// - The Dag contains a cycle
    /// - Database operations fail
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
            info!(workflow_id = workflow.id, %name, steps, "inserted Dag");
            Ok(workflow)
        })
    }

    /// The workflow to insert, its steps in the order they were added (each step's upstreams
    /// by position).
    fn plan(self) -> Result<Plan> {
        if self.steps.is_empty() {
            return Err(Error::InvalidWorkflowState {
                id: 0,
                state: "empty".to_string(),
                expected: "at least one step".to_string(),
            });
        }
        self.validate()?;
        let position: HashMap<&str, usize> = self
            .steps
            .iter()
            .enumerate()
            .map(|(i, step)| (step.name.as_str(), i))
            .collect();
        let steps = self
            .steps
            .iter()
            .map(|step| {
                Ok(PlannedStep {
                    row: step.job.step_row(&step.name)?,
                    upstreams: step
                        .depends_on
                        .iter()
                        .map(|d| position[d.as_str()])
                        .collect(),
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

    #[test]
    fn test_cycle_detection() {
        // This test just validates the cycle detection logic
        // by manually creating DagSteps

        // Create a Dag with a cycle: A -> B -> C -> A
        let dag = Dag {
            name: "cyclic".to_string(),
            steps: vec![
                DagStep {
                    name: "a".to_string(),
                    job: Box::new(DummyJob),
                    depends_on: vec!["c".to_string()],
                },
                DagStep {
                    name: "b".to_string(),
                    job: Box::new(DummyJob),
                    depends_on: vec!["a".to_string()],
                },
                DagStep {
                    name: "c".to_string(),
                    job: Box::new(DummyJob),
                    depends_on: vec!["b".to_string()],
                },
            ],
            schema: None,
            metadata: serde_json::Value::Null,
        };

        assert!(matches!(dag.validate(), Err(Error::CircularDependency)));
    }

    #[test]
    fn test_missing_dependency() {
        let dag = Dag {
            name: "missing".to_string(),
            steps: vec![DagStep {
                name: "a".to_string(),
                job: Box::new(DummyJob),
                depends_on: vec!["nonexistent".to_string()],
            }],
            schema: None,
            metadata: serde_json::Value::Null,
        };

        assert!(matches!(dag.validate(), Err(Error::DependencyNotFound(_))));
    }

    #[test]
    fn test_valid_dag() {
        let dag = Dag {
            name: "valid".to_string(),
            steps: vec![
                DagStep {
                    name: "a".to_string(),
                    job: Box::new(DummyJob),
                    depends_on: vec![],
                },
                DagStep {
                    name: "b".to_string(),
                    job: Box::new(DummyJob),
                    depends_on: vec![],
                },
                DagStep {
                    name: "c".to_string(),
                    job: Box::new(DummyJob),
                    depends_on: vec!["a".to_string(), "b".to_string()],
                },
                DagStep {
                    name: "d".to_string(),
                    job: Box::new(DummyJob),
                    depends_on: vec!["c".to_string()],
                },
            ],
            schema: None,
            metadata: serde_json::Value::Null,
        };

        assert!(dag.validate().is_ok());
    }

    // Dummy job for testing
    #[derive(Debug, Clone)]
    struct DummyJob;

    impl ErasedStep for DummyJob {
        fn step_row(&self, _name: &str) -> std::result::Result<crate::insert::Row, sqlx::Error> {
            unimplemented!("DummyJob is only for validation tests")
        }
    }
}
