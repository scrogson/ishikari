//! The storage an [`Engine`](crate::Engine) runs on.
//!
//! A [`Backend`] holds jobs and the statements the engine, its queues and its background tasks
//! run against them. [`Postgres`] is the one there is today. The trait is generic over the
//! database rather than a trait object: a job inserted in the caller's transaction takes that
//! transaction, whose type is the database's.

use crate::insert::Row;
use crate::{Cron, ErrorKind, InsertOpts, Inserted, Job, JobState, PausedQueue, Worker};
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use serde::Serialize;
use std::{collections::HashMap, fmt::Debug, future::Future, sync::Arc, time::Duration};
use tokio::{sync::Notify, task::JoinHandle};

type Wakes = HashMap<String, Arc<Notify>>;

/// Where an engine keeps its jobs. See the [module](self) docs.
///
/// Every method that returns a future returns one that is `Send`, as the engine runs them on
/// spawned tasks.
pub trait Backend: Debug + Send + Sync + 'static {
    /// The database, whose connections and transactions jobs are inserted on.
    type Db: sqlx::Database;

    /// The schema jobs are kept in, when one is set.
    fn schema(&self) -> Option<&str>;

    /// The pool the backend runs its statements on.
    fn pool(&self) -> &sqlx::Pool<Self::Db>;

    /// This backend, keeping jobs in `schema`.
    fn with_schema(self, schema: String) -> Self
    where
        Self: Sized;

    /// Insert a job on `conn` (a connection or the caller's transaction), into `opts.schema`.
    fn insert_with<'c, J, A>(
        job: J,
        opts: InsertOpts,
        conn: A,
    ) -> BoxFuture<'c, Result<Inserted, sqlx::Error>>
    where
        J: Debug + Serialize + Worker + Send + Sync + 'static,
        A: sqlx::Acquire<'c, Database = Self::Db> + Send + 'c,
        Self: Sized;

    /// Create a running workflow on `conn`.
    fn create_workflow<'a>(
        conn: &'a mut <Self::Db as sqlx::Database>::Connection,
        name: &'a str,
        metadata: serde_json::Value,
        schema: Option<&'a str>,
    ) -> BoxFuture<'a, crate::workflows::Result<crate::workflows::Workflow>>
    where
        Self: Sized;

    /// Insert a workflow step's job on `conn`, in `state`, belonging to `workflow_id`.
    fn insert_step<'a>(
        conn: &'a mut <Self::Db as sqlx::Database>::Connection,
        schema: Option<&'a str>,
        row: &'a Row,
        state: JobState,
        workflow_id: i64,
    ) -> BoxFuture<'a, Result<Job, sqlx::Error>>
    where
        Self: Sized;

    /// Make `job_id` wait for `depends_on_job_id` to complete.
    fn add_dependency<'a>(
        conn: &'a mut <Self::Db as sqlx::Database>::Connection,
        schema: Option<&'a str>,
        job_id: i64,
        depends_on_job_id: i64,
    ) -> BoxFuture<'a, Result<(), sqlx::Error>>
    where
        Self: Sized;

    /// Claim up to `limit` available jobs of `queue` for `node`.
    fn claim(
        &self,
        queue: &str,
        node: &str,
        limit: i32,
    ) -> impl Future<Output = Result<Vec<Job>, sqlx::Error>> + Send;

    /// Complete a claimed job, with its output.
    fn complete(
        &self,
        job: &Job,
        output: Option<&serde_json::Value>,
    ) -> impl Future<Output = Result<bool, sqlx::Error>> + Send;

    /// Record a failed attempt: retry at `retry_at`, or discard on the last attempt.
    fn error(
        &self,
        job: &Job,
        kind: ErrorKind,
        error: &str,
        retry_at: DateTime<Utc>,
    ) -> impl Future<Output = Result<bool, sqlx::Error>> + Send;

    /// Cancel a claimed job.
    fn cancel(
        &self,
        job: &Job,
        reason: Option<&str>,
    ) -> impl Future<Output = Result<bool, sqlx::Error>> + Send;

    /// Run a claimed job again after `seconds`, refunding its attempt.
    fn snooze(
        &self,
        job: &Job,
        seconds: u64,
    ) -> impl Future<Output = Result<bool, sqlx::Error>> + Send;

    /// Delete up to `limit` finished jobs older than `older_than`.
    fn prune(
        &self,
        older_than: Duration,
        limit: i64,
    ) -> impl Future<Output = Result<usize, sqlx::Error>> + Send;

    /// Make up to `limit` due scheduled and retryable jobs available.
    fn stage(&self, limit: i32) -> impl Future<Output = Result<usize, sqlx::Error>> + Send;

    /// Run a job again as soon as it can.
    fn retry_job(&self, id: i64) -> impl Future<Output = Result<bool, sqlx::Error>> + Send;

    /// The job `id`, if there is one.
    fn job(&self, id: i64) -> impl Future<Output = Result<Option<Job>, sqlx::Error>> + Send;

    /// The output the job `id` completed with: none while it hasn't completed, when it returned
    /// none, or when it's missing (pruned).
    fn job_output_value(
        &self,
        id: i64,
    ) -> impl Future<Output = Result<Option<serde_json::Value>, sqlx::Error>> + Send;

    /// Cancel a job and what depends on it.
    fn cancel_job(
        &self,
        id: i64,
        reason: Option<&str>,
    ) -> impl Future<Output = Result<bool, sqlx::Error>> + Send;

    /// Stop claiming jobs from `queue`.
    fn pause_queue(&self, queue: &str) -> impl Future<Output = Result<bool, sqlx::Error>> + Send;

    /// Claim `queue`'s jobs again.
    fn resume_queue(&self, queue: &str) -> impl Future<Output = Result<bool, sqlx::Error>> + Send;

    /// The paused queues.
    fn paused_queues(&self) -> impl Future<Output = Result<Vec<PausedQueue>, sqlx::Error>> + Send;

    /// Record that `node` is alive and running `queues`.
    fn heartbeat(
        &self,
        node: &str,
        queues: &[String],
    ) -> impl Future<Output = Result<(), sqlx::Error>> + Send;

    /// Give jobs (`(id, claims)`) back to their queues, refunding the attempt.
    fn give_back(
        &self,
        jobs: &[(i64, i64)],
    ) -> impl Future<Output = Result<usize, sqlx::Error>> + Send;

    /// Of the claimed jobs (`(id, claims)`), those that moved on: `(id, claims, cancelled)`.
    fn moved_on(
        &self,
        jobs: &[(i64, i64)],
    ) -> impl Future<Output = Result<Vec<(i64, i64, bool)>, sqlx::Error>> + Send;

    /// Remove `node`'s row when it stops.
    fn forget_node(&self, node: &str) -> impl Future<Output = Result<(), sqlx::Error>> + Send;

    /// Give back jobs whose node stopped heartbeating; returns `(id, node)` of each.
    fn rescue(
        &self,
        node_timeout: Duration,
        unowned_after: Duration,
    ) -> impl Future<Output = Result<Vec<(i64, String)>, sqlx::Error>> + Send;

    /// Wake the queues in `wakes` when jobs become available in them, until dropped.
    fn listen(self: Arc<Self>, wakes: Wakes) -> impl Future<Output = ()> + Send;

    /// Start the sweep that releases workflow, saga and run steps a job left behind.
    fn start_resolver(&self, every: Duration) -> JoinHandle<()>;

    /// Insert cron slots as they fall due; see [`EngineBuilder::cron_catch_up`](crate::EngineBuilder).
    fn run_crons(
        self: Arc<Self>,
        crons: Arc<Vec<Cron>>,
        every: Duration,
        catch_up: Duration,
    ) -> impl Future<Output = ()> + Send;
}
