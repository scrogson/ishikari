//! The storage an [`Engine`](crate::Engine) runs on.
//!
//! A [`Backend`] holds jobs and the statements the engine, its queues and its background tasks
//! run against them: [`Postgres`], and with the `sqlite` feature `Sqlite`. The trait is generic over the
//! database rather than a trait object: a job inserted in the caller's transaction takes that
//! transaction, whose type is the database's.

use crate::{Cron, ErrorKind, InsertOpts, Inserted, Job, PausedQueue, Worker};
use chrono::{DateTime, Utc};
use serde::Serialize;
use std::{collections::HashMap, fmt::Debug, future::Future, sync::Arc, time::Duration};
use tokio::{sync::Notify, task::JoinHandle};

type Wakes = HashMap<String, Arc<Notify>>;

/// Where an engine keeps its jobs: the statements the engine, its queues and its background
/// tasks run against them. It is generic over the database rather than a trait object: a job
/// inserted in the caller's transaction takes that transaction, whose type is the database's.
///
/// Every method that returns a future returns one that is `Send`, as the engine runs them on
/// spawned tasks.
///
/// The trait is sealed: ishikari's own backends ([`Postgres`](crate::Postgres) and, with the
/// `sqlite` feature, `Sqlite`) are the only ones, so methods can be added to it without a breaking
/// change. Methods hidden from these docs are the engine's own (claiming, recording outcomes,
/// rescue, heartbeats, its background tasks); call them only as the engine does.
pub trait Backend: sealed::Sealed + Debug + Send + Sync + 'static {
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
    ) -> futures::future::BoxFuture<'c, Result<Inserted, sqlx::Error>>
    where
        J: Debug + Serialize + Worker + Send + Sync + 'static,
        A: sqlx::Acquire<'c, Database = Self::Db> + Send + 'c,
        Self: Sized;

    #[doc(hidden)]
    /// Claim up to `limit` available jobs of `queue` for `node`.
    fn claim(
        &self,
        queue: &str,
        node: &str,
        limit: i32,
    ) -> impl Future<Output = Result<Vec<Job>, sqlx::Error>> + Send;

    #[doc(hidden)]
    /// Complete a claimed job, with its output.
    fn complete(
        &self,
        job: &Job,
        output: Option<&serde_json::Value>,
    ) -> impl Future<Output = Result<bool, sqlx::Error>> + Send;

    #[doc(hidden)]
    /// Record a failed attempt: retry at `retry_at`, or discard on the last attempt.
    fn error(
        &self,
        job: &Job,
        kind: ErrorKind,
        error: &str,
        retry_at: DateTime<Utc>,
    ) -> impl Future<Output = Result<bool, sqlx::Error>> + Send;

    #[doc(hidden)]
    /// Cancel a claimed job.
    fn cancel(
        &self,
        job: &Job,
        reason: Option<&str>,
    ) -> impl Future<Output = Result<bool, sqlx::Error>> + Send;

    #[doc(hidden)]
    /// Run a claimed job again after `seconds`, refunding its attempt.
    fn snooze(
        &self,
        job: &Job,
        seconds: u64,
    ) -> impl Future<Output = Result<bool, sqlx::Error>> + Send;

    #[doc(hidden)]
    /// Delete up to `limit` finished jobs older than `older_than`.
    fn prune(
        &self,
        older_than: Duration,
        limit: i64,
    ) -> impl Future<Output = Result<usize, sqlx::Error>> + Send;

    #[doc(hidden)]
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

    #[doc(hidden)]
    /// Record that `node` is alive and running `queues`.
    fn heartbeat(
        &self,
        node: &str,
        queues: &[String],
    ) -> impl Future<Output = Result<(), sqlx::Error>> + Send;

    #[doc(hidden)]
    /// Give jobs (`(id, claims)`) back to their queues, refunding the attempt.
    fn give_back(
        &self,
        jobs: &[(i64, i64)],
    ) -> impl Future<Output = Result<usize, sqlx::Error>> + Send;

    #[doc(hidden)]
    /// Of the claimed jobs (`(id, claims)`), those that moved on: `(id, claims, cancelled)`.
    fn moved_on(
        &self,
        jobs: &[(i64, i64)],
    ) -> impl Future<Output = Result<Vec<(i64, i64, bool)>, sqlx::Error>> + Send;

    #[doc(hidden)]
    /// Remove `node`'s row when it stops.
    fn forget_node(&self, node: &str) -> impl Future<Output = Result<(), sqlx::Error>> + Send;

    #[doc(hidden)]
    /// Give back jobs whose node stopped heartbeating; returns `(id, node)` of each.
    fn rescue(
        &self,
        node_timeout: Duration,
        unowned_after: Duration,
    ) -> impl Future<Output = Result<Vec<(i64, String)>, sqlx::Error>> + Send;

    #[doc(hidden)]
    /// Wake the queues in `wakes` when jobs become available in them, until dropped.
    fn listen(self: Arc<Self>, wakes: Wakes) -> impl Future<Output = ()> + Send;

    #[doc(hidden)]
    /// Start the sweep that releases workflow, saga and run steps a job left behind.
    fn start_resolver(&self, every: Duration) -> JoinHandle<()>;

    #[doc(hidden)]
    /// Insert cron slots as they fall due; see [`EngineBuilder::cron_catch_up`](crate::EngineBuilder).
    fn run_crons(
        self: Arc<Self>,
        crons: Arc<Vec<Cron>>,
        every: Duration,
        catch_up: Duration,
    ) -> impl Future<Output = ()> + Send;
}

mod sealed {
    /// Implemented by ishikari's own backends only; see [`Backend`](super::Backend).
    pub trait Sealed {}

    impl Sealed for crate::Postgres {}

    #[cfg(feature = "sqlite")]
    impl Sealed for crate::Sqlite {}
}
