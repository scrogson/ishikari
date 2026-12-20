//! The storage an [`Engine`](crate::Engine) runs on: see [`Backend`].

use crate::insert::Row;
use crate::{Cron, ErrorKind, InsertOpts, Inserted, Job, PausedQueue, Worker};
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use serde::Serialize;
use std::{collections::HashMap, fmt::Debug, future::Future, sync::Arc, time::Duration};
use tokio::{sync::Notify, task::JoinHandle};

type Wakes = HashMap<String, Arc<Notify>>;

/// What [`Backend::moved_on`] returns: `(id, claims, cancelled)` of each job that moved on.
type MovedOn = Vec<(i64, i64, bool)>;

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
    use crate::insert::Row;
    use crate::Inserted;
    use std::future::Future;

    /// Implemented by ishikari's own backends only; see [`Backend`](super::Backend). Holds what
    /// the engine needs of a backend that isn't part of its public face.
    pub trait Sealed {
        /// Insert a job row on the backend's own pool, into `schema` or the backend's.
        fn insert_row(
            &self,
            row: Row,
            schema: Option<String>,
        ) -> impl Future<Output = Result<Inserted, sqlx::Error>> + Send;
    }

    impl Sealed for crate::Postgres {
        async fn insert_row(
            &self,
            row: Row,
            schema: Option<String>,
        ) -> Result<Inserted, sqlx::Error> {
            let schema = schema.as_deref().or(super::Backend::schema(self));
            let mut conn = self.pool.acquire().await?;
            crate::insert::insert_row(&mut conn, schema, &row, None).await
        }
    }

    #[cfg(feature = "sqlite")]
    impl Sealed for crate::Sqlite {
        async fn insert_row(
            &self,
            row: Row,
            _schema: Option<String>,
        ) -> Result<Inserted, sqlx::Error> {
            // SQLite has no schemas; `insert_with` on it ignores one too.
            crate::cron::CronStore::insert_cron_row(self, row).await
        }
    }
}

/// What an [`Engine`](crate::Engine), its queues and its stager hold: a [`Backend`] with its type
/// erased, so they are one type whichever backend they run on. Every [`Backend`] is one.
pub(crate) trait Storage: Debug + Send + Sync + 'static {
    fn insert_row(
        &self,
        row: Row,
        schema: Option<String>,
    ) -> BoxFuture<'_, Result<Inserted, sqlx::Error>>;
    fn claim<'a>(
        &'a self,
        queue: &'a str,
        node: &'a str,
        limit: i32,
    ) -> BoxFuture<'a, Result<Vec<Job>, sqlx::Error>>;
    fn complete<'a>(
        &'a self,
        job: &'a Job,
        output: Option<&'a serde_json::Value>,
    ) -> BoxFuture<'a, Result<bool, sqlx::Error>>;
    fn error<'a>(
        &'a self,
        job: &'a Job,
        kind: ErrorKind,
        error: &'a str,
        retry_at: DateTime<Utc>,
    ) -> BoxFuture<'a, Result<bool, sqlx::Error>>;
    fn cancel<'a>(
        &'a self,
        job: &'a Job,
        reason: Option<&'a str>,
    ) -> BoxFuture<'a, Result<bool, sqlx::Error>>;
    fn snooze<'a>(&'a self, job: &'a Job, seconds: u64)
        -> BoxFuture<'a, Result<bool, sqlx::Error>>;
    fn prune(&self, older_than: Duration, limit: i64) -> BoxFuture<'_, Result<usize, sqlx::Error>>;
    fn stage(&self, limit: i32) -> BoxFuture<'_, Result<usize, sqlx::Error>>;
    fn retry_job(&self, id: i64) -> BoxFuture<'_, Result<bool, sqlx::Error>>;
    fn job(&self, id: i64) -> BoxFuture<'_, Result<Option<Job>, sqlx::Error>>;
    fn job_output_value(
        &self,
        id: i64,
    ) -> BoxFuture<'_, Result<Option<serde_json::Value>, sqlx::Error>>;
    fn cancel_job<'a>(
        &'a self,
        id: i64,
        reason: Option<&'a str>,
    ) -> BoxFuture<'a, Result<bool, sqlx::Error>>;
    fn pause_queue<'a>(&'a self, queue: &'a str) -> BoxFuture<'a, Result<bool, sqlx::Error>>;
    fn resume_queue<'a>(&'a self, queue: &'a str) -> BoxFuture<'a, Result<bool, sqlx::Error>>;
    fn paused_queues(&self) -> BoxFuture<'_, Result<Vec<PausedQueue>, sqlx::Error>>;
    fn heartbeat<'a>(
        &'a self,
        node: &'a str,
        queues: &'a [String],
    ) -> BoxFuture<'a, Result<(), sqlx::Error>>;
    fn give_back<'a>(&'a self, jobs: &'a [(i64, i64)])
        -> BoxFuture<'a, Result<usize, sqlx::Error>>;
    fn moved_on<'a>(
        &'a self,
        jobs: &'a [(i64, i64)],
    ) -> BoxFuture<'a, Result<MovedOn, sqlx::Error>>;
    fn forget_node<'a>(&'a self, node: &'a str) -> BoxFuture<'a, Result<(), sqlx::Error>>;
    fn rescue(
        &self,
        node_timeout: Duration,
        unowned_after: Duration,
    ) -> BoxFuture<'_, Result<Vec<(i64, String)>, sqlx::Error>>;
    fn listen(self: Arc<Self>, wakes: Wakes) -> BoxFuture<'static, ()>;
    fn start_resolver(&self, every: Duration) -> JoinHandle<()>;
    fn run_crons(
        self: Arc<Self>,
        crons: Arc<Vec<Cron>>,
        every: Duration,
        catch_up: Duration,
    ) -> BoxFuture<'static, ()>;
}

// Each method names `Backend`'s (or `Sealed`'s) explicitly: a bare `self.claim(..)` here could
// resolve to `Storage::claim` and call itself.
impl<B: Backend> Storage for B {
    fn insert_row(
        &self,
        row: Row,
        schema: Option<String>,
    ) -> BoxFuture<'_, Result<Inserted, sqlx::Error>> {
        Box::pin(sealed::Sealed::insert_row(self, row, schema))
    }
    fn claim<'a>(
        &'a self,
        queue: &'a str,
        node: &'a str,
        limit: i32,
    ) -> BoxFuture<'a, Result<Vec<Job>, sqlx::Error>> {
        Box::pin(Backend::claim(self, queue, node, limit))
    }
    fn complete<'a>(
        &'a self,
        job: &'a Job,
        output: Option<&'a serde_json::Value>,
    ) -> BoxFuture<'a, Result<bool, sqlx::Error>> {
        Box::pin(Backend::complete(self, job, output))
    }
    fn error<'a>(
        &'a self,
        job: &'a Job,
        kind: ErrorKind,
        error: &'a str,
        retry_at: DateTime<Utc>,
    ) -> BoxFuture<'a, Result<bool, sqlx::Error>> {
        Box::pin(Backend::error(self, job, kind, error, retry_at))
    }
    fn cancel<'a>(
        &'a self,
        job: &'a Job,
        reason: Option<&'a str>,
    ) -> BoxFuture<'a, Result<bool, sqlx::Error>> {
        Box::pin(Backend::cancel(self, job, reason))
    }
    fn snooze<'a>(
        &'a self,
        job: &'a Job,
        seconds: u64,
    ) -> BoxFuture<'a, Result<bool, sqlx::Error>> {
        Box::pin(Backend::snooze(self, job, seconds))
    }
    fn prune(&self, older_than: Duration, limit: i64) -> BoxFuture<'_, Result<usize, sqlx::Error>> {
        Box::pin(Backend::prune(self, older_than, limit))
    }
    fn stage(&self, limit: i32) -> BoxFuture<'_, Result<usize, sqlx::Error>> {
        Box::pin(Backend::stage(self, limit))
    }
    fn retry_job(&self, id: i64) -> BoxFuture<'_, Result<bool, sqlx::Error>> {
        Box::pin(Backend::retry_job(self, id))
    }
    fn job(&self, id: i64) -> BoxFuture<'_, Result<Option<Job>, sqlx::Error>> {
        Box::pin(Backend::job(self, id))
    }
    fn job_output_value(
        &self,
        id: i64,
    ) -> BoxFuture<'_, Result<Option<serde_json::Value>, sqlx::Error>> {
        Box::pin(Backend::job_output_value(self, id))
    }
    fn cancel_job<'a>(
        &'a self,
        id: i64,
        reason: Option<&'a str>,
    ) -> BoxFuture<'a, Result<bool, sqlx::Error>> {
        Box::pin(Backend::cancel_job(self, id, reason))
    }
    fn pause_queue<'a>(&'a self, queue: &'a str) -> BoxFuture<'a, Result<bool, sqlx::Error>> {
        Box::pin(Backend::pause_queue(self, queue))
    }
    fn resume_queue<'a>(&'a self, queue: &'a str) -> BoxFuture<'a, Result<bool, sqlx::Error>> {
        Box::pin(Backend::resume_queue(self, queue))
    }
    fn paused_queues(&self) -> BoxFuture<'_, Result<Vec<PausedQueue>, sqlx::Error>> {
        Box::pin(Backend::paused_queues(self))
    }
    fn heartbeat<'a>(
        &'a self,
        node: &'a str,
        queues: &'a [String],
    ) -> BoxFuture<'a, Result<(), sqlx::Error>> {
        Box::pin(Backend::heartbeat(self, node, queues))
    }
    fn give_back<'a>(
        &'a self,
        jobs: &'a [(i64, i64)],
    ) -> BoxFuture<'a, Result<usize, sqlx::Error>> {
        Box::pin(Backend::give_back(self, jobs))
    }
    fn moved_on<'a>(
        &'a self,
        jobs: &'a [(i64, i64)],
    ) -> BoxFuture<'a, Result<MovedOn, sqlx::Error>> {
        Box::pin(Backend::moved_on(self, jobs))
    }
    fn forget_node<'a>(&'a self, node: &'a str) -> BoxFuture<'a, Result<(), sqlx::Error>> {
        Box::pin(Backend::forget_node(self, node))
    }
    fn rescue(
        &self,
        node_timeout: Duration,
        unowned_after: Duration,
    ) -> BoxFuture<'_, Result<Vec<(i64, String)>, sqlx::Error>> {
        Box::pin(Backend::rescue(self, node_timeout, unowned_after))
    }
    fn listen(self: Arc<Self>, wakes: Wakes) -> BoxFuture<'static, ()> {
        Box::pin(Backend::listen(self, wakes))
    }
    fn start_resolver(&self, every: Duration) -> JoinHandle<()> {
        Backend::start_resolver(self, every)
    }
    fn run_crons(
        self: Arc<Self>,
        crons: Arc<Vec<Cron>>,
        every: Duration,
        catch_up: Duration,
    ) -> BoxFuture<'static, ()> {
        Box::pin(Backend::run_crons(self, crons, every, catch_up))
    }
}
