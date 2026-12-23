//! Ishikari - A flexible and reliable job processing framework
//!
//! Ishikari is a job processing framework that provides a robust way to handle background
//! tasks with features like retries, scheduling, and error handling.
//!
//! # Job Processing Lifecycle
//!
//! The job processing lifecycle consists of several stages:
//!
//! 1. **Job Creation**: Define a job type and implement the `Worker` trait
//! 2. **Job Scheduling**: Insert the job into a queue for processing
//! 3. **Job Execution**: The job is picked up by a worker and executed
//! 4. **Job Completion**: The job completes with one of several possible outcomes
//!
//! ## Job Types and Workers
//!
//! Jobs are defined as types that implement the `Worker` trait. The trait provides methods
//! for configuring job behavior and handling execution:
//!
//! ```rust
//! use ishikari::{Worker, Context, Status, Complete};
//!
//! #[ishikari::job]
//! struct ProcessDataJob {
//!     data: String,
//! }
//!
//! #[ishikari::worker]
//! impl Worker for ProcessDataJob {
//!     async fn perform(&self, ctx: Context) -> Result<Status, Box<dyn std::error::Error + Send + Sync>> {
//!         // Process the data
//!         println!("Processing: {}", self.data);
//!         
//!         // Return success
//!         Ok(Complete::default().into())
//!     }
//! }
//! ```
//!
//! ## Job Execution and Status
//!
//! When a job is executed, it can complete in several ways:
//!
//! ```rust
//! use ishikari::{Complete, Cancel, Snooze, Status};
//!
//! async fn example_job_execution() -> Status {
//!     // Success case
//!     Status::Complete(Complete::default()
//!         .message("Job completed successfully"))
//! }
//!
//! async fn example_job_cancellation() -> Status {
//!     // Cancellation case
//!     Status::Cancel(Cancel::default()
//!         .message("Job cancelled due to invalid data"))
//! }
//!
//! async fn example_job_retry() -> Status {
//!     // Retry later case
//!     Status::Snooze(Snooze(300)) // Retry in 5 minutes
//! }
//! ```
//!
//! ## Queue Management
//!
//! Jobs are processed through queues, run by an [`Engine`]:
//!
//! ```rust,no_run
//! use ishikari::{Engine, Postgres, Queue};
//! use std::time::Duration;
//!
//! # async fn example(pool: sqlx::PgPool) {
//! let engine = Engine::builder("my-app")
//!     .with_queue(Queue::builder("default").concurrency(5))
//!     .with_queue(Queue::builder("email").concurrency(2).interval(Duration::from_millis(500)))
//!     .start(Postgres::new(pool));
//! # }
//! ```
//!
//! ## Error Handling
//!
//! Jobs can handle errors in several ways:
//!
//! ```rust
//! use ishikari::{Worker, Context, Status, Cancel, Snooze};
//! use anyhow::Error;
//!
//! #[ishikari::job]
//! struct ErrorHandlingJob;
//!
//! #[ishikari::worker]
//! impl Worker for ErrorHandlingJob {
//!     async fn perform(&self, ctx: Context) -> Result<Status, Box<dyn std::error::Error + Send + Sync>> {
//!         match process_data() {
//!             Ok(_) => Ok(Status::Complete(Default::default())),
//!             Err(e) if is_retryable(&e) => {
//!                 // Retry in 5 minutes
//!                 Ok(Status::Snooze(Snooze(300)))
//!             }
//!             Err(e) => {
//!                 // Cancel the job
//!                 Ok(Status::Cancel(Cancel::default()
//!                     .message(format!("Failed: {}", e))))
//!             }
//!         }
//!     }
//! }
//!
//! fn process_data() -> Result<(), Error> {
//!     // ... implementation ...
//!     Ok(())
//! }
//!
//! fn is_retryable(_e: &Error) -> bool {
//!     // ... implementation ...
//!     true
//! }
//! ```
//!
//! ## Storage
//!
//! Jobs live in Postgres, in the connection's default schema or in one given with
//! [`EngineBuilder::schema`] (or [`Postgres::with_schema`]). [`migrations`] holds the schema's
//! SQL.
//!
//! # Features
//!
//! - **Flexible Job Types**: Define custom job types with the `Worker` trait
//! - **Configurable Queues**: Control concurrency and polling intervals
//! - **Robust Error Handling**: Built-in support for retries and error reporting
//! - **Postgres-backed**: Jobs are rows, inserted in the same transaction as your own writes
//! - **Async Support**: Built on async/await for efficient resource usage
//!
//! # Examples
//!
//! See the [examples](https://github.com/scrogson/ishikari/tree/main/ishikari/examples) directory
//! for complete working examples of job processing with Ishikari.

// `#[async_trait]` emits `#[must_use]` on methods returning `Result`, which
// clippy (1.99+) flags as `double_must_use` in the generated code.
#![allow(clippy::double_must_use)]

// Lets `#[ishikari::job]` (which names `::ishikari`) be used inside this crate's own tests.
extern crate self as ishikari;

use chrono::{DateTime, Duration, Utc};
/// Time zones for [`Cron::timezone`].
pub use chrono_tz;
use rand::Rng;
#[doc(hidden)]
pub use serde;
use serde::Serialize;

/// What `#[ishikari::job]` and `#[ishikari::worker]` expand to, so a host needs no direct
/// dependency on these crates. Not public API.
#[doc(hidden)]
pub mod __private {
    pub use async_trait;
    pub use serde;
    pub use typetag;
}

mod backend;
mod cancellation;
mod cron;
mod database;
mod engine;
mod insert;
pub mod migrations;
mod model;
mod queue;
mod result;
#[cfg(feature = "sqlite")]
mod sqlite;
mod stager;

// workflow orchestration patterns
pub mod workflows;

// job dependency management
pub mod dependencies;

// advanced workflow execution
pub mod execution;

// the host's secrets, for its nodes
pub mod secrets;

pub use ishikari_macros::{job, worker};

pub use backend::Backend;
pub use cancellation::{CancelReason, CancellationToken, WaitForCancellationFuture};
pub use cron::{CatchUp, Cron, CronEntry, CronError, Crons, StoredCron, UnreadableCron};
pub use database::JobDatabase;
pub use engine::{Engine, EngineBuilder, EngineName, ErrorKind, PausedQueue, Postgres, Shutdown};
pub use insert::{insert_all, insert_with, InsertOpts, Inserted, Unique};
pub use model::{Job, JobState};
pub use queue::{Queue, QueueBuilder, QueueStop};
pub use result::{Cancel, Complete, PerformError, PerformResult, Snooze, Status};
#[cfg(feature = "sqlite")]
pub use sqlite::Sqlite;
pub use stager::Stager;

// Re-export workflow types for convenience
pub use dependencies::Dependencies;
pub use workflows::{Workflow, WorkflowState};

/// A prelude for building Ishikari workers.
pub mod prelude {
    pub use crate::{
        Cancel, CancelReason, Complete, Context, PerformResult, Snooze, Status, Worker,
    };
}

pub(crate) type State = Arc<dyn std::any::Any + Send + Sync>;

/// `interval`, unless it is zero: a background task ticking at a zero interval would panic.
#[track_caller]
pub(crate) fn nonzero(interval: std::time::Duration, what: &str) -> std::time::Duration {
    assert!(!interval.is_zero(), "{what} must be greater than zero");
    interval
}

/// A backoff strategy for retrying jobs.
///
/// The built-in strategies work in milliseconds, so sub-second bases count, and never wait
/// longer than [`Backoff::MAX_DELAY`] (7 days), however high the attempt. A zero or negative
/// delay retries right away.
pub enum Backoff {
    /// Fixed delay duration
    Fixed(Duration),
    /// Linear backoff based on attempt number
    Linear(Duration),
    /// Exponential backoff with a base duration: `base * 2^attempt`
    Exponential(Duration),
    /// Exponential with jitter: `base * 2^attempt`, plus up to as much again at random
    ExponentialJitter(Duration),
    /// Custom backoff strategy
    Custom(Box<dyn Fn(i32) -> DateTime<Utc> + Send + Sync>),
}

impl Backoff {
    /// The longest delay a built-in strategy gives: 7 days.
    pub const MAX_DELAY: std::time::Duration = std::time::Duration::from_secs(7 * 24 * 60 * 60);

    pub fn next_retry(&self, attempt: i32) -> DateTime<Utc> {
        let exponential = |base: &Duration| {
            let factor = 2_i64.checked_pow(attempt.max(0) as u32);
            base.num_milliseconds()
                .saturating_mul(factor.unwrap_or(i64::MAX))
        };
        let delay = match self {
            Backoff::Fixed(duration) => duration.num_milliseconds(),
            Backoff::Linear(base) => base.num_milliseconds().saturating_mul(attempt as i64),
            Backoff::Exponential(base) => exponential(base),
            Backoff::ExponentialJitter(base) => {
                let delay = exponential(base).clamp(0, MAX_DELAY_MS);
                delay.saturating_add(rand::thread_rng().gen_range(0..=delay))
            }
            Backoff::Custom(strategy) => return strategy(attempt),
        };
        Utc::now() + Duration::milliseconds(delay.clamp(0, MAX_DELAY_MS))
    }
}

const MAX_DELAY_MS: i64 = Backoff::MAX_DELAY.as_millis() as i64;

use std::any::Any;
use std::fmt::Debug;
use std::sync::Arc;

/// A context for a worker that provides access to job data and shared state.
///
/// The `Context` is passed to the `perform` method of a `Worker` and provides access to:
/// - The current job being processed
/// - Shared state that was registered with the `Engine`
///
/// # Example
///
/// ```rust,no_run
/// use ishikari::prelude::*;
/// use sqlx::PgPool;
///
/// // Define a simple state type
/// #[derive(Debug)]
/// struct AppState {
///     db_pool: PgPool,
/// }
///
/// // Define a job type
/// #[ishikari::job]
/// struct ProcessDataJob {
///     data: String,
/// }
///
/// #[ishikari::worker]
/// impl Worker for ProcessDataJob {
///     async fn perform(&self, ctx: Context) -> PerformResult {
///         // Access the job being processed
///         let job = ctx.job();
///         println!("Processing job {}", job.id);
///
///         // Access shared state
///         let state = ctx.state::<AppState>()?;
///         let _conn = state.db_pool.acquire().await?;
///
///         Complete::default().into()
///     }
/// }
/// ```
#[derive(Debug)]
pub struct Context {
    pub(crate) job: Arc<Job>,
    pub(crate) state: State,
    pub(crate) cancellation: cancellation::Cancellation,
}

/// Worker context.
///
/// The context provides access to the `Job` being executed and the state
/// registered with the `Engine`.
impl Context {
    pub(crate) fn new(job: Arc<Job>, state: State) -> Self {
        Self {
            job,
            state,
            cancellation: Default::default(),
        }
    }

    /// The context for a run that `cancellation` stops.
    pub(crate) fn with_cancellation(mut self, cancellation: cancellation::Cancellation) -> Self {
        self.cancellation = cancellation;
        self
    }

    /// Resolves once this run should stop: its job was cancelled or moved on without it, it ran
    /// past its timeout, or its engine is shutting down. [`cancel_reason`](Context::cancel_reason)
    /// says which.
    ///
    /// A cancelled job's running worker learns of it within its queue's
    /// [`interval`](crate::QueueBuilder::interval).
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// use ishikari::prelude::*;
    /// use std::time::Duration;
    ///
    /// #[ishikari::job]
    /// struct Export;
    ///
    /// #[ishikari::worker]
    /// impl Worker for Export {
    ///     async fn perform(&self, ctx: Context) -> PerformResult {
    ///         loop {
    ///             tokio::select! {
    ///                 _ = ctx.cancelled() => {
    ///                     return Err(format!("stopped: {:?}", ctx.cancel_reason()).into());
    ///                 }
    ///                 _ = tokio::time::sleep(Duration::from_secs(1)) => {
    ///                     // export the next batch, returning once there are none left
    /// #                   return Complete::default().into();
    ///                 }
    ///             }
    ///         }
    ///     }
    /// }
    /// ```
    pub fn cancelled(&self) -> WaitForCancellationFuture<'_> {
        self.cancellation.token().cancelled()
    }

    /// Whether this run should stop; see [`cancelled`](Context::cancelled).
    pub fn is_cancelled(&self) -> bool {
        self.cancellation.token().is_cancelled()
    }

    /// Why this run should stop, once it should.
    pub fn cancel_reason(&self) -> Option<CancelReason> {
        self.cancellation.reason()
    }

    /// This run's token, to hand to the tasks it starts (a [child
    /// token](CancellationToken::child_token) stops them with it).
    pub fn cancellation_token(&self) -> CancellationToken {
        self.cancellation.token().clone()
    }

    /// Returns a reference to the `Job` being executed.
    ///
    /// This provides access to all job metadata including:
    /// - Job ID
    /// - Current state
    /// - Queue name
    /// - Worker type
    /// - Arguments
    /// - Attempt count
    /// - Timestamps
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// use ishikari::prelude::*;
    ///
    /// // Define a job type
    /// #[ishikari::job]
    /// struct LoggingJob {
    ///     message: String,
    /// }
    ///
    /// #[ishikari::worker]
    /// impl Worker for LoggingJob {
    ///     async fn perform(&self, ctx: Context) -> PerformResult {
    ///         let job = ctx.job();
    ///         
    ///         // Access job metadata
    ///         println!("Job ID: {}", job.id);
    ///         println!("Queue: {}", job.queue);
    ///         println!("Attempt: {}/{}", job.attempt, job.max_attempts);
    ///         
    ///         Complete::default().into()
    ///     }
    /// }
    /// ```
    pub fn job(&self) -> Arc<Job> {
        Arc::clone(&self.job)
    }

    /// Returns the shared state that was registered with `Engine::with_state`.
    ///
    /// This method allows access to application-wide state that was registered when
    /// building the engine. Common uses include:
    /// - Database connection pools
    /// - Configuration
    /// - Shared resources
    /// - Service clients
    ///
    /// # Arguments
    ///
    /// * `T` - The type of state to retrieve. Must match the type registered with the engine.
    ///
    /// # Returns
    ///
    /// Returns a `Result` containing an `Arc<T>` if the state exists and is of the correct type,
    /// or an error message if the state cannot be found or is of the wrong type.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// use ishikari::prelude::*;
    /// use sqlx::PgPool;
    ///
    /// // Define configuration type
    /// #[derive(Debug)]
    /// struct Config {
    ///     api_key: String,
    /// }
    ///
    /// // Define application state
    /// #[derive(Debug)]
    /// struct AppState {
    ///     db_pool: PgPool,
    ///     config: Config,
    /// }
    ///
    /// // Define a job type
    /// #[ishikari::job]
    /// struct ApiJob {
    ///     endpoint: String,
    /// }
    ///
    /// #[ishikari::worker]
    /// impl Worker for ApiJob {
    ///     async fn perform(&self, ctx: Context) -> PerformResult {
    ///         // Get the shared state
    ///         let state = ctx.state::<AppState>()?;
    ///         
    ///         // Use the database pool
    ///         let conn = state.db_pool.acquire().await?;
    ///         
    ///         // Access configuration
    ///         let api_key = &state.config.api_key;
    ///         
    ///         Complete::default().into()
    ///     }
    /// }
    /// ```
    pub fn state<T: Any + Send + Sync + 'static>(&self) -> Result<Arc<T>, &'static str> {
        // Attempt to clone and downcast the Arc
        if let Ok(downcasted) = Arc::clone(&self.state).downcast::<T>() {
            Ok(downcasted)
        } else {
            Err("Failed to extract the specified type from the context")
        }
    }
}

#[typetag::serde(tag = "ishikari_worker")]
#[async_trait::async_trait]
/// A trait for implementing job workers in Ishikari.
///
/// The `Worker` trait defines the interface for job processing in Ishikari. It provides
/// methods for configuring job behavior and implementing the actual job processing logic.
///
/// # Example
///
/// ```rust,no_run
/// use ishikari::prelude::*;
///
/// // Define a job type
/// #[ishikari::job]
/// struct EmailJob {
///     to: String,
///     subject: String,
///     body: String,
/// }
///
/// #[ishikari::worker(queue = "emails", max_attempts = 3)]
/// impl Worker for EmailJob {
///     async fn perform(&self, ctx: Context) -> PerformResult {
///         // Send email logic here
///         println!("Sending email to: {}", self.to);
///         Complete::default().into()
///     }
/// }
/// ```
///
/// # Configuration Methods
///
/// The trait provides several methods for configuring job behavior:
///
/// - `queue()`: Specifies which queue the job should be processed in
/// - `max_attempts()`: Sets the maximum number of retry attempts
/// - `backoff()`: Configures the retry delay strategy
///
/// These methods can be overridden to customize job behavior, or they can be configured
/// using the `#[ishikari::worker]` attribute macro.
///
/// # Error Handling
///
/// The `perform` method returns a `PerformResult` which can be one of:
///
/// - `Ok(Status::Complete)`: Job completed successfully
/// - `Ok(Status::Cancel)`: Job was cancelled
/// - `Ok(Status::Snooze)`: Job should be retried after a delay
/// - `Err(PerformError)`: Job failed and should be retried according to backoff strategy
///
/// When returning errors, make sure to use error types that implement `Send` and `Sync`.
/// The `anyhow::Error` type is recommended for this purpose.
///
/// # Example with Error Handling
///
/// ```rust,no_run
/// use ishikari::prelude::*;
/// use sqlx::PgPool;
///
/// // Define application state
/// struct AppState {
///     db_pool: PgPool,
/// }
///
/// // Define a job type
/// #[ishikari::job]
/// struct DataProcessingJob {
///     data: String,
/// }
///
/// #[ishikari::worker]
/// impl Worker for DataProcessingJob {
///     async fn perform(&self, ctx: Context) -> PerformResult {
///         // Access job data
///         let job = ctx.job();
///         
///         // Access shared state
///         let state = ctx.state::<AppState>()?;
///         
///         // Process the data
///         let result = process_data(&self.data).await?;
///         
///         Complete::default().into()
///     }
/// }
///
/// // Helper function for the example
/// async fn process_data(data: &str) -> Result<(), anyhow::Error> {
///     // Process the data
///     Ok(())
/// }
/// ```
///
/// # Retry Behavior
///
/// When a job fails (returns an error), it will be retried according to the configured
/// backoff strategy. The job will be retried until either:
///
/// - It succeeds
/// - It reaches the maximum number of attempts
/// - It is explicitly cancelled
///
/// The backoff strategy can be customized by implementing the `backoff` method or
/// using the `#[ishikari::worker]` attribute macro.
pub trait Worker: Send + Sync {
    /// Returns the type name of the worker.
    ///
    /// This is used internally for serialization and deserialization of jobs.
    /// You typically don't need to override this method.
    fn worker() -> &'static str
    where
        Self: Sized,
    {
        std::any::type_name::<Self>()
    }

    /// Configures the queue the job should be processed in.
    ///
    /// # Returns
    ///
    /// The name of the queue as a static string. Jobs in the same queue are processed
    /// in the order they were received, subject to priority settings.
    ///
    /// # Default
    ///
    /// Returns `"default"` if not overridden.
    fn queue(&self) -> &'static str {
        "default"
    }

    /// Configures the maximum number of times a job can be retried before being discarded.
    ///
    /// # Returns
    ///
    /// The maximum number of attempts as an `i32`. If a job fails this many times,
    /// it will be marked as discarded and won't be retried again.
    ///
    /// # Default
    ///
    /// Returns `20` if not overridden.
    fn max_attempts(&self) -> i32 {
        20
    }

    /// Controls when the next retry attempt should be scheduled.
    ///
    /// This method is called when a job fails and needs to be retried. It determines
    /// how long to wait before the next attempt.
    ///
    /// # Arguments
    ///
    /// * `attempt` - The current attempt number (1-based)
    ///
    /// # Returns
    ///
    /// A `DateTime<Utc>` indicating when the next retry should occur.
    ///
    /// # Default
    ///
    /// Returns a time 5 seconds in the future with exponential backoff if not overridden. A
    /// backoff that panics gets the default instead.
    fn backoff(&self, attempt: i32) -> DateTime<Utc> {
        Backoff::Exponential(Duration::seconds(5)).next_retry(attempt)
    }

    /// Uniqueness for jobs of this type when the insert doesn't set any (see [`Unique`]).
    /// `None` (the default) inserts every job.
    fn unique(&self) -> Option<Unique> {
        None
    }

    /// How long one attempt may run. When it runs longer, the attempt fails with a timeout
    /// error and is retried like any other error. `None` (the default) lets it run. A timeout
    /// that panics fails the attempt, as a panicking `perform` does.
    fn timeout(&self) -> Option<std::time::Duration> {
        None
    }

    /// Performs the actual job processing.
    ///
    /// This is the main method that implements the job's business logic. It receives
    /// a `Context` that provides access to the job's data and shared state.
    ///
    /// # Arguments
    ///
    /// * `context` - A `Context` containing the job data and shared state
    ///
    /// # Returns
    ///
    /// A `PerformResult` indicating the outcome of the job:
    /// - `Complete`: Job completed successfully
    /// - `Cancel`: Job was cancelled
    /// - `Snooze`: Job should be retried after a delay
    /// - `Error`: Job failed and should be retried according to backoff strategy
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// use ishikari::prelude::*;
    /// use sqlx::PgPool;
    ///
    /// // Define application state
    /// struct AppState {
    ///     db_pool: PgPool,
    /// }
    ///
    /// // Define a job type
    /// #[ishikari::job]
    /// struct DataProcessingJob {
    ///     data: String,
    /// }
    ///
    /// #[ishikari::worker]
    /// impl Worker for DataProcessingJob {
    ///     async fn perform(&self, ctx: Context) -> PerformResult {
    ///         // Access job data
    ///         let job = ctx.job();
    ///         
    ///         // Access shared state
    ///         let state = ctx.state::<AppState>()?;
    ///         
    ///         // Process the data
    ///         let result = process_data(&self.data).await?;
    ///         
    ///         Complete::default().into()
    ///     }
    /// }
    ///
    /// // Helper function for the example
    /// async fn process_data(data: &str) -> Result<(), anyhow::Error> {
    ///     // Process the data
    ///     Ok(())
    /// }
    /// ```
    async fn perform(&self, context: Context) -> PerformResult;
}

/// Inserts a new job into the queue.
///
/// This function takes a job that implements the `Worker` trait and inserts it into the database.
/// The job will be processed according to its configuration (queue, max attempts, etc.).
///
/// # Arguments
///
/// * `job` - The job to insert. Must implement `Debug`, `Serialize`, and `Worker` traits.
/// * `executor` - A PostgreSQL executor (can be a connection pool or transaction).
///
/// # Returns
///
/// Returns a `Result` containing the inserted `Job` if successful, or a `sqlx::Error` if the
/// insertion fails.
///
/// # Example
///
/// ```rust,no_run
/// use ishikari::prelude::*;
/// use sqlx::PgPool;
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
///     let pool = PgPool::connect("postgres://...").await?;
///     
///     // Define a job type
///     #[ishikari::job]
///     struct SimpleJob {
///         data: String,
///     }
///
///     #[ishikari::worker]
///     impl Worker for SimpleJob {
///         async fn perform(&self, _ctx: Context) -> PerformResult {
///             println!("Processing: {}", self.data);
///             Complete::default().into()
///         }
///     }
///     
///     // Create and insert a job
///     let job = SimpleJob { data: "test".to_string() };
///     let inserted = ishikari::insert(job, &pool).await?;
///     
///     println!("Job inserted with ID: {}", inserted.id);
/// #   Ok(())
/// # }
/// ```
///
/// # Transaction Support
///
/// The function can be used within a transaction:
///
/// ```rust,no_run
/// use ishikari::prelude::*;
/// use sqlx::PgPool;
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
///     let pool = PgPool::connect("postgres://...").await?;
///     
///     // Define a job type
///     #[ishikari::job]
///     struct BatchJob {
///         id: i32,
///     }
///
///     #[ishikari::worker]
///     impl Worker for BatchJob {
///         async fn perform(&self, _ctx: Context) -> PerformResult {
///             println!("Processing batch {}", self.id);
///             Complete::default().into()
///         }
///     }
///     
///     // Start a transaction
///     let mut tx = pool.begin().await?;
///     
///     // Insert multiple jobs atomically
///     let job1 = ishikari::insert(BatchJob { id: 1 }, &mut *tx).await?;
///     let job2 = ishikari::insert(BatchJob { id: 2 }, &mut *tx).await?;
///     
///     // Commit the transaction
///     tx.commit().await?;
/// #   Ok(())
/// # }
/// ```
/// Insert a job with the worker's options. Returns the new job, or the existing one when the
/// worker is [unique](Worker::unique) and a matching job is held; [`insert_with`] tells them
/// apart and takes options.
///
/// `conn` can be a pool, a connection or a transaction (`&mut *tx`), on Postgres or (with the
/// `sqlite` feature) SQLite. In code generic over the database, pass `&mut tx`.
pub fn insert<'c, J, A>(job: J, conn: A) -> futures::future::BoxFuture<'c, Result<Job, sqlx::Error>>
where
    J: Debug + Serialize + Worker + Send + Sync + 'static,
    A: sqlx::Acquire<'c> + Send + 'c,
    A::Database: JobDatabase,
{
    let inserted = insert_with(job, InsertOpts::new(), conn);
    Box::pin(async move { inserted.await.map(Inserted::into_job) })
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    #[tokio::test]
    async fn test_backoff_fixed() {
        let backoff = Backoff::Fixed(Duration::seconds(10));
        let now = Utc::now();
        let next_retry = backoff.next_retry(1);

        // Should be approximately 10 seconds from now
        let diff = (next_retry - now).num_seconds();
        assert!((9..=11).contains(&diff));
    }

    #[tokio::test]
    async fn test_backoff_linear() {
        let backoff = Backoff::Linear(Duration::seconds(5));

        let retry1 = backoff.next_retry(1);
        let retry2 = backoff.next_retry(2);
        let retry3 = backoff.next_retry(3);

        // Linear backoff should increase linearly
        let diff1 = (retry1 - Utc::now()).num_seconds();
        let diff2 = (retry2 - Utc::now()).num_seconds();
        let diff3 = (retry3 - Utc::now()).num_seconds();

        assert!((4..=6).contains(&diff1)); // ~5 seconds
        assert!((9..=11).contains(&diff2)); // ~10 seconds
        assert!((14..=16).contains(&diff3)); // ~15 seconds
    }

    #[tokio::test]
    async fn test_backoff_exponential() {
        let backoff = Backoff::Exponential(Duration::seconds(2));

        let retry1 = backoff.next_retry(1);
        let retry2 = backoff.next_retry(2);
        let retry3 = backoff.next_retry(3);

        // Exponential backoff: 2 * 2^1 = 4, 2 * 2^2 = 8, 2 * 2^3 = 16
        let diff1 = (retry1 - Utc::now()).num_seconds();
        let diff2 = (retry2 - Utc::now()).num_seconds();
        let diff3 = (retry3 - Utc::now()).num_seconds();

        assert!((3..=5).contains(&diff1)); // ~4 seconds
        assert!((7..=9).contains(&diff2)); // ~8 seconds
        assert!((15..=17).contains(&diff3)); // ~16 seconds
    }

    /// The delay `backoff` gives `attempt`, in milliseconds. `next_retry` reads the clock itself,
    /// so ours is read after it: a delay is then never over-counted, and every range these tests
    /// check ends at the exact delay.
    fn delay_ms(backoff: &Backoff, attempt: i32) -> i64 {
        let next = backoff.next_retry(attempt);
        (next - Utc::now()).num_milliseconds()
    }

    #[test]
    fn high_attempts_are_capped_rather_than_overflowing() {
        for attempt in [40, 63, 64, 100, i32::MAX] {
            for backoff in [
                Backoff::Exponential(Duration::seconds(5)),
                Backoff::ExponentialJitter(Duration::seconds(5)),
                Backoff::Linear(Duration::days(100_000)),
            ] {
                let delay = delay_ms(&backoff, attempt);
                assert!(
                    (MAX_DELAY_MS - 1_000..=MAX_DELAY_MS).contains(&delay),
                    "{attempt}: {delay}"
                );
            }
        }
        let fixed = Backoff::Fixed(Duration::days(100_000_000));
        assert!((MAX_DELAY_MS - 1_000..=MAX_DELAY_MS).contains(&delay_ms(&fixed, 1)));
    }

    #[test]
    fn sub_second_bases_count() {
        // 250 ms * 2^2 = 1 s, not 0 * 2^2.
        let delay = delay_ms(&Backoff::Exponential(Duration::milliseconds(250)), 2);
        assert!((900..=1_000).contains(&delay), "{delay}");
        // 500 ms * 2^1 = 1 s, plus up to as much again in jitter.
        for _ in 0..20 {
            let delay = delay_ms(&Backoff::ExponentialJitter(Duration::milliseconds(500)), 1);
            assert!((900..=2_000).contains(&delay), "{delay}");
        }
    }

    #[test]
    fn a_zero_or_negative_delay_is_now() {
        for backoff in [
            Backoff::ExponentialJitter(Duration::zero()),
            Backoff::Fixed(Duration::seconds(-5)),
            Backoff::Linear(Duration::seconds(5)),
        ] {
            // Now, as read by next_retry: after this test's own clock read, and so up to as long
            // after it as a slow runner takes between the two.
            let before = Utc::now();
            let at = backoff.next_retry(0);
            let after = Utc::now();
            assert!(before <= at && at <= after, "{before} <= {at} <= {after}");
        }
    }

    #[tokio::test]
    async fn test_context_job_access() {
        use std::sync::Arc;

        let job = Arc::new(Job {
            id: 123,
            state: JobState::Executing,
            queue: "test".to_string(),
            worker: "TestWorker".to_string(),
            args: serde_json::json!({}),
            errors: vec![],
            attempt: 1,
            max_attempts: 3,
            attempted_by: None,
            priority: 0,
            tags: vec![],
            meta: None,
            inserted_at: Utc::now(),
            scheduled_at: Utc::now(),
            attempted_at: Some(Utc::now()),
            completed_at: None,
            discarded_at: None,
            cancelled_at: None,
            workflow_id: None,
            claims: 1,
            output: None,
        });

        let state = Arc::new(());
        let context = Context::new(Arc::clone(&job), state);

        let retrieved_job = context.job();
        assert_eq!(retrieved_job.id, 123);
        assert_eq!(retrieved_job.queue, "test");
        assert_eq!(retrieved_job.worker, "TestWorker");
    }

    #[tokio::test]
    async fn test_context_state_access() {
        use std::sync::Arc;

        #[derive(Debug)]
        #[allow(dead_code)]
        struct TestState {
            value: i32,
        }

        let job = Arc::new(Job {
            id: 456,
            state: JobState::Available,
            queue: "test".to_string(),
            worker: "TestWorker".to_string(),
            args: serde_json::json!({}),
            errors: vec![],
            attempt: 0,
            max_attempts: 5,
            attempted_by: None,
            priority: 1,
            tags: vec![],
            meta: None,
            inserted_at: Utc::now(),
            scheduled_at: Utc::now(),
            attempted_at: None,
            completed_at: None,
            discarded_at: None,
            cancelled_at: None,
            workflow_id: None,
            claims: 1,
            output: None,
        });

        let test_state = Arc::new(TestState { value: 42 });
        let context = Context::new(job, test_state as State);

        let retrieved_state = context.state::<TestState>().unwrap();
        assert_eq!(retrieved_state.value, 42);
    }

    #[tokio::test]
    async fn test_context_wrong_state_type() {
        use std::sync::Arc;

        #[derive(Debug)]
        #[allow(dead_code)]
        struct TestState {
            value: i32,
        }

        #[derive(Debug)]
        #[allow(dead_code)]
        struct WrongState {
            other: String,
        }

        let job = Arc::new(Job {
            id: 789,
            state: JobState::Available,
            queue: "test".to_string(),
            worker: "TestWorker".to_string(),
            args: serde_json::json!({}),
            errors: vec![],
            attempt: 0,
            max_attempts: 5,
            attempted_by: None,
            priority: 2,
            tags: vec![],
            meta: None,
            inserted_at: Utc::now(),
            scheduled_at: Utc::now(),
            attempted_at: None,
            completed_at: None,
            discarded_at: None,
            cancelled_at: None,
            workflow_id: None,
            claims: 1,
            output: None,
        });

        let test_state = Arc::new(TestState { value: 42 });
        let context = Context::new(job, test_state as State);

        // Trying to get wrong state type should fail
        let result = context.state::<WrongState>();
        assert!(result.is_err());
    }
}
