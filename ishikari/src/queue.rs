//! Queue management for job processing.
//!
//! This module provides the core queue functionality for Ishikari, including:
//!
//! - `Queue` - The main queue processor that handles job execution
//! - `QueueBuilder` - Builder pattern for configuring queues
//! - `QueueName` - Type-safe queue name handling
//!
//! Queues are responsible for:
//! - Fetching jobs from storage
//! - Executing jobs concurrently
//! - Managing job lifecycle (success, failure, retry)
//! - Respecting concurrency limits
//! - Handling backoff strategies for failed jobs
//!
//! # Example
//!
//! ```rust,no_run
//! use ishikari::{Queue, Postgres, Engine};
//! use std::{sync::Arc, time::Duration};
//! use sqlx::PgPool;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//!     let database_url = std::env::var("DATABASE_URL")?;
//!     let pool = PgPool::connect(&database_url).await?;
//!     let storage = Arc::new(Postgres::new(pool));
//!     let state = Arc::new(());
//!
//!     let queue = Queue::builder("my_queue")
//!         .concurrency(5)
//!         .interval(Duration::from_secs(1))
//!         .build(storage, state);
//!
//!     queue.start();
//! #   Ok(())
//! # }
//! ```

use crate::cancellation::Cancellation;
use crate::{
    Backend, Backoff, CancelReason, Context, ErrorKind, Job, Postgres, State, Status, Worker,
};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use futures::FutureExt;
use std::any::Any;
use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;
use tokio::sync::{watch, Notify};
use tokio::task::{JoinError, JoinSet};
use tokio::time::MissedTickBehavior;
use tracing::{debug, error, info, instrument, warn};

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct QueueName(Arc<str>);

impl From<&str> for QueueName {
    fn from(name: &str) -> Self {
        Self(name.into())
    }
}

impl QueueName {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A builder for configuring and creating a new `Queue`.
///
/// This struct allows you to set the queue's name, concurrency, and polling interval before
/// adding it to an [`Engine`](crate::Engine).
///
/// # Example
///
/// ```rust
/// use ishikari::Queue;
/// use std::time::Duration;
///
/// let queue = Queue::builder("my_queue")
///     .concurrency(5)
///     .interval(Duration::from_secs(2));
/// ```
#[derive(Debug)]
pub struct QueueBuilder {
    pub name: QueueName,
    pub concurrency: Option<u32>,
    pub interval: Option<Duration>,
}

impl QueueBuilder {
    /// Sets the concurrency level for the queue.
    ///
    /// This determines how many jobs can be executed concurrently.
    pub fn concurrency(mut self, concurrency: u32) -> Self {
        self.concurrency = Some(concurrency);
        self
    }

    /// Sets the polling interval for the queue. Defaults to 1 second.
    ///
    /// Polling is the fallback: a queue in an [`Engine`](crate::Engine) is also woken when jobs
    /// become available in it (see [`EngineBuilder::listen`](crate::EngineBuilder::listen)), and
    /// a slot whose job finishes is refilled at once while there are jobs waiting. Panics if
    /// `interval` is zero.
    #[track_caller]
    pub fn interval(mut self, interval: Duration) -> Self {
        self.interval = Some(crate::nonzero(interval, "the queue's interval"));
        self
    }

    /// Builds the queue with the specified storage and state.
    ///
    /// # Arguments
    ///
    /// * `storage` - The storage backend for job persistence.
    /// * `state` - The shared state for job execution.
    ///
    /// # Returns
    ///
    /// Returns a new `Queue` instance.
    pub fn build<B: Backend>(self, storage: Arc<B>, state: State) -> Queue<B> {
        let node = crate::engine::default_node_name(self.name.as_str());
        let (_, stop) = watch::channel(None);
        self.build_on(storage, state, node.into(), stop, Arc::default())
    }

    /// Build the queue to run on `node` (the engine's node name), stopping when `stop` is set
    /// and claiming jobs whenever `wake` is notified.
    pub(crate) fn build_on<B: Backend>(
        self,
        storage: Arc<B>,
        state: State,
        node: Arc<str>,
        stop: watch::Receiver<Option<Instant>>,
        wake: Arc<Notify>,
    ) -> Queue<B> {
        let concurrency = self.concurrency.unwrap_or(10);
        Queue {
            node,
            concurrency,
            interval: self.interval.unwrap_or(Duration::from_secs(1)),
            name: self.name,
            state,
            storage,
            stop,
            wake,
            heartbeat: Duration::from_secs(15),
        }
    }
}

/// A queue for processing jobs asynchronously.
///
/// This struct manages job execution, polling, and concurrency. Queues are usually built and
/// started by an [`Engine`](crate::Engine).
///
/// # Fields
///
/// * `concurrency` - The number of jobs that can be executed concurrently.
/// * `interval` - The polling interval for checking new jobs.
/// * `name` - The name of the queue.
/// * `state` - The shared state for job execution.
/// * `storage` - The storage backend for job persistence.
#[derive(Debug)]
pub struct Queue<B: Backend = Postgres> {
    /// The node jobs are claimed for.
    pub node: Arc<str>,
    pub concurrency: u32,
    pub interval: Duration,
    pub name: QueueName,
    pub state: State,
    pub storage: Arc<B>,
    /// Set to a deadline to stop the queue.
    stop: watch::Receiver<Option<Instant>>,
    /// Notified when jobs became available in the queue.
    wake: Arc<Notify>,
    /// How often a queue started on its own records that its node is alive.
    heartbeat: Duration,
}

impl Queue {
    /// Creates a new `QueueBuilder` with the specified queue name.
    pub fn builder(name: &str) -> QueueBuilder {
        QueueBuilder {
            name: name.into(),
            concurrency: None,
            interval: None,
        }
    }
}

impl<B: Backend> Queue<B> {
    /// How often a queue started on its own (with [`start`](Queue::start)) records that its
    /// node is alive, so that no engine's rescuer takes its running jobs for lost. Defaults to 15
    /// seconds; keep it well under the `node_timeout` of the engines on the same schema. An
    /// engine's queues use the engine's heartbeat instead. Panics if `interval` is zero.
    #[track_caller]
    pub fn heartbeat_interval(mut self, interval: Duration) -> Self {
        self.heartbeat = crate::nonzero(interval, "the queue's heartbeat_interval");
        self
    }

    /// Starts the queue, polling for jobs at the specified interval.
    ///
    /// This method spawns a new task to run the queue asynchronously, heartbeating as its own
    /// node (`{queue}-{host}-{pid}-{random}`, in `ishikari_nodes`). A queue started this way
    /// runs until the runtime stops; queues an [`Engine`](crate::Engine) starts stop with
    /// [`Engine::shutdown`](crate::Engine::shutdown).
    #[instrument(skip(self), fields(queue = self.name.as_str()))]
    pub fn start(self) {
        let (storage, node, every) = (self.storage.clone(), self.node.clone(), self.heartbeat);
        let queues = vec![self.name.as_str().to_string()];
        let heartbeat = crate::engine::supervise("heartbeat", move || {
            crate::engine::heartbeat(storage.clone(), node.clone(), queues.clone(), every)
        });
        let run = self.spawn();
        // The heartbeat lasts as long as the queue.
        tokio::spawn(async move {
            tokio::select! {
                _ = run => {}
                _ = heartbeat => {}
            }
        });
    }

    /// Start polling in a background task, returning its handle.
    pub(crate) fn spawn(self) -> tokio::task::JoinHandle<QueueStop> {
        info!(queue = self.name.as_str(), "starting queue");
        tokio::spawn(self.run())
    }

    /// Claim jobs until told to stop, then drain. A panic in claiming is logged and claiming
    /// starts again after a backoff (see [`supervise`](crate::engine::supervise)); the jobs
    /// already running carry on.
    #[instrument(skip(self), fields(queue = self.name.as_str()))]
    async fn run(mut self) -> QueueStop {
        let mut running = Running::default();
        let mut delay = RESTART_AFTER.0;
        loop {
            let started = Instant::now();
            let panic = match AssertUnwindSafe(self.claim(&mut running))
                .catch_unwind()
                .await
            {
                Ok(deadline) => return self.drain(running, deadline).await,
                Err(panic) => extract_panic_message(&panic),
            };
            if started.elapsed() >= RESTART_AFTER.1 {
                delay = RESTART_AFTER.0;
            }
            error!(
                panic,
                running = running.set.len(),
                restart_in = ?delay,
                "queue panicked; restarting it, its running jobs carry on"
            );
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                deadline = stop_requested(&mut self.stop) => {
                    return self.drain(running, deadline).await;
                }
            }
            delay = (delay * 2).min(RESTART_AFTER.1);
        }
    }

    /// Claim jobs on every poll, whenever woken, and as slots free up while jobs are waiting,
    /// until told to stop. Returns the stop's deadline.
    async fn claim(&mut self, running: &mut Running) -> Instant {
        let mut interval = tokio::time::interval(self.interval);
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // How often running jobs are checked for having been cancelled or moved on.
        let mut check = tokio::time::interval(self.interval);
        check.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // Whether jobs may be waiting: the last claim filled every free slot, or there was no
        // slot to claim into. A slot that frees up is then refilled at once.
        let mut waiting = false;
        loop {
            tokio::select! {
                _ = interval.tick() => {
                    debug!("polling jobs");
                    waiting = self.execute_jobs(running).await;
                }
                _ = self.wake.notified() => {
                    debug!("woken: jobs became available");
                    waiting = self.execute_jobs(running).await;
                }
                Some(done) = running.set.join_next_with_id(), if !running.set.is_empty() => {
                    running.forget(done);
                    running.reap();
                    if waiting {
                        waiting = self.execute_jobs(running).await;
                    }
                }
                _ = check.tick(), if !running.jobs.is_empty() => {
                    self.stop_moved_on(running).await;
                }
                deadline = stop_requested(&mut self.stop) => return deadline,
            }
        }
    }

    /// Cancel the runs whose jobs were cancelled or moved on without them (rescued, retried or
    /// deleted) while they ran.
    async fn stop_moved_on(&self, running: &Running) {
        let claimed: Vec<(i64, i64)> = running
            .jobs
            .values()
            .filter(|run| !run.cancellation.token().is_cancelled())
            .map(|run| (run.id, run.claims))
            .collect();
        if claimed.is_empty() {
            return;
        }
        let moved = match self.storage.moved_on(&claimed).await {
            Ok(moved) => moved,
            Err(e) => {
                warn!(error = %e, "failed to check running jobs for cancellation");
                return;
            }
        };
        for (id, claims, cancelled) in moved {
            let reason = if cancelled {
                CancelReason::Cancelled
            } else {
                CancelReason::Lost
            };
            for run in running
                .jobs
                .values()
                .filter(|run| run.id == id && run.claims == claims)
            {
                info!(id, ?reason, "stopping a running job");
                run.cancellation.cancel(reason);
            }
        }
    }

    /// Claim as many jobs as there are free slots and start them. Jobs still running count
    /// against the limit. Returns whether more jobs may be waiting: every free slot was filled,
    /// or none was free.
    async fn execute_jobs(&self, running: &mut Running) -> bool {
        let free = self.concurrency as usize - running.set.len().min(self.concurrency as usize);
        if free == 0 {
            return true;
        }
        let jobs = match self
            .storage
            .claim(self.name.as_str(), &self.node, free as i32)
            .await
        {
            Ok(jobs) => jobs,
            Err(e) => {
                error!(error = ?e, "failed to fetch jobs");
                return false;
            }
        };
        if jobs.is_empty() {
            return false;
        }
        let (count, filled) = (jobs.len(), jobs.len() == free);
        for job in jobs {
            let run = Run {
                id: job.id,
                claims: job.claims,
                cancellation: Cancellation::default(),
            };
            let handle = running.set.spawn(run_job(
                Arc::clone(&self.storage),
                Arc::clone(&self.state),
                job,
                run.cancellation.clone(),
            ));
            running.jobs.insert(handle.id(), run);
        }
        info!(count, "executing jobs");
        filled
    }

    /// Stop claiming, tell running jobs to stop ([`CancelReason::Shutdown`]) and let them finish
    /// until `deadline`, then abort the rest and give their jobs back to the queue with the
    /// attempt refunded: they were interrupted, not failed.
    async fn drain(self, mut running: Running, deadline: Instant) -> QueueStop {
        for run in running.jobs.values() {
            run.cancellation.cancel(CancelReason::Shutdown);
        }
        let mut finished = 0;
        let grace = tokio::time::sleep_until(deadline.into());
        tokio::pin!(grace);
        while !running.set.is_empty() {
            tokio::select! {
                Some(done) = running.set.join_next_with_id() => {
                    running.forget(done);
                    finished += 1;
                }
                _ = &mut grace => break,
            }
        }
        let left: Vec<(i64, i64)> = running
            .jobs
            .values()
            .map(|run| (run.id, run.claims))
            .collect();
        running.set.abort_all();
        while running.set.join_next().await.is_some() {}
        let returned = if left.is_empty() {
            0
        } else {
            match self.storage.give_back(&left).await {
                Ok(n) => n,
                Err(e) => {
                    error!(error = %e, "failed to give back interrupted jobs");
                    0
                }
            }
        };
        info!(finished, returned, "queue stopped");
        QueueStop { finished, returned }
    }
}

/// What a queue did when it stopped.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QueueStop {
    /// Jobs that finished during the grace period.
    pub finished: usize,
    /// Jobs interrupted when the grace period ran out, given back to the queue.
    pub returned: usize,
}

/// A queue's running jobs: their tasks, and the run of the job each task runs.
#[derive(Default)]
struct Running {
    set: JoinSet<()>,
    jobs: HashMap<tokio::task::Id, Run>,
}

/// A running job: its id, the claim it runs under, and what stops it.
struct Run {
    id: i64,
    claims: i64,
    cancellation: Cancellation,
}

impl Running {
    /// Forget a task that finished.
    fn forget(&mut self, done: Result<(tokio::task::Id, ()), JoinError>) {
        let id = match done {
            Ok((id, ())) => id,
            Err(e) => e.id(),
        };
        self.jobs.remove(&id);
    }

    /// Forget every task that has finished.
    fn reap(&mut self) {
        while let Some(done) = self.set.try_join_next_with_id() {
            self.forget(done);
        }
    }
}

/// Resolves with the deadline once a stop is requested; never, for a queue nobody can stop.
async fn stop_requested(stop: &mut watch::Receiver<Option<Instant>>) -> Instant {
    loop {
        if let Some(deadline) = *stop.borrow_and_update() {
            return deadline;
        }
        if stop.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// How long to wait before restarting a task that panicked: the first, doubled on each panic up
/// to the second. A task that ran at least the second before it panicked waits the first again.
pub(crate) const RESTART_AFTER: (Duration, Duration) =
    (Duration::from_secs(1), Duration::from_secs(60));

/// Extracts a human-readable message from a panic payload.
pub(crate) fn extract_panic_message(panic: &Box<dyn Any + Send>) -> String {
    if let Some(s) = panic.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic".to_string()
    }
}

/// What a run came to, to be written back to its job.
enum Outcome {
    /// Completed, with its output.
    Complete(Option<serde_json::Value>),
    Cancel(Option<String>),
    Snooze(u64),
    Error(ErrorKind, String, DateTime<Utc>),
    /// Failed (the error) once told to stop for a shutdown: given back, not recorded, unless
    /// that fails.
    Interrupted(String),
}

impl Outcome {
    fn name(&self) -> &'static str {
        match self {
            Outcome::Complete(_) => "complete",
            Outcome::Cancel(_) => "cancel",
            Outcome::Snooze(_) => "snooze",
            Outcome::Error(..) | Outcome::Interrupted(_) => "error",
        }
    }
}

/// Run one claimed job and record its outcome. A run that failed once told to stop for a
/// shutdown is given back with the attempt refunded instead: it was interrupted.
async fn run_job<B: Backend>(storage: Arc<B>, state: State, job: Job, cancellation: Cancellation) {
    let outcome = run(&job, state, &cancellation).await;
    if let Outcome::Interrupted(_) = outcome {
        match storage.give_back(&[(job.id, job.claims)]).await {
            Ok(_) => {
                info!(id = job.id, "job stopped for shutdown; given back");
                return;
            }
            Err(e) => {
                error!(id = job.id, error = %e, "failed to give back a job stopped for shutdown; recording its error");
            }
        }
    }
    record(&*storage, &job, &outcome).await;
}

/// Run the job's worker, turning its panics and its timeout into errors.
async fn run(job: &Job, state: State, cancellation: &Cancellation) -> Outcome {
    let worker = match job.worker() {
        Ok(worker) => worker,
        Err(_) if unknown_worker(job) => {
            let delay = unknown_worker_delay(job.attempt);
            warn!(
                id = job.id,
                worker = %job.worker,
                retry_in_secs = delay,
                "this node doesn't have the job's worker; putting the job back for a node that does"
            );
            return Outcome::Snooze(delay);
        }
        Err(e) => {
            error!(id = job.id, error = %e, "failed to deserialize worker");
            return Outcome::Error(
                ErrorKind::Error,
                e.to_string(),
                default_backoff(job.attempt),
            );
        }
    };
    let limit = match catch_unwind(AssertUnwindSafe(|| worker.timeout())) {
        Ok(limit) => limit,
        Err(panic) => {
            let panic_msg = extract_panic_message(&panic);
            error!(id = job.id, attempt = job.attempt, panic = %panic_msg, "worker's timeout panicked");
            return Outcome::Error(
                ErrorKind::Panic,
                format!("Worker's timeout panicked: {panic_msg}"),
                retry_at(&*worker, job),
            );
        }
    };
    let context =
        Context::new(Arc::new(job.clone()), state).with_cancellation(cancellation.clone());

    // Wrap perform in catch_unwind to handle panics gracefully, and in the worker's timeout.
    let run = AssertUnwindSafe(worker.perform(context)).catch_unwind();
    let result = match limit {
        Some(limit) => match tokio::time::timeout(limit, run).await {
            Ok(result) => result,
            Err(_) => {
                cancellation.cancel(CancelReason::Timeout);
                error!(id = job.id, attempt = job.attempt, ?limit, "job timed out");
                return Outcome::Error(
                    ErrorKind::Timeout,
                    format!("timed out after {limit:?}"),
                    retry_at(&*worker, job),
                );
            }
        },
        None => run.await,
    };
    // Told to stop for a shutdown before it returned: an error is the interruption's.
    let interrupted = cancellation.reason() == Some(CancelReason::Shutdown);

    match result {
        Ok(Ok(Status::Complete(complete))) => match complete.output.transpose() {
            Ok(output) => {
                info!(id = job.id, result = complete.message, "job completed");
                Outcome::Complete(output)
            }
            Err(e) => {
                error!(id = job.id, attempt = job.attempt, error = %e, "job's output couldn't be serialized");
                Outcome::Error(
                    ErrorKind::Error,
                    format!("its output couldn't be serialized: {e}"),
                    retry_at(&*worker, job),
                )
            }
        },
        Ok(Ok(Status::Cancel(cancel))) => {
            info!(id = job.id, reason = cancel.0, "job cancelled");
            Outcome::Cancel(cancel.0)
        }
        Ok(Ok(Status::Snooze(snooze))) => {
            info!(id = job.id, snooze = snooze.0, "job snoozed");
            Outcome::Snooze(snooze.0)
        }
        Ok(Err(e)) => {
            let error = error_chain(&*e);
            if interrupted {
                info!(id = job.id, error, "job stopped for shutdown");
                return Outcome::Interrupted(error);
            }
            error!(id = job.id, attempt = job.attempt, error, "job failed");
            Outcome::Error(ErrorKind::Error, error, retry_at(&*worker, job))
        }
        Err(panic_info) => {
            let panic_msg = extract_panic_message(&panic_info);
            if interrupted {
                info!(id = job.id, panic = %panic_msg, "job stopped for shutdown");
                return Outcome::Interrupted(format!("Worker panicked: {panic_msg}"));
            }
            error!(id = job.id, attempt = job.attempt, panic = %panic_msg, "worker panicked");
            Outcome::Error(
                ErrorKind::Panic,
                format!("Worker panicked: {panic_msg}"),
                retry_at(&*worker, job),
            )
        }
    }
}

/// Whether the job's worker is a type this binary doesn't have, as when a node of the next (or
/// the last) deploy inserted it: its tag alone isn't found. Its args failing to fit a type that
/// is found is an error, not this.
fn unknown_worker(job: &Job) -> bool {
    let Some(tag) = job.args.get("ishikari_worker").and_then(|t| t.as_str()) else {
        return false;
    };
    let tag_only = serde_json::json!({ "ishikari_worker": tag });
    match serde_json::from_value::<Box<dyn Worker>>(tag_only) {
        Ok(_) => false,
        Err(e) => e
            .to_string()
            .starts_with(&format!("unknown variant `{tag}`")),
    }
}

/// How long a job whose worker this node doesn't have waits to be claimed again, in seconds: 5,
/// doubling with each attempt up to 5 minutes. The wait doesn't use an attempt.
fn unknown_worker_delay(attempt: i32) -> u64 {
    (5u64 << (attempt.clamp(1, 7) - 1)).min(300)
}

/// An error and its sources: `outer: inner: root`.
fn error_chain(error: &(dyn std::error::Error + 'static)) -> String {
    let mut chain = error.to_string();
    let mut source = error.source();
    while let Some(e) = source {
        chain.push_str(": ");
        chain.push_str(&e.to_string());
        source = e.source();
    }
    chain
}

/// When to run a failed job again: the worker's backoff, or the default when it panics.
fn retry_at(worker: &dyn Worker, job: &Job) -> DateTime<Utc> {
    catch_unwind(AssertUnwindSafe(|| worker.backoff(job.attempt))).unwrap_or_else(|panic| {
        let panic_msg = extract_panic_message(&panic);
        error!(id = job.id, attempt = job.attempt, panic = %panic_msg, "worker's backoff panicked; using the default");
        default_backoff(job.attempt)
    })
}

/// The default [`Worker::backoff`].
fn default_backoff(attempt: i32) -> DateTime<Utc> {
    Backoff::Exponential(ChronoDuration::seconds(5)).next_retry(attempt)
}

/// How long a failed outcome write is retried. Until it is written the job stays executing, and
/// a live node's jobs aren't rescued, so a transient error (a dropped connection, a failover)
/// mustn't drop it.
const RECORD_FOR: Duration = Duration::from_secs(60);

/// Write the outcome, retrying a failed write with backoff for up to [`RECORD_FOR`]. A job that
/// moved on while it ran (rescued, cancelled or retried) keeps its new state; the result is
/// dropped. An outcome that still can't be written is replaced by an error saying so, retried
/// the same way, so the job doesn't stay executing (holding its unique key and its workflow)
/// while its node lives.
async fn record<B: Backend>(storage: &B, job: &Job, outcome: &Outcome) {
    let Err(e) = write(storage, job, outcome).await else {
        return;
    };
    let name = outcome.name();
    error!(id = job.id, outcome = name, error = %e, "failed to record job outcome; recording an error instead");
    let fallback = Outcome::Error(
        ErrorKind::Error,
        format!("its outcome ({name}) couldn't be recorded: {e}"),
        default_backoff(job.attempt),
    );
    if let Err(e) = write(storage, job, &fallback).await {
        error!(id = job.id, error = %e, "failed to record job outcome; giving up, the job stays executing until its node stops");
    }
}

/// Write the outcome, retrying a failed write with backoff for up to [`RECORD_FOR`]. The error
/// of the last try when it never went through.
async fn write<B: Backend>(storage: &B, job: &Job, outcome: &Outcome) -> Result<(), sqlx::Error> {
    let started = Instant::now();
    let mut delay = Duration::from_millis(100);
    loop {
        let written = match outcome {
            Outcome::Complete(output) => storage.complete(job, output.as_ref()).await,
            Outcome::Cancel(reason) => storage.cancel(job, reason.as_deref()).await,
            Outcome::Snooze(seconds) => storage.snooze(job, *seconds).await,
            Outcome::Error(kind, error, retry_at) => {
                storage.error(job, *kind, error, *retry_at).await
            }
            Outcome::Interrupted(error) => {
                let retry_at = default_backoff(job.attempt);
                storage.error(job, ErrorKind::Error, error, retry_at).await
            }
        };
        let outcome = outcome.name();
        match written {
            Ok(true) => return Ok(()),
            Ok(false) => {
                warn!(
                    id = job.id,
                    attempt = job.attempt,
                    outcome,
                    "job changed while it ran; result dropped"
                );
                return Ok(());
            }
            Err(e) if started.elapsed() + delay < RECORD_FOR => {
                warn!(id = job.id, outcome, error = %e, retry_in = ?delay, "failed to record job outcome; retrying");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(5));
            }
            Err(e) => return Err(e),
        }
    }
}
