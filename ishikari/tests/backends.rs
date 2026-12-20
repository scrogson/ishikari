//! The engine's behaviour on every backend: each scenario runs against Postgres and, with the
//! `sqlite` feature, SQLite. A scenario is written once, over [`Harness`]; `scenarios!` runs it
//! on each backend.

mod common;

use common::{eventually, TestDb};
use ishikari::prelude::*;
use ishikari::workflows::Pipeline;
use ishikari::{Backend, Cron, Engine, InsertOpts, JobState, Postgres, Queue, Unique};
use std::time::Duration;

/// A fresh, migrated store of one backend, and how to look inside it.
trait Harness: Sized {
    type B: Backend;

    /// `None` when database tests are switched off.
    async fn start() -> Option<Self>;
    fn backend(&self) -> Self::B;
    async fn finish(self);

    /// A workflow's state, as text, or `None` once it's gone.
    async fn workflow_state(&self, id: i64) -> Option<String>;
    /// The ids and states of a workflow's jobs, in the order they were inserted.
    async fn workflow_jobs(&self, id: i64) -> Vec<(i64, String)>;
}

struct PostgresHarness(TestDb);

impl Harness for PostgresHarness {
    type B = Postgres;

    async fn start() -> Option<Self> {
        TestDb::new().await.map(Self)
    }

    fn backend(&self) -> Postgres {
        Postgres::new(self.0.pool.clone())
    }

    async fn finish(self) {
        self.0.finish().await
    }

    async fn workflow_state(&self, id: i64) -> Option<String> {
        sqlx::query_scalar("SELECT state FROM ishikari_workflows WHERE id = $1")
            .bind(id)
            .fetch_optional(&self.0.pool)
            .await
            .unwrap()
    }

    async fn workflow_jobs(&self, id: i64) -> Vec<(i64, String)> {
        sqlx::query_as(
            "SELECT id, state::text FROM ishikari_jobs WHERE workflow_id = $1 ORDER BY id",
        )
        .bind(id)
        .fetch_all(&self.0.pool)
        .await
        .unwrap()
    }
}

#[cfg(feature = "sqlite")]
struct SqliteHarness(std::path::PathBuf);

#[cfg(feature = "sqlite")]
impl Harness for SqliteHarness {
    type B = ishikari::Sqlite;

    async fn start() -> Option<Self> {
        let path = std::env::temp_dir().join(format!("ishikari-{}.db", uuid::Uuid::new_v4()));
        let sqlite = ishikari::Sqlite::connect(path.to_str().unwrap())
            .await
            .expect("open the database");
        sqlite.migrate().await.expect("migrate");
        Some(Self(path))
    }

    fn backend(&self) -> ishikari::Sqlite {
        // A second pool on the same file, as another part of the app would open it.
        let url = self.0.to_str().unwrap().to_string();
        let options = url
            .parse::<sqlx::sqlite::SqliteConnectOptions>()
            .unwrap()
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .busy_timeout(Duration::from_secs(5));
        ishikari::Sqlite::new(sqlx::sqlite::SqlitePoolOptions::new().connect_lazy_with(options))
    }

    async fn workflow_state(&self, id: i64) -> Option<String> {
        sqlx::query_scalar("SELECT state FROM ishikari_workflows WHERE id = ?1")
            .bind(id)
            .fetch_optional(self.backend().pool())
            .await
            .unwrap()
    }

    async fn workflow_jobs(&self, id: i64) -> Vec<(i64, String)> {
        sqlx::query_as("SELECT id, state FROM ishikari_jobs WHERE workflow_id = ?1 ORDER BY id")
            .bind(id)
            .fetch_all(self.backend().pool())
            .await
            .unwrap()
    }

    async fn finish(self) {
        for suffix in ["", "-wal", "-shm"] {
            let mut path = self.0.clone().into_os_string();
            path.push(suffix);
            let _ = std::fs::remove_file(path);
        }
    }
}

#[ishikari::job]
#[derive(Clone)]
struct Report;

#[ishikari::worker]
impl Worker for Report {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        Complete::default()
            .output(&serde_json::json!({"rows": 3}))
            .into()
    }
}

#[ishikari::job]
#[derive(Clone)]
struct Fails;

#[ishikari::worker(max_attempts = 2)]
impl Worker for Fails {
    fn backoff(&self, _attempt: i32) -> chrono::DateTime<chrono::Utc> {
        chrono::Utc::now()
    }

    async fn perform(&self, _ctx: Context) -> PerformResult {
        Err("nope".into())
    }
}

#[ishikari::job]
struct Snoozes;

#[ishikari::worker(max_attempts = 1)]
impl Worker for Snoozes {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        Snooze(3600).into()
    }
}

#[ishikari::job]
struct Cancels;

#[ishikari::worker]
impl Worker for Cancels {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        Cancel(Some("not needed".into())).into()
    }
}

fn engine<B: Backend>(backend: B) -> Engine<B> {
    Engine::builder("backends")
        .with_queue(Queue::builder("default").interval(Duration::from_millis(20)))
        .stager_interval(Duration::from_millis(20))
        .start(backend)
}

async fn state<B: Backend>(engine: &Engine<B>, id: i64) -> JobState {
    engine.job(id).await.unwrap().expect("the job").state
}

async fn wait_for<B: Backend>(engine: &Engine<B>, id: i64, want: JobState) {
    eventually(
        &format!("job {id} is {want:?}"),
        Duration::from_secs(10),
        || async { state(engine, id).await == want },
    )
    .await;
}

async fn a_job_completes_with_its_output<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let engine = engine(h.backend());
    let id = engine.insert(Report).await.unwrap().id;
    wait_for(&engine, id, JobState::Completed).await;
    let job = engine.job(id).await.unwrap().unwrap();
    assert_eq!(job.attempt, 1);
    assert_eq!(job.attempted_by.unwrap(), [engine.node()]);
    assert!(job.completed_at.is_some());
    let output: serde_json::Value = engine.job_output(id).await.unwrap().unwrap();
    assert_eq!(output, serde_json::json!({"rows": 3}));
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_failing_job_is_retried_then_discarded<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let engine = engine(h.backend());
    let id = engine.insert(Fails).await.unwrap().id;
    wait_for(&engine, id, JobState::Discarded).await;
    let job = engine.job(id).await.unwrap().unwrap();
    assert_eq!((job.attempt, job.errors.len()), (2, 2));
    assert_eq!(job.errors[1]["error"], "nope");
    assert_eq!(job.errors[1]["kind"], "error");
    assert!(job.discarded_at.is_some());
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_scheduled_job_runs_when_it_is_due<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let engine = engine(h.backend());
    let opts = InsertOpts::new().schedule_in(Duration::from_millis(1500));
    let id = engine
        .insert_with(Report, opts, engine.storage().pool())
        .await
        .unwrap()
        .into_job()
        .id;
    assert_eq!(state(&engine, id).await, JobState::Scheduled);
    wait_for(&engine, id, JobState::Completed).await;
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_snoozed_job_is_scheduled_again<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let engine = engine(h.backend());
    let id = engine.insert(Snoozes).await.unwrap().id;
    wait_for(&engine, id, JobState::Scheduled).await;
    let job = engine.job(id).await.unwrap().unwrap();
    // The run didn't use up its only attempt.
    assert_eq!((job.attempt, job.max_attempts), (1, 2));
    assert!(job.scheduled_at > chrono::Utc::now() + chrono::Duration::minutes(59));
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_run_can_cancel_its_job<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let engine = engine(h.backend());
    let id = engine.insert(Cancels).await.unwrap().id;
    wait_for(&engine, id, JobState::Cancelled).await;
    let job = engine.job(id).await.unwrap().unwrap();
    assert!(job.cancelled_at.is_some());
    assert_eq!(job.errors[0]["error"], "not needed");
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_waiting_job_can_be_cancelled_and_retried<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let engine = engine(h.backend());
    let opts = InsertOpts::new().schedule_in(Duration::from_secs(3600));
    let id = engine
        .insert_with(Report, opts, engine.storage().pool())
        .await
        .unwrap()
        .into_job()
        .id;
    assert!(engine
        .cancel_job(id, Some("changed my mind"))
        .await
        .unwrap());
    assert!(
        !engine.cancel_job(id, None).await.unwrap(),
        "already finished"
    );
    let job = engine.job(id).await.unwrap().unwrap();
    assert_eq!(job.state, JobState::Cancelled);
    assert_eq!(job.errors[0]["kind"], "cancelled");
    assert_eq!(job.errors[0]["error"], "changed my mind");

    assert!(engine.retry_job(id).await.unwrap());
    wait_for(&engine, id, JobState::Completed).await;
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_paused_queue_keeps_its_jobs_until_resumed<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let engine = engine(h.backend());
    assert!(engine.pause_queue("default").await.unwrap());
    assert!(
        !engine.pause_queue("default").await.unwrap(),
        "already paused"
    );
    let id = engine.insert(Report).await.unwrap().id;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(state(&engine, id).await, JobState::Available);
    let paused = engine.storage().paused_queues().await.unwrap();
    assert_eq!(paused.len(), 1);
    assert_eq!(paused[0].queue, "default");

    assert!(engine.resume_queue("default").await.unwrap());
    wait_for(&engine, id, JobState::Completed).await;
    assert!(engine.storage().paused_queues().await.unwrap().is_empty());
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_unique_job_is_inserted_once<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    // No engine: nothing runs the jobs.
    let insert = |job: Report| {
        let opts = InsertOpts::new().unique(Unique::new());
        H::B::insert_with(job, opts, backend.pool())
    };
    let first = insert(Report).await.unwrap();
    let second = insert(Report).await.unwrap();
    assert!(!first.is_duplicate());
    assert!(second.is_duplicate());
    assert_eq!(first.job().id, second.job().id);
    h.finish().await;
}

async fn a_job_is_given_back_when_it_moved_on_without_its_run<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let job = H::B::insert_with(Report, InsertOpts::new(), backend.pool())
        .await
        .unwrap()
        .into_job();
    let claimed = backend.claim("default", "node-a", 10).await.unwrap();
    assert_eq!(claimed.len(), 1);
    let claim = (claimed[0].id, claimed[0].claims);
    assert_eq!(claimed[0].state, JobState::Executing);
    assert!(backend.moved_on(&[claim]).await.unwrap().is_empty());

    assert_eq!(backend.give_back(&[claim]).await.unwrap(), 1);
    let back = backend.job(job.id).await.unwrap().unwrap();
    assert_eq!((back.state, back.attempt), (JobState::Available, 0));
    // A stale claim finds the job moved on, and its outcome is dropped.
    assert_eq!(
        backend.moved_on(&[claim]).await.unwrap(),
        [(claim.0, claim.1, false)]
    );
    assert!(!backend.complete(&claimed[0], None).await.unwrap());
    h.finish().await;
}

async fn a_job_whose_node_stopped_is_rescued<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let job = H::B::insert_with(Report, InsertOpts::new(), backend.pool())
        .await
        .unwrap()
        .into_job();
    backend.claim("default", "lost-node", 10).await.unwrap();
    backend
        .heartbeat("lost-node", &["default".into()])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    // Its node's heartbeat is fresh enough: nothing to rescue.
    let timeout = Duration::from_secs(30);
    assert!(backend.rescue(timeout, timeout).await.unwrap().is_empty());
    let rescued = backend
        .rescue(Duration::from_millis(20), timeout)
        .await
        .unwrap();
    assert_eq!(rescued, [(job.id, "lost-node".to_string())]);
    let job = backend.job(job.id).await.unwrap().unwrap();
    assert_eq!(job.state, JobState::Retryable);
    assert_eq!(job.errors[0]["kind"], "rescued");
    h.finish().await;
}

/// The slots of the `tick` cron's jobs, in id order. Ids are scanned from 1 (each store is fresh)
/// until 50 in a row are missing: a unique insert that found its slot taken uses up an id on
/// Postgres, and can retry, so gaps are expected.
async fn tick_slots<B: Backend>(backend: &B) -> Vec<String> {
    let (mut slots, mut missing, mut id) = (Vec::new(), 0, 1);
    while missing < 50 {
        match backend.job(id).await.unwrap() {
            Some(job) => {
                missing = 0;
                let meta = job.meta.unwrap_or_default();
                if meta["cron"] == "tick" {
                    slots.push(meta["slot"].as_str().unwrap().to_string());
                }
            }
            None => missing += 1,
        }
        id += 1;
    }
    slots
}

async fn two_engines_insert_each_cron_slot_once<H: Harness>() {
    let Some(h) = H::start().await else { return };
    // No queue runs the jobs, so each slot's job stays to be counted.
    let engine = |name: &str| {
        Engine::builder(name)
            .cron_interval(Duration::from_millis(100))
            .cron_catch_up(Duration::from_secs(3))
            .cron(Cron::new("tick", "* * * * * *", || Report).unwrap())
            .start(h.backend())
    };
    let (a, b) = (engine("a"), engine("b"));
    let backend = h.backend();

    // The last 3 seconds' slots are caught up, then one a second follows.
    eventually(
        "cron slots are inserted",
        Duration::from_secs(30),
        || async { tick_slots(&backend).await.len() >= 5 },
    )
    .await;
    let mut slots = tick_slots(&backend).await;
    let count = slots.len();
    slots.sort();
    slots.dedup();
    assert_eq!(slots.len(), count, "no slot twice");

    a.shutdown(Duration::from_secs(1)).await;
    b.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn finished_jobs_are_pruned_after_a_while<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let job = H::B::insert_with(Report, InsertOpts::new(), backend.pool())
        .await
        .unwrap()
        .into_job();
    let claimed = backend.claim("default", "node", 1).await.unwrap();
    assert!(backend.complete(&claimed[0], None).await.unwrap());
    assert_eq!(
        backend.prune(Duration::from_secs(3600), 10).await.unwrap(),
        0
    );
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        backend.prune(Duration::from_millis(10), 10).await.unwrap(),
        1
    );
    assert!(backend.job(job.id).await.unwrap().is_none());
    h.finish().await;
}

async fn wait_for_workflow<H: Harness>(h: &H, id: i64, want: &str) {
    eventually(
        &format!("workflow {id} is {want}"),
        Duration::from_secs(10),
        || async { h.workflow_state(id).await.as_deref() == Some(want) },
    )
    .await;
}

async fn a_pipeline_runs_its_steps_in_order<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let engine = engine(h.backend());
    // Inserted before the engine could claim: the later steps wait for the first.
    engine.pause_queue("default").await.unwrap();
    let workflow = Pipeline::new("report")
        .step(Report)
        .step(Report)
        .step(Report)
        .run_on::<H::B, _>(backend.pool())
        .await
        .unwrap();
    let states: Vec<_> = h
        .workflow_jobs(workflow.id)
        .await
        .into_iter()
        .map(|j| j.1)
        .collect();
    assert_eq!(states, ["available", "pending", "pending"]);

    engine.resume_queue("default").await.unwrap();
    wait_for_workflow(&h, workflow.id, "completed").await;
    let jobs = h.workflow_jobs(workflow.id).await;
    assert!(jobs.iter().all(|j| j.1 == "completed"), "{jobs:?}");
    let mut done = Vec::new();
    for (id, _) in &jobs {
        done.push(
            engine
                .job(*id)
                .await
                .unwrap()
                .unwrap()
                .completed_at
                .unwrap(),
        );
    }
    assert!(done.windows(2).all(|w| w[0] <= w[1]), "{done:?}");
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_failed_step_cancels_what_waits_for_it_and_fails_the_workflow<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let engine = engine(h.backend());
    let workflow = Pipeline::new("doomed")
        .step(Fails)
        .step(Report)
        .step(Report)
        .run_on::<H::B, _>(backend.pool())
        .await
        .unwrap();
    wait_for_workflow(&h, workflow.id, "failed").await;
    let states: Vec<_> = h
        .workflow_jobs(workflow.id)
        .await
        .into_iter()
        .map(|j| j.1)
        .collect();
    assert_eq!(states, ["discarded", "cancelled", "cancelled"]);
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn retrying_a_failed_step_makes_what_it_cancelled_wait_again<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let engine = engine(h.backend());
    let workflow = Pipeline::new("retried")
        .step(Fails)
        .step(Report)
        .run_on::<H::B, _>(backend.pool())
        .await
        .unwrap();
    wait_for_workflow(&h, workflow.id, "failed").await;
    // Held, so the retried step is seen before it runs and fails again.
    engine.pause_queue("default").await.unwrap();
    let first = h.workflow_jobs(workflow.id).await[0].0;
    assert!(engine.retry_job(first).await.unwrap());
    let states: Vec<_> = h
        .workflow_jobs(workflow.id)
        .await
        .into_iter()
        .map(|j| j.1)
        .collect();
    assert_eq!(states, ["available", "pending"]);
    assert_eq!(
        h.workflow_state(workflow.id).await.as_deref(),
        Some("running")
    );
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_cancelled_step_cancels_what_waits_for_it<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let engine = engine(h.backend());
    engine.pause_queue("default").await.unwrap();
    let workflow = Pipeline::new("cut")
        .step(Report)
        .step(Report)
        .run_on::<H::B, _>(backend.pool())
        .await
        .unwrap();
    let first = h.workflow_jobs(workflow.id).await[0].0;
    assert!(engine.cancel_job(first, None).await.unwrap());
    let states: Vec<_> = h
        .workflow_jobs(workflow.id)
        .await
        .into_iter()
        .map(|j| j.1)
        .collect();
    assert_eq!(states, ["cancelled", "cancelled"]);
    assert_eq!(
        h.workflow_state(workflow.id).await.as_deref(),
        Some("failed")
    );
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_finished_workflow_is_pruned_with_its_jobs<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let engine = engine(h.backend());
    let finished = Pipeline::new("done")
        .step(Report)
        .step(Report)
        .run_on::<H::B, _>(backend.pool())
        .await
        .unwrap();
    wait_for_workflow(&h, finished.id, "completed").await;
    engine.pause_queue("default").await.unwrap();
    let running = Pipeline::new("going")
        .step(Report)
        .step(Report)
        .run_on::<H::B, _>(backend.pool())
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;

    assert_eq!(
        backend.prune(Duration::from_millis(10), 100).await.unwrap(),
        2
    );
    assert_eq!(h.workflow_state(finished.id).await, None);
    assert!(h.workflow_jobs(finished.id).await.is_empty());
    assert_eq!(
        h.workflow_state(running.id).await.as_deref(),
        Some("running")
    );
    assert_eq!(h.workflow_jobs(running.id).await.len(), 2);
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

#[ishikari::job]
#[derive(Clone)]
struct Once;

#[ishikari::worker(max_attempts = 1)]
impl Worker for Once {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        Complete::default().into()
    }
}

async fn the_resolver_ends_what_a_rescued_and_discarded_step_left_behind<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    // No queues: the test claims the first step itself, as a node that then stops.
    let engine = Engine::builder("resolving")
        .resolver_interval(Duration::from_millis(50))
        .start(h.backend());
    let workflow = Pipeline::new("left behind")
        .step(Once)
        .step(Report)
        .step(Report)
        .run_on::<H::B, _>(backend.pool())
        .await
        .unwrap();
    assert_eq!(
        backend
            .claim("default", "lost-node", 10)
            .await
            .unwrap()
            .len(),
        1
    );
    tokio::time::sleep(Duration::from_millis(60)).await;
    let timeout = Duration::from_secs(30);
    assert_eq!(
        backend
            .rescue(Duration::from_millis(20), timeout)
            .await
            .unwrap()
            .len(),
        1
    );
    // Its only attempt was used: discarded, and nothing cancelled what waits for it yet.
    let first = h.workflow_jobs(workflow.id).await;
    assert_eq!(first[0].1, "discarded");

    // One step further down on each sweep.
    eventually(
        "all its dependents cancelled",
        Duration::from_secs(10),
        || async {
            let states: Vec<_> = h
                .workflow_jobs(workflow.id)
                .await
                .into_iter()
                .map(|j| j.1)
                .collect();
            states == ["discarded", "cancelled", "cancelled"]
        },
    )
    .await;
    wait_for_workflow(&h, workflow.id, "failed").await;
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

macro_rules! scenarios {
    ($($name:ident),* $(,)?) => {
        mod postgres {
            use super::*;
            $(#[tokio::test] async fn $name() { super::$name::<PostgresHarness>().await })*
        }
        #[cfg(feature = "sqlite")]
        mod sqlite {
            use super::*;
            $(#[tokio::test] async fn $name() { super::$name::<SqliteHarness>().await })*
        }
    };
}

scenarios!(
    a_job_completes_with_its_output,
    a_failing_job_is_retried_then_discarded,
    a_scheduled_job_runs_when_it_is_due,
    a_snoozed_job_is_scheduled_again,
    a_run_can_cancel_its_job,
    a_waiting_job_can_be_cancelled_and_retried,
    a_paused_queue_keeps_its_jobs_until_resumed,
    a_unique_job_is_inserted_once,
    a_job_is_given_back_when_it_moved_on_without_its_run,
    a_job_whose_node_stopped_is_rescued,
    finished_jobs_are_pruned_after_a_while,
    two_engines_insert_each_cron_slot_once,
    a_pipeline_runs_its_steps_in_order,
    a_failed_step_cancels_what_waits_for_it_and_fails_the_workflow,
    retrying_a_failed_step_makes_what_it_cancelled_wait_again,
    a_cancelled_step_cancels_what_waits_for_it,
    a_finished_workflow_is_pruned_with_its_jobs,
    the_resolver_ends_what_a_rescued_and_discarded_step_left_behind,
);
