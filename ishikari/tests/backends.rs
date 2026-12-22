//! The engine's behaviour on every backend: each scenario runs against Postgres and, with the
//! `sqlite` feature, SQLite. A scenario is written once, over [`Harness`]; `scenarios!` runs it
//! on each backend.

mod common;

use common::{eventually, TestDb};
use ishikari::prelude::*;
use ishikari::workflows::{
    Dag, Pipeline, Saga, StepProgress, Workflow, WorkflowProgress, WorkflowState,
};
use ishikari::{Backend, Cron, Engine, ErrorKind, InsertOpts, JobState, Postgres, Queue, Unique};
use std::collections::HashMap;
use std::time::Duration;

/// A fresh, migrated store of one backend, and how to look inside it.
trait Harness: Sized {
    type B: Backend + Clone;

    /// `None` when database tests are switched off.
    async fn start() -> Option<Self>;
    fn backend(&self) -> Self::B;
    async fn finish(self);

    /// A transaction on `backend`'s pool that can write at once (SQLite's `BEGIN IMMEDIATE`).
    async fn begin(
        &self,
        backend: &Self::B,
    ) -> sqlx::Transaction<'static, <Self::B as Backend>::Db>;

    /// Mark job `id` completed behind the engine's back, as an older ishikari or a crash part
    /// way might leave it: nothing it releases or finishes is.
    async fn complete_behind(&self, id: i64);

    /// How many dependency rows and jobs there are.
    async fn rows(&self) -> (i64, i64);

    /// The states of saga `workflow`'s steps, first step first.
    async fn saga_steps(&self, workflow: i64) -> Vec<String>;

    /// How many saga step rows there are.
    async fn saga_rows(&self) -> i64;

    /// Cancel saga `id` (`cancel_saga`, each backend's own).
    async fn cancel_saga(&self, id: i64, reason: Option<&str>) -> bool;

    /// Set `fixed` in job `id`'s meta (see `FailsUntilFixed`).
    async fn fix(&self, id: i64);

    /// Wait until an engine on this store watches for jobs becoming available, so a job that
    /// runs afterwards, before its queue's next poll, was woken by the watch.
    async fn listening(&self);

    /// Break job `id`'s errors so its row can't be read as a job.
    async fn break_errors(&self, id: i64);

    /// Job `id`'s state and its last error's message, read without decoding the row as a job.
    async fn raw_state(&self, id: i64) -> (String, Option<String>);

    /// The nodes recorded, each with the queues it runs.
    async fn nodes(&self) -> Vec<(String, Vec<String>)>;

    /// Insert a cron entry with a NULL tag, as a hand-written statement might.
    async fn put_cron_with_a_null_tag(&self) -> Result<(), sqlx::Error>;

    /// Give the cron entry `name` a NULL tag, as a hand-written statement might.
    async fn give_cron_a_null_tag(&self, name: &str) -> Result<(), sqlx::Error>;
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

    async fn begin(&self, backend: &Postgres) -> sqlx::Transaction<'static, sqlx::Postgres> {
        backend.pool().begin().await.unwrap()
    }

    async fn complete_behind(&self, id: i64) {
        sqlx::query(
            "UPDATE ishikari_jobs SET state = 'completed', completed_at = now() WHERE id = $1",
        )
        .bind(id)
        .execute(&self.0.pool)
        .await
        .unwrap();
    }

    async fn rows(&self) -> (i64, i64) {
        sqlx::query_as(
            "SELECT (SELECT count(*) FROM ishikari_job_dependencies), \
                    (SELECT count(*) FROM ishikari_jobs)",
        )
        .fetch_one(&self.0.pool)
        .await
        .unwrap()
    }

    async fn saga_steps(&self, workflow: i64) -> Vec<String> {
        sqlx::query_scalar(
            "SELECT state FROM ishikari_saga_steps WHERE workflow_id = $1 ORDER BY step_order",
        )
        .bind(workflow)
        .fetch_all(&self.0.pool)
        .await
        .unwrap()
    }

    async fn saga_rows(&self) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM ishikari_saga_steps")
            .fetch_one(&self.0.pool)
            .await
            .unwrap()
    }

    async fn cancel_saga(&self, id: i64, reason: Option<&str>) -> bool {
        self.backend().cancel_saga(id, reason).await.unwrap()
    }

    async fn fix(&self, id: i64) {
        sqlx::query("UPDATE ishikari_jobs SET meta = meta || '{\"fixed\": true}' WHERE id = $1")
            .bind(id)
            .execute(&self.0.pool)
            .await
            .unwrap();
    }

    async fn listening(&self) {
        eventually("the engine listens", Duration::from_secs(5), || async {
            sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                 WHERE query LIKE 'LISTEN %' AND position($1 in query) > 0)",
            )
            .bind(format!("{}.ishikari_insert", self.0.schema))
            .fetch_one(&self.0.pool)
            .await
            .unwrap()
        })
        .await;
    }

    async fn break_errors(&self, id: i64) {
        sqlx::query("UPDATE ishikari_jobs SET errors = ARRAY[NULL]::jsonb[] WHERE id = $1")
            .bind(id)
            .execute(&self.0.pool)
            .await
            .unwrap();
    }

    async fn raw_state(&self, id: i64) -> (String, Option<String>) {
        sqlx::query_as(
            "SELECT state::text, errors[cardinality(errors)]->>'error' \
             FROM ishikari_jobs WHERE id = $1",
        )
        .bind(id)
        .fetch_one(&self.0.pool)
        .await
        .unwrap()
    }

    async fn nodes(&self) -> Vec<(String, Vec<String>)> {
        sqlx::query_as("SELECT name, queues FROM ishikari_nodes ORDER BY name")
            .fetch_all(&self.0.pool)
            .await
            .unwrap()
    }

    async fn put_cron_with_a_null_tag(&self) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO ishikari_crons (name, pattern, worker, args, queue, max_attempts, tags) \
             VALUES ('nulltag', '* * * * *', 'x', '{}', 'default', 1, '{NULL}')",
        )
        .execute(&self.0.pool)
        .await
        .map(drop)
    }

    async fn give_cron_a_null_tag(&self, name: &str) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE ishikari_crons SET tags = '{NULL}' WHERE name = $1")
            .bind(name)
            .execute(&self.0.pool)
            .await
            .map(drop)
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

    async fn finish(self) {
        for suffix in ["", "-wal", "-shm"] {
            let mut path = self.0.clone().into_os_string();
            path.push(suffix);
            let _ = std::fs::remove_file(path);
        }
    }

    async fn begin(&self, backend: &ishikari::Sqlite) -> sqlx::Transaction<'static, sqlx::Sqlite> {
        backend.pool().begin_with("BEGIN IMMEDIATE").await.unwrap()
    }

    async fn complete_behind(&self, id: i64) {
        let now = chrono::Utc::now().timestamp_micros();
        sqlx::query(
            "UPDATE ishikari_jobs SET state = 'completed', completed_at = ?2 WHERE id = ?1",
        )
        .bind(id)
        .bind(now)
        .execute(self.backend().pool())
        .await
        .unwrap();
    }

    async fn rows(&self) -> (i64, i64) {
        sqlx::query_as(
            "SELECT (SELECT count(*) FROM ishikari_job_dependencies), \
                    (SELECT count(*) FROM ishikari_jobs)",
        )
        .fetch_one(self.backend().pool())
        .await
        .unwrap()
    }

    async fn saga_steps(&self, workflow: i64) -> Vec<String> {
        sqlx::query_scalar(
            "SELECT state FROM ishikari_saga_steps WHERE workflow_id = ?1 ORDER BY step_order",
        )
        .bind(workflow)
        .fetch_all(self.backend().pool())
        .await
        .unwrap()
    }

    async fn saga_rows(&self) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM ishikari_saga_steps")
            .fetch_one(self.backend().pool())
            .await
            .unwrap()
    }

    async fn cancel_saga(&self, id: i64, reason: Option<&str>) -> bool {
        self.backend().cancel_saga(id, reason).await.unwrap()
    }

    async fn fix(&self, id: i64) {
        sqlx::query(
            "UPDATE ishikari_jobs SET meta = json_set(meta, '$.fixed', json('true')) WHERE id = ?1",
        )
        .bind(id)
        .execute(self.backend().pool())
        .await
        .unwrap();
    }

    async fn listening(&self) {
        // Nothing in the database shows the watch (`PRAGMA data_version`, polled every 50ms on
        // a connection of its own): give it time to start. Too short a wait can't fail a
        // scenario, as the watch wakes every queue when it starts; it only lets a job run that
        // way rather than by a wake on its write.
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    async fn break_errors(&self, id: i64) {
        sqlx::query("UPDATE ishikari_jobs SET errors = 'not json' WHERE id = ?1")
            .bind(id)
            .execute(self.backend().pool())
            .await
            .unwrap();
    }

    async fn raw_state(&self, id: i64) -> (String, Option<String>) {
        sqlx::query_as(
            "SELECT state, CASE WHEN json_valid(errors) \
                                THEN json_extract(errors, '$[#-1].error') END \
             FROM ishikari_jobs WHERE id = ?1",
        )
        .bind(id)
        .fetch_one(self.backend().pool())
        .await
        .unwrap()
    }

    async fn nodes(&self) -> Vec<(String, Vec<String>)> {
        let rows: Vec<(String, String)> =
            sqlx::query_as("SELECT name, queues FROM ishikari_nodes ORDER BY name")
                .fetch_all(self.backend().pool())
                .await
                .unwrap();
        rows.into_iter()
            .map(|(name, queues)| (name, serde_json::from_str(&queues).unwrap()))
            .collect()
    }

    async fn put_cron_with_a_null_tag(&self) -> Result<(), sqlx::Error> {
        sqlx::query(
            "INSERT INTO ishikari_crons \
                 (name, pattern, worker, args, queue, max_attempts, tags, inserted_at, updated_at) \
             VALUES ('nulltag', '* * * * *', 'x', '{}', 'default', 1, '[null]', 0, 0)",
        )
        .execute(self.backend().pool())
        .await
        .map(drop)
    }

    async fn give_cron_a_null_tag(&self, name: &str) -> Result<(), sqlx::Error> {
        sqlx::query("UPDATE ishikari_crons SET tags = '[null]' WHERE name = ?1")
            .bind(name)
            .execute(self.backend().pool())
            .await
            .map(drop)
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
#[derive(Clone)]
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

fn engine<B: Backend>(backend: B) -> Engine {
    Engine::builder("backends")
        .with_queue(Queue::builder("default").interval(Duration::from_millis(20)))
        .stager_interval(Duration::from_millis(20))
        .start(backend)
}

async fn state(engine: &Engine, id: i64) -> JobState {
    engine.job(id).await.unwrap().expect("the job").state
}

async fn wait_for(engine: &Engine, id: i64, want: JobState) {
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
        .insert_with(Report, opts)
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
        .insert_with(Report, opts)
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
    let paused = engine.paused_queues().await.unwrap();
    assert_eq!(paused.len(), 1);
    assert_eq!(paused[0].queue, "default");

    assert!(engine.resume_queue("default").await.unwrap());
    wait_for(&engine, id, JobState::Completed).await;
    assert!(engine.paused_queues().await.unwrap().is_empty());
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_unique_job_is_inserted_once<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    // No engine: nothing runs the jobs.
    let insert = |job: Report| {
        let opts = InsertOpts::new().unique(Unique::new());
        ishikari::insert_with(job, opts, backend.pool())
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
    let job = ishikari::insert_with(Report, InsertOpts::new(), backend.pool())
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
    let job = ishikari::insert_with(Report, InsertOpts::new(), backend.pool())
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
    let job = ishikari::insert_with(Report, InsertOpts::new(), backend.pool())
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

/// Workflow `id` and its steps.
async fn progress<B: Backend>(backend: &B, id: i64) -> WorkflowProgress {
    Workflow::progress(backend.pool(), id, None)
        .await
        .unwrap()
        .expect("the workflow")
}

/// Each step's name and state, in the order they were inserted.
fn step_states(progress: &WorkflowProgress) -> Vec<(String, JobState)> {
    progress
        .steps
        .iter()
        .map(|s| (s.name.clone(), s.state))
        .collect()
}

fn named(steps: &[(&str, JobState)]) -> Vec<(String, JobState)> {
    steps.iter().map(|(n, s)| (n.to_string(), *s)).collect()
}

async fn a_pipeline_runs_its_steps_in_order<H: Harness>() {
    let Some(h) = H::start().await else { return };
    // The host keeps its backend: workflows run on its pool, in the caller's transaction or not.
    let backend = h.backend();
    let engine = engine(backend.clone());
    let workflow = Pipeline::new("three")
        .step(Report)
        .step(Report)
        .step(Report)
        .run(backend.pool())
        .await
        .unwrap();
    assert_eq!(workflow.state, WorkflowState::Running);
    eventually(
        "the pipeline completes",
        Duration::from_secs(10),
        || async {
            progress(&backend, workflow.id).await.workflow.state == WorkflowState::Completed
        },
    )
    .await;
    let done = progress(&backend, workflow.id).await;
    assert!(done.workflow.completed_at.is_some());
    assert_eq!(
        step_states(&done),
        named(&[
            ("1", JobState::Completed),
            ("2", JobState::Completed),
            ("3", JobState::Completed)
        ])
    );
    let depends: Vec<Vec<String>> = done.steps.iter().map(|s| s.depends_on.clone()).collect();
    assert_eq!(
        depends,
        [vec![], vec!["1".to_string()], vec!["2".to_string()]]
    );
    for pair in done.steps.windows(2) {
        assert!(
            pair[1].attempted_at.unwrap() >= pair[0].completed_at.unwrap(),
            "step {} ran before step {} completed",
            pair[1].name,
            pair[0].name
        );
    }
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_dag_step_runs_only_after_both_its_upstreams<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    // No engine: each step is claimed and completed here, one at a time.
    let workflow = Dag::new("join")
        .add("a", Report)
        .add("b", Report)
        .add_after("c", Report, ["a", "b"])
        .run(backend.pool())
        .await
        .unwrap();
    let start = progress(&backend, workflow.id).await;
    assert_eq!(
        step_states(&start),
        named(&[
            ("a", JobState::Available),
            ("b", JobState::Available),
            ("c", JobState::Pending)
        ])
    );
    assert_eq!(start.steps[2].depends_on, ["a", "b"]);

    let claimed = backend.claim("default", "node", 10).await.unwrap();
    assert_eq!(claimed.len(), 2, "the join step waits");
    assert!(backend.complete(&claimed[0], None).await.unwrap());
    let half = progress(&backend, workflow.id).await;
    assert_eq!(
        half.steps[2].state,
        JobState::Pending,
        "one upstream is running"
    );
    assert_eq!(half.workflow.state, WorkflowState::Running);

    assert!(backend.complete(&claimed[1], None).await.unwrap());
    assert_eq!(
        progress(&backend, workflow.id).await.steps[2].state,
        JobState::Available
    );
    let last = backend.claim("default", "node", 10).await.unwrap();
    assert_eq!(last.len(), 1);
    assert!(backend.complete(&last[0], None).await.unwrap());
    let done = progress(&backend, workflow.id).await;
    assert_eq!(done.workflow.state, WorkflowState::Completed);
    assert!(done.workflow.completed_at.is_some());
    h.finish().await;
}

async fn a_discarded_step_cancels_its_dependents_and_fails_the_workflow<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let workflow = Pipeline::new("fails")
        .step(Fails)
        .step(Report)
        .step(Report)
        .run(backend.pool())
        .await
        .unwrap();
    let now = chrono::Utc::now();
    // Fails has two attempts: retryable after the first, discarded after the second.
    let first = backend.claim("default", "node", 10).await.unwrap();
    assert_eq!(first.len(), 1);
    assert!(backend
        .error(&first[0], ErrorKind::Error, "nope", now)
        .await
        .unwrap());
    let retrying = progress(&backend, workflow.id).await;
    assert_eq!(retrying.steps[0].state, JobState::Retryable);
    assert_eq!(retrying.steps[1].state, JobState::Pending);
    assert_eq!(retrying.workflow.state, WorkflowState::Running);
    assert_eq!(backend.stage(10).await.unwrap(), 1);
    let second = backend.claim("default", "node", 10).await.unwrap();
    assert_eq!(second.len(), 1);
    assert!(backend
        .error(&second[0], ErrorKind::Error, "nope", now)
        .await
        .unwrap());

    let failed = progress(&backend, workflow.id).await;
    assert_eq!(
        step_states(&failed),
        named(&[
            ("1", JobState::Discarded),
            ("2", JobState::Cancelled),
            ("3", JobState::Cancelled)
        ])
    );
    assert_eq!(failed.steps[0].errors.len(), 2);
    assert_eq!(failed.workflow.state, WorkflowState::Failed);
    assert!(failed.workflow.completed_at.is_some());

    // Retried, the step runs again, what its failure cancelled waits again, and so does the
    // workflow.
    assert!(backend.retry_job(failed.steps[0].job_id).await.unwrap());
    let again = progress(&backend, workflow.id).await;
    assert_eq!(
        step_states(&again),
        named(&[
            ("1", JobState::Available),
            ("2", JobState::Pending),
            ("3", JobState::Pending)
        ])
    );
    assert_eq!(again.workflow.state, WorkflowState::Running);
    assert!(again.workflow.completed_at.is_none());
    h.finish().await;
}

async fn cancelling_a_step_cancels_what_depends_on_it<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let workflow = Dag::new("chain")
        .add("a", Report)
        .add("side", Report)
        .add_after("b", Report, ["a"])
        .add_after("c", Report, ["b"])
        .run(backend.pool())
        .await
        .unwrap();
    let a = progress(&backend, workflow.id).await.steps[0].job_id;
    assert!(backend.cancel_job(a, Some("not needed")).await.unwrap());
    let cancelled = progress(&backend, workflow.id).await;
    assert_eq!(
        step_states(&cancelled),
        named(&[
            ("a", JobState::Cancelled),
            ("side", JobState::Available),
            ("b", JobState::Cancelled),
            ("c", JobState::Cancelled)
        ])
    );
    assert_eq!(cancelled.workflow.state, WorkflowState::Failed);
    h.finish().await;
}

async fn the_resolver_cancels_what_a_rescued_step_left_behind<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    // Snoozes has one attempt: rescued, it's discarded without failing its workflow (the
    // rescue doesn't), which the resolver then does.
    let workflow = Pipeline::new("rescued")
        .step(Snoozes)
        .step(Report)
        .run(backend.pool())
        .await
        .unwrap();
    backend.claim("default", "lost-node", 10).await.unwrap();
    backend
        .heartbeat("lost-node", &["default".into()])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    let rescued = backend
        .rescue(Duration::from_millis(20), Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(rescued.len(), 1);
    let left = progress(&backend, workflow.id).await;
    assert_eq!(left.steps[0].state, JobState::Discarded);
    assert_eq!(left.steps[1].state, JobState::Pending);

    // Two engines' resolvers on one store sweep at once.
    let other = h.backend();
    let resolvers = [
        backend.start_resolver(Duration::from_millis(50)),
        other.start_resolver(Duration::from_millis(50)),
    ];
    eventually(
        "the resolver fails the workflow",
        Duration::from_secs(10),
        || async {
            let now = progress(&backend, workflow.id).await;
            now.workflow.state == WorkflowState::Failed && now.steps[1].state == JobState::Cancelled
        },
    )
    .await;
    resolvers.iter().for_each(|r| r.abort());
    let done = progress(&backend, workflow.id).await;
    assert_eq!(done.steps[1].attempt, 0, "the cancelled step never ran");
    h.finish().await;
}

async fn a_finished_workflow_is_pruned_with_its_steps<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let workflow = Pipeline::new("one")
        .step(Report)
        .run(backend.pool())
        .await
        .unwrap();
    let claimed = backend.claim("default", "node", 1).await.unwrap();
    assert!(backend.complete(&claimed[0], None).await.unwrap());
    assert_eq!(
        progress(&backend, workflow.id).await.workflow.state,
        WorkflowState::Completed
    );
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        backend.prune(Duration::from_millis(10), 10).await.unwrap(),
        1
    );
    assert!(Workflow::progress(backend.pool(), workflow.id, None)
        .await
        .unwrap()
        .is_none());
    h.finish().await;
}

async fn two_engines_run_a_fan_in_once<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let engine = |name: &str| {
        Engine::builder(name)
            .with_queue(
                Queue::builder("default")
                    .concurrency(4)
                    .interval(Duration::from_millis(20)),
            )
            .stager_interval(Duration::from_millis(20))
            .resolver_interval(Duration::from_millis(50))
            .start(h.backend())
    };
    let (a, b) = (engine("a"), engine("b"));
    let upstreams: Vec<String> = (0..8).map(|i| format!("up{i}")).collect();
    let dag = upstreams
        .iter()
        .fold(Dag::new("fan-in"), |dag, name| {
            dag.add(name.as_str(), Report)
        })
        .add_after("join", Report, upstreams.clone());
    let backend = h.backend();
    let workflow = dag.run(backend.pool()).await.unwrap();
    eventually("the fan-in completes", Duration::from_secs(20), || async {
        progress(&backend, workflow.id).await.workflow.state == WorkflowState::Completed
    })
    .await;
    let done = progress(&backend, workflow.id).await;
    let join = done.steps.last().unwrap();
    assert_eq!((join.name.as_str(), join.attempt), ("join", 1));
    assert_eq!(join.depends_on, upstreams);
    let last_upstream = done.steps[..8]
        .iter()
        .map(|s| s.completed_at.unwrap())
        .max()
        .unwrap();
    assert!(join.attempted_at.unwrap() >= last_upstream);
    a.shutdown(Duration::from_secs(1)).await;
    b.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_join_is_released_once_when_its_upstreams_complete_together<H: Harness>() {
    let Some(h) = H::start().await else { return };
    // Two connections (pools, on SQLite) complete the two upstreams at once, many times over.
    let (one, two) = (h.backend(), h.backend());
    for round in 0..20 {
        let workflow = Dag::new("join")
            .add("a", Report)
            .add("b", Report)
            .add_after("c", Report, ["a", "b"])
            .run(one.pool())
            .await
            .unwrap();
        let claimed = one.claim("default", "node", 10).await.unwrap();
        assert_eq!(claimed.len(), 2, "round {round}: the join waits");
        let (a, b) = tokio::join!(
            one.complete(&claimed[0], None),
            two.complete(&claimed[1], None)
        );
        assert!(a.unwrap() && b.unwrap());
        let both = progress(&one, workflow.id).await;
        assert_eq!(both.steps[2].state, JobState::Available, "round {round}");
        let join = one.claim("default", "node", 10).await.unwrap();
        assert_eq!(join.len(), 1, "round {round}: the join is released once");
        assert_eq!(join[0].attempt, 1);
        assert!(two.complete(&join[0], None).await.unwrap());
        assert!(
            one.claim("default", "node", 10).await.unwrap().is_empty(),
            "round {round}: nothing runs twice"
        );
        assert_eq!(
            progress(&one, workflow.id).await.workflow.state,
            WorkflowState::Completed
        );
    }
    h.finish().await;
}

async fn pruning_a_finished_workflow_removes_its_dependency_rows<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let finished = Dag::new("diamond")
        .add("a", Report)
        .add_after("b", Report, ["a"])
        .add_after("c", Report, ["a"])
        .add_after("d", Report, ["b", "c"])
        .run(backend.pool())
        .await
        .unwrap();
    for _ in 0..3 {
        for job in backend.claim("default", "node", 10).await.unwrap() {
            assert!(backend.complete(&job, None).await.unwrap());
        }
    }
    assert_eq!(
        progress(&backend, finished.id).await.workflow.state,
        WorkflowState::Completed
    );
    // A running workflow's finished steps and dependency rows stay.
    let running = Pipeline::new("running")
        .step(Report)
        .step(Report)
        .run(backend.pool())
        .await
        .unwrap();
    let first = backend.claim("default", "node", 10).await.unwrap();
    assert!(backend.complete(&first[0], None).await.unwrap());
    assert_eq!(h.rows().await, (4 + 1, 4 + 2));

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        backend.prune(Duration::from_millis(10), 100).await.unwrap(),
        4
    );
    assert_eq!(
        h.rows().await,
        (1, 2),
        "the finished workflow's rows are gone"
    );
    assert!(Workflow::progress(backend.pool(), finished.id, None)
        .await
        .unwrap()
        .is_none());
    let still = progress(&backend, running.id).await;
    assert_eq!(still.steps.len(), 2);
    assert_eq!(still.steps[1].depends_on, ["1"]);
    h.finish().await;
}

async fn a_retried_step_waits_again_for_its_upstream<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let workflow = Pipeline::new("abc")
        .step(Report)
        .step(Report)
        .step(Report)
        .run(backend.pool())
        .await
        .unwrap();
    let steps = progress(&backend, workflow.id).await.steps;
    let (a, b, c) = (steps[0].job_id, steps[1].job_id, steps[2].job_id);
    // Step 2, cancelled while step 1 hasn't run, cancels step 3 and fails the workflow.
    assert!(backend.cancel_job(b, None).await.unwrap());
    let cancelled = progress(&backend, workflow.id).await;
    assert_eq!(
        step_states(&cancelled),
        named(&[
            ("1", JobState::Available),
            ("2", JobState::Cancelled),
            ("3", JobState::Cancelled)
        ])
    );
    assert_eq!(cancelled.workflow.state, WorkflowState::Failed);

    // Retried, it waits for step 1 again (it isn't made available), as does step 3.
    assert!(backend.retry_job(b).await.unwrap());
    let retried = progress(&backend, workflow.id).await;
    assert_eq!(
        step_states(&retried),
        named(&[
            ("1", JobState::Available),
            ("2", JobState::Pending),
            ("3", JobState::Pending)
        ])
    );
    assert_eq!(retried.workflow.state, WorkflowState::Running);
    // Then each runs only after the one before it, and the workflow completes.
    for next in [a, b, c] {
        let claimed = backend.claim("default", "node", 10).await.unwrap();
        assert_eq!(claimed.iter().map(|j| j.id).collect::<Vec<_>>(), [next]);
        assert!(backend.complete(&claimed[0], None).await.unwrap());
    }
    assert_eq!(
        progress(&backend, workflow.id).await.workflow.state,
        WorkflowState::Completed
    );
    h.finish().await;
}

async fn two_resolvers_release_and_finish_what_was_left_behind_once<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let workflow = Pipeline::new("behind")
        .step(Report)
        .step(Report)
        .run(backend.pool())
        .await
        .unwrap();
    let steps = progress(&backend, workflow.id).await.steps;
    let (first, second) = (steps[0].job_id, steps[1].job_id);
    // Step 1 completes without releasing step 2.
    h.complete_behind(first).await;
    assert_eq!(
        progress(&backend, workflow.id).await.steps[1].state,
        JobState::Pending
    );

    let other = h.backend();
    let resolvers = [
        backend.start_resolver(Duration::from_millis(20)),
        other.start_resolver(Duration::from_millis(20)),
    ];
    eventually(
        "a resolver releases step 2",
        Duration::from_secs(10),
        || async { progress(&backend, workflow.id).await.steps[1].state == JobState::Available },
    )
    .await;
    let claimed = backend.claim("default", "node", 10).await.unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].id, second);
    // Further sweeps, by either resolver, don't release it again while it runs.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let running = backend.job(second).await.unwrap().unwrap();
    assert_eq!((running.state, running.attempt), (JobState::Executing, 1));
    assert!(backend
        .claim("default", "node", 10)
        .await
        .unwrap()
        .is_empty());

    // Step 2 also completes behind the resolvers' back: they complete the workflow.
    h.complete_behind(second).await;
    eventually(
        "a resolver completes the workflow",
        Duration::from_secs(10),
        || async {
            progress(&backend, workflow.id).await.workflow.state == WorkflowState::Completed
        },
    )
    .await;
    resolvers.iter().for_each(|r| r.abort());
    h.finish().await;
}

async fn a_workflow_is_inserted_in_the_callers_transaction<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let mut tx = h.begin(&backend).await;
    let committed = Pipeline::new("kept")
        .step(Report)
        .step(Report)
        .run(&mut tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let kept = progress(&backend, committed.id).await;
    assert_eq!(kept.steps.len(), 2);
    assert_eq!(h.rows().await, (1, 2));

    let mut tx = h.begin(&backend).await;
    let rolled_back = Dag::new("dropped")
        .add("a", Report)
        .add_after("b", Report, ["a"])
        .run(&mut tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert!(Workflow::progress(backend.pool(), rolled_back.id, None)
        .await
        .unwrap()
        .is_none());
    assert_eq!(h.rows().await, (1, 2), "nothing of it is left");
    h.finish().await;
}

/// SQLite has no schemas: a workflow given one isn't inserted.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn a_workflow_in_a_schema_fails_on_sqlite() {
    deadline(a_workflow_in_a_schema_fails()).await
}

#[cfg(feature = "sqlite")]
async fn a_workflow_in_a_schema_fails() {
    let Some(h) = SqliteHarness::start().await else {
        return;
    };
    let backend = h.backend();
    let inserted = Pipeline::new("tenant")
        .schema("tenant")
        .step(Report)
        .run(backend.pool())
        .await;
    assert!(inserted.is_err(), "{inserted:?}");
    let saga = Saga::new("tenant")
        .schema("tenant")
        .step(Report)
        .no_compensate()
        .run(backend.pool())
        .await;
    assert!(saga.is_err(), "{saga:?}");
    let read = Workflow::progress(backend.pool(), 1, Some("tenant")).await;
    assert!(read.is_err(), "{read:?}");
    h.finish().await;
}

/// Runs a scenario, failing it as a hang when it takes over a minute.
async fn deadline(scenario: impl std::future::Future<Output = ()>) {
    if tokio::time::timeout(Duration::from_secs(60), scenario)
        .await
        .is_err()
    {
        panic!("hung: the scenario didn't finish within a minute");
    }
}

/// The slots of the stored cron `name`'s jobs, in id order (see `tick_slots`).
async fn stored_slots<B: Backend>(backend: &B, name: &str) -> Vec<String> {
    let (mut slots, mut missing, mut id) = (Vec::new(), 0, 1);
    while missing < 50 {
        match backend.job(id).await.unwrap() {
            Some(job) => {
                missing = 0;
                let meta = job.meta.unwrap_or_default();
                if meta["cron"] == name {
                    slots.push(meta["slot"].as_str().unwrap().to_string());
                }
            }
            None => missing += 1,
        }
        id += 1;
    }
    slots
}

/// An engine that runs no queue, so each cron slot's job stays to be counted, and checks the
/// stored entries every 100ms.
fn cron_engine<B: Backend>(backend: B) -> Engine {
    Engine::builder("crons")
        .cron_interval(Duration::from_millis(100))
        .cron_catch_up(Duration::from_secs(3))
        .start(backend)
}

fn every_second(name: &str) -> ishikari::CronEntry {
    ishikari::CronEntry::new(name, "* * * * * *", &Report).unwrap()
}

fn all_after(slots: &[String], at: chrono::DateTime<chrono::Utc>) -> bool {
    slots
        .iter()
        .all(|slot| slot.parse::<chrono::DateTime<chrono::Utc>>().unwrap() > at)
}

/// How long to watch that an entry inserts no more slots: several of its (one a second).
const QUIET: Duration = Duration::from_millis(2500);

async fn a_stored_cron_put_while_engines_run_inserts_its_slots<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let engine = cron_engine(h.backend());
    let backend = h.backend();
    let crons = ishikari::Crons::of(&backend);
    let put = crons.put(&every_second("stored")).await.unwrap();
    eventually(
        "stored cron slots are inserted",
        Duration::from_secs(30),
        || async { stored_slots(&backend, "stored").await.len() >= 3 },
    )
    .await;
    let mut slots = stored_slots(&backend, "stored").await;
    assert!(
        all_after(&slots, put.updated_at()),
        "no slot from before the put"
    );
    let count = slots.len();
    slots.sort();
    slots.dedup();
    assert_eq!(slots.len(), count, "no slot twice");
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_deleted_stored_cron_inserts_no_more_slots<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let engine = cron_engine(h.backend());
    let backend = h.backend();
    let crons = ishikari::Crons::of(&backend);
    crons.put(&every_second("stored")).await.unwrap();
    eventually(
        "a stored cron slot is inserted",
        Duration::from_secs(30),
        || async { !stored_slots(&backend, "stored").await.is_empty() },
    )
    .await;
    assert!(crons.delete("stored").await.unwrap());
    let count = stored_slots(&backend, "stored").await.len();
    tokio::time::sleep(QUIET).await;
    assert_eq!(stored_slots(&backend, "stored").await.len(), count);
    assert!(!crons.delete("stored").await.unwrap(), "already deleted");
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_paused_stored_cron_inserts_nothing_until_resumed<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let engine = cron_engine(h.backend());
    let backend = h.backend();
    let crons = ishikari::Crons::of(&backend);
    crons.put(&every_second("stored")).await.unwrap();
    eventually(
        "a stored cron slot is inserted",
        Duration::from_secs(30),
        || async { !stored_slots(&backend, "stored").await.is_empty() },
    )
    .await;
    assert!(crons.pause("stored").await.unwrap());
    assert!(crons.get("stored").await.unwrap().unwrap().paused());
    let before = stored_slots(&backend, "stored").await;
    tokio::time::sleep(QUIET).await;
    assert_eq!(stored_slots(&backend, "stored").await, before);

    assert!(crons.resume("stored").await.unwrap());
    let resumed = crons.get("stored").await.unwrap().unwrap();
    assert!(!resumed.paused());
    eventually(
        "the resumed cron inserts slots again",
        Duration::from_secs(30),
        || async { stored_slots(&backend, "stored").await.len() > before.len() },
    )
    .await;
    // None of those while it was paused is caught up.
    let slots = stored_slots(&backend, "stored").await;
    assert!(all_after(&slots[before.len()..], resumed.updated_at()));
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_stored_cron_changes_only_when_put_differently<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let crons = ishikari::Crons::of(&backend);
    let put = |entry: ishikari::CronEntry| {
        let crons = crons.clone();
        async move { crons.put(&entry).await.unwrap() }
    };
    let first = put(every_second("tenant-a:digest")).await;
    let again = put(every_second("tenant-a:digest")).await;
    assert_eq!(again.updated_at(), first.updated_at(), "nothing changed");
    assert_eq!(again.inserted_at(), first.inserted_at());

    let changed = put(every_second("tenant-a:digest")
        .queue("reports")
        .tag("daily"))
    .await;
    assert!(changed.updated_at() > first.updated_at());
    assert_eq!(changed.inserted_at(), first.inserted_at());
    assert_eq!(
        (changed.queue(), changed.tags()),
        ("reports", &["daily".to_string()][..])
    );

    assert!(crons.pause("tenant-a:digest").await.unwrap());
    let paused = crons.get("tenant-a:digest").await.unwrap().unwrap();
    assert!(paused.updated_at() > changed.updated_at());
    assert!(!crons.pause("missing").await.unwrap());
    let kept = put(every_second("tenant-a:digest")
        .queue("reports")
        .tag("daily"))
    .await;
    assert!(kept.paused(), "a paused entry stays paused");
    assert_eq!(kept.updated_at(), paused.updated_at());

    put(every_second("Tenant-A:other")).await;
    put(every_second("tenant-b:digest")).await;
    let names: Vec<_> = crons
        .list_by_prefix("tenant-a:")
        .await
        .unwrap()
        .iter()
        .map(|c| c.name().to_string())
        .collect();
    assert_eq!(names, ["tenant-a:digest"]);
    h.finish().await;
}

async fn a_stored_cron_is_put_and_deleted_in_the_callers_transaction<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let crons = ishikari::Crons::of(&backend);
    let mut tx = backend.pool().begin().await.unwrap();
    crons.put_in(&mut tx, &every_second("owned")).await.unwrap();
    tx.rollback().await.unwrap();
    assert!(crons.get("owned").await.unwrap().is_none(), "rolled back");

    let mut tx = backend.pool().begin().await.unwrap();
    crons.put_in(&mut tx, &every_second("owned")).await.unwrap();
    tx.commit().await.unwrap();
    assert!(crons.get("owned").await.unwrap().is_some());

    let mut tx = backend.pool().begin().await.unwrap();
    assert!(crons.delete_in(&mut tx, "owned").await.unwrap());
    tx.commit().await.unwrap();
    assert!(crons.get("owned").await.unwrap().is_none());
    h.finish().await;
}

async fn two_engines_insert_each_stored_cron_slot_once<H: Harness>() {
    let Some(h) = H::start().await else { return };
    // Each its own backend: on SQLite, a pool of its own on the file.
    let (a, b) = (cron_engine(h.backend()), cron_engine(h.backend()));
    let backend = h.backend();
    let crons = ishikari::Crons::of(&backend);
    crons.put(&every_second("shared")).await.unwrap();
    eventually(
        "stored cron slots are inserted",
        Duration::from_secs(30),
        || async { stored_slots(&backend, "shared").await.len() >= 4 },
    )
    .await;
    let mut slots = stored_slots(&backend, "shared").await;
    let count = slots.len();
    slots.sort();
    slots.dedup();
    assert_eq!(slots.len(), count, "no slot twice");
    a.shutdown(Duration::from_secs(1)).await;
    b.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

macro_rules! scenarios {
    ($($name:ident),* $(,)?) => {
        mod postgres {
            use super::*;
            $(#[tokio::test] async fn $name() { deadline(super::$name::<PostgresHarness>()).await })*
        }
        #[cfg(feature = "sqlite")]
        mod sqlite {
            use super::*;
            $(#[tokio::test] async fn $name() { deadline(super::$name::<SqliteHarness>()).await })*
        }
    };
}

/// A job inserted in the caller's transaction exists only once it commits, on either database:
/// `ishikari::insert` is generic over the transaction's.
async fn an_insert_is_kept_only_when_the_callers_transaction_commits<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let engine = engine(backend.clone());

    let mut tx = backend.pool().begin().await.unwrap();
    let dropped = ishikari::insert(Report, &mut tx).await.unwrap();
    let batch = ishikari::insert_all([Report, Report], InsertOpts::new(), &mut tx)
        .await
        .unwrap();
    assert_eq!(batch.len(), 2);
    tx.rollback().await.unwrap();
    for id in std::iter::once(dropped.id).chain(batch.iter().map(|j| j.id)) {
        assert!(
            engine.job(id).await.unwrap().is_none(),
            "job {id} was rolled back"
        );
    }

    let mut tx = backend.pool().begin().await.unwrap();
    let kept = ishikari::insert(Report, &mut tx).await.unwrap();
    tx.commit().await.unwrap();
    wait_for(&engine, kept.id, JobState::Completed).await;

    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

/// A unique batch inserts a job once, though it names it twice.
async fn a_unique_batch_skips_its_own_duplicates<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let opts = InsertOpts::new().queue("held").unique(Unique::new());
    let first = ishikari::insert_all([Report, Report, Report], opts.clone(), backend.pool())
        .await
        .unwrap();
    assert_eq!(first.len(), 1, "one of three identical unique jobs");
    let again = ishikari::insert_all([Report], opts, backend.pool())
        .await
        .unwrap();
    assert!(again.is_empty(), "already held");
    h.finish().await;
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
    a_stored_cron_put_while_engines_run_inserts_its_slots,
    a_deleted_stored_cron_inserts_no_more_slots,
    a_paused_stored_cron_inserts_nothing_until_resumed,
    a_stored_cron_changes_only_when_put_differently,
    a_stored_cron_is_put_and_deleted_in_the_callers_transaction,
    two_engines_insert_each_stored_cron_slot_once,
    a_pipeline_runs_its_steps_in_order,
    a_dag_step_runs_only_after_both_its_upstreams,
    a_discarded_step_cancels_its_dependents_and_fails_the_workflow,
    cancelling_a_step_cancels_what_depends_on_it,
    the_resolver_cancels_what_a_rescued_step_left_behind,
    a_finished_workflow_is_pruned_with_its_steps,
    two_engines_run_a_fan_in_once,
    a_join_is_released_once_when_its_upstreams_complete_together,
    pruning_a_finished_workflow_removes_its_dependency_rows,
    a_retried_step_waits_again_for_its_upstream,
    two_resolvers_release_and_finish_what_was_left_behind_once,
    a_workflow_is_inserted_in_the_callers_transaction,
    an_insert_is_kept_only_when_the_callers_transaction_commits,
    a_unique_batch_skips_its_own_duplicates,
    a_saga_whose_steps_all_complete_completes_and_drops_its_compensations,
    a_saga_without_compensations_completes_every_step,
    a_failed_step_rolls_the_saga_back_at_once_in_reverse_order,
    a_parked_or_dropped_compensation_cannot_be_retried,
    a_rolled_back_saga_cannot_be_retried_forward,
    a_failed_compensation_does_not_stop_the_rest,
    retrying_a_failed_compensation_finishes_the_rollback,
    a_saga_without_compensations_whose_step_is_cancelled_is_rolled_back,
    cancelling_a_saga_undoes_its_completed_steps,
    cancelling_a_saga_waits_for_its_running_step_then_undoes_it,
    a_sweep_during_a_rollback_leaves_it_alone,
    two_engines_release_each_compensation_once_in_reverse_order,
    only_the_resolver_rolls_back_a_saga_whose_step_was_rescued_then_discarded,
    no_retry_runs_a_saga_forward_once_its_rollback_has_begun,
    a_rolled_back_saga_is_pruned_with_its_steps,
    a_saga_is_inserted_in_the_callers_transaction,
    a_stale_claims_outcome_is_dropped_once_its_job_is_claimed_again,
    a_run_of_a_job_retried_while_it_runs_is_dropped,
    an_inserted_job_runs_without_waiting_for_the_poll,
    a_staged_job_runs_without_waiting_for_the_poll,
    resuming_wakes_a_listening_queue_before_its_next_poll,
    a_claimed_row_that_cant_be_read_is_discarded,
    a_paused_queues_jobs_stay_available_while_other_queues_run,
    a_pause_holds_on_every_node_and_across_restarts,
    cancelling_a_running_job_tells_its_worker,
    a_snooze_too_long_to_write_is_cut_to_the_longest_backoff,
    an_entry_is_run_now_as_its_own_job,
    entries_are_listed_by_a_prefix_of_their_names_or_by_a_tag,
    entries_are_listed_with_what_they_insert,
    a_null_or_too_long_cron_tag_is_refused,
    once_per_period_holds_after_completion,
    a_unique_job_is_inserted_once_while_it_is_incomplete,
    options_are_stored_and_a_scheduled_job_waits,
    a_long_job_on_a_standalone_queue_is_not_rescued,
    shutdown_waits_for_running_jobs,
);

/// The point of a plain `Engine`: one type whichever backend it runs on, so a host can choose its
/// backend at run time and keep engines of both in one place.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn engines_on_either_backend_are_one_type() {
    // Postgres first: when its tests are switched off, no SQLite file is left behind.
    let Some(pg) = PostgresHarness::start().await else {
        return;
    };
    let lite = SqliteHarness::start().await.expect("SQLite needs no setup");
    let engines: Vec<Engine> = vec![engine(pg.backend()), engine(lite.backend())];
    for engine in &engines {
        let job = engine.insert(Report).await.unwrap();
        wait_for(engine, job.id, JobState::Completed).await;
    }
    for engine in engines {
        engine.shutdown(Duration::from_secs(1)).await;
    }
    pg.finish().await;
    lite.finish().await;
}

/// SQLite has no schemas: a job meant for one is refused, not put where no engine on that schema
/// would run it.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_refuses_a_job_in_a_schema() {
    let h = SqliteHarness::start().await.expect("SQLite needs no setup");
    let backend = h.backend();
    let opts = || InsertOpts::new().schema("jobs");
    let one = ishikari::insert_with(Report, opts(), backend.pool()).await;
    assert!(
        matches!(one, Err(sqlx::Error::Configuration(_))),
        "a schema on SQLite: {one:?}"
    );
    let all = ishikari::insert_all([Report], opts(), backend.pool()).await;
    assert!(
        matches!(all, Err(sqlx::Error::Configuration(_))),
        "a schema on SQLite: {all:?}"
    );
    h.finish().await;
}

/// Inserts in a caller's transaction are `Send` futures on either database, as a worker's
/// `perform` (spawned on the runtime) needs, whether the transaction is passed as `&mut *tx` (a
/// connection) or `&mut tx`. Checked when this file compiles.
#[allow(dead_code)]
fn inserts_in_a_transaction_are_send(
    pg: sqlx::PgPool,
    #[cfg(feature = "sqlite")] lite: sqlx::SqlitePool,
) {
    fn send<T: Send>(_: T) {}
    send(async move {
        let mut tx = pg.begin().await.unwrap();
        ishikari::insert(Report, &mut *tx).await.unwrap();
        ishikari::insert_all([Report], InsertOpts::new(), &mut tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    });
    #[cfg(feature = "sqlite")]
    send(async move {
        let mut tx = lite.begin().await.unwrap();
        ishikari::insert(Report, &mut *tx).await.unwrap();
        ishikari::insert_with(Report, InsertOpts::new(), &mut tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    });
}

// Sagas: Postgres's `tests/sagas.rs`, on every backend.

#[ishikari::job]
#[derive(Clone)]
struct Book {
    millis: u64,
}

#[ishikari::worker]
impl Worker for Book {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        tokio::time::sleep(Duration::from_millis(self.millis)).await;
        Complete::default().into()
    }
}

#[ishikari::job]
#[derive(Clone)]
struct StepFails;

#[ishikari::worker(max_attempts = 1)]
impl Worker for StepFails {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        Err("step failed".into())
    }
}

#[ishikari::job]
#[derive(Clone)]
struct CancelsItself;

#[ishikari::worker]
impl Worker for CancelsItself {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        Cancel::default().message("not today").into()
    }
}

/// Gates opened so far (see `Gated`).
static OPEN_GATES: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// Open `gate`: the `Gated` jobs waiting on it complete.
fn open_gate(gate: &str) {
    OPEN_GATES.lock().unwrap().push(gate.to_string());
}

/// Runs until the test opens its gate (each scenario its own, as both backends' run at once).
#[ishikari::job]
#[derive(Clone)]
struct Gated {
    gate: String,
}

#[ishikari::worker]
impl Worker for Gated {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        while !OPEN_GATES.lock().unwrap().contains(&self.gate) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Complete::default().into()
    }
}

/// Never runs: no engine in these tests works its queue.
#[ishikari::job]
#[derive(Clone)]
struct Elsewhere;

#[ishikari::worker(queue = "elsewhere")]
impl Worker for Elsewhere {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        Complete::default().into()
    }
}

#[ishikari::job]
#[derive(Clone)]
struct FailsUntilFixed;

#[ishikari::worker(max_attempts = 1)]
impl Worker for FailsUntilFixed {
    async fn perform(&self, ctx: Context) -> PerformResult {
        // Fails until the test "fixes" it by setting meta.fixed.
        if ctx
            .job()
            .meta
            .as_ref()
            .and_then(|m| m.get("fixed"))
            .is_none()
        {
            return Err("not yet".into());
        }
        Complete::default().into()
    }
}

/// An engine for sagas whose resolver sweeps every `resolver` (an hour: only at start, so only
/// the job statements themselves move a saga on).
fn saga_engine<B: Backend>(backend: B, name: &str, resolver: Duration) -> Engine {
    Engine::builder(name)
        .stager_interval(Duration::from_millis(20))
        .resolver_interval(resolver)
        .with_queue(
            Queue::builder("default")
                .concurrency(4)
                .interval(Duration::from_millis(20)),
        )
        .start(backend)
}

const HOUR: Duration = Duration::from_secs(3600);

/// Each job of saga `id` by step name ("1", "2", …, "compensate-1", …).
async fn saga_jobs<B: Backend>(backend: &B, id: i64) -> HashMap<String, StepProgress> {
    progress(backend, id)
        .await
        .steps
        .into_iter()
        .map(|s| (s.name.clone(), s))
        .collect()
}

/// The saga's state once it has finished.
async fn saga_finished<B: Backend>(backend: &B, id: i64) -> WorkflowState {
    eventually("the saga finishes", Duration::from_secs(20), || async {
        !matches!(
            progress(backend, id).await.workflow.state,
            WorkflowState::Running | WorkflowState::Compensating
        )
    })
    .await;
    progress(backend, id).await.workflow.state
}

async fn a_saga_whose_steps_all_complete_completes_and_drops_its_compensations<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let wf = Saga::new("book-trip")
        .step(Book { millis: 0 })
        .compensate(Book { millis: 0 })
        .step(Book { millis: 0 })
        .compensate(Book { millis: 0 })
        .step(Book { millis: 0 })
        .no_compensate()
        .run(backend.pool())
        .await
        .unwrap();
    let engine = saga_engine(backend.clone(), "sagas", HOUR);

    assert_eq!(
        saga_finished(&backend, wf.id).await,
        WorkflowState::Completed
    );
    let j = saga_jobs(&backend, wf.id).await;
    for step in ["1", "2", "3"] {
        assert_eq!(j[step].state, JobState::Completed, "step {step}");
    }
    for comp in ["compensate-1", "compensate-2"] {
        assert_eq!(
            (j[comp].state, j[comp].attempt),
            (JobState::Cancelled, 0),
            "{comp} never ran"
        );
    }
    assert_eq!(h.saga_steps(wf.id).await, ["completed"; 3]);
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

/// With no compensations, every job of a saga is a step, so the last one's completion also
/// completes the workflow the way a plain one completes. Its saga steps must still be settled:
/// none left `pending` under a completed saga.
async fn a_saga_without_compensations_completes_every_step<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let wf = Saga::new("notify")
        .step(Book { millis: 0 })
        .no_compensate()
        .step(Book { millis: 0 })
        .no_compensate()
        .run(backend.pool())
        .await
        .unwrap();
    let engine = saga_engine(backend.clone(), "sagas", HOUR);

    assert_eq!(
        saga_finished(&backend, wf.id).await,
        WorkflowState::Completed
    );
    let j = saga_jobs(&backend, wf.id).await;
    for step in ["1", "2"] {
        assert_eq!(j[step].state, JobState::Completed, "step {step}");
    }
    assert_eq!(h.saga_steps(wf.id).await, ["completed"; 2]);
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_failed_step_rolls_the_saga_back_at_once_in_reverse_order<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let wf = Saga::new("book-trip")
        .step(Book { millis: 0 })
        .compensate(Book { millis: 50 })
        .step(Book { millis: 0 })
        .compensate(Book { millis: 50 })
        .step(StepFails)
        .compensate(Book { millis: 0 })
        .run(backend.pool())
        .await
        .unwrap();
    let engine = saga_engine(backend.clone(), "sagas", HOUR);

    assert_eq!(
        saga_finished(&backend, wf.id).await,
        WorkflowState::Compensated
    );
    let j = saga_jobs(&backend, wf.id).await;
    assert_eq!(j["3"].state, JobState::Discarded);
    assert_eq!(j["compensate-2"].state, JobState::Completed);
    assert_eq!(j["compensate-1"].state, JobState::Completed);
    assert!(
        j["compensate-1"].attempted_at.unwrap() >= j["compensate-2"].completed_at.unwrap(),
        "step 2 is undone before step 1"
    );
    assert_eq!(
        (j["compensate-3"].state, j["compensate-3"].attempt),
        (JobState::Cancelled, 0),
        "the failed step has nothing to undo"
    );
    assert_eq!(
        h.saga_steps(wf.id).await,
        ["compensated", "compensated", "failed"]
    );
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_parked_or_dropped_compensation_cannot_be_retried<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let wf = Saga::new("book-trip")
        .step(Book { millis: 0 })
        .compensate(Book { millis: 0 })
        .run(backend.pool())
        .await
        .unwrap();
    let comp = saga_jobs(&backend, wf.id).await["compensate-1"].job_id;

    // Before the saga runs, its compensation is parked.
    assert!(!backend.retry_job(comp).await.unwrap());
    let parked = backend.job(comp).await.unwrap().unwrap();
    assert_eq!(parked.state, JobState::Pending, "still parked");

    // Once it has completed, its compensation is dropped and stays so.
    let engine = saga_engine(backend.clone(), "sagas", HOUR);
    assert_eq!(
        saga_finished(&backend, wf.id).await,
        WorkflowState::Completed
    );
    assert!(!backend.retry_job(comp).await.unwrap());
    let dropped = backend.job(comp).await.unwrap().unwrap();
    assert_eq!(dropped.state, JobState::Cancelled);
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_rolled_back_saga_cannot_be_retried_forward<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let wf = Saga::new("book-trip")
        .step(Book { millis: 0 })
        .compensate(Book { millis: 0 })
        .step(StepFails)
        .no_compensate()
        .run(backend.pool())
        .await
        .unwrap();
    let engine = saga_engine(backend.clone(), "sagas", Duration::from_millis(100));
    assert_eq!(
        saga_finished(&backend, wf.id).await,
        WorkflowState::Compensated
    );

    let failed = saga_jobs(&backend, wf.id).await["2"].job_id;
    assert!(!backend.retry_job(failed).await.unwrap());
    let job = backend.job(failed).await.unwrap().unwrap();
    assert_eq!(job.state, JobState::Discarded);
    assert_eq!(
        progress(&backend, wf.id).await.workflow.state,
        WorkflowState::Compensated
    );
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_failed_compensation_does_not_stop_the_rest<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let wf = Saga::new("book-trip")
        .step(Book { millis: 0 })
        .compensate(Book { millis: 0 })
        .step(Book { millis: 0 })
        .compensate(StepFails)
        .step(Book { millis: 0 })
        .compensate(Book { millis: 0 })
        .step(StepFails)
        .no_compensate()
        .run(backend.pool())
        .await
        .unwrap();
    let engine = saga_engine(backend.clone(), "sagas", Duration::from_millis(100));

    assert_eq!(
        saga_finished(&backend, wf.id).await,
        WorkflowState::Failed,
        "the rollback is partial"
    );
    let j = saga_jobs(&backend, wf.id).await;
    assert_eq!(j["compensate-3"].state, JobState::Completed);
    assert_eq!(j["compensate-2"].state, JobState::Discarded);
    assert_eq!(
        j["compensate-1"].state,
        JobState::Completed,
        "step 1 is still undone"
    );
    assert_eq!(
        h.saga_steps(wf.id).await,
        [
            "compensated",
            "compensation_failed",
            "compensated",
            "failed"
        ]
    );
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn retrying_a_failed_compensation_finishes_the_rollback<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let wf = Saga::new("book-trip")
        .step(Book { millis: 0 })
        .compensate(FailsUntilFixed)
        .step(StepFails)
        .no_compensate()
        .run(backend.pool())
        .await
        .unwrap();
    let engine = saga_engine(backend.clone(), "sagas", Duration::from_millis(100));
    assert_eq!(saga_finished(&backend, wf.id).await, WorkflowState::Failed);

    let comp = saga_jobs(&backend, wf.id).await["compensate-1"].job_id;
    h.fix(comp).await;
    assert!(backend.retry_job(comp).await.unwrap());
    assert_eq!(
        saga_finished(&backend, wf.id).await,
        WorkflowState::Compensated
    );
    assert_eq!(h.saga_steps(wf.id).await, ["compensated", "failed"]);
    assert_eq!(
        saga_jobs(&backend, wf.id).await["2"].state,
        JobState::Discarded,
        "not run again"
    );
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_saga_without_compensations_whose_step_is_cancelled_is_rolled_back<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let wf = Saga::new("notify")
        .step(Book { millis: 0 })
        .no_compensate()
        .step(CancelsItself)
        .no_compensate()
        .run(backend.pool())
        .await
        .unwrap();
    let engine = saga_engine(backend.clone(), "sagas", Duration::from_millis(100));

    assert_eq!(
        saga_finished(&backend, wf.id).await,
        WorkflowState::Compensated
    );
    assert_eq!(h.saga_steps(wf.id).await, ["completed", "failed"]);
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn cancelling_a_saga_undoes_its_completed_steps<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let wf = Saga::new("book-trip")
        .step(Book { millis: 0 })
        .compensate(Book { millis: 0 })
        .step(Elsewhere)
        .compensate(Book { millis: 0 })
        .run(backend.pool())
        .await
        .unwrap();
    let engine = saga_engine(backend.clone(), "sagas", Duration::from_millis(100));
    eventually("step 1 completes", Duration::from_secs(10), || async {
        saga_jobs(&backend, wf.id).await["1"].state == JobState::Completed
    })
    .await;

    assert!(h.cancel_saga(wf.id, Some("changed my mind")).await);
    assert_eq!(
        saga_finished(&backend, wf.id).await,
        WorkflowState::Compensated
    );
    let j = saga_jobs(&backend, wf.id).await;
    assert_eq!(j["2"].state, JobState::Cancelled);
    assert_eq!(j["2"].errors[0]["error"], "changed my mind");
    assert_eq!(
        j["compensate-1"].state,
        JobState::Completed,
        "step 1 is undone"
    );
    assert_eq!(
        (j["compensate-2"].state, j["compensate-2"].attempt),
        (JobState::Cancelled, 0),
        "step 2 never ran"
    );
    assert!(
        !h.cancel_saga(wf.id, None).await,
        "a finished saga isn't cancelled"
    );
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn cancelling_a_saga_waits_for_its_running_step_then_undoes_it<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let wf = Saga::new("book-trip")
        .step(Book { millis: 0 })
        .compensate(Book { millis: 0 })
        .step(Book { millis: 500 })
        .compensate(Book { millis: 0 })
        .step(Book { millis: 0 })
        .compensate(Book { millis: 0 })
        .run(backend.pool())
        .await
        .unwrap();
    let engine = saga_engine(backend.clone(), "sagas", HOUR);
    eventually("step 2 runs", Duration::from_secs(10), || async {
        saga_jobs(&backend, wf.id).await["2"].state == JobState::Executing
    })
    .await;

    assert!(h.cancel_saga(wf.id, None).await);
    assert_eq!(
        progress(&backend, wf.id).await.workflow.state,
        WorkflowState::Compensating
    );
    assert_eq!(
        saga_finished(&backend, wf.id).await,
        WorkflowState::Compensated
    );
    let j = saga_jobs(&backend, wf.id).await;
    assert_eq!(
        j["2"].state,
        JobState::Completed,
        "the running step finished"
    );
    assert_eq!((j["3"].state, j["3"].attempt), (JobState::Cancelled, 0));
    assert_eq!(
        j["compensate-2"].state,
        JobState::Completed,
        "and was undone"
    );
    assert!(j["compensate-1"].attempted_at.unwrap() >= j["compensate-2"].completed_at.unwrap());
    assert_eq!(
        h.saga_steps(wf.id).await,
        ["compensated", "compensated", "failed"]
    );
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_sweep_during_a_rollback_leaves_it_alone<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    // Step 3's compensation runs until the sweeps are over.
    let gate = uuid::Uuid::new_v4().to_string();
    let wf = Saga::new("book-trip")
        .step(Book { millis: 0 })
        .compensate(Book { millis: 0 })
        .step(Book { millis: 0 })
        .compensate(Book { millis: 0 })
        .step(Book { millis: 0 })
        .compensate(Gated { gate: gate.clone() })
        .step(StepFails)
        .no_compensate()
        .run(backend.pool())
        .await
        .unwrap();
    let engine = saga_engine(backend.clone(), "sagas", HOUR);
    eventually(
        "step 3's compensation runs",
        Duration::from_secs(10),
        || async { saga_jobs(&backend, wf.id).await["compensate-3"].state == JobState::Executing },
    )
    .await;

    // The steps before it wait their turn.
    let states = |p: WorkflowProgress| {
        p.steps
            .into_iter()
            .map(|s| (s.name, s.state, s.attempt))
            .collect::<Vec<_>>()
    };
    let before = (
        h.saga_steps(wf.id).await,
        states(progress(&backend, wf.id).await),
    );
    assert_eq!(
        before.0,
        ["completed", "completed", "compensating", "failed"]
    );
    assert_eq!(
        saga_jobs(&backend, wf.id).await["compensate-2"].state,
        JobState::Pending
    );
    // Resolvers sweep a few times meanwhile.
    let resolver = backend.start_resolver(Duration::from_millis(20));
    tokio::time::sleep(Duration::from_millis(200)).await;
    resolver.abort();
    assert_eq!(
        (
            h.saga_steps(wf.id).await,
            states(progress(&backend, wf.id).await)
        ),
        before,
        "the sweeps changed nothing"
    );

    open_gate(&gate);
    assert_eq!(
        saga_finished(&backend, wf.id).await,
        WorkflowState::Compensated
    );
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

/// Two engines (and their resolvers) on one store run several sagas' rollbacks: each
/// compensation runs once, and only once the one after it has ended.
async fn two_engines_release_each_compensation_once_in_reverse_order<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let mut sagas = Vec::new();
    for _ in 0..4 {
        let wf = Saga::new("book-trip")
            .step(Book { millis: 0 })
            .compensate(Book { millis: 30 })
            .step(Book { millis: 0 })
            .compensate(Book { millis: 30 })
            .step(Book { millis: 0 })
            .compensate(Book { millis: 30 })
            .step(StepFails)
            .no_compensate()
            .run(backend.pool())
            .await
            .unwrap();
        sagas.push(wf.id);
    }
    let (a, b) = (
        saga_engine(h.backend(), "a", Duration::from_millis(20)),
        saga_engine(h.backend(), "b", Duration::from_millis(20)),
    );
    for &id in &sagas {
        assert_eq!(
            saga_finished(&backend, id).await,
            WorkflowState::Compensated
        );
        let j = saga_jobs(&backend, id).await;
        for comp in ["compensate-1", "compensate-2", "compensate-3"] {
            assert_eq!(
                (j[comp].state, j[comp].attempt),
                (JobState::Completed, 1),
                "saga {id}: {comp} ran once"
            );
        }
        for (earlier, later) in [
            ("compensate-1", "compensate-2"),
            ("compensate-2", "compensate-3"),
        ] {
            assert!(
                j[earlier].attempted_at.unwrap() >= j[later].completed_at.unwrap(),
                "saga {id}: {earlier} starts after {later} ended"
            );
        }
        assert_eq!(
            h.saga_steps(id).await,
            ["compensated", "compensated", "compensated", "failed"]
        );
    }
    a.shutdown(Duration::from_secs(1)).await;
    b.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

/// A step rescued and discarded doesn't move its saga on (the rescue doesn't): only the
/// resolver's sweep rolls it back.
async fn only_the_resolver_rolls_back_a_saga_whose_step_was_rescued_then_discarded<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    // Snoozes has one attempt: rescued, it's discarded.
    let wf = Saga::new("rescued")
        .step(Report)
        .compensate(Report)
        .step(Snoozes)
        .no_compensate()
        .run(backend.pool())
        .await
        .unwrap();
    let first = backend.claim("default", "node", 10).await.unwrap();
    assert_eq!(first.len(), 1);
    assert!(backend.complete(&first[0], None).await.unwrap());
    let second = backend.claim("default", "lost-node", 10).await.unwrap();
    assert_eq!(second.len(), 1);
    backend
        .heartbeat("lost-node", &["default".into()])
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(60)).await;
    let rescued = backend
        .rescue(Duration::from_millis(20), Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(rescued.len(), 1);
    let left = saga_jobs(&backend, wf.id).await;
    assert_eq!(left["2"].state, JobState::Discarded);
    assert_eq!(
        left["compensate-1"].state,
        JobState::Pending,
        "still parked"
    );
    assert_eq!(
        progress(&backend, wf.id).await.workflow.state,
        WorkflowState::Running
    );
    assert_eq!(h.saga_steps(wf.id).await, ["completed", "pending"]);
    assert!(backend
        .claim("default", "node", 10)
        .await
        .unwrap()
        .is_empty());

    // Two engines' resolvers on one store sweep at once.
    let other = h.backend();
    let resolvers = [
        backend.start_resolver(Duration::from_millis(20)),
        other.start_resolver(Duration::from_millis(20)),
    ];
    eventually(
        "a resolver releases the compensation",
        Duration::from_secs(10),
        || async { saga_jobs(&backend, wf.id).await["compensate-1"].state == JobState::Available },
    )
    .await;
    assert_eq!(
        progress(&backend, wf.id).await.workflow.state,
        WorkflowState::Compensating
    );
    assert_eq!(h.saga_steps(wf.id).await, ["compensating", "failed"]);
    let comp = backend.claim("default", "node", 10).await.unwrap();
    assert_eq!(comp.len(), 1, "released once");
    // Further sweeps don't release it again while it runs.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(backend
        .claim("default", "node", 10)
        .await
        .unwrap()
        .is_empty());
    assert!(backend.complete(&comp[0], None).await.unwrap());
    assert_eq!(
        saga_finished(&backend, wf.id).await,
        WorkflowState::Compensated
    );
    resolvers.iter().for_each(|r| r.abort());
    assert_eq!(h.saga_steps(wf.id).await, ["compensated", "failed"]);
    h.finish().await;
}

/// Once a rollback has begun, no step runs again: a retry of the failed step, or of a step
/// cancelled by it, is refused, as is one of a compensation it hasn't reached.
async fn no_retry_runs_a_saga_forward_once_its_rollback_has_begun<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let wf = Saga::new("book-trip")
        .step(Report)
        .compensate(Report)
        .step(Report)
        .compensate(Report)
        .step(StepFails)
        .no_compensate()
        .step(Report)
        .compensate(Report)
        .run(backend.pool())
        .await
        .unwrap();
    for _ in 0..2 {
        let claimed = backend.claim("default", "node", 10).await.unwrap();
        assert_eq!(claimed.len(), 1);
        assert!(backend.complete(&claimed[0], None).await.unwrap());
    }
    let failing = backend.claim("default", "node", 10).await.unwrap();
    assert!(backend
        .error(
            &failing[0],
            ErrorKind::Error,
            "step failed",
            chrono::Utc::now()
        )
        .await
        .unwrap());
    // Step 2's compensation is released; step 1's waits for it.
    let j = saga_jobs(&backend, wf.id).await;
    assert_eq!(
        progress(&backend, wf.id).await.workflow.state,
        WorkflowState::Compensating
    );
    assert_eq!(
        (j["3"].state, j["4"].state),
        (JobState::Discarded, JobState::Cancelled)
    );
    assert_eq!(j["compensate-2"].state, JobState::Available);
    assert_eq!(j["compensate-1"].state, JobState::Pending);
    for (step, why) in [
        ("3", "the failed step"),
        ("4", "a step the rollback cancelled"),
        ("compensate-1", "a compensation not yet reached"),
        ("compensate-4", "a dropped compensation"),
    ] {
        assert!(
            !backend.retry_job(j[step].job_id).await.unwrap(),
            "{why} isn't retried"
        );
    }
    assert_eq!(
        saga_jobs(&backend, wf.id)
            .await
            .into_iter()
            .map(|(n, s)| (n, s.state))
            .collect::<HashMap<_, _>>(),
        j.iter().map(|(n, s)| (n.clone(), s.state)).collect(),
        "nothing moved"
    );

    // The rollback carries on as before.
    for next in ["compensate-2", "compensate-1"] {
        let claimed = backend.claim("default", "node", 10).await.unwrap();
        assert_eq!(
            claimed.iter().map(|c| c.id).collect::<Vec<_>>(),
            [j[next].job_id]
        );
        assert!(backend.complete(&claimed[0], None).await.unwrap());
    }
    assert_eq!(
        progress(&backend, wf.id).await.workflow.state,
        WorkflowState::Compensated
    );
    assert_eq!(
        h.saga_steps(wf.id).await,
        ["compensated", "compensated", "failed", "failed"]
    );
    assert!(backend
        .claim("default", "node", 10)
        .await
        .unwrap()
        .is_empty());
    h.finish().await;
}

async fn a_rolled_back_saga_is_pruned_with_its_steps<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let wf = Saga::new("book-trip")
        .step(Report)
        .compensate(Report)
        .step(StepFails)
        .compensate(Report)
        .run(backend.pool())
        .await
        .unwrap();
    // A saga still running keeps its rows.
    let running = Saga::new("running")
        .step(Elsewhere)
        .compensate(Report)
        .run(backend.pool())
        .await
        .unwrap();
    let first = backend.claim("default", "node", 10).await.unwrap();
    assert!(backend.complete(&first[0], None).await.unwrap());
    let second = backend.claim("default", "node", 10).await.unwrap();
    assert!(backend
        .error(
            &second[0],
            ErrorKind::Error,
            "step failed",
            chrono::Utc::now()
        )
        .await
        .unwrap());
    let comp = backend.claim("default", "node", 10).await.unwrap();
    assert!(backend.complete(&comp[0], None).await.unwrap());
    assert_eq!(
        progress(&backend, wf.id).await.workflow.state,
        WorkflowState::Compensated
    );
    assert_eq!(h.saga_rows().await, 3);
    assert_eq!(h.rows().await, (1, 4 + 2));

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        backend.prune(Duration::from_millis(10), 100).await.unwrap(),
        4
    );
    assert!(Workflow::progress(backend.pool(), wf.id, None)
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        h.saga_rows().await,
        1,
        "only the running saga's step is left"
    );
    assert_eq!(h.rows().await, (0, 2));
    assert_eq!(progress(&backend, running.id).await.steps.len(), 2);
    h.finish().await;
}

async fn a_saga_is_inserted_in_the_callers_transaction<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let mut tx = h.begin(&backend).await;
    let committed = Saga::new("kept")
        .step(Report)
        .compensate(Report)
        .step(Report)
        .no_compensate()
        .run(&mut tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let kept = progress(&backend, committed.id).await;
    assert_eq!(kept.steps.len(), 3);
    assert_eq!(h.saga_steps(committed.id).await, ["pending", "pending"]);
    assert_eq!(h.rows().await, (1, 3));

    let mut tx = h.begin(&backend).await;
    let rolled_back = Saga::new("dropped")
        .step(Report)
        .compensate(Report)
        .step(Report)
        .compensate(Report)
        .run(&mut tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert!(Workflow::progress(backend.pool(), rolled_back.id, None)
        .await
        .unwrap()
        .is_none());
    assert_eq!(h.rows().await, (1, 3), "nothing of it is left");
    assert_eq!(h.saga_rows().await, 2);

    // The saga that was kept runs to the end.
    let engine = engine(backend.clone());
    assert_eq!(
        saga_finished(&backend, committed.id).await,
        WorkflowState::Completed
    );
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

/// Pruning deletes a finished saga's steps itself, on a connection that doesn't enforce foreign
/// keys too (`Sqlite::new` takes any pool), where the cascade wouldn't.
#[cfg(feature = "sqlite")]
#[tokio::test]
async fn pruning_a_saga_without_foreign_keys_deletes_its_steps() {
    deadline(pruned_saga_steps_go_without_foreign_keys()).await
}

#[cfg(feature = "sqlite")]
async fn pruned_saga_steps_go_without_foreign_keys() {
    let h = SqliteHarness::start().await.expect("SQLite needs no setup");
    let options =
        h.0.to_str()
            .unwrap()
            .parse::<sqlx::sqlite::SqliteConnectOptions>()
            .unwrap()
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .busy_timeout(Duration::from_secs(5))
            .foreign_keys(false);
    let backend = ishikari::Sqlite::new(
        sqlx::sqlite::SqlitePoolOptions::new()
            .connect_with(options)
            .await
            .unwrap(),
    );
    let enforced: i64 = sqlx::query_scalar("PRAGMA foreign_keys")
        .fetch_one(backend.pool())
        .await
        .unwrap();
    assert_eq!(enforced, 0, "foreign keys are off");
    let wf = Saga::new("book-trip")
        .step(Report)
        .compensate(Report)
        .step(StepFails)
        .no_compensate()
        .run(backend.pool())
        .await
        .unwrap();
    let first = backend.claim("default", "node", 10).await.unwrap();
    assert!(backend.complete(&first[0], None).await.unwrap());
    let second = backend.claim("default", "node", 10).await.unwrap();
    assert!(backend
        .error(
            &second[0],
            ErrorKind::Error,
            "step failed",
            chrono::Utc::now()
        )
        .await
        .unwrap());
    let comp = backend.claim("default", "node", 10).await.unwrap();
    assert!(backend.complete(&comp[0], None).await.unwrap());
    assert_eq!(
        progress(&backend, wf.id).await.workflow.state,
        WorkflowState::Compensated
    );
    let saga_rows = || async {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM ishikari_saga_steps")
            .fetch_one(backend.pool())
            .await
            .unwrap()
    };
    assert_eq!(saga_rows().await, 2);

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        backend.prune(Duration::from_millis(10), 100).await.unwrap(),
        3
    );
    assert!(Workflow::progress(backend.pool(), wf.id, None)
        .await
        .unwrap()
        .is_none());
    assert_eq!(saga_rows().await, 0, "its saga steps went with it");
    backend.pool().close().await;
    h.finish().await;
}

/// A name of this scenario's own: both backends' scenarios run side by side in one process, so
/// what a job records in a static is kept under it.
fn unique_name(what: &str) -> String {
    format!("{what}-{}", uuid::Uuid::new_v4().simple())
}

/// How many runs of each [`GatedRuns`] job have started, by its name.
static RUNS: std::sync::Mutex<Option<HashMap<String, usize>>> = std::sync::Mutex::new(None);

fn runs(name: &str) -> usize {
    RUNS.lock()
        .unwrap()
        .as_ref()
        .and_then(|runs| runs.get(name).copied())
        .unwrap_or(0)
}

/// Gates whose run has returned (see [`GatedRuns`]).
static ENDED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// Each run waits for a gate of its own, `{name}-{run}` (the first run's is `{name}-1`), and
/// completes with its run's number as its output.
#[ishikari::job]
#[derive(Clone)]
struct GatedRuns {
    name: String,
}

#[ishikari::worker]
impl Worker for GatedRuns {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        let run = {
            let mut runs = RUNS.lock().unwrap();
            let run = runs
                .get_or_insert_with(HashMap::new)
                .entry(self.name.clone())
                .or_default();
            *run += 1;
            *run
        };
        let gate = format!("{}-{run}", self.name);
        while !OPEN_GATES.lock().unwrap().contains(&gate) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        ENDED.lock().unwrap().push(gate);
        Complete::default()
            .output(&serde_json::json!({ "run": run }))
            .into()
    }
}

/// A job retried while it runs is claimed again at the same attempt (the interrupted one is
/// refunded), so only its claims tell the claims apart: every outcome of the first is dropped.
async fn a_stale_claims_outcome_is_dropped_once_its_job_is_claimed_again<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let id = ishikari::insert_with(Report, InsertOpts::new(), backend.pool())
        .await
        .unwrap()
        .into_job()
        .id;
    let first = backend
        .claim("default", "node-a", 1)
        .await
        .unwrap()
        .remove(0);
    assert!(backend.retry_job(id).await.unwrap());
    let second = backend
        .claim("default", "node-b", 1)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(
        (first.attempt, second.attempt),
        (1, 1),
        "claimed again at the same attempt"
    );
    assert_eq!(second.claims, first.claims + 1, "each claim counts one");

    let later = chrono::Utc::now();
    assert!(!backend.complete(&first, None).await.unwrap());
    assert!(!backend
        .error(&first, ErrorKind::Error, "late", later)
        .await
        .unwrap());
    assert!(!backend.snooze(&first, 60).await.unwrap());
    assert!(!backend.cancel(&first, Some("late")).await.unwrap());
    let job = backend.job(id).await.unwrap().unwrap();
    assert_eq!(job.state, JobState::Executing);
    assert_eq!(job.claims, second.claims);
    assert!(job.errors.is_empty(), "{:?}", job.errors);

    let output = serde_json::json!({"run": 2});
    assert!(backend.complete(&second, Some(&output)).await.unwrap());
    let job = backend.job(id).await.unwrap().unwrap();
    assert_eq!(job.state, JobState::Completed);
    assert_eq!(job.output, Some(output));
    h.finish().await;
}

/// As above, through an engine: the first run's result is dropped, and the second's kept.
async fn a_run_of_a_job_retried_while_it_runs_is_dropped<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let engine = engine(h.backend());
    let name = unique_name("retried");
    let id = engine
        .insert(GatedRuns { name: name.clone() })
        .await
        .unwrap()
        .id;
    eventually("the job starts", Duration::from_secs(10), || async {
        runs(&name) == 1
    })
    .await;
    assert!(engine.retry_job(id).await.unwrap());
    eventually("the job starts again", Duration::from_secs(10), || async {
        runs(&name) == 2
    })
    .await;
    assert_eq!(
        engine.job(id).await.unwrap().unwrap().attempt,
        1,
        "claimed again at the same attempt"
    );

    // The first run ends while the second still runs.
    let first = format!("{name}-1");
    open_gate(&first);
    eventually("the first run ends", Duration::from_secs(10), || async {
        ENDED.lock().unwrap().contains(&first)
    })
    .await;
    // Its outcome is written as soon as it returns; were it kept, the job would be finished.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(state(&engine, id).await, JobState::Executing);

    open_gate(&format!("{name}-2"));
    wait_for(&engine, id, JobState::Completed).await;
    let output: serde_json::Value = engine.job_output(id).await.unwrap().unwrap();
    assert_eq!(
        output,
        serde_json::json!({"run": 2}),
        "the second run's result"
    );
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

/// Longer than any scenario waits, so a job that runs was not found by polling.
const NEVER: Duration = Duration::from_secs(60);

/// An engine whose queue polls only at start: a job inserted later runs only when it's woken.
fn unpolled<B: Backend>(backend: B) -> Engine {
    Engine::builder("woken")
        .stager_interval(Duration::from_millis(50))
        .with_queue(Queue::builder("default").interval(NEVER))
        .start(backend)
}

async fn an_inserted_job_runs_without_waiting_for_the_poll<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let engine = unpolled(h.backend());
    h.listening().await;

    let id = ishikari::insert_with(Report, InsertOpts::new(), backend.pool())
        .await
        .unwrap()
        .into_job()
        .id;
    wait_for(&engine, id, JobState::Completed).await;
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_staged_job_runs_without_waiting_for_the_poll<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let engine = unpolled(h.backend());
    h.listening().await;

    let at = chrono::Utc::now() + chrono::Duration::milliseconds(200);
    let id = ishikari::insert_with(Report, InsertOpts::new().schedule_at(at), backend.pool())
        .await
        .unwrap()
        .into_job()
        .id;
    wait_for(&engine, id, JobState::Completed).await;
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn resuming_wakes_a_listening_queue_before_its_next_poll<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let engine = unpolled(h.backend());
    h.listening().await;
    engine.pause_queue("default").await.unwrap();
    let id = engine.insert(Report).await.unwrap().id;
    // The insert woke the queue, which claimed nothing.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(state(&engine, id).await, JobState::Available);

    engine.resume_queue("default").await.unwrap();
    wait_for(&engine, id, JobState::Completed).await;
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

/// A row that can't be read as a job once claimed is discarded, saying why, and the rest of its
/// batch runs.
async fn a_claimed_row_that_cant_be_read_is_discarded<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let insert = || async {
        ishikari::insert_with(Report, InsertOpts::new(), backend.pool())
            .await
            .unwrap()
            .into_job()
            .id
    };
    let (unreadable, mate) = (insert().await, insert().await);
    h.break_errors(unreadable).await;
    let engine = engine(h.backend());

    wait_for(&engine, mate, JobState::Completed).await;
    eventually("the row is discarded", Duration::from_secs(10), || async {
        h.raw_state(unreadable).await.0 == "discarded"
    })
    .await;
    let error = h.raw_state(unreadable).await.1.expect("an error");
    assert!(
        error.starts_with("its row couldn't be read as a job"),
        "{error}"
    );
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

/// An engine running `queues`, each polling every 20ms.
fn engine_of<B: Backend>(backend: B, queues: &[&str]) -> Engine {
    queues
        .iter()
        .fold(Engine::builder("queues"), |builder, queue| {
            builder.with_queue(Queue::builder(queue).interval(Duration::from_millis(20)))
        })
        .start(backend)
}

async fn insert_into<B: Backend>(backend: &B, queue: &str) -> i64 {
    ishikari::insert_with(Report, InsertOpts::new().queue(queue), backend.pool())
        .await
        .unwrap()
        .into_job()
        .id
}

async fn a_paused_queues_jobs_stay_available_while_other_queues_run<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let engine = engine_of(h.backend(), &["paused", "running"]);
    assert!(engine.pause_queue("paused").await.unwrap());

    let held = insert_into(&backend, "paused").await;
    let ran = insert_into(&backend, "running").await;
    wait_for(&engine, ran, JobState::Completed).await;
    // Many polls later, the paused queue's job is still waiting.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(state(&engine, held).await, JobState::Available);

    assert!(engine.resume_queue("paused").await.unwrap());
    wait_for(&engine, held, JobState::Completed).await;
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_pause_holds_on_every_node_and_across_restarts<H: Harness>() {
    let Some(h) = H::start().await else { return };
    // Paused from one app instance, before any engine runs.
    let admin = h.backend();
    assert!(admin.pause_queue("default").await.unwrap());
    let id = insert_into(&admin, "default").await;

    let first = engine_of(h.backend(), &["default"]);
    let second = engine_of(h.backend(), &["default"]);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(state(&second, id).await, JobState::Available);

    // A restart doesn't lift it.
    first.shutdown(Duration::from_secs(1)).await;
    let third = engine_of(h.backend(), &["default"]);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(state(&third, id).await, JobState::Available);

    // Resumed from the other instance, a running node claims it.
    assert!(admin.resume_queue("default").await.unwrap());
    wait_for(&second, id, JobState::Completed).await;
    second.shutdown(Duration::from_secs(1)).await;
    third.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

/// Why each [`Watches`] job's run was told to stop, by its name.
static SEEN: std::sync::Mutex<Option<HashMap<String, ishikari::CancelReason>>> =
    std::sync::Mutex::new(None);

fn seen(name: &str) -> Option<ishikari::CancelReason> {
    SEEN.lock().unwrap().as_ref()?.get(name).copied()
}

/// Waits to be told to stop, records why, then completes.
#[ishikari::job]
#[derive(Clone)]
struct Watches {
    name: String,
}

#[ishikari::worker]
impl Worker for Watches {
    async fn perform(&self, ctx: Context) -> PerformResult {
        tokio::select! {
            _ = ctx.cancelled() => {}
            _ = tokio::time::sleep(Duration::from_secs(30)) => panic!("never told to stop"),
        }
        let reason = ctx.cancel_reason().expect("a cancelled run has a reason");
        SEEN.lock()
            .unwrap()
            .get_or_insert_with(HashMap::new)
            .insert(self.name.clone(), reason);
        Complete::default().into()
    }
}

async fn cancelling_a_running_job_tells_its_worker<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let engine = engine(h.backend());
    let name = unique_name("cancelled");
    let id = engine
        .insert(Watches { name: name.clone() })
        .await
        .unwrap()
        .id;
    wait_for(&engine, id, JobState::Executing).await;

    assert!(engine
        .cancel_job(id, Some("no longer needed"))
        .await
        .unwrap());
    eventually("the worker is told", Duration::from_secs(10), || async {
        seen(&name).is_some()
    })
    .await;
    assert_eq!(seen(&name), Some(ishikari::CancelReason::Cancelled));
    // Once the engine has stopped, the run's result (completed) has been written or dropped: it
    // was dropped, and the job stays cancelled.
    engine.shutdown(Duration::from_secs(5)).await;
    let job = h.backend().job(id).await.unwrap().unwrap();
    assert_eq!(job.state, JobState::Cancelled);
    h.finish().await;
}

#[ishikari::job]
#[derive(Clone)]
struct SnoozesForever;

#[ishikari::worker]
impl Worker for SnoozesForever {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        Snooze(u64::MAX).into()
    }
}

async fn a_snooze_too_long_to_write_is_cut_to_the_longest_backoff<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let engine = engine(h.backend());
    let id = engine.insert(SnoozesForever).await.unwrap().id;
    wait_for(&engine, id, JobState::Scheduled).await;
    let job = engine.job(id).await.unwrap().unwrap();
    let wait = (job.scheduled_at - chrono::Utc::now()).as_seconds_f64();
    let longest = ishikari::Backoff::MAX_DELAY.as_secs_f64();
    assert!(wait > longest - 60.0 && wait <= longest, "{wait}");
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

#[ishikari::job]
#[derive(Clone)]
struct Ping {
    n: i32,
}

#[ishikari::worker]
impl Worker for Ping {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        Complete::default().into()
    }
}

async fn an_entry_is_run_now_as_its_own_job<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let crons = ishikari::Crons::of(&backend);
    let yearly = ishikari::CronEntry::new("yearly", "0 0 1 1 *", &Ping { n: 7 })
        .unwrap()
        .priority(2)
        .tag("agent");
    crons.put(&yearly).await.unwrap();
    crons.pause("yearly").await.unwrap();

    let Some(ishikari::Inserted::New(job)) = crons.run_now("yearly").await.unwrap() else {
        panic!("a new job");
    };
    assert_eq!(job.worker, std::any::type_name::<Ping>());
    assert_eq!(job.args["n"], 7);
    assert_eq!(job.priority, 2);
    assert_eq!(job.tags, ["agent"]);
    let meta = job.meta.clone().unwrap();
    assert_eq!(meta["cron"], "yearly");
    assert_eq!(meta["run_now"], true);
    assert!(job.scheduled_at <= chrono::Utc::now());
    assert!(crons.run_now("never-was").await.unwrap().is_none());

    // In the caller's transaction: rolled back with it.
    let mut tx = h.begin(&backend).await;
    crons.run_now_in(&mut tx, "yearly").await.unwrap().unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(stored_slots(&backend, "yearly").await.len(), 1);
    h.finish().await;
}

async fn entries_are_listed_by_a_prefix_of_their_names_or_by_a_tag<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let crons = ishikari::Crons::of(&h.backend());
    for (name, tag) in [
        ("tenant-42:digest", "digest"),
        ("tenant-42:sync", "sync"),
        ("tenant-420:digest", "digest"),
        ("tenant_4%:odd", "digest"),
        ("tenant-4x:odd", "sync"),
    ] {
        let entry = ishikari::CronEntry::new(name, "0 * * * *", &Ping { n: 1 })
            .unwrap()
            .tag(tag);
        crons.put(&entry).await.unwrap();
    }
    let names = |entries: Vec<ishikari::StoredCron>| {
        entries
            .iter()
            .map(|e| e.name().to_string())
            .collect::<Vec<_>>()
    };

    assert_eq!(
        names(crons.list_by_prefix("tenant-42:").await.unwrap()),
        ["tenant-42:digest", "tenant-42:sync"]
    );
    // `%` and `_` are matched as they are, not as wildcards, and case counts.
    assert_eq!(
        names(crons.list_by_prefix("tenant_4%").await.unwrap()),
        ["tenant_4%:odd"]
    );
    assert_eq!(crons.list_by_prefix("tenant_").await.unwrap().len(), 1);
    assert!(crons.list_by_prefix("TENANT").await.unwrap().is_empty());
    assert_eq!(crons.list_by_prefix("").await.unwrap().len(), 5);
    assert_eq!(
        names(crons.list_by_tag("sync").await.unwrap()),
        ["tenant-42:sync", "tenant-4x:odd"]
    );
    assert!(crons.list_by_tag("none").await.unwrap().is_empty());
    h.finish().await;
}

async fn entries_are_listed_with_what_they_insert<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let crons = ishikari::Crons::of(&h.backend());
    let chicago = ishikari::CronEntry::new("b-daily", "0 7 * * *", &Ping { n: 7 })
        .unwrap()
        .timezone(ishikari::chrono_tz::America::Chicago)
        .queue("reports")
        .priority(2)
        .max_attempts(3)
        .tag("agent");
    crons.put(&chicago).await.unwrap();
    let often = ishikari::CronEntry::new("a-often", "* * * * * *", &Ping { n: 1 }).unwrap();
    crons.put(&often).await.unwrap();

    let all = crons.list().await.unwrap();
    let names: Vec<_> = all.iter().map(|e| e.name()).collect();
    assert_eq!(names, ["a-often", "b-daily"]);
    let daily = &all[1];
    assert_eq!(daily.pattern(), "0 7 * * *");
    assert_eq!(daily.timezone(), ishikari::chrono_tz::America::Chicago);
    assert_eq!(daily.queue(), "reports");
    assert_eq!(daily.priority(), 2);
    assert_eq!(daily.max_attempts(), 3);
    assert_eq!(daily.tags(), ["agent"]);
    assert_eq!(
        daily.args(),
        &serde_json::json!({"ishikari_worker": "Ping", "n": 7})
    );
    // The job's own queue and attempts, unless the entry sets them.
    let often = &all[0];
    assert_eq!(often.queue(), "default");
    assert_eq!(often.max_attempts(), 20);
    h.finish().await;
}

/// The database refuses a cron entry's tag a job couldn't have: NULL, or over 255 characters.
async fn a_null_or_too_long_cron_tag_is_refused<H: Harness>() {
    let Some(h) = H::start().await else { return };
    assert!(
        h.put_cron_with_a_null_tag().await.is_err(),
        "a tag can't be NULL"
    );
    let crons = ishikari::Crons::of(&h.backend());
    let long = ishikari::CronEntry::new("long", "* * * * *", &Ping { n: 1 })
        .unwrap()
        .tag("t".repeat(256));
    assert!(crons.put(&long).await.is_err(), "nor longer than 255");
    // Nor changed to one.
    let fine = ishikari::CronEntry::new("long", "* * * * *", &Ping { n: 1 })
        .unwrap()
        .tag("t".repeat(255));
    crons.put(&fine).await.unwrap();
    assert!(crons.put(&long).await.is_err(), "nor changed to one");
    assert!(
        h.give_cron_a_null_tag("long").await.is_err(),
        "nor to a NULL one"
    );
    assert_eq!(
        crons.get("long").await.unwrap().unwrap().tags()[0].len(),
        255
    );
    h.finish().await;
}

#[ishikari::job]
#[derive(Clone)]
struct Fetch {
    town: i64,
    page: i64,
}

#[ishikari::worker]
impl Worker for Fetch {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        Complete::default().into()
    }
}

/// Unique by default, through the worker.
#[ishikari::job]
#[derive(Clone)]
struct Digest {
    town: i64,
}

#[ishikari::worker]
impl Worker for Digest {
    fn unique(&self) -> Option<Unique> {
        Some(Unique::new())
    }

    async fn perform(&self, _ctx: Context) -> PerformResult {
        Complete::default().into()
    }
}

async fn once_per_period_holds_after_completion<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let hourly =
        || InsertOpts::new().unique(Unique::new().period(Duration::from_secs(3600)).all_states());
    let first = ishikari::insert_with(Fetch { town: 1, page: 1 }, hourly(), backend.pool())
        .await
        .unwrap();
    let engine = engine(h.backend());
    wait_for(&engine, first.job().id, JobState::Completed).await;
    let again = ishikari::insert_with(Fetch { town: 1, page: 1 }, hourly(), backend.pool())
        .await
        .unwrap();
    assert!(again.is_duplicate(), "still this hour's job");
    assert_eq!(again.job().id, first.job().id);
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn a_unique_job_is_inserted_once_while_it_is_incomplete<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let by_town = || InsertOpts::new().unique(Unique::new().args(["town"]));
    let first = ishikari::insert_with(Fetch { town: 7, page: 1 }, by_town(), backend.pool())
        .await
        .unwrap();
    assert!(!first.is_duplicate());
    // Same town, another page: the same job, since only `town` counts.
    let again = ishikari::insert_with(Fetch { town: 7, page: 2 }, by_town(), backend.pool())
        .await
        .unwrap();
    assert!(again.is_duplicate());
    assert_eq!(again.job().id, first.job().id);
    // Another town is another job.
    let other = ishikari::insert_with(Fetch { town: 8, page: 1 }, by_town(), backend.pool())
        .await
        .unwrap();
    assert!(!other.is_duplicate());

    // The worker's own uniqueness applies to a plain insert.
    let d1 = ishikari::insert(Digest { town: 1 }, backend.pool())
        .await
        .unwrap();
    let d2 = ishikari::insert(Digest { town: 1 }, backend.pool())
        .await
        .unwrap();
    assert_eq!(d1.id, d2.id);

    // Once the job completes, its key is free again.
    let engine = engine(h.backend());
    wait_for(&engine, first.job().id, JobState::Completed).await;
    let after = ishikari::insert_with(Fetch { town: 7, page: 3 }, by_town(), backend.pool())
        .await
        .unwrap();
    assert!(
        !after.is_duplicate(),
        "a completed job no longer holds the key"
    );
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn options_are_stored_and_a_scheduled_job_waits<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let backend = h.backend();
    let opts = InsertOpts::new()
        .priority(2)
        .max_attempts(4)
        .tag("feeds")
        .meta(serde_json::json!({"by": "test"}))
        .schedule_in(Duration::from_millis(1000));
    let job = ishikari::insert_with(Fetch { town: 1, page: 1 }, opts, backend.pool())
        .await
        .unwrap()
        .into_job();
    assert_eq!(
        (job.priority, job.max_attempts, job.tags.clone()),
        (2, 4, vec!["feeds".to_string()])
    );
    assert_eq!(job.meta, Some(serde_json::json!({"by": "test"})));
    let stored = backend.job(job.id).await.unwrap().unwrap();
    assert_eq!(
        (
            stored.priority,
            stored.max_attempts,
            stored.tags,
            stored.meta
        ),
        (2, 4, job.tags, job.meta)
    );
    assert_eq!(stored.state, JobState::Scheduled);

    let engine = engine(h.backend());
    wait_for(&engine, job.id, JobState::Completed).await;
    let ran = engine.job(job.id).await.unwrap().unwrap();
    assert!(
        ran.attempted_at.unwrap() >= job.scheduled_at,
        "not before its time"
    );
    engine.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

/// A queue started on its own, beside an engine that only rescues, heartbeats for its node: its
/// job, running past the node timeout, is left alone.
async fn a_long_job_on_a_standalone_queue_is_not_rescued<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let gate = unique_name("standalone");
    let id = ishikari::insert_with(
        Gated { gate: gate.clone() },
        InsertOpts::new(),
        h.backend().pool(),
    )
    .await
    .unwrap()
    .into_job()
    .id;
    let rescuer = Engine::builder("rescuer")
        .heartbeat_interval(Duration::from_millis(50))
        .node_timeout(Duration::from_secs(3))
        .rescue_interval(Duration::from_millis(50))
        .start(h.backend());
    Queue::builder("default")
        .interval(Duration::from_millis(20))
        .build(std::sync::Arc::new(h.backend()), std::sync::Arc::new(()))
        .heartbeat_interval(Duration::from_millis(50))
        .start();
    wait_for(&rescuer, id, JobState::Executing).await;
    // Past the node timeout, and many rescues later.
    tokio::time::sleep(Duration::from_secs(4)).await;
    open_gate(&gate);

    wait_for(&rescuer, id, JobState::Completed).await;
    let job = rescuer.job(id).await.unwrap().unwrap();
    assert_eq!(
        (job.attempt, job.errors.len()),
        (1, 0),
        "run once, never rescued"
    );
    let by = &job.attempted_by.unwrap()[0];
    let nodes = h.nodes().await;
    let queues = &nodes.iter().find(|(name, _)| name == by).unwrap().1;
    assert_eq!(queues, &["default"], "the queue's node heartbeats");
    rescuer.shutdown(Duration::from_secs(1)).await;
    h.finish().await;
}

async fn shutdown_waits_for_running_jobs<H: Harness>() {
    let Some(h) = H::start().await else { return };
    let engine = engine(h.backend());
    let gate = unique_name("shutdown");
    let id = engine
        .insert(Gated { gate: gate.clone() })
        .await
        .unwrap()
        .id;
    wait_for(&engine, id, JobState::Executing).await;
    // A job can start before the node's first heartbeat lands.
    eventually("the node is recorded", Duration::from_secs(10), || async {
        h.nodes().await.len() == 1
    })
    .await;

    // The job ends only once shutdown has begun (its first poll tells the queues to stop), and
    // the queue has had time to see it: one still claiming then counts the job as finished
    // before it drains, not during.
    let (report, ()) = tokio::join!(engine.shutdown(Duration::from_secs(5)), async {
        tokio::time::sleep(Duration::from_secs(1)).await;
        open_gate(&gate);
    });
    assert_eq!(
        report,
        ishikari::Shutdown {
            finished: 1,
            returned: 0
        }
    );
    let job = h.backend().job(id).await.unwrap().unwrap();
    assert_eq!(job.state, JobState::Completed);
    assert!(h.nodes().await.is_empty(), "the node's row is removed");
    h.finish().await;
}
