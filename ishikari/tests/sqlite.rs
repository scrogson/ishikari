//! What only SQLite has: its connection defaults, its schema version, and processes sharing one
//! file. The engine's behaviour on SQLite is in `backends.rs`, beside Postgres's.
#![cfg(feature = "sqlite")]

use ishikari::prelude::*;
use ishikari::{Engine, Queue, Sqlite};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// A database file of its own, deleted (with its WAL) at the end. On disk, in the target
/// directory: the system's temporary directory may be in memory, where a commit's fsync is free.
struct File(PathBuf);

impl File {
    fn new() -> Self {
        Self(
            PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(format!("{}.db", uuid::Uuid::new_v4())),
        )
    }

    fn url(&self) -> &str {
        self.0.to_str().unwrap()
    }
}

impl Drop for File {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm"] {
            let mut path = self.0.clone().into_os_string();
            path.push(suffix);
            let _ = std::fs::remove_file(path);
        }
    }
}

#[tokio::test]
async fn connect_commits_without_waiting_for_the_disk() {
    let file = File::new();
    let sqlite = Sqlite::connect(file.url()).await.unwrap();
    // 1 is NORMAL: with WAL, a commit doesn't fsync. FULL (2, SQLite's default) made writes
    // slow enough under load that heartbeats timed out and live nodes' jobs were rescued.
    let synchronous: i64 = sqlx::query_scalar("PRAGMA synchronous")
        .fetch_one(sqlite.pool())
        .await
        .unwrap();
    assert_eq!(synchronous, 1);
}

#[tokio::test]
async fn migrate_refuses_a_file_from_a_newer_ishikari() {
    let file = File::new();
    let sqlite = Sqlite::connect(file.url()).await.unwrap();
    sqlite.migrate().await.unwrap();
    sqlx::query("UPDATE ishikari_schema SET version = 99")
        .execute(sqlite.pool())
        .await
        .unwrap();

    let error = sqlite.migrate().await.unwrap_err();
    assert!(error.to_string().contains("newer"), "{error}");
    assert_eq!(schema_version(&sqlite).await, 99, "the newer version stays");
}

/// ishikari's schema version, as `migrate` keeps it.
async fn schema_version(sqlite: &Sqlite) -> i64 {
    sqlx::query_scalar("SELECT version FROM ishikari_schema")
        .fetch_one(sqlite.pool())
        .await
        .unwrap()
}

/// `PRAGMA user_version` is the host's, for its own schema in the same file: `migrate` neither
/// reads nor writes it.
#[tokio::test]
async fn migrate_leaves_the_hosts_user_version_alone() {
    for hosts in [5, 13, 20] {
        let file = File::new();
        let sqlite = Sqlite::connect(file.url()).await.unwrap();
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "PRAGMA user_version = {hosts}"
        )))
        .execute(sqlite.pool())
        .await
        .unwrap();

        sqlite.migrate().await.unwrap();
        let user_version: i64 = sqlx::query_scalar("PRAGMA user_version")
            .fetch_one(sqlite.pool())
            .await
            .unwrap();
        assert_eq!(user_version, hosts);
        let jobs: i64 = sqlx::query_scalar("SELECT count(*) FROM ishikari_jobs")
            .fetch_one(sqlite.pool())
            .await
            .unwrap();
        assert_eq!(jobs, 0, "the tables exist");
    }
}

#[tokio::test]
async fn opening_and_migrating_a_new_file_together() {
    let file = File::new();
    let opened = futures::future::join_all((0..4).map(|_| Sqlite::connect(file.url()))).await;
    let migrated = futures::future::join_all(opened.iter().map(|sqlite| {
        let sqlite = sqlite.as_ref().unwrap();
        sqlite.migrate()
    }))
    .await;
    for result in migrated {
        result.unwrap();
    }
    assert!(schema_version(opened[0].as_ref().unwrap()).await > 0);
}

/// A job that writes to the host's own table on the same file, as an app's would, then takes a
/// few milliseconds. One in ten fails its first attempt.
#[ishikari::job]
#[derive(Clone)]
struct Work {
    ms: u64,
}

#[ishikari::worker(max_attempts = 5)]
impl Worker for Work {
    fn backoff(&self, _attempt: i32) -> chrono::DateTime<chrono::Utc> {
        chrono::Utc::now()
    }

    async fn perform(&self, ctx: Context) -> PerformResult {
        let job = ctx.job();
        let pool = ctx.state::<sqlx::SqlitePool>()?;
        let node = std::env::var("ISHIKARI_TEST_NODE").unwrap_or_default();
        sqlx::query("INSERT INTO runs (job_id, node, attempt) VALUES (?1, ?2, ?3)")
            .bind(job.id)
            .bind(&node)
            .bind(job.attempt)
            .execute(&*pool)
            .await
            .map_err(|e| format!("the host's write: {e}"))?;
        tokio::time::sleep(Duration::from_millis(self.ms)).await;
        if job.id % 10 == 0 && job.attempt == 1 {
            return Err("first attempt fails".into());
        }
        Complete::default().into()
    }
}

/// An in-memory database (as in a host's tests) is one database across the pool's connections:
/// jobs inserted on one are claimed, run and completed on others.
#[tokio::test(flavor = "multi_thread")]
async fn an_in_memory_database_runs_jobs() {
    let sqlite = Sqlite::connect("sqlite::memory:").await.unwrap();
    sqlite.migrate().await.unwrap();
    sqlx::query("CREATE TABLE runs (job_id INTEGER, node TEXT, attempt INTEGER)")
        .execute(sqlite.pool())
        .await
        .unwrap();
    let engine = Engine::builder("memory")
        .with_state(std::sync::Arc::new(sqlite.pool().clone()))
        .with_queue(Queue::builder("default").concurrency(5))
        .start(sqlite.clone());
    for _ in 0..20 {
        engine.insert(Work { ms: 5 }).await.unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(30);
    let left = loop {
        let left: i64 =
            sqlx::query_scalar("SELECT count(*) FROM ishikari_jobs WHERE state <> 'completed'")
                .fetch_one(sqlite.pool())
                .await
                .unwrap();
        if left == 0 || Instant::now() > deadline {
            break left;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    engine.shutdown(Duration::from_secs(1)).await;
    assert_eq!(left, 0);
}

/// Not a test of its own (so ignored): the engine `processes_share_a_file` starts in each
/// process it spawns (this binary, run again with `ISHIKARI_TEST_NODE` set). Exits when it's
/// killed or its parent goes (its stdin closes), or after three minutes.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "run by processes_share_a_file"]
async fn process() {
    let (Ok(node), Ok(url)) = (
        std::env::var("ISHIKARI_TEST_NODE"),
        std::env::var("ISHIKARI_TEST_SQLITE"),
    ) else {
        return;
    };
    std::thread::spawn(|| {
        let _ = std::io::copy(&mut std::io::stdin(), &mut std::io::sink());
        std::process::exit(0);
    });
    let sqlite = Sqlite::connect(&url).await.unwrap();
    let engine = Engine::builder("processes")
        .node_name(node)
        .with_state(std::sync::Arc::new(sqlite.pool().clone()))
        .heartbeat_interval(Duration::from_millis(200))
        .node_timeout(Duration::from_secs(5))
        .rescue_interval(Duration::from_millis(500))
        .stager_interval(Duration::from_millis(50))
        .with_queue(Queue::builder("default").concurrency(10))
        .start(sqlite);
    tokio::time::sleep(Duration::from_secs(180)).await;
    engine.shutdown(Duration::from_secs(1)).await;
}

/// Processes spawned by a test, killed when it ends, however it ends.
struct Processes(Vec<(String, Child)>);

impl Processes {
    fn spawn(&mut self, node: &str, url: &str) {
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "process", "--ignored", "--test-threads=1"])
            .env("ISHIKARI_TEST_NODE", node)
            .env("ISHIKARI_TEST_SQLITE", url)
            // Held open while the child runs: it exits when this process goes, however it goes.
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        self.0.push((node.to_string(), child));
    }

    /// SIGKILL the first, mid-run: no shutdown, no give-back.
    fn kill_first(&mut self) -> String {
        let (node, mut child) = self.0.remove(0);
        child.kill().unwrap();
        child.wait().unwrap();
        node
    }
}

impl Drop for Processes {
    fn drop(&mut self) {
        for (_, child) in &mut self.0 {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// The module's promise: processes on one machine can share the file. Four engines in four
/// processes, jobs inserted from a fifth while they run, one SIGKILLed part way. Every job
/// completes, no claim runs twice, nothing fails on a locked database, and only the killed
/// process's jobs are rescued.
#[tokio::test(flavor = "multi_thread")]
async fn processes_share_a_file() {
    if std::env::var("ISHIKARI_TEST_NODE").is_ok() {
        return;
    }
    const JOBS: i64 = 2000;
    let file = File::new();
    let sqlite = Sqlite::connect(file.url()).await.unwrap();
    sqlite.migrate().await.unwrap();
    sqlx::query("CREATE TABLE runs (job_id INTEGER, node TEXT, attempt INTEGER)")
        .execute(sqlite.pool())
        .await
        .unwrap();

    let mut processes = Processes(vec![]);
    for i in 0..4 {
        processes.spawn(&format!("node-{i}"), file.url());
    }
    let inserter = Engine::builder("processes")
        .listen(false)
        .start(sqlite.clone());
    let mut killed = None;
    for i in 0..JOBS {
        inserter
            .insert(Work {
                ms: (i % 20) as u64,
            })
            .await
            .expect("insert");
        if i == JOBS / 2 {
            killed = Some(processes.kill_first());
            processes.spawn("node-4", file.url());
        }
    }
    let killed = killed.unwrap();

    let deadline = Instant::now() + Duration::from_secs(60);
    let left = loop {
        let left: i64 =
            sqlx::query_scalar("SELECT count(*) FROM ishikari_jobs WHERE state <> 'completed'")
                .fetch_one(sqlite.pool())
                .await
                .unwrap();
        if left == 0 || Instant::now() > deadline {
            break left;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    drop(processes);
    inserter.shutdown(Duration::from_secs(1)).await;
    assert_eq!(left, 0, "jobs not completed within a minute");

    let twice: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM (SELECT 1 FROM runs GROUP BY job_id, attempt HAVING count(*) > 1)",
    )
    .fetch_one(sqlite.pool())
    .await
    .unwrap();
    assert_eq!(twice, 0, "a claim ran twice");

    // Each error is a planned first-attempt failure, or a rescue from the killed process.
    let errors: Vec<String> = sqlx::query_scalar(
        "SELECT DISTINCT json_extract(e.value, '$.error') FROM ishikari_jobs, json_each(errors) e",
    )
    .fetch_all(sqlite.pool())
    .await
    .unwrap();
    let expected = [
        "first attempt fails".to_string(),
        format!("rescued: node {killed} stopped heartbeating"),
    ];
    let unexpected: Vec<_> = errors.iter().filter(|e| !expected.contains(e)).collect();
    assert!(unexpected.is_empty(), "unexpected errors: {unexpected:?}");
}
