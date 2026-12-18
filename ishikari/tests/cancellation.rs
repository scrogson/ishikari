//! A running job's cancellation token: cancelled when its job is cancelled or moved on, when it
//! times out, and when its engine shuts down.

mod common;

use common::{eventually, TestDb};
use ishikari::prelude::*;
use ishikari::{Engine, Postgres, Queue, Shutdown};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// Why each job's run was told to stop, by the job's name: tests run side by side, each in a
/// schema of its own, so their job ids repeat.
static SEEN: Mutex<Option<HashMap<String, CancelReason>>> = Mutex::new(None);

fn seen(name: &str) -> Option<CancelReason> {
    SEEN.lock().unwrap().as_ref()?.get(name).copied()
}

fn see(id: String, reason: Option<CancelReason>) {
    let reason = reason.expect("a cancelled run has a reason");
    SEEN.lock()
        .unwrap()
        .get_or_insert_with(HashMap::new)
        .insert(id, reason);
}

/// Waits to be told to stop, then completes, fails or cancels itself (`then`).
#[ishikari::job]
struct Watches {
    name: String,
    then: Then,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
enum Then {
    Complete,
    Fail,
    Cancel,
}

fn watches(name: &str, then: Then) -> Watches {
    Watches {
        name: name.into(),
        then,
    }
}

#[ishikari::worker]
impl Worker for Watches {
    async fn perform(&self, ctx: Context) -> PerformResult {
        tokio::select! {
            _ = ctx.cancelled() => {}
            _ = tokio::time::sleep(Duration::from_secs(30)) => panic!("never told to stop"),
        }
        assert!(ctx.is_cancelled());
        see(self.name.clone(), ctx.cancel_reason());
        match self.then {
            Then::Complete => Complete::default().into(),
            Then::Fail => Err("stopped".into()),
            Then::Cancel => Cancel::default().message("not wanted").into(),
        }
    }
}

/// Hangs past its timeout, leaving behind tasks that watch its token.
#[ishikari::job]
struct Hangs {
    name: String,
}

#[ishikari::worker(max_attempts = 1, timeout = "200ms")]
impl Worker for Hangs {
    async fn perform(&self, ctx: Context) -> PerformResult {
        // A task it starts with a child of its token, and one that keeps its context.
        let (name, token) = (self.name.clone(), ctx.cancellation_token().child_token());
        let child = tokio::spawn(async move { token.cancelled().await });
        let ctx = std::sync::Arc::new(ctx);
        tokio::spawn(async move {
            child.await.unwrap();
            ctx.cancelled().await;
            see(name, ctx.cancel_reason());
        });
        tokio::time::sleep(Duration::from_secs(60)).await;
        Complete::default().into()
    }
}

fn engine(db: &TestDb) -> Engine {
    Engine::builder("test")
        .node_name("cancelling")
        .stager_interval(Duration::from_millis(20))
        .with_queue(Queue::builder("default").interval(Duration::from_millis(20)))
        .start(Postgres::new(db.pool.clone()))
}

async fn started(db: &TestDb, id: i64) {
    eventually("the job starts", Duration::from_secs(5), || async {
        db.state(id).await == "executing"
    })
    .await;
}

async fn state_and_attempt(db: &TestDb, id: i64) -> (String, i32) {
    sqlx::query_as("SELECT state::text, attempt FROM ishikari_jobs WHERE id = $1")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap()
}

#[tokio::test]
async fn cancelling_a_running_job_tells_its_worker() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let job = ishikari::insert(watches("cancelled", Then::Complete), &db.pool)
        .await
        .unwrap();
    let engine = engine(&db);
    started(&db, job.id).await;

    assert!(engine
        .cancel_job(job.id, Some("no longer needed"))
        .await
        .unwrap());
    eventually("the worker is told", Duration::from_secs(5), || async {
        seen("cancelled").is_some()
    })
    .await;
    assert_eq!(seen("cancelled"), Some(CancelReason::Cancelled));
    // Its result (completed) was dropped: the job stays cancelled.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(db.state(job.id).await, "cancelled");

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

#[tokio::test]
async fn a_job_moved_on_without_its_run_tells_its_worker() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let job = ishikari::insert(watches("lost", Then::Complete), &db.pool)
        .await
        .unwrap();
    let engine = engine(&db);
    started(&db, job.id).await;

    // As a rescue and a new claim elsewhere would leave it: executing, under another claim.
    sqlx::query("UPDATE ishikari_jobs SET claims = claims + 1 WHERE id = $1")
        .bind(job.id)
        .execute(&db.pool)
        .await
        .unwrap();
    eventually("the worker is told", Duration::from_secs(5), || async {
        seen("lost").is_some()
    })
    .await;
    assert_eq!(seen("lost"), Some(CancelReason::Lost));

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

#[tokio::test]
async fn a_timeout_cancels_the_token() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let job = ishikari::insert(
        Hangs {
            name: "hangs".into(),
        },
        &db.pool,
    )
    .await
    .unwrap();
    let engine = engine(&db);

    eventually("the job is discarded", Duration::from_secs(5), || async {
        db.state(job.id).await == "discarded"
    })
    .await;
    eventually("its task is told", Duration::from_secs(5), || async {
        seen("hangs").is_some()
    })
    .await;
    assert_eq!(seen("hangs"), Some(CancelReason::Timeout));

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

#[tokio::test]
async fn shutdown_tells_running_jobs_and_gives_back_those_that_stop() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let stops = ishikari::insert(watches("stops", Then::Fail), &db.pool)
        .await
        .unwrap();
    let cancels = ishikari::insert(watches("cancels", Then::Cancel), &db.pool)
        .await
        .unwrap();
    let finishes = ishikari::insert(watches("finishes", Then::Complete), &db.pool)
        .await
        .unwrap();
    let engine = engine(&db);
    started(&db, stops.id).await;
    started(&db, finishes.id).await;
    started(&db, cancels.id).await;

    let start = Instant::now();
    let report = engine.shutdown(Duration::from_secs(10)).await;
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "the jobs stopped when told, well within the grace"
    );
    assert_eq!(
        report,
        Shutdown {
            finished: 3,
            returned: 0
        }
    );
    assert_eq!(seen("stops"), Some(CancelReason::Shutdown));
    assert_eq!(seen("finishes"), Some(CancelReason::Shutdown));
    assert_eq!(
        state_and_attempt(&db, stops.id).await,
        ("available".to_string(), 0),
        "the job that failed when told to stop is back, its attempt refunded"
    );
    assert_eq!(
        state_and_attempt(&db, finishes.id).await,
        ("completed".to_string(), 1),
        "the job that completed when told to stop is recorded"
    );
    assert_eq!(
        state_and_attempt(&db, cancels.id).await,
        ("cancelled".to_string(), 1),
        "the job that cancelled itself when told to stop is recorded"
    );

    db.finish().await;
}
