//! A paused queue's jobs wait, on every node, until the queue is resumed.

mod common;

use common::{eventually, TestDb};
use ishikari::prelude::*;
use ishikari::{Engine, InsertOpts, Postgres, Queue};
use std::time::Duration;

#[ishikari::job]
struct Noop;

#[ishikari::worker]
impl Worker for Noop {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        Complete::default().into()
    }
}

#[ishikari::job]
struct Nap;

#[ishikari::worker]
impl Worker for Nap {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        tokio::time::sleep(Duration::from_millis(300)).await;
        Complete::default().into()
    }
}

async fn insert_into(db: &TestDb, queue: &str) -> i64 {
    let opts = InsertOpts::new().queue(queue);
    ishikari::insert_with(Noop, opts, &db.pool)
        .await
        .unwrap()
        .job()
        .id
}

/// An engine on `pool` running `queues`, polling every `interval`.
fn engine(pool: sqlx::PgPool, queues: &[&str], interval: Duration) -> Engine {
    let mut builder = Engine::builder("test");
    for queue in queues {
        builder = builder.with_queue(Queue::builder(queue).interval(interval));
    }
    builder.start(Postgres::new(pool))
}

#[tokio::test]
async fn pausing_and_resuming_say_whether_they_changed_anything() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let storage = Postgres::new(db.pool.clone());

    assert!(!storage.is_queue_paused("mail").await.unwrap());
    assert!(!storage.resume_queue("mail").await.unwrap(), "not paused");
    assert!(storage.pause_queue("mail").await.unwrap());
    assert!(
        !storage.pause_queue("mail").await.unwrap(),
        "already paused"
    );
    assert!(storage.pause_queue("billing").await.unwrap());
    assert!(storage.is_queue_paused("mail").await.unwrap());

    let paused = storage.paused_queues().await.unwrap();
    let names: Vec<&str> = paused.iter().map(|p| p.queue.as_str()).collect();
    assert_eq!(names, ["billing", "mail"]);

    assert!(storage.resume_queue("mail").await.unwrap());
    assert!(
        !storage.resume_queue("mail").await.unwrap(),
        "already resumed"
    );
    assert!(!storage.is_queue_paused("mail").await.unwrap());
    let paused = storage.paused_queues().await.unwrap();
    assert_eq!(paused.len(), 1);
    assert_eq!(paused[0].queue, "billing");

    // Paused again, it's paused from then.
    assert!(storage.pause_queue("mail").await.unwrap());
    assert!(storage.is_queue_paused("mail").await.unwrap());

    db.finish().await;
}

#[tokio::test]
async fn jobs_running_when_a_queue_is_paused_finish() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let engine = engine(db.pool.clone(), &["default"], Duration::from_millis(20));
    let running = ishikari::insert(Nap, &db.pool).await.unwrap().id;
    eventually("the job starts", Duration::from_secs(5), || async {
        db.state(running).await == "executing"
    })
    .await;

    engine.pause_queue("default").await.unwrap();
    let waiting = insert_into(&db, "default").await;
    eventually(
        "the running job finishes",
        Duration::from_secs(5),
        || async { db.state(running).await == "completed" },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(db.state(waiting).await, "available");

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}
