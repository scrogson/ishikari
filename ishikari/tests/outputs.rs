//! Job outputs: what a run completes with, kept with its job and read back.

mod common;

use common::{eventually, TestDb};
use ishikari::prelude::*;
use ishikari::{Engine, Postgres, Queue};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Duration;

#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct Report {
    rows: u64,
    file: String,
}

#[ishikari::job]
struct Exports {
    rows: u64,
}

#[ishikari::worker]
impl Worker for Exports {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        let report = Report {
            rows: self.rows,
            file: format!("export-{}.csv", self.rows),
        };
        Complete::default()
            .message("exported")
            .output(&report)
            .into()
    }
}

#[ishikari::job]
struct Quiet;

#[ishikari::worker]
impl Worker for Quiet {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        Complete::default().into()
    }
}

/// Returns an output JSON can't hold: a map keyed by tuples.
#[ishikari::job]
struct Unserializable;

#[ishikari::worker(max_attempts = 1)]
impl Worker for Unserializable {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        let output: HashMap<(i32, i32), i32> = HashMap::from([((1, 2), 3)]);
        Complete::default().output(&output).into()
    }
}

fn engine(db: &TestDb) -> Engine {
    Engine::builder("test")
        .node_name("outputs")
        .stager_interval(Duration::from_millis(20))
        .with_queue(Queue::builder("default").interval(Duration::from_millis(20)))
        .start(Postgres::new(db.pool.clone()))
}

async fn finished(db: &TestDb, id: i64, state: &str) {
    eventually(
        &format!("the job is {state}"),
        Duration::from_secs(5),
        || async { db.state(id).await == state },
    )
    .await;
}

#[tokio::test]
async fn a_completed_job_keeps_its_output() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let job = ishikari::insert(Exports { rows: 42 }, &db.pool)
        .await
        .unwrap();
    // None before it runs: read before an engine starts, which could complete it at once.
    assert_eq!(job.output, None);
    let storage = Postgres::new(db.pool.clone());
    assert_eq!(storage.job_output::<Report>(job.id).await.unwrap(), None);
    let engine = engine(&db);

    finished(&db, job.id, "completed").await;
    let expected = Report {
        rows: 42,
        file: "export-42.csv".into(),
    };
    assert_eq!(
        engine.job_output::<Report>(job.id).await.unwrap(),
        Some(expected)
    );
    let read = engine.job(job.id).await.unwrap().expect("the job");
    assert_eq!(
        read.output,
        Some(serde_json::json!({ "rows": 42, "file": "export-42.csv" }))
    );
    assert_eq!(read.output_as::<Report>().unwrap().unwrap().rows, 42);

    // An output read as a type it doesn't fit is a decode error.
    let wrong = engine.job_output::<Vec<String>>(job.id).await;
    assert!(matches!(wrong, Err(sqlx::Error::Decode(_))), "{wrong:?}");

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

#[tokio::test]
async fn a_job_without_an_output_has_none() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let job = ishikari::insert(Quiet, &db.pool).await.unwrap();
    let engine = engine(&db);

    finished(&db, job.id, "completed").await;
    assert_eq!(
        engine
            .job_output::<serde_json::Value>(job.id)
            .await
            .unwrap(),
        None
    );
    assert_eq!(engine.job(job.id).await.unwrap().unwrap().output, None);
    // Tags another producer left NULL read as none.
    sqlx::query("UPDATE ishikari_jobs SET tags = NULL WHERE id = $1")
        .bind(job.id)
        .execute(&db.pool)
        .await
        .unwrap();
    assert!(engine.job(job.id).await.unwrap().unwrap().tags.is_empty());
    // A job that isn't there has none either.
    assert!(engine.job(job.id + 1000).await.unwrap().is_none());
    assert_eq!(
        engine
            .job_output::<serde_json::Value>(job.id + 1000)
            .await
            .unwrap(),
        None
    );

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

#[tokio::test]
async fn an_output_that_cant_be_serialized_fails_the_attempt() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let job = ishikari::insert(Unserializable, &db.pool).await.unwrap();
    let engine = engine(&db);

    finished(&db, job.id, "discarded").await;
    let read = engine.job(job.id).await.unwrap().unwrap();
    assert_eq!(read.output, None);
    let error = read.errors[0]["error"].as_str().unwrap();
    assert!(
        error.starts_with("its output couldn't be serialized: "),
        "{error}"
    );

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}
