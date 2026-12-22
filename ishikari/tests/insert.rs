//! Insert options, inserts inside a transaction, batches and unique jobs.

mod common;

use common::TestDb;
use ishikari::prelude::*;
use ishikari::{Engine, InsertOpts, Postgres, Unique};

#[ishikari::job]
struct Sync {
    town: i64,
    page: i64,
}

#[ishikari::worker]
impl Worker for Sync {
    async fn perform(&self, _ctx: Context) -> PerformResult {
        Complete::default().into()
    }
}

#[tokio::test]
async fn a_job_inserted_in_a_rolled_back_transaction_never_exists() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let mut tx = db.pool.begin().await.unwrap();
    let job = ishikari::insert(Sync { town: 1, page: 1 }, &mut *tx)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM ishikari_jobs WHERE id = $1")
        .bind(job.id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(count, 0);

    db.finish().await;
}

#[tokio::test]
async fn a_batch_skips_unique_duplicates() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let opts = InsertOpts::new()
        .queue("bulk")
        .unique(Unique::new().args(["town"]));
    ishikari::insert_with(Sync { town: 2, page: 1 }, opts.clone(), &db.pool)
        .await
        .unwrap();
    let jobs = (1..=3).map(|town| Sync { town, page: 1 });
    let inserted = ishikari::insert_all(jobs, opts, &db.pool).await.unwrap();
    let towns: Vec<i64> = inserted
        .iter()
        .map(|j| j.args["town"].as_i64().unwrap())
        .collect();
    assert_eq!(towns, vec![1, 3], "town 2 was already queued");
    assert!(inserted.iter().all(|j| j.queue == "bulk"));

    db.finish().await;
}

#[tokio::test]
async fn an_engine_inserts_into_its_schema() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let pool = db.plain_pool().await;
    let engine = Engine::builder("test")
        .schema(db.schema.clone())
        .start(Postgres::new(pool.clone()));
    let inserted = engine
        .insert_with(
            Sync { town: 1, page: 1 },
            InsertOpts::new().unique(Unique::new()),
        )
        .await
        .unwrap();
    let again = engine
        .insert_with(
            Sync { town: 1, page: 1 },
            InsertOpts::new().unique(Unique::new()),
        )
        .await
        .unwrap();
    assert_eq!(again.job().id, inserted.job().id);
    assert!(again.is_duplicate());

    pool.close().await;
    db.finish().await;
}
