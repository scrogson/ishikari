//! Workers of the `ishikari:jobs/worker` world (WASI 0.3), run by `jobs::WorkerHost` without a
//! database: `tests/fixtures/fanout.wasm`, built from `tests/fixtures/fanout`.

use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use ishikari::secrets::{BoundSecret, Secret};
use ishikari::{Job, JobState};
use ishikari_wasm::jobs::{Enqueued, Outcome, Performed, WorkerGrants, WorkerHost};
use serde_json::{json, Value};

const FANOUT: &[u8] = include_bytes!("fixtures/fanout.wasm");

fn job(args: Value) -> Job {
    Job {
        id: 42,
        state: JobState::Executing,
        queue: "emails".into(),
        worker: "module:fanout".into(),
        args,
        errors: Vec::new(),
        attempt: 1,
        max_attempts: 20,
        priority: 0,
        tags: Vec::new(),
        meta: None,
        attempted_by: None,
        inserted_at: Utc::now(),
        scheduled_at: Utc::now(),
        attempted_at: Some(Utc::now()),
        completed_at: None,
        discarded_at: None,
        cancelled_at: None,
        workflow_id: None,
        claims: 1,
    }
}

fn grants() -> WorkerGrants {
    WorkerGrants {
        allowed_workers: vec!["module:send-email".into()],
        max_inserts: 10,
        timeout: Duration::from_secs(5),
        ..WorkerGrants::default()
    }
}

async fn perform(args: Value, grants: WorkerGrants) -> Performed {
    let host = WorkerHost::shared();
    let worker = host.load(FANOUT).expect("load the worker");
    host.perform(
        &worker,
        &job(args),
        &grants,
        HashMap::new(),
        Arc::new(AtomicBool::new(false)),
    )
    .await
}

#[tokio::test]
async fn a_worker_completes_and_enqueues_follow_ups() {
    let performed = perform(json!({ "op": "fanout", "items": ["a@x", "b@x"] }), grants()).await;
    assert_eq!(
        performed.result,
        Ok(Outcome::Complete(Some("fanned out 2".into())))
    );
    assert!(performed.status().is_ok());
    let sent: Vec<_> = performed
        .enqueued
        .iter()
        .map(|enqueued| match enqueued {
            Enqueued::Job(job) => {
                assert_eq!(job.worker, "module:send-email");
                assert_eq!(job.queue.as_deref(), Some("emails"));
                assert_eq!(job.max_attempts, Some(5));
                assert_eq!(job.tags, vec!["fanout".to_string()]);
                job.args["to"].clone()
            }
            other => panic!("not a job: {other:?}"),
        })
        .collect();
    assert_eq!(sent, vec![json!("a@x"), json!("b@x")]);
    assert_eq!(performed.logs, vec!["[info] job 42 enqueued 2".to_string()]);
}

#[tokio::test]
async fn a_worker_cancels_and_snoozes() {
    let cancelled = perform(json!({ "op": "fanout", "items": [] }), grants()).await;
    assert_eq!(
        cancelled.result,
        Ok(Outcome::Cancel(Some("nothing to send".into())))
    );
    let snoozed = perform(json!({ "op": "snooze" }), grants()).await;
    assert_eq!(snoozed.result, Ok(Outcome::Snooze(30)));
}

#[tokio::test]
async fn a_failed_run_enqueues_nothing() {
    let performed = perform(json!({ "op": "fail" }), grants()).await;
    assert_eq!(performed.result, Err("asked to fail".into()));
    assert!(performed.status().is_err());
    assert!(performed.enqueued.is_empty());
}

#[tokio::test]
async fn a_worker_enqueues_only_what_it_was_granted() {
    let denied = perform(
        json!({ "op": "fanout", "items": ["a@x"] }),
        WorkerGrants {
            allowed_workers: Vec::new(),
            ..grants()
        },
    )
    .await;
    assert_eq!(
        denied.result,
        Err("denied: not granted the worker module:send-email".into())
    );

    let too_many = perform(
        json!({ "op": "fanout", "items": ["a@x", "b@x", "c@x"] }),
        WorkerGrants {
            max_inserts: 2,
            ..grants()
        },
    )
    .await;
    assert_eq!(too_many.result, Err("too many inserts".into()));
    assert!(too_many.enqueued.is_empty());
}

#[tokio::test]
async fn a_worker_starts_a_pipeline() {
    let performed = perform(json!({ "op": "pipeline" }), grants()).await;
    assert_eq!(performed.result, Ok(Outcome::Complete(None)));
    match performed.enqueued.as_slice() {
        [Enqueued::Pipeline { name, steps, .. }] => {
            assert_eq!(name, "emails");
            assert_eq!(steps.len(), 2);
        }
        other => panic!("not one pipeline: {other:?}"),
    }
}

#[tokio::test]
async fn a_worker_sees_its_job_and_secret_placeholders() {
    let host = WorkerHost::shared();
    let worker = host.load(FANOUT).unwrap();
    let secrets = HashMap::from([(
        "TOKEN".to_string(),
        BoundSecret {
            value: Secret::new("s3cret"),
            hosts: vec!["api.example.com".into()],
        },
    )]);
    let performed = host
        .perform(
            &worker,
            &job(json!({ "op": "info" })),
            &WorkerGrants {
                secrets: vec!["TOKEN".into()],
                ..grants()
            },
            secrets,
            Arc::new(AtomicBool::new(false)),
        )
        .await;
    let Ok(Outcome::Complete(Some(info))) = performed.result else {
        panic!("{:?}", performed.result);
    };
    let info: Value = serde_json::from_str(&info).unwrap();
    assert_eq!(
        info,
        json!({
            "id": 42,
            "attempt": 1,
            "queue": "emails",
            "has_time": true,
            "stopping": false,
            "secret": "{{secret:TOKEN}}",
        })
    );
}

#[tokio::test]
async fn a_worker_is_stopped_at_its_timeout() {
    let performed = perform(
        json!({ "op": "spin" }),
        WorkerGrants {
            timeout: Duration::from_millis(200),
            ..grants()
        },
    )
    .await;
    let error = performed.result.unwrap_err();
    assert!(error.contains("timeout"), "{error}");
}

#[test]
fn a_node_module_is_not_a_worker() {
    let testkit = include_bytes!("fixtures/testkit-v1.wasm");
    let error = WorkerHost::shared().load(testkit).err().unwrap();
    assert!(
        error.contains("not an ishikari:jobs/worker component"),
        "{error}"
    );
}
