//! The workflow-definition execution records match the schema they are stored in, and the
//! host's node types run definitions' nodes.

mod common;

use chrono::{DateTime, Utc};
use common::TestDb;
use ishikari::execution::{
    ExecutionStorage, ModuleError, ModuleHandler, ModuleUpload, ModuleVersion, NodeContext,
    NodeData, NodeError, NodeHandler, NodeJob, NodeJobs, NodeModule, NodeModules, NodeRunner,
    NodeSpec, NodeTypes, SchemaField, TestRun,
};
use ishikari::prelude::*;
use ishikari::secrets::MemorySecrets;
use ishikari::workflows::{Dag, Workflow};
use ishikari::{Engine, Postgres, Queue};
use serde_json::{json, Value};
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[tokio::test]
async fn node_executions_go_through_every_status() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let definition: i64 = sqlx::query_scalar(
        "INSERT INTO ishikari_workflow_definitions (name, nodes) VALUES ('etl', '[]') RETURNING id",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let workflow = Workflow::create(&db.pool, "etl", json!({}), None)
        .await
        .unwrap();
    let storage = ExecutionStorage::new(db.pool.clone());
    let execution = uuid::Uuid::new_v4();
    let run = storage
        .create_workflow_run(
            execution,
            definition,
            "etl",
            1,
            workflow.id,
            &json!({"day": 1}),
        )
        .await
        .unwrap();

    for node in ["extract", "transform", "load"] {
        storage
            .create_node_execution(run, node, "job", &json!({}))
            .await
            .unwrap();
    }
    storage.start_node_execution(run, "extract").await.unwrap();
    storage
        .complete_node_execution(run, "extract", &json!({"rows": 3}), 12)
        .await
        .unwrap();
    storage
        .start_node_execution(run, "transform")
        .await
        .unwrap();
    storage
        .fail_node_execution(run, "transform", "bad row", 5)
        .await
        .unwrap();
    assert_eq!(
        storage
            .increment_node_retry(run, "transform")
            .await
            .unwrap(),
        1
    );
    storage
        .skip_node_execution(run, "load", "upstream failed")
        .await
        .unwrap();

    let nodes = storage.get_node_executions(run).await.unwrap();
    let by: std::collections::HashMap<_, _> = nodes
        .iter()
        .map(|n| {
            (
                n.node_id.as_str(),
                (n.status.as_str(), n.retry_count, n.skip_reason.clone()),
            )
        })
        .collect();
    assert_eq!(by["extract"], ("completed", 0, None));
    assert_eq!(by["transform"], ("pending", 1, None));
    assert_eq!(by["load"], ("skipped", 0, Some("upstream failed".into())));
    assert_eq!(
        storage.get_node_output(run, "extract").await.unwrap(),
        Some(json!({"rows": 3}))
    );

    storage
        .complete_workflow_run(run, &json!({"ok": true}))
        .await
        .unwrap();
    let found = storage
        .get_workflow_run_by_execution_id(execution)
        .await
        .unwrap()
        .expect("the run");
    assert_eq!(found.id, run);

    db.finish().await;
}

/// A run is cancelled while it runs, and then keeps it; a finished run isn't cancelled.
#[tokio::test]
async fn a_run_is_cancelled_only_while_it_runs() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let definition: i64 = sqlx::query_scalar(
        "INSERT INTO ishikari_workflow_definitions (name, nodes) VALUES ('etl', '[]') RETURNING id",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let storage = ExecutionStorage::new(db.pool.clone());
    let mut runs = Vec::new();
    for _ in 0..2 {
        let workflow = Workflow::create(&db.pool, "etl", json!({}), None)
            .await
            .unwrap();
        let run = storage
            .create_workflow_run(
                uuid::Uuid::new_v4(),
                definition,
                "etl",
                1,
                workflow.id,
                &json!({}),
            )
            .await
            .unwrap();
        runs.push(run);
    }
    let status = |run: i64| {
        let pool = db.pool.clone();
        async move {
            sqlx::query_scalar::<_, String>(
                "SELECT status FROM ishikari_workflow_runs WHERE id = $1",
            )
            .bind(run)
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };

    storage.cancel_workflow_run(runs[0]).await.unwrap();
    assert_eq!(status(runs[0]).await, "cancelled");
    storage
        .complete_workflow_run(runs[0], &json!({}))
        .await
        .unwrap();
    storage.fail_workflow_run(runs[0], "late").await.unwrap();
    assert_eq!(status(runs[0]).await, "cancelled", "and stays so");

    storage
        .complete_workflow_run(runs[1], &json!({}))
        .await
        .unwrap();
    storage.cancel_workflow_run(runs[1]).await.unwrap();
    assert_eq!(status(runs[1]).await, "completed");

    db.finish().await;
}

/// Records the nodes it runs, completing them.
struct Recorder(tokio::sync::mpsc::UnboundedSender<(i64, String, String)>);

#[async_trait::async_trait]
impl NodeRunner for Recorder {
    async fn run(&self, job: &NodeJob, _ctx: Context) -> PerformResult {
        self.0
            .send((
                job.workflow_run_id,
                job.node_id.clone(),
                job.node_type.clone(),
            ))
            .unwrap();
        Complete::default().into()
    }
}

/// A definition's nodes, as the steps of a Dag, run through the host's runner in the
/// `workflows` queue, each after its upstreams.
#[tokio::test]
async fn node_jobs_run_through_the_engines_runner() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let node = |id: &str, node_type: &str| NodeJob {
        workflow_run_id: 7,
        node_id: id.into(),
        node_type: node_type.into(),
        raw_inputs: Default::default(),
        condition: None,
        max_attempts: 1,
        timeout_seconds: None,
    };
    let workflow = Dag::new("greet")
        .add("hello", node("hello", "echo"))
        .add_after("shout", node("shout", "uppercase"), ["hello"])
        .run(&db.pool)
        .await
        .unwrap();

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let engine = Engine::builder("test")
        .stager_interval(Duration::from_millis(20))
        .with_state(Arc::new(NodeJobs::new(Recorder(tx))))
        .with_queue(Queue::builder(NodeJob::QUEUE).interval(Duration::from_millis(20)))
        .start(Postgres::new(db.pool.clone()));

    let ran = tokio::time::timeout(Duration::from_secs(10), async {
        vec![rx.recv().await.unwrap(), rx.recv().await.unwrap()]
    })
    .await
    .expect("both nodes run");
    assert_eq!(
        ran,
        [
            (7, "hello".into(), "echo".into()),
            (7, "shout".into(), "uppercase".into())
        ]
    );
    common::eventually(
        "the workflow completes",
        Duration::from_secs(10),
        || async {
            Workflow::get(&db.pool, workflow.id, None)
                .await
                .unwrap()
                .is_some_and(|w| w.state == ishikari::WorkflowState::Completed)
        },
    )
    .await;

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

/// Upper-cases its `text` into `result`, reporting the inputs it was given.
struct Shout(tokio::sync::mpsc::UnboundedSender<(String, HashMap<String, Value>)>);

#[async_trait::async_trait]
impl NodeHandler for Shout {
    async fn execute(&self, ctx: &NodeContext, _pool: &PgPool) -> Result<NodeData, NodeError> {
        self.0
            .send((ctx.node_id.clone(), ctx.inputs.clone()))
            .unwrap();
        let text = ctx.get_input_str("text").unwrap_or_default();
        Ok(NodeData::json(json!({ "result": text.to_uppercase() })))
    }
}

/// Outputs its value.
struct Fixed(Value);

#[async_trait::async_trait]
impl NodeHandler for Fixed {
    async fn execute(&self, _ctx: &NodeContext, _pool: &PgPool) -> Result<NodeData, NodeError> {
        Ok(NodeData::json(self.0.clone()))
    }
}

/// Always fails.
struct Fails;

#[async_trait::async_trait]
impl NodeHandler for Fails {
    async fn execute(&self, _ctx: &NodeContext, _pool: &PgPool) -> Result<NodeData, NodeError> {
        Err(NodeError::ExecutionFailed("boom".into()))
    }
}

fn shout() -> NodeSpec {
    NodeSpec::new("shout")
        .category("transform")
        .input("text", SchemaField::string().required())
        .output("result", SchemaField::string())
}

/// `table`, in `schema` when there is one.
fn table(schema: Option<&str>, table: &str) -> String {
    match schema {
        Some(schema) => format!("{schema}.{table}"),
        None => table.to_string(),
    }
}

/// Never finishes.
struct Hangs;

#[async_trait::async_trait]
impl NodeHandler for Hangs {
    async fn execute(&self, _ctx: &NodeContext, _pool: &PgPool) -> Result<NodeData, NodeError> {
        std::future::pending().await
    }
}

/// Start a run of `definition` (its `inputs`, `nodes` and `outputs`) as the admin's Run does:
/// the run's row, and a Dag with a `NodeJob` step per node of one attempt each, inserted in
/// `order` (each node after its upstreams). Returns the run's id.
async fn start_run(
    pool: &PgPool,
    schema: Option<&str>,
    definition: Value,
    order: &[&str],
    inputs: Value,
) -> i64 {
    let definition_id: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {} (name, input_schema, nodes, output_schema) VALUES ('test', $1, $2, $3) \
         RETURNING id",
        table(schema, "ishikari_workflow_definitions")
    )))
    .bind(definition.get("inputs").cloned().unwrap_or(json!({})))
    .bind(&definition["nodes"])
    .bind(definition.get("outputs").cloned().unwrap_or(json!({})))
    .fetch_one(pool)
    .await
    .unwrap();

    let runs = table(schema, "ishikari_workflow_runs");
    let mut tx = pool.begin().await.unwrap();
    let run: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT nextval(pg_get_serial_sequence('{runs}', 'id'))"
    )))
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    let mut dag = Dag::new("test");
    if let Some(schema) = schema {
        dag = dag.schema(schema);
    }
    for id in order {
        let node = &definition["nodes"][id];
        let job = NodeJob {
            workflow_run_id: run,
            node_id: id.to_string(),
            node_type: node["type"].as_str().unwrap().into(),
            raw_inputs: serde_json::from_value(node.get("inputs").cloned().unwrap_or(json!({})))
                .unwrap(),
            condition: node.get("when").and_then(Value::as_str).map(Into::into),
            max_attempts: 1,
            timeout_seconds: node
                .get("timeout_seconds")
                .and_then(Value::as_u64)
                .map(|s| s as u32),
        };
        let upstreams: Vec<String> =
            serde_json::from_value(node.get("depends_on").cloned().unwrap_or(json!([]))).unwrap();
        dag = dag.add_after(*id, job, upstreams);
    }
    let workflow = dag.run(&mut *tx).await.unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO {runs} (id, definition_id, definition_name, definition_version, workflow_id, \
         inputs) VALUES ($1, $2, 'test', 1, $3, $4)"
    )))
    .bind(run)
    .bind(definition_id)
    .bind(workflow.id)
    .bind(inputs)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    run
}

fn start_engine(storage: Postgres, types: NodeTypes) -> Engine {
    Engine::builder("test")
        .stager_interval(Duration::from_millis(20))
        .with_state(Arc::new(NodeJobs::new(types)))
        .with_queue(Queue::builder(NodeJob::QUEUE).interval(Duration::from_millis(20)))
        .start(storage)
}

/// The run's status, outputs and error, once it has finished.
async fn finished(
    pool: &PgPool,
    schema: Option<&str>,
    run: i64,
) -> (String, Value, Option<String>) {
    let query = format!(
        "SELECT status, outputs, error FROM {} WHERE id = $1",
        table(schema, "ishikari_workflow_runs")
    );
    let start = std::time::Instant::now();
    loop {
        let (status, outputs, error): (String, Option<Value>, Option<String>) =
            sqlx::query_as(sqlx::AssertSqlSafe(query.as_str()))
                .bind(run)
                .fetch_one(pool)
                .await
                .unwrap();
        if status != "running" {
            return (status, outputs.unwrap_or(Value::Null), error);
        }
        if start.elapsed() >= Duration::from_secs(10) {
            panic!(
                "timed out waiting for the run to finish; its jobs and nodes:\n{}",
                stuck(pool, schema, run).await
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// A run's jobs and recorded nodes, for a test that timed out waiting on it.
async fn stuck(pool: &PgPool, schema: Option<&str>, run: i64) -> String {
    let jobs: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT format('job %s: %s, attempt %s, claims %s, by %s, errors %s, meta %s',
                       j.id, j.state, j.attempt, j.claims, j.attempted_by, j.errors, j.meta)
         FROM {jobs} j JOIN {runs} r ON r.workflow_id = j.workflow_id
         WHERE r.id = $1 ORDER BY j.id",
        jobs = table(schema, "ishikari_jobs"),
        runs = table(schema, "ishikari_workflow_runs"),
    )))
    .bind(run)
    .fetch_all(pool)
    .await
    .unwrap_or_else(|e| vec![format!("reading the jobs failed: {e}")]);
    let nodes: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT format('node %s: %s, error %s', node_id, status, error)
         FROM {} WHERE workflow_run_id = $1 ORDER BY node_id",
        table(schema, "ishikari_node_executions"),
    )))
    .bind(run)
    .fetch_all(pool)
    .await
    .unwrap_or_else(|e| vec![format!("reading the nodes failed: {e}")]);
    [jobs, nodes].concat().join("\n")
}

/// A node's recorded execution: its status, inputs, output, error, skip reason and duration.
async fn recorded(
    pool: &PgPool,
    schema: Option<&str>,
    run: i64,
    node: &str,
) -> (
    String,
    Option<Value>,
    Option<Value>,
    Option<String>,
    Option<String>,
    Option<i64>,
) {
    sqlx::query_as(sqlx::AssertSqlSafe(format!(
        "SELECT status, inputs, output, error, skip_reason, duration_ms FROM {} \
         WHERE workflow_run_id = $1 AND node_id = $2",
        table(schema, "ishikari_node_executions")
    )))
    .bind(run)
    .bind(node)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// Each node runs through the handler of its type, given its inputs resolved against the run's
/// inputs (a declared input left out takes its default) and its upstreams' outputs. Each
/// execution is recorded, and the last completes the run with the definition's outputs. The
/// run and its records are in the schema given, not the connection's.
#[tokio::test]
async fn a_run_goes_through_the_hosts_node_types() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let pool = db.plain_pool().await;
    let schema = Some(db.schema.as_str());
    let run = start_run(
        &pool,
        schema,
        json!({
            "inputs": {
                "name": { "type": "string", "required": true },
                "times": { "type": "integer", "default": 3 }
            },
            "nodes": {
                "greet": { "type": "shout", "inputs": { "text": "{{inputs.name}}" } },
                "wrap": {
                    "type": "shout",
                    "depends_on": ["greet"],
                    "inputs": { "text": "hello {{nodes.greet.result}}", "times": "{{inputs.times}}" }
                }
            },
            "outputs": { "greeting": "{{nodes.wrap.result}}" }
        }),
        &["greet", "wrap"],
        json!({ "name": "ada" }),
    )
    .await;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let types = NodeTypes::new(pool.clone())
        .schema(&db.schema)
        .register(shout(), Shout(tx));
    let engine = start_engine(Postgres::new(pool.clone()).with_schema(&db.schema), types);

    let (status, outputs, error) = finished(&pool, schema, run).await;
    assert_eq!((status.as_str(), error), ("completed", None));
    assert_eq!(outputs, json!({ "greeting": "HELLO ADA" }));

    let given = |inputs: Value| serde_json::from_value::<HashMap<String, Value>>(inputs).unwrap();
    assert_eq!(
        rx.recv().await.unwrap(),
        ("greet".into(), given(json!({ "text": "ada" })))
    );
    assert_eq!(
        rx.recv().await.unwrap(),
        (
            "wrap".into(),
            given(json!({ "text": "hello ADA", "times": 3 }))
        )
    );

    let (status, inputs, output, error, _, duration) = recorded(&pool, schema, run, "wrap").await;
    assert_eq!(status, "completed");
    assert_eq!(inputs, Some(json!({ "text": "hello ADA", "times": 3 })));
    assert_eq!(output, Some(json!({ "result": "HELLO ADA" })));
    assert_eq!(error, None);
    assert!(duration.is_some());

    engine.shutdown(Duration::from_secs(1)).await;
    pool.close().await;
    db.finish().await;
}

/// A node whose `when` is falsy is skipped, its handler never called, and the nodes after it
/// still run.
#[tokio::test]
async fn a_falsy_when_skips_the_node() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({
            "nodes": {
                "check": { "type": "flags" },
                "maybe": {
                    "type": "shout",
                    "depends_on": ["check"],
                    "when": "{{nodes.check.off}}",
                    "inputs": { "text": "maybe" }
                },
                "sure": {
                    "type": "shout",
                    "depends_on": ["check"],
                    "when": "{{nodes.check.on}}",
                    "inputs": { "text": "sure" }
                },
                "last": {
                    "type": "shout",
                    "depends_on": ["maybe", "sure"],
                    "inputs": { "text": "after {{nodes.sure.result}}" }
                }
            },
            "outputs": { "last": "{{nodes.last.result}}" }
        }),
        &["check", "maybe", "sure", "last"],
        json!({}),
    )
    .await;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let types = NodeTypes::new(db.pool.clone())
        .register(
            NodeSpec::new("flags"),
            Fixed(json!({ "on": true, "off": false })),
        )
        .register(shout(), Shout(tx));
    let engine = start_engine(Postgres::new(db.pool.clone()), types);

    let (status, outputs, error) = finished(&db.pool, None, run).await;
    assert_eq!((status.as_str(), error), ("completed", None));
    assert_eq!(outputs, json!({ "last": "AFTER SURE" }));

    let mut ran = vec![rx.recv().await.unwrap().0, rx.recv().await.unwrap().0];
    ran.sort();
    assert_eq!(ran, ["last", "sure"]);
    assert!(rx.try_recv().is_err(), "the skipped node ran");

    let (status, _, output, _, reason, _) = recorded(&db.pool, None, run, "maybe").await;
    assert_eq!((status.as_str(), output), ("skipped", None));
    assert!(reason.unwrap().contains("{{nodes.check.off}}"));

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

/// Reads the secret its input `name` names: whether it's `s3cret`.
struct ReadsSecret;

#[async_trait::async_trait]
impl NodeHandler for ReadsSecret {
    async fn execute(&self, ctx: &NodeContext, _pool: &PgPool) -> Result<NodeData, NodeError> {
        let name = ctx.get_input_str("name").unwrap_or_default();
        let secret = ctx.secret(name).await?;
        let matched = if secret.expose() == "s3cret" {
            "yes"
        } else {
            "no"
        };
        Ok(NodeData::json(json!({ "matched": matched })))
    }
}

/// A node registered in Rust reads the host's secrets (`NodeTypes::secrets`) from its context;
/// one there's none of fails it.
#[tokio::test]
async fn a_rust_node_reads_the_hosts_secrets() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({
            "nodes": {
                "found": { "type": "secret", "inputs": { "name": "api/key" } },
                "missing": {
                    "type": "secret",
                    "depends_on": ["found"],
                    "inputs": { "name": "api/other" }
                }
            }
        }),
        &["found", "missing"],
        json!({}),
    )
    .await;

    let secrets = Arc::new(MemorySecrets::new().with("api/key", "s3cret"));
    let types = NodeTypes::new(db.pool.clone())
        .secrets(secrets)
        .register(NodeSpec::new("secret"), ReadsSecret);
    let engine = start_engine(Postgres::new(db.pool.clone()), types);

    let (status, _, _) = finished(&db.pool, None, run).await;
    assert_eq!(status, "failed");
    let (_, _, output, ..) = recorded(&db.pool, None, run, "found").await;
    assert_eq!(output, Some(json!({ "matched": "yes" })));
    let (status, _, _, error, _, _) = recorded(&db.pool, None, run, "missing").await;
    assert_eq!(status, "failed");
    let error = error.unwrap();
    assert!(error.contains("no secret api/other"), "{error}");

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

/// A skipped node gives nothing: what refers to its outputs is null, in the inputs of the nodes
/// after it and in the run's outputs.
#[tokio::test]
async fn a_skipped_nodes_outputs_are_null() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({
            "inputs": { "loud": { "type": "boolean" } },
            "nodes": {
                "maybe": { "type": "shout", "when": "{{inputs.loud}}", "inputs": { "text": "hi" } },
                "last": {
                    "type": "shout",
                    "depends_on": ["maybe"],
                    "inputs": { "text": "got {{nodes.maybe.result}}", "raw": "{{nodes.maybe.result}}" }
                }
            },
            "outputs": { "maybe": "{{nodes.maybe.result}}", "last": "{{nodes.last.result}}" }
        }),
        &["maybe", "last"],
        json!({ "loud": false }),
    )
    .await;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let types = NodeTypes::new(db.pool.clone()).register(shout(), Shout(tx));
    let engine = start_engine(Postgres::new(db.pool.clone()), types);

    let (status, outputs, error) = finished(&db.pool, None, run).await;
    assert_eq!((status.as_str(), error), ("completed", None));
    assert_eq!(outputs, json!({ "maybe": null, "last": "GOT " }));
    let given = |inputs: Value| serde_json::from_value::<HashMap<String, Value>>(inputs).unwrap();
    assert_eq!(
        rx.recv().await.unwrap(),
        ("last".into(), given(json!({ "text": "got ", "raw": null })))
    );
    assert!(rx.try_recv().is_err(), "the skipped node ran");

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

/// A node of a type the host didn't register fails, and fails its run, without retrying.
#[tokio::test]
async fn an_unregistered_node_type_fails_the_run() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({ "nodes": { "lost": { "type": "nope" } } }),
        &["lost"],
        json!({}),
    )
    .await;

    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let types = NodeTypes::new(db.pool.clone()).register(shout(), Shout(tx));
    let engine = start_engine(Postgres::new(db.pool.clone()), types);

    let (status, _, error) = finished(&db.pool, None, run).await;
    assert_eq!(status, "failed");
    assert!(error.unwrap().contains("Unknown node type 'nope'"));
    let (status, _, _, error, _, _) = recorded(&db.pool, None, run, "lost").await;
    assert_eq!(
        (status.as_str(), error.as_deref()),
        ("failed", Some("Unknown node type 'nope'"))
    );
    common::eventually("the job is cancelled", Duration::from_secs(10), || async {
        sqlx::query_scalar::<_, String>("SELECT state::text FROM ishikari_jobs")
            .fetch_one(&db.pool)
            .await
            .unwrap()
            == "cancelled"
    })
    .await;

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

/// A node that fails its last attempt is discarded, and fails its run. The job's end keeps the
/// execution its runner recorded.
#[tokio::test]
async fn a_node_failing_its_last_attempt_fails_the_run() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({ "nodes": { "bad": { "type": "fails", "inputs": { "n": 1 } } } }),
        &["bad"],
        json!({}),
    )
    .await;

    let types = NodeTypes::new(db.pool.clone()).register(NodeSpec::new("fails"), Fails);
    let engine = start_engine(Postgres::new(db.pool.clone()), types);

    let (status, _, error) = finished(&db.pool, None, run).await;
    assert_eq!(status, "failed");
    assert!(error.unwrap().contains("boom"));
    common::eventually("the job is discarded", Duration::from_secs(10), || async {
        sqlx::query_scalar::<_, String>("SELECT state::text FROM ishikari_jobs")
            .fetch_one(&db.pool)
            .await
            .unwrap()
            == "discarded"
    })
    .await;
    let (status, inputs, _, error, _, _) = recorded(&db.pool, None, run, "bad").await;
    assert_eq!(
        (status.as_str(), inputs),
        ("failed", Some(json!({ "n": 1 })))
    );
    assert!(error.unwrap().contains("boom"));

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

/// Its first call says it has started, waits for the gate and then fails; every later call
/// completes at once.
struct FirstWaitsThenFails {
    started: Arc<tokio::sync::Notify>,
    gate: Arc<tokio::sync::Notify>,
    calls: std::sync::atomic::AtomicUsize,
}

#[async_trait::async_trait]
impl NodeHandler for FirstWaitsThenFails {
    async fn execute(&self, _ctx: &NodeContext, _pool: &PgPool) -> Result<NodeData, NodeError> {
        if self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            self.started.notify_one();
            self.gate.notified().await;
            return Err(NodeError::ExecutionFailed("too late".into()));
        }
        Ok(NodeData::json(json!({ "ok": true })))
    }
}

/// Waits for the gate, then completes.
struct Gated(Arc<tokio::sync::Notify>);

#[async_trait::async_trait]
impl NodeHandler for Gated {
    async fn execute(&self, _ctx: &NodeContext, _pool: &PgPool) -> Result<NodeData, NodeError> {
        self.0.notified().await;
        Ok(NodeData::json(json!({ "ok": true })))
    }
}

/// Says it has started, then waits for the gate and completes.
struct Entered {
    started: Arc<tokio::sync::Notify>,
    gate: Arc<tokio::sync::Notify>,
}

#[async_trait::async_trait]
impl NodeHandler for Entered {
    async fn execute(&self, _ctx: &NodeContext, _pool: &PgPool) -> Result<NodeData, NodeError> {
        self.started.notify_one();
        self.gate.notified().await;
        Ok(NodeData::json(json!({ "ok": true })))
    }
}

/// The only job's state.
async fn job_state(pool: &PgPool) -> String {
    sqlx::query_scalar("SELECT state::text FROM ishikari_jobs")
        .fetch_one(pool)
        .await
        .unwrap()
}

/// A run's status and its node's, a while after the node's late result came in.
async fn settled(pool: &PgPool, run: i64, node: &str) -> (String, String) {
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (status, _, _) = finished(pool, None, run).await;
    let (node, ..) = recorded(pool, None, run, node).await;
    (status, node)
}

/// A node whose job is cancelled while it runs has failed, and fails its run; what the node
/// returns after is dropped, as its job's outcome is, and doesn't complete the run.
#[tokio::test]
async fn a_node_cancelled_while_it_runs_leaves_its_run_failed() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({ "nodes": { "slow": { "type": "gated" } } }),
        &["slow"],
        json!({}),
    )
    .await;
    let gate = Arc::new(tokio::sync::Notify::new());
    let types =
        NodeTypes::new(db.pool.clone()).register(NodeSpec::new("gated"), Gated(gate.clone()));
    let engine = start_engine(Postgres::new(db.pool.clone()), types);
    common::eventually("the node runs", Duration::from_secs(10), || async {
        job_state(&db.pool).await == "executing"
    })
    .await;
    let id: i64 = sqlx::query_scalar("SELECT id FROM ishikari_jobs")
        .fetch_one(&db.pool)
        .await
        .unwrap();

    assert!(engine.cancel_job(id, Some("stop")).await.unwrap());
    assert_eq!(finished(&db.pool, None, run).await.0, "failed");
    gate.notify_one();
    assert_eq!(
        settled(&db.pool, run, "slow").await,
        ("failed".into(), "failed".into())
    );

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

/// A node retried while it runs runs again; the first run's late failure (of its last attempt)
/// is dropped, and doesn't fail the run the second run completed.
#[tokio::test]
async fn a_node_retried_while_it_runs_completes_its_run() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({ "nodes": { "slow": { "type": "first" } } }),
        &["slow"],
        json!({}),
    )
    .await;
    let started = Arc::new(tokio::sync::Notify::new());
    let gate = Arc::new(tokio::sync::Notify::new());
    let handler = FirstWaitsThenFails {
        started: started.clone(),
        gate: gate.clone(),
        calls: Default::default(),
    };
    let types = NodeTypes::new(db.pool.clone()).register(NodeSpec::new("first"), handler);
    let engine = start_engine(Postgres::new(db.pool.clone()), types);
    // Retried only once its first call is in the handler: a retry before it got there could
    // reach the handler first, and be the call that waits.
    tokio::time::timeout(Duration::from_secs(10), started.notified())
        .await
        .expect("the node runs");
    let id: i64 = sqlx::query_scalar("SELECT id FROM ishikari_jobs")
        .fetch_one(&db.pool)
        .await
        .unwrap();

    assert!(engine.retry_job(id).await.unwrap());
    assert_eq!(finished(&db.pool, None, run).await.0, "completed");
    gate.notify_one();
    assert_eq!(
        settled(&db.pool, run, "slow").await,
        ("completed".into(), "completed".into())
    );
    assert_eq!(job_state(&db.pool).await, "completed");

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

/// Fails its first call, then completes.
struct FailsOnce(std::sync::atomic::AtomicUsize);

#[async_trait::async_trait]
impl NodeHandler for FailsOnce {
    async fn execute(&self, _ctx: &NodeContext, _pool: &PgPool) -> Result<NodeData, NodeError> {
        if self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            return Err(NodeError::ExecutionFailed("not yet".into()));
        }
        Ok(NodeData::json(json!({ "ok": true })))
    }
}

/// Runs its node types, and on its first call holds the result back until it's stopped: a job
/// whose node has run and recorded what it did, given back before its outcome is written.
#[derive(Clone)]
struct HeldOnce {
    types: Arc<NodeTypes>,
    calls: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl NodeRunner for HeldOnce {
    async fn run(&self, job: &NodeJob, ctx: Context) -> PerformResult {
        let result = self.types.run(job, ctx).await;
        if self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
            std::future::pending::<()>().await;
        }
        result
    }
}

/// A node that fails its last attempt but is given back before its job is discarded runs
/// again, and its run with it: the run is failed only when the job is.
#[tokio::test]
async fn a_node_given_back_after_failing_its_last_attempt_runs_its_run_again() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({ "nodes": { "flaky": { "type": "flaky" } } }),
        &["flaky"],
        json!({}),
    )
    .await;
    let types = NodeTypes::new(db.pool.clone())
        .register(NodeSpec::new("flaky"), FailsOnce(Default::default()));
    let runner = HeldOnce {
        types: Arc::new(types),
        calls: Default::default(),
    };
    let engine = |runner: HeldOnce| {
        Engine::builder("test")
            .stager_interval(Duration::from_millis(20))
            .with_state(Arc::new(NodeJobs::new(runner)))
            .with_queue(Queue::builder(NodeJob::QUEUE).interval(Duration::from_millis(20)))
            .start(Postgres::new(db.pool.clone()))
    };

    let first = engine(runner.clone());
    common::eventually("the node fails", Duration::from_secs(10), || async {
        recorded_status(&db.pool, run, "flaky").await.as_deref() == Some("failed")
    })
    .await;
    first.shutdown(Duration::from_millis(50)).await;
    assert_eq!(job_state(&db.pool).await, "available", "given back");

    let second = engine(runner);
    let (status, _, error) = finished(&db.pool, None, run).await;
    assert_eq!((status.as_str(), error), ("completed", None));
    assert_eq!(
        recorded_status(&db.pool, run, "flaky").await.as_deref(),
        Some("completed")
    );

    second.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

/// A node cancelled after it completed its run, before its job's outcome was written, fails the
/// run: the run ends as its node's job does.
#[tokio::test]
async fn a_node_cancelled_after_completing_its_run_fails_it() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({ "nodes": { "quick": { "type": "quick" } } }),
        &["quick"],
        json!({}),
    )
    .await;
    let types =
        NodeTypes::new(db.pool.clone()).register(NodeSpec::new("quick"), FailsOnce(1.into()));
    let runner = HeldOnce {
        types: Arc::new(types),
        calls: Default::default(),
    };
    let engine = Engine::builder("test")
        .stager_interval(Duration::from_millis(20))
        .with_state(Arc::new(NodeJobs::new(runner)))
        .with_queue(Queue::builder(NodeJob::QUEUE).interval(Duration::from_millis(20)))
        .start(Postgres::new(db.pool.clone()));
    assert_eq!(finished(&db.pool, None, run).await.0, "completed");
    assert_eq!(
        job_state(&db.pool).await,
        "executing",
        "its outcome held back"
    );

    let id: i64 = sqlx::query_scalar("SELECT id FROM ishikari_jobs")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert!(engine.cancel_job(id, Some("stop")).await.unwrap());
    let (status, _, error) = finished(&db.pool, None, run).await;
    assert_eq!(
        (status.as_str(), error.as_deref()),
        ("failed", Some("Node 'quick' failed: stop"))
    );
    assert_eq!(
        recorded_status(&db.pool, run, "quick").await.as_deref(),
        Some("failed")
    );

    engine.shutdown(Duration::from_millis(50)).await;
    db.finish().await;
}

/// A node that returns while its job's cancel (or rescue) is being written doesn't overwrite
/// the failure that cancel records once it commits.
#[tokio::test]
async fn a_node_returning_as_its_job_is_cancelled_stays_failed() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({ "nodes": { "gated": { "type": "gated" } } }),
        &["gated"],
        json!({}),
    )
    .await;
    let gate = Arc::new(tokio::sync::Notify::new());
    let started = Arc::new(tokio::sync::Notify::new());
    let handler = Entered {
        started: started.clone(),
        gate: gate.clone(),
    };
    let types = NodeTypes::new(db.pool.clone()).register(NodeSpec::new("gated"), handler);
    let engine = Engine::builder("test")
        .stager_interval(Duration::from_millis(20))
        .with_state(Arc::new(NodeJobs::new(types)))
        .with_queue(Queue::builder(NodeJob::QUEUE).interval(Duration::from_millis(20)))
        .start(Postgres::new(db.pool.clone()));
    // The node is in its handler before the cancel starts, so it returns while the cancel is
    // being written.
    tokio::time::timeout(Duration::from_secs(10), started.notified())
        .await
        .expect("the node runs");

    // A cancel, as far as recording the node failed, not yet committed.
    let mut cancel = db.pool.begin().await.unwrap();
    sqlx::query("UPDATE ishikari_jobs SET state = 'cancelled'")
        .execute(&mut *cancel)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO ishikari_node_executions (workflow_run_id, node_id, node_type, status)
         VALUES ($1, 'gated', 'gated', 'failed')
         ON CONFLICT (workflow_run_id, node_id) DO UPDATE SET status = 'failed'",
    )
    .bind(run)
    .execute(&mut *cancel)
    .await
    .unwrap();
    gate.notify_one();
    tokio::time::sleep(Duration::from_millis(300)).await;
    cancel.commit().await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    assert_eq!(
        recorded_status(&db.pool, run, "gated").await.as_deref(),
        Some("failed")
    );

    engine.shutdown(Duration::from_millis(50)).await;
    db.finish().await;
}

/// A node's recorded status, if it has one.
async fn recorded_status(pool: &PgPool, run: i64, node: &str) -> Option<String> {
    sqlx::query_scalar(
        "SELECT status FROM ishikari_node_executions WHERE workflow_run_id = $1 AND node_id = $2",
    )
    .bind(run)
    .bind(node)
    .fetch_optional(pool)
    .await
    .unwrap()
}

/// Node types found as runs run (modules uploaded through the admin, say), each version with
/// when it was uploaded and the output it gives.
#[derive(Default)]
struct Uploaded {
    versions: Vec<(DateTime<Utc>, &'static str, Value)>,
    /// The versions that show only once the modules were asked: uploads that started before a
    /// run and were kept after it.
    late: Vec<(DateTime<Utc>, &'static str, Value)>,
    broken: bool,
    asked: Mutex<Vec<(String, ModuleVersion)>>,
}

#[async_trait::async_trait]
impl NodeModules for Uploaded {
    async fn handler(
        &self,
        node_type: &str,
        version: ModuleVersion,
    ) -> Result<Option<ModuleHandler>, ModuleError> {
        let first = {
            let mut asked = self.asked.lock().unwrap();
            asked.push((node_type.to_string(), version));
            asked.len() == 1
        };
        if self.broken {
            return Err(ModuleError::Runtime("the module doesn't compile".into()));
        }
        let late = if first { &[][..] } else { &self.late[..] };
        Ok(self
            .versions
            .iter()
            .chain(late)
            .filter(|(_, name, _)| *name == node_type)
            .zip(1..)
            .filter(|((at, _, _), number)| match version {
                ModuleVersion::UploadedBy(as_of) => *at <= as_of,
                ModuleVersion::Exactly(exactly) => *number == exactly,
            })
            .last()
            .map(|((_, _, output), version)| ModuleHandler {
                version,
                handler: Arc::new(Fixed(output.clone())),
            }))
    }

    async fn modules(&self) -> Result<Vec<NodeModule>, ModuleError> {
        Ok(Vec::new())
    }

    async fn describe(&self, _: &[u8]) -> Result<NodeSpec, ModuleError> {
        Err(ModuleError::Invalid("read-only".into()))
    }

    async fn upload(&self, _: ModuleUpload) -> Result<NodeModule, ModuleError> {
        Err(ModuleError::Invalid("read-only".into()))
    }

    async fn test_run(
        &self,
        _: ModuleUpload,
        _: HashMap<String, Value>,
    ) -> Result<TestRun, ModuleError> {
        Err(ModuleError::Invalid("read-only".into()))
    }
}

async fn created_at(pool: &PgPool, run: i64) -> DateTime<Utc> {
    sqlx::query_scalar("SELECT created_at FROM ishikari_workflow_runs WHERE id = $1")
        .bind(run)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// A node of a type the host didn't register in Rust runs through its modules, at the version
/// uploaded last before the run was created; a type registered in Rust never asks them.
#[tokio::test]
async fn a_type_not_registered_runs_from_the_hosts_modules() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({
            "nodes": {
                "greet": { "type": "shout", "inputs": { "text": "hi" } },
                "post": { "type": "slack/post", "depends_on": ["greet"] }
            },
            "outputs": { "posted": "{{nodes.post.version}}" }
        }),
        &["greet", "post"],
        json!({}),
    )
    .await;

    let hour = chrono::Duration::hours(1);
    let modules = Arc::new(Uploaded {
        versions: vec![
            (
                Utc::now() - hour,
                "shout",
                json!({ "result": "from a module" }),
            ),
            (Utc::now() - hour, "slack/post", json!({ "version": 1 })),
            (Utc::now() + hour, "slack/post", json!({ "version": 2 })),
        ],
        ..Uploaded::default()
    });
    let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
    let types = NodeTypes::new(db.pool.clone())
        .register(shout(), Shout(tx))
        .modules(modules.clone());
    let engine = start_engine(Postgres::new(db.pool.clone()), types);

    let (status, outputs, error) = finished(&db.pool, None, run).await;
    assert_eq!((status.as_str(), error), ("completed", None));
    assert_eq!(outputs, json!({ "posted": 1 }));
    let (_, _, output, _, _, _) = recorded(&db.pool, None, run, "greet").await;
    assert_eq!(output, Some(json!({ "result": "HI" })));
    let created_at = created_at(&db.pool, run).await;
    assert_eq!(
        *modules.asked.lock().unwrap(),
        [(
            "slack/post".to_string(),
            ModuleVersion::UploadedBy(created_at)
        )]
    );

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

/// A run keeps the version of a module its first node of it ran: a version that shows later,
/// though uploaded before the run, isn't what its other nodes and retries run.
#[tokio::test]
async fn a_run_keeps_the_version_of_a_module_it_first_ran() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({
            "nodes": {
                "a": { "type": "slack/post" },
                "b": { "type": "slack/post", "depends_on": ["a"] }
            },
            "outputs": { "a": "{{nodes.a.version}}", "b": "{{nodes.b.version}}" }
        }),
        &["a", "b"],
        json!({}),
    )
    .await;

    let hour = chrono::Duration::hours(1);
    let modules = Arc::new(Uploaded {
        versions: vec![(Utc::now() - hour, "slack/post", json!({ "version": 1 }))],
        late: vec![(Utc::now() - hour, "slack/post", json!({ "version": 2 }))],
        ..Uploaded::default()
    });
    let types = NodeTypes::new(db.pool.clone()).modules(modules.clone());
    let engine = start_engine(Postgres::new(db.pool.clone()), types);

    let (status, outputs, error) = finished(&db.pool, None, run).await;
    assert_eq!((status.as_str(), error), ("completed", None));
    assert_eq!(outputs, json!({ "a": 1, "b": 1 }));
    let created_at = created_at(&db.pool, run).await;
    assert_eq!(
        *modules.asked.lock().unwrap(),
        [
            (
                "slack/post".to_string(),
                ModuleVersion::UploadedBy(created_at)
            ),
            ("slack/post".to_string(), ModuleVersion::Exactly(1)),
        ]
    );

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

/// A type neither registered nor among the modules is unknown, and fails its run.
#[tokio::test]
async fn a_type_the_modules_dont_have_fails_the_run() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({ "nodes": { "lost": { "type": "nope" } } }),
        &["lost"],
        json!({}),
    )
    .await;

    let types = NodeTypes::new(db.pool.clone()).modules(Arc::new(Uploaded::default()));
    let engine = start_engine(Postgres::new(db.pool.clone()), types);

    let (status, _, error) = finished(&db.pool, None, run).await;
    assert_eq!(status, "failed");
    assert!(error.unwrap().contains("Unknown node type 'nope'"));

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

/// A module that can't be loaded fails its node like a failing handler, retried until its last
/// attempt.
#[tokio::test]
async fn a_module_that_cannot_load_fails_the_node() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({ "nodes": { "post": { "type": "slack/post" } } }),
        &["post"],
        json!({}),
    )
    .await;

    let modules = Uploaded {
        broken: true,
        ..Uploaded::default()
    };
    let types = NodeTypes::new(db.pool.clone()).modules(Arc::new(modules));
    let engine = start_engine(Postgres::new(db.pool.clone()), types);

    let (status, _, error) = finished(&db.pool, None, run).await;
    assert_eq!(status, "failed");
    assert!(error.unwrap().contains("the module doesn't compile"));
    let (status, _, _, error, _, _) = recorded(&db.pool, None, run, "post").await;
    assert_eq!(status, "failed");
    assert!(error.unwrap().contains("the module doesn't compile"));
    common::eventually("the job is discarded", Duration::from_secs(10), || async {
        sqlx::query_scalar::<_, String>("SELECT state::text FROM ishikari_jobs")
            .fetch_one(&db.pool)
            .await
            .unwrap()
            == "discarded"
    })
    .await;

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

/// The id of the job running `node`.
async fn job_of(pool: &PgPool, node: &str) -> i64 {
    sqlx::query_scalar("SELECT id FROM ishikari_jobs WHERE args->>'node_id' = $1")
        .bind(node)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Which of the run's nodes have a recorded execution.
async fn nodes_recorded(pool: &PgPool, run: i64) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT node_id FROM ishikari_node_executions WHERE workflow_run_id = $1 ORDER BY node_id",
    )
    .bind(run)
    .fetch_all(pool)
    .await
    .unwrap()
}

/// A node whose handler never returns times out on its last attempt: it is recorded failed,
/// and fails its run.
#[tokio::test]
async fn a_node_timing_out_on_its_last_attempt_fails_the_run() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({ "nodes": { "slow": { "type": "hangs", "timeout_seconds": 1 } } }),
        &["slow"],
        json!({}),
    )
    .await;

    let types = NodeTypes::new(db.pool.clone()).register(NodeSpec::new("hangs"), Hangs);
    let engine = start_engine(Postgres::new(db.pool.clone()), types);

    let (status, _, error) = finished(&db.pool, None, run).await;
    assert_eq!(status, "failed");
    assert_eq!(
        error.as_deref(),
        Some("Node 'slow' failed: timed out after 1s")
    );
    let (status, _, _, error, _, _) = recorded(&db.pool, None, run, "slow").await;
    assert_eq!(
        (status.as_str(), error.as_deref()),
        ("failed", Some("timed out after 1s"))
    );
    assert_eq!(db.state(job_of(&db.pool, "slow").await).await, "discarded");

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

/// A node whose job is rescued from a stopped node on its last attempt is discarded without its
/// handler seeing it: the resolver's sweep records it failed and fails its run. The node after
/// it, cancelled because it can never run, is not recorded.
#[tokio::test]
async fn a_node_rescued_on_its_last_attempt_fails_the_run() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({
            "nodes": {
                "lost": { "type": "hangs" },
                "after": { "type": "hangs", "depends_on": ["lost"] }
            }
        }),
        &["lost", "after"],
        json!({}),
    )
    .await;
    // Claimed by a node that has since stopped.
    let lost = job_of(&db.pool, "lost").await;
    sqlx::query(
        "UPDATE ishikari_jobs SET state = 'executing', attempt = 1, attempted_by = '{gone}', \
         attempted_at = now() - interval '1 hour' WHERE id = $1",
    )
    .bind(lost)
    .execute(&db.pool)
    .await
    .unwrap();

    let types = NodeTypes::new(db.pool.clone()).register(NodeSpec::new("hangs"), Hangs);
    let engine = Engine::builder("test")
        .stager_interval(Duration::from_millis(20))
        .node_timeout(Duration::from_millis(300))
        .rescue_interval(Duration::from_millis(50))
        .resolver_interval(Duration::from_millis(50))
        .with_state(Arc::new(NodeJobs::new(types)))
        .with_queue(Queue::builder(NodeJob::QUEUE).interval(Duration::from_millis(20)))
        .start(Postgres::new(db.pool.clone()));

    let (status, _, error) = finished(&db.pool, None, run).await;
    assert_eq!(status, "failed");
    assert_eq!(
        error.as_deref(),
        Some("Node 'lost' failed: rescued: node gone stopped heartbeating")
    );
    let (status, _, _, error, _, _) = recorded(&db.pool, None, run, "lost").await;
    assert_eq!(
        (status.as_str(), error.as_deref()),
        ("failed", Some("rescued: node gone stopped heartbeating"))
    );
    assert_eq!(db.state(lost).await, "discarded");
    common::eventually(
        "the node after is cancelled",
        Duration::from_secs(10),
        || async { db.state(job_of(&db.pool, "after").await).await == "cancelled" },
    )
    .await;
    assert_eq!(nodes_recorded(&db.pool, run).await, ["lost"]);

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

/// A node that completed its run and then lost its node, its job rescued on its last attempt
/// and discarded, fails the run: the run ends as its node's job does.
#[tokio::test]
async fn a_node_rescued_after_completing_its_run_fails_it() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({ "nodes": { "lost": { "type": "hangs" } } }),
        &["lost"],
        json!({}),
    )
    .await;
    // Its node completed it, then stopped before its job's outcome was written.
    let lost = job_of(&db.pool, "lost").await;
    sqlx::query(
        "UPDATE ishikari_jobs SET state = 'executing', attempt = 1, attempted_by = '{gone}', \
         attempted_at = now() - interval '1 hour' WHERE id = $1",
    )
    .bind(lost)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO ishikari_node_executions (workflow_run_id, node_id, node_type, status, \
         retry_count) VALUES ($1, 'lost', 'hangs', 'completed', 0)",
    )
    .bind(run)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE ishikari_workflow_runs SET status = 'completed', completed_at = now() \
         WHERE id = $1",
    )
    .bind(run)
    .execute(&db.pool)
    .await
    .unwrap();

    let types = NodeTypes::new(db.pool.clone()).register(NodeSpec::new("hangs"), Hangs);
    let engine = Engine::builder("test")
        .node_timeout(Duration::from_millis(300))
        .rescue_interval(Duration::from_millis(50))
        .with_state(Arc::new(NodeJobs::new(types)))
        .with_queue(Queue::builder(NodeJob::QUEUE).interval(Duration::from_millis(20)))
        .start(Postgres::new(db.pool.clone()));
    common::eventually("the job is discarded", Duration::from_secs(10), || async {
        db.state(lost).await == "discarded"
    })
    .await;

    let (status, _, error) = finished(&db.pool, None, run).await;
    assert_eq!(
        (status.as_str(), error.as_deref()),
        (
            "failed",
            Some("Node 'lost' failed: rescued: node gone stopped heartbeating")
        )
    );
    assert_eq!(
        recorded_status(&db.pool, run, "lost").await.as_deref(),
        Some("failed")
    );

    engine.shutdown(Duration::from_secs(1)).await;
    db.finish().await;
}

/// A node cancelled before it runs is recorded failed, with the reason given, and fails its
/// run in the same transaction. Retrying it runs the run again.
#[tokio::test]
async fn a_node_cancelled_before_it_runs_fails_the_run() {
    let Some(db) = TestDb::new().await else {
        return;
    };
    let run = start_run(
        &db.pool,
        None,
        json!({ "nodes": { "first": { "type": "hangs" }, "second": { "type": "hangs", "depends_on": ["first"] } } }),
        &["first", "second"],
        json!({}),
    )
    .await;

    let storage = Postgres::new(db.pool.clone());
    let first = job_of(&db.pool, "first").await;
    assert!(storage.cancel_job(first, Some("not today")).await.unwrap());

    let (status, _, error) = finished(&db.pool, None, run).await;
    assert_eq!(
        (status.as_str(), error.as_deref()),
        ("failed", Some("Node 'first' failed: not today"))
    );
    let (status, _, _, error, _, _) = recorded(&db.pool, None, run, "first").await;
    assert_eq!(
        (status.as_str(), error.as_deref()),
        ("failed", Some("not today"))
    );
    assert_eq!(nodes_recorded(&db.pool, run).await, ["first"]);

    assert!(storage.retry_job(first).await.unwrap());
    let (status, error): (String, Option<String>) =
        sqlx::query_as("SELECT status, error FROM ishikari_workflow_runs WHERE id = $1")
            .bind(run)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!((status.as_str(), error), ("running", None));

    db.finish().await;
}
