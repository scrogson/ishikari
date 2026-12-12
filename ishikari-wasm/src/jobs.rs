//! Workers as components: the `ishikari:jobs/worker` world (`wit-jobs/jobs.wit`), on WASI 0.3.
//!
//! A prototype of the design in the ishikari WASM host doc. A worker is a component that
//! exports `perform(job-info, args) -> result<outcome, string>` and imports:
//!
//! - `job`: what's left of the run's time, and whether the engine is stopping;
//! - `client`: `enqueue` and `start-workflow` buffer new jobs, which the caller inserts with the
//!   run's outcome ([`Performed::enqueued`]); `insert` and `state` aren't served here yet;
//! - `log` and `secrets`, as `ishikari:node`'s `host` has them;
//! - `wasi:http/client@0.3.0`, behind [`Policy`]: the allowed hosts, and secrets'
//!   placeholders replaced in headers to the hosts each is bound to.
//!
//! Each run gets a fresh store. Its timeout is wall clock: the engine's epoch advances every
//! 10ms and the guest yields to the executor on each tick, so a guest spinning on the CPU is
//! dropped at its deadline like one waiting on the network.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use ishikari::secrets::BoundSecret;
use ishikari::{Cancel, Complete, InsertOpts, Job, PerformResult, Snooze, Unique};
use wasmtime::component::{Accessor, Component, HasSelf, Linker, ResourceTable};
use wasmtime::{Config, Engine, Store, StoreLimits, StoreLimitsBuilder};
use wasmtime_wasi::{WasiCtx, WasiCtxBuilder, WasiCtxView, WasiView};
use wasmtime_wasi_http::{
    RequestOptions, WasiBody, WasiHttpCtx, WasiHttpCtxView, WasiHttpHooks, WasiHttpView,
};

use crate::sandbox::{allows, placeholder};

pub(crate) mod bindings {
    wasmtime::component::bindgen!({
        path: "wit-jobs",
        world: "ishikari:jobs/worker",
        imports: {
            "ishikari:jobs/client.insert": async | trappable,
            "ishikari:jobs/client.state": async | trappable,
            default: trappable,
        },
        exports: { default: async | store },
        with: { "wasi:http": wasmtime_wasi_http::p3::bindings::http },
        require_store_data_send: true,
    });
}

use bindings::ishikari::jobs::{client, job, log, secrets, types};

/// The `ishikari:jobs` package a worker implements.
pub const JOBS_WIT: &str = include_str!("../wit-jobs/jobs.wit");

/// How often the engine's epoch advances: how often a running guest yields.
const TICK: Duration = Duration::from_millis(10);

/// The most lines a run keeps in its logs.
const MAX_LOG_LINES: usize = 1000;

/// What a worker may do. Nothing by default.
#[derive(Debug, Clone)]
pub struct WorkerGrants {
    /// Hosts it may send HTTP requests to, as `ModuleGrants::allowed_hosts`.
    pub allowed_hosts: Vec<String>,
    /// The names of the host's secrets it may send.
    pub secrets: Vec<String>,
    /// The workers it may enqueue (`module:<name>` for a module). `*` for any.
    pub allowed_workers: Vec<String>,
    /// The queues it may enqueue to; its new jobs' own queue when none is given.
    pub allowed_queues: Vec<String>,
    /// The most jobs it may enqueue in one run, workflow steps included.
    pub max_inserts: usize,
    pub timeout: Duration,
    pub memory_limit_mb: u32,
}

impl Default for WorkerGrants {
    fn default() -> Self {
        Self {
            allowed_hosts: Vec::new(),
            secrets: Vec::new(),
            allowed_workers: Vec::new(),
            allowed_queues: Vec::new(),
            max_inserts: 0,
            timeout: Duration::from_secs(30),
            memory_limit_mb: 64,
        }
    }
}

/// How a run ended, when it didn't fail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Complete(Option<String>),
    Cancel(Option<String>),
    Snooze(u64),
}

/// A job a worker asked for.
#[derive(Debug, Clone)]
pub struct NewJob {
    pub worker: String,
    pub args: serde_json::Value,
    pub queue: Option<String>,
    pub priority: Option<i32>,
    pub schedule_in: Option<Duration>,
    pub schedule_at: Option<chrono::DateTime<chrono::Utc>>,
    pub max_attempts: Option<i32>,
    pub tags: Vec<String>,
    pub meta: Option<serde_json::Value>,
    pub unique: Option<Unique>,
}

impl NewJob {
    /// The job's options, as [`ishikari::insert_with`] takes them.
    pub fn insert_opts(&self) -> InsertOpts {
        let mut opts = InsertOpts::new();
        if let Some(queue) = &self.queue {
            opts = opts.queue(queue);
        }
        if let Some(priority) = self.priority {
            opts = opts.priority(priority);
        }
        if let Some(at) = self.schedule_at {
            opts = opts.schedule_at(at);
        } else if let Some(delay) = self.schedule_in {
            opts = opts.schedule_in(delay);
        }
        if let Some(max_attempts) = self.max_attempts {
            opts = opts.max_attempts(max_attempts);
        }
        for tag in &self.tags {
            opts = opts.tag(tag);
        }
        if let Some(meta) = &self.meta {
            opts = opts.meta(meta.clone());
        }
        if let Some(unique) = &self.unique {
            opts = opts.unique(unique.clone());
        }
        opts
    }
}

/// What a worker asked for in one run, in order: jobs, and workflows of them.
#[derive(Debug, Clone)]
pub enum Enqueued {
    Job(NewJob),
    Pipeline {
        name: String,
        steps: Vec<NewJob>,
        metadata: Option<serde_json::Value>,
    },
    Dag {
        name: String,
        /// Each step's name, job, and the names of the steps it runs after.
        steps: Vec<(String, NewJob, Vec<String>)>,
        metadata: Option<serde_json::Value>,
    },
}

/// How a run went.
#[derive(Debug)]
pub struct Performed {
    /// What the worker returned, or why it failed (an error it returned, a trap, its timeout).
    pub result: Result<Outcome, String>,
    /// What it enqueued; empty when it failed. Insert these with the outcome.
    pub enqueued: Vec<Enqueued>,
    pub logs: Vec<String>,
}

impl Performed {
    /// The job's status, as a Rust worker returns it.
    pub fn status(&self) -> PerformResult {
        match &self.result {
            Ok(Outcome::Complete(message)) => Ok(Complete(message.clone()).into()),
            Ok(Outcome::Cancel(message)) => Ok(Cancel(message.clone()).into()),
            Ok(Outcome::Snooze(seconds)) => Ok(Snooze(*seconds).into()),
            Err(error) => Err(error.clone().into()),
        }
    }
}

/// A compiled worker, ready to run.
#[derive(Clone)]
pub struct Worker {
    pre: bindings::WorkerPre<WorkerState>,
}

/// Runs workers: one engine, with a linker of WASI 0.3, `wasi:http` behind [`Policy`], and
/// `ishikari:jobs`.
pub struct WorkerHost {
    engine: Engine,
    linker: Linker<WorkerState>,
}

impl WorkerHost {
    /// The process's worker host.
    ///
    /// # Panics
    ///
    /// When the engine can't be set up (the platform has no compiler for it).
    pub fn shared() -> Arc<WorkerHost> {
        static SHARED: OnceLock<Arc<WorkerHost>> = OnceLock::new();
        SHARED
            .get_or_init(|| Arc::new(WorkerHost::new().expect("set up the worker engine")))
            .clone()
    }

    fn new() -> wasmtime::Result<Self> {
        let mut config = Config::new();
        config.wasm_component_model_async(true);
        config.epoch_interruption(true);
        let engine = Engine::new(&config)?;

        let mut linker = Linker::new(&engine);
        // Guests built for wasm32-wasip3 still import some of WASI 0.2.
        wasmtime_wasi::p2::add_to_linker_async(&mut linker)?;
        wasmtime_wasi::p3::add_to_linker(&mut linker)?;
        wasmtime_wasi_http::p3::add_to_linker(&mut linker)?;
        job::add_to_linker::<_, HasSelf<WorkerState>>(&mut linker, |state| state)?;
        client::add_to_linker::<_, HasSelf<WorkerState>>(&mut linker, |state| state)?;
        log::add_to_linker::<_, HasSelf<WorkerState>>(&mut linker, |state| state)?;
        secrets::add_to_linker::<_, HasSelf<WorkerState>>(&mut linker, |state| state)?;

        let weak = engine.weak();
        std::thread::Builder::new()
            .name("ishikari-wasm-workers-epoch".into())
            .spawn(move || loop {
                std::thread::sleep(TICK);
                match weak.upgrade() {
                    Some(engine) => engine.increment_epoch(),
                    None => break,
                }
            })?;

        Ok(Self { engine, linker })
    }

    /// Compile `bytes`, a component of the `ishikari:jobs/worker` world.
    pub fn load(&self, bytes: &[u8]) -> Result<Worker, String> {
        let component = Component::new(&self.engine, bytes)
            .map_err(|e| format!("not a WebAssembly component: {e:#}"))?;
        let pre = self
            .linker
            .instantiate_pre(&component)
            .and_then(bindings::WorkerPre::new)
            .map_err(|e| format!("not an ishikari:jobs/worker component: {e:#}"))?;
        Ok(Worker { pre })
    }

    /// Run `job` on `worker`, within `grants`. `secrets` are the host's secrets of the names
    /// granted; `stopping` is set when the engine wants runs to end early.
    pub async fn perform(
        &self,
        worker: &Worker,
        job: &Job,
        grants: &WorkerGrants,
        secrets: HashMap<String, BoundSecret>,
        stopping: Arc<AtomicBool>,
    ) -> Performed {
        let deadline = Instant::now() + grants.timeout;
        let state = WorkerState {
            wasi: WasiCtxBuilder::new().build(),
            http: WasiHttpCtx::new(),
            table: ResourceTable::new(),
            policy: Policy {
                allowed_hosts: grants.allowed_hosts.clone(),
                secrets: secrets
                    .into_iter()
                    .filter(|(name, _)| grants.secrets.contains(name))
                    .collect(),
                deadline,
            },
            grants: grants.clone(),
            queue: job.queue.clone(),
            deadline,
            stopping,
            enqueued: Vec::new(),
            inserts: 0,
            logs: Vec::new(),
            limits: StoreLimitsBuilder::new()
                .memory_size(grants.memory_limit_mb as usize * 1024 * 1024)
                .instances(100)
                .memories(100)
                .tables(100)
                .table_elements(1 << 20)
                .build(),
        };
        let mut store = Store::new(&self.engine, state);
        store.limiter(|state| &mut state.limits);
        store.epoch_deadline_async_yield_and_update(1);

        let info = job_info(job);
        let args = job.args.to_string();
        let run = run(&mut store, &worker.pre, info, args);
        let result = match tokio::time::timeout(grants.timeout, run).await {
            Ok(result) => result,
            Err(_) => Err(format!("ran past its timeout of {:?}", grants.timeout)),
        };

        let state = store.into_data();
        Performed {
            enqueued: if result.is_ok() {
                state.enqueued
            } else {
                Vec::new()
            },
            result,
            logs: state.logs,
        }
    }
}

async fn run(
    store: &mut Store<WorkerState>,
    pre: &bindings::WorkerPre<WorkerState>,
    info: types::JobInfo,
    args: String,
) -> Result<Outcome, String> {
    {
        let worker = pre
            .instantiate_async(&mut *store)
            .await
            .map_err(|e| format!("{e:#}"))?;
        let returned = store
            .run_concurrent(async move |accessor| worker.call_perform(accessor, info, args).await)
            .await
            .and_then(|called| called)
            .map_err(|e| format!("{e:#}"))?;
        returned.map(|outcome| match outcome {
            types::Outcome::Complete(message) => Outcome::Complete(message),
            types::Outcome::Cancel(message) => Outcome::Cancel(message),
            types::Outcome::Snooze(seconds) => Outcome::Snooze(seconds),
        })
    }
}

fn job_info(job: &Job) -> types::JobInfo {
    types::JobInfo {
        id: job.id,
        queue: job.queue.clone(),
        worker: job.worker.clone(),
        attempt: job.attempt,
        max_attempts: job.max_attempts,
        priority: job.priority,
        tags: job.tags.clone(),
        meta: job.meta.as_ref().map(|meta| meta.to_string()),
        inserted_at: job.inserted_at.timestamp_millis(),
        scheduled_at: job.scheduled_at.timestamp_millis(),
        workflow_id: job.workflow_id,
    }
}

/// A run's store.
pub(crate) struct WorkerState {
    wasi: WasiCtx,
    http: WasiHttpCtx,
    table: ResourceTable,
    policy: Policy,
    grants: WorkerGrants,
    /// The queue of the job being run: its new jobs' queue when they name none.
    queue: String,
    deadline: Instant,
    stopping: Arc<AtomicBool>,
    enqueued: Vec<Enqueued>,
    /// Jobs enqueued so far, workflow steps included.
    inserts: usize,
    logs: Vec<String>,
    limits: StoreLimits,
}

impl WasiView for WorkerState {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

impl WasiHttpView for WorkerState {
    fn http(&mut self) -> WasiHttpCtxView<'_> {
        WasiHttpCtxView {
            ctx: &mut self.http,
            table: &mut self.table,
            hooks: &mut self.policy,
        }
    }
}

impl WorkerState {
    /// `job` as asked for, if the worker may ask for it.
    fn new_job(&self, job: types::NewJob) -> Result<NewJob, types::InsertError> {
        let granted = |allowed: &[String], name: &str| {
            allowed.iter().any(|entry| entry == "*" || entry == name)
        };
        if !granted(&self.grants.allowed_workers, &job.worker) {
            return Err(types::InsertError::Denied(format!(
                "not granted the worker {}",
                job.worker
            )));
        }
        let queue = job.opts.queue.clone().unwrap_or_else(|| self.queue.clone());
        if job.opts.queue.is_some() && !granted(&self.grants.allowed_queues, &queue) {
            return Err(types::InsertError::Denied(format!(
                "not granted the queue {queue}"
            )));
        }
        let args: serde_json::Value = serde_json::from_str(&job.args)
            .map_err(|e| types::InsertError::Invalid(format!("args: {e}")))?;
        if !args.is_object() {
            return Err(types::InsertError::Invalid(
                "args must be a JSON object".into(),
            ));
        }
        let meta = job
            .opts
            .meta
            .map(|meta| serde_json::from_str(&meta))
            .transpose()
            .map_err(|e| types::InsertError::Invalid(format!("meta: {e}")))?;
        let schedule_at = job
            .opts
            .schedule_at
            .map(|millis| {
                chrono::DateTime::from_timestamp_millis(millis)
                    .ok_or_else(|| types::InsertError::Invalid("schedule-at".into()))
            })
            .transpose()?;
        Ok(NewJob {
            worker: job.worker,
            args,
            queue: Some(queue),
            priority: job.opts.priority,
            schedule_in: job.opts.schedule_in.map(Duration::from_secs),
            schedule_at,
            max_attempts: job.opts.max_attempts,
            tags: job.opts.tags,
            meta,
            unique: job.opts.unique.map(unique),
        })
    }

    /// Count `n` more inserts against the worker's limit.
    fn count(&mut self, n: usize) -> Result<(), types::InsertError> {
        if self.inserts + n > self.grants.max_inserts {
            return Err(types::InsertError::TooMany);
        }
        self.inserts += n;
        Ok(())
    }
}

fn unique(unique: types::Unique) -> Unique {
    let mut built = match unique.key {
        Some(key) => Unique::key(key),
        None => Unique::new(),
    };
    if let Some(args) = unique.args {
        built = built.args(args);
    }
    if let Some(period) = unique.period_secs {
        built = built.period(Duration::from_secs(period));
    }
    if let Some(states) = unique.states {
        built = built.states(states.into_iter().map(job_state));
    }
    built
}

fn job_state(state: types::JobState) -> ishikari::JobState {
    use ishikari::JobState as S;
    match state {
        types::JobState::Available => S::Available,
        types::JobState::Scheduled => S::Scheduled,
        types::JobState::Pending => S::Pending,
        types::JobState::Executing => S::Executing,
        types::JobState::Retryable => S::Retryable,
        types::JobState::Completed => S::Completed,
        types::JobState::Discarded => S::Discarded,
        types::JobState::Cancelled => S::Cancelled,
    }
}

impl types::Host for WorkerState {}

impl job::Host for WorkerState {
    fn remaining(&mut self) -> wasmtime::Result<u64> {
        let left = self.deadline.saturating_duration_since(Instant::now());
        Ok(left.as_millis().try_into().unwrap_or(u64::MAX))
    }

    fn stopping(&mut self) -> wasmtime::Result<bool> {
        Ok(self.stopping.load(Ordering::Relaxed))
    }
}

impl client::Host for WorkerState {
    fn enqueue(&mut self, job: types::NewJob) -> wasmtime::Result<Result<(), types::InsertError>> {
        Ok(self.new_job(job).and_then(|job| {
            self.count(1)?;
            self.enqueued.push(Enqueued::Job(job));
            Ok(())
        }))
    }

    fn start_workflow(
        &mut self,
        name: String,
        flow: client::Workflow,
        metadata: Option<String>,
    ) -> wasmtime::Result<Result<(), types::InsertError>> {
        let metadata = match metadata.map(|m| serde_json::from_str(&m)).transpose() {
            Ok(metadata) => metadata,
            Err(e) => {
                return Ok(Err(types::InsertError::Invalid(format!("metadata: {e}"))));
            }
        };
        let enqueued = match flow {
            client::Workflow::Pipeline(steps) => steps
                .into_iter()
                .map(|step| self.new_job(step))
                .collect::<Result<Vec<_>, _>>()
                .map(|steps| Enqueued::Pipeline {
                    name,
                    steps,
                    metadata,
                }),
            client::Workflow::Dag(steps) => steps
                .into_iter()
                .map(|(step, job, after)| Ok((step, self.new_job(job)?, after)))
                .collect::<Result<Vec<_>, _>>()
                .map(|steps| Enqueued::Dag {
                    name,
                    steps,
                    metadata,
                }),
        };
        Ok(enqueued.and_then(|enqueued| {
            let n = match &enqueued {
                Enqueued::Job(_) => 1,
                Enqueued::Pipeline { steps, .. } => steps.len(),
                Enqueued::Dag { steps, .. } => steps.len(),
            };
            self.count(n)?;
            self.enqueued.push(enqueued);
            Ok(())
        }))
    }
}

// `insert` and `state` are `async func`s: they'd reach Postgres concurrently with the guest's
// other tasks, through the store's accessor.
impl<T> client::HostWithStore<T> for HasSelf<WorkerState> {
    async fn insert(
        _store: &Accessor<T, Self>,
        _job: types::NewJob,
    ) -> wasmtime::Result<Result<client::Inserted, types::InsertError>> {
        Ok(Err(types::InsertError::Denied(
            "insert is for components with no run: a worker enqueues".into(),
        )))
    }

    async fn state(
        _store: &Accessor<T, Self>,
        _id: i64,
    ) -> wasmtime::Result<Option<types::JobState>> {
        // Reading jobs needs the host's pool; not in this prototype.
        Ok(None)
    }
}

impl log::Host for WorkerState {
    fn log(&mut self, level: log::Level, message: String) -> wasmtime::Result<()> {
        if self.logs.len() < MAX_LOG_LINES {
            let level = match level {
                log::Level::Trace => "trace",
                log::Level::Debug => "debug",
                log::Level::Info => "info",
                log::Level::Warn => "warn",
                log::Level::Error => "error",
            };
            self.logs.push(format!("[{level}] {message}"));
        }
        Ok(())
    }
}

impl secrets::Host for WorkerState {
    fn get(&mut self, name: String) -> wasmtime::Result<Result<String, String>> {
        Ok(if self.policy.secrets.contains_key(&name) {
            Ok(crate::sandbox::placeholder_of(&name))
        } else {
            Err(format!("no secret {name} granted"))
        })
    }
}

/// What a worker's HTTP requests may do: go to its allowed hosts, carry a secret (as its
/// placeholder in a header) only to the hosts the secret is bound to, and take no longer than
/// the run has left.
pub(crate) struct Policy {
    allowed_hosts: Vec<String>,
    secrets: HashMap<String, BoundSecret>,
    deadline: Instant,
}

impl Policy {
    /// `request` with the placeholders in its headers replaced, if it may be sent.
    fn admit(
        &self,
        mut request: http::Request<WasiBody>,
    ) -> Result<http::Request<WasiBody>, wasmtime_wasi_http::Error> {
        let denied = || wasmtime_wasi_http::Error::HttpRequestDenied;
        let uri = request.uri();
        let host = uri.host().ok_or_else(denied)?.to_string();
        let port = uri
            .port_u16()
            .unwrap_or(if uri.scheme_str() == Some("http") {
                80
            } else {
                443
            });
        if !allows(&self.allowed_hosts, &host, port) {
            return Err(denied());
        }
        if uri.to_string().contains("{{secret:") {
            return Err(denied());
        }
        for value in request.headers_mut().values_mut() {
            let Ok(text) = value.to_str() else { continue };
            let mut replaced = text.to_string();
            while let Some((before, name, after)) = placeholder(&replaced) {
                let secret = self.secrets.get(name).ok_or_else(denied)?;
                if !allows(&secret.hosts, &host, port) {
                    return Err(denied());
                }
                replaced = format!("{before}{}{after}", secret.value.expose());
            }
            if replaced != text {
                *value = http::HeaderValue::from_str(&replaced).map_err(|_| denied())?;
                value.set_sensitive(true);
            }
        }
        Ok(request)
    }
}

impl WasiHttpHooks for Policy {
    fn send_request(
        &mut self,
        request: http::Request<WasiBody>,
        options: Option<RequestOptions>,
        fut: Box<dyn Future<Output = Result<(), wasmtime_wasi_http::Error>> + Send>,
    ) -> Box<
        dyn Future<
                Output = Result<
                    (
                        http::Response<WasiBody>,
                        Box<dyn Future<Output = Result<(), wasmtime_wasi_http::Error>> + Send>,
                    ),
                    wasmtime_wasi_http::Error,
                >,
            > + Send,
    > {
        _ = fut;
        let admitted = self.admit(request);
        let left = self.deadline.saturating_duration_since(Instant::now());
        Box::new(async move {
            use http_body_util::BodyExt;

            let request = admitted?;
            let mut options = options.unwrap_or_default();
            let cap = |t: Option<Duration>| Some(t.map_or(left, |t| t.min(left)));
            options.connect_timeout = cap(options.connect_timeout);
            options.first_byte_timeout = cap(options.first_byte_timeout);
            options.between_bytes_timeout = cap(options.between_bytes_timeout);
            let (response, io) =
                wasmtime_wasi_http::default_send_request(request, Some(options)).await?;
            Ok((
                response.map(BodyExt::boxed_unsync),
                Box::new(io) as Box<dyn Future<Output = _> + Send>,
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ishikari::secrets::Secret;

    fn policy(allowed: &[&str], secrets: &[(&str, &str, &[&str])]) -> Policy {
        Policy {
            allowed_hosts: allowed.iter().map(|h| h.to_string()).collect(),
            secrets: secrets
                .iter()
                .map(|(name, value, hosts)| {
                    (
                        name.to_string(),
                        BoundSecret {
                            value: Secret::new(*value),
                            hosts: hosts.iter().map(|h| h.to_string()).collect(),
                        },
                    )
                })
                .collect(),
            deadline: Instant::now() + Duration::from_secs(5),
        }
    }

    fn request(url: &str, authorization: Option<&str>) -> http::Request<WasiBody> {
        use http_body_util::{BodyExt, Empty};
        let mut builder = http::Request::get(url);
        if let Some(authorization) = authorization {
            builder = builder.header("authorization", authorization);
        }
        builder
            .body(
                Empty::<bytes::Bytes>::new()
                    .map_err(|never| match never {})
                    .boxed_unsync(),
            )
            .unwrap()
    }

    #[test]
    fn a_request_goes_to_allowed_hosts_only() {
        let policy = policy(&["api.example.com"], &[]);
        assert!(policy
            .admit(request("https://api.example.com/x", None))
            .is_ok());
        assert!(policy
            .admit(request("https://evil.example.com/x", None))
            .is_err());
    }

    #[test]
    fn a_secret_goes_in_headers_to_its_hosts() {
        let policy = policy(
            &["api.example.com", "other.example.com"],
            &[("TOKEN", "s3cret", &["api.example.com"])],
        );
        let admitted = policy
            .admit(request(
                "https://api.example.com/x",
                Some("Bearer {{secret:TOKEN}}"),
            ))
            .unwrap();
        assert_eq!(admitted.headers()["authorization"], "Bearer s3cret");
        assert!(policy
            .admit(request(
                "https://other.example.com/x",
                Some("Bearer {{secret:TOKEN}}")
            ))
            .is_err());
        assert!(policy
            .admit(request("https://api.example.com/{{secret:TOKEN}}", None))
            .is_err());
    }
}
