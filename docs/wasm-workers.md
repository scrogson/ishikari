# WebAssembly workers (prototype)

Status: prototype. `ishikari-wasm::jobs` runs components of the `ishikari:jobs/worker` world
([`ishikari-wasm/wit-jobs/jobs.wit`](../ishikari-wasm/wit-jobs/jobs.wit)) on WASI 0.3, without
a database. Nothing inserts what they enqueue yet, and no job runs them yet: see "Not yet".

Where [wasm-nodes.md](wasm-nodes.md)'s modules are workflow nodes (JSON in, JSON out), a worker
is a job's code: it sees the job it runs, returns a typed outcome, and asks for more work.

## The interface

`ishikari:jobs@0.1.0`:

- `types`: `job-info` (a read-only `Job`), `outcome` (`complete`, `cancel`, `snooze`),
  `new-job` with `insert-opts` and `unique`, `insert-error`.
- `job`: `remaining()` (milliseconds before the deadline) and `stopping()`.
- `client`: `enqueue(new-job)` and `start-workflow(name, pipeline | dag, metadata)` buffer work
  that the host inserts with the run's outcome, so a failed run inserts nothing; `insert` and
  `state` (`async func`s, for components with no run) aren't served yet.
- `log`, and `secrets.get(name)`: a placeholder, `{{secret:NAME}}`, as for node modules.
- `wasi:http/client@0.3.0`, behind `jobs::Policy` (a `WasiHttpHooks`): the module's allowed
  hosts, placeholders replaced in headers to the hosts their secret is bound to only, and the
  run's remaining time as its timeouts.

`world worker` exports `perform: async func(job: job-info, args: json) -> result<outcome, string>`.
`world producer` imports only `client`, for components in other runtimes.

## The host

`WorkerHost::shared()` has one engine (component-model async, epoch interruption) and a linker
of WASI 0.2 and 0.3, `wasi:http` 0.3 and `ishikari:jobs`. `load(bytes)` compiles a worker;
`perform(worker, job, grants, secrets, stopping)` runs it in a fresh store, within its
`WorkerGrants` (workers and queues it may enqueue to, `max_inserts`, hosts, secrets, timeout,
memory), and returns `Performed`: the outcome or error, what it enqueued, and its logs.
`Performed::status()` is the job's `PerformResult`. The guest yields on every epoch tick
(10ms), so its timeout is wall clock even while it spins.

## A worker in Rust

`ishikari-wasm/tests/fixtures/fanout`, built for `wasm32-wasip3` (Rust 1.100) with
`wit-bindgen` 0.64.1 by `mise run wasm:fixtures`:

```rust
wit_bindgen::generate!({ path: "wit-jobs", world: "ishikari:jobs/worker", generate_all });

impl Guest for Fanout {
    async fn perform(info: JobInfo, args: String) -> Result<Outcome, String> {
        // ...
        client::enqueue(&new_job).map_err(describe)?;
        Ok(Outcome::Complete(Some("fanned out".into())))
    }
}
```

## Not yet

- A `ComponentWorker` job (as `ModuleJob`), running uploaded worker modules from
  `ishikari_node_modules`, and the admin's upload accepting either world.
- Inserting `Performed::enqueued` in the transaction that records the outcome: a change to
  `Postgres::complete`, `cancel` and `snooze` (`Complete::then_insert`).
- `client.insert` and `client.state`, which need the host's pool.
- A response size cap (`max_http_response_bytes`) and redacting secrets in responses.
- stdout and stderr into the logs; the pooling allocator.
