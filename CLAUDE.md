# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Development Commands

Tasks are [mise](https://mise.jdx.dev) file tasks in `.mise/tasks`:

- `mise run dev` - format, lint, test
- `mise run build`, `mise run check`, `mise run clippy`, `mise run fmt`, `mise run clean`
  (each for `ishikari-wasm` too)
- `mise run test [filter]` - all tests (`--watch` to re-run on change)
- `mise run pg:start` / `pg:stop` - the local Postgres in `.postgres` (the `DATABASE_URL` in
  `mise.toml`); `mise run db:setup` creates the dev database
- `mise run demo` - the admin demo (`ishikari-admin/examples/demo.rs`)
- `mise run wasm:demo` - the admin with uploaded node types (`ishikari-wasm/examples/admin.rs`)
- `mise run wasm:fixtures` - build ishikari-wasm's test modules (needs `wasm32-wasip2`)
- `mise run wasm:js-runtime` - build ishikari-wasm's JavaScript runtime (`js-runtime.wasm`)
- `mise run version:patch|minor|major` - bump and sync the crates' versions
- `mise run publish --dry-run` - check the crates package; `mise run publish` publishes them

### Tests

Integration tests (`ishikari/tests`, `ishikari-admin/tests`, `ishikari-wasm/tests`) run against a real Postgres: each
test migrates a schema of its own (`ishikari_t_*`) and drops it at the end. They use
`ISHIKARI_TEST_DATABASE_URL`, else `DATABASE_URL`; without either they fail loudly, and
`ISHIKARI_SKIP_DB_TESTS=1` skips them. Helpers are in `ishikari/tests/common/mod.rs`
(`TestDb`, `eventually`). Fix a bug by writing the failing test first.

`tests/only-ishikari` is a workspace member (`publish = false`) whose only dependency is
`ishikari`: the macros must compile there, so their expansion names `::ishikari::__private`,
never `serde`, `typetag` or `async_trait`.

## Project Architecture

A workspace of four crates, and `ishikari-wasm` in a workspace of its own:

- `ishikari` - the library
- `ishikari-macros` - `#[ishikari::job]` and `#[ishikari::worker]` (syn 2)
- `ishikari-cli` - `ishikari generate migration|version`
- `ishikari-admin` - the dashboard: an axum router a host mounts behind its own auth, as
  standalone pages or inside the host's layout (`Layout`, `app_with_layout`). Its CSS is built
  from `styles/` (`mise run admin:css`) into `assets/admin.css` (with themes) and
  `assets/admin-embed.css` (no themes, for a host's layout); both are committed. Its scripts
  are plain JS with no build step: `assets/admin.js` (graphs, tooltips...) and
  `assets/builder.js`, the definition editor's workflow builder (HTML nodes, SVG edges, a
  `<canvas>` minimap), which lays nodes out with admin.js's `window.ikGraph`. Its Node types
  page uploads the host's node modules (`AppState::with_node_modules`), its script editor
  (`/node-types/script`) writes, test-runs and saves scripts, and its job form
  (`/node-types/job`) inserts a module's `ModuleJob`. Its Secrets page sets and deletes the
  host's secrets and the hosts each is bound to (`AppState::with_secrets`), never showing a
  value. Its Schedules page lists the cron entries kept in the database
  (`ishikari::Crons`), with their next and last run, pauses, resumes, runs now and deletes them
  and, with node modules, schedules a module. Its Queues pages pause and resume queues.
- `ishikari-wasm` - `WasmModules`, node types uploaded as WebAssembly components (wasmtime,
  the `ishikari:node` world in `wit/node.wit`) or as TypeScript/JavaScript scripts, each call
  in a sandbox with its module's grants and limits. A script's types are stripped by swc
  (`src/typescript.rs`), on a thread of its own once `src/nesting.rs` has bounded how deep it
  nests, and it runs on `js-runtime.wasm`, a Boa component (`script-node`
  world) built from `js-runtime/` by `mise run wasm:js-runtime` and committed. Its own
  workspace and lockfile: wasmtime needs Rust 1.97, the workspace's MSRV is 1.94 (sqlx 0.9's). Its tests
  upload `tests/fixtures/testkit-v*.wasm` (committed; rebuilt by `mise run wasm:fixtures`).

### Core components (`ishikari/src`)

- **`engine.rs`**:
  - `Engine`/`EngineBuilder` start the queues, stager, heartbeat, rescuer, resolver, pruner,
    cron task and the listener (`LISTEN` on `{schema}.ishikari_insert`, waking queues);
  - `Engine::shutdown(grace)` stops them all.
- **`engine/postgres.rs`**: `Postgres`, the storage (it carries the schema). Every job statement
  is here:
  - claiming (none from a paused queue: `pause_queue`, `resume_queue`);
  - outcome writes, fenced on `state = 'executing' AND claims = $n` (each claim counts one);
  - staging;
  - rescue;
  - give-back;
  - releasing workflow dependents on completion, and cascading failures;
  - saga rollback (`postgres/saga.rs`), in the transaction that ends a saga's job;
  - failing a definition run (`postgres/runs.rs`) when its node's job is discarded or cancelled,
    and running it again on a retry;
  - `retry_job` and `cancel_job`;
  - pruning;
  - releasing unique keys.
- **`database.rs`**: `JobDatabase`, sealed (`sqlx::Postgres`, `sqlx::Sqlite`): the database of
  a caller's connection or transaction, which `insert*`, `Pipeline::run`, `Dag::run`,
  `Saga::run` and `Workflow::progress` are generic over. Its crate-internal `Store` inserts job
  rows, a workflow's `Plan` and a saga's `SagaPlan`, and reads progress; Postgres's impl is in
  `workflows/store.rs`, SQLite's in `sqlite/workflows.rs` (sagas: `sqlite/sagas.rs`).
- **`backend.rs`**: the `Backend` trait (`type Db: JobDatabase`): the statements the engine, queues, stager, rescuer and pruner run, plus the
  Postgres-shaped services (`listen`, `start_resolver`, `run_crons`). Sealed. `Engine`, `Queue`
  and `Stager` are plain types: they hold an `Arc<dyn Storage>`, `Storage` being the crate-internal,
  object-safe form of `Backend` (`BoxFuture`s; every `Backend` is one), so a host has one `Engine`
  whichever backend it starts. Database generics are only on what takes the caller's transaction
  (`insert*`, workflow `run`); `Engine::insert`/`insert_with` insert on its own pool.
- **`sqlite.rs`, `sqlite/schema.sql`** (feature `sqlite`): the second backend, for one host. Timestamps
  are integer microseconds, arrays and objects JSON text, `ishikari_schema` keeps the Postgres
  version the schema matches (`PRAGMA user_version` is the host's); waking queues watches `PRAGMA data_version`. The core job
  statements, the engine's own crons (`cron::CronStore`) and `Crons` entries (`sqlite/crons.rs`;
  each slot checked and inserted in one `BEGIN IMMEDIATE` transaction).
  `sqlite/workflows.rs`: pipelines and DAGs (a step's end releases, cancels or revives the
  steps waiting for it, and finishes its workflow, in the `BEGIN IMMEDIATE` transaction that
  writes it) and the resolver's sweep. `sqlite/sagas.rs`: sagas, moved on and rolled back in
  that same transaction (Postgres's `saga.rs`, statement for statement), swept by the resolver,
  and `Sqlite::cancel_saga`. Definition runs and secrets stay Postgres-only (their types take
  Postgres connections). Multi-statement writes, and claims, use
  `Sqlite::write_tx`. `ishikari/tests/backends.rs` runs each scenario on every backend.
- **`queue.rs`**: a loop per queue, claiming on each poll, when the engine's listener wakes it, and
  as slots free up while jobs wait. It tracks running jobs in a `JoinSet` (which bounds
  concurrency) and drains on stop. Each run's `CancellationToken` (`cancellation.rs`, in its
  `Context`) is cancelled when its job moves on (checked each interval), at its timeout and on
  shutdown, where a run that then fails is given back.
- **`insert.rs`**: `insert`, `insert_with`, `insert_all`, `InsertOpts`, `Unique`, `Inserted`.
- **`cron.rs`**: `Cron` entries, inserted once per slot through a unique key. `Crons`
  (`Crons::new(pg_pool)`, or `Crons::of(&backend)`; its pool erased, its statements in
  `database::sealed::Store`) keeps entries in `ishikari_crons` (`CronEntry` to put, `StoredCron`
  read back), put, paused and deleted while engines run (`*_in` in the caller's transaction):
  each cron check (`Checks`) reads them again and runs them beside the engine's own, none
  before its `updated_at`, each slot inserted under a shared lock on its row (`SKIP LOCKED`: a
  row a transaction holds waits for the next check) so no slot follows a delete or pause;
  while they can't be read, those read last are tried. `CatchUp` picks which missed slots are
  inserted: for an entry the node hadn't read (put, changed or resumed),
  those due by its first check or its last that failed to read them, whenever the entry
  committed (a slot due after that check is on time, even for an entry committed late). A slot it
  couldn't insert is owed, and tried again. One named as an engine's own is ignored.
- **`stager.rs`**: moves due scheduled and retryable jobs to available.
- **`model.rs`**: `Job` and `JobState`, which decodes the enum from any schema.
- **`migrations.rs`, `../migrations/v0N.sql`**: the versioned schema SQL; the CLI writes it into
  hosts' migrations.
- **`workflows/`**:
  - `Pipeline`, `Dag`, `Saga`, sharing `step.rs`, where a step gives its job as a row (`pending`
    when it has upstreams; saga compensations parked `pending` until their rollback releases
    them);
  - `Workflow::progress`;
  - `store.rs`: the `Plan` a workflow is inserted from (the steps' rows and upstreams), and
    Postgres's `JobDatabase` statements (a saga's `SagaPlan` too).
- **`dependencies/`**: dependency rows and the `DependencyResolver`, a safety-net sweep for
  workflows, sagas and definition runs a job left behind (one rescued and discarded).
- **`execution/`**: workflow definitions run by the admin (YAML/JSON node graphs): `NodeTypes`
  runs their nodes by the host's registered types, then its `NodeModules` (uploaded types, at
  the version uploaded last before the run was created, kept in the run's `module_versions`
  once a node first runs it). `ModuleJob` runs a module as a plain job, through `NodeJobs`,
  keeping its version in its job's `meta`.
- **`secrets/`**: the host's secrets, read by name from a backend it picks (`Secrets`;
  `SecretStore` for one the admin writes to): `PostgresSecrets` (encrypted with the host's key,
  `ishikari_secrets`), `EnvSecrets`, `MemorySecrets`, each kept with the hosts it's bound to.
  Rust nodes read them from their context. Modules never read a value: `host.secret` gives
  those granted (`ModuleGrants::secrets`) as placeholders, `{{secret:NAME}}`, which
  `host.fetch` (`ishikari-wasm/src/sandbox.rs`) replaces in a request's headers, to the
  secret's hosts only.

### Job lifecycle

1. A job is inserted, optionally in the caller's transaction:
   - `available`, or `scheduled` for later;
   - `pending` for a workflow step waiting on its upstreams.
2. A queue claims it: `executing`, `attempt + 1`, with the node appended to `attempted_by`.
3. The run's outcome is one of:
   - `completed`, which releases its dependents and completes the workflow when it was the
     last step;
   - `retryable` with an error record;
   - `discarded` on the last attempt, which cancels its dependents and fails the workflow;
   - `cancelled`;
   - snoozed back to `scheduled`.
4. A job whose node stops heartbeating is rescued after `node_timeout`. Shutdown gives
   interrupted jobs back with the attempt refunded.
5. Finished jobs are pruned after `prune_after`.

### Schema

Each version adds to the last; never edit a released version's SQL in a way that changes what
it creates.
- v01: `ishikari_jobs`
- v02: workflows
- v03: dependencies, saga steps
- v04: definitions, runs, node executions
- v05: nodes, unique keys, error records, the `pending` state
- v06: notify when jobs become available (insert or update), the staging index, saga step indexes
- v07: saga rollbacks in progress moved off dependency chains (data only)
- v08: node modules (node types uploaded through the admin)
- v09: secrets (kept encrypted, and those modules are granted)
- v10: jobs' claims, counted, which fence a run's outcome; the hosts secrets are bound to; the
  versions of modules runs keep
- v11: cron entries kept in the database (`ishikari_crons`)
- v12: paused queues (`ishikari_queues`), which claims skip
- v13: job outputs (`ishikari_jobs.output`, written on completion)

The installed version is the comment on `ishikari_jobs`. A new version means a new
`migrations/v0N.sql` and a bump of `CURRENT_VERSION`.

### Key design patterns

- **Type-safe job serialization**: jobs serialize as `Box<dyn Worker>` using typetag for dynamic
  dispatch.
- **Shared state**: the engine's `with_state` value is available to workers via
  `Context::state`.
- **Backoff**: Fixed, Linear, Exponential, ExponentialJitter or Custom.
- **Postgres is the coordinator**: `SKIP LOCKED` claims, claim fencing, unique indexes (cron
  slots, unique jobs) and advisory locks (the resolver). No leader election.
