# Ishikari

Background jobs for Rust, stored in Postgres, or SQLite on a single machine. Jobs are rows, so
you insert them in the same transaction as your own writes, and they survive restarts, deploys
and crashed nodes.

- **Workers** are plain structs with `#[ishikari::job]` and `#[ishikari::worker]`.
- **Queues** run a set number of jobs at once, with retries, backoff and per-job timeouts.
- **Reliable across restarts:**
  - every node heartbeats;
  - jobs left running by a node that stopped are given back to their queue;
  - a graceful shutdown waits for running jobs, then returns the rest.
- **Inserts** take options: a time to run, priority, tags, meta, a schema and uniqueness.
  `insert_all` inserts a batch in one statement.
- **Unique jobs** are unique by worker, queue and some or all arguments, optionally within a
  period. Duplicates return the existing job.
- **Cron** runs jobs on a crontab schedule in any time zone, each slot exactly once however
  many nodes run, with no leader election. Entries given to the engine are fixed; `Crons` keeps
  others in the database, put, paused, run now and deleted while it runs (by your users, or
  your agents), in your own transaction if you like. Each picks what's caught up after an
  outage: every missed slot, the latest, or none.
- **Workflows:**
  - pipelines, DAGs and sagas with compensation;
  - each is inserted atomically;
  - steps start the moment their upstreams complete;
  - a failure cancels everything downstream;
  - progress can be read step by step.
- **Pruning** deletes finished jobs after a retention period.
- **Admin dashboard** (`ishikari-admin`): an axum router you mount inside your app, behind your
  own auth.

PostgreSQL 12 or later (or SQLite, with the `sqlite` feature), and Rust 1.94 or later (sqlx 0.9).

## Install

```toml
[dependencies]
ishikari = "0.8"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

The macros need nothing else: no `serde`, `typetag` or `async-trait` of your own.

### The schema

Write ishikari's tables into your migrations with the CLI:

```bash
cargo install ishikari-cli
ishikari generate migration                         # all versions, public schema
ishikari generate migration --database-url $DATABASE_URL   # only what your database lacks
ishikari generate migration --schema tenant_a       # a schema of its own
sqlx migrate run
```

Or apply it from code, which suits tests and apps without a migration tool:

```rust
ishikari::migrations::migrate(&pool, "public").await?;
```

The installed version is recorded as the comment on `ishikari_jobs`, so upgrades only add
what's missing.

## Workers

```rust
use ishikari::prelude::*;

#[ishikari::job]
struct SendWelcome {
    user_id: i64,
}

#[ishikari::worker(queue = "email", max_attempts = 5, timeout = "30s")]
impl Worker for SendWelcome {
    async fn perform(&self, ctx: Context) -> PerformResult {
        let mailer = ctx.state::<Mailer>()?;
        mailer.welcome(self.user_id).await?;
        Complete::default().into()
    }
}
```

`perform` can complete the job, cancel it (`Cancel::default().message(..)`), snooze it
(`Snooze(seconds)`), or return an error to retry it with the worker's backoff. A panic counts as
an error. Any of `queue`, `max_attempts`, `timeout`, `backoff` and `unique` can also be written
as methods in the impl.

## Inserting jobs

```rust
use ishikari::{InsertOpts, Unique};

// With the worker's defaults, inside your own transaction.
let mut tx = pool.begin().await?;
// ... your writes ...
ishikari::insert(SendWelcome { user_id }, &mut *tx).await?;
tx.commit().await?;

// With options: in an hour, unless one for this user is already waiting or running.
let inserted = ishikari::insert_with(
    SendWelcome { user_id },
    InsertOpts::new()
        .schedule_in(std::time::Duration::from_secs(3600))
        .unique(Unique::new().args(["user_id"])),
    &pool,
)
.await?;
if inserted.is_duplicate() { /* already queued */ }
```

`Unique::new().period(Duration::from_secs(3600)).all_states()` means "at most once per hour".

## Running jobs

```rust
use ishikari::{Cron, Engine, Postgres, Queue};
use std::{sync::Arc, time::Duration};

let engine = Engine::builder("my-app")
    .with_state(Arc::new(Mailer::new()))
    .with_queue(Queue::builder("default").concurrency(10))
    .with_queue(Queue::builder("email").concurrency(2))
    .cron(Cron::new("daily-digest", "0 7 * * *", || DailyDigest)?
        .timezone(ishikari::chrono_tz::America::Chicago))
    .start(Postgres::new(pool.clone()));

// Schedules made at run time, kept in the database (schema v11): every engine picks them up on
// its next cron check, with no restart. The admin's Schedules page lists and deletes them.
let crons = ishikari::Crons::new(pool.clone());
crons.put(&ishikari::CronEntry::new("team-7:digest", "30 8 * * 1-5", &DailyDigest)?
    .catch_up(ishikari::CatchUp::Latest)) // after downtime, one late digest, not one per slot
    .await?;
crons.pause("team-7:digest").await?; // or put_in / delete_in in your own transaction
crons.delete("team-7:digest").await?;

// On SIGTERM: wait up to 25 s for running jobs, give the rest back.
let report = engine.shutdown(Duration::from_secs(25)).await;
```

The builder also sets:
- `schema`;
- `node_name`, `heartbeat_interval`, `node_timeout`, `rescue_interval` (rescue of jobs whose node
  stopped);
- `stager_interval`;
- `cron_interval`, `cron_catch_up`;
- `resolver_interval`;
- `prune_after` (7 days by default) and `no_pruning`;
- `listen`.

A queue starts a job as soon as there's room for it. The engine listens (`LISTEN`, on one of the
pool's connections) for jobs becoming available and wakes their queue, and a slot whose job
finishes is refilled at once while jobs are waiting. Each queue's `interval` (1 s) is a fallback
poll. Behind PgBouncer in transaction mode, where `LISTEN` doesn't work, set `.listen(false)`:
queues then rely on polling.

`engine.retry_job(id)` and `engine.cancel_job(id, reason)` act on single jobs, workflow steps
included.

`engine.pause_queue("mail")` stops every node claiming the queue's jobs until
`engine.resume_queue("mail")`: they wait, available, and jobs already running finish. The pause is
kept in the database (schema v12), so it holds across nodes and restarts; `Postgres` has the same
calls, with `is_queue_paused` and `paused_queues`, for an app instance that runs no engine.

### SQLite

For one machine (an embedded or desktop app, a CLI, tests, a small deployment), the `sqlite`
feature stores jobs in a file instead:

```toml
ishikari = { version = "0.9", features = ["sqlite"] }
```

```rust
use ishikari::{Engine, Queue, Sqlite};

let sqlite = Sqlite::connect("jobs.db").await?; // or "sqlite::memory:" in tests
sqlite.migrate().await?;

let engine = Engine::builder("my-app")
    .with_queue(Queue::builder("default").concurrency(10))
    .start(sqlite.clone());

engine.insert(SendWelcome { user_id: 42 }).await?;
// or in your own transaction, on the same file:
let mut tx = sqlite.pool().begin_with("BEGIN IMMEDIATE").await?;
ishikari::insert(SendWelcome { user_id: 42 }, &mut *tx).await?;
tx.commit().await?;
```

Workers, retries, scheduling, unique jobs, pausing, rescue, crons (`Crons::of(&sqlite)`),
pipelines, DAGs and sagas work as on Postgres. Several processes on one machine can share the
file; a fleet of machines should use Postgres (SQLite has one writer, on one disk). A queue
finds new jobs by watching the file (`PRAGMA data_version`) rather than through `LISTEN`.

- `Sqlite::connect` turns on WAL, a busy timeout, foreign keys and `synchronous = NORMAL`. If
  you pass your own pool to `Sqlite::new`, give it the same settings. Without them, writes
  under load wait on the disk and time out.
- Begin your own write transactions with `BEGIN IMMEDIATE`. A plain `BEGIN` that reads before
  it writes can fail with `SQLITE_BUSY` when another connection writes first.
- Not on SQLite: the admin dashboard, definition runs, uploaded node types and secrets, which
  take a Postgres pool, and schemas (`EngineBuilder::schema`). Use a file of its own instead.

## Workflows

```rust
use ishikari::workflows::{Dag, Workflow};

let workflow = Dag::new("prepare-town")
    .add("directory", ImportDirectory { town })
    .add_after("sources", FindSources { town }, ["directory"])
    .add_after("listings", CheckListings { town }, ["directory"])
    .add("hero", DrawHero { town })
    .run(&mut *tx)          // the whole workflow, or none of it
    .await?;

let progress = Workflow::progress(&pool, workflow.id, None).await?;
for step in progress.unwrap().steps {
    println!("{}: {:?} ({} attempts)", step.name, step.state, step.attempt);
}
```

`Pipeline` chains steps in order. A `Saga` runs a compensation for each completed step, last
first, when a later one fails or the saga is cancelled; the rollback starts in the transaction
that ends the failed step, and a failed compensation doesn't stop the rest. Steps wait in the
`pending` state until their upstreams complete. If a step fails for good, its dependents are
cancelled and the workflow fails; retrying the step brings them back.

## Admin dashboard

```rust
let admin = ishikari_admin::app(
    ishikari_admin::AppState::new(pool.clone()).with_base_path("/jobs"),
);
let app = Router::new()
    .nest("/jobs", admin)
    .layer(axum::middleware::from_fn(require_admin)); // your auth
```

Actions a browser sends from another site (cross-origin POSTs and PUTs) are refused; who may
use the dashboard is your auth's call. Serving it on 127.0.0.1 with no auth (as the
`ishikari-admin` binary does) isn't enough on its own: wrap it in `ishikari_admin::local_only`,
which answers only requests for `localhost`, `127.0.0.1` or `[::1]`, so a site pointing its
own name at 127.0.0.1 can't reach it.

Each page is a standalone page with its own sidebar and light/dark theme. To show the pages inside
your app's admin instead (your header, navigation and theme), implement `Layout` and
build the router with `app_with_layout`:

```rust
use ishikari_admin::{embed_stylesheet_href, Layout, Page};

struct MyAdmin;

impl Layout for MyAdmin {
    // `parts` is the request: its extensions carry what your auth middleware put there.
    fn render(&self, parts: &Parts, page: Page) -> Response {
        let Some(user) = parts.extensions.get::<User>() else {
            return StatusCode::UNAUTHORIZED.into_response();
        };
        // Your page, with in <head> your theme, htmx 2 and
        // <link rel="stylesheet" href="{embed_stylesheet_href(&page.base_path)}">,
        // and in your main area `page.nav_html()` (the dashboard's sections) and `page.body`.
        my_admin_page(user, &page.title, &page.nav_html(), &page.body)
    }
}

let admin = ishikari_admin::app_with_layout(
    ishikari_admin::AppState::new(pool.clone()).with_base_path("/jobs"),
    MyAdmin,
);
```

The embed stylesheet has the dashboard's components (classes prefixed `ik-`) and the Tailwind
utilities its pages use: no theme, nothing on `:root`, and a reset only inside the dashboard, so
it doesn't touch the rest of your page. htmx fragments (the tables and counts that refresh in
place) never go through the layout.

### Running definitions

The Definitions pages keep workflow definitions: YAML node graphs, imported or drawn in the
builder. **Run** inserts one as a workflow with a step per node, each an
`ishikari::execution::NodeJob` in the `workflows` queue that waits on its upstreams.

The node types are yours. Register each in a `NodeTypes`: a `NodeSpec` (its name, palette
category, description, inputs and outputs) and a `NodeHandler` that runs it. Give its catalog to
the dashboard, and run the queue in an engine whose state is a `NodeJobs` of it (an engine of its
own when your workers have a state of their own):

```rust
use ishikari::execution::{NodeJob, NodeJobs, NodeSpec, NodeTypes, SchemaField};

let types = NodeTypes::new(pool.clone()).register(
    NodeSpec::new("slack/post")
        .category("chat")
        .description("Post a message to a channel")
        .input("channel", SchemaField::string().required())
        .input("text", SchemaField::string().required())
        .output("ts", SchemaField::string()),
    SlackPost, // your NodeHandler
);

let admin = ishikari_admin::app(
    ishikari_admin::AppState::new(pool.clone()).with_node_types(types.catalog()),
);
let definitions = Engine::builder("definitions")
    .with_state(Arc::new(NodeJobs::new(types)))
    .with_queue(Queue::builder(NodeJob::QUEUE))
    .start(Postgres::new(pool.clone()));
```

The builder's palette offers the catalog, and saving or importing a definition with a node of
another type is refused. With no catalog the palette is empty (a node's type is typed in) and
any type is saved.

For each node, `NodeTypes` resolves its inputs (`{{inputs.name}}`, `{{nodes.id.field}}`) against
the run's inputs, where a declared input left out takes its `default`, and the outputs of the
nodes before it. A node whose `when` is falsy (false, null, 0, `""`, `"false"`, `"0"`) or doesn't
resolve is skipped, and the nodes after it run; a skipped node's outputs are null. It records
each node's inputs, output and duration, completes the run with the definition's outputs once
every node has completed or been skipped, and fails it when a node fails its last attempt. A
node of a type neither registered nor uploaded fails its run without retrying.

A node's job that ends any other way, timed out, panicking, cancelled, or rescued from a stopped
node and discarded, records its node failed with the job's error and fails its run too, whatever
the runner. Retrying the job runs the run again.

To run nodes some other way, implement `NodeRunner` and give it to `NodeJobs` instead.

### Node types uploaded as WebAssembly or scripts

With [`ishikari-wasm`](ishikari-wasm/README.md), your operators also add node types while the
app runs: WebAssembly components, from any language that targets the component model, or
scripts in TypeScript or JavaScript, written in the dashboard. Each runs in a sandbox. Give its
`WasmModules` to your `NodeTypes` and to the dashboard:

```rust
use ishikari_wasm::WasmModules;

let modules = Arc::new(WasmModules::new(pool.clone()));
let types = NodeTypes::new(pool.clone()).modules(modules.clone()); // and .register(...)
let state = ishikari_admin::AppState::new(pool.clone())
    .with_node_types(types.catalog())
    .with_node_modules(modules);
```

The Node types page uploads a module with the hosts it may reach and its timeout and memory
limit, or writes a script in its editor, test-running it before saving it. The palette offers
the modules after your registered types. Uploading a name again makes its next version; a run
uses the version uploaded last before it was created, and keeps it for all its nodes and retries.

A module also runs as a plain job, `ModuleJob::new("send-invoice", json!({ .. }))`, its args the
module's inputs, in the `modules` queue of an engine whose state is the `NodeJobs` of those node
types; operators insert one from the Node types page too (Run as job). What it returns completes the job, `{"snooze": seconds}` snoozes it and
`{"cancel": "why"}` cancels it. See [docs/wasm-nodes.md](docs/wasm-nodes.md) for the design.

### Secrets

Nodes read your secrets (API keys, tokens) by name rather than in their inputs, which are stored
with their runs and jobs. The backend is yours to pick, an `ishikari::secrets::Secrets`:
`PostgresSecrets` keeps them beside your jobs (schemas v09 and v10), each value encrypted with your key
(XChaCha20-Poly1305), which isn't stored; `EnvSecrets` reads environment variables; Vault,
OpenBao or a cloud's secret manager is an implementation of the trait.

```rust
use ishikari::secrets::{PostgresSecrets, SecretKey};

// 32 bytes as base64 (`openssl rand -base64 32`); the id is kept with each secret.
let key = SecretKey::from_base64("2026-10", &std::env::var("ISHIKARI_SECRET_KEY")?)?;
let secrets = Arc::new(PostgresSecrets::new(pool.clone(), key));
let modules = Arc::new(WasmModules::new(pool.clone()).secrets(secrets.clone()));
let types = NodeTypes::new(pool.clone())
    .modules(modules.clone())
    .secrets(secrets.clone());
let state = ishikari_admin::AppState::new(pool.clone())
    .with_node_types(types.catalog())
    .with_node_modules(modules)
    .with_secrets(secrets);
```

A node registered in Rust reads any of them, `ctx.secret("stripe/api-key").await?`. A module
never reads a value. It's given a placeholder for each secret it was granted on upload,
`secret("stripe/api-key")` is `{{secret:stripe/api-key}}`, and the host puts the value in its
place in a request's headers, only in a request to one of the hosts the secret is bound to
(`api.stripe.com`), over https; anywhere else, the request fails. Plain http carries a secret
only to a loopback address (`127.0.0.1`), and goes around any proxy.

```js
const response = await fetch("https://api.stripe.com/v1/charges", {
  headers: { authorization: `Bearer ${secret("stripe/api-key")}` },
});
```

The dashboard's Secrets page sets and deletes them, and the hosts each is bound to, never
showing a value, with the modules granted each (`SecretStore::set` and `SecretStore::bind`;
for `EnvSecrets`, `{PREFIX}{NAME}_HOSTS`, split by commas). To change keys, give the new key
and the old one (`.old_key(old)`), then `secrets.rotate().await?`.

### Theming

The dashboard takes its colors from your CSS variables, so it matches your app without setup.
Each token takes the first of these that your page sets:

1. `--ik-<token>`: just the dashboard's;
2. `--<token>`: shadcn/ui's names (`--primary`, `--card`, `--border`, `--radius`...);
3. `--color-<token>`: your Tailwind theme's colors (`--color-primary`...);
4. daisyUI 5's (`--color-base-100`, `--color-base-content`, `--color-error`, `--radius-box`...);
5. a neutral default, light or dark by the page's `color-scheme`.

The tokens: `background`, `foreground`, `card`, `card-foreground`, `muted`, `muted-foreground`,
`accent`, `border`, `input`, `primary`, `primary-foreground`, `ring`, `success`, `warning`,
`info`, `destructive`, `violet` and `radius`. Values are whole colors (`oklch(...)`, `#hex`),
not shadcn's older bare HSL numbers; set `--ik-*` where yours are those. They're read where
they're used, so a theme set on any ancestor (`.dark`, `data-theme`) applies. To restyle only the
dashboard:

```css
.ishikari-admin {
  --ik-primary: oklch(0.6 0.17 150);
  --ik-radius: 0.375rem;
}
```

The standalone pages work the same way, following the system's light or dark mode unless the
theme toggle picks one.

## Development

Tests run against a real Postgres. Each test makes and drops a schema of its own.

```bash
export ISHIKARI_TEST_DATABASE_URL=postgres://postgres:postgres@localhost/ishikari_test
cargo test --workspace
```

Without a database URL the database tests fail loudly; set `ISHIKARI_SKIP_DB_TESTS=1` to
skip them. `ishikari-wasm` is a workspace of its own (wasmtime needs Rust 1.97):

```bash
cargo test --manifest-path ishikari-wasm/Cargo.toml
```

## Crates

- `ishikari`: the library.
- `ishikari-macros`: `#[ishikari::job]` and `#[ishikari::worker]`.
- `ishikari-cli`: `ishikari generate migration` and `ishikari generate version`.
- `ishikari-admin`: the dashboard.
- `ishikari-wasm`: node types uploaded as WebAssembly components or written as scripts.

## License

MIT
