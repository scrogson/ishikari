//! A worker: `perform` does what its args' `op` says. `fanout` enqueues a `module:send-email`
//! job per item of `items`, which the host inserts with the run's outcome.

use serde_json::{Value, json};

// `generate_all`: the bindings of `wasi:http`, which the world imports, too.
wit_bindgen::generate!({
    path: "../../../wit-jobs",
    world: "ishikari:jobs/worker",
    generate_all,
});

use ishikari::jobs::client::{self, Workflow};
use ishikari::jobs::log::{Level, log};
use ishikari::jobs::types::{InsertError, InsertOpts, NewJob};
use ishikari::jobs::{job, secrets};

struct Fanout;

impl Guest for Fanout {
    async fn perform(info: JobInfo, args: String) -> Result<Outcome, String> {
        let args: Value = serde_json::from_str(&args).map_err(|e| e.to_string())?;
        match args["op"].as_str().unwrap_or_default() {
            "fanout" => {
                let items = args["items"].as_array().cloned().unwrap_or_default();
                if items.is_empty() {
                    return Ok(Outcome::Cancel(Some("nothing to send".into())));
                }
                for item in &items {
                    client::enqueue(&email(item)).map_err(describe)?;
                }
                log(
                    Level::Info,
                    &format!("job {} enqueued {}", info.id, items.len()),
                );
                Ok(Outcome::Complete(Some(format!(
                    "fanned out {}",
                    items.len()
                ))))
            }
            "pipeline" => {
                let steps = vec![email(&json!("first")), email(&json!("second"))];
                client::start_workflow("emails", &Workflow::Pipeline(steps), None)
                    .map_err(describe)?;
                Ok(Outcome::Complete(None))
            }
            "info" => Ok(Outcome::Complete(Some(
                json!({
                    "id": info.id,
                    "attempt": info.attempt,
                    "queue": info.queue,
                    "has_time": job::remaining() > 0,
                    "stopping": job::stopping(),
                    "secret": secrets::get("TOKEN").ok(),
                })
                .to_string(),
            ))),
            "snooze" => Ok(Outcome::Snooze(30)),
            "fail" => {
                // Enqueued, then dropped: the run fails.
                client::enqueue(&email(&json!("lost"))).map_err(describe)?;
                Err("asked to fail".into())
            }
            "spin" => loop {
                std::hint::black_box(());
            },
            op => Err(format!("unknown op {op:?}")),
        }
    }
}

fn email(to: &Value) -> NewJob {
    NewJob {
        worker: "module:send-email".into(),
        args: json!({ "to": to }).to_string(),
        opts: InsertOpts {
            queue: None,
            priority: None,
            schedule_in: None,
            schedule_at: None,
            max_attempts: Some(5),
            tags: vec!["fanout".into()],
            meta: None,
            unique: None,
        },
    }
}

fn describe(error: InsertError) -> String {
    match error {
        InsertError::Denied(why) => format!("denied: {why}"),
        InsertError::Invalid(why) => format!("invalid: {why}"),
        InsertError::TooMany => "too many inserts".into(),
        InsertError::Storage(why) => format!("storage: {why}"),
    }
}

export!(Fanout);
