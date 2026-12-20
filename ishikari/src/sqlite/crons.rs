//! Cron entries kept in SQLite: the statements of [`Crons`](crate::Crons) (in `Store` for
//! `sqlx::Sqlite`), and the cron task's reads and slot inserts of them.
//!
//! The statements are Postgres's (`cron.rs`), in SQLite's terms. `updated_at` is the entry's
//! version, which a slot insert checks: each change moves it on by at least a microsecond, so two
//! changes in the same microsecond still differ. A slot is inserted in a `BEGIN IMMEDIATE`
//! transaction that first checks the entry is still as it was read; SQLite has one writer, so a
//! delete or pause can't come between the check and the insert, and none commits a slot after.

use super::{from_us, insert_row, json_text, now_us, us, Sqlite};
use crate::cron::{CronRow, CronStore, Filter, ReadCrons};
use crate::{CronEntry, Crons, Inserted, StoredCron, UnreadableCron};
use chrono::{DateTime, Utc};
use sqlx::sqlite::SqliteRow;
use sqlx::{Row, SqliteConnection};

/// The columns of `ishikari_crons`, as `cron_row` reads them.
const COLUMNS: &str = "name, pattern, timezone, worker, args, queue, priority, max_attempts, \
    tags, catch_up, paused, inserted_at, updated_at";

/// The columns a put sets, and so compares to tell a change.
const PUT: [&str; 9] = [
    "pattern",
    "timezone",
    "worker",
    "args",
    "queue",
    "priority",
    "max_attempts",
    "tags",
    "catch_up",
];

/// A row of `ishikari_crons`, or why it can't be read: a column that isn't what it should be
/// (edited by hand: `args` or `tags` that aren't JSON, a number that's text), which leaves this
/// entry out, as an unreadable pattern does, not the others.
fn cron_row(row: &SqliteRow) -> Result<CronRow, UnreadableCron> {
    decode_row(row).map_err(|reason| {
        let text = |column: &str| row.try_get::<String, _>(column).ok();
        let name = text("name").unwrap_or_else(|| "<unreadable name>".into());
        let updated_at = row
            .try_get::<i64, _>("updated_at")
            .map(from_us)
            .unwrap_or(DateTime::UNIX_EPOCH);
        let error = crate::CronError {
            pattern: text("pattern").unwrap_or_default(),
            reason: format!("its row can't be read: {reason}"),
        };
        UnreadableCron::new(name, updated_at, error)
    })
}

/// Microseconds as a time, or why not: one out of range (edited by hand) isn't clamped to a
/// time the entry would wait for forever, but makes the row unreadable.
fn time(us: i64, column: &str) -> Result<DateTime<Utc>, String> {
    DateTime::from_timestamp_micros(us).ok_or_else(|| format!("{column}: {us} is out of range"))
}

fn decode_row(row: &SqliteRow) -> Result<CronRow, String> {
    let json = |column: &str| -> Result<String, String> {
        row.try_get(column).map_err(|e| format!("{column}: {e}"))
    };
    let args = serde_json::from_str(&json("args")?).map_err(|e| format!("args: {e}"))?;
    let tags = serde_json::from_str(&json("tags")?).map_err(|e| format!("tags: {e}"))?;
    let get = |column: &'static str| move |e: sqlx::Error| format!("{column}: {e}");
    Ok(CronRow {
        name: row.try_get("name").map_err(get("name"))?,
        pattern: row.try_get("pattern").map_err(get("pattern"))?,
        timezone: row.try_get("timezone").map_err(get("timezone"))?,
        worker: row.try_get("worker").map_err(get("worker"))?,
        args,
        queue: row.try_get("queue").map_err(get("queue"))?,
        priority: row.try_get("priority").map_err(get("priority"))?,
        max_attempts: row.try_get("max_attempts").map_err(get("max_attempts"))?,
        tags,
        catch_up: row.try_get("catch_up").map_err(get("catch_up"))?,
        paused: row.try_get("paused").map_err(get("paused"))?,
        inserted_at: time(
            row.try_get("inserted_at").map_err(get("inserted_at"))?,
            "inserted_at",
        )?,
        updated_at: time(
            row.try_get("updated_at").map_err(get("updated_at"))?,
            "updated_at",
        )?,
    })
}

/// A row as a [`StoredCron`], or an error if it can't be read.
fn stored(row: &SqliteRow) -> Result<StoredCron, sqlx::Error> {
    cron_row(row)
        .and_then(CronRow::read)
        .map_err(|u| sqlx::Error::Decode(Box::new(u.into_error())))
}

/// Refuse a schema: SQLite has none.
fn no_schema(schema: Option<&str>) -> Result<(), sqlx::Error> {
    match schema {
        Some(schema) => Err(sqlx::Error::Configuration(
            format!(
                "SQLite has no schemas, so cron entries can't be kept in {schema:?}: use a \
                 database file of its own"
            )
            .into(),
        )),
        None => Ok(()),
    }
}

/// Keep `entry`, replacing the one of its name (`Crons::put`): one statement that always
/// updates the row, so it's returned, moving `updated_at` only on a change.
pub(super) async fn put(
    conn: &mut SqliteConnection,
    schema: Option<&str>,
    entry: &CronEntry,
) -> Result<StoredCron, sqlx::Error> {
    no_schema(schema)?;
    let set = PUT.map(|c| format!("{c} = excluded.{c}")).join(", ");
    let changed = PUT
        .map(|c| format!("c.{c} IS NOT excluded.{c}"))
        .join(" OR ");
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "INSERT INTO ishikari_crons AS c (name, pattern, timezone, worker, args, queue, \
             priority, max_attempts, tags, catch_up, inserted_at, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?11) \
         ON CONFLICT (name) DO UPDATE SET {set}, \
             updated_at = CASE WHEN {changed} \
                 THEN max(excluded.updated_at, c.updated_at + 1) ELSE c.updated_at END \
         RETURNING {COLUMNS}"
    )))
    .bind(&entry.name)
    .bind(&entry.schedule.pattern)
    .bind(entry.schedule.timezone.name())
    .bind(entry.worker)
    .bind(json_text(&entry.args)?)
    .bind(&entry.queue)
    .bind(entry.priority)
    .bind(entry.max_attempts)
    .bind(json_text(&entry.tags)?)
    .bind(entry.catch_up.as_str())
    .bind(now_us())
    .fetch_one(&mut *conn)
    .await?;
    stored(&row)
}

pub(super) async fn delete(
    conn: &mut SqliteConnection,
    schema: Option<&str>,
    name: &str,
) -> Result<bool, sqlx::Error> {
    no_schema(schema)?;
    let deleted = sqlx::query("DELETE FROM ishikari_crons WHERE name = ?1")
        .bind(name)
        .execute(conn)
        .await?;
    Ok(deleted.rows_affected() > 0)
}

/// Pause or resume: a new `updated_at` on a change, so a slot read before it isn't inserted
/// and none from before it is caught up.
pub(super) async fn set_paused(
    conn: &mut SqliteConnection,
    schema: Option<&str>,
    name: &str,
    paused: bool,
) -> Result<bool, sqlx::Error> {
    no_schema(schema)?;
    let updated = sqlx::query(
        "UPDATE ishikari_crons SET paused = ?2, \
             updated_at = CASE WHEN paused <> ?2 THEN max(?3, updated_at + 1) \
                 ELSE updated_at END \
         WHERE name = ?1",
    )
    .bind(name)
    .bind(paused)
    .bind(now_us())
    .execute(conn)
    .await?;
    Ok(updated.rows_affected() > 0)
}

/// Insert the job of the entry `name` now, outside its schedule (`Crons::run_now`).
pub(super) async fn run_now(
    conn: &mut SqliteConnection,
    schema: Option<&str>,
    name: &str,
) -> Result<Option<Inserted>, sqlx::Error> {
    no_schema(schema)?;
    // As stored, read or not: the job doesn't need the pattern.
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM ishikari_crons WHERE name = ?1"
    )))
    .bind(name)
    .fetch_optional(&mut *conn)
    .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let row = cron_row(&row).map_err(|u| sqlx::Error::Decode(Box::new(u.into_error())))?;
    let now = Utc::now();
    let mut opts = crate::InsertOpts::new()
        .priority(row.priority)
        .meta(serde_json::json!({"cron": row.name, "slot": now.to_rfc3339(), "run_now": true}));
    for tag in row.tags {
        opts = opts.tag(tag);
    }
    let job = crate::insert::Row::stored(row.worker, row.args, row.queue, row.max_attempts, &opts);
    insert_row(conn, &job).await.map(Some)
}

/// The entries `filter` picks, by name, each read or not.
pub(super) async fn read(
    conn: &mut SqliteConnection,
    schema: Option<&str>,
    filter: Filter<'_>,
) -> ReadCrons {
    no_schema(schema)?;
    // Not `LIKE` for a prefix: SQLite's ignores ASCII case.
    let (clause, value) = match filter {
        Filter::All => ("?1 IS NULL", None),
        Filter::Name(name) => ("name = ?1", Some(name)),
        Filter::Prefix(prefix) => ("substr(name, 1, length(?1)) = ?1", Some(prefix)),
        Filter::Tag(tag) => (
            "EXISTS (SELECT 1 FROM json_each(tags) WHERE value = ?1)",
            Some(tag),
        ),
    };
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {COLUMNS} FROM ishikari_crons WHERE {clause} ORDER BY name"
    )))
    .bind(value)
    .fetch_all(conn)
    .await?;
    Ok(rows
        .iter()
        .map(|row| cron_row(row).and_then(CronRow::read))
        .collect())
}

impl CronStore for Sqlite {
    async fn insert_cron_row(&self, row: crate::insert::Row) -> Result<Inserted, sqlx::Error> {
        let mut conn = self.pool().acquire().await?;
        insert_row(&mut conn, &row).await
    }

    async fn read_stored_crons(
        &self,
    ) -> Result<Vec<Result<StoredCron, UnreadableCron>>, sqlx::Error> {
        Crons::of(self).read(Filter::All).await
    }

    /// Insert the job of `slot` as long as the entry is still as it was read (not deleted,
    /// changed or paused since), checked under the write lock, which a delete or pause waits for.
    async fn insert_stored_slot(
        &self,
        cron: &StoredCron,
        slot: DateTime<Utc>,
    ) -> Result<Option<Inserted>, sqlx::Error> {
        let mut tx = self.write_tx().await?;
        let current: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM ishikari_crons WHERE name = ?1 AND updated_at = ?2 AND paused = 0",
        )
        .bind(cron.name())
        .bind(us(cron.updated_at()))
        .fetch_optional(&mut *tx)
        .await?;
        if current.is_none() {
            return Ok(None);
        }
        let inserted = insert_row(&mut tx, &cron.slot_row(slot)).await?;
        tx.commit().await?;
        Ok(Some(inserted))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[ishikari::job]
    struct Tick;

    #[ishikari::worker]
    impl crate::Worker for Tick {
        async fn perform(&self, _: crate::Context) -> crate::PerformResult {
            crate::Complete::default().into()
        }
    }

    /// A fresh, migrated database file, and its path to remove.
    /// A database file's files, removed when dropped, even when a test panics.
    struct Files(std::path::PathBuf);

    impl Drop for Files {
        fn drop(&mut self) {
            for suffix in ["", "-wal", "-shm"] {
                let _ = std::fs::remove_file(format!("{}{suffix}", self.0.display()));
            }
        }
    }

    /// A fresh, migrated database file.
    async fn open() -> (Sqlite, Files) {
        let path = std::env::temp_dir().join(format!("ishikari-{}.db", uuid::Uuid::new_v4()));
        let files = Files(path.clone());
        let sqlite = Sqlite::connect(path.to_str().unwrap()).await.unwrap();
        sqlite.migrate().await.unwrap();
        (sqlite, files)
    }

    async fn close(sqlite: Sqlite, files: Files) {
        sqlite.pool().close().await;
        drop(files);
    }

    /// Run `sql` on `sqlite` past the table's checks, as a hand edit could.
    async fn edit_by_hand(sqlite: &Sqlite, sql: &str) {
        let mut conn = sqlite.pool().acquire().await.unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "PRAGMA ignore_check_constraints = ON; {sql}; PRAGMA ignore_check_constraints = OFF"
        )))
        .execute(&mut *conn)
        .await
        .unwrap();
    }

    fn entry(name: &str) -> CronEntry {
        CronEntry::new(name, "* * * * * *", &Tick).unwrap()
    }

    async fn jobs(sqlite: &Sqlite) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM ishikari_jobs")
            .fetch_one(sqlite.pool())
            .await
            .unwrap()
    }

    /// The entry `name` as the cron task reads it.
    async fn read_as_the_task_does(sqlite: &Sqlite, name: &str) -> StoredCron {
        sqlite
            .read_stored_crons()
            .await
            .unwrap()
            .into_iter()
            .filter_map(Result::ok)
            .find(|c| c.name() == name)
            .unwrap()
    }

    #[tokio::test]
    async fn an_entry_read_before_a_delete_pause_or_change_inserts_nothing_after_it() {
        let (sqlite, files) = open().await;
        let crons = Crons::of(&sqlite);
        let slot = "2030-01-01T00:00:00Z".parse::<DateTime<Utc>>().unwrap();
        type Change = fn(&Crons) -> futures::future::BoxFuture<'_, ()>;
        let changes: [(&str, Change); 3] = [
            ("deleted", |c| {
                Box::pin(async { assert!(c.delete("e").await.unwrap()) })
            }),
            ("paused", |c| {
                Box::pin(async { assert!(c.pause("e").await.unwrap()) })
            }),
            ("changed", |c| {
                Box::pin(async {
                    c.put(&entry("e").priority(2)).await.unwrap();
                })
            }),
        ];
        for (what, change) in changes {
            crons.delete("e").await.unwrap();
            crons.put(&entry("e")).await.unwrap();
            let read = read_as_the_task_does(&sqlite, "e").await;
            change(&crons).await;
            let before = jobs(&sqlite).await;
            let inserted = sqlite.insert_stored_slot(&read, slot).await.unwrap();
            assert!(inserted.is_none(), "{what}: no slot after it");
            assert_eq!(jobs(&sqlite).await, before, "{what}: no job");
        }

        // As it is, it inserts, once.
        crons.delete("e").await.unwrap();
        crons.put(&entry("e")).await.unwrap();
        let read = read_as_the_task_does(&sqlite, "e").await;
        let first = sqlite.insert_stored_slot(&read, slot).await.unwrap();
        assert!(matches!(first, Some(Inserted::New(_))));
        let again = sqlite.insert_stored_slot(&read, slot).await.unwrap();
        assert!(matches!(again, Some(Inserted::Duplicate(_))));
        close(sqlite, files).await;
    }

    #[tokio::test]
    async fn an_entry_whose_column_cant_be_read_leaves_only_itself_out() {
        let (sqlite, files) = open().await;
        let crons = Crons::of(&sqlite);
        for name in ["bad", "good"] {
            crons.put(&entry(name)).await.unwrap();
        }
        // The table refuses it.
        let set_text = "UPDATE ishikari_crons SET max_attempts = 'abc' WHERE name = 'bad'";
        assert!(sqlx::query(set_text).execute(sqlite.pool()).await.is_err());
        edit_by_hand(&sqlite, set_text).await;

        let all = crons.list_all().await.unwrap();
        assert_eq!(all.len(), 2);
        let bad = all[0].as_ref().unwrap_err();
        assert_eq!(bad.name(), "bad");
        assert!(
            bad.error().reason.contains("max_attempts"),
            "{}",
            bad.error()
        );
        assert_eq!(all[1].as_ref().unwrap().name(), "good");
        let names: Vec<_> = crons
            .list()
            .await
            .unwrap()
            .into_iter()
            .map(|c| c.name().to_string())
            .collect();
        assert_eq!(names, ["good"]);
        let stored = sqlite.read_stored_crons().await.unwrap();
        assert_eq!(stored.iter().filter(|c| c.is_ok()).count(), 1);
        assert!(crons.delete("bad").await.unwrap());
        close(sqlite, files).await;
    }

    #[tokio::test]
    async fn an_entry_whose_json_cant_be_read_leaves_only_itself_out() {
        let (sqlite, files) = open().await;
        let crons = Crons::of(&sqlite);
        for name in ["bad", "good"] {
            crons.put(&entry(name)).await.unwrap();
        }
        // Not JSON at all is refused.
        let refused = sqlx::query("UPDATE ishikari_crons SET args = 'not json' WHERE name = 'bad'")
            .execute(sqlite.pool())
            .await;
        assert!(refused.is_err());
        sqlx::query("UPDATE ishikari_crons SET tags = '[1]' WHERE name = 'bad'")
            .execute(sqlite.pool())
            .await
            .unwrap();

        let all = crons.list_all().await.unwrap();
        assert_eq!(all.len(), 2);
        assert_eq!(all[0].as_ref().unwrap_err().name(), "bad");
        assert_eq!(all[1].as_ref().unwrap().name(), "good");
        let stored = sqlite.read_stored_crons().await.unwrap();
        assert_eq!(stored.iter().filter(|c| c.is_ok()).count(), 1);
        assert!(crons.get("bad").await.unwrap().is_none());
        assert!(crons.delete("bad").await.unwrap());
        close(sqlite, files).await;
    }

    #[tokio::test]
    async fn an_entry_whose_time_is_out_of_range_leaves_only_itself_out() {
        let (sqlite, files) = open().await;
        let crons = Crons::of(&sqlite);
        for name in ["bad", "good"] {
            crons.put(&entry(name)).await.unwrap();
        }
        // Past chrono's last time, which `i64` microseconds reach.
        edit_by_hand(
            &sqlite,
            "UPDATE ishikari_crons SET updated_at = 9223372036854775807 WHERE name = 'bad'",
        )
        .await;

        let all = crons.list_all().await.unwrap();
        assert_eq!(all.len(), 2);
        let bad = all[0].as_ref().unwrap_err();
        assert_eq!(bad.name(), "bad");
        assert!(bad.error().reason.contains("updated_at"), "{}", bad.error());
        assert_eq!(all[1].as_ref().unwrap().name(), "good");
        let stored = sqlite.read_stored_crons().await.unwrap();
        assert_eq!(stored.iter().filter(|c| c.is_ok()).count(), 1);
        close(sqlite, files).await;
    }
}
