//! Cron entries kept in SQLite: [`Crons<Sqlite>`](crate::Crons), and the cron task's reads and
//! slot inserts of them.
//!
//! The statements are Postgres's (`cron.rs`), in SQLite's terms. `updated_at` is the entry's
//! version, which a slot insert checks: each change moves it on by at least a microsecond, so two
//! changes in the same microsecond still differ. A slot is inserted in a `BEGIN IMMEDIATE`
//! transaction that first checks the entry is still as it was read; SQLite has one writer, so a
//! delete or pause can't come between the check and the insert, and none commits a slot after.

use super::{from_us, insert_row, json_text, now_us, us, Sqlite};
use crate::cron::{readable, CronRow, CronStore, Filter};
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

/// A row of `ishikari_crons`, or why it can't be read: its `args` or `tags` aren't the JSON they
/// should be (edited by hand), which leaves this entry out, as an unreadable pattern does, not
/// the others.
fn cron_row(row: &SqliteRow) -> Result<Result<CronRow, UnreadableCron>, sqlx::Error> {
    let name: String = row.try_get("name")?;
    let pattern: String = row.try_get("pattern")?;
    let updated_at = from_us(row.try_get("updated_at")?);
    let args: String = row.try_get("args")?;
    let tags: String = row.try_get("tags")?;
    let json = serde_json::from_str::<serde_json::Value>(&args)
        .and_then(|args| serde_json::from_str::<Vec<String>>(&tags).map(|tags| (args, tags)));
    let (args, tags) = match json {
        Ok(json) => json,
        Err(e) => {
            let error = crate::CronError {
                pattern,
                reason: format!("its args or tags can't be read: {e}"),
            };
            return Ok(Err(UnreadableCron::new(name, updated_at, error)));
        }
    };
    Ok(Ok(CronRow {
        name,
        pattern,
        timezone: row.try_get("timezone")?,
        worker: row.try_get("worker")?,
        args,
        queue: row.try_get("queue")?,
        priority: row.try_get("priority")?,
        max_attempts: row.try_get("max_attempts")?,
        tags,
        catch_up: row.try_get("catch_up")?,
        paused: row.try_get("paused")?,
        inserted_at: from_us(row.try_get("inserted_at")?),
        updated_at,
    }))
}

/// A row as a [`StoredCron`], or an error if it can't be read.
fn stored(row: &SqliteRow) -> Result<StoredCron, sqlx::Error> {
    cron_row(row)?
        .and_then(CronRow::read)
        .map_err(|u| sqlx::Error::Decode(Box::new(u.into_error())))
}

impl Crons<Sqlite> {
    /// Keep `entry`, replacing the one of its name; as on Postgres. Putting an entry as it
    /// already is changes nothing. A paused entry stays paused.
    pub async fn put(&self, entry: &CronEntry) -> Result<StoredCron, sqlx::Error> {
        let mut conn = self.storage.pool().acquire().await?;
        self.put_in(&mut conn, entry).await
    }

    /// `put` in the caller's transaction (`&mut tx`), so the entry is kept or not with the
    /// caller's own rows. While it's open, no node inserts any slot (SQLite has one writer).
    pub async fn put_in(
        &self,
        conn: &mut SqliteConnection,
        entry: &CronEntry,
    ) -> Result<StoredCron, sqlx::Error> {
        let set = PUT.map(|c| format!("{c} = excluded.{c}")).join(", ");
        let changed = PUT
            .map(|c| format!("c.{c} IS NOT excluded.{c}"))
            .join(" OR ");
        // One statement that always updates the row, so it's returned, moving `updated_at` only
        // on a change.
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

    /// Delete the entry `name`: whether there was one. Once this returns, no node inserts
    /// another of its slots (a job already inserted still runs).
    pub async fn delete(&self, name: &str) -> Result<bool, sqlx::Error> {
        let mut conn = self.storage.pool().acquire().await?;
        self.delete_in(&mut conn, name).await
    }

    /// `delete` in the caller's transaction (`&mut tx`). Once it commits, no node inserts
    /// another of the entry's slots; if it rolls back, those still due are inserted.
    pub async fn delete_in(
        &self,
        conn: &mut SqliteConnection,
        name: &str,
    ) -> Result<bool, sqlx::Error> {
        let deleted = sqlx::query("DELETE FROM ishikari_crons WHERE name = ?1")
            .bind(name)
            .execute(conn)
            .await?;
        Ok(deleted.rows_affected() > 0)
    }

    /// Pause the entry `name`: whether there is one. Once this returns, no node inserts another
    /// of its slots until it's resumed. Pausing a paused entry changes nothing.
    pub async fn pause(&self, name: &str) -> Result<bool, sqlx::Error> {
        let mut conn = self.storage.pool().acquire().await?;
        self.set_paused(&mut conn, name, true).await
    }

    /// `pause` in the caller's transaction (`&mut tx`).
    pub async fn pause_in(
        &self,
        conn: &mut SqliteConnection,
        name: &str,
    ) -> Result<bool, sqlx::Error> {
        self.set_paused(conn, name, true).await
    }

    /// Resume the entry `name`: whether there is one. It runs from now, as if it had just been
    /// put: none of the slots while it was paused is caught up.
    pub async fn resume(&self, name: &str) -> Result<bool, sqlx::Error> {
        let mut conn = self.storage.pool().acquire().await?;
        self.set_paused(&mut conn, name, false).await
    }

    /// `resume` in the caller's transaction (`&mut tx`).
    pub async fn resume_in(
        &self,
        conn: &mut SqliteConnection,
        name: &str,
    ) -> Result<bool, sqlx::Error> {
        self.set_paused(conn, name, false).await
    }

    /// Pause or resume: a new `updated_at` on a change, so a slot read before it isn't inserted
    /// and none from before it is caught up.
    async fn set_paused(
        &self,
        conn: &mut SqliteConnection,
        name: &str,
        paused: bool,
    ) -> Result<bool, sqlx::Error> {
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

    /// Insert the job of the entry `name` now, outside its schedule; as on Postgres. `None` if
    /// there's no such entry.
    pub async fn run_now(&self, name: &str) -> Result<Option<Inserted>, sqlx::Error> {
        let mut tx = self.storage.write_tx().await?;
        let inserted = self.run_now_in(&mut tx, name).await?;
        tx.commit().await?;
        Ok(inserted)
    }

    /// `run_now` in the caller's transaction (`&mut tx`).
    pub async fn run_now_in(
        &self,
        conn: &mut SqliteConnection,
        name: &str,
    ) -> Result<Option<Inserted>, sqlx::Error> {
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
        let row = cron_row(&row)?.map_err(|u| sqlx::Error::Decode(Box::new(u.into_error())))?;
        let now = Utc::now();
        let mut opts = crate::InsertOpts::new()
            .priority(row.priority)
            .meta(serde_json::json!({"cron": row.name, "slot": now.to_rfc3339(), "run_now": true}));
        for tag in row.tags {
            opts = opts.tag(tag);
        }
        let job =
            crate::insert::Row::stored(row.worker, row.args, row.queue, row.max_attempts, &opts);
        insert_row(conn, &job).await.map(Some)
    }

    /// The entry `name`, if there is one (and it can be read).
    pub async fn get(&self, name: &str) -> Result<Option<StoredCron>, sqlx::Error> {
        Ok(self
            .read(Filter::Name(name))
            .await?
            .into_iter()
            .find_map(Result::ok))
    }

    /// Every entry, by name. One that can't be read (edited by hand) is left out, with a
    /// warning.
    pub async fn list(&self) -> Result<Vec<StoredCron>, sqlx::Error> {
        Ok(readable(self.read(Filter::All).await?))
    }

    /// The entries whose name starts with `prefix` (case-sensitive), by name.
    pub async fn list_by_prefix(&self, prefix: &str) -> Result<Vec<StoredCron>, sqlx::Error> {
        Ok(readable(self.read(Filter::Prefix(prefix)).await?))
    }

    /// The entries tagged `tag`, by name.
    pub async fn list_by_tag(&self, tag: &str) -> Result<Vec<StoredCron>, sqlx::Error> {
        Ok(readable(self.read(Filter::Tag(tag)).await?))
    }

    /// Every entry, by name, with those that can't be read (edited by hand) as errors.
    pub async fn list_all(&self) -> Result<Vec<Result<StoredCron, UnreadableCron>>, sqlx::Error> {
        self.read(Filter::All).await
    }

    /// The entries `filter` picks, by name, each read or not.
    async fn read(
        &self,
        filter: Filter<'_>,
    ) -> Result<Vec<Result<StoredCron, UnreadableCron>>, sqlx::Error> {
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
        .fetch_all(self.storage.pool())
        .await?;
        rows.iter()
            .map(|row| Ok(cron_row(row)?.and_then(CronRow::read)))
            .collect()
    }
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

    #[tokio::test]
    async fn an_entry_whose_json_cant_be_read_leaves_only_itself_out() {
        let path = std::env::temp_dir().join(format!("ishikari-{}.db", uuid::Uuid::new_v4()));
        let sqlite = Sqlite::connect(path.to_str().unwrap()).await.unwrap();
        sqlite.migrate().await.unwrap();
        let crons = Crons::of(&sqlite);
        for name in ["bad", "good"] {
            let entry = CronEntry::new(name, "* * * * * *", &Tick).unwrap();
            crons.put(&entry).await.unwrap();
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

        sqlite.pool().close().await;
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
        }
    }
}
