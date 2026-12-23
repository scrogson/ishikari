//! The databases jobs are kept in. Whatever takes the caller's connection or transaction
//! ([`insert`](crate::insert), [`insert_with`](crate::insert_with),
//! [`insert_all`](crate::insert_all), [`Pipeline::run`](crate::workflows::Pipeline::run),
//! [`Dag::run`](crate::workflows::Dag::run), [`Saga::run`](crate::workflows::Saga::run),
//! [`Workflow::progress`](crate::Workflow::progress))
//! is generic over it, so it runs on that connection's database.

use crate::cron::{Filter, ReadCrons};
use crate::insert::Row;
use crate::workflows::store::{Plan, SagaPlan};
use crate::workflows::{Result, Workflow, WorkflowProgress};
use crate::{CronEntry, Inserted, Job, StoredCron};
use futures::future::BoxFuture;

/// A database jobs can be kept in: `sqlx::Postgres`, and `sqlx::Sqlite` with the `sqlite`
/// feature. A [`Backend`](crate::Backend)'s `Db` is one.
///
/// Sealed: its methods are ishikari's own. [`Workflow::create`], [`Workflow::get`],
/// [`Dependencies`](crate::Dependencies) and the
/// [`DependencyResolver`](crate::dependencies::DependencyResolver) are Postgres's alone.
pub trait JobDatabase: sqlx::Database + sealed::Store {}

impl<D: sqlx::Database + sealed::Store> JobDatabase for D {}

pub(crate) mod sealed {
    use super::*;

    /// The statements of a [`JobDatabase`](super::JobDatabase).
    pub trait Store: sqlx::Database {
        /// Insert a job row into `schema` (or the connection's search path).
        #[doc(hidden)]
        fn insert_row<'a>(
            conn: &'a mut Self::Connection,
            schema: Option<&'a str>,
            row: Row,
        ) -> BoxFuture<'a, std::result::Result<Inserted, sqlx::Error>>;

        /// Insert job rows, all or none; unique duplicates are skipped. Returns those inserted.
        #[doc(hidden)]
        fn insert_rows<'a>(
            conn: &'a mut Self::Connection,
            schema: Option<&'a str>,
            rows: Vec<Row>,
        ) -> BoxFuture<'a, std::result::Result<Vec<Job>, sqlx::Error>>;

        /// Insert the workflow and its steps, all or none (in a transaction, or a savepoint of
        /// the caller's).
        #[doc(hidden)]
        fn insert_plan(conn: &mut Self::Connection, plan: Plan) -> BoxFuture<'_, Result<Workflow>>;

        /// Insert the saga: its workflow, its steps' jobs (each waiting for the one before it),
        /// their compensations (parked) and its saga steps, all or none.
        #[doc(hidden)]
        fn insert_saga(
            conn: &mut Self::Connection,
            plan: SagaPlan,
        ) -> BoxFuture<'_, Result<Workflow>>;

        /// The workflow `id` with each of its steps, in the order they were inserted.
        #[doc(hidden)]
        fn read_progress<'a>(
            conn: &'a mut Self::Connection,
            id: i64,
            schema: Option<&'a str>,
        ) -> BoxFuture<'a, Result<Option<WorkflowProgress>>>;

        /// Keep a cron entry (`Crons::put`).
        #[doc(hidden)]
        fn put_cron<'a>(
            conn: &'a mut Self::Connection,
            schema: Option<&'a str>,
            entry: &'a CronEntry,
        ) -> BoxFuture<'a, std::result::Result<StoredCron, sqlx::Error>>;

        /// Delete a cron entry: whether there was one.
        #[doc(hidden)]
        fn delete_cron<'a>(
            conn: &'a mut Self::Connection,
            schema: Option<&'a str>,
            name: &'a str,
        ) -> BoxFuture<'a, std::result::Result<bool, sqlx::Error>>;

        /// Pause or resume a cron entry: whether there is one.
        #[doc(hidden)]
        fn set_cron_paused<'a>(
            conn: &'a mut Self::Connection,
            schema: Option<&'a str>,
            name: &'a str,
            paused: bool,
        ) -> BoxFuture<'a, std::result::Result<bool, sqlx::Error>>;

        /// Insert a cron entry's job now (`Crons::run_now`).
        #[doc(hidden)]
        fn run_cron_now<'a>(
            conn: &'a mut Self::Connection,
            schema: Option<&'a str>,
            name: &'a str,
        ) -> BoxFuture<'a, std::result::Result<Option<Inserted>, sqlx::Error>>;

        /// The cron entries `filter` picks, by name, each read or not.
        #[doc(hidden)]
        fn read_crons<'a>(
            conn: &'a mut Self::Connection,
            schema: Option<&'a str>,
            filter: Filter<'a>,
        ) -> BoxFuture<'a, ReadCrons>;
    }
}
