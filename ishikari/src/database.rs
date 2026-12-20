//! The databases jobs are kept in. Whatever takes the caller's connection or transaction
//! ([`insert`](crate::insert), [`insert_with`](crate::insert_with),
//! [`insert_all`](crate::insert_all), [`Pipeline::run`](crate::workflows::Pipeline::run),
//! [`Dag::run`](crate::workflows::Dag::run), [`Workflow::progress`](crate::Workflow::progress))
//! is generic over it, so it runs on that connection's database.

use crate::insert::Row;
use crate::workflows::store::Plan;
use crate::workflows::{Result, Workflow, WorkflowProgress};
use crate::{Inserted, Job};
use futures::future::BoxFuture;

/// A database jobs can be kept in: `sqlx::Postgres`, and `sqlx::Sqlite` with the `sqlite`
/// feature. A [`Backend`](crate::Backend)'s `Db` is one.
///
/// Sealed: its methods are ishikari's own. [`Saga`](crate::workflows::Saga)s,
/// [`Workflow::create`], [`Workflow::get`], [`Dependencies`](crate::Dependencies) and the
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

        /// The workflow `id` with each of its steps, in the order they were inserted.
        #[doc(hidden)]
        fn read_progress<'a>(
            conn: &'a mut Self::Connection,
            id: i64,
            schema: Option<&'a str>,
        ) -> BoxFuture<'a, Result<Option<WorkflowProgress>>>;
    }
}
