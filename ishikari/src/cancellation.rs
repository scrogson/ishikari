//! Telling a running job to stop.
//!
//! Each run gets a [`CancellationToken`] in its [`Context`](crate::Context), cancelled when the
//! run should stop: its job was cancelled ([`Postgres::cancel_job`](crate::Postgres::cancel_job))
//! or moved on without it (rescued or retried), it ran past its worker's timeout, or its engine is
//! shutting down. A worker that checks it can stop cleanly, and pass it to the tasks it starts.

use std::sync::{Arc, OnceLock};

pub use tokio_util::sync::{CancellationToken, WaitForCancellationFuture};

/// Why a run's [`CancellationToken`] was cancelled.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CancelReason {
    /// The job was cancelled while it ran. Whatever the run returns is dropped.
    Cancelled,
    /// The job moved on without this run: it was rescued, retried or deleted. Whatever the run
    /// returns is dropped.
    Lost,
    /// The run went past its worker's [`timeout`](crate::Worker::timeout). Its future is dropped
    /// and the attempt fails with a timeout; the token tells the tasks it started.
    Timeout,
    /// The engine is shutting down. A run that then returns an error or [`Cancel`](crate::Cancel)
    /// is given back to its queue with the attempt refunded, as one still running when the grace
    /// period runs out is; one that completes or snoozes is recorded as usual.
    Shutdown,
}

/// A run's token and the reason it was cancelled, the first given.
#[derive(Clone, Debug, Default)]
pub(crate) struct Cancellation {
    token: CancellationToken,
    reason: Arc<OnceLock<CancelReason>>,
}

impl Cancellation {
    /// Cancel the run for `reason`, unless it already was (the first reason stays).
    pub(crate) fn cancel(&self, reason: CancelReason) {
        let _ = self.reason.set(reason);
        self.token.cancel();
    }

    pub(crate) fn reason(&self) -> Option<CancelReason> {
        self.reason.get().copied()
    }

    pub(crate) fn token(&self) -> &CancellationToken {
        &self.token
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_reason_stays() {
        let c = Cancellation::default();
        assert_eq!(c.reason(), None);
        assert!(!c.token().is_cancelled());
        c.cancel(CancelReason::Shutdown);
        c.cancel(CancelReason::Timeout);
        assert_eq!(c.reason(), Some(CancelReason::Shutdown));
        assert!(c.token().is_cancelled());
    }
}
