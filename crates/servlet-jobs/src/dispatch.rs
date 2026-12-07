//! Checkpoint and result for jobs that dispatch a non-replayable effect.

use sqlx::{Postgres, Transaction};

use crate::{Error, queue::mark_dispatched};

/// A checkpoint for this worker's current attempt.
pub struct DispatchCheckpoint {
    queue: String,
    id: i64,
    attempt: i32,
}

impl DispatchCheckpoint {
    pub(crate) fn new(queue: &str, id: i64, attempt: i32) -> Self {
        Self {
            queue: queue.to_owned(),
            id,
            attempt,
        }
    }

    /// Record that the effect may be dispatched, using a transaction from the
    /// same database as the worker pool.
    ///
    /// Dispatch only after both a true result and a confirmed commit. A false
    /// result means this attempt has expired, lost ownership, or already
    /// recorded its checkpoint. If the transaction rolls back, the attempt
    /// stays eligible for ordinary retry. A commit with an uncertain result
    /// must be treated as an error without dispatching.
    ///
    /// Call once for one external effect and do the I/O immediately after
    /// commit. The database records a possible send even if the worker stops
    /// between committing and calling the provider.
    pub async fn mark_dispatched(
        &self,
        transaction: &mut Transaction<'_, Postgres>,
    ) -> Result<bool, Error> {
        mark_dispatched(transaction, &self.queue, self.id, self.attempt).await
    }
}

/// The result of an attempt run with [Queue::run_with_dispatch].
///
/// [Queue::run_with_dispatch]: crate::Queue::run_with_dispatch
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DispatchOutcome {
    /// The handler completed its work.
    Completed,
    /// The handler could not confirm the external result. Keep the job for
    /// inspection without automatically retrying it.
    Unknown,
}
