//! Bound recycling of completed checkouts and close interrupted ones.
use super::{Error, OperationFuture, PgConnection, PgPool, Postgres, pool::PoolConnection};
use tokio::time::{Instant, timeout_at};

/// Execute native PostgreSQL work with cancellation-safe checkout ownership.
///
/// Dropping an in-progress operation or unwinding its callback starts an
/// asynchronous SQLx close. The pool permit stays held until the close finishes.
/// A completed callback returns its result while the connection recycles in
/// the background within the pool's acquisition allowance. Closing the pool
/// discards a connection still recycling.
///
/// Use an outer timeout to set a deadline for acquisition and execution.
/// Transactions started in the callback borrow the guarded connection. A
/// cancelled operation can still have committed on the server.
///
/// ```no_run
/// use servlet::sql::{self, PgPool};
///
/// async fn count(pool: &PgPool) -> Result<i64, sql::Error> {
///     sql::with_connection(pool, |connection| {
///         Box::pin(sql::query_scalar("SELECT count(*) FROM orders").fetch_one(connection))
///     })
///     .await
/// }
/// ```
pub async fn with_connection<T, F>(pool: &PgPool, operation: F) -> Result<T, Error>
where
    T: Send,
    F: for<'connection> FnOnce(&'connection mut PgConnection) -> OperationFuture<'connection, T>
        + Send,
{
    let mut lease = Lease::new(pool.acquire().await?);
    let result = operation(lease.connection()).await;
    lease.recycle(pool);
    result
}

pub(super) struct Lease {
    connection: PoolConnection<Postgres>,
    reusable: bool,
}

impl Lease {
    pub(super) fn new(connection: PoolConnection<Postgres>) -> Self {
        Self {
            connection,
            reusable: false,
        }
    }

    pub(super) fn connection(&mut self) -> &mut PgConnection {
        &mut self.connection
    }

    pub(super) fn recycle(mut self, pool: &PgPool) {
        self.reusable = true;
        // In SQLx 0.9.1 this takes the socket and its permit out of the checkout.
        // Dropping the return future closes that socket and restores the permit.
        let returning = self.connection.return_to_pool();
        // A caller-owned pool with a native minimum can start SQLx maintenance
        // when this empty checkout drops. The old socket and permit are in returning.
        drop(self);
        let closing = pool.close_event();
        // Check after registering the listener in case closure raced registration.
        if pool.is_closed() {
            return;
        }

        let deadline = Instant::now() + pool.options().get_acquire_timeout();
        tokio::spawn(async move {
            tokio::select! {
                biased;
                () = closing => {}
                _ = timeout_at(deadline, returning) => {}
            }
        });
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if !self.reusable {
            self.connection.close_on_drop();
        }
    }
}
