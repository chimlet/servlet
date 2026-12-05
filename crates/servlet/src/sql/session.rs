//! Explicit PostgreSQL-side bounds complement client cancellation and request budgets.
use super::PgError;
use std::time::Duration;

/// Session policies applied to every new managed connection, including replacements.
///
/// Values must be whole milliseconds in 1 ms..=24 hours. The managed path does not
/// disable these limits. Native connection changes are an explicit escape hatch.
#[derive(Clone, Copy, Debug)]
pub struct PgSession {
    /// Maximum execution time for an individual statement (default 15 seconds).
    pub statement_timeout: Duration,
    /// Maximum wait for a lock (default two seconds).
    pub lock_timeout: Duration,
    /// Terminate a session left idle inside a transaction (default 30 seconds).
    pub idle_transaction_timeout: Duration,
}
impl Default for PgSession {
    fn default() -> Self {
        Self {
            statement_timeout: Duration::from_secs(15),
            lock_timeout: Duration::from_secs(2),
            idle_transaction_timeout: Duration::from_secs(30),
        }
    }
}
impl PgSession {
    pub(super) fn settings(self) -> [(&'static str, u128); 3] {
        [
            ("statement_timeout", self.statement_timeout.as_millis()),
            ("lock_timeout", self.lock_timeout.as_millis()),
            (
                "idle_in_transaction_session_timeout",
                self.idle_transaction_timeout.as_millis(),
            ),
        ]
    }

    pub(super) fn validate(self) -> Result<(), PgError> {
        if [
            self.statement_timeout,
            self.lock_timeout,
            self.idle_transaction_timeout,
        ]
        .iter()
        .any(|duration| {
            duration.as_millis() == 0
                || *duration > Duration::from_secs(86400)
                || duration.subsec_nanos() % 1_000_000 != 0
        }) {
            return Err(PgError::Configuration);
        }
        Ok(())
    }
}
