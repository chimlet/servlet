//! A lazy, single-connection LISTEN resource with explicit resubscription boundaries.

#[path = "listener_connection.rs"]
mod connection;

use super::{PgConfig, PgError, config::valid_duration};
use crate::{setup::SetupContext, task::Shutdown};
pub use connection::PgNotification;
use connection::{Connector, Subscription};
use std::{
    fmt,
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};
use tokio::{
    sync::Mutex,
    time::{Instant, sleep_until, timeout},
};

/// An observed notification or state change from a managed PostgreSQL listener.
///
/// LISTEN/NOTIFY is transient. A gap means the application may have missed
/// notifications, including while the listener is re-establishing the subscription.
#[non_exhaustive]
pub enum PgListenEvent {
    /// The first LISTEN command succeeded.
    Connected,
    /// A notification received on the current connection.
    Notification(PgNotification),
    /// The subscription was interrupted. Notifications may have been lost.
    Gap,
    /// The LISTEN command succeeded again following a gap. Nothing was replayed.
    Reconnected,
    /// A connection or subscription attempt failed. Details are kept private.
    ConnectionFailed,
}

impl fmt::Debug for PgListenEvent {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Connected => "Connected",
            Self::Notification(_) => "Notification([redacted])",
            Self::Gap => "Gap",
            Self::Reconnected => "Reconnected",
            Self::ConnectionFailed => "ConnectionFailed",
        })
    }
}

/// A managed subscription to one PostgreSQL channel.
///
/// Clones share one connection, one subscription, and one sequence of events.
/// Use a single consuming task. No connection is opened until the first poll.
#[derive(Clone)]
pub struct PgNotifications(Arc<Listener>);

impl fmt::Debug for PgNotifications {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PgNotifications")
            .finish_non_exhaustive()
    }
}

impl PgNotifications {
    /// Await the next event, or return `None` after shutdown is requested.
    ///
    /// An attempt follows `Gap` or `ConnectionFailed` on a later call,
    /// after the configured retry delay. Each attempt includes resubscribing.
    /// Cancelling a pending wait discards its socket. If it was already subscribed,
    /// the next call reports a gap before trying to reconnect.
    /// An external caller holding a previously polled future must poll or drop it
    /// during shutdown. Use a supervised task for automatic cancellation.
    pub async fn next(&self) -> Option<PgListenEvent> {
        let listener = &self.0;
        tokio::select! {
            biased;
            () = listener.shutdown.cancelled() => None,
            event = listener.next() => Some(event),
        }
    }
}

struct Listener {
    connector: Connector,
    shutdown: Shutdown,
    command: Box<str>,
    connection_in_use: Arc<AtomicBool>,
    connect_timeout: Duration,
    retry_delay: Duration,
    state: Mutex<State>,
}

struct State {
    listening: Option<Subscription>,
    gap_pending: bool,
    connected_once: bool,
    retry_at: Instant,
}

impl Listener {
    async fn next(&self) -> PgListenEvent {
        let mut state = self.state.lock().await;
        if let Some(mut listener) = state.listening.take() {
            // The pending future owns the socket. Cancellation drops it and
            // leaves the gap marker for the next call.
            state.gap_pending = true;
            if let Some(notification) = listener.next().await {
                state.listening = Some(listener);
                state.gap_pending = false;
                return PgListenEvent::Notification(notification);
            }
        }
        if std::mem::take(&mut state.gap_pending) {
            state.retry_at = Instant::now() + self.retry_delay;
            return PgListenEvent::Gap;
        }

        sleep_until(state.retry_at).await;
        let attempt = timeout(
            self.connect_timeout,
            self.connector
                .subscribe(&self.command, self.connection_in_use.clone()),
        )
        .await;

        if let Ok(Some(listener)) = attempt {
            state.listening = Some(listener);
            let event = if state.connected_once {
                PgListenEvent::Reconnected
            } else {
                PgListenEvent::Connected
            };
            state.connected_once = true;
            event
        } else {
            state.retry_at = Instant::now() + self.retry_delay;
            PgListenEvent::ConnectionFailed
        }
    }
}

impl SetupContext {
    /// Own a lazy PostgreSQL LISTEN resource for one channel.
    ///
    /// Use a channel of 1 to 63 UTF-8 bytes without control characters. Retry
    /// delays must be positive and at most 24 hours. Connection attempts,
    /// including the LISTEN command, use `config.limits.acquire_timeout`.
    ///
    /// The resource uses the explicit TLS and session settings in `config`,
    /// with one dedicated connection and no idle or age reaping. It opens
    /// on the first [`PgNotifications::next`] call and does not gate readiness.
    /// It shares the application's shutdown and drops its socket during cleanup.
    /// The configured channel name can appear in the driver's opt-in debug logs.
    pub fn postgres_listener(
        &mut self,
        name: impl Into<String>,
        config: PgConfig,
        channel: &str,
        retry_delay: Duration,
    ) -> Result<PgNotifications, PgError> {
        if !(1..=63).contains(&channel.len())
            || channel.chars().any(char::is_control)
            || !valid_duration(retry_delay)
        {
            return Err(PgError::Configuration);
        }
        let connect_timeout = config.limits.acquire_timeout;
        let connection_in_use = Arc::new(AtomicBool::new(false));
        let listener = Arc::new(Listener {
            connector: Connector::new(config)?,
            shutdown: self.shutdown(),
            command: format!("LISTEN \"{}\"", channel.replace('"', "\"\"")).into(),
            connection_in_use: connection_in_use.clone(),
            connect_timeout,
            retry_delay,
            state: Mutex::new(State {
                listening: None,
                gap_pending: false,
                connected_once: false,
                retry_at: Instant::now(),
            }),
        });
        let name = name.into();
        let owner = listener.clone();
        self.cleanup(name.clone(), move || async move {
            owner.state.lock().await.listening = None;
            Ok(())
        })
        .map_err(|_| PgError::Registration)?;
        super::metrics::register_listener(&self.metrics(), name, connection_in_use)?;
        Ok(PgNotifications(listener))
    }
}
