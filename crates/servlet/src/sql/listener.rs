//! A lazy, single-connection LISTEN resource with explicit resubscription boundaries.

use super::{
    PgConfig, PgError, PgPool,
    config::valid_duration,
    postgres::{PgListener, PgNotification, PgPoolOptions},
};
use crate::{setup::SetupContext, task::Shutdown};
use std::{fmt, sync::Arc, time::Duration};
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
    pool: PgPool,
    shutdown: Shutdown,
    channel: Box<str>,
    connect_timeout: Duration,
    retry_delay: Duration,
    state: Mutex<State>,
}

struct State {
    listening: Option<PgListener>,
    connected_once: bool,
    retry_at: Instant,
}

impl Listener {
    async fn next(&self) -> PgListenEvent {
        let mut state = self.state.lock().await;
        if let Some(listener) = state.listening.as_mut() {
            if let Ok(Some(notification)) = listener.try_recv().await {
                return PgListenEvent::Notification(notification);
            }
            state.listening = None;
            state.retry_at = Instant::now() + self.retry_delay;
            return PgListenEvent::Gap;
        }

        sleep_until(state.retry_at).await;
        let attempt = timeout(self.connect_timeout, async {
            let mut listener = PgListener::connect_with(&self.pool).await?;
            listener.eager_reconnect(false);
            listener.listen(&self.channel).await?;
            Ok::<_, super::Error>(listener)
        })
        .await;

        if let Ok(Ok(listener)) = attempt {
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
    /// with one dedicated pool connection and no idle or age reaping. It opens
    /// on the first [`PgNotifications::next`] call and does not gate readiness.
    /// It shares the application's shutdown and closes its pool during cleanup.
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
        let options = config.options()?;
        let connect_timeout = config.limits.acquire_timeout;
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .min_connections(0)
            .acquire_timeout(connect_timeout)
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_lazy_with(options);
        let listener = Arc::new(Listener {
            pool: pool.clone(),
            shutdown: self.shutdown(),
            channel: channel.into(),
            connect_timeout,
            retry_delay,
            state: Mutex::new(State {
                listening: None,
                connected_once: false,
                retry_at: Instant::now(),
            }),
        });
        let name = name.into();
        let owner = listener.clone();
        self.cleanup(name.clone(), move || async move {
            owner.state.lock().await.listening = None;
            owner.pool.close().await;
            Ok(())
        })
        .map_err(|_| PgError::Registration)?;
        super::metrics::register(&self.metrics(), name, pool)?;
        Ok(PgNotifications(listener))
    }
}
