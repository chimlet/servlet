//! Register cleanup before any connection work, then initialize under startup's cutoff.

use super::{PgConfig, PgError, PgPool, PgReadiness, lease::Lease, postgres::PgPoolOptions};
use crate::setup::SetupContext;
use std::sync::{Arc, Mutex};
use tokio::time::{Instant, timeout_at};

impl SetupContext {
    /// Connect a named PostgreSQL pool under managed startup and shutdown ownership.
    ///
    /// Pool closure runs after accepted work and application cleanup, within the
    /// remaining shutdown budget. Checked-out connections may delay closure and
    /// cause a reported cleanup timeout. The returned pool is native SQLx.
    /// Local size/idle/non-idle gauges use this bounded resource name as `pool`.
    /// They share the app registry's definition/series allowance (three each).
    ///
    /// Configured `PG*` variables consumed by SQLx are rejected (values are never
    /// reported). Password files are not read. Native query errors remain native;
    /// callers decide what details to expose. No application queries are retried.
    pub async fn postgres(
        &mut self,
        name: impl Into<String>,
        config: PgConfig,
    ) -> Result<PgPool, PgError> {
        let options = config.options()?;
        let name = name.into();
        let slot = Arc::new(Mutex::new(None::<PgPool>));
        let owner = slot.clone();
        self.cleanup(name.clone(), move || async move {
            let pool = owner
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .take();
            if let Some(pool) = pool {
                pool.close().await;
            }
            Ok(())
        })
        .map_err(|_| PgError::Registration)?;
        if let PgReadiness::Required(policy) = config.readiness {
            let probe = slot.clone();
            self.readiness(name.clone(), policy, move || {
                let pool = probe
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .clone();
                async move {
                    let pool = pool.ok_or(PgError::Initialization)?;
                    let connection = pool.acquire().await.map_err(|_| PgError::Initialization)?;
                    let mut lease = Lease::new(connection);
                    sqlx::query("SELECT 1")
                        .execute(lease.connection())
                        .await
                        .map_err(|_| PgError::Initialization)?;
                    lease.recycle(&pool);
                    Ok(())
                }
            })
            .map_err(|_| PgError::Registration)?;
        }
        let limits = config.limits;
        let pool = PgPoolOptions::new()
            .max_connections(limits.max_connections)
            .min_connections(limits.min_connections)
            .acquire_timeout(limits.acquire_timeout)
            .idle_timeout(limits.idle_timeout)
            .max_lifetime(limits.max_lifetime)
            .connect_lazy_with(options);
        *slot.lock().unwrap_or_else(|error| error.into_inner()) = Some(pool.clone());
        super::metrics::register(&self.metrics(), name, pool.clone())?;
        let deadline = self.deadline().min(Instant::now() + limits.startup_timeout);
        let shutdown = self.shutdown();
        tokio::select! {
            biased;
            () = shutdown.cancelled() => Err(PgError::Cancelled),
            result = timeout_at(deadline, async {
                let mut connections = Vec::new();
                for _ in 0..limits.min_connections.max(1) {
                    connections.push(Lease::new(
                        pool.acquire().await.map_err(|_| PgError::Initialization)?,
                    ));
                }
                for connection in connections {
                    connection.recycle(&pool);
                }
                Ok::<(), PgError>(())
            }) => {
                result.map_err(|_| PgError::StartupTimeout)??;
                Ok(pool)
            }
        }
    }
}
