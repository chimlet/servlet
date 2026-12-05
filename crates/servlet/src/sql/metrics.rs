//! Scrapes observe managed connections without executing SQL or spawning a task.
use super::{PgError, PgPool};
use crate::metrics::Registry;
use prometheus::{
    IntGauge, Opts,
    core::{Collector, Desc},
    proto::MetricFamily,
};
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

enum Connections {
    Pool(PgPool),
    Listener(Arc<AtomicBool>),
}

struct PoolMetrics {
    connections: Connections,
    size: IntGauge,
    idle: IntGauge,
    in_use: IntGauge,
}

pub(super) fn register(registry: &Registry, name: String, pool: PgPool) -> Result<(), PgError> {
    register_metrics(registry, name, Connections::Pool(pool))
}

pub(super) fn register_listener(
    registry: &Registry,
    name: String,
    in_use: Arc<AtomicBool>,
) -> Result<(), PgError> {
    register_metrics(registry, name, Connections::Listener(in_use))
}

fn register_metrics(
    registry: &Registry,
    name: String,
    connections: Connections,
) -> Result<(), PgError> {
    let gauge = |metric, help| {
        IntGauge::with_opts(
            Opts::new(metric, help).const_labels(HashMap::from([("pool".into(), name.clone())])),
        )
        .map_err(|_| PgError::Registration)
    };
    let metrics = PoolMetrics {
        connections,
        size: gauge(
            "servlet_sql_pool_connections",
            "Current managed PostgreSQL connections",
        )?,
        idle: gauge(
            "servlet_sql_pool_idle_connections",
            "Currently idle managed PostgreSQL connections",
        )?,
        in_use: gauge(
            "servlet_sql_pool_in_use_connections",
            "Managed connections in use, including acquisition and connection work",
        )?,
    };
    registry
        .register_managed(Box::new(metrics), 3, 3)
        .map_err(|_| PgError::Registration)
}

impl Collector for PoolMetrics {
    fn desc(&self) -> Vec<&Desc> {
        [&self.size, &self.idle, &self.in_use]
            .into_iter()
            .flat_map(Collector::desc)
            .collect()
    }
    fn collect(&self) -> Vec<MetricFamily> {
        let (size, idle) = match &self.connections {
            Connections::Pool(pool) => {
                // SQLx exposes separate observations. Clamp a concurrent acquire
                // or close so the derived gauge cannot underflow.
                let size = pool.size();
                (size, pool.num_idle().min(size as usize) as u32)
            }
            Connections::Listener(in_use) => (u32::from(in_use.load(Ordering::Relaxed)), 0),
        };
        self.size.set(i64::from(size));
        self.idle.set(i64::from(idle));
        self.in_use.set(i64::from(size - idle));
        [&self.size, &self.idle, &self.in_use]
            .into_iter()
            .flat_map(Collector::collect)
            .collect()
    }
}
