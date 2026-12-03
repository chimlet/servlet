//! Four bounded native metric families and one drop observation per named operation.
use super::PgError;
use crate::metrics::Registry;
use prometheus::{
    Histogram, HistogramOpts, IntCounter, IntCounterVec, Opts,
    core::{Collector, Desc},
    proto::MetricFamily,
};
use std::collections::HashMap;
use tokio::time::Instant;

const OP_OUTCOMES: [&str; 6] = [
    "ok",
    "query_error",
    "acquire_error",
    "timeout",
    "cancelled",
    "invalid_deadline",
];
const OP_CANCELLED: usize = 4;
const ACQUIRE_OUTCOMES: [&str; 4] = ["ok", "error", "timeout", "cancelled"];
const BUCKETS: [f64; 6] = [0.001, 0.005, 0.025, 0.1, 0.5, 2.0];

#[derive(Clone)]
pub(super) struct Measurements {
    duration: Histogram,
    acquire_duration: Histogram,
    outcomes: Vec<IntCounter>,
    acquire_outcomes: Vec<IntCounter>,
}
struct Definition {
    duration: Histogram,
    acquire_duration: Histogram,
    outcomes: IntCounterVec,
    acquire_outcomes: IntCounterVec,
}
struct Definitions(Vec<Definition>);

pub(super) fn register(
    registry: &Registry,
    pool: &str,
    names: &[&str],
) -> Result<Vec<Measurements>, PgError> {
    let mut definitions = Vec::new();
    let mut handles = Vec::new();
    for name in names {
        let labels = HashMap::from([
            ("pool".into(), pool.into()),
            ("operation".into(), (*name).into()),
        ]);
        let histogram = |metric, help| {
            Histogram::with_opts(
                HistogramOpts::new(metric, help)
                    .const_labels(labels.clone())
                    .buckets(BUCKETS.to_vec()),
            )
            .map_err(|_| PgError::Registration)
        };
        let counters = |metric, help| {
            IntCounterVec::new(
                Opts::new(metric, help).const_labels(labels.clone()),
                &["outcome"],
            )
            .map_err(|_| PgError::Registration)
        };
        let definition = Definition {
            duration: histogram(
                "servlet_sql_operation_duration_seconds",
                "Named SQL operation elapsed time including acquisition",
            )?,
            acquire_duration: histogram(
                "servlet_sql_acquire_duration_seconds",
                "Named operation pool acquisition elapsed time",
            )?,
            outcomes: counters(
                "servlet_sql_operations_total",
                "Completed or dropped named SQL operations",
            )?,
            acquire_outcomes: counters(
                "servlet_sql_acquires_total",
                "Named operation acquisition outcomes",
            )?,
        };
        let outcomes = OP_OUTCOMES
            .iter()
            .map(|outcome| {
                definition
                    .outcomes
                    .get_metric_with_label_values(&[outcome])
                    .map_err(|_| PgError::Registration)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let acquire_outcomes = ACQUIRE_OUTCOMES
            .iter()
            .map(|outcome| {
                definition
                    .acquire_outcomes
                    .get_metric_with_label_values(&[outcome])
                    .map_err(|_| PgError::Registration)
            })
            .collect::<Result<Vec<_>, _>>()?;
        handles.push(Measurements {
            duration: definition.duration.clone(),
            acquire_duration: definition.acquire_duration.clone(),
            outcomes,
            acquire_outcomes,
        });
        definitions.push(definition);
    }
    // Two histograms (six finite buckets + Inf, sum, count), six operation
    // outcomes, four acquisition outcomes: 28 series per approved operation.
    registry
        .register_managed(Box::new(Definitions(definitions)), 4, names.len() * 28)
        .map_err(|_| PgError::Registration)?;
    Ok(handles)
}
impl Collector for Definitions {
    fn desc(&self) -> Vec<&Desc> {
        self.0
            .iter()
            .flat_map(|item| {
                [
                    &item.duration as &dyn Collector,
                    &item.acquire_duration,
                    &item.outcomes,
                    &item.acquire_outcomes,
                ]
            })
            .flat_map(Collector::desc)
            .collect()
    }
    fn collect(&self) -> Vec<MetricFamily> {
        self.0
            .iter()
            .flat_map(|item| {
                [
                    &item.duration as &dyn Collector,
                    &item.acquire_duration,
                    &item.outcomes,
                    &item.acquire_outcomes,
                ]
            })
            .flat_map(Collector::collect)
            .collect()
    }
}

pub(super) struct Observation {
    metrics: Measurements,
    started: Instant,
    acquiring: bool,
    outcome: usize,
    span: tracing::Span,
}
impl Observation {
    pub(super) fn new(metrics: Measurements, span: tracing::Span) -> Self {
        Self {
            metrics,
            started: Instant::now(),
            acquiring: true,
            outcome: OP_CANCELLED,
            span,
        }
    }
    pub(super) fn acquired(&mut self, outcome: usize) {
        self.metrics
            .acquire_duration
            .observe(self.started.elapsed().as_secs_f64());
        self.metrics.acquire_outcomes[outcome].inc();
        self.acquiring = false;
    }
    pub(super) fn finish(&mut self, outcome: usize) {
        self.outcome = outcome;
    }
    pub(super) fn invalid_deadline(&mut self) {
        self.acquiring = false;
        self.outcome = 5;
    }
}
impl Drop for Observation {
    fn drop(&mut self) {
        if self.acquiring {
            self.acquired(3);
        }
        self.metrics
            .duration
            .observe(self.started.elapsed().as_secs_f64());
        self.metrics.outcomes[self.outcome].inc();
        self.span.record("outcome", OP_OUTCOMES[self.outcome]);
        // A panic uses the same outcome counter as a dropped operation.
        if self.outcome != 0 && (self.outcome != OP_CANCELLED || std::thread::panicking()) {
            #[cfg(feature = "otel")]
            {
                use tracing_opentelemetry::OpenTelemetrySpanExt;
                // Activate any deferred span so SDK status precedence preserves
                // an application error that was already set on its builder.
                let _ = self.span.context();
            }
            self.span.record("otel.status_code", "ERROR");
        }
    }
}
