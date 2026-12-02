//! Application-owned counters and explicit, bounded process logging.

mod config;
#[cfg(feature = "otel")]
mod otel;
#[cfg(feature = "otel")]
pub(crate) use otel::render as render_traces;
#[cfg(feature = "otel")]
pub use otel::{TraceConfig, TraceLimits, TraceStats, trace_stats};
#[cfg(feature = "otel")]
mod propagation;
#[cfg(feature = "otel")]
mod trace_json;
#[cfg(feature = "otel")]
pub(crate) use propagation::extract_trace_context;
#[cfg(feature = "otel")]
pub use propagation::{current_trace_context, inject_trace_context};
#[cfg(feature = "otel")]
pub use trace_json::TraceJson;
mod logging;
mod metrics;
mod outcome;
mod subscriber;
pub use config::{LogFormat, TelemetryConfig};
pub use logging::{LogGuard, dropped_log_events, init_logging};
pub(crate) use metrics::Metrics;
pub(crate) use outcome::{
    Exchange, ExchangeFailure, Outcome, OutcomeSlot, OutcomeToken, fail_current, mark_current,
};
pub(crate) use subscriber::install;
