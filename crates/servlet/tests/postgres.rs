//! Actual PostgreSQL qualification. `python3 -B scripts/postgres_test.py` owns the isolated server.
#![cfg(feature = "postgres")]
#[path = "postgres/lifecycle.rs"]
mod lifecycle;
#[path = "postgres/policy.rs"]
mod policy;
#[path = "postgres/readiness.rs"]
mod readiness;
#[path = "postgres/support.rs"]
mod support;

#[path = "postgres/session.rs"]
mod session;

#[path = "postgres/metrics.rs"]
mod metrics;

#[path = "postgres/listener.rs"]
mod listener;

#[path = "postgres/operation_cancellation.rs"]
mod operation_cancellation;
#[path = "postgres/operations.rs"]
mod operations;

#[cfg(feature = "otel")]
#[path = "postgres/operation_trace.rs"]
mod operation_trace;
#[cfg(feature = "otel")]
#[path = "support/trace_export.rs"]
mod trace_export;

#[path = "postgres/migrations.rs"]
mod migrations;
