//! End-to-end runtime behavior uses dedicated tests and real sockets.

#[path = "runtime/http.rs"]
mod http;
#[path = "runtime/shutdown.rs"]
mod shutdown;
#[path = "runtime/startup.rs"]
mod startup;
#[path = "runtime/support.rs"]
mod support;
#[path = "runtime/workers.rs"]
mod workers;

#[path = "runtime/components.rs"]
mod components;
#[path = "runtime/services.rs"]
mod services;
#[path = "runtime/stateful_tasks.rs"]
mod stateful_tasks;
#[path = "runtime/worker_roles.rs"]
mod worker_roles;

#[path = "runtime/admission.rs"]
mod admission;
#[path = "runtime/body.rs"]
mod body;

#[path = "runtime/faults.rs"]
mod faults;

#[path = "runtime/health.rs"]
mod health;
#[path = "runtime/protocol.rs"]
mod protocol;
#[path = "runtime/streaming.rs"]
mod streaming;
#[path = "runtime/transfer.rs"]
mod transfer;

#[path = "runtime/keepalive.rs"]
mod keepalive;

#[path = "runtime/context.rs"]
mod context;

#[path = "runtime/races.rs"]
mod races;

#[path = "runtime/connection_drain.rs"]
mod connection_drain;

#[path = "runtime/setup.rs"]
mod setup;
#[path = "runtime/setup_failures.rs"]
mod setup_failures;

#[path = "runtime/setup_readiness.rs"]
mod setup_readiness;

#[path = "runtime/metrics.rs"]
mod metrics;

#[cfg(feature = "recourse")]
#[path = "runtime/recourse.rs"]
mod recourse;

#[path = "runtime/ergonomics.rs"]
mod ergonomics;
