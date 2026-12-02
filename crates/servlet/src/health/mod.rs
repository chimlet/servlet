//! Bounded background readiness checks and cached administrative probes.

mod checks;
mod routes;
mod state;
pub use checks::CheckPolicy;
pub(crate) use checks::{Check, MAX_CHECKS, prepare};
pub(crate) use routes::router;
pub(crate) use state::Health;
