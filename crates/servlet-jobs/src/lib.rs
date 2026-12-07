//! Transactional PostgreSQL jobs with a Servlet-supervised runner.
//!
//! Apply [`MIGRATION`], [`ELIGIBILITY_MIGRATION`], and [`DISPATCH_MIGRATION`]
//! in order through the application's migration runner before startup.
//! Use [`Queue::enqueue`] in a transaction on the same database as the worker pool.
//! See the crate README for the application lifecycle and delivery contract.

mod dispatch;
mod error;
mod queue;
mod worker;

pub use dispatch::{DispatchCheckpoint, DispatchOutcome};
pub use error::Error;
pub use queue::Queue;
pub use worker::{Job, WorkerConfig};

/// Initial queue schema. Apply once as a versioned application migration.
pub const MIGRATION: &str = include_str!("../migrations/0001_jobs.sql");

/// Indexes ready jobs by their scheduled time or lease expiry. Apply after [`MIGRATION`].
pub const ELIGIBILITY_MIGRATION: &str = include_str!("../migrations/0002_jobs_eligibility.sql");

/// Adds dispatch checkpoints and the terminal unknown state after [`ELIGIBILITY_MIGRATION`].
pub const DISPATCH_MIGRATION: &str = include_str!("../migrations/0003_jobs_dispatch.sql");
