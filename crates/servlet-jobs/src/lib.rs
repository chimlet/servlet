//! Transactional PostgreSQL jobs with a Servlet-supervised runner.
//!
//! Apply [`MIGRATION`] through the application's migration runner before startup.
//! Use [`Queue::enqueue`] in a transaction on the same database as the worker pool.
//! See the crate README for the application lifecycle and delivery contract.

mod error;
mod queue;
mod worker;

pub use error::Error;
pub use queue::Queue;
pub use worker::{Job, WorkerConfig};

/// Initial queue schema. Apply once as a versioned application migration.
pub const MIGRATION: &str = include_str!("../migrations/0001_jobs.sql");
