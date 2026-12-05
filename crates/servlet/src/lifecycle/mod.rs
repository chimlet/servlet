//! One coordinator owns startup, supervision, and the shutdown budget.

mod acceptor;
mod driver;
mod listeners;
mod running;
mod setup;
mod shared;
mod shutdown;
mod startup;

pub use running::{AppHandle, LifecycleStatus, Running};
pub use shared::Phase;
pub(crate) use shared::Shared;
pub(crate) use startup::{launch, start};

#[cfg(test)]
#[path = "model_test.rs"]
mod model_test;
#[cfg(test)]
#[path = "races_test.rs"]
mod races_test;
