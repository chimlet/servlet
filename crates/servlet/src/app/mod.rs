//! Effect-free application assembly, following Axum's missing-state model.

mod builder;
mod setup;
mod start;

pub use builder::App;
pub(crate) use builder::Registration;
