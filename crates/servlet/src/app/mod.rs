//! Effect-free application assembly, following Axum's missing-state model.

mod builder;
mod components;
mod role;
mod setup;
mod start;

pub use builder::App;
pub(crate) use builder::Registration;
pub use components::Components;
pub use role::Role;
