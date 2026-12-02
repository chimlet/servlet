//! Typed configuration and effect-free validation.

mod environment;
mod error;
mod settings;
mod validation;

pub use error::ConfigError;
pub use settings::AppConfig;
