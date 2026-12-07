//! Axum validation, pagination, OpenAPI 3.1, and tenant rate limiting.
//!
//! Use validation and rate limiting with the application's Recourse layer.
//! The application owns authorization and chooses its public diagnostics.

pub mod openapi;
pub mod pagination;
pub mod rate_limit;
pub mod validation;
