//! Validated Axum inputs, typed cursor pagination, and OpenAPI 3.1 helpers.
//!
//! Use the validation extractors with an application's Recourse layer. The
//! application chooses its public diagnostics and controls each collection's
//! ordering, filters, and authorization.

pub mod openapi;
pub mod pagination;
pub mod validation;
