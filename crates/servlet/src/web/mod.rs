//! Axum-compatible routing and Servlet's owned HTTP/1 connection driver.

mod body;
mod connection;
mod context;
mod deadline;
mod exchange;
mod idle;
mod observed;
mod problem;
#[cfg(feature = "recourse")]
mod recourse;
mod transport;

pub use deadline::RequestDeadline;
pub use problem::{Problem, RequestId};
#[cfg(feature = "recourse")]
pub use recourse::with_recourse;

const REQUEST_ID_HEADER: &str = "x-request-id";

pub use axum::body::{Body, Bytes};
pub use axum::response::{IntoResponse, Response};
pub use axum::{
    Json, Router,
    extract::{ConnectInfo, Path, Query, State},
    http, routing,
};
pub(crate) use connection::serve;
pub(crate) use exchange::HttpState;

#[cfg(test)]
#[path = "cross_thread_test.rs"]
mod cross_thread_test;
