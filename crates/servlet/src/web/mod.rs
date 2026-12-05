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
mod streaming;
mod transport;

pub use deadline::RequestDeadline;
pub(crate) use problem::RejectionFormatter;
pub use problem::{Problem, RequestId, RuntimeRejection};
#[cfg(feature = "recourse")]
pub use recourse::{with_recourse, with_recourse_service};

const REQUEST_ID_HEADER: &str = "x-request-id";

pub use axum::body::{Body, Bytes};
pub use axum::response::{IntoResponse, Response};
pub use axum::{
    Extension, Json, Router,
    extract::{ConnectInfo, FromRequest, FromRequestParts, Path, Query, Request, State},
    http, middleware,
    response::sse::{Event, KeepAlive, Sse},
    routing,
};
pub(crate) use connection::serve;
pub(crate) use exchange::{HttpState, HttpWrapper};
pub use streaming::StreamPolicy;
pub(crate) use streaming::StreamingGroup;

#[cfg(test)]
#[path = "cross_thread_test.rs"]
mod cross_thread_test;
