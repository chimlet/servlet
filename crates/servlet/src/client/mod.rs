//! Explicit named outbound HTTP with bounded admission, deadlines, and body ownership.
//!
//! Register through [`crate::setup::SetupContext::http_client`]. A client approves
//! one origin; redirects, proxies, and automatic retries are off. Gzip decoding is
//! available only by explicit opt-in, with limits applied to decoded bytes.
//! Use [`Request::json`], [`Request::form`], or [`Request::query`] for encoded inputs.
//! Pass an absolute request or worker deadline to [`Request::send`]. Body ownership
//! retains capacity until completion/drop, including after the send future returns.

mod body;
mod config;
mod encoding;
mod error;
mod managed;
mod metrics;
mod observation;
mod request;
mod response;
mod state;
mod target;

pub use config::{ClientConfig, ClientLimits};
pub use error::ClientError;
pub use managed::Client;
pub use request::Request;
pub use reqwest as native;
pub use response::Response;
