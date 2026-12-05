//! Real downstream transport and managed lifecycle qualification.
#![cfg(feature = "client")]
#[path = "support/loopback_client.rs"]
mod loopback_client;
mod client {
    mod bounds;
    mod compression;
    mod compression_policy;
    mod encoding;
    mod lifecycle;
    mod metrics;
    mod pooling;
    mod support;
    mod transport;
}
