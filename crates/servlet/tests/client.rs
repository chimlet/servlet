//! Real downstream transport and managed lifecycle qualification.
#![cfg(feature = "client")]
mod client {
    mod bounds;
    mod compression;
    mod compression_policy;
    mod lifecycle;
    mod metrics;
    mod support;
    mod transport;
}
