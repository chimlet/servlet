//! Explicit, validated trace delivery settings; no exporter exists during construction.
use crate::{Error, Result};
use axum::http::{HeaderMap, HeaderName, HeaderValue};
use std::{fmt, time::Duration};

/// Bounded native trace storage and delivery policy.
#[derive(Clone, Debug)]
pub struct TraceLimits {
    /// Maximum completed spans waiting for export (default 512).
    pub queue: usize,
    /// Maximum spans per export request (default 64).
    pub batch: usize,
    /// Maximum delay before exporting a partial batch (default 200 ms).
    pub interval: Duration,
    /// Total budget for an export attempt including response consumption (default 2 s).
    pub export_timeout: Duration,
    /// Additional process shutdown allowance for traces (default 3 s).
    pub flush_timeout: Duration,
    /// Maximum attributes per span (default 32).
    pub attributes: u32,
    /// Maximum events per span (default 8).
    pub events: u32,
    /// Maximum links per span (default 4).
    pub links: u32,
    /// Maximum attributes on each event or link (default 8).
    pub nested_attributes: u32,
    /// Maximum UTF-8 bytes per attribute value/array, name, or status (default 256).
    /// Native parent/link trace-state metadata is preserved and excluded.
    pub value_bytes: usize,
}
impl Default for TraceLimits {
    fn default() -> Self {
        Self {
            queue: 512,
            batch: 64,
            interval: Duration::from_millis(200),
            export_timeout: Duration::from_secs(2),
            flush_timeout: Duration::from_secs(3),
            attributes: 32,
            events: 8,
            links: 4,
            nested_attributes: 8,
            value_bytes: 256,
        }
    }
}
impl TraceLimits {
    pub(super) fn validate(&self) -> Result<()> {
        if !(1..=65536).contains(&self.queue)
            || !(1..=1024).contains(&self.batch)
            || self.batch > self.queue
            || !(1..=128).contains(&self.attributes)
            || self.events > 64
            || self.links > 32
            || self.nested_attributes > 32
            || !(64..=8192).contains(&self.value_bytes)
            || [self.interval, self.export_timeout, self.flush_timeout]
                .iter()
                .any(|d| *d < Duration::from_millis(1) || *d > Duration::from_secs(30))
        {
            return Err(Error::Telemetry("invalid trace limits"));
        }
        // Estimate bounded field payload across the queue and exporting batch.
        // Native context trace-state, upstream allocations, SDK overhead, active
        // spans, and transport buffers are separate; this is not a memory ceiling.
        let fields = self.attributes as usize
            + (self.events + self.links) as usize * self.nested_attributes as usize;
        let per_span = (fields + self.events as usize + 8) * (self.value_bytes + 256);
        if (self.queue + self.batch).saturating_mul(per_span) > 64 * 1024 * 1024 {
            return Err(Error::Telemetry(
                "trace field payload estimate exceeds 64 MiB",
            ));
        }
        Ok(())
    }
}

/// Explicit OTLP/HTTP protobuf traces, with redacted endpoint and headers.
/// Construction does not connect. Resource identity and sampling are programmatic.
#[derive(Clone)]
pub struct TraceConfig {
    pub(super) endpoint: reqwest::Url,
    pub(super) headers: HeaderMap,
    pub(super) service: String,
    pub(super) version: String,
    pub(super) environment: String,
    pub(super) ratio: f64,
    pub(super) limits: TraceLimits,
    pub(super) filter: tracing_subscriber::filter::Targets,
}
impl fmt::Debug for TraceConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TraceConfig")
            .field("endpoint", &"[redacted]")
            .field("headers", &"[redacted]")
            .field("sampling_ratio", &self.ratio)
            .field("limits", &self.limits)
            .finish_non_exhaustive()
    }
}
impl TraceConfig {
    /// Use an exact collector URL (including `/v1/traces`) and explicit service identity.
    /// URL credentials, queries, and fragments are rejected; diagnostics omit values.
    pub fn new(endpoint: &str, service: &str, version: &str, environment: &str) -> Result<Self> {
        let url = reqwest::Url::parse(endpoint)
            .map_err(|_| Error::Telemetry("invalid trace endpoint"))?;
        if endpoint.len() > 2048
            || !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(Error::Telemetry("invalid trace endpoint"));
        }
        if [service, version, environment]
            .iter()
            .any(|v| v.trim().is_empty() || v.len() > 128 || v.chars().any(char::is_control))
        {
            return Err(Error::Telemetry("invalid trace service identity"));
        }
        Ok(Self {
            endpoint: url,
            headers: HeaderMap::new(),
            service: service.into(),
            version: version.into(),
            environment: environment.into(),
            ratio: 1.0,
            limits: TraceLimits::default(),
            filter: crate::telemetry::TelemetryConfig::default().log_filter,
        })
    }
    /// Select trace span/event targets independently of JSON logging, default INFO.
    pub fn with_filter(mut self, directives: &str) -> Result<Self> {
        self.filter = crate::telemetry::TelemetryConfig::default()
            .with_log_filter(directives)?
            .log_filter;
        Ok(self)
    }
    /// Parent-based sampling preserves an incoming sampled decision; this ratio controls roots.
    pub fn with_sampling_ratio(mut self, ratio: f64) -> Result<Self> {
        if !ratio.is_finite() || !(0.0..=1.0).contains(&ratio) {
            return Err(Error::Telemetry("invalid trace sampling ratio"));
        }
        self.ratio = ratio;
        Ok(self)
    }
    /// Replace the validated queue, batch, value, and time bounds.
    pub fn with_limits(mut self, limits: TraceLimits) -> Result<Self> {
        limits.validate()?;
        self.limits = limits;
        Ok(self)
    }
    /// Explicit collector credential/header, at most 16 entries of 1 KiB each.
    /// Routing, framing, compression, and propagation headers cannot be overridden.
    pub fn with_header(mut self, name: &str, value: &str) -> Result<Self> {
        let name = HeaderName::from_bytes(name.as_bytes())
            .map_err(|_| Error::Telemetry("invalid trace header"))?;
        if name.as_str().len() > 128
            || value.len() > 1024
            || matches!(
                name.as_str(),
                "host"
                    | "content-type"
                    | "content-length"
                    | "content-encoding"
                    | "transfer-encoding"
                    | "connection"
                    | "traceparent"
                    | "tracestate"
                    | "baggage"
            )
            || (!self.headers.contains_key(&name) && self.headers.len() >= 16)
        {
            return Err(Error::Telemetry("invalid trace header"));
        }
        let mut value =
            HeaderValue::from_str(value).map_err(|_| Error::Telemetry("invalid trace header"))?;
        value.set_sensitive(true);
        self.headers.insert(name, value);
        Ok(self)
    }
}
#[cfg(test)]
#[path = "config_test.rs"]
mod config_test;
