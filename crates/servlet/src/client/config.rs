//! Validated explicit client policy; construction performs no network I/O.
use super::ClientError;
use axum::http::HeaderMap;
use std::{sync::Arc, time::Duration};

/// Independent active-operation, queue, time, and byte allowances.
#[derive(Clone, Copy, Debug)]
pub struct ClientLimits {
    /// Active exchanges, held through response-body completion/drop; default 32.
    pub max_in_flight: usize,
    /// Waiting callers before immediate rejection; default 64, zero disables waiting.
    pub max_waiters: usize,
    /// Capacity-wait budget within the original total deadline; default 100 ms.
    pub capacity_timeout: Duration,
    /// Native connection/TLS establishment allowance; default three seconds.
    pub connect_timeout: Duration,
    /// Native read and caller-held body progress allowance; default five seconds.
    pub read_timeout: Duration,
    /// Entire operation from capacity wait through body consumption; default ten seconds.
    pub total_timeout: Duration,
    /// Reusable idle connections per origin, independent of active capacity; default eight.
    pub max_idle_connections: usize,
    /// Maximum supplied request bytes; default 1 MiB.
    pub max_request_bytes: usize,
    /// Maximum total delivered response bytes, decoded when enabled; default 1 MiB.
    pub max_response_bytes: usize,
    /// Maximum encoded/wire response-body bytes, independent of decoding; default 1 MiB.
    pub max_response_wire_bytes: usize,
}
impl Default for ClientLimits {
    fn default() -> Self {
        Self {
            max_in_flight: 32,
            max_waiters: 64,
            capacity_timeout: Duration::from_millis(100),
            connect_timeout: Duration::from_secs(3),
            read_timeout: Duration::from_secs(5),
            total_timeout: Duration::from_secs(10),
            max_idle_connections: 8,
            max_request_bytes: 1024 * 1024,
            max_response_bytes: 1024 * 1024,
            max_response_wire_bytes: 1024 * 1024,
        }
    }
}
impl ClientLimits {
    fn validate(self) -> Result<(), ClientError> {
        if !(1..=1024).contains(&self.max_in_flight)
            || self.max_waiters > 1024
            || self.max_idle_connections > 1024
            || !(1..=16 * 1024 * 1024).contains(&self.max_request_bytes)
            || !(1..=16 * 1024 * 1024).contains(&self.max_response_bytes)
            || !(1..=16 * 1024 * 1024).contains(&self.max_response_wire_bytes)
            || [
                self.capacity_timeout,
                self.connect_timeout,
                self.read_timeout,
                self.total_timeout,
            ]
            .iter()
            .any(|duration| duration.is_zero() || *duration > Duration::from_secs(86400))
        {
            return Err(ClientError::Configuration);
        }
        Ok(())
    }
}

#[derive(Clone)]
enum Trust {
    Platform,
    Pinned(reqwest::Certificate),
    WebPki,
}

/// One explicit HTTP(S) origin, bounded transport policy, and optional credentials.
#[derive(Clone)]
pub struct ClientConfig {
    pub(super) origin: url::Url,
    pub(super) limits: ClientLimits,
    pub(super) headers: HeaderMap,
    trust: Trust,
    pub(super) gzip: bool,
    #[cfg(feature = "otel")]
    pub(super) trace_context: bool,
}
impl std::fmt::Debug for ClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientConfig")
            .field("origin", &"[redacted]")
            .field("headers", &"[redacted]")
            .field("limits", &self.limits)
            .field(
                "explicit_trust_root",
                &matches!(self.trust, Trust::Pinned(_)),
            )
            .field("webpki_roots", &matches!(self.trust, Trust::WebPki))
            .field("gzip", &self.gzip)
            .finish()
    }
}
impl ClientConfig {
    /// Approve an origin such as `https://catalog.example:443` (no userinfo/path/query).
    /// HTTPS verifies hostnames and platform trust. An explicit `http://` origin
    /// selects plaintext; there is no silent downgrade or redirect following.
    pub fn new(origin: &str) -> Result<Self, ClientError> {
        Ok(Self {
            origin: super::target::origin(origin)?,
            limits: ClientLimits::default(),
            headers: HeaderMap::new(),
            trust: Trust::Platform,
            gzip: false,
            #[cfg(feature = "otel")]
            trace_context: false,
        })
    }
    /// Set finite allowances; timeouts must be positive and at most 24 hours.
    pub fn with_limits(mut self, limits: ClientLimits) -> Result<Self, ClientError> {
        limits.validate()?;
        self.limits = limits;
        Ok(self)
    }
    /// Use only the supplied PEM root (at most 64 KiB) instead of platform roots.
    /// Hostname/certificate verification remains enabled.
    pub fn with_root_certificate(mut self, pem: &[u8]) -> Result<Self, ClientError> {
        if pem.is_empty() || pem.len() > 65536 {
            return Err(ClientError::Configuration);
        }
        self.trust = Trust::Pinned(
            reqwest::Certificate::from_pem(pem).map_err(|_| ClientError::Configuration)?,
        );
        Ok(self)
    }
    /// Use only the bundled WebPKI roots instead of the platform trust store.
    /// This explicit choice ignores ambient root overrides and still verifies
    /// certificates and hostnames.
    pub fn with_webpki_roots(mut self) -> Self {
        self.trust = Trust::WebPki;
        self
    }
    /// Add a fixed header, applied only after destination validation. Values are
    /// sensitive in Debug. Headers are bounded to 32 names and 16 KiB total.
    pub fn with_header(mut self, name: &str, value: &str) -> Result<Self, ClientError> {
        super::target::header(&mut self.headers, name, value)?;
        Ok(self)
    }
    /// Explicitly approve W3C trace-context propagation to this client's origin.
    /// Disabled by default, even with `otel`. Baggage is never propagated; redirects
    /// remain disabled. Trace identity is diagnostic metadata, not authentication.
    #[cfg(feature = "otel")]
    pub fn with_trace_context(mut self, enabled: bool) -> Self {
        self.trace_context = enabled;
        self
    }
    /// Opt into gzip negotiation and native multi-member decoding. Disabled by default.
    /// Response limits count decoded bytes for both buffered and chunked consumption.
    /// Requests are not compressed. Native decoding removes Content-Encoding and
    /// Content-Length metadata from decoded responses; other formats stay disabled.
    pub fn with_gzip(mut self, enabled: bool) -> Self {
        self.gzip = enabled;
        self
    }
    pub(super) fn build(&self) -> Result<reqwest::Client, ClientError> {
        if matches!(self.trust, Trust::Platform)
            && ["SSL_CERT_FILE", "SSL_CERT_DIR"]
                .iter()
                .any(|name| std::env::var_os(name).is_some())
        {
            return Err(ClientError::AmbientConfiguration);
        }
        let builder = reqwest::Client::builder()
            .no_proxy()
            .http1_only()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .connect_timeout(self.limits.connect_timeout)
            .read_timeout(self.limits.read_timeout)
            .timeout(self.limits.total_timeout)
            .pool_max_idle_per_host(self.limits.max_idle_connections)
            .pool_idle_timeout(Duration::from_secs(60))
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd();
        let builder = match &self.trust {
            Trust::Platform => builder,
            Trust::Pinned(root) => builder.tls_certs_only([root.clone()]),
            Trust::WebPki => {
                let roots = rustls::RootCertStore::from_iter(
                    webpki_roots::TLS_SERVER_ROOTS.iter().cloned(),
                );
                let config = rustls::ClientConfig::builder_with_provider(Arc::new(
                    rustls::crypto::ring::default_provider(),
                ))
                .with_safe_default_protocol_versions()
                .map_err(|_| ClientError::Configuration)?
                .with_root_certificates(roots)
                .with_no_client_auth();
                builder.tls_backend_preconfigured(config)
            }
        };
        builder.build().map_err(|_| ClientError::Configuration)
    }
}
