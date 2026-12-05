//! Global admission and per-exchange budgets surround the complete router.

use super::{
    REQUEST_ID_HEADER, RejectionFormatter, RequestId,
    body::ExchangeBody,
    idle::IdleBody,
    problem::rejection_response,
    streaming::{StreamAdmission, StreamingGroup},
};
use crate::{
    AppConfig,
    lifecycle::Shared,
    telemetry::{Exchange, Outcome, OutcomeSlot},
};
use axum::{
    Router,
    body::Body,
    http::{Request, Response, StatusCode, header},
};
use http_body_util::Limited;
use std::{convert::Infallible, sync::Arc, time::Duration};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{Instant, timeout_at},
};
use tower::ServiceExt;
use tracing::Instrument;

// Fixed grace for transmitting a timeout problem, anchored to the original deadline.
const TIMEOUT_WRITE_ALLOWANCE: Duration = Duration::from_millis(250);

pub(crate) type HttpWrapper =
    Box<dyn FnOnce(Router) -> Result<Router, crate::task::BoxError> + Send>;

pub(crate) struct HttpState {
    router: Router,
    pub shared: Arc<Shared>,
    capacity: Arc<Semaphore>,
    streaming: Vec<StreamAdmission>,
    body_limit: usize,
    pub timeout: Duration,
    pub header_timeout: Duration,
    pub idle: Duration,
    admin: bool,
    rejection_formatter: Option<RejectionFormatter>,
}
impl HttpState {
    pub(crate) fn new(router: Router, shared: Arc<Shared>, config: &AppConfig) -> Self {
        Self {
            router: router
                .layer(axum::extract::DefaultBodyLimit::max(
                    config.request_body_limit,
                ))
                .layer(axum::middleware::from_fn(super::context::route)),
            shared,
            capacity: Arc::new(Semaphore::new(config.max_in_flight)),
            streaming: Vec::new(),
            body_limit: config.request_body_limit,
            timeout: config.request_timeout,
            header_timeout: config.header_timeout,
            idle: config.body_idle_timeout,
            admin: false,
            rejection_formatter: None,
        }
    }
    pub(crate) fn wrap_router(&mut self, wrap: HttpWrapper) -> Result<(), crate::task::BoxError> {
        self.router = wrap(std::mem::take(&mut self.router))?;
        Ok(())
    }

    pub(crate) fn with_rejection_formatter(
        mut self,
        formatter: Option<RejectionFormatter>,
    ) -> Self {
        self.rejection_formatter = formatter;
        self
    }

    pub(crate) fn with_streaming(mut self, groups: Vec<StreamingGroup>) -> Self {
        self.streaming = groups.into_iter().map(StreamAdmission::new).collect();
        self
    }

    pub(crate) fn administrative(router: Router, shared: Arc<Shared>) -> Self {
        let config = AppConfig {
            max_in_flight: 8,
            request_body_limit: 1024,
            request_timeout: Duration::from_secs(2),
            header_timeout: Duration::from_secs(2),
            body_idle_timeout: Duration::from_secs(1),
            ..AppConfig::default()
        };
        let mut state = Self::new(router, shared, &config);
        state.admin = true;
        state
    }
    pub(crate) async fn exchange(
        &self,
        mut request: Request<hyper::body::Incoming>,
        outcome: &OutcomeSlot,
    ) -> Result<Response<Body>, Infallible> {
        let id = match super::context::request_id() {
            Ok(id) => id,
            Err(_) => return Ok(self.request_id_unavailable()),
        };
        // Preserve forwarding headers as untrusted input for application ingress
        // middleware. Only the socket peer supplies ConnectInfo; IDs are generated.
        request.headers_mut().remove(REQUEST_ID_HEADER);
        #[cfg(feature = "otel")]
        let parent = crate::telemetry::extract_trace_context(request.headers());
        #[cfg(not(feature = "otel"))]
        let span = tracing::info_span!("request", application = %self.shared.name,
            request_id = %id.0, method = super::context::method(request.method()), route = tracing::field::Empty);
        #[cfg(feature = "otel")]
        let span = tracing::info_span!("request", application = %self.shared.name,
            request_id = %id.0, method = super::context::method(request.method()), route = tracing::field::Empty,
            http.request.method = super::context::method(request.method()),
            http.route = tracing::field::Empty,
            otel.kind = tracing::field::Empty,
            http.response.status_code = tracing::field::Empty);
        #[cfg(feature = "otel")]
        {
            use tracing_opentelemetry::OpenTelemetrySpanExt;
            span.record("otel.kind", "server");
            let _ = span.set_parent(parent);
        }
        request.extensions_mut().insert(id.clone());
        request
            .extensions_mut()
            .insert(super::context::RequestSpan(span.clone()));
        let response = self
            .admit(request.map(Body::new), &id, outcome)
            .instrument(span.clone())
            .await;
        let mut response = response;
        response.headers_mut().insert(
            REQUEST_ID_HEADER,
            header::HeaderValue::from_str(&id.0).expect("canonical ZLID is valid header text"),
        );
        #[cfg(feature = "otel")]
        {
            use tracing_opentelemetry::OpenTelemetrySpanExt;
            span.record(
                "http.response.status_code",
                i64::from(response.status().as_u16()),
            );
            if response.status().is_server_error() {
                span.set_attribute("error.type", "http.server_error");
                span.set_status(opentelemetry::trace::Status::error(""));
            }
        }
        if !self.admin {
            self.shared.metrics.response(response.status());
            span.in_scope(|| {
                tracing::info!(status = response.status().as_u16(), "response started")
            });
        }
        Ok(response)
    }
    async fn admit(
        &self,
        mut request: Request<Body>,
        id: &RequestId,
        outcome: &OutcomeSlot,
    ) -> Response<Body> {
        if !self.admin && !self.shared.admitting() {
            return self.reject(StatusCode::SERVICE_UNAVAILABLE, "shutting_down", id);
        }
        let stream = self
            .streaming
            .iter()
            .find(|stream| stream.group.contains(request.uri().path()));
        let (capacity, timeout, idle) =
            stream.map_or((&self.capacity, self.timeout, self.idle), |stream| {
                let policy = stream.group.policy;
                (&stream.capacity, policy.max_duration, policy.idle_timeout)
            });
        let Ok(permit) = capacity.clone().try_acquire_owned() else {
            return self.reject(StatusCode::SERVICE_UNAVAILABLE, "overloaded", id);
        };
        if !self.admin && !self.shared.admitting() {
            return self.reject(StatusCode::SERVICE_UNAVAILABLE, "shutting_down", id);
        }
        let observation = (!self.admin).then(|| self.shared.metrics.begin());
        *outcome.lock().unwrap_or_else(|e| e.into_inner()) =
            observation.as_ref().map(|value| value.token());
        let deadline = Instant::now() + timeout;
        request
            .extensions_mut()
            .insert(super::RequestDeadline(deadline));
        let (response, transfer_deadline) = if request
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|length| length.to_str().ok())
            .and_then(|length| length.parse::<u64>().ok())
            .is_some_and(|length| length > self.body_limit as u64)
        {
            if let Some(observation) = &observation {
                observation.mark(Outcome::Failed);
            }
            (
                self.reject(StatusCode::PAYLOAD_TOO_LARGE, "body_too_large", id),
                deadline,
            )
        } else {
            let request = request.map(|body| {
                Body::new(Limited::new(
                    IdleBody::new(body, idle)
                        .observe(observation.as_ref().map(|value| value.token())),
                    self.body_limit,
                ))
            });
            match timeout_at(deadline, self.router.clone().oneshot(request)).await {
                Ok(Ok(response)) => (response, deadline),
                Ok(Err(never)) => match never {},
                Err(_) => {
                    if let Some(observation) = &observation {
                        observation.mark(Outcome::TimedOut);
                    }
                    (
                        self.reject(StatusCode::GATEWAY_TIMEOUT, "request_timeout", id),
                        deadline + TIMEOUT_WRITE_ALLOWANCE,
                    )
                }
            }
        };
        self.finalize(
            response,
            permit,
            observation,
            TransferDeadline(transfer_deadline, idle),
        )
    }
    fn finalize(
        &self,
        response: Response<Body>,
        permit: OwnedSemaphorePermit,
        observation: Option<Exchange>,
        transfer: TransferDeadline,
    ) -> Response<Body> {
        let (mut parts, body) = response.into_parts();
        parts.extensions.insert(transfer);
        // A pipelined response can wait for the previous flush before Hyper polls it.
        let body = ExchangeBody::new(
            Body::new(IdleBody::on_first_poll(body, transfer.1)),
            permit,
            transfer.0,
        );
        let body = if let Some(observation) = observation {
            Body::new(super::observed::ObservedBody::new(
                body,
                observation,
                parts.status,
            ))
        } else {
            Body::new(body)
        };
        Response::from_parts(parts, body)
    }
    fn request_id_unavailable(&self) -> Response<Body> {
        if !self.admin {
            self.shared.metrics.rejected(false);
            self.shared
                .metrics
                .response(StatusCode::SERVICE_UNAVAILABLE);
        }
        tracing::info!(status = 503, "request ID generation failed");
        let mut response = Response::new(Body::empty());
        *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
        response.headers_mut().insert(
            header::CONNECTION,
            header::HeaderValue::from_static("close"),
        );
        response
            .extensions_mut()
            .insert(TransferDeadline(Instant::now() + self.idle, self.idle));
        response
    }
    fn reject(&self, status: StatusCode, code: &'static str, id: &RequestId) -> Response<Body> {
        if !self.admin {
            self.shared
                .metrics
                .rejected(matches!(code, "overloaded" | "shutting_down"));
        }
        rejection_response(status, code, id, self.rejection_formatter.as_ref())
    }
}

#[derive(Clone, Copy)]
pub(super) struct TransferDeadline(pub Instant, pub Duration);

#[cfg(test)]
#[path = "exchange_test.rs"]
mod exchange_test;
