//! Application status overrides survive received HTTP errors and finalization.
use super::{Measurements, Observation};
use opentelemetry::trace::{Status, TracerProvider};
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{Sampler, SdkTracerProvider, SpanData, SpanExporter},
};
use std::sync::{Arc, Mutex};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::layer::SubscriberExt;

#[derive(Debug)]
struct Export(Arc<Mutex<Vec<SpanData>>>);
impl SpanExporter for Export {
    async fn export(&self, spans: Vec<SpanData>) -> OTelSdkResult {
        self.0.lock().unwrap().extend(spans);
        Ok(())
    }
}
#[test]
fn application_overrides_survive_received_error_and_body_finalization() {
    for complete in [false, true] {
        for (before, status) in [
            (true, Status::Ok),
            (false, Status::Ok),
            (false, Status::error("application.rejected")),
        ] {
            let exported = Arc::new(Mutex::new(Vec::new()));
            let provider = SdkTracerProvider::builder()
                .with_sampler(Sampler::ParentBased(Box::new(Sampler::AlwaysOn)))
                .with_simple_exporter(Export(exported.clone()))
                .build();
            let subscriber = tracing_subscriber::registry().with(
                tracing_opentelemetry::layer().with_tracer(provider.tracer("client-override")),
            );
            tracing::subscriber::with_default(subscriber, || {
                let span = tracing::info_span!("client",
                        otel.kind = "client", otel.status_code = tracing::field::Empty,
                        http.response.status_code = tracing::field::Empty,
                        error.type = tracing::field::Empty, outcome = tracing::field::Empty);
                let entered = span.enter();
                let mut observation =
                    Observation::new(Measurements::new("override").unwrap(), span.clone());
                // Ok is final even if applied before headers. Custom Error descriptions
                // are asserted only after headers, when the application has their context.
                if before {
                    span.set_status(status.clone());
                }
                observation.received(404);
                if !before {
                    span.set_status(status.clone());
                }
                if complete {
                    observation.complete(404);
                }
                drop(observation);
                drop(entered);
                drop(span);
            });
            provider.force_flush().unwrap();
            let spans = exported.lock().unwrap();
            assert_eq!(spans.len(), 1);
            assert_eq!(
                spans[0].status, status,
                "complete={complete}, before={before}"
            );
            provider.shutdown().unwrap();
        }
    }
}
