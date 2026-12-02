//! Correlate JSON under a scoped subscriber without relying on context activation.
#![cfg(feature = "otel")]

#[path = "telemetry_trace/correlation.rs"]
mod correlation;
#[path = "support/trace_export.rs"]
mod trace_export;
#[path = "support/trace_logs.rs"]
mod trace_logs;

use servlet::{
    ecosystem::{
        opentelemetry::trace::TracerProvider,
        tracing, tracing_opentelemetry,
        tracing_subscriber::{
            self, Layer,
            filter::{LevelFilter, Targets},
            layer::SubscriberExt,
        },
    },
    telemetry,
};
use trace_export::capture_spans;
use trace_logs::Logs;

#[test]
fn scoped_subscriber_correlates_json_with_context_activation_disabled() {
    let (provider, _) = capture_spans();
    let logs = Logs::default();
    let trace_filter = Targets::new()
        .with_default(LevelFilter::INFO)
        .with_target("servlet_fixture::log_only", LevelFilter::OFF);
    let subscriber = tracing_subscriber::registry()
        .with(telemetry::TraceJson::layer(logs.clone()).with_filter(LevelFilter::DEBUG))
        .with(
            tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("scoped"))
                .with_context_activation(false)
                .with_filter(trace_filter),
        );

    let expected = tracing::subscriber::with_default(subscriber, correlation::exercise);
    correlation::verify(&logs.text(), &expected);
    provider.shutdown().unwrap();
}
