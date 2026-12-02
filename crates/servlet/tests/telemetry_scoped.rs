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
        opentelemetry::trace::{TraceContextExt, TracerProvider},
        opentelemetry_sdk::trace::SdkTracer,
        tracing::{self, Subscriber},
        tracing_opentelemetry::{self, OpenTelemetrySpanExt},
        tracing_subscriber::{
            self, Layer,
            filter::{LevelFilter, Targets},
            layer::SubscriberExt,
        },
    },
    telemetry,
};
use std::sync::Arc;
use trace_export::capture_spans;
use trace_logs::Logs;

#[test]
fn scoped_subscriber_correlates_json_with_context_activation_disabled() {
    let (provider, _) = capture_spans();
    let logs = Logs::default();
    let subscriber = subscriber(provider.tracer("scoped"), logs.clone());
    let expected = tracing::subscriber::with_default(subscriber, correlation::exercise);
    correlation::verify(&logs.text(), &expected);
    provider.shutdown().unwrap();
}

#[test]
fn shared_subscriber_correlates_json_in_successive_scopes() {
    let (provider, _) = capture_spans();
    let logs = Logs::default();
    let subscriber = Arc::new(subscriber(provider.tracer("shared"), logs.clone()));

    for _ in 0..2 {
        let previous = logs.text().len();
        let expected = tracing::subscriber::with_default(subscriber.clone(), correlation::exercise);
        correlation::verify(&logs.text()[previous..], &expected);
    }
    provider.shutdown().unwrap();
}

#[test]
fn shared_dispatch_correlates_explicit_parent_before_span_entry() {
    let (provider, _) = capture_spans();
    let logs = Logs::default();
    let dispatch = tracing::Dispatch::new(subscriber(provider.tracer("dispatch"), logs.clone()));
    let expected = tracing::dispatcher::with_default(&dispatch, || {
        let parent = tracing::info_span!("unentered");
        tracing::info!(parent: &parent, "explicit parent");
        parent.context().span().span_context().clone()
    });

    let event: serde_json::Value = serde_json::from_str(&logs.text()).unwrap();
    assert_eq!(event["trace_id"], expected.trace_id().to_string());
    assert_eq!(event["span_id"], expected.span_id().to_string());
    provider.shutdown().unwrap();
}

fn subscriber(tracer: SdkTracer, logs: Logs) -> impl Subscriber + Send + Sync {
    let trace_filter = Targets::new()
        .with_default(LevelFilter::INFO)
        .with_target("servlet_fixture::log_only", LevelFilter::OFF);
    tracing_subscriber::registry()
        .with(telemetry::TraceJson::layer(logs).with_filter(LevelFilter::DEBUG))
        .with(
            tracing_opentelemetry::layer()
                .with_tracer(tracer)
                .with_context_activation(false)
                .with_filter(trace_filter),
        )
}
