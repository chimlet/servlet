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
fn shared_subscriber_correlates_both_filtered_json_outputs() {
    for debug_first in [true, false] {
        let (provider, _) = capture_spans();
        let debug_logs = Logs::default();
        let info_logs = Logs::default();
        let debug = (debug_logs.clone(), LevelFilter::DEBUG);
        let info = (info_logs.clone(), LevelFilter::INFO);
        let ((first, first_filter), (second, second_filter)) = if debug_first {
            (debug, info)
        } else {
            (info, debug)
        };
        let subscriber = Arc::new(
            tracing_subscriber::registry()
                .with(telemetry::TraceJson::layer(first).with_filter(first_filter))
                .with(telemetry::TraceJson::layer(second).with_filter(second_filter))
                .with(
                    tracing_opentelemetry::layer()
                        .with_tracer(provider.tracer("multi-output"))
                        .with_context_activation(false)
                        .with_filter(LevelFilter::DEBUG),
                ),
        );

        let expected = tracing::subscriber::with_default(subscriber, || {
            let request = tracing::info_span!("request");
            let (child_context, unentered) = request.in_scope(|| {
                let child = tracing::debug_span!("child");
                let child_context = child.in_scope(|| {
                    let context = telemetry::current_trace_context().unwrap();
                    assert_ne!(
                        context.span_id(),
                        request.context().span().span_context().span_id()
                    );
                    tracing::info!("entered child");
                    context
                });
                (child_context, tracing::info_span!("unentered"))
            });

            // There is no current span here. Find the entered request through
            // the explicit parent's recorded ancestry.
            tracing::info!(parent: &unentered, "unentered child");
            let unentered_context = unentered.context().span().span_context().clone();
            [child_context, unentered_context]
        });

        for logs in [debug_logs, info_logs] {
            let output = logs.text();
            let events: Vec<serde_json::Value> = output
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(events.len(), 2, "{output}");
            for (event, context) in events.iter().zip(&expected) {
                assert!(context.is_valid());
                assert_eq!(
                    event["trace_id"],
                    context.trace_id().to_string(),
                    "{output}"
                );
                assert_eq!(event["span_id"], context.span_id().to_string(), "{output}");
            }
        }
        provider.shutdown().unwrap();
    }
}

#[test]
fn shared_subscriber_rejects_an_unrelated_dispatch_with_the_same_span_id() {
    let (provider, _) = capture_spans();
    let logs = Logs::default();
    let owner = Arc::new(subscriber(provider.tracer("owner"), logs.clone()));
    let unrelated = Arc::new(subscriber(provider.tracer("unrelated"), Logs::default()));
    let expected = tracing::subscriber::with_default(owner, || {
        let ours = tracing::info_span!("owned span");
        let (_other, entered) = tracing::subscriber::with_default(unrelated, || {
            let other = tracing::info_span!("unrelated span");
            assert_eq!(ours.id().unwrap(), other.id().unwrap());
            other.in_scope(|| assert!(telemetry::current_trace_context().unwrap().is_valid()));
            // Keep the unrelated span and its own dispatcher capture alive.
            (other, ours.enter())
        });
        tracing::info!("entered with unrelated default");
        drop(entered);

        ours.in_scope(|| {
            tracing::info!("entered with owning default");
            telemetry::current_trace_context().unwrap()
        })
    });

    let output = logs.text();
    let events: Vec<serde_json::Value> = output
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(events.len(), 2, "{output}");
    assert!(events[0].get("trace_id").is_none(), "{output}");
    assert!(events[0].get("span_id").is_none(), "{output}");
    assert_eq!(
        events[1]["trace_id"],
        expected.trace_id().to_string(),
        "{output}"
    );
    assert_eq!(
        events[1]["span_id"],
        expected.span_id().to_string(),
        "{output}"
    );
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
