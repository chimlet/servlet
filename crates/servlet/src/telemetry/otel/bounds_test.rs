//! Verify payload lengths and allocation limits through the native span pipeline.
use super::{super::tracer::BoundedTracer, *};
use opentelemetry::trace::{
    SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState, TracerProvider,
};
use opentelemetry_sdk::{
    error::OTelSdkResult,
    trace::{Sampler, SdkTracerProvider, SpanData, SpanExporter, SpanLimits},
};
use std::sync::{Arc, mpsc};
use tracing_opentelemetry::OpenTelemetrySpanExt;
use tracing_subscriber::layer::SubscriberExt;

#[test]
fn payload_limits_preserve_valid_utf8_and_bound_whole_arrays() {
    let limits = TraceLimits {
        value_bytes: 64,
        ..TraceLimits::default()
    };
    assert_eq!(text("😊".repeat(50), 65).len(), 64);

    let mut owned = String::with_capacity(4096);
    owned.push_str("short");
    let Cow::Owned(bounded) = text(owned, limits.value_bytes) else {
        panic!("expected owned text");
    };
    assert_eq!(bounded, "short");
    assert!(bounded.capacity() <= limits.value_bytes);

    let mut kv = KeyValue::new("k".repeat(200), "😊".repeat(50));
    attribute(&mut kv, &limits);
    assert_eq!(kv.key.as_str().len(), 128);
    assert_eq!(kv.value.to_string().len(), 64);

    let value = Value::Array(Array::String(vec!["a".repeat(100).into(); 20]));
    let mut kv = KeyValue::new("array", value);
    attribute(&mut kv, &limits);
    let Value::Array(Array::String(values)) = kv.value else {
        panic!("expected array")
    };
    assert_eq!(values.len(), 16);
    assert!(values.capacity() <= 16);
    assert_eq!(values.iter().map(|s| s.as_str().len()).sum::<usize>(), 64);

    let Status::Error { description } = status(Status::error("e".repeat(100)), &limits) else {
        panic!("expected error")
    };
    assert_eq!(description.len(), 64);
}

#[test]
fn completed_span_releases_oversized_recording_payloads() {
    let span = completed_span(|span, _| {
        assert!(span.context().span().is_recording());
        span.set_attribute("array", Value::Array(Array::I64(vec![42; 4096])));
        span.add_event("event", oversized_attributes());
        span.add_link_with_attributes(link_context(), oversized_attributes());
    });
    let limits = TraceLimits::default();

    let array = span
        .attributes
        .iter()
        .find(|kv| kv.key.as_str() == "array")
        .unwrap();
    let Value::Array(Array::I64(values)) = &array.value else {
        panic!("expected integer array");
    };
    assert_eq!(values.len(), limits.value_bytes / size_of::<i64>());
    assert!(values.capacity() <= limits.value_bytes / size_of::<i64>());

    let event = span
        .events
        .iter()
        .find(|event| event.name == "event")
        .unwrap();
    assert_eq!(event.attributes.len(), limits.nested_attributes as usize);
    assert!(event.attributes.capacity() <= limits.nested_attributes as usize);
    let link = &span.links[0];
    assert_eq!(link.attributes.len(), limits.nested_attributes as usize);
    assert!(link.attributes.capacity() <= limits.nested_attributes as usize);
}

#[test]
fn completed_span_releases_oversized_builder_collections() {
    let span = completed_span(|span, limits| {
        // Keep the tracing span unentered so these values populate the builder.
        for _ in 0..=limits.attributes {
            span.set_attribute("builder.field", true);
        }
        span.add_event("event", oversized_attributes());
        for _ in 0..limits.events {
            span.add_event("extra", Vec::new());
        }
        span.add_link_with_attributes(link_context(), oversized_attributes());
        for _ in 0..limits.links {
            span.add_link(link_context());
        }
    });
    let limits = TraceLimits::default();

    assert_eq!(span.attributes.len(), limits.attributes as usize);
    assert!(span.attributes.capacity() <= limits.attributes as usize);
    assert_eq!(span.events.len(), limits.events as usize);
    assert!(span.events.events.capacity() <= limits.events as usize);
    assert_eq!(span.events[0].name, "event");
    assert_eq!(
        span.events[0].attributes.len(),
        limits.nested_attributes as usize
    );
    assert!(span.events[0].attributes.capacity() <= limits.nested_attributes as usize);
    assert_eq!(span.links.len(), limits.links as usize);
    assert!(span.links.links.capacity() <= limits.links as usize);
    assert_eq!(
        span.links[0].attributes.len(),
        limits.nested_attributes as usize
    );
    assert!(span.links[0].attributes.capacity() <= limits.nested_attributes as usize);
}

fn completed_span(record: impl FnOnce(&tracing::Span, &TraceLimits)) -> SpanData {
    let limits = Arc::new(TraceLimits::default());
    let (sender, receiver) = mpsc::channel();
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::AlwaysOn)
        .with_simple_exporter(Capture(sender))
        .with_span_limits(SpanLimits {
            max_attributes_per_span: limits.attributes,
            max_events_per_span: limits.events,
            max_links_per_span: limits.links,
            max_attributes_per_event: limits.nested_attributes,
            max_attributes_per_link: limits.nested_attributes,
        })
        .build();
    let tracer = BoundedTracer {
        inner: provider.tracer("allocation-test"),
        limits: limits.clone(),
    };
    let subscriber =
        tracing_subscriber::registry().with(tracing_opentelemetry::layer().with_tracer(tracer));
    tracing::subscriber::with_default(subscriber, || {
        record(&tracing::info_span!("allocation-bounds"), &limits);
    });
    receiver.try_recv().expect("one completed span")
}

fn oversized_attributes() -> Vec<KeyValue> {
    vec![KeyValue::new("field", true); 4096]
}

fn link_context() -> SpanContext {
    SpanContext::new(
        TraceId::from(1_u128),
        SpanId::from(1_u64),
        TraceFlags::SAMPLED,
        true,
        TraceState::default(),
    )
}

// Move the native SpanData without cloning it: cloning a Vec can hide excess capacity.
#[derive(Debug)]
struct Capture(mpsc::Sender<SpanData>);

impl SpanExporter for Capture {
    async fn export(&self, spans: Vec<SpanData>) -> OTelSdkResult {
        for span in spans {
            self.0.send(span).unwrap();
        }
        Ok(())
    }
}
