//! Invalid and excessive diagnostic input cannot import baggage or stale context.

use super::extract_trace_context;
use axum::http::{HeaderMap, HeaderValue};
use opentelemetry::{baggage::BaggageExt, trace::TraceContextExt};
const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

#[test]
fn w3c_context_preserves_remote_ancestry_and_combines_state_without_baggage() {
    let mut headers = HeaderMap::new();
    headers.insert("traceparent", HeaderValue::from_static(PARENT));
    headers.append("tracestate", HeaderValue::from_static("vendor=one"));
    headers.append("tracestate", HeaderValue::from_static("other=two"));
    headers.insert("baggage", HeaderValue::from_static("password=known-secret"));
    let context = extract_trace_context(&headers);
    let span = context.span();
    let span = span.span_context();
    assert!(span.is_remote());
    assert!(span.is_sampled());
    assert_eq!(
        span.trace_id().to_string(),
        "4bf92f3577b34da6a3ce929d0e0e4736"
    );
    assert_eq!(span.span_id().to_string(), "00f067aa0ba902b7");
    assert_eq!(span.trace_state().header(), "vendor=one,other=two");
    assert!(context.baggage().is_empty());
}

#[test]
fn malformed_duplicate_and_oversized_parent_context_is_ignored() {
    for parent in [
        "invalid",
        "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
        &"a".repeat(513),
    ] {
        let mut headers = HeaderMap::new();
        headers.insert("traceparent", HeaderValue::from_str(parent).unwrap());
        assert!(
            !extract_trace_context(&headers)
                .span()
                .span_context()
                .is_valid()
        );
    }
    let mut headers = HeaderMap::new();
    headers.append("traceparent", HeaderValue::from_static(PARENT));
    headers.append("traceparent", HeaderValue::from_static(PARENT));
    assert!(
        !extract_trace_context(&headers)
            .span()
            .span_context()
            .is_valid()
    );
}

#[test]
fn excessive_state_is_dropped_without_losing_the_valid_parent() {
    let mut headers = HeaderMap::new();
    headers.insert("traceparent", HeaderValue::from_static(PARENT));
    headers.insert(
        "tracestate",
        HeaderValue::from_str(&format!("vendor={}", "a".repeat(512))).unwrap(),
    );
    let context = extract_trace_context(&headers);
    assert!(context.span().span_context().is_valid());
    assert!(
        context
            .span()
            .span_context()
            .trace_state()
            .header()
            .is_empty()
    );
}
