//! Explicit event parents and valid native JSON are preserved without leaking scope.
use servlet::{ecosystem::opentelemetry::trace::SpanContext, telemetry, web::http::HeaderMap};

pub(crate) fn exercise() -> [SpanContext; 2] {
    let first = servlet::info_span!("first");
    let second = servlet::info_span!(parent: None, "second");
    let _entered = first.enter();
    let before = telemetry::current_trace_context().unwrap();
    servlet::info!(message = "contextual", escaped = "quote \" and newline\n");
    servlet::info!(parent: &second, "explicit parent");
    assert_eq!(before, telemetry::current_trace_context().unwrap());
    servlet::info!(parent: None, "explicit root");
    servlet::info!("restored parent");

    let level = servlet::debug_span!("log-only level");
    let target = servlet::info_span!(target: "servlet_fixture::log_only", "log-only target");
    for (span, message) in [
        (&level, "nested level-filtered span"),
        (&target, "nested target-filtered span"),
    ] {
        assert!(!span.is_disabled());
        let _entered = span.enter();
        assert_eq!(telemetry::current_trace_context().as_ref(), Some(&before));
        let mut headers = HeaderMap::new();
        assert!(telemetry::inject_trace_context(&mut headers));
        let expected = format!(
            "00-{}-{}-{:02x}",
            before.trace_id(),
            before.span_id(),
            before.trace_flags(),
        );
        assert_eq!(headers["traceparent"], expected);
        servlet::info!(message = message);
    }

    let root = servlet::debug_span!(parent: None, "log-only root");
    {
        let _entered = root.enter();
        assert!(telemetry::current_trace_context().is_none());
        let mut headers = HeaderMap::new();
        headers.insert("traceparent", "stale".parse().unwrap());
        assert!(!telemetry::inject_trace_context(&mut headers));
        assert!(!headers.contains_key("traceparent"));
        servlet::info!("inside log-only root");
    }

    let _entered = second.enter();
    servlet::info!(parent: &level, "explicit log-only parent");
    let explicit = telemetry::current_trace_context().unwrap();
    assert_ne!(explicit, before);
    [before, explicit]
}

pub(crate) fn verify(logs: &str, expected: &[SpanContext; 2]) {
    let events: Vec<serde_json::Value> = logs
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let find = |message| {
        events
            .iter()
            .find(|v| v["fields"]["message"] == message)
            .unwrap()
    };
    let contextual = find("contextual");
    let explicit = find("explicit parent");
    let root = find("explicit root");
    let restored = find("restored parent");
    assert_eq!(contextual["fields"]["escaped"], "quote \" and newline\n");
    for (event, context) in [contextual, explicit].into_iter().zip(expected) {
        assert_eq!(event["trace_id"], context.trace_id().to_string());
        assert_eq!(event["span_id"], context.span_id().to_string());
    }
    assert_eq!(explicit["span"]["name"], "second");
    assert!(root.get("trace_id").is_none());
    assert_eq!(contextual["span_id"], restored["span_id"]);

    for (message, leaf) in [
        ("nested level-filtered span", "log-only level"),
        ("nested target-filtered span", "log-only target"),
        ("explicit log-only parent", "log-only level"),
    ] {
        let event = find(message);
        assert_eq!(event["span"]["name"], leaf);
        assert_eq!(event["trace_id"], contextual["trace_id"]);
        assert_eq!(event["span_id"], contextual["span_id"]);
    }
    assert!(find("inside log-only root").get("trace_id").is_none());
}
