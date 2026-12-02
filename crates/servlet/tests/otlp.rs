//! Real OTLP/HTTP and process teardown qualification, each bootstrap in a fresh child.
#![cfg(feature = "otel")]
mod otlp {
    pub(crate) mod collector;
    pub(crate) mod probe;
}
use opentelemetry_proto::tonic::trace::v1::Span;
use otlp::collector::Collector;
use std::{
    io::Read,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

#[test]
fn trace_probe() {
    if let Ok(mode) = std::env::var("TEST_SERVLET_TRACE_MODE") {
        otlp::probe::run(&mode);
    }
}
fn child(mode: &str, endpoint: &str, compression: bool) -> (String, String, Duration) {
    let start = Instant::now();
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", "trace_probe", "--nocapture"])
        .env("TEST_SERVLET_TRACE_MODE", mode)
        .env("TEST_SERVLET_TRACE_ENDPOINT", endpoint)
        .env(
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
            "http://127.0.0.1:1/forbidden",
        )
        .env(
            "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
            "authorization=environment-secret,x-leaked=bad",
        )
        .env("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT", "99999")
        .env("HTTPS_PROXY", "http://127.0.0.1:1")
        .env("HTTP_PROXY", "http://127.0.0.1:1")
        .env_remove("OTEL_EXPORTER_OTLP_COMPRESSION")
        .env_remove("OTEL_EXPORTER_OTLP_TRACES_COMPRESSION");
    if compression {
        command.env("OTEL_EXPORTER_OTLP_COMPRESSION", "gzip");
    }
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut output = child.stdout.take().unwrap();
    let mut errors = child.stderr.take().unwrap();
    let stdout = std::thread::spawn(move || {
        let mut text = String::new();
        output.read_to_string(&mut text).unwrap();
        text
    });
    let stderr = std::thread::spawn(move || {
        let mut text = String::new();
        errors.read_to_string(&mut text).unwrap();
        text
    });
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break status;
        }
        if start.elapsed() > Duration::from_secs(10) {
            child.kill().unwrap();
            let _ = child.wait();
            panic!("trace child exceeded deadline");
        }
        std::thread::sleep(Duration::from_millis(5));
    };
    let stdout = stdout.join().unwrap();
    let stderr = stderr.join().unwrap();
    assert!(status.success(), "{mode}: {stdout} {stderr}");
    assert!(!stderr.contains("environment-secret"));
    assert!(!stderr.contains("explicit-secret"));
    (stdout, stderr, start.elapsed())
}

#[test]
fn real_otlp_delivers_bounded_native_spans_and_flushes_success_error_and_unwind() {
    for mode in ["success", "error", "panic"] {
        let collector = Collector::start("success");
        let (stdout, stderr, elapsed) = child(mode, &collector.endpoint(), false);
        assert!(elapsed < Duration::from_secs(5), "{mode}: {elapsed:?}");
        assert!(stdout.contains("TRACE_EXPORTED="));
        let requests = collector.finish();
        assert!(!requests.is_empty(), "{mode} must flush traces");
        let mut spans: Vec<Span> = Vec::new();
        for request in requests {
            for resource in request.resource_spans {
                let attributes = resource.resource.unwrap().attributes;
                for (key, expected) in [
                    ("service.name", "orders"),
                    ("service.version", "test-version"),
                    ("deployment.environment.name", "test"),
                ] {
                    let kv = attributes.iter().find(|kv| kv.key == key).unwrap();
                    assert_eq!(string_value(kv.value.as_ref().unwrap()), expected);
                }
                for scope in resource.scope_spans {
                    spans.extend(scope.spans);
                }
            }
        }
        let bounded = spans
            .iter()
            .find(|s| s.name == "bounded.operation")
            .unwrap();
        assert_eq!(bounded.attributes.len(), 32);
        assert_eq!(bounded.events.len(), 8);
        assert_eq!(bounded.links.len(), 4);
        assert_eq!(bounded.status.as_ref().unwrap().message.len(), 256);
        for event in &bounded.events {
            assert!(event.name.len() <= 256);
            assert_eq!(event.attributes.len(), 8);
            assert!(
                event
                    .attributes
                    .iter()
                    .all(|kv| string_value(kv.value.as_ref().unwrap()).len() <= 256)
            );
        }
        for link in &bounded.links {
            assert_eq!(link.attributes.len(), 8);
            assert!(
                link.attributes
                    .iter()
                    .all(|kv| string_value(kv.value.as_ref().unwrap()).len() <= 256)
            );
        }
        let payload = bounded
            .attributes
            .iter()
            .find(|kv| kv.key == "payload")
            .unwrap();
        assert_eq!(string_value(payload.value.as_ref().unwrap()).len(), 256);
        let request = spans.iter().find(|s| s.name == "GET /orders/{id}").unwrap();
        assert_eq!(
            request.trace_id,
            [
                0x4b, 0xf9, 0x2f, 0x35, 0x77, 0xb3, 0x4d, 0xa6, 0xa3, 0xce, 0x92, 0x9d, 0x0e, 0x0e,
                0x47, 0x36
            ]
        );
        let logs: Vec<serde_json::Value> = stderr
            .lines()
            .filter_map(|s| serde_json::from_str(s).ok())
            .collect();
        let event = logs
            .iter()
            .find(|v| v["fields"]["message"] == "trace correlation")
            .unwrap();
        assert_eq!(event["trace_id"], "4bf92f3577b34da6a3ce929d0e0e4736");
        assert!(event["span_id"].as_str().is_some());
    }
}
#[test]
fn unavailable_stalled_rejecting_and_redirecting_collectors_cannot_break_readiness_or_teardown() {
    for mode in [
        "unavailable",
        "stall",
        "reject",
        "partial",
        "oversize",
        "gzip-ack",
        "redirect",
    ] {
        let collector = Collector::start(mode);
        let endpoint = collector.endpoint();
        if mode == "unavailable" {
            drop(collector);
            let (out, _, elapsed) = child(mode, &endpoint, false);
            assert!(out.contains("TRACE_FAILED=true"));
            assert!(elapsed < Duration::from_secs(5));
            continue;
        }
        let (out, _, elapsed) = child(mode, &endpoint, false);
        assert!(out.contains("TRACE_FAILED=true"), "{mode}: {out}");
        assert!(out.contains("TRACE_DROPPED=true"), "{mode}: {out}");
        assert!(elapsed < Duration::from_secs(3), "{mode}: {elapsed:?}");
        let requests = collector.finish();
        assert!(
            !requests.is_empty(),
            "collector must observe the attempt for {mode}"
        );
        let mut identities = std::collections::HashSet::new();
        for span in requests
            .iter()
            .flat_map(|r| &r.resource_spans)
            .flat_map(|r| &r.scope_spans)
            .flat_map(|s| &s.spans)
        {
            assert!(
                identities.insert(span.span_id.clone()),
                "a batch was retried for {mode}"
            );
        }
    }
}
#[test]
fn zero_root_sampling_still_honors_a_sampled_remote_parent() {
    let collector = Collector::start("success");
    child("sampled-parent", &collector.endpoint(), false);
    let requests = collector.finish();
    let spans: Vec<_> = requests
        .iter()
        .flat_map(|r| &r.resource_spans)
        .flat_map(|r| &r.scope_spans)
        .flat_map(|s| &s.spans)
        .collect();
    assert_eq!(spans.len(), 1);
    assert_eq!(spans[0].name, "GET /orders/{id}");
}

#[test]
fn compression_environment_is_rejected_before_polling_application() {
    let collector = Collector::start("success");
    let (stdout, _, _) = child("compression", &collector.endpoint(), true);
    assert!(stdout.contains("CONFIG_REJECTED"));
    assert!(collector.finish().is_empty());
}
fn string_value(value: &opentelemetry_proto::tonic::common::v1::AnyValue) -> &str {
    use opentelemetry_proto::tonic::common::v1::any_value::Value;
    if let Some(Value::StringValue(value)) = &value.value {
        value
    } else {
        panic!("expected string")
    }
}
