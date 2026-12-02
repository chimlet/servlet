//! Real network propagation and native exported ancestry, isolated global subscriber.
#![cfg(feature = "otel")]
mod telemetry_trace {
    pub(crate) mod body;
    pub(crate) mod correlation;
    pub(crate) mod support;
}
#[path = "support/trace_export.rs"]
mod trace_export;
#[path = "support/trace_logs.rs"]
mod trace_logs;
use servlet::{
    App, Instrument,
    ecosystem::{
        opentelemetry::trace::{SpanKind, TracerProvider},
        tokio,
    },
    telemetry,
    web::http::HeaderMap,
};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use telemetry_trace::{
    correlation,
    support::{config, request, request_method, response_id},
};
use trace_export::capture_spans;
use trace_logs::Logs;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_services_preserve_remote_ancestry_without_baggage_and_correlate_json() {
    let (provider, spans) = capture_spans();
    let logs = Logs::default();
    use servlet::ecosystem::tracing_subscriber::{
        self, Layer,
        filter::{LevelFilter, Targets},
        layer::SubscriberExt,
    };
    let trace_filter = Targets::new()
        .with_default(LevelFilter::INFO)
        .with_target("servlet_fixture::log_only", LevelFilter::OFF);
    let subscriber = tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .json()
                .event_format(telemetry::TraceJson)
                .with_writer(logs.clone())
                .with_filter(LevelFilter::DEBUG),
        )
        .with(
            servlet::ecosystem::tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("test"))
                .with_filter(trace_filter),
        );
    servlet::ecosystem::tracing::subscriber::set_global_default(subscriber).unwrap();
    let expected_correlation = correlation::exercise();
    let received = Arc::new(Mutex::new(Vec::<HeaderMap>::new()));
    let sink = received.clone();
    let downstream = App::new("downstream")
        .config(config())
        .get("/items/{id}", move |headers: HeaderMap| {
            let sink = sink.clone();
            async move {
                sink.lock().unwrap().push(headers);
                servlet::info!("downstream handled");
                "downstream"
            }
        })
        .start()
        .await
        .unwrap();
    let destination = downstream.local_addr().unwrap();
    let upstream = App::new("upstream")
        .config(config())
        .get("/orders/{id}", move || operation(destination))
        .get("/failure", || async {
            servlet::web::http::StatusCode::INTERNAL_SERVER_ERROR
        })
        .start()
        .await
        .unwrap();
    let address = upstream.local_addr().unwrap();
    let parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    let response = request(address, "/orders/secret-url?token=secret-query", &format!("traceparent: {parent}\r\ntracestate: vendor=one\r\nbaggage: secret-baggage=value\r\nx-request-id: untrusted-id\r\n")).await;
    assert!(response.starts_with("HTTP/1.1 200"));
    let first = received.lock().unwrap()[0].clone();
    assert!(!first.contains_key("baggage"));
    assert_eq!(first["tracestate"], "vendor=one");
    assert_ne!(response_id(&response), "untrusted-id");
    let unsampled = parent.strip_suffix("01").unwrap().to_owned() + "00";
    request(
        address,
        "/orders/2",
        &format!("traceparent: {unsampled}\r\n"),
    )
    .await;
    assert!(
        received.lock().unwrap()[1]["traceparent"]
            .to_str()
            .unwrap()
            .ends_with("-00")
    );
    request(address, "/orders/3", "traceparent: broken\r\n").await;
    let third = received.lock().unwrap()[2]["traceparent"]
        .to_str()
        .unwrap()
        .to_owned();
    assert!(!third.contains("4bf92f3577b34da6a3ce929d0e0e4736"));
    request(address, "/failure", "").await;
    request_method(
        address,
        "PRIVATE-METHOD",
        "/orders/private-method?token=secret-query",
        "",
    )
    .await;
    request_method(address, "QUERY", "/orders/query-id", "").await;
    telemetry_trace::body::exercise(&provider, &spans).await;
    upstream.handle().shutdown();
    downstream.handle().shutdown();
    upstream.wait().await.unwrap();
    downstream.wait().await.unwrap();
    provider.force_flush().unwrap();
    let spans = spans.lock().unwrap();
    let trace: Vec<_> = spans
        .iter()
        .filter(|s| s.span_context.trace_id().to_string() == "4bf92f3577b34da6a3ce929d0e0e4736")
        .collect();
    assert_eq!(
        trace.len(),
        4,
        "unsampled request must not export any spans"
    );
    let server = trace
        .iter()
        .find(|s| s.name == "GET /orders/{id}")
        .unwrap_or_else(|| {
            panic!(
                "names: {:?}",
                trace.iter().map(|s| &s.name).collect::<Vec<_>>()
            )
        });
    let business = trace.iter().find(|s| s.name == "orders.lookup").unwrap();
    let client = trace.iter().find(|s| s.name == "inventory.lookup").unwrap();
    let downstream = trace.iter().find(|s| s.name == "GET /items/{id}").unwrap();
    assert_eq!(server.parent_span_id.to_string(), "00f067aa0ba902b7");
    assert!(server.parent_span_is_remote);
    assert_eq!(server.span_kind, SpanKind::Server);
    assert_eq!(business.parent_span_id, server.span_context.span_id());
    assert_eq!(client.parent_span_id, business.span_context.span_id());
    assert_eq!(client.span_kind, SpanKind::Client);
    assert_eq!(downstream.parent_span_id, client.span_context.span_id());
    assert!(downstream.parent_span_is_remote);
    assert_eq!(downstream.span_kind, SpanKind::Server);
    assert!(
        first["traceparent"]
            .to_str()
            .unwrap()
            .contains(&client.span_context.span_id().to_string())
    );
    for span in &trace {
        assert!(span.end_time >= span.start_time);
    }
    let failure = spans.iter().find(|s| s.name == "GET /failure").unwrap();
    assert!(matches!(
        failure.status,
        servlet::ecosystem::opentelemetry::trace::Status::Error { .. }
    ));
    assert!(
        failure
            .attributes
            .iter()
            .any(|kv| kv.key.as_str() == "http.response.status_code"
                && kv.value.to_string() == "500")
    );
    let servers: Vec<_> = spans
        .iter()
        .filter(|s| {
            s.span_kind == SpanKind::Server
                && s.attributes
                    .iter()
                    .any(|a| a.key.as_str() == "application" && a.value.as_str() == "upstream")
        })
        .collect();
    for span in &servers {
        let attr = |key: &str| {
            span.attributes
                .iter()
                .find(|a| a.key.as_str() == key)
                .map(|a| a.value.to_string())
        };
        assert_eq!(attr("http.route"), attr("route"));
        assert_eq!(attr("http.request.method"), attr("method"));
    }
    assert_eq!(
        servers
            .iter()
            .filter(|s| s.name == "GET /orders/{id}")
            .count(),
        2
    );
    for (name, method) in [
        ("HTTP /orders/{id}", "_OTHER"),
        ("QUERY /orders/{id}", "QUERY"),
    ] {
        let span = servers.iter().find(|s| s.name == name).unwrap();
        assert!(
            span.attributes
                .iter()
                .any(|a| a.key.as_str() == "http.request.method" && a.value.as_str() == method)
        );
    }
    assert!(!format!("{spans:?}").contains("secret-query"));
    assert!(!format!("{spans:?}").contains("private-method"));
    assert!(!format!("{spans:?}").contains("PRIVATE-METHOD"));
    let log_text = logs.text();
    correlation::verify(&log_text, &expected_correlation);
    let events: Vec<serde_json::Value> = log_text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let event = events
        .iter()
        .find(|v| {
            v["fields"]["message"] == "business lookup"
                && v["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
        })
        .unwrap();
    assert_eq!(
        event["span_id"],
        business.span_context.span_id().to_string()
    );
    let request_span = event["spans"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == "request")
        .unwrap();
    assert_eq!(request_span["request_id"], response_id(&response));
    assert!(!log_text.contains("secret-url"));
    assert!(!log_text.contains("secret-query"));
    assert!(!log_text.contains("secret-baggage"));
    provider.shutdown().unwrap();
}

#[servlet::instrument(name = "orders.lookup")]
async fn operation(destination: SocketAddr) -> &'static str {
    servlet::ecosystem::tokio::task::yield_now().await;
    servlet::info!("business lookup");
    async move {
        let mut headers = HeaderMap::new();
        headers.insert("baggage", "must-be-removed".parse().unwrap());
        headers.insert("traceparent", "stale".parse().unwrap());
        assert!(telemetry::inject_trace_context(&mut headers));
        let headers: String = headers
            .iter()
            .map(|(k, v)| format!("{}: {}\r\n", k, v.to_str().unwrap()))
            .collect();
        let response = request(destination, "/items/42", &headers).await;
        assert!(response.ends_with("downstream"));
    }
    .instrument(servlet::info_span!(
        "inventory.lookup",
        otel.kind = "client"
    ))
    .await;
    "upstream"
}
