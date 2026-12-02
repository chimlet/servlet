//! Real ancestry, explicit destination approval, and span lifetime through body EOF/drop.
#![cfg(all(feature = "client", feature = "otel"))]
#[path = "support/loopback_client.rs"]
mod loopback_client;
mod client_trace {
    pub(super) mod failures;
    pub(super) mod response_drop;
    pub(super) mod support;
}
#[path = "support/trace_export.rs"]
mod trace_export;
#[path = "support/trace_logs.rs"]
mod trace_logs;
use client_trace::support::{attribute, config, request};
use servlet::{
    App, Instrument,
    client::Client,
    ecosystem::{
        opentelemetry::trace::{SpanKind, Status, TracerProvider},
        tokio,
        tracing_subscriber::{self, layer::SubscriberExt},
    },
    sync::oneshot,
    time::{Instant, sleep},
    web::{RequestDeadline, State, http::HeaderMap},
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use trace_export::capture_spans;
use trace_logs::Logs;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn managed_clients_preserve_ancestry_and_end_spans_only_when_bodies_finish() {
    let (provider, exported) = capture_spans();
    let logs = Logs::default();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_subscriber::filter::LevelFilter::INFO)
        .with(
            servlet::ecosystem::tracing_opentelemetry::layer()
                .with_tracer(provider.tracer("client-test")),
        )
        .with(
            tracing_subscriber::fmt::layer()
                .json()
                .event_format(servlet::telemetry::TraceJson)
                .with_writer(logs.clone()),
        );
    servlet::ecosystem::tracing::subscriber::set_global_default(subscriber).unwrap();
    let received = Arc::new(Mutex::new(Vec::new()));
    let sink = received.clone();
    let downstream = App::new("catalog")
        .config(config())
        .get("/items/{id}", move |headers: HeaderMap| {
            let sink = sink.clone();
            async move {
                sink.lock().unwrap().push(headers);
                servlet::info!("catalog handled");
                "item"
            }
        })
        .start()
        .await
        .unwrap();
    let origin = format!("http://{}", downstream.local_addr().unwrap());
    let (send, receive) = oneshot::channel();
    let metrics = servlet::metrics::Registry::new();
    let upstream = App::new("orders")
        .metrics(metrics.clone())
        .config(config())
        .get(
            "/orders/{id}",
            |State(client): State<Client>, deadline: RequestDeadline| lookup(client, deadline),
        )
        .setup(move |mut ctx| async move {
            let approved = loopback_client::config(&origin)?
                .with_trace_context(true)
                .with_header("authorization", "Bearer private-credential")?;
            let catalog = ctx.http_client("catalog", approved)?;
            let plain = ctx.http_client("plain", loopback_client::config(&origin)?)?;
            let body = ctx.http_client(
                "body",
                loopback_client::config(&origin)?.with_trace_context(true),
            )?;
            let _ = send.send((plain, body));
            Ok(catalog)
        })
        .start()
        .await
        .unwrap();
    let (plain, body) = receive.await.unwrap();
    let parent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    request(
        upstream.local_addr().unwrap(),
        "/orders/private-inbound?token=private-query",
        parent,
    )
    .await;
    let unsampled = parent.strip_suffix("01").unwrap().to_owned() + "00";
    request(
        upstream.local_addr().unwrap(),
        "/orders/unsampled",
        &unsampled,
    )
    .await;
    async {
        plain
            .get("/items/plain")
            .unwrap()
            .send(Instant::now() + Duration::from_secs(2))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
    }
    .instrument(servlet::info_span!("plain-parent"))
    .await;
    {
        let headers = received.lock().unwrap();
        assert_eq!(headers.len(), 3);
        assert_eq!(headers[0]["authorization"], "Bearer private-credential");
        assert_eq!(headers[0]["tracestate"], "vendor=one");
        assert!(headers[1]["traceparent"].to_str().unwrap().ends_with("-00"));
        assert!(!headers[2].contains_key("traceparent"));
        assert!(!headers[2].contains_key("tracestate"));
        assert!(
            headers
                .iter()
                .all(|headers| !headers.contains_key("baggage"))
        );
    }
    // Returning response headers must leave the operation span open, even when
    // the complete body is already available on the local socket.
    let response = async {
        body.get("/items/private-body?key=private-outbound-query")
            .unwrap()
            .send(Instant::now() + Duration::from_secs(2))
            .await
            .unwrap()
    }
    .instrument(servlet::info_span!("body-parent"))
    .await;
    provider.force_flush().unwrap();
    assert!(
        !exported
            .lock()
            .unwrap()
            .iter()
            .any(|span| attribute(span, "client").as_deref() == Some("body"))
    );
    sleep(Duration::from_millis(20)).await;
    assert_eq!(response.bytes().await.unwrap(), b"item");
    let response = body
        .get("/items/drop")
        .unwrap()
        .send(Instant::now() + Duration::from_secs(2))
        .await
        .unwrap();
    drop(response);
    let output = metrics.encode().unwrap();
    for outcome in ["ok", "cancelled"] {
        assert!(
            output.contains(&format!(
                "servlet_client_requests_total{{client=\"body\",outcome=\"{outcome}\"}} 1"
            )),
            "{output}"
        );
    }
    client_trace::failures::exercise(&provider, &exported).await;
    client_trace::response_drop::exercise(&provider, &exported).await;
    upstream.handle().shutdown();
    downstream.handle().shutdown();
    upstream.wait().await.unwrap();
    downstream.wait().await.unwrap();
    provider.force_flush().unwrap();
    {
        let spans = exported.lock().unwrap();
        let trace: Vec<_> = spans
            .iter()
            .filter(|s| s.span_context.trace_id().to_string() == "4bf92f3577b34da6a3ce929d0e0e4736")
            .collect();
        assert_eq!(trace.len(), 4, "unsampled operation must not export");
        let server = trace.iter().find(|s| s.name == "GET /orders/{id}").unwrap();
        let business = trace.iter().find(|s| s.name == "orders.lookup").unwrap();
        let client = trace.iter().find(|s| s.name == "http.client").unwrap();
        let downstream = trace.iter().find(|s| s.name == "GET /items/{id}").unwrap();
        assert_eq!(server.parent_span_id.to_string(), "00f067aa0ba902b7");
        assert_eq!(business.parent_span_id, server.span_context.span_id());
        assert_eq!(client.parent_span_id, business.span_context.span_id());
        assert_eq!(client.span_kind, SpanKind::Client);
        assert_eq!(downstream.parent_span_id, client.span_context.span_id());
        assert!(downstream.parent_span_is_remote);
        assert_eq!(
            attribute(client, "http.request.method").as_deref(),
            Some("GET")
        );
        assert_eq!(
            attribute(client, "http.response.status_code").as_deref(),
            Some("200")
        );
        assert_eq!(attribute(client, "outcome").as_deref(), Some("ok"));
        assert!(
            received.lock().unwrap()[0]["traceparent"]
                .to_str()
                .unwrap()
                .contains(&client.span_context.span_id().to_string())
        );
        let bodies: Vec<_> = spans
            .iter()
            .filter(|s| attribute(s, "client").as_deref() == Some("body"))
            .collect();
        assert_eq!(bodies.len(), 2);
        let complete = bodies
            .iter()
            .find(|s| attribute(s, "outcome").as_deref() == Some("ok"))
            .unwrap();
        assert!(
            complete
                .end_time
                .duration_since(complete.start_time)
                .unwrap()
                >= Duration::from_millis(20)
        );
        let dropped = bodies
            .iter()
            .find(|s| attribute(s, "outcome").as_deref() == Some("cancelled"))
            .unwrap();
        assert_eq!(dropped.status, Status::Unset);
        assert_eq!(attribute(dropped, "error.type"), None);
        assert_eq!(complete.status, Status::Unset);
        assert_eq!(client.status, Status::Unset);
        let text = format!("{spans:?}\n{}", logs.text());
        for secret in [
            "private-inbound",
            "private-item",
            "private-query",
            "private-credential",
            "private-body",
            "private-outbound-query",
            "private-baggage",
            "private-request-body",
        ] {
            assert!(!text.contains(secret), "leaked {secret}");
        }
    }
    provider.shutdown().unwrap();
}
#[servlet::instrument(name = "orders.lookup")]
async fn lookup(client: Client, deadline: RequestDeadline) -> &'static str {
    tokio::task::yield_now().await;
    servlet::info!("looking up item");
    let response = client
        .get("/items/private-item?token=private-query")
        .unwrap()
        .body(b"private-request-body".to_vec())
        .unwrap()
        .send(deadline.instant())
        .await
        .unwrap();
    assert_eq!(response.bytes().await.unwrap(), b"item");
    "ordered"
}
