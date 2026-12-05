//! The HTTP wrapper and Servlet retain distinct spans under a process subscriber.
#![cfg(feature = "otel")]

#[path = "telemetry_trace/support.rs"]
mod support;
#[path = "support/trace_export.rs"]
mod trace_export;

use servlet::{
    App, Instrument,
    ecosystem::{
        opentelemetry::trace::{SpanKind, TracerProvider},
        tokio, tracing, tracing_opentelemetry,
        tracing_subscriber::{self, layer::SubscriberExt},
    },
    web::{
        Request, Router,
        middleware::{self, Next},
    },
};
use support::{config, request, response_id};
use trace_export::capture_spans;

#[tokio::test]
async fn outer_middleware_keeps_its_span_name_when_servlet_records_the_route() {
    let (provider, spans) = capture_spans();
    let subscriber = tracing_subscriber::registry()
        .with(tracing_opentelemetry::layer().with_tracer(provider.tracer("wrapper")));
    tracing::subscriber::set_global_default(subscriber).unwrap();

    let running = App::new("wrapped-server-span")
        .config(config())
        .get("/wrapped/{id}", || async { "wrapped" })
        .wrap_http(|router| {
            Ok(Router::new()
                .fallback_service(router)
                .layer(middleware::from_fn(
                    |request: Request, next: Next| async move {
                        let span = tracing::info_span!("application.http");
                        next.run(request).instrument(span).await
                    },
                )))
        })
        .start()
        .await
        .unwrap();
    let response = request(running.local_addr().unwrap(), "/wrapped/a-value", "").await;
    assert!(response.starts_with("HTTP/1.1 200"));
    running.handle().shutdown();
    running.wait().await.unwrap();
    provider.force_flush().unwrap();

    let spans = spans.lock().unwrap();
    let server = spans
        .iter()
        .find(|span| span.span_kind == SpanKind::Server)
        .unwrap();
    assert_eq!(server.name, "GET /wrapped/{id}");
    assert!(server.attributes.iter().any(|attribute| {
        attribute.key.as_str() == "http.route" && attribute.value.as_str() == "/wrapped/{id}"
    }));
    assert!(server.attributes.iter().any(|attribute| {
        attribute.key.as_str() == "request_id" && attribute.value.as_str() == response_id(&response)
    }));
    assert!(spans.iter().any(|span| span.name == "application.http"));
}
