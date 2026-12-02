//! Received HTTP errors survive unread-body cancellation without changing ownership.
use super::support::{attribute, config};
use crate::loopback_client;
use servlet::{
    App,
    ecosystem::{
        opentelemetry::{Value, trace::Status},
        opentelemetry_sdk::trace::{SdkTracerProvider, SpanData},
        tokio,
    },
    io::{AsyncReadExt, AsyncWriteExt},
    metrics::Registry,
    net::TcpListener,
    sync::oneshot,
    time::{Instant, timeout},
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

pub(crate) async fn exercise(provider: &SdkTracerProvider, exported: &Arc<Mutex<Vec<SpanData>>>) {
    for (name, status, body) in [
        ("drop-empty-500", Some(500), ""),
        ("drop-body-500", Some(500), "private-error-body"),
        ("drop-body-404", Some(404), "private-error-body"),
        ("drop-body-200", Some(200), "private-success-body"),
        ("drop-pending", None, ""),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let (seen, received) = oneshot::channel();
        let (release, finish) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                let mut bytes = [0; 1024];
                let length = socket.read(&mut bytes).await.unwrap();
                assert!(length > 0 && request.len() + length <= 4096);
                request.extend_from_slice(&bytes[..length]);
            }
            seen.send(()).unwrap();
            if let Some(status) = status {
                socket
                    .write_all(
                        format!(
                            "HTTP/1.1 {status} Response\r\nContent-Length: {}\r\n\r\n{body}",
                            body.len()
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
            }
            // Keep the connection open until the caller intentionally drops ownership.
            let _ = finish.await;
        });
        let metrics = Registry::new();
        let (send, receive) = oneshot::channel();
        let app = App::new("dropped-client")
            .config(config())
            .metrics(metrics.clone())
            .setup(move |mut ctx| async move {
                let client = ctx.http_client(name, loopback_client::config(&origin)?)?;
                let _ = send.send(client);
                Ok(())
            })
            .start()
            .await
            .unwrap();
        let client = receive.await.unwrap();
        let mut request = Box::pin(
            client
                .get("/private-path?key=private-query")
                .unwrap()
                .send(Instant::now() + Duration::from_secs(3)),
        );
        if let Some(status) = status {
            let response = request.await.unwrap();
            assert_eq!(response.status().as_u16(), status);
            assert_active(&metrics, name, 1);
            provider.force_flush().unwrap();
            assert!(
                !exported
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|s| attribute(s, "client").as_deref() == Some(name))
            );
            // In particular, do not poll even an empty error body to EOF.
            drop(response);
        } else {
            timeout(Duration::from_secs(2), async {
                tokio::select! {
                    result = &mut request => panic!("headers unexpectedly arrived: {}", result.is_ok()),
                    result = received => result.unwrap(),
                }
            }).await.unwrap();
            assert_active(&metrics, name, 1);
            drop(request);
        }
        assert_active(&metrics, name, 0);
        let _ = release.send(());
        timeout(Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap();
        app.handle().shutdown();
        app.wait().await.unwrap();
        let output = metrics.encode().unwrap();
        assert!(output.contains(&format!(
            "servlet_client_requests_total{{client=\"{name}\",outcome=\"cancelled\"}} 1\n"
        )));
        for outcome in ["ok", "http_error", "transport_error"] {
            assert!(output.contains(&format!(
                "servlet_client_requests_total{{client=\"{name}\",outcome=\"{outcome}\"}} 0\n"
            )));
        }
        for class in ["2xx", "4xx", "5xx"] {
            let count = usize::from(status.is_some_and(|s| format!("{}xx", s / 100) == class));
            assert!(output.contains(&format!(
                "servlet_client_responses_total{{client=\"{name}\",status_class=\"{class}\"}} {count}\n")));
        }
        provider.force_flush().unwrap();
        let spans = exported.lock().unwrap();
        let spans: Vec<_> = spans
            .iter()
            .filter(|s| attribute(s, "client").as_deref() == Some(name))
            .collect();
        assert_eq!(spans.len(), 1);
        let span = spans[0];
        assert_eq!(attribute(span, "outcome").as_deref(), Some("cancelled"));
        let actual = span
            .attributes
            .iter()
            .find(|a| a.key.as_str() == "http.response.status_code");
        match status {
            Some(status) => assert_eq!(actual.unwrap().value, Value::I64(i64::from(status))),
            None => assert!(actual.is_none()),
        }
        if status.is_some_and(|s| s >= 400) {
            assert_eq!(span.status, Status::error(""), "{name}: {span:?}");
            assert_eq!(attribute(span, "error.type").as_deref(), Some("http_error"));
        } else {
            assert_eq!(span.status, Status::Unset);
            assert_eq!(attribute(span, "error.type"), None);
        }
        let rendered = format!("{span:?}");
        for secret in [
            "private-error-body",
            "private-success-body",
            "private-path",
            "private-query",
        ] {
            assert!(!rendered.contains(secret));
        }
    }
}
fn assert_active(metrics: &Registry, name: &str, count: usize) {
    let output = metrics.encode().unwrap();
    assert!(output.contains(&format!(
        "servlet_client_active_requests{{client=\"{name}\"}} {count}\n"
    )));
    assert!(output.contains(&format!(
        "servlet_client_waiting_requests{{client=\"{name}\"}} 0\n"
    )));
}
