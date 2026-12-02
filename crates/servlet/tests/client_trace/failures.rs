//! Actual failed transports, stalled bodies, and error responses export error status.
use super::support::{attribute, config};
use crate::loopback_client;
use servlet::{
    App,
    client::{ClientError, ClientLimits},
    ecosystem::{
        opentelemetry::trace::Status,
        opentelemetry_sdk::trace::{SdkTracerProvider, SpanData},
        tokio,
    },
    io::{AsyncReadExt, AsyncWriteExt},
    metrics::Registry,
    net::TcpListener,
    sync::oneshot,
    time::Instant,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

pub(crate) async fn exercise(provider: &SdkTracerProvider, exported: &Arc<Mutex<Vec<SpanData>>>) {
    for (name, outcome) in [
        ("reset", "transport_error"),
        ("stall", "read_timeout"),
        ("status", "http_error"),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let (release, finish) = oneshot::channel();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 1024];
            assert!(socket.read(&mut request).await.unwrap() > 0);
            if name == "stall" {
                socket
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nx")
                    .await
                    .unwrap();
                let _ = finish.await;
            } else if name == "status" {
                socket
                    .write_all(b"HTTP/1.1 500 Error\r\nContent-Length: 0\r\n\r\n")
                    .await
                    .unwrap();
            }
        });
        let metrics = Registry::new();
        let (send, receive) = oneshot::channel();
        let app = App::new("failed-client")
            .config(config())
            .metrics(metrics.clone())
            .setup(move |mut ctx| async move {
                let limits = ClientLimits {
                    read_timeout: Duration::from_millis(100),
                    ..ClientLimits::default()
                };
                let client =
                    ctx.http_client(name, loopback_client::config(&origin)?.with_limits(limits)?)?;
                let _ = send.send(client);
                Ok(())
            })
            .start()
            .await
            .unwrap();
        let client = receive.await.unwrap();
        let result = client
            .get("/")
            .unwrap()
            .send(Instant::now() + Duration::from_secs(2))
            .await;
        match name {
            "reset" => assert!(matches!(result, Err(ClientError::Transport))),
            "stall" => assert_eq!(
                result.unwrap().bytes().await.unwrap_err(),
                ClientError::ReadTimeout
            ),
            _ => {
                let response = result.unwrap();
                assert_eq!(response.status().as_u16(), 500);
                assert!(response.bytes().await.unwrap().is_empty());
            }
        }
        let _ = release.send(());
        server.await.unwrap();
        app.handle().shutdown();
        app.wait().await.unwrap();
        assert!(metrics.encode().unwrap().contains(&format!(
            "servlet_client_requests_total{{client=\"{name}\",outcome=\"{outcome}\"}} 1"
        )));
        provider.force_flush().unwrap();
        let spans = exported.lock().unwrap();
        let span = spans
            .iter()
            .find(|s| attribute(s, "client").as_deref() == Some(name))
            .unwrap();
        assert!(matches!(span.status, Status::Error { .. }));
        assert_eq!(attribute(span, "error.type").as_deref(), Some(outcome));
    }
}
