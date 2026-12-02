//! Exported post-header outcomes and matching runtime accounting on real sockets.
use super::support::{config, request};
use http_body::{Body as HttpBody, Frame};
use servlet::{
    App,
    ecosystem::{
        opentelemetry::trace::Status,
        opentelemetry_sdk::trace::{SdkTracerProvider, SpanData},
    },
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
    time::timeout,
    web::{Body, Bytes, http::StatusCode},
};
use std::{
    future::Future,
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

struct BrokenBody {
    release: oneshot::Receiver<()>,
    sent: bool,
}
impl HttpBody for BrokenBody {
    type Data = Bytes;
    type Error = io::Error;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, io::Error>>> {
        if !self.sent {
            self.sent = true;
            return Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"first")))));
        }
        match Pin::new(&mut self.release).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(_) => Poll::Ready(Some(Err(io::Error::other("private-body-error")))),
        }
    }
}

pub(crate) async fn exercise(provider: &SdkTracerProvider, exported: &Arc<Mutex<Vec<SpanData>>>) {
    for (name, status, broken, expected, outcome) in [
        ("complete", StatusCode::OK, false, None, "completed"),
        (
            "body-error",
            StatusCode::OK,
            true,
            Some("http.body_error"),
            "failed",
        ),
        (
            "body-timeout",
            StatusCode::OK,
            true,
            Some("timeout"),
            "timed_out",
        ),
        ("ordinary-4xx", StatusCode::NOT_FOUND, false, None, "failed"),
    ] {
        let (release, gate) = oneshot::channel();
        let gate = Arc::new(Mutex::new(Some(gate)));
        let mut settings = config();
        settings.admin_bind = Some(settings.bind);
        settings.body_idle_timeout = Duration::from_millis(200);
        let app = App::new(name)
            .config(settings)
            .get("/body/{id}", move || {
                let gate = gate.lock().unwrap().take().unwrap();
                async move {
                    let body = if broken {
                        Body::new(BrokenBody {
                            release: gate,
                            sent: false,
                        })
                    } else {
                        Body::from("complete")
                    };
                    (status, body)
                }
            })
            .start()
            .await
            .unwrap();
        let mut socket = TcpStream::connect(app.local_addr().unwrap()).await.unwrap();
        socket.write_all(b"GET /body/private-id?key=private-query HTTP/1.1\r\nHost: local\r\nConnection: close\r\n\r\n").await.unwrap();
        let mut response = Vec::new();
        timeout(Duration::from_secs(2), async {
            let mut chunk = [0; 1024];
            loop {
                let n = socket.read(&mut chunk).await.unwrap();
                assert_ne!(n, 0);
                response.extend_from_slice(&chunk[..n]);
                if response.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
        })
        .await
        .unwrap();
        assert!(
            String::from_utf8_lossy(&response)
                .starts_with(&format!("HTTP/1.1 {}", status.as_u16()))
        );
        // Release only after the client actually received the successful headers.
        if name == "body-error" {
            release.send(()).unwrap();
        }
        timeout(Duration::from_secs(2), socket.read_to_end(&mut response))
            .await
            .unwrap()
            .unwrap();
        let metrics = request(app.handle().admin_addr().unwrap(), "/metrics", "").await;
        assert!(
            metrics.contains(&format!(
                "servlet_exchanges_outcomes_total{{outcome=\"{outcome}\"}} 1\n"
            )),
            "{metrics}"
        );
        assert!(metrics.contains("servlet_exchanges_active 0\n"));
        app.handle().shutdown();
        app.wait().await.unwrap();
        provider.force_flush().unwrap();
        let spans = exported.lock().unwrap();
        let span = spans
            .iter()
            .find(|s| {
                s.attributes
                    .iter()
                    .any(|a| a.key.as_str() == "application" && a.value.as_str() == name)
            })
            .unwrap();
        let attr = |key: &str| {
            span.attributes
                .iter()
                .find(|a| a.key.as_str() == key)
                .map(|a| a.value.to_string())
        };
        assert_eq!(
            attr("http.response.status_code"),
            Some(status.as_u16().to_string())
        );
        assert_eq!(attr("error.type").as_deref(), expected, "{span:?}");
        match expected {
            Some(_) => assert!(matches!(span.status, Status::Error { .. })),
            None => assert_eq!(span.status, Status::Unset),
        }
        let rendered = format!("{span:?}");
        for secret in ["private-id", "private-query", "private-body-error"] {
            assert!(!rendered.contains(secret));
        }
    }
}
