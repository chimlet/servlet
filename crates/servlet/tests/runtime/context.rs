//! Socket identity and untrusted forwarding survive ordinary Axum middleware.
use super::support::config;
use servlet::{
    App,
    ecosystem::{axum, tokio},
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    web::{ConnectInfo, Router, routing::get},
};
use std::net::SocketAddr;

#[tokio::test]
async fn middleware_sees_untrusted_ingress_and_connect_info_is_socket_peer() {
    let router = Router::new()
        .route(
            "/",
            get(|ConnectInfo(peer): ConnectInfo<SocketAddr>| async move { peer.to_string() }),
        )
        .layer(axum::middleware::from_fn(
            |request: axum::extract::Request, next: axum::middleware::Next| async move {
                assert_eq!(
                    request.headers()["forwarded"],
                    "for=203.0.113.9;proto=https"
                );
                assert_eq!(request.headers()["x-forwarded-for"], "203.0.113.9");
                next.run(request).await
            },
        ));
    let running = App::new("peer")
        .config(config())
        .http(router)
        .start()
        .await
        .unwrap();
    let mut stream = TcpStream::connect(running.local_addr().unwrap())
        .await
        .unwrap();
    let peer = stream.local_addr().unwrap();
    stream.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nForwarded: for=203.0.113.9;proto=https\r\nX-Forwarded-For: 203.0.113.9\r\nConnection: close\r\n\r\n").await.unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).await.unwrap();
    assert!(response.ends_with(&peer.to_string()), "{response}");
    running.handle().shutdown();
    running.wait().await.unwrap();
}

#[tokio::test]
async fn body_extraction_consumes_the_same_deadline_visible_to_the_handler() {
    use servlet::{
        sync::oneshot,
        time::{sleep, timeout},
        web::{Bytes, RequestDeadline},
    };
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };
    let (observed, observation) = oneshot::channel();
    let observed = Arc::new(Mutex::new(Some(observed)));
    let (handled, handler_result) = oneshot::channel();
    let handled = Arc::new(Mutex::new(Some(handled)));
    let router = Router::new()
        .route(
            "/",
            axum::routing::post(move |deadline: RequestDeadline, body: Bytes| {
                let handled = handled.lock().unwrap().take().unwrap();
                async move {
                    assert_eq!(body, "x");
                    handled
                        .send((deadline.instant(), deadline.remaining()))
                        .unwrap();
                    "done"
                }
            }),
        )
        .layer(axum::middleware::from_fn(
            move |request: axum::extract::Request, next: axum::middleware::Next| {
                let observed = observed.lock().unwrap().take().unwrap();
                async move {
                    observed
                        .send(
                            request
                                .extensions()
                                .get::<RequestDeadline>()
                                .unwrap()
                                .instant(),
                        )
                        .unwrap();
                    next.run(request).await
                }
            },
        ));
    let settings = config();
    let budget = settings.request_timeout;
    let running = App::new("body-deadline")
        .config(settings)
        .http(router)
        .start()
        .await
        .unwrap();
    timeout(Duration::from_secs(4), async {
        let mut socket = TcpStream::connect(running.local_addr().unwrap()).await.unwrap();
        socket.write_all(b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1\r\nX-Request-Timeout: 3600\r\nConnection: close\r\n\r\n").await.unwrap();
        let original = observation.await.unwrap();
        sleep(Duration::from_millis(50)).await;
        socket.write_all(b"x").await.unwrap();
        let (deadline, remaining) = handler_result.await.unwrap();
        assert_eq!(deadline, original);
        assert!(remaining <= budget - Duration::from_millis(50));
        let mut response = String::new();
        socket.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200"));
        assert!(response.ends_with("done"));
    }).await.unwrap();
    running.handle().shutdown();
    running.wait().await.unwrap();
}
