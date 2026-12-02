//! Observe actual destinations, credentials, bodies, failures, and no retries.
use super::support::*;
use crate::loopback_client;
use servlet::{
    client::{ClientError, native::Method},
    ecosystem::tokio,
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};
use std::time::Duration;

#[tokio::test]
async fn redirects_never_forward_credentials_and_raw_has_no_configured_headers() {
    let forbidden = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let location = forbidden.local_addr().unwrap();
    let server = server(2, move |mut socket| async move {
        let request = request(&mut socket).await;
        if request.starts_with("GET /managed") {
            assert!(request.contains("authorization: Bearer sentinel-secret\r\n"));
            socket.write_all(format!("HTTP/1.1 302 Found\r\nLocation: http://{location}/stolen\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
        } else {
            assert!(request.starts_with("GET /raw"));
            assert!(!request.contains("sentinel-secret"));
            reply(&mut socket, "raw").await;
        }
    }).await;
    let config = loopback_client::config(&server.origin())
        .unwrap()
        .with_header("authorization", "Bearer sentinel-secret")
        .unwrap();
    let (running, client) = start(config).await;
    assert_eq!(
        client
            .get(&format!("http://{location}/escape"))
            .err()
            .unwrap(),
        ClientError::Destination
    );
    let response = client
        .get("/managed?private=secret")
        .unwrap()
        .send(deadline())
        .await
        .unwrap();
    assert_eq!(response.status(), 302);
    assert!(response.bytes().await.unwrap().is_empty());
    let raw = client.raw().unwrap();
    assert_eq!(
        raw.get(format!("{}/raw", server.origin()))
            .send()
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
        "raw"
    );
    assert!(
        timeout(Duration::from_millis(80), forbidden.accept())
            .await
            .is_err()
    );
    stop(running).await;
    assert_eq!(client.raw().err().unwrap(), ClientError::Closed);
    server.finish().await;
}
#[tokio::test]
async fn sends_one_write_and_reports_truncated_response_without_retry() {
    let server = server(1, |mut socket| async move {
        let headers = request(&mut socket).await;
        assert!(headers.starts_with("POST /write HTTP/1.1"));
        assert!(headers.contains("content-length: 5\r\n"));
        let mut body = [0; 5];
        socket.read_exact(&mut body).await.unwrap();
        assert_eq!(&body, b"write");
        socket
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\npartial",
            )
            .await
            .unwrap();
    })
    .await;
    let (running, client) = start(loopback_client::config(&server.origin()).unwrap()).await;
    let response = client
        .request(Method::POST, "/write")
        .unwrap()
        .body(b"write".to_vec())
        .unwrap()
        .send(deadline())
        .await
        .unwrap();
    assert_eq!(response.bytes().await.unwrap_err(), ClientError::Transport);
    stop(running).await;
    server.finish().await;
}
#[tokio::test]
async fn disconnect_before_headers_does_not_retry_and_errors_drop_secret_url_details() {
    let server = server(1, |mut socket| async move {
        let _ = request(&mut socket).await;
    })
    .await;
    let (running, client) = start(loopback_client::config(&server.origin()).unwrap()).await;
    let error = client
        .get("/private?token=secret")
        .unwrap()
        .send(deadline())
        .await
        .err()
        .unwrap();
    assert_eq!(error, ClientError::Transport);
    assert!(!format!("{error:?}: {error}").contains("secret"));
    assert!(std::error::Error::source(&error).is_none());
    stop(running).await;
    server.finish().await;
}
