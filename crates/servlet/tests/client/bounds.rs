//! Real body ownership, byte limits, and total versus idle cutoffs.
use super::support::*;
use crate::loopback_client;
use servlet::{
    client::{ClientError, ClientLimits},
    ecosystem::tokio,
    io::AsyncWriteExt,
    time::{Instant, sleep},
};
use std::time::Duration;

#[tokio::test]
async fn capacity_is_held_after_headers_and_released_at_eof_or_drop() {
    let server = server(3, |mut socket| async move {
        let _ = request(&mut socket).await;
        reply(&mut socket, "body").await;
    })
    .await;
    let limits = ClientLimits {
        max_in_flight: 1,
        max_waiters: 0,
        ..Default::default()
    };
    let (running, client) = start(
        loopback_client::config(&server.origin())
            .unwrap()
            .with_limits(limits)
            .unwrap(),
    )
    .await;
    let response = client.get("/").unwrap().send(deadline()).await.unwrap();
    assert_eq!(
        client
            .get("/")
            .unwrap()
            .send(deadline())
            .await
            .err()
            .unwrap(),
        ClientError::Capacity
    );
    assert_eq!(response.bytes().await.unwrap(), b"body");
    let response = client.get("/").unwrap().send(deadline()).await.unwrap();
    drop(response);
    assert_eq!(
        client
            .get("/")
            .unwrap()
            .send(deadline())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
        b"body"
    );
    stop(running).await;
    server.finish().await;
}
#[tokio::test]
async fn cumulative_chunk_limit_releases_capacity_and_request_size_is_checked_before_send() {
    let server = server(2, |mut socket| async move {
        let _ = request(&mut socket).await;
        socket.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n3\r\none\r\n3\r\ntwo\r\n0\r\n\r\n").await.unwrap();
    }).await;
    let limits = ClientLimits {
        max_in_flight: 1,
        max_waiters: 0,
        max_response_bytes: 5,
        max_request_bytes: 3,
        ..Default::default()
    };
    let (running, client) = start(
        loopback_client::config(&server.origin())
            .unwrap()
            .with_limits(limits)
            .unwrap(),
    )
    .await;
    assert_eq!(
        client.get("/").unwrap().body(vec![0; 4]).err().unwrap(),
        ClientError::RequestTooLarge
    );
    for _ in 0..2 {
        assert_eq!(
            client
                .get("/")
                .unwrap()
                .send(deadline())
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap_err(),
            ClientError::ResponseTooLarge
        );
    }
    stop(running).await;
    server.finish().await;
}
#[tokio::test]
async fn blackholed_headers_respect_inherited_deadline() {
    let server = server(1, |mut socket| async move {
        let _ = request(&mut socket).await;
        sleep(Duration::from_millis(250)).await;
    })
    .await;
    let (running, client) = start(loopback_client::config(&server.origin()).unwrap()).await;
    let began = Instant::now();
    let error = client
        .get("/")
        .unwrap()
        .send(began + Duration::from_millis(80))
        .await
        .err()
        .unwrap();
    assert_eq!(error, ClientError::Deadline);
    assert!(began.elapsed() < Duration::from_secs(1));
    stop(running).await;
    server.finish().await;
}
#[tokio::test]
async fn read_idle_deadline_applies_to_stalled_body_and_caller_pause() {
    for caller_pause in [false, true] {
        let server = server(1, move |mut socket| async move {
            let _ = request(&mut socket).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\na")
                .await
                .unwrap();
            sleep(Duration::from_millis(250)).await;
        })
        .await;
        let limits = ClientLimits {
            read_timeout: Duration::from_millis(80),
            ..Default::default()
        };
        let (running, client) = start(
            loopback_client::config(&server.origin())
                .unwrap()
                .with_limits(limits)
                .unwrap(),
        )
        .await;
        let mut response = client.get("/").unwrap().send(deadline()).await.unwrap();
        assert_eq!(response.chunk().await.unwrap().unwrap(), "a");
        if caller_pause {
            sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(
            response.chunk().await.unwrap_err(),
            ClientError::ReadTimeout
        );
        assert_eq!(
            response.chunk().await.unwrap_err(),
            ClientError::ReadTimeout
        );
        stop(running).await;
        server.finish().await;
    }
}
#[tokio::test]
async fn slow_drip_cannot_renew_the_total_deadline() {
    let server = server(1, |mut socket| async move {
        let _ = request(&mut socket).await;
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        for _ in 0..20 {
            if socket.write_all(b"a").await.is_err() {
                break;
            }
            sleep(Duration::from_millis(15)).await;
        }
    })
    .await;
    let limits = ClientLimits {
        total_timeout: Duration::from_millis(110),
        read_timeout: Duration::from_secs(1),
        ..Default::default()
    };
    let (running, client) = start(
        loopback_client::config(&server.origin())
            .unwrap()
            .with_limits(limits)
            .unwrap(),
    )
    .await;
    assert_eq!(
        client
            .get("/")
            .unwrap()
            .send(deadline())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap_err(),
        ClientError::Deadline
    );
    stop(running).await;
    server.finish().await;
}
#[tokio::test]
async fn head_metadata_length_is_not_counted_as_received_body_bytes() {
    let server = server(1, |mut socket| async move {
        assert!(request(&mut socket).await.starts_with("HEAD /"));
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 99999999\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
    })
    .await;
    let (running, client) = start(loopback_client::config(&server.origin()).unwrap()).await;
    let response = client
        .request(servlet::client::native::Method::HEAD, "/")
        .unwrap()
        .send(deadline())
        .await
        .unwrap();
    assert!(response.bytes().await.unwrap().is_empty());
    stop(running).await;
    server.finish().await;
}
