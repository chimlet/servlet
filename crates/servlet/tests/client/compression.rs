//! Real gzip responses retain decoded byte, capacity, and deadline bounds.
use super::support::{deadline, request, server, start, stop};
use crate::loopback_client;
use servlet::{
    client::{ClientError, ClientLimits},
    ecosystem::tokio,
    io::AsyncWriteExt,
    sync::Notify,
    time::Instant,
};
use std::{sync::Arc, time::Duration};

pub(super) const SMALL: &[u8] = &[
    31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 203, 72, 205, 201, 201, 7, 0, 134, 166, 16, 54, 5, 0, 0, 0,
];
const BOMB: &[u8] = &[
    31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 237, 193, 1, 13, 0, 0, 0, 194, 160, 108, 239, 95, 202, 28,
    110, 64, 1, 0, 0, 0, 0, 0, 0, 0, 239, 6, 204, 59, 37, 50, 0, 32, 0, 0,
];
const JOINED: &[u8] = &[
    31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 115, 116, 164, 46, 0, 0, 160, 27, 209, 12, 80, 0, 0, 0, 31,
    139, 8, 0, 0, 0, 0, 0, 2, 255, 115, 114, 162, 46, 0, 0, 229, 110, 5, 37, 80, 0, 0, 0,
];

pub(super) async fn gzip_reply(socket: &mut servlet::net::TcpStream, body: &[u8]) {
    socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", body.len()).as_bytes()).await.unwrap();
    socket.write_all(body).await.unwrap();
}
#[tokio::test]
async fn gzip_is_disabled_by_default_and_explicit_negotiation_preserves_metadata_semantics() {
    for enabled in [false, true] {
        let server = server(1, move |mut socket| async move {
            let headers = request(&mut socket).await;
            assert_eq!(headers.contains("accept-encoding: gzip\r\n"), enabled);
            gzip_reply(&mut socket, SMALL).await;
        })
        .await;
        let (running, client) = start(
            loopback_client::config(&server.origin())
                .unwrap()
                .with_gzip(enabled),
        )
        .await;
        let response = client.get("/").unwrap().send(deadline()).await.unwrap();
        assert_eq!(
            response.headers().contains_key("content-encoding"),
            !enabled
        );
        assert_eq!(response.headers().contains_key("content-length"), !enabled);
        assert_eq!(
            response.bytes().await.unwrap(),
            if enabled { b"hello".as_slice() } else { SMALL }
        );
        stop(running).await;
        server.finish().await;
    }
}
#[tokio::test]
async fn compressed_small_wire_body_is_limited_after_decoding_in_both_consumption_modes() {
    for buffered in [false, true] {
        let server = server(2, |mut socket| async move {
            let _ = request(&mut socket).await;
            gzip_reply(&mut socket, BOMB).await;
        })
        .await;
        assert!(BOMB.len() < 128);
        let limits = ClientLimits {
            max_in_flight: 1,
            max_waiters: 0,
            max_response_bytes: 128,
            ..Default::default()
        };
        let (running, client) = start(
            loopback_client::config(&server.origin())
                .unwrap()
                .with_gzip(true)
                .with_limits(limits)
                .unwrap(),
        )
        .await;
        for _ in 0..2 {
            let mut response = client.get("/").unwrap().send(deadline()).await.unwrap();
            let error = if buffered {
                response.bytes().await.unwrap_err()
            } else {
                let mut delivered = 0;
                loop {
                    match response.chunk().await {
                        Ok(Some(chunk)) => {
                            delivered += chunk.len();
                            assert!(delivered <= 128);
                        }
                        Ok(None) => panic!("decoded body exceeded cap without failure"),
                        Err(error) => break error,
                    }
                }
            };
            assert_eq!(error, ClientError::ResponseTooLarge);
        }
        stop(running).await;
        server.finish().await;
    }
}
#[tokio::test]
async fn concatenated_gzip_members_share_one_decoded_byte_allowance() {
    let server = server(1, |mut socket| async move {
        let _ = request(&mut socket).await;
        gzip_reply(&mut socket, JOINED).await;
    })
    .await;
    let limits = ClientLimits {
        max_response_bytes: 128,
        ..Default::default()
    };
    let (running, client) = start(
        loopback_client::config(&server.origin())
            .unwrap()
            .with_gzip(true)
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
        ClientError::ResponseTooLarge
    );
    stop(running).await;
    server.finish().await;
}
#[tokio::test]
async fn corrupt_gzip_is_a_redacted_transport_failure_and_releases_capacity() {
    let server = server(2, |mut socket| async move {
        let _ = request(&mut socket).await;
        gzip_reply(&mut socket, b"private-invalid-compressed-body").await;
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
            .with_gzip(true)
            .with_limits(limits)
            .unwrap(),
    )
    .await;
    for _ in 0..2 {
        let error = client
            .get("/")
            .unwrap()
            .send(deadline())
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap_err();
        assert_eq!(error, ClientError::Transport);
        assert!(!format!("{error:?}: {error}").contains("private-invalid"));
    }
    stop(running).await;
    server.finish().await;
}
#[tokio::test]
async fn stalled_compressed_body_still_obeys_the_inherited_deadline() {
    let release = Arc::new(Notify::new());
    let release_server = release.clone();
    let server = server(1, move |mut socket| {
        let release_server = release_server.clone();
        async move {
            let _ = request(&mut socket).await;
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", SMALL.len()).as_bytes()).await.unwrap();
            socket.write_all(&SMALL[..10]).await.unwrap();
            release_server.notified().await;
        }
    })
    .await;
    let (running, client) = start(
        loopback_client::config(&server.origin())
            .unwrap()
            .with_gzip(true),
    )
    .await;
    let response = client
        .get("/")
        .unwrap()
        .send(Instant::now() + Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(response.bytes().await.unwrap_err(), ClientError::Deadline);
    release.notify_one();
    stop(running).await;
    server.finish().await;
}
