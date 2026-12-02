//! Wire size, metadata-only responses, and unsupported encoding fail-closed behavior.
use super::{
    compression::{SMALL, gzip_reply},
    support::{deadline, request, server, start, stop},
};
use crate::loopback_client;
use servlet::{
    client::{ClientError, ClientLimits, native::Method},
    ecosystem::tokio,
    io::AsyncWriteExt,
};

#[tokio::test]
async fn encoded_input_is_bounded_separately_from_decoded_output() {
    let server = server(2, |mut socket| async move {
        let _ = request(&mut socket).await;
        gzip_reply(&mut socket, SMALL).await;
    })
    .await;
    let limits = ClientLimits {
        max_in_flight: 1,
        max_waiters: 0,
        max_response_wire_bytes: SMALL.len() - 1,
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
async fn head_and_not_modified_describe_gzip_without_decoding_an_absent_body() {
    let server = server(2, |mut socket| async move {
        let request = request(&mut socket).await;
        let status = if request.starts_with("HEAD") { "200 OK" } else { "304 Not Modified" };
        socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Encoding: gzip\r\nContent-Length: 99999999\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
    }).await;
    let (running, client) = start(
        loopback_client::config(&server.origin())
            .unwrap()
            .with_gzip(true),
    )
    .await;
    for method in [Method::HEAD, Method::GET] {
        let response = client
            .request(method, "/")
            .unwrap()
            .send(deadline())
            .await
            .unwrap();
        assert_eq!(response.headers()["content-encoding"], "gzip");
        assert!(response.bytes().await.unwrap().is_empty());
    }
    stop(running).await;
    server.finish().await;
}
#[tokio::test]
async fn stacked_or_unsupported_encoding_is_not_silently_delivered_as_decoded_bytes() {
    for value in ["gzip, gzip", "br", "gzip\r\nContent-Encoding: gzip"] {
        let server = server(1, move |mut socket| async move {
            let _ = request(&mut socket).await;
            socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Encoding: {value}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
        }).await;
        let (running, client) = start(
            loopback_client::config(&server.origin())
                .unwrap()
                .with_gzip(true),
        )
        .await;
        assert_eq!(
            client
                .get("/")
                .unwrap()
                .send(deadline())
                .await
                .err()
                .unwrap(),
            ClientError::Transport
        );
        stop(running).await;
        server.finish().await;
    }
}

#[tokio::test]
async fn complete_members_are_all_delivered_and_a_corrupt_trailer_is_rejected() {
    for corrupt in [false, true] {
        let server = server(1, move |mut socket| async move {
            let _ = request(&mut socket).await;
            let mut bytes = SMALL.to_vec();
            bytes.extend_from_slice(SMALL);
            if corrupt {
                let index = bytes.len() - 8;
                bytes[index] ^= 1;
            }
            gzip_reply(&mut socket, &bytes).await;
        })
        .await;
        let (running, client) = start(
            loopback_client::config(&server.origin())
                .unwrap()
                .with_gzip(true),
        )
        .await;
        let result = client
            .get("/")
            .unwrap()
            .send(deadline())
            .await
            .unwrap()
            .bytes()
            .await;
        if corrupt {
            assert_eq!(result.unwrap_err(), ClientError::Transport);
        } else {
            assert_eq!(result.unwrap(), b"hellohello");
        }
        stop(running).await;
        server.finish().await;
    }
}
