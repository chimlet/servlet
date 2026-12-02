//! Observe pooled HTTP/1 connections and recovery at the TCP peer.
use super::support::{Server, deadline, reply, request, start, stop};
use crate::loopback_client;
use servlet::{
    client::{Client, ClientError, ClientLimits, Request, native::Method},
    ecosystem::tokio,
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
    time::{timeout, timeout_at},
};
use std::{io::ErrorKind, time::Duration};

const WRITE_BODY: &[u8] = b"record-once";

#[tokio::test]
async fn reuses_one_socket_and_closes_it_when_idle() {
    let (idle, observed_idle) = oneshot::channel();
    let server = Server::listen(|listener| async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        warm(&mut socket).await;
        expect_request(&mut socket, "GET /again HTTP/1.1").await;
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nsame")
            .await
            .unwrap();

        assert!(
            timeout(Duration::from_millis(80), socket.read(&mut [0]))
                .await
                .is_err(),
            "the reusable socket should stay open until the client closes"
        );
        idle.send(()).unwrap();
        expect_closed(&mut socket).await;
    })
    .await;
    let (running, client) = start(loopback_client::config(&server.origin()).unwrap()).await;
    let alias = client.clone();
    assert!(fetch(&client, "/warm").await.is_empty());
    assert_eq!(fetch(&alias, "/again").await, b"same");
    timeout_at(deadline(), observed_idle)
        .await
        .unwrap()
        .unwrap();

    timeout_at(deadline(), client.close()).await.unwrap();
    server.finish().await;
    assert_eq!(
        alias.get("/").unwrap().send(deadline()).await.err(),
        Some(ClientError::Closed)
    );
    stop(running).await;
}

#[tokio::test]
async fn write_uses_a_fresh_socket_after_the_idle_peer_closes() {
    let (finished_warmup, warmup) = oneshot::channel();
    let (retired, observed_retirement) = oneshot::channel();
    let server = Server::listen(|listener| async move {
        let (mut stale, _) = listener.accept().await.unwrap();
        warm(&mut stale).await;
        warmup.await.unwrap();
        stale.shutdown().await.unwrap();
        // Observe the client's close before issuing the write so FIN delivery
        // can't race checkout on the client side.
        expect_closed(&mut stale).await;
        retired.send(()).unwrap();

        let (mut fresh, _) = listener.accept().await.unwrap();
        expect_write(&mut fresh).await;
        reply(&mut fresh, "stored").await;
    })
    .await;
    let (running, client) = start(loopback_client::config(&server.origin()).unwrap()).await;
    assert!(fetch(&client, "/warm").await.is_empty());
    finished_warmup.send(()).unwrap();
    timeout_at(deadline(), observed_retirement)
        .await
        .unwrap()
        .unwrap();

    let response = write_request(&client).send(deadline()).await.unwrap();
    assert_eq!(response.bytes().await.unwrap(), b"stored");
    server.finish().await;
    stop(running).await;
}

#[tokio::test]
async fn a_disconnect_after_a_write_on_a_reused_socket_does_not_replay_it() {
    let server = Server::listen(|listener| async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        warm(&mut socket).await;
        expect_write(&mut socket).await;
        // The peer has received the whole write, but the client sees no response.
        drop(socket);

        let (mut next, _) = listener.accept().await.unwrap();
        expect_request(&mut next, "GET /probe HTTP/1.1").await;
        reply(&mut next, "fresh").await;
    })
    .await;
    let (running, client) = start(loopback_client::config(&server.origin()).unwrap()).await;
    assert!(fetch(&client, "/warm").await.is_empty());
    assert_eq!(
        write_request(&client).send(deadline()).await.err(),
        Some(ClientError::Transport)
    );

    assert_eq!(fetch(&client, "/probe").await, b"fresh");
    server.finish().await;
    stop(running).await;
}

#[tokio::test]
async fn dropping_a_partial_pooled_response_allows_a_clean_next_exchange() {
    partial_response_recovery(false).await;
}

#[tokio::test]
async fn timing_out_a_partial_pooled_response_allows_a_clean_next_exchange() {
    partial_response_recovery(true).await;
}

async fn partial_response_recovery(timed_out: bool) {
    let server = Server::listen(|listener| async move {
        let (mut pooled, _) = listener.accept().await.unwrap();
        warm(&mut pooled).await;
        expect_request(&mut pooled, "GET /partial HTTP/1.1").await;
        pooled
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nx")
            .await
            .unwrap();
        // Keep the rest unavailable so the HTTP/1 driver cannot drain the body
        // and make this connection reusable.
        expect_closed(&mut pooled).await;

        let (mut fresh, _) = listener.accept().await.unwrap();
        expect_request(&mut fresh, "GET /next HTTP/1.1").await;
        reply(&mut fresh, "clean").await;
    })
    .await;
    let limits = ClientLimits {
        max_in_flight: 1,
        max_waiters: 0,
        read_timeout: Duration::from_millis(750),
        ..ClientLimits::default()
    };
    let config = loopback_client::config(&server.origin())
        .unwrap()
        .with_limits(limits)
        .unwrap();
    let (running, client) = start(config).await;
    assert!(fetch(&client, "/warm").await.is_empty());
    let mut response = client
        .get("/partial")
        .unwrap()
        .send(deadline())
        .await
        .unwrap();
    assert_eq!(response.chunk().await.unwrap().unwrap(), "x");
    let retained_response = if timed_out {
        assert_eq!(
            response.chunk().await.unwrap_err(),
            ClientError::ReadTimeout
        );
        Some(response)
    } else {
        drop(response);
        None
    };

    assert_eq!(fetch(&client, "/next").await, b"clean");
    drop(retained_response);
    server.finish().await;
    stop(running).await;
}

async fn fetch(client: &Client, path: &str) -> Vec<u8> {
    let response = client.get(path).unwrap().send(deadline()).await.unwrap();
    assert_eq!(response.status(), 200);
    response.bytes().await.unwrap()
}

async fn expect_request(socket: &mut TcpStream, line: &str) {
    let headers = request(socket).await;
    assert_eq!(headers.lines().next(), Some(line));
}

async fn warm(socket: &mut TcpStream) {
    expect_request(socket, "GET /warm HTTP/1.1").await;
    socket
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
        .await
        .unwrap();
}

fn write_request(client: &Client) -> Request {
    client
        .request(Method::POST, "/write")
        .unwrap()
        .body(WRITE_BODY.to_vec())
        .unwrap()
}

async fn expect_write(socket: &mut TcpStream) {
    expect_request(socket, "POST /write HTTP/1.1").await;
    let mut body = [0; WRITE_BODY.len()];
    timeout_at(deadline(), socket.read_exact(&mut body))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&body, WRITE_BODY);
}

async fn expect_closed(socket: &mut TcpStream) {
    let result = timeout_at(deadline(), socket.read(&mut [0]))
        .await
        .expect("peer should close the socket");
    match result {
        Ok(0) => {}
        Err(error) if error.kind() == ErrorKind::ConnectionReset => {}
        other => panic!("expected socket closure, got {other:?}"),
    }
}
