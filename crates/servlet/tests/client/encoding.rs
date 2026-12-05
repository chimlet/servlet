//! Exercise encoded helpers and failure classification against real loopback I/O.
use super::support::*;
use crate::loopback_client;
use servlet::{
    client::{ClientError, ClientLimits},
    ecosystem::tokio,
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use std::error::Error;

#[tokio::test]
async fn form_and_query_keep_existing_fields_status_and_authorization() {
    let server = server(1, |mut socket| async move {
        let headers = request(&mut socket).await;
        assert!(headers.starts_with("POST /charge?keep=a%26b&search=a+b%23c HTTP/1.1\r\n"));
        assert!(headers.contains("authorization: Bearer local-secret\r\n"));
        assert!(headers.contains("content-type: application/x-www-form-urlencoded\r\n"));
        assert_body(&mut socket, b"line_item%5Bprice%5D=price+one").await;
        let body = r#"{"error":"declined"}"#;
        socket
            .write_all(
                format!(
                    "HTTP/1.1 422 Unprocessable Entity\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await
            .unwrap();
    })
    .await;
    let (running, client) = start(loopback_client::config(&server.origin()).unwrap()).await;
    let response = client
        .post("/charge?keep=a%26b")
        .unwrap()
        .query(&[("search", "a b#c")])
        .unwrap()
        .bearer_auth("local-secret")
        .unwrap()
        .form(&[("line_item[price]", "price one")])
        .unwrap()
        .send(deadline())
        .await
        .unwrap();
    assert_eq!(response.status(), 422);
    assert_eq!(response.headers()["content-type"], "application/json");
    let body = response.json::<serde_json::Value>().await.unwrap();
    assert_eq!(body["error"], "declined");
    stop(running).await;
    server.finish().await;
}

#[tokio::test]
async fn json_and_basic_auth_are_sent_with_the_selected_method() {
    let server = server(1, |mut socket| async move {
        let headers = request(&mut socket).await;
        assert!(headers.starts_with("PATCH /update HTTP/1.1\r\n"));
        assert!(headers.contains("authorization: Basic QWxhZGRpbjpvcGVuIHNlc2FtZQ==\r\n"));
        assert!(headers.contains("content-type: application/json\r\n"));
        assert_body(&mut socket, br#"{"count":2}"#).await;
        reply(&mut socket, r#"[1,2]"#).await;
    })
    .await;
    let (running, client) = start(loopback_client::config(&server.origin()).unwrap()).await;
    let decoded = client
        .patch("/update")
        .unwrap()
        .basic_auth("Aladdin", Some("open sesame"))
        .unwrap()
        .json(&serde_json::json!({"count": 2}))
        .unwrap()
        .send(deadline())
        .await
        .unwrap()
        .json::<Vec<u32>>()
        .await
        .unwrap();
    assert_eq!(decoded, vec![1, 2]);
    stop(running).await;
    server.finish().await;
}

#[tokio::test]
async fn encoded_helpers_keep_bounds_and_sanitize_encoding_failures() {
    let server = server(2, |mut socket| async move {
        let headers = request(&mut socket).await;
        if headers.starts_with("GET /large ") {
            reply(&mut socket, "123456789").await;
        } else {
            assert!(headers.starts_with("GET /invalid "));
            reply(&mut socket, "secret").await;
        }
    })
    .await;
    let config = loopback_client::config(&server.origin())
        .unwrap()
        .with_limits(ClientLimits {
            max_request_bytes: 8,
            max_response_bytes: 8,
            ..Default::default()
        })
        .unwrap();
    let (running, client) = start(config).await;
    let invalid = "secret".repeat(8192);
    let request = || client.post("/unused").unwrap();
    assert_eq!(
        request().json(&invalid).err(),
        Some(ClientError::RequestTooLarge)
    );
    assert_eq!(
        request().form(&[("v", "*******")]).err(),
        Some(ClientError::RequestTooLarge)
    );
    assert_eq!(
        request().query(&[("v", &invalid)]).err(),
        Some(ClientError::Destination)
    );
    let error = request().query("secret").err().unwrap();
    assert_eq!(error, ClientError::RequestEncoding);
    assert_redacted(error);
    assert_eq!(
        request().bearer_auth(&invalid).err(),
        Some(ClientError::Configuration)
    );
    assert_eq!(
        request().basic_auth("user:other", None).err(),
        Some(ClientError::Configuration)
    );

    let response = client
        .get("/large")
        .unwrap()
        .send(deadline())
        .await
        .unwrap();
    assert_eq!(
        response.json::<u32>().await.unwrap_err(),
        ClientError::ResponseTooLarge
    );

    let response = client
        .get("/invalid")
        .unwrap()
        .send(deadline())
        .await
        .unwrap();
    let error = response.json::<u32>().await.unwrap_err();
    assert_eq!(error, ClientError::ResponseDecoding);
    assert_redacted(error);
    stop(running).await;
    server.finish().await;
}

#[tokio::test]
async fn unreachable_origin_has_a_safe_connection_failure_category() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let (running, client) = start(loopback_client::config(&origin).unwrap()).await;
    drop(listener);
    let error = client
        .post("/write?private=secret")
        .unwrap()
        .bearer_auth("secret")
        .unwrap()
        .send(deadline())
        .await
        .err()
        .unwrap();
    assert_eq!(error, ClientError::ConnectFailed);
    assert_redacted(error);
    stop(running).await;
}

async fn assert_body(socket: &mut TcpStream, expected: &[u8]) {
    let mut body = vec![0; expected.len()];
    socket.read_exact(&mut body).await.unwrap();
    assert_eq!(body, expected);
}

fn assert_redacted(error: ClientError) {
    assert!(!format!("{error:?}: {error}").contains("secret"));
    assert!(error.source().is_none());
}
