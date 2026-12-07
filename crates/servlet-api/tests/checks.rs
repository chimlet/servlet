//! Exercise the public pilot over its real Servlet listener.

#[path = "../examples/checks/api.rs"]
mod api;

use std::{net::SocketAddr, time::Duration};

use serde_json::{Value, json};
use servlet::{
    AppConfig, Running,
    ecosystem::tokio,
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

struct Reply {
    status: u16,
    media_type: String,
    request_id: String,
    body: Value,
}

async fn start() -> Running {
    let mut config = AppConfig::default();
    config.bind = "127.0.0.1:0".parse().unwrap();
    api::app().unwrap().config(config).start().await.unwrap()
}

async fn get(address: SocketAddr, path: &str) -> Reply {
    let response = timeout(Duration::from_secs(5), async {
        let mut stream = TcpStream::connect(address).await.unwrap();
        let request = format!(
            "GET {path} HTTP/1.1\r\nHost: localhost\r\nX-Request-ID: untrusted-test-id\r\nConnection: close\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        response
    })
    .await
    .unwrap();

    let (headers, body) = response.split_once("\r\n\r\n").unwrap();
    let mut lines = headers.lines();
    let status = lines.next().unwrap().split_whitespace().nth(1).unwrap();
    let headers: Vec<_> = lines.filter_map(|line| line.split_once(':')).collect();
    let header = |name: &str| {
        headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .unwrap()
            .1
            .trim()
    };
    Reply {
        status: status.parse().unwrap(),
        media_type: header("content-type").to_owned(),
        request_id: header("x-request-id").to_owned(),
        body: serde_json::from_str(body).unwrap(),
    }
}

fn assert_documented(document: &Value, reply: &Reply) {
    let responses = &document["paths"]["/v1/checks"]["get"]["responses"];
    let schema = &responses[reply.status.to_string()]["content"][&reply.media_type]["schema"];
    assert!(schema.is_object(), "API response is absent from OpenAPI");
    let root = json!({
        "components": document["components"],
        "allOf": [schema]
    });
    let validator = jsonschema::draft202012::new(&root).expect("schema references should resolve");
    if let Err(error) = validator.validate(&reply.body) {
        panic!(
            "HTTP {} response does not match OpenAPI: {error}",
            reply.status
        );
    }
}

fn ids(reply: &Reply) -> Vec<u64> {
    reply.body["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["id"].as_u64().unwrap())
        .collect()
}

#[tokio::test]
async fn public_checks_traverse_ties_and_match_the_success_schema() {
    let running = start().await;
    let address = running.local_addr().unwrap();
    let document = get(address, "/openapi.json").await;
    assert_eq!(document.status, 200);
    assert_eq!(document.body["openapi"], "3.1.1");
    assert_eq!(
        document.body["paths"]["/v1/checks"]["get"]["operationId"],
        "listChecks"
    );

    let first = get(address, "/v1/checks?limit=1").await;
    assert_eq!(first.status, 200);
    assert_eq!(ids(&first), [1]);
    assert_eq!(first.body["meta"]["limit"], 1);
    assert_documented(&document.body, &first);

    let cursor = first.body["meta"]["next_cursor"].as_str().unwrap();
    let second = get(address, &format!("/v1/checks?limit=2&cursor={cursor}")).await;
    assert_eq!(second.status, 200);
    assert_eq!(ids(&second), [2, 3]);
    assert_documented(&document.body, &second);

    let cursor = second.body["meta"]["next_cursor"].as_str().unwrap();
    let final_page = get(address, &format!("/v1/checks?cursor={cursor}")).await;
    assert_eq!(final_page.status, 200);
    assert_eq!(ids(&final_page), [4]);
    assert!(final_page.body["meta"]["next_cursor"].is_null());
    assert_documented(&document.body, &final_page);

    let empty = get(address, "/v1/checks?q=nothing-matches").await;
    assert_eq!(empty.status, 200);
    assert!(ids(&empty).is_empty());
    assert!(empty.body["meta"]["next_cursor"].is_null());
    assert_documented(&document.body, &empty);

    running.handle().shutdown();
    running.wait().await.unwrap();
}

#[tokio::test]
async fn public_checks_document_both_recourse_errors_at_the_same_status() {
    let running = start().await;
    let address = running.local_addr().unwrap();
    let doc = get(address, "/openapi.json").await.body;

    let first = get(address, "/v1/checks?q=%20aPi%20&limit=1").await;
    assert_eq!(first.status, 200);
    let cursor = first.body["meta"]["next_cursor"].as_str().unwrap();
    let equivalent = get(address, &format!("/v1/checks?q=API&cursor={cursor}")).await;
    assert_eq!(equivalent.status, 200);
    assert_eq!(ids(&equivalent), [2]);

    let invalid_scope = format!("/v1/checks?q=worker&cursor={cursor}");
    for (path, code) in [
        ("/v1/checks?limit=0", "CHK-1001"),
        ("/v1/checks?limit=invalid-secret-sample", "CHK-1001"),
        ("/v1/checks?limit=101", "CHK-1001"),
        ("/v1/checks?unknown=value", "CHK-1001"),
        ("/v1/checks?cursor=%20", "CHK-1002"),
        (&invalid_scope, "CHK-1002"),
    ] {
        let rejected = get(address, path).await;
        assert_eq!(rejected.status, 422, "{path}");
        assert_eq!(rejected.media_type, "application/problem+json");
        assert_eq!(rejected.body["code"], code);
        assert!(!rejected.request_id.is_empty());
        assert_ne!(rejected.request_id, "untrusted-test-id");
        assert!(!rejected.body.to_string().contains("invalid-secret-sample"));
        assert_documented(&doc, &rejected);
    }

    assert_eq!(
        doc["paths"]["/v1/checks"]["get"]["responses"]["422"]["content"]["application/problem+json"]
            ["schema"]["oneOf"].as_array().unwrap().len(), 2
    );
    running.handle().shutdown();
    running.wait().await.unwrap();
}
