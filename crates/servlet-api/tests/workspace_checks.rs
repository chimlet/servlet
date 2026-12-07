//! Exercise the authorized workspace route over a live Servlet listener.

#[path = "../examples/workspace_checks/api.rs"]
mod api;

use std::{collections::BTreeMap, net::SocketAddr, time::Duration};

use serde_json::{Value, json};
use servlet::{
    AppConfig, Running,
    ecosystem::tokio,
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use servlet_api::rate_limit::RateLimitConfig;

const WINDOW: Duration = Duration::from_secs(60);
const REDWOOD: &str = "/v1/workspaces/redwood/checks";
const HARBOR: &str = "/v1/workspaces/harbor/checks";

struct Reply {
    status: u16,
    headers: BTreeMap<String, String>,
    body: String,
}

async fn start(requests: u32, max_tenants: usize) -> Running {
    let mut config = AppConfig::default();
    config.bind = "127.0.0.1:0".parse().unwrap();
    api::app(RateLimitConfig {
        requests,
        window: WINDOW,
        max_tenants,
    })
    .unwrap()
    .config(config)
    .start()
    .await
    .unwrap()
}

async fn get(
    address: SocketAddr,
    path: &str,
    token: Option<&str>,
    workspace_header: Option<&str>,
) -> Reply {
    let mut request = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n");
    if let Some(token) = token {
        request.push_str(&format!("Authorization: Bearer {token}\r\n"));
    }
    if let Some(workspace) = workspace_header {
        request.push_str(&format!("X-Workspace-ID: {workspace}\r\n"));
    }
    request.push_str("\r\n");

    let response = timeout(Duration::from_secs(5), async {
        let mut stream = TcpStream::connect(address).await.unwrap();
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
    Reply {
        status: status.parse().unwrap(),
        headers: lines
            .filter_map(|line| line.split_once(':'))
            .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_owned()))
            .collect(),
        body: body.to_owned(),
    }
}

fn assert_checks(reply: Reply, workspace: &str, checks: &[&str]) {
    assert_eq!(reply.status, 200);
    let body: Value = serde_json::from_str(&reply.body).unwrap();
    assert_eq!(body, json!({ "workspace_id": workspace, "checks": checks }));
}

fn assert_retry(reply: Reply, expected_status: u16, expected_code: &str) {
    assert_eq!(reply.status, expected_status);
    assert_eq!(reply.headers["content-type"], "application/problem+json");
    let retry_after = reply.headers["retry-after"].parse::<u64>().unwrap();
    assert!((1..=WINDOW.as_secs()).contains(&retry_after));
    let body: Value = serde_json::from_str(&reply.body).unwrap();
    assert_eq!(body["code"], expected_code);
}

#[tokio::test]
async fn authorization_precedes_the_shared_workspace_budget() {
    let running = start(2, 2).await;
    let address = running.local_addr().unwrap();
    let unauthenticated = get(address, REDWOOD, None, None).await;
    assert_eq!(unauthenticated.status, 401);
    assert_eq!(unauthenticated.headers["www-authenticate"], "Bearer");
    assert_eq!(
        get(address, REDWOOD, Some("demo-casey"), None).await.status,
        403
    );

    assert_checks(
        get(address, REDWOOD, Some("demo-alice"), Some("harbor")).await,
        "redwood",
        &["API", "Worker"],
    );
    assert_checks(
        get(address, REDWOOD, Some("demo-bob"), None).await,
        "redwood",
        &["API", "Worker"],
    );
    assert_retry(
        get(address, REDWOOD, Some("demo-bob"), Some("harbor")).await,
        429,
        "WKS-1001",
    );
    assert_checks(
        get(address, HARBOR, Some("demo-casey"), Some("redwood")).await,
        "harbor",
        &["Database"],
    );

    running.handle().shutdown();
    running.wait().await.unwrap();
}

#[tokio::test]
async fn full_table_preserves_the_active_workspace_budget() {
    let running = start(1, 1).await;
    let address = running.local_addr().unwrap();
    assert_checks(
        get(address, REDWOOD, Some("demo-alice"), None).await,
        "redwood",
        &["API", "Worker"],
    );
    assert_retry(
        get(address, HARBOR, Some("demo-casey"), None).await,
        503,
        "WKS-1002",
    );
    assert_retry(
        get(address, REDWOOD, Some("demo-bob"), None).await,
        429,
        "WKS-1001",
    );

    running.handle().shutdown();
    running.wait().await.unwrap();
}

#[tokio::test]
async fn client_input_cannot_substitute_for_an_authorized_tenant() {
    let running = start(2, 2).await;
    let address = running.local_addr().unwrap();
    let rejected = get(
        address,
        "/misconfigured/workspaces/redwood/checks",
        Some("demo-alice"),
        Some("redwood"),
    )
    .await;
    assert_eq!(rejected.status, 500);
    assert_eq!(rejected.headers["content-type"], "application/problem+json");
    let body: Value = serde_json::from_str(&rejected.body).unwrap();
    assert_eq!(body["code"], "WKS-1003");
    assert_eq!(body["detail"], "The request could not be completed.");

    running.handle().shutdown();
    running.wait().await.unwrap();
}
