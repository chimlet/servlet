//! Actual scrapes and cancellation paths prove finite, per-app body-lifetime metrics.
use super::support::{deadline, reply, request, server, settings, stop};
use crate::loopback_client;
use servlet::{
    App, Running,
    client::{Client, ClientConfig, ClientError, ClientLimits},
    ecosystem::tokio,
    io::AsyncWriteExt,
    metrics::Registry,
    sync::oneshot,
    time::Instant,
};
use std::{
    future::{Future, poll_fn},
    pin::Pin,
    task::Poll,
    time::Duration,
};

async fn start(config: ClientConfig) -> (Running, Client, Registry) {
    let registry = Registry::new();
    let (send, receive) = oneshot::channel();
    let mut settings = settings();
    settings.admin_bind = Some(settings.bind);
    let running = App::new("instrumented-client")
        .config(settings)
        .metrics(registry.clone())
        .setup(move |mut ctx| async move {
            let _ = send.send(ctx.http_client("downstream", config)?);
            Ok(())
        })
        .start()
        .await
        .unwrap();
    (running, receive.await.unwrap(), registry)
}
fn sample(registry: &Registry, name: &str, extra: &str) -> f64 {
    let text = registry.encode().unwrap();
    let prefix = format!("{name}{{client=\"downstream\"{extra}}} ");
    text.lines()
        .find_map(|line| line.strip_prefix(&prefix))
        .unwrap_or_else(|| panic!("missing {prefix}: {text}"))
        .parse()
        .unwrap()
}
fn outcome(registry: &Registry, name: &str) -> f64 {
    sample(
        registry,
        "servlet_client_requests_total",
        &format!(",outcome=\"{name}\""),
    )
}
async fn pending<F: Future>(mut future: Pin<&mut F>) {
    poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
}
#[tokio::test]
async fn body_completion_drop_and_http_statuses_are_visible_in_real_admin_scrapes() {
    let server = server(3, |mut socket| async move {
        let headers = request(&mut socket).await;
        let status = if headers.starts_with("GET /error") {
            503
        } else {
            200
        };
        socket
            .write_all(
                format!(
                    "HTTP/1.1 {status} Status\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
    })
    .await;
    let (running, client, registry) =
        start(loopback_client::config(&server.origin()).unwrap()).await;
    let response = client
        .get("/secret-path?token=private-query")
        .unwrap()
        .send(deadline())
        .await
        .unwrap();
    assert_eq!(sample(&registry, "servlet_client_active_requests", ""), 1.0);
    assert_eq!(outcome(&registry, "ok"), 0.0);
    assert_eq!(
        sample(
            &registry,
            "servlet_client_responses_total",
            ",status_class=\"2xx\""
        ),
        1.0
    );
    assert_eq!(response.bytes().await.unwrap(), b"ok");
    assert_eq!(outcome(&registry, "ok"), 1.0);
    let mut response = client
        .get("/error")
        .unwrap()
        .send(deadline())
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    while response.chunk().await.unwrap().is_some() {}
    assert!(response.chunk().await.unwrap().is_none());
    assert_eq!(outcome(&registry, "http_error"), 1.0);
    drop(
        client
            .get("/discard")
            .unwrap()
            .send(deadline())
            .await
            .unwrap(),
    );
    assert_eq!(outcome(&registry, "cancelled"), 1.0);
    assert_eq!(sample(&registry, "servlet_client_active_requests", ""), 0.0);
    assert_eq!(
        sample(
            &registry,
            "servlet_client_capacity_duration_seconds_count",
            ""
        ),
        3.0
    );
    let text = client
        .raw()
        .unwrap()
        .get(format!(
            "http://{}/metrics",
            running.handle().admin_addr().unwrap()
        ))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(
        text.contains("servlet_client_request_duration_seconds_count{client=\"downstream\"} 3")
    );
    for secret in ["secret-path", "private-query", &server.origin()] {
        assert!(!text.contains(secret));
    }
    stop(running).await;
    server.finish().await;
}
#[tokio::test]
async fn queue_rejection_timeout_deadline_and_cancel_have_separate_fixed_outcomes() {
    let server = server(1, |mut socket| async move {
        let _ = request(&mut socket).await;
        reply(&mut socket, "held").await;
    })
    .await;
    let limits = ClientLimits {
        max_in_flight: 1,
        max_waiters: 1,
        capacity_timeout: Duration::from_millis(50),
        ..Default::default()
    };
    let (running, client, registry) = start(
        loopback_client::config(&server.origin())
            .unwrap()
            .with_limits(limits)
            .unwrap(),
    )
    .await;
    let held = client.get("/").unwrap().send(deadline()).await.unwrap();
    let mut waiting = Box::pin(client.get("/").unwrap().send(deadline()));
    pending(waiting.as_mut()).await;
    assert_eq!(
        sample(&registry, "servlet_client_waiting_requests", ""),
        1.0
    );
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
    assert_eq!(outcome(&registry, "capacity_rejected"), 1.0);
    drop(waiting);
    assert_eq!(outcome(&registry, "cancelled"), 1.0);
    assert_eq!(
        sample(&registry, "servlet_client_waiting_requests", ""),
        0.0
    );
    assert_eq!(
        client
            .get("/")
            .unwrap()
            .send(deadline())
            .await
            .err()
            .unwrap(),
        ClientError::CapacityTimeout
    );
    assert_eq!(outcome(&registry, "capacity_timeout"), 1.0);
    assert_eq!(
        client
            .get("/")
            .unwrap()
            .send(Instant::now())
            .await
            .err()
            .unwrap(),
        ClientError::Deadline
    );
    assert_eq!(outcome(&registry, "deadline"), 1.0);
    drop(held);
    assert_eq!(outcome(&registry, "cancelled"), 2.0);
    assert_eq!(sample(&registry, "servlet_client_active_requests", ""), 0.0);
    stop(running).await;
    assert_eq!(
        client
            .get("/")
            .unwrap()
            .send(deadline())
            .await
            .err()
            .unwrap(),
        ClientError::Closed
    );
    assert_eq!(outcome(&registry, "closed"), 1.0);
    server.finish().await;
}
#[tokio::test]
async fn body_limit_failure_and_same_name_apps_have_independent_metrics() {
    let server = server(1, |mut socket| async move {
        let _ = request(&mut socket).await;
        reply(&mut socket, "too much").await;
    })
    .await;
    let config = loopback_client::config(&server.origin())
        .unwrap()
        .with_limits(ClientLimits {
            max_response_bytes: 2,
            ..Default::default()
        })
        .unwrap();
    let (first, client, metrics) = start(config.clone()).await;
    let (second, _, other) = start(config).await;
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
    assert_eq!(outcome(&metrics, "response_too_large"), 1.0);
    assert_eq!(outcome(&other, "response_too_large"), 0.0);
    assert_eq!(sample(&metrics, "servlet_client_active_requests", ""), 0.0);
    stop(first).await;
    stop(second).await;
    server.finish().await;
}
#[tokio::test]
async fn json_decoding_failure_preserves_the_successful_http_outcome() {
    let server = server(1, |mut socket| async move {
        let _ = request(&mut socket).await;
        reply(&mut socket, "{invalid JSON}").await;
    })
    .await;
    let (running, client, metrics) =
        start(loopback_client::config(&server.origin()).unwrap()).await;
    let response = client.get("/").unwrap().send(deadline()).await.unwrap();
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<serde_json::Value>().await.unwrap_err(),
        ClientError::ResponseDecoding
    );
    assert_eq!(outcome(&metrics, "ok"), 1.0);
    assert_eq!(outcome(&metrics, "transport_error"), 0.0);
    assert_eq!(sample(&metrics, "servlet_client_active_requests", ""), 0.0);
    stop(running).await;
    server.finish().await;
}

#[tokio::test]
async fn shared_metric_budget_failure_rolls_back_registered_clients() {
    let registry = Registry::new();
    for index in 0..122 {
        registry.counter(&format!("app_{index}"), "budget").unwrap();
    }
    let (send, receive) = oneshot::channel();
    let error = App::new("metric-budget")
        .config(settings())
        .metrics(registry.clone())
        .setup(move |mut ctx| async move {
            let first = ctx.http_client("first", loopback_client::config("http://127.0.0.1:1")?)?;
            let _ = send.send(first);
            ctx.http_client("second", loopback_client::config("http://127.0.0.1:1")?)?;
            Ok(())
        })
        .start()
        .await
        .err()
        .unwrap();
    assert!(format!("{error}").contains("registration"));
    assert_eq!(
        receive.await.unwrap().raw().err().unwrap(),
        ClientError::Closed
    );
    let encoded = registry.encode().unwrap();
    assert!(encoded.contains("client=\"first\""));
    assert!(!encoded.contains("client=\"second\""));
}
