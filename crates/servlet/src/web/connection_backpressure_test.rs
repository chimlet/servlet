//! A one-byte transport cannot accidentally buffer a complete problem response.
use super::drive;
use crate::{AppConfig, lifecycle::Shared, web::HttpState};
use axum::{Router, routing::get};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, duplex},
    time::{Instant, advance},
};

#[tokio::test(start_paused = true)]
async fn backpressured_normal_size_and_timeout_responses_obey_selected_deadline() {
    for (path, length, cutoff_ms, terminal) in [
        ("/", 0, 1000, "completed"),
        ("/", 1025, 1000, "failed"),
        ("/hang", 0, 1250, "timed_out"),
    ] {
        let shared = Shared::new("backpressure".into());
        shared.begin_running();
        let config = AppConfig {
            request_timeout: Duration::from_secs(1),
            body_idle_timeout: Duration::from_secs(10),
            request_body_limit: 1024,
            max_in_flight: 1,
            ..AppConfig::default()
        };
        let router = Router::new()
            .route("/", get(|| async { "hello" }))
            .route("/hang", get(std::future::pending::<&'static str>));
        let state = Arc::new(HttpState::new(router, shared.clone(), &config));
        let (mut client, server) = duplex(1);
        let connection = tokio::spawn(drive(server, "127.0.0.1:1".parse().unwrap(), state));
        let started = Instant::now();
        client.write_all(format!("GET {path} HTTP/1.1\r\nHost: test\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
        // Observing exactly one byte ensures dispatch happened and the tiny
        // outbound buffer is blocked. No remaining bytes are read until cutoff.
        let mut byte = [0];
        client.read_exact(&mut byte).await.unwrap();
        assert_eq!(byte[0], b'H');
        let cutoff = started + Duration::from_millis(cutoff_ms);
        advance(cutoff - Instant::now() - Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert!(
            !connection.is_finished(),
            "must retain transport until the selected cutoff"
        );
        advance(Duration::from_millis(1)).await;
        connection.await.unwrap().unwrap();
        assert_eq!(Instant::now(), cutoff);
        let metrics = shared.metrics.render();
        assert!(
            metrics.contains("servlet_exchanges_active 0\n"),
            "{metrics}"
        );
        assert!(
            metrics.contains("servlet_exchanges_finished_total 1\n"),
            "{metrics}"
        );
        assert!(
            metrics.contains(&format!(
                "servlet_exchanges_outcomes_total{{outcome=\"{terminal}\"}} 1\n"
            )),
            "{metrics}"
        );
        assert!(
            metrics.contains("servlet_transport_errors_total 1\n"),
            "{metrics}"
        );
    }
}
