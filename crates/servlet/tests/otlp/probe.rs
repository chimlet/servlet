//! Child process boots one real app; the parent observes OTLP over its socket.
use servlet::{
    App, AppConfig, Instrument,
    io::{AsyncReadExt, AsyncWriteExt},
    process::Bootstrap,
    telemetry::{TelemetryConfig, TraceConfig, TraceLimits, trace_stats},
};
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    time::Duration,
};

pub(crate) fn run(mode: &str) {
    let endpoint = std::env::var("TEST_SERVLET_TRACE_ENDPOINT").unwrap();
    let failure = matches!(
        mode,
        "unavailable" | "stall" | "reject" | "partial" | "oversize" | "redirect" | "gzip-ack"
    );
    let limits = TraceLimits {
        queue: if failure { 2 } else { 32 },
        batch: if failure { 1 } else { 16 },
        interval: Duration::from_millis(30),
        export_timeout: Duration::from_secs(2),
        flush_timeout: Duration::from_millis(150),
        ..TraceLimits::default()
    };
    let traces = TraceConfig::new(&endpoint, "orders", "test-version", "test")
        .unwrap()
        .with_header("authorization", "Bearer explicit-secret")
        .unwrap()
        .with_limits(limits)
        .unwrap()
        .with_sampling_ratio(if mode == "sampled-parent" { 0.0 } else { 1.0 })
        .unwrap();
    let telemetry = TelemetryConfig::default()
        .with_log_filter(if failure { "off" } else { "info" })
        .unwrap()
        .with_traces(traces);
    let started = std::time::Instant::now();
    let result = catch_unwind(AssertUnwindSafe(|| {
        Bootstrap::new().telemetry(telemetry).block_on(async {
            assert_ne!(
                mode, "compression",
                "invalid bootstrap must not poll the entry point"
            );
            let mut config = AppConfig::default();
            config.bind = "127.0.0.1:0".parse().unwrap();
            config.admin_bind = Some("127.0.0.1:0".parse().unwrap());
            let running = App::new("orders")
                .config(config)
                .get("/orders/{id}", || async {
                    servlet::info!("trace correlation");
                    "ok"
                })
                .start()
                .await
                .unwrap();
            let address = running.local_addr().unwrap();
            let response = request(
                address,
                "/orders/secret-path",
                "traceparent: 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01\r\n",
            )
            .await;
            assert!(response.starts_with("HTTP/1.1 200"));
            let payload = "😊".repeat(4096);
            stress_fields()
                .instrument(servlet::info_span!(
                    "bounded.operation",
                    payload = payload.as_str()
                ))
                .await;
            if failure {
                for _ in 0..500 {
                    async {}.instrument(servlet::info_span!("flood")).await;
                }
                servlet::time::sleep(Duration::from_millis(50)).await;
            }
            let ready = request(running.handle().admin_addr().unwrap(), "/ready", "").await;
            assert!(
                ready.starts_with("HTTP/1.1 200"),
                "collector loss must not withdraw readiness"
            );
            let metrics = request(running.handle().admin_addr().unwrap(), "/metrics", "").await;
            assert!(metrics.contains("servlet_process_trace_dropped_spans_total"));
            running.handle().shutdown();
            running.wait().await.unwrap();
            if mode == "panic" {
                panic!("intentional fixture panic");
            }
            if mode == "error" {
                return Err(servlet::Error::Telemetry("intentional fixture error"));
            }
            Ok::<(), servlet::Error>(())
        })
    }));
    match mode {
        "compression" => {
            assert!(result.unwrap().is_err());
            println!("CONFIG_REJECTED");
            return;
        }
        "panic" => assert!(result.is_err()),
        "error" => assert!(result.unwrap().is_err()),
        _ => result.unwrap().unwrap(),
    }
    if failure {
        // The shutdown waiter and worker timeout can become ready together. Prove
        // the bootstrap bound independently before awaiting observational counters.
        assert!(started.elapsed() < Duration::from_secs(1));
        let settled_by = std::time::Instant::now() + Duration::from_millis(250);
        while trace_stats().export_failures == 0 && std::time::Instant::now() < settled_by {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let stats = trace_stats();
    println!(
        "TRACE_EXPORTED={} TRACE_FAILED={} TRACE_DROPPED={}",
        stats.exported_spans,
        stats.export_failures > 0,
        stats.dropped_spans > 0
    );
    if failure {
        assert!(stats.export_failures > 0);
    } else {
        assert!(stats.exported_spans > 0);
    }
}
async fn request(address: std::net::SocketAddr, path: &str, headers: &str) -> String {
    servlet::time::timeout(Duration::from_secs(2), async {
        let mut socket = servlet::net::TcpStream::connect(address).await.unwrap();
        socket
            .write_all(
                format!(
                    "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{headers}\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut output = String::new();
        socket.read_to_string(&mut output).await.unwrap();
        output
    })
    .await
    .unwrap()
}

async fn stress_fields() {
    use servlet::ecosystem::{
        opentelemetry::{
            KeyValue,
            trace::{Status, TraceContextExt},
        },
        tracing_opentelemetry::OpenTelemetrySpanExt,
    };
    let context = servlet::Span::current().context();
    let span = context.span();
    for index in 0..64 {
        span.set_attribute(KeyValue::new(format!("field{index}"), "v".repeat(1024)));
    }
    for _ in 0..20 {
        let attrs: Vec<_> = (0..20)
            .map(|n| KeyValue::new(format!("nested{n}"), "n".repeat(1024)))
            .collect();
        span.add_event("event".repeat(256), attrs.clone());
        span.add_link(span.span_context().clone(), attrs);
    }
    span.set_status(Status::error("s".repeat(1024)));
}
