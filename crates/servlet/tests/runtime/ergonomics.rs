use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use servlet::{
    App, Error, LifecycleStatus, Phase,
    ecosystem::tokio,
    web::{Bytes, State, http::StatusCode},
};

use super::support::{config, get, request};

#[tokio::test]
async fn setup_can_share_read_only_status_with_a_route() {
    let running = App::<LifecycleStatus>::new("status")
        .config(config())
        .get("/", |State(status): State<LifecycleStatus>| async move {
            assert_eq!(status.phase(), Phase::Running);
            if status.is_ready() {
                "ready"
            } else {
                "unready"
            }
        })
        .setup(|context| async move {
            let status = context.status();
            assert_eq!(status.phase(), Phase::Starting);
            assert!(!status.is_ready());
            Ok(status)
        })
        .start()
        .await
        .unwrap();

    let handle = running.handle();
    assert!(
        get(running.local_addr().unwrap(), "/")
            .await
            .ends_with("ready")
    );
    let status = handle.status();
    handle.shutdown();
    assert!(!status.is_ready());
    running.wait().await.unwrap();
    status.stopped().await;
    assert_eq!(status.phase(), Phase::Stopped);
}

#[tokio::test]
async fn rejection_formatter_keeps_status_and_request_id_header() {
    let mut settings = config();
    settings.request_body_limit = 4;
    let running = App::new("formatted")
        .config(settings)
        .post("/write", || async { "handler ran" })
        .format_runtime_rejections(|rejection| {
            assert_eq!(rejection.status, StatusCode::PAYLOAD_TOO_LARGE);
            assert_eq!(rejection.code, "body_too_large");
            Some(Bytes::from(format!(
                r#"{{"code":"MY-42","id":"{}"}}"#,
                rejection.request_id,
            )))
        })
        .start()
        .await
        .unwrap();
    let result = request(
        running.local_addr().unwrap(),
        "POST /write HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\n\r\n12345",
    )
    .await;
    let (headers, body) = result.split_once("\r\n\r\n").unwrap();
    let id = headers
        .lines()
        .find_map(|line| line.strip_prefix("x-request-id: "))
        .unwrap();
    assert!(headers.starts_with("HTTP/1.1 413"));
    assert!(headers.contains("content-type: application/problem+json"));
    assert!(headers.contains("connection: close"));
    assert_eq!(body, format!(r#"{{"code":"MY-42","id":"{id}"}}"#));
    running.handle().shutdown();
    running.wait().await.unwrap();
}

#[tokio::test]
async fn finite_command_waits_for_owned_cleanup_without_binding_admin() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut settings = config();
    settings.admin_bind = Some(listener.local_addr().unwrap());
    let cleaned = Arc::new(AtomicBool::new(false));
    let observed = cleaned.clone();
    App::new("once")
        .config(settings)
        .setup(|mut context| async move {
            context.cleanup("database", || async move {
                observed.store(true, Ordering::Relaxed);
                Ok(())
            })?;
            Ok(())
        })
        .run_once()
        .await
        .unwrap();
    assert!(cleaned.load(Ordering::Relaxed));

    let result = App::new("invalid-command")
        .get("/", || async { "not a finite command" })
        .run_once()
        .await;
    assert!(matches!(result, Err(Error::Registration(_))));
}
