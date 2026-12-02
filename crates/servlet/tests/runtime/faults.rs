//! Invalid startup and forced HTTP cancellation retain cleanup guarantees.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use servlet::{
    App, FailureKind,
    ecosystem::tokio,
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
    time::timeout,
};

use super::support::{OnDrop, config, failures};

#[tokio::test]
async fn invalid_settings_and_conflicting_admin_both_attempt_cleanup() {
    let mut invalid = config();
    invalid.max_in_flight = 0;
    let mut admin = config();
    admin.bind.set_port(8088);
    admin.admin_bind = Some(admin.bind);
    for settings in [invalid, admin] {
        let (cleaned, cleanup) = oneshot::channel();
        let result = App::new("invalid")
            .config(settings)
            .cleanup("resource", || async move {
                let _ = cleaned.send(());
                Ok(())
            })
            .start()
            .await;
        assert!(result.is_err());
        cleanup.await.unwrap();
    }
}

#[tokio::test]
async fn drain_timeout_drops_an_owned_connection_before_resource_cleanup() {
    let dropped = Arc::new(AtomicBool::new(false));
    let handler_drop = dropped.clone();
    let cleanup_drop = dropped.clone();
    let (began, beginning) = oneshot::channel();
    let began = Arc::new(std::sync::Mutex::new(Some(began)));
    let running = App::new("forced-http")
        .config(config())
        .get("/", move || {
            let owned = handler_drop.clone();
            let began = began.lock().unwrap().take().unwrap();
            async move {
                let _guard = OnDrop(owned);
                began.send(()).unwrap();
                std::future::pending::<&'static str>().await
            }
        })
        .cleanup("resource", move || async move {
            assert!(cleanup_drop.load(Ordering::SeqCst));
            Ok(())
        })
        .start()
        .await
        .unwrap();
    let mut stream = TcpStream::connect(running.local_addr().unwrap())
        .await
        .unwrap();
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    beginning.await.unwrap();
    running.handle().shutdown();
    let failures = failures(running.wait().await.unwrap_err());
    assert!(
        failures
            .iter()
            .any(|failure| failure.component == "http connection"
                && failure.kind == FailureKind::DrainTimeout)
    );
    assert!(dropped.load(Ordering::SeqCst));
    let mut body = Vec::new();
    let _ = timeout(Duration::from_secs(1), stream.read_to_end(&mut body))
        .await
        .unwrap();
}

#[tokio::test]
async fn panicking_configuration_override_attempts_cleanup() {
    let (cleaned, cleanup) = oneshot::channel();
    let result = App::new("override-panic")
        .config(config())
        .configure(|_| panic!("private configuration failure"))
        .cleanup("resource", move || async move {
            cleaned.send(()).unwrap();
            Ok(())
        })
        .start()
        .await;
    let failures = failures(result.err().unwrap());
    assert!(failures.iter().any(|failure| failure.kind
        == FailureKind::Registration("configuration override panicked".into())));
    cleanup.await.unwrap();
}
