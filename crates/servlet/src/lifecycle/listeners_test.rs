//! Both listeners remain live after transient errors and competing accepts.
use super::Listeners;
use crate::lifecycle::driver::Driver;
use crate::{App, AppConfig, lifecycle::Shared};
use std::sync::Arc;
use std::{
    io,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};
use tokio::net::TcpStream;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::oneshot,
    time::timeout,
};

async fn driver() -> (Driver, Listeners) {
    let config = AppConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        admin_bind: Some("127.0.0.1:0".parse().unwrap()),
        ..AppConfig::default()
    };
    let app = App::new("accept-test")
        .config(config)
        .get("/", || async { "healthy" });
    let shared = Shared::new("qualification".into());
    shared.begin_running();
    let (ready, _) = oneshot::channel();
    let mut driver = Driver::new(app.registration, app.router, shared, ready);
    let listeners = driver.bind_listeners().await.unwrap();
    (driver, listeners)
}

#[tokio::test]
async fn recoverable_accept_failure_preserves_worker_and_next_request() {
    for admin in [false, true] {
        let (mut driver, mut listeners) = driver().await;
        let acceptor = if admin {
            listeners.admin.as_mut()
        } else {
            listeners.application.as_mut()
        }
        .unwrap();
        acceptor
            .faults
            .push_back(io::Error::from(io::ErrorKind::ConnectionAborted));
        let address = acceptor.local_addr().unwrap();
        let shared = driver.shared.clone();
        let stopped = Arc::new(AtomicBool::new(false));
        let worker_stopped = stopped.clone();
        let worker_shared = shared.clone();
        driver
            .tasks
            .worker("required".into(), shared.clone(), async move {
                worker_shared.shutdown.cancelled().await;
                worker_stopped.store(true, Ordering::SeqCst);
                Ok(())
            });
        let serving = tokio::spawn(async move {
            let http = driver.prepare_http().unwrap();
            let mut failures = driver.serve(listeners, http).await;
            driver.finish(&mut failures).await;
            failures
        });
        let mut stream = TcpStream::connect(address).await.unwrap();
        let path = if admin { "/live" } else { "/" };
        stream
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = String::new();
        timeout(Duration::from_secs(2), stream.read_to_string(&mut response))
            .await
            .unwrap()
            .unwrap();
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(!stopped.load(Ordering::SeqCst));
        assert!(shared.admitting());
        shared.request_shutdown();
        assert!(serving.await.unwrap().is_empty());
        assert!(stopped.load(Ordering::SeqCst));
    }
}

#[tokio::test]
async fn simultaneous_listener_pressure_alternates_without_starvation() {
    let (_, mut listeners) = driver().await;
    let app = listeners
        .application
        .as_ref()
        .unwrap()
        .local_addr()
        .unwrap();
    let admin = listeners.admin.as_ref().unwrap().local_addr().unwrap();
    let mut clients = Vec::new();
    for _ in 0..24 {
        clients.push(TcpStream::connect(admin).await.unwrap());
        clients.push(TcpStream::connect(app).await.unwrap());
    }
    for expected_admin in (0..48).map(|index| index % 2 == 1) {
        let (admin, accepted) = timeout(Duration::from_secs(1), listeners.next())
            .await
            .unwrap();
        assert_eq!(admin, expected_admin);
        assert!(accepted.is_ok());
    }
}
