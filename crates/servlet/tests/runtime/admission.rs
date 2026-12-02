//! An acquired startup listener cannot serve business traffic before readiness.

use std::{sync::Arc, time::Duration};

use servlet::{
    App,
    ecosystem::tokio,
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Notify, oneshot},
    time::timeout,
};

use super::support::config;

#[tokio::test]
async fn business_traffic_waits_until_the_required_worker_is_ready() {
    let reserved = TcpListener::bind(config().bind).await.unwrap();
    let address = reserved.local_addr().unwrap();
    drop(reserved);
    let mut settings = config();
    settings.bind = address;
    let (started, starting) = oneshot::channel();
    let (ready, readiness) = oneshot::channel();
    let startup = tokio::spawn(
        App::new("closed-admission")
            .config(settings)
            .get("/", || async { "hello" })
            .worker("waiting", |ctx| async move {
                started.send(()).unwrap();
                readiness.await.unwrap();
                ctx.ready();
                ctx.shutdown().cancelled().await;
                Ok(())
            })
            .start(),
    );
    starting.await.unwrap();
    let mut connection = TcpStream::connect(address).await.unwrap();
    connection
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut byte = [0];
    assert!(
        timeout(Duration::from_millis(30), connection.read(&mut byte))
            .await
            .is_err()
    );
    ready.send(()).unwrap();
    let running = startup.await.unwrap().unwrap();
    let mut response = String::new();
    timeout(
        Duration::from_secs(2),
        connection.read_to_string(&mut response),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(response.ends_with("hello"));
    running.handle().shutdown();
    running.wait().await.unwrap();
}

#[tokio::test]
async fn connection_capacity_is_separate_from_exchange_capacity() {
    let release = Arc::new(Notify::new());
    let held = release.clone();
    let (entered, start) = oneshot::channel();
    let entered = Arc::new(std::sync::Mutex::new(Some(entered)));
    let mut settings = config();
    settings.max_connections = 1;
    let running = App::new("connection-cap")
        .config(settings)
        .get("/hold", move || {
            let release = held.clone();
            let entered = entered.lock().unwrap().take().unwrap();
            async move {
                entered.send(()).unwrap();
                release.notified().await;
                "done"
            }
        })
        .get("/", || async { "okay" })
        .start()
        .await
        .unwrap();
    let address = running.local_addr().unwrap();
    let first = tokio::spawn(async move { super::support::get(address, "/hold").await });
    start.await.unwrap();
    let mut second = TcpStream::connect(address).await.unwrap();
    let _ = second
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await;
    let mut bytes = Vec::new();
    let _ = timeout(Duration::from_secs(1), second.read_to_end(&mut bytes))
        .await
        .unwrap();
    assert!(bytes.is_empty());
    release.notify_one();
    assert!(first.await.unwrap().contains("done"));
    running.handle().shutdown();
    running.wait().await.unwrap();
}
