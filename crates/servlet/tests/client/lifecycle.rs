//! Resource lifetime through worker drain, application cleanup, rollback and timeout.
use super::support::*;
use crate::loopback_client;
use servlet::{
    App, FailureKind,
    client::{Client, ClientError},
    ecosystem::tokio,
    sync::oneshot,
    time::{Instant, timeout},
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

#[tokio::test]
async fn worker_drain_and_application_cleanup_can_still_send_requests() {
    let server = server(2, |mut socket| async move {
        let _ = request(&mut socket).await;
        reply(&mut socket, "ok").await;
    })
    .await;
    let config = loopback_client::config(&server.origin()).unwrap();
    let slot = Arc::new(Mutex::new(None::<Client>));
    let setup = slot.clone();
    let worker = slot.clone();
    let cleanup = slot.clone();
    let running = App::new("client-cleanup")
        .config(settings())
        .setup(move |mut ctx| async move {
            *setup.lock().unwrap() = Some(ctx.http_client("downstream", config)?);
            Ok(())
        })
        .worker("consumer", move |ctx| async move {
            let client = worker.lock().unwrap().clone().unwrap();
            ctx.ready();
            ctx.shutdown().cancelled().await;
            assert_eq!(
                client.get("/")?.send(deadline()).await?.bytes().await?,
                b"ok"
            );
            Ok(())
        })
        .cleanup("application", move || async move {
            let client = cleanup.lock().unwrap().clone().unwrap();
            assert_eq!(
                client.get("/")?.send(deadline()).await?.bytes().await?,
                b"ok"
            );
            Ok(())
        })
        .start()
        .await
        .unwrap();
    stop(running).await;
    let client = slot.lock().unwrap().clone().unwrap();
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
    server.finish().await;
}
#[tokio::test]
async fn later_setup_failure_closes_previously_exposed_client() {
    let (sender, receiver) = oneshot::channel();
    assert!(
        App::<()>::new("client-rollback")
            .config(settings())
            .setup(move |mut ctx| async move {
                let client =
                    ctx.http_client("downstream", loopback_client::config("http://127.0.0.1:1")?)?;
                let _ = sender.send(client);
                Err("later resource failed".into())
            })
            .start()
            .await
            .is_err()
    );
    let client = receiver.await.unwrap();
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
}
#[tokio::test]
async fn retained_unpolled_body_reports_cleanup_timeout_then_releases_on_poll() {
    let server = server(1, |mut socket| async move {
        let _ = request(&mut socket).await;
        reply(&mut socket, "held").await;
    })
    .await;
    let (running, client) = start(loopback_client::config(&server.origin()).unwrap()).await;
    let mut response = client.get("/").unwrap().send(deadline()).await.unwrap();
    let began = Instant::now();
    running.handle().shutdown();
    let error = running.wait().await.unwrap_err();
    assert!(began.elapsed() < Duration::from_secs(2));
    let servlet::Error::Lifecycle(failures) = error else {
        panic!("expected lifecycle failure")
    };
    assert!(
        failures
            .iter()
            .any(|failure| failure.component == "managed:downstream"
                && failure.kind == FailureKind::CleanupTimeout)
    );
    assert_eq!(response.chunk().await.unwrap_err(), ClientError::Closed);
    timeout(Duration::from_secs(1), client.close())
        .await
        .unwrap();
    server.finish().await;
}
#[tokio::test]
async fn close_cancels_an_actively_polled_stalled_exchange() {
    let (entered, receive) = oneshot::channel();
    let entered = Mutex::new(Some(entered));
    let server = server(1, move |mut socket| {
        let entered = entered.lock().unwrap().take().unwrap();
        async move {
            let _ = request(&mut socket).await;
            entered.send(()).unwrap();
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    })
    .await;
    let (running, client) = start(loopback_client::config(&server.origin()).unwrap()).await;
    let sending = client.clone();
    let task = tokio::spawn(async move {
        sending
            .get("/")
            .unwrap()
            .send(deadline())
            .await
            .err()
            .unwrap()
    });
    receive.await.unwrap();
    stop(running).await;
    assert_eq!(task.await.unwrap(), ClientError::Closed);
    server.finish().await;
}
