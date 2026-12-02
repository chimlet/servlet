//! Clock-controlled admission and close races, independent of network timing.
use super::Inner;
use crate::client::{ClientConfig, ClientError};
use std::future::poll_fn;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use tokio::time::Instant;

fn inner() -> Arc<Inner> {
    let limits = crate::client::ClientLimits {
        max_in_flight: 1,
        max_waiters: 1,
        ..Default::default()
    };
    let config = ClientConfig::new("http://127.0.0.1:1")
        .unwrap()
        .with_limits(limits)
        .unwrap();
    let transport = reqwest::Client::builder()
        .tls_certs_only([])
        .build()
        .unwrap();
    Inner::new(
        config,
        transport,
        "test".into(),
        crate::client::metrics::Measurements::new("test").unwrap(),
    )
}
async fn pending<F: std::future::Future>(future: std::pin::Pin<&mut F>) {
    let mut future = future;
    poll_fn(|cx| {
        assert!(future.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
}
#[tokio::test(start_paused = true)]
async fn waiter_bound_and_both_deadlines_preserve_original_budget() {
    let inner = inner();
    let deadline = Instant::now() + Duration::from_secs(10);
    let (held, _) = inner.acquire(deadline).await.unwrap();
    let mut wait = Box::pin(inner.acquire(deadline));
    pending(wait.as_mut()).await;
    assert_eq!(
        inner.acquire(deadline).await.err().unwrap(),
        ClientError::Capacity
    );
    tokio::time::advance(Duration::from_millis(101)).await;
    assert_eq!(wait.await.err().unwrap(), ClientError::CapacityTimeout);
    let cutoff = Instant::now() + Duration::from_millis(20);
    let mut wait = Box::pin(inner.acquire(cutoff));
    pending(wait.as_mut()).await;
    tokio::time::advance(Duration::from_millis(21)).await;
    assert_eq!(wait.await.err().unwrap(), ClientError::Deadline);
    drop(held);
    assert!(inner.acquire(deadline).await.is_ok());
    inner.close().await;
}
#[tokio::test]
async fn closing_cancels_waiters_and_waits_for_all_active_leases() {
    let inner = inner();
    let deadline = Instant::now() + Duration::from_secs(10);
    let (held, _) = inner.acquire(deadline).await.unwrap();
    let mut wait = Box::pin(inner.acquire(deadline));
    pending(wait.as_mut()).await;
    let mut close = Box::pin(inner.close());
    pending(close.as_mut()).await;
    assert_eq!(wait.await.err().unwrap(), ClientError::Closed);
    assert_eq!(
        inner.acquire(deadline).await.err().unwrap(),
        ClientError::Closed
    );
    drop(held);
    tokio::time::timeout(Duration::from_secs(1), close)
        .await
        .unwrap();
    inner.close().await;
}
#[tokio::test]
async fn cancellation_releases_waiter_slot_and_expired_work_never_acquires() {
    let inner = inner();
    let deadline = Instant::now() + Duration::from_secs(10);
    let (held, _) = inner.acquire(deadline).await.unwrap();
    {
        let mut wait = Box::pin(inner.acquire(deadline));
        pending(wait.as_mut()).await;
    }
    let mut wait = Box::pin(inner.acquire(deadline));
    pending(wait.as_mut()).await;
    drop(held);
    drop(wait.await.unwrap());
    assert_eq!(
        inner.acquire(Instant::now()).await.err().unwrap(),
        ClientError::Deadline
    );
    inner.close().await;
}
