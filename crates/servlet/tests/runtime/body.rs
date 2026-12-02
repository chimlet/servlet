//! A slow response still owns admission and is included in graceful drain.

use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
    time::Duration,
};

use http_body::{Body as HttpBody, Frame};
use servlet::{
    App,
    ecosystem::tokio,
    sync::oneshot,
    web::{Body, Bytes},
};

use super::support::{config, get};

struct DelayedBody {
    release: oneshot::Receiver<()>,
    sent: bool,
}
impl HttpBody for DelayedBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if self.sent {
            return Poll::Ready(None);
        }
        match Pin::new(&mut self.release).poll(context) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(_) => {
                self.sent = true;
                Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(b"drained")))))
            }
        }
    }
}

#[tokio::test]
async fn slow_body_holds_capacity_and_finishes_after_shutdown_notification() {
    let (release, delayed) = oneshot::channel();
    let (entered, entry) = oneshot::channel();
    let delayed = Arc::new(Mutex::new(Some(delayed)));
    let entered = Arc::new(Mutex::new(Some(entered)));
    let mut settings = config();
    settings.max_in_flight = 1;
    settings.shutdown_timeout = Duration::from_secs(2);
    let running = App::new("body-drain")
        .config(settings)
        .get("/slow", move || {
            let delayed = delayed.lock().unwrap().take().unwrap();
            let entered = entered.lock().unwrap().take().unwrap();
            async move {
                entered.send(()).unwrap();
                Body::new(DelayedBody {
                    release: delayed,
                    sent: false,
                })
            }
        })
        .get("/fast", || async { "fast" })
        .start()
        .await
        .unwrap();
    let address = running.local_addr().unwrap();
    let response = tokio::spawn(async move { get(address, "/slow").await });
    entry.await.unwrap();
    assert!(get(address, "/fast").await.starts_with("HTTP/1.1 503"));
    let handle = running.handle();
    handle.shutdown();
    let finished = tokio::spawn(running.wait());
    tokio::task::yield_now().await;
    assert!(!finished.is_finished());
    release.send(()).unwrap();
    let response = response.await.unwrap();
    assert!(response.contains("drained"));
    finished.await.unwrap().unwrap();
    assert_eq!(handle.phase(), servlet::Phase::Stopped);
}
