//! Socket-level deadlines reclaim bodies even when a peer stops reading.
use super::support::{config, get};
use http_body::{Body as HttpBody, Frame};
use servlet::{
    App,
    ecosystem::tokio,
    io::AsyncWriteExt,
    net::TcpStream,
    time::{sleep, timeout},
    web::{Body, Bytes},
};
use std::{
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

struct Endless {
    dropped: Arc<AtomicBool>,
}
impl HttpBody for Endless {
    type Data = Bytes;
    type Error = std::convert::Infallible;
    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        Poll::Ready(Some(Ok(Frame::data(Bytes::from(vec![0_u8; 64 * 1024])))))
    }
}
impl Drop for Endless {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}

#[tokio::test]
async fn nonreading_client_cannot_hold_an_exchange_beyond_total_deadline() {
    let dropped = Arc::new(AtomicBool::new(false));
    let body_dropped = dropped.clone();
    let mut settings = config();
    settings.request_timeout = Duration::from_millis(100);
    settings.body_idle_timeout = Duration::from_secs(2);
    settings.max_in_flight = 1;
    let running = App::new("slow-reader")
        .config(settings)
        .get("/stream", move || {
            let dropped = body_dropped.clone();
            async move { Body::new(Endless { dropped }) }
        })
        .get("/", || async { "reclaimed" })
        .start()
        .await
        .unwrap();
    let address = running.local_addr().unwrap();
    let mut peer = TcpStream::connect(address).await.unwrap();
    peer.write_all(b"GET /stream HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    timeout(Duration::from_secs(1), async {
        while !dropped.load(Ordering::SeqCst) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(get(address, "/").await.contains("reclaimed"));
    drop(peer);
    running.handle().shutdown();
    running.wait().await.unwrap();
}

#[tokio::test]
async fn write_idle_also_terminates_a_nonreading_client() {
    let dropped = Arc::new(AtomicBool::new(false));
    let body_dropped = dropped.clone();
    let mut settings = config();
    settings.request_timeout = Duration::from_secs(3);
    settings.body_idle_timeout = Duration::from_millis(50);
    let running = App::new("write-idle")
        .config(settings)
        .get("/stream", move || {
            let dropped = body_dropped.clone();
            async move { Body::new(Endless { dropped }) }
        })
        .start()
        .await
        .unwrap();
    let mut peer = TcpStream::connect(running.local_addr().unwrap())
        .await
        .unwrap();
    peer.write_all(b"GET /stream HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    timeout(Duration::from_secs(1), async {
        while !dropped.load(Ordering::SeqCst) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    drop(peer);
    running.handle().shutdown();
    running.wait().await.unwrap();
}

#[tokio::test]
async fn peer_disconnect_cannot_leak_admission() {
    use super::support::OnDrop;
    let dropped = Arc::new(AtomicBool::new(false));
    let handler_dropped = dropped.clone();
    let (began, started) = servlet::sync::oneshot::channel();
    let began = Arc::new(std::sync::Mutex::new(Some(began)));
    let mut settings = config();
    settings.request_timeout = Duration::from_millis(100);
    settings.max_in_flight = 1;
    let running = App::new("disconnect")
        .config(settings)
        .get("/hang", move || {
            let dropped = handler_dropped.clone();
            let began = began.lock().unwrap().take().unwrap();
            async move {
                let _guard = OnDrop(dropped);
                began.send(()).unwrap();
                std::future::pending::<&'static str>().await
            }
        })
        .get("/", || async { "reclaimed" })
        .start()
        .await
        .unwrap();
    let address = running.local_addr().unwrap();
    let mut peer = TcpStream::connect(address).await.unwrap();
    peer.write_all(b"GET /hang HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    started.await.unwrap();
    drop(peer);
    timeout(Duration::from_secs(1), async {
        while !dropped.load(Ordering::SeqCst) {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(get(address, "/").await.contains("reclaimed"));
    running.handle().shutdown();
    running.wait().await.unwrap();
}
