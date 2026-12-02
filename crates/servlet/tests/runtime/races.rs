//! Admission and shutdown compete on real sockets on two-/four-thread executors.
use super::support::config;
use servlet::{
    App,
    ecosystem::tokio,
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{Barrier, Semaphore, oneshot},
};
use std::{
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

async fn request(address: SocketAddr) -> std::io::Result<String> {
    let mut stream = TcpStream::connect(address).await?;
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await?;
    let mut response = String::new();
    stream.read_to_string(&mut response).await?;
    Ok(response)
}

#[test]
fn admission_versus_shutdown_on_two_and_four_threads() {
    for threads in [2, 4] {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                for _ in 0..12 {
                    tokio::time::timeout(Duration::from_secs(3), race())
                        .await
                        .unwrap();
                }
            });
    }
}
async fn race() {
    let gate = Arc::new(Semaphore::new(0));
    let hold = gate.clone();
    let (entered, entry) = oneshot::channel();
    let entered = Arc::new(Mutex::new(Some(entered)));
    let cleaned = Arc::new(AtomicUsize::new(0));
    let cleanup = cleaned.clone();
    let mut settings = config();
    settings.max_in_flight = 1;
    let running = App::new("admission-race")
        .config(settings)
        .get("/", move || {
            let hold = hold.clone();
            let entered = entered.lock().unwrap().take();
            async move {
                if let Some(entered) = entered {
                    entered.send(()).unwrap();
                }
                let _permit = hold.acquire().await.unwrap();
                "finished"
            }
        })
        .cleanup("once", move || async move {
            cleanup.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .start()
        .await
        .unwrap();
    let address = running.local_addr().unwrap();
    let first = tokio::spawn(request(address));
    entry.await.unwrap();
    let barrier = Arc::new(Barrier::new(2));
    let contender = barrier.clone();
    let second = tokio::spawn(async move {
        contender.wait().await;
        request(address).await
    });
    barrier.wait().await;
    running.handle().shutdown();
    assert!(!running.handle().is_ready());
    gate.add_permits(2);
    assert!(first.await.unwrap().unwrap().contains("finished"));
    if let Ok(response) = second.await.unwrap() {
        assert!(response.is_empty() || response.starts_with("HTTP/1.1 503"));
    }
    running.wait().await.unwrap();
    assert_eq!(cleaned.load(Ordering::SeqCst), 1);
}
