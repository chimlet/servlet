//! Real TCP drivers drain at the default connection cap with active and idle peers.
use std::time::Duration;

use servlet::{
    App, Phase,
    ecosystem::tokio,
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{mpsc, watch},
    time::timeout,
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_connection_capacity_drains_active_and_idle_drivers() {
    timeout(Duration::from_secs(15), async {
        let mut config = super::support::config();
        config.shutdown_timeout = Duration::from_secs(3);
        config.cleanup_reserve = Duration::from_secs(1);
        config.header_timeout = Duration::from_secs(10);
        config.request_timeout = Duration::from_secs(10);
        let connections = config.max_connections;
        let active = config.max_in_flight;
        assert_eq!((connections, active), (256, 128));
        let (entered, mut entries) = mpsc::channel(active);
        let (release, released) = watch::channel(false);
        let running = App::new("capacity-drain")
            .config(config)
            .get("/", || async { "hello" })
            .get("/hold", move || {
                let entered = entered.clone();
                let mut released = released.clone();
                async move {
                    entered.send(()).await.unwrap();
                    released.wait_for(|done| *done).await.unwrap();
                    "drained"
                }
            })
            .start()
            .await
            .unwrap();
        let mut peers = Vec::new();
        for _ in 0..connections {
            let mut peer = TcpStream::connect(running.local_addr().unwrap())
                .await
                .unwrap();
            peer.write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await
                .unwrap();
            let mut headers = Vec::new();
            while !headers.ends_with(b"\r\n\r\n") {
                headers.push(peer.read_u8().await.unwrap());
                assert!(headers.len() < 1024);
            }
            assert!(headers.starts_with(b"HTTP/1.1 200 "));
            let mut body = [0; 5];
            peer.read_exact(&mut body).await.unwrap();
            assert_eq!(&body, b"hello");
            peers.push(peer);
        }
        for peer in &mut peers[..active] {
            peer.write_all(b"GET /hold HTTP/1.1\r\nHost: localhost\r\n\r\n")
                .await
                .unwrap();
        }
        for _ in 0..active {
            entries.recv().await.unwrap();
        }
        let handle = running.handle();
        handle.shutdown();
        timeout(Duration::from_secs(1), async {
            while handle.phase() != Phase::Draining {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        release.send(true).unwrap();
        timeout(Duration::from_secs(2), running.wait())
            .await
            .unwrap()
            .unwrap();
        for (index, mut peer) in peers.into_iter().enumerate() {
            let mut response = String::new();
            peer.read_to_string(&mut response).await.unwrap();
            if index < active {
                assert!(response.starts_with("HTTP/1.1 200 "));
                assert!(response.ends_with("drained"));
            } else {
                assert!(response.is_empty(), "idle connection must reach EOF");
            }
        }
    })
    .await
    .unwrap();
}
