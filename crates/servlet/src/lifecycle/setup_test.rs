//! Administrative probes stay available while typed setup holds startup closed.

use crate::{App, AppConfig, lifecycle::launch};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
};

#[tokio::test]
async fn probes_remain_available_during_setup_without_opening_readiness() {
    let config = AppConfig {
        bind: "127.0.0.1:0".parse().unwrap(),
        admin_bind: Some("127.0.0.1:0".parse().unwrap()),
        ..AppConfig::default()
    };
    let (began, beginning) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let app = App::new("setup-probes")
        .config(config)
        .setup(|_| async move {
            let _ = began.send(());
            released.await?;
            Ok(())
        });
    let (running, mut ready) = launch(app.registration, app.router).unwrap();
    beginning.await.unwrap();
    assert!(matches!(
        ready.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    let address = running.handle().admin_addr().unwrap();
    for (path, status) in [("/live", 200), ("/ready", 503)] {
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket
            .write_all(
                format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = String::new();
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            socket.read_to_string(&mut response),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            response.starts_with(&format!("HTTP/1.1 {status}")),
            "{response}"
        );
    }
    let _ = release.send(());
    ready.await.unwrap();
    assert!(running.handle().is_ready());
    running.handle().shutdown();
    running.wait().await.unwrap();
}
