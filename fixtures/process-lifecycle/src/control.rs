//! Parent-controlled request gate; bound by the child and explicitly joined.
use servlet::{
    ecosystem::tokio,
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::Notify,
};
use std::sync::Arc;

pub(crate) struct Control {
    pub release: Arc<Notify>,
    task: tokio::task::JoinHandle<()>,
}
impl Control {
    pub(crate) async fn start() -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        println!("CONTROL_ADDR={}", listener.local_addr()?);
        let release = Arc::new(Notify::new());
        let gate = release.clone();
        let task = tokio::spawn(async move {
            loop {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut command = [0; 1];
                if stream.read_exact(&mut command).await.is_ok() && command[0] == b'R' {
                    gate.notify_one();
                    let _ = stream.write_all(b"OK").await;
                }
            }
        });
        Ok(Self { release, task })
    }
    pub(crate) async fn stop(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}
