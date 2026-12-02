//! Repeated start/stop in one process catches retained runtime ownership.
use servlet::{
    App, AppConfig, Result,
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

pub(crate) async fn run() -> Result<()> {
    let cleanups = Arc::new(AtomicUsize::new(0));
    let mut baseline = None;
    for cycle in 0..24 {
        let mut config = AppConfig::default();
        config.bind.set_port(0);
        let cleaned = cleanups.clone();
        let running = App::new("cycles")
            .config(config)
            .get("/", || async { "hello" })
            .worker("required", |ctx| async move {
                ctx.ready();
                ctx.shutdown().cancelled().await;
                Ok(())
            })
            .cleanup("once", move || async move {
                cleaned.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
            .start()
            .await?;
        let mut stream = TcpStream::connect(running.local_addr().unwrap()).await?;
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await?;
        let mut response = String::new();
        stream.read_to_string(&mut response).await?;
        assert!(response.ends_with("hello"));
        drop(stream);
        running.handle().shutdown();
        running.wait().await?;
        let descriptors = std::fs::read_dir("/proc/self/fd")
            .ok()
            .map(|entries| entries.count());
        if cycle == 3 {
            baseline = descriptors;
        }
        if let (Some(baseline), Some(current)) = (baseline, descriptors) {
            assert!(current <= baseline + 2);
        }
        assert_eq!(cleanups.load(Ordering::SeqCst), cycle + 1);
    }
    println!("CYCLES=24");
    Ok(())
}
