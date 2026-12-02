//! Executable consumer with only Servlet as a direct dependency.

use servlet::{
    App, AppConfig, Result,
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};

#[servlet::main]
async fn main() -> Result<()> {
    let mut config = AppConfig::default();
    config.bind.set_port(0);
    let running = App::new("single-dependency")
        .config(config)
        .get("/", || async { servlet::web::Json("single dependency") })
        .start()
        .await?;
    let mut stream = TcpStream::connect(running.local_addr().unwrap()).await?;
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await?;
    let mut response = String::new();
    stream.read_to_string(&mut response).await?;
    assert!(response.ends_with("\"single dependency\""));
    servlet::info!("single dependency consumer passed");
    running.handle().shutdown();
    running.wait().await
}
