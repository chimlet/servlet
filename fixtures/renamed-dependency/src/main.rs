//! Renaming the Servlet dependency also resolves the entry macro and state types.

use pudding::{
    App, AppConfig, Result,
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    web::{Path, State},
};

#[pudding::main]
async fn main() -> Result<()> {
    let mut config = AppConfig::default();
    config.bind.set_port(0);
    let running = App::new("renamed-dependency")
        .config(config)
        .get("/hello/{name}", hello)
        .state("Hello".to_owned())
        .start()
        .await?;
    let mut stream = TcpStream::connect(running.local_addr().unwrap()).await?;
    stream
        .write_all(b"GET /hello/Servlet HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await?;
    let mut response = String::new();
    stream.read_to_string(&mut response).await?;
    assert!(response.ends_with("\"Hello, Servlet!\""));
    pudding::info!("renamed consumer passed");
    running.handle().shutdown();
    running.wait().await
}

async fn hello(
    State(greeting): State<String>,
    Path(name): Path<String>,
) -> pudding::web::Json<String> {
    pudding::web::Json(format!("{greeting}, {name}!"))
}
