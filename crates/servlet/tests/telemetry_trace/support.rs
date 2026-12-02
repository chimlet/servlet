//! App settings, loopback requests, and response IDs for inbound tracing tests.
use servlet::{
    AppConfig,
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use std::{net::SocketAddr, time::Duration};

pub(crate) fn config() -> AppConfig {
    let mut config = AppConfig::default();
    config.bind = "127.0.0.1:0".parse().unwrap();
    config.startup_timeout = Duration::from_secs(2);
    config.shutdown_timeout = Duration::from_secs(1);
    config.cleanup_reserve = Duration::from_millis(500);
    config
}
pub(crate) async fn request(address: SocketAddr, path: &str, headers: &str) -> String {
    request_method(address, "GET", path, headers).await
}
pub(crate) async fn request_method(
    address: SocketAddr,
    method: &str,
    path: &str,
    headers: &str,
) -> String {
    servlet::time::timeout(Duration::from_secs(4), async {
        let mut socket = TcpStream::connect(address).await.unwrap();
        socket
            .write_all(
                format!(
                    "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n{headers}\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut response = String::new();
        socket.read_to_string(&mut response).await.unwrap();
        response
    })
    .await
    .unwrap()
}
pub(crate) fn response_id(response: &str) -> &str {
    response
        .lines()
        .find_map(|line| line.strip_prefix("x-request-id: "))
        .unwrap()
}
