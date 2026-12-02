//! App settings, span lookup, and loopback requests for client tracing tests.
use servlet::ecosystem::opentelemetry_sdk::trace::SpanData;
pub(crate) fn config() -> servlet::AppConfig {
    let mut config = servlet::AppConfig::default();
    config.bind = "127.0.0.1:0".parse().unwrap();
    config
}
pub(crate) fn attribute(span: &SpanData, name: &str) -> Option<String> {
    span.attributes
        .iter()
        .find(|kv| kv.key.as_str() == name)
        .map(|kv| kv.value.to_string())
}
pub(crate) async fn request(address: std::net::SocketAddr, path: &str, parent: &str) {
    use servlet::io::{AsyncReadExt, AsyncWriteExt};
    servlet::time::timeout(std::time::Duration::from_secs(4), async {
        let mut socket = servlet::net::TcpStream::connect(address).await.unwrap();
        socket.write_all(format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\ntraceparent: {parent}\r\ntracestate: vendor=one\r\nbaggage: private-baggage=secret\r\n\r\n").as_bytes()).await.unwrap();
        let mut response = String::new(); socket.read_to_string(&mut response).await.unwrap();
        assert!(response.starts_with("HTTP/1.1 200"));
    }).await.unwrap();
}
