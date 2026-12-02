//! Compile-and-run consumer proof for derives through the `pudding` facade.
//!
//! ```
//! use pudding::{App, AppConfig, web::Json, io::{AsyncReadExt, AsyncWriteExt}, net::TcpStream};
//! #[derive(pudding::serde::Serialize, pudding::serde::Deserialize)]
//! #[serde(crate = "pudding::serde")]
//! struct Message { text: String }
//! pudding::process::block_on(async {
//!     let mut config = AppConfig::default(); config.bind.set_port(0);
//!     let app = App::new("serde-consumer").config(config)
//!         .post("/", |Json(message): Json<Message>| async move { Json(message) }).start().await?;
//!     let mut stream = TcpStream::connect(app.local_addr().unwrap()).await?;
//!     stream.write_all(b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 16\r\nConnection: close\r\n\r\n{\"text\":\"hello\"}").await?;
//!     let mut response = String::new(); stream.read_to_string(&mut response).await?;
//!     assert!(response.starts_with("HTTP/1.1 200"));
//!     assert!(response.ends_with("{\"text\":\"hello\"}"));
//!     app.handle().shutdown(); app.wait().await
//! }).unwrap();
//! ```
