//! A plaintext lab relay can stop forwarding replies after the actual LISTEN write.

use servlet::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
};
use std::{
    io,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

pub(super) async fn relay(
    client: TcpStream,
    database: SocketAddr,
    parked: Arc<AtomicBool>,
    mut on_listen: Option<oneshot::Sender<()>>,
    on_close: oneshot::Sender<()>,
) -> io::Result<()> {
    let (mut client_read, mut client_write) = client.into_split();
    let upstream = TcpStream::connect(database).await?;
    let (mut server_read, mut server_write) = upstream.into_split();
    let requests = async {
        forward_message(&mut client_read, &mut server_write, None, None).await?;
        loop {
            let mut tag = [0_u8];
            if client_read.read(&mut tag).await? == 0 {
                let _ = on_close.send(());
                return Ok::<_, io::Error>(());
            }
            let listen = forward_message(
                &mut client_read,
                &mut server_write,
                Some(tag[0]),
                on_listen.as_ref().map(|_| parked.as_ref()),
            )
            .await?;
            if listen && let Some(sent) = on_listen.take() {
                let _ = sent.send(());
            }
        }
    };
    let replies = async {
        let mut bytes = [0_u8; 4096];
        loop {
            let count = server_read.read(&mut bytes).await?;
            if count == 0 {
                return Ok::<_, io::Error>(());
            }
            if !parked.load(Ordering::Acquire) {
                client_write.write_all(&bytes[..count]).await?;
            }
        }
    };
    servlet::ecosystem::tokio::try_join!(requests, replies)?;
    Ok(())
}

async fn forward_message(
    client: &mut (impl AsyncRead + Unpin),
    server: &mut (impl AsyncWrite + Unpin),
    tag: Option<u8>,
    park_on_listen: Option<&AtomicBool>,
) -> io::Result<bool> {
    let length = client.read_u32().await?;
    if !(4..=8192).contains(&length) {
        return Err(io::Error::other("unexpected fixture message length"));
    }
    let mut body = vec![0; (length - 4) as usize];
    client.read_exact(&mut body).await?;
    let listen = tag == Some(b'Q') && body.starts_with(b"LISTEN ");
    if listen && let Some(parked) = park_on_listen {
        parked.store(true, Ordering::Release);
    }
    if let Some(tag) = tag {
        server.write_u8(tag).await?;
    }
    server.write_u32(length).await?;
    server.write_all(&body).await?;
    Ok(listen)
}
