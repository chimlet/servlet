//! A live socket with stalled PostgreSQL replies must not strand pool capacity.
use super::support::{start, stop};
use servlet::{
    ecosystem::tokio,
    health::CheckPolicy,
    io::{self, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sql::{PgConfig, PgLimits, PgReadiness, PgTls, query_scalar},
    time::{sleep, timeout},
};
use std::{
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::task::JoinSet;

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn stalled_readiness_replies_release_pool_capacity() {
    let mut url = url::Url::parse(&std::env::var("SERVLET_TEST_PG_URL").unwrap()).unwrap();
    let upstream = SocketAddr::new(
        url.host_str().unwrap().parse().unwrap(),
        url.port().unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    url.set_port(Some(listener.local_addr().unwrap().port()))
        .unwrap();

    let armed = Arc::new(AtomicBool::new(false));
    let accepted = Arc::new(AtomicUsize::new(0));
    let mut proxy = JoinSet::new();
    proxy.spawn(serve(listener, upstream, armed.clone(), accepted.clone()));
    let config = PgConfig::new(url.as_str(), "readiness-stall")
        .unwrap()
        .with_tls(PgTls::PlaintextLoopback)
        .unwrap()
        .with_limits(PgLimits {
            max_connections: 1,
            min_connections: 0,
            ..PgLimits::default()
        })
        .unwrap()
        .with_readiness(PgReadiness::Required(CheckPolicy {
            interval: Duration::from_millis(100),
            timeout: Duration::from_millis(500),
        }))
        .unwrap();

    let (running, pool) = start(config).await;
    let handle = running.handle();
    assert!(handle.is_ready());
    let original_pid: i32 = query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(accepted.load(Ordering::Relaxed), 1);

    armed.store(true, Ordering::Relaxed);
    timeout(Duration::from_secs(5), async {
        while handle.is_ready() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the stalled probe should withdraw readiness");
    timeout(Duration::from_secs(5), async {
        while !handle.is_ready() {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the pool should replace the interrupted connection and recover readiness");

    let replacement_pid: i32 = query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_ne!(replacement_pid, original_pid);
    stop(running, pool).await;
}

async fn serve(
    listener: TcpListener,
    upstream: SocketAddr,
    armed: Arc<AtomicBool>,
    accepted: Arc<AtomicUsize>,
) {
    let mut tunnels = JoinSet::new();
    loop {
        tokio::select! {
            result = listener.accept() => {
                let (mut client, _) = result.unwrap();
                let first = accepted.fetch_add(1, Ordering::Relaxed) == 0;
                let armed = armed.clone();
                tunnels.spawn(async move {
                    let mut server = TcpStream::connect(upstream).await?;
                    client.set_nodelay(true)?;
                    server.set_nodelay(true)?;
                    if first {
                        stall_first_connection(client, server, armed).await
                    } else {
                        io::copy_bidirectional(&mut client, &mut server).await?;
                        Ok(())
                    }
                });
            }
            _ = tunnels.join_next(), if !tunnels.is_empty() => {}
        }
    }
}

async fn stall_first_connection(
    mut client: TcpStream,
    mut server: TcpStream,
    armed: Arc<AtomicBool>,
) -> io::Result<()> {
    let (mut client_read, mut client_write) = client.split();
    let (mut server_read, mut server_write) = server.split();
    let stalled = AtomicBool::new(false);
    let requests = async {
        // The startup packet has only a length prefix. Later messages also have a type byte.
        forward_packet(&mut client_read, &mut server_write).await?;
        loop {
            let kind = client_read.read_u8().await?;
            // SQLx first sends Sync to check out an idle connection. Let that ping
            // finish, then withhold replies to the query (Bind, Parse, or simple Query).
            if matches!(kind, b'B' | b'P' | b'Q') && armed.load(Ordering::Relaxed) {
                stalled.store(true, Ordering::Relaxed);
            }
            server_write.write_u8(kind).await?;
            forward_packet(&mut client_read, &mut server_write).await?;
        }
    };
    let replies = async {
        let mut bytes = [0; 8192];
        loop {
            let count = server_read.read(&mut bytes).await?;
            if count == 0 {
                return Ok(());
            }
            // Keep the TCP connection open while discarding replies.
            if !stalled.load(Ordering::Relaxed) {
                client_write.write_all(&bytes[..count]).await?;
            }
        }
    };
    tokio::select! {
        result = requests => result,
        result = replies => result,
    }
}

async fn forward_packet(
    read: &mut (impl AsyncRead + Unpin),
    write: &mut (impl AsyncWrite + Unpin),
) -> io::Result<()> {
    let length = read.read_u32().await?;
    write.write_u32(length).await?;
    io::copy(&mut read.take(u64::from(length) - 4), write).await?;
    Ok(())
}
