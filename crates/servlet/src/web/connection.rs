//! Owned connection driving with deadlines independent of socket progress.

use super::{
    HttpState,
    exchange::TransferDeadline,
    transport::{TransferBody, TransferState, Transport},
};
use crate::task;
use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use std::{io, sync::Arc};
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    sync::watch,
    time::{Instant, sleep_until, timeout_at},
};

pub(crate) async fn serve(
    stream: TcpStream,
    peer: std::net::SocketAddr,
    state: Arc<HttpState>,
) -> task::Result {
    drive(stream, peer, state).await
}

async fn drive<T>(stream: T, peer: std::net::SocketAddr, state: Arc<HttpState>) -> task::Result
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let shared = state.shared.clone();
    let header_timeout = state.header_timeout;
    let idle = state.idle;
    let outcome = crate::telemetry::OutcomeSlot::default();
    let current_outcome = outcome.clone();
    let transport_outcome = outcome.clone();
    let (transfer, mut deadlines) = watch::channel(TransferState::default());
    let transport = Transport::new(stream, idle, transport_outcome, transfer.clone());
    let service = service_fn(move |mut request: hyper::Request<hyper::body::Incoming>| {
        request
            .extensions_mut()
            .insert(axum::extract::ConnectInfo(peer));
        let state = state.clone();
        let transfer = transfer.clone();
        let outcome = outcome.clone();
        async move {
            *outcome.lock().unwrap_or_else(|e| e.into_inner()) = None;
            let response = state
                .exchange(request, &outcome)
                .await
                .unwrap_or_else(|never| match never {});
            let limits = response
                .extensions()
                .get::<TransferDeadline>()
                .copied()
                .unwrap_or_else(|| TransferDeadline(Instant::now() + idle, idle));
            let deadline = limits.0;
            // Hyper can run the next handler while writing the previous
            // response. Wait here before giving Hyper another response to
            // encode so each flush covers at most one final response.
            if transfer.borrow().is_buffered() {
                let mut previous = transfer.subscribe();
                let flushed = previous.wait_for(|state| !state.is_buffered());
                if timeout_at(deadline, flushed).await.is_err() || Instant::now() >= deadline {
                    crate::telemetry::mark_current(&outcome, crate::telemetry::Outcome::TimedOut);
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "response deadline exceeded while waiting for the previous flush",
                    ));
                }
            }
            Ok(response.map(|body| TransferBody::new(body, limits, transfer)))
        }
    });
    let mut builder = http1::Builder::new();
    builder
        .timer(TokioTimer::new())
        .pipeline_flush(false)
        .header_read_timeout(header_timeout)
        .max_headers(64)
        .max_buf_size(16 * 1024);
    let mut connection = Box::pin(builder.serve_connection(TokioIo::new(transport), service));
    let mut draining = false;
    loop {
        let deadline = deadlines.borrow_and_update().deadline();
        tokio::select! {
            result = &mut connection => {
                if result.is_err() { shared.metrics.transport_failure(); }
                break;
            }
            () = shared.shutdown.cancelled(), if !draining => {
                draining = true;
                connection.as_mut().graceful_shutdown();
            }
            _ = deadlines.changed() => {}
            () = transfer_timeout(deadline) => {
                // Polling Hyper may have flushed the response or started another
                // one since the snapshot. Recheck the deadline before closing.
                let current = *deadlines.borrow();
                if expired(current.deadline()).is_some() {
                    if !current.is_buffered() {
                        crate::telemetry::mark_current(&current_outcome, crate::telemetry::Outcome::TimedOut);
                    }
                    shared.metrics.transport_failure();
                    break;
                }
            }
        }
    }
    Ok(())
}
async fn transfer_timeout(deadline: Option<Instant>) {
    match deadline {
        Some(deadline) => sleep_until(deadline).await,
        None => std::future::pending().await,
    }
}

fn expired(deadline: Option<Instant>) -> Option<Instant> {
    deadline.filter(|current| *current <= Instant::now())
}

#[cfg(test)]
#[path = "connection_test.rs"]
mod connection_test;

#[cfg(test)]
#[path = "connection_backpressure_test.rs"]
mod connection_backpressure_test;
