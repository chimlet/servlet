//! Register signal streams before startup so TERM can interrupt readiness waits.

use std::{future::Future, io, pin::Pin};

type Signal = Pin<Box<dyn Future<Output = io::Result<()>> + Send>>;

#[cfg(unix)]
pub(super) fn install() -> io::Result<Signal> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    Ok(Box::pin(async move {
        let received = tokio::select! {
            result = terminate.recv() => result,
            result = interrupt.recv() => result,
        };
        received.ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "signal stream closed"))
    }))
}

#[cfg(not(unix))]
pub(super) fn install() -> io::Result<Signal> {
    Ok(Box::pin(tokio::signal::ctrl_c()))
}
