//! Socket write-idle enforcement even when Hyper stops polling a response body.

use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::{Instant, Sleep, sleep},
};

pub(super) struct Transport<T> {
    inner: T,
    outcome: crate::telemetry::OutcomeSlot,
    timeout: Duration,
    blocked: bool,
    timer: Pin<Box<Sleep>>,
}
impl<T> Transport<T> {
    pub(super) fn new(inner: T, timeout: Duration, outcome: crate::telemetry::OutcomeSlot) -> Self {
        Self {
            inner,
            outcome,
            timeout,
            blocked: false,
            timer: Box::pin(sleep(timeout)),
        }
    }
    fn record_error<R>(&self, result: &Poll<io::Result<R>>) {
        if let Poll::Ready(Err(error)) = result {
            if error.kind() == io::ErrorKind::TimedOut {
                crate::telemetry::mark_current(&self.outcome, crate::telemetry::Outcome::TimedOut);
            } else {
                crate::telemetry::fail_current(
                    &self.outcome,
                    crate::telemetry::ExchangeFailure::Transport,
                );
            }
        }
    }
    fn observe<R>(
        &mut self,
        cx: &mut Context<'_>,
        result: Poll<io::Result<R>>,
    ) -> Poll<io::Result<R>> {
        self.record_error(&result);
        if result.is_ready() {
            self.blocked = false;
            return result;
        }
        if !self.blocked {
            self.blocked = true;
            self.timer.as_mut().reset(Instant::now() + self.timeout);
        }
        if self.timer.as_mut().poll(cx).is_ready() {
            crate::telemetry::mark_current(&self.outcome, crate::telemetry::Outcome::TimedOut);
            Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "socket write idle timeout",
            )))
        } else {
            Poll::Pending
        }
    }
}
impl<T: AsyncRead + Unpin> AsyncRead for Transport<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.inner).poll_read(cx, buf);
        self.record_error(&result);
        result
    }
}
impl<T: AsyncWrite + Unpin> AsyncWrite for Transport<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.inner).poll_write(cx, buf);
        self.observe(cx, result)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.inner).poll_flush(cx);
        self.observe(cx, result)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.inner).poll_shutdown(cx);
        self.observe(cx, result)
    }
}

#[cfg(all(test, feature = "otel"))]
#[path = "transport_test.rs"]
mod transport_test;
