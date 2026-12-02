//! A process-scoped log subscriber with bounded, nonblocking output.

use std::{
    io::{self, Write},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{self, SyncSender},
    },
    time::Duration,
};
use tracing_subscriber::fmt::MakeWriter;

static PROCESS_DROPPED: std::sync::OnceLock<Arc<AtomicU64>> = std::sync::OnceLock::new();

/// Dropped events in the process-global Servlet log sink, or zero if not installed.
pub fn dropped_log_events() -> u64 {
    PROCESS_DROPPED
        .get()
        .map_or(0, |counter| counter.load(Ordering::Relaxed))
}

const MAX_EVENT_BYTES: usize = 8192;
const QUEUE_EVENTS: usize = 1024;

#[derive(Clone)]
pub(super) struct Sink {
    sender: SyncSender<Vec<u8>>,
    dropped: Arc<AtomicU64>,
    closed: Arc<AtomicBool>,
}
pub(super) struct Event {
    sink: Sink,
    bytes: Vec<u8>,
    oversized: bool,
}
impl Write for Event {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.bytes.len().saturating_add(bytes.len()) <= MAX_EVENT_BYTES && !self.oversized {
            self.bytes.extend_from_slice(bytes);
        } else {
            self.oversized = true;
            self.bytes.clear();
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
impl Drop for Event {
    fn drop(&mut self) {
        if self.sink.closed.load(Ordering::Acquire)
            || self.oversized
            || self
                .sink
                .sender
                .try_send(std::mem::take(&mut self.bytes))
                .is_err()
        {
            self.sink.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
}
impl<'a> MakeWriter<'a> for Sink {
    type Writer = Event;
    fn make_writer(&'a self) -> Self::Writer {
        Event {
            sink: self.clone(),
            bytes: Vec::new(),
            oversized: false,
        }
    }
}

/// Owns process logging and any explicitly registered trace pipeline.
/// Drop first applies the configured trace allowance, then waits at most 250 ms for logs.
/// A blocked stderr writer is detached; logging never blocks request processing.
pub struct LogGuard {
    #[cfg(feature = "otel")]
    pub(super) traces: Option<super::otel::TraceGuard>,
    stop: Arc<AtomicBool>,
    done: mpsc::Receiver<()>,
    sink: Sink,
}
impl LogGuard {
    /// Events lost to queue saturation, oversized events, or output failures.
    pub fn dropped_events(&self) -> u64 {
        self.sink.dropped.load(Ordering::Relaxed)
    }
}
impl Drop for LogGuard {
    fn drop(&mut self) {
        #[cfg(feature = "otel")]
        drop(self.traces.take());
        self.stop.store(true, Ordering::Release);
        let _ = self.sink.sender.try_send(Vec::new());
        let _ = self.done.recv_timeout(Duration::from_millis(250));
    }
}

/// Explicitly install process-global structured logging at INFO and above.
/// Returns an error if a subscriber is already installed. Embedded applications
/// should use the host's subscriber instead. No environment values are logged.
pub fn init_logging() -> Result<LogGuard, Box<dyn std::error::Error + Send + Sync>> {
    Ok(super::subscriber::install(
        super::TelemetryConfig::default(),
    )?)
}

pub(super) fn record_process_counter(guard: &LogGuard) {
    let _ = PROCESS_DROPPED.set(guard.sink.dropped.clone());
}

pub(super) fn start_sink() -> crate::Result<(Sink, LogGuard)> {
    let (sender, receiver) = mpsc::sync_channel(QUEUE_EVENTS);
    let (finished, done) = mpsc::channel();
    let stop = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicU64::new(0));
    let sink = Sink {
        sender,
        dropped: dropped.clone(),
        closed: stop.clone(),
    };
    let shutdown = stop.clone();
    std::thread::Builder::new()
        .name("servlet-logs".into())
        .spawn(move || {
            loop {
                match receiver.recv_timeout(Duration::from_millis(50)) {
                    Ok(bytes) => {
                        if io::stderr().write_all(&bytes).is_err() {
                            dropped.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                }
                if shutdown.load(Ordering::Acquire)
                    && receiver.try_iter().all(|bytes| {
                        if io::stderr().write_all(&bytes).is_err() {
                            dropped.fetch_add(1, Ordering::Relaxed);
                        }
                        true
                    })
                {
                    break;
                }
            }
            let _ = finished.send(());
        })
        .map_err(|error| crate::Error::Io("start log writer", error))?;
    let guard = LogGuard {
        #[cfg(feature = "otel")]
        traces: None,
        stop,
        done,
        sink: sink.clone(),
    };
    Ok((sink, guard))
}

#[cfg(test)]
#[path = "logging_test.rs"]
mod logging_test;
