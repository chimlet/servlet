//! Admission and close share one gate; every exposed body owns a tracked lease.
use super::{ClientConfig, ClientError};
use std::sync::{Arc, Mutex};
use tokio::{
    sync::{Notify, OwnedSemaphorePermit, Semaphore, TryAcquireError},
    time::{Instant, timeout_at},
};
use tokio_util::sync::CancellationToken;

struct State {
    transport: Option<reqwest::Client>,
    active: usize,
}
pub(super) struct Inner {
    pub config: ClientConfig,
    pub name: Arc<str>,
    pub metrics: super::metrics::Measurements,
    pub closed: CancellationToken,
    capacity: Arc<Semaphore>,
    waiters: Arc<Semaphore>,
    state: Mutex<State>,
    idle: Notify,
}
pub(super) struct Lease {
    pub inner: Arc<Inner>,
    permit: Option<OwnedSemaphorePermit>,
}
impl Inner {
    pub(super) fn new(
        config: ClientConfig,
        transport: reqwest::Client,
        name: Arc<str>,
        metrics: super::metrics::Measurements,
    ) -> Arc<Self> {
        Arc::new(Self {
            capacity: Arc::new(Semaphore::new(config.limits.max_in_flight)),
            waiters: Arc::new(Semaphore::new(config.limits.max_waiters)),
            config,
            name,
            metrics,
            closed: CancellationToken::new(),
            state: Mutex::new(State {
                transport: Some(transport),
                active: 0,
            }),
            idle: Notify::new(),
        })
    }
    pub(super) fn raw(&self) -> Result<reqwest::Client, ClientError> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .transport
            .clone()
            .ok_or(ClientError::Closed)
    }
    pub(super) async fn acquire(
        self: &Arc<Self>,
        deadline: Instant,
    ) -> Result<(Lease, reqwest::Client), ClientError> {
        if self.closed.is_cancelled() {
            return Err(ClientError::Closed);
        }
        if Instant::now() >= deadline {
            return Err(ClientError::Deadline);
        }
        let permit = match self.capacity.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(TryAcquireError::Closed) => return Err(ClientError::Closed),
            Err(TryAcquireError::NoPermits) => {
                let _waiter =
                    self.waiters
                        .clone()
                        .try_acquire_owned()
                        .map_err(|error| match error {
                            TryAcquireError::Closed => ClientError::Closed,
                            TryAcquireError::NoPermits => ClientError::Capacity,
                        })?;
                let cutoff = deadline.min(Instant::now() + self.config.limits.capacity_timeout);
                let expired = if cutoff == deadline {
                    ClientError::Deadline
                } else {
                    ClientError::CapacityTimeout
                };
                tokio::select! {
                    biased;
                    () = self.closed.cancelled() => return Err(ClientError::Closed),
                    result = timeout_at(cutoff, self.capacity.clone().acquire_owned()) => {
                        let permit = result.map_err(|_| expired)?.map_err(|_| ClientError::Closed)?;
                        if Instant::now() >= cutoff { return Err(expired); }
                        permit
                    }
                }
            }
        };
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let transport = state.transport.clone().ok_or(ClientError::Closed)?;
        if Instant::now() >= deadline {
            return Err(ClientError::Deadline);
        }
        state.active += 1;
        Ok((
            Lease {
                inner: self.clone(),
                permit: Some(permit),
            },
            transport,
        ))
    }
    pub(super) async fn close(&self) {
        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.transport.take();
            self.closed.cancel();
            self.capacity.close();
            self.waiters.close();
        }
        loop {
            let mut notified = Box::pin(self.idle.notified());
            notified.as_mut().enable();
            if self.state.lock().unwrap_or_else(|e| e.into_inner()).active == 0 {
                return;
            }
            notified.await;
        }
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        self.permit.take();
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        state.active -= 1;
        if state.active == 0 {
            self.inner.idle.notify_waiters();
        }
    }
}

#[cfg(test)]
#[path = "state_test.rs"]
mod state_test;
