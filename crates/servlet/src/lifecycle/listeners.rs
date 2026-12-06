//! Both listeners and their connection budgets remain coordinator-owned.
use super::{
    acceptor::{Accepted, Acceptor},
    driver::Driver,
};
use crate::{Error, Failure, FailureKind, Result, web};
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    sync::Arc,
};
use tokio::{net::TcpListener, time::timeout_at};

pub(super) struct Listeners {
    pub application: Option<Acceptor>,
    pub admin: Option<Acceptor>,
    application_first: bool,
    admin_http: Arc<web::HttpState>,
}
impl Driver {
    pub(super) async fn bind_listeners(&mut self) -> Result<Listeners> {
        let deadline = self.startup_deadline();
        let application = if self.registration.http {
            Some(
                timeout_at(deadline, TcpListener::bind(self.registration.config.bind))
                    .await
                    .map_err(|_| Error::Registration("listener startup timed out".into()))?
                    .map_err(|error| Error::Io("bind application listener", error))?,
            )
        } else {
            None
        };
        let admin = if let Some(address) = self.registration.config.admin_bind {
            Some(
                timeout_at(deadline, TcpListener::bind(address))
                    .await
                    .map_err(|_| Error::Registration("admin startup timed out".into()))?
                    .map_err(|error| Error::Io("bind admin listener", error))?,
            )
        } else {
            None
        };
        *self
            .shared
            .admin_address
            .lock()
            .unwrap_or_else(|error| error.into_inner()) = admin
            .as_ref()
            .and_then(|listener| listener.local_addr().ok());
        if let Some(listener) = &application {
            tracing::info!(listener = "application", address = %listener.local_addr()?, "listener bound");
        }
        if let Some(listener) = &admin {
            tracing::info!(listener = "admin", address = %listener.local_addr()?, "listener bound");
        }
        let admin_http = Arc::new(web::HttpState::administrative(
            crate::health::router(self.shared.clone(), &self.registration),
            self.shared.clone(),
        ));
        Ok(Listeners {
            application: application.map(Acceptor::new),
            admin: admin.map(Acceptor::new),
            application_first: true,
            admin_http,
        })
    }
    pub(super) fn accept_admin(
        &mut self,
        accepted: std::io::Result<Accepted>,
        listeners: &Listeners,
    ) -> std::result::Result<(), Failure> {
        match accepted {
            Ok((stream, peer)) if self.tasks.admins() < 16 => self.tasks.admin(
                self.shared.clone(),
                web::serve(stream, peer, listeners.admin_http.clone()),
            ),
            Ok(_) => {}
            Err(error) => {
                return Err(Failure {
                    component: "admin listener".into(),
                    kind: FailureKind::Error(error.to_string()),
                });
            }
        }
        Ok(())
    }
    pub(super) fn prepare_http(&mut self) -> std::result::Result<web::HttpState, Vec<Failure>> {
        let mut http = web::HttpState::new(
            self.router.clone(),
            self.shared.clone(),
            &self.registration.config,
        )
        .with_rejection_formatter(self.registration.rejection_formatter.clone())
        .with_streaming(std::mem::take(&mut self.registration.streaming));
        if self.registration.http
            && let Some(wrap) = self.registration.http_wrapper.take()
        {
            let result = catch_unwind(AssertUnwindSafe(|| {
                http.wrap_router(wrap)
                    .map_err(|error| FailureKind::Error(error.to_string()))
            }));
            let kind = match result {
                Ok(Ok(())) => return Ok(http),
                Ok(Err(kind)) => kind,
                Err(_) => FailureKind::Panicked,
            };
            return Err(vec![Failure {
                component: "http wrapper".into(),
                kind,
            }]);
        }
        Ok(http)
    }

    pub(super) async fn serve(
        &mut self,
        mut listeners: Listeners,
        http: web::HttpState,
    ) -> Vec<Failure> {
        let http = Arc::new(http);
        tracing::info!(application = %self.registration.name, "application ready");
        loop {
            tokio::select! {
                biased;
                failure = self.tasks.next(), if !self.tasks.is_empty() => { if let Some(failure) = failure { return vec![failure]; } }
                () = self.shared.shutdown.cancelled() => return Vec::new(),
                (admin, accepted) = listeners.next() => {
                    if admin {
                        if let Err(failure) = self.accept_admin(accepted, &listeners) { return vec![failure]; }
                    } else {
                        match accepted {
                            Ok((stream, peer)) if self.tasks.connections() < self.registration.config.max_connections => self.tasks.connection(self.shared.clone(), web::serve(stream, peer, http.clone())),
                            Ok(_) => {},
                            Err(error) => return vec![Failure { component: "http listener".into(), kind: FailureKind::Error(error.to_string()) }],
                        }
                    }
                }
            }
        }
    }
}
pub(super) async fn accept(listener: &mut Option<Acceptor>) -> std::io::Result<Accepted> {
    match listener {
        Some(listener) => listener.accept().await,
        None => std::future::pending().await,
    }
}

impl Listeners {
    async fn next(&mut self) -> (bool, std::io::Result<Accepted>) {
        let selected = if self.application_first {
            tokio::select! {
                biased;
                result = accept(&mut self.application) => (false, result),
                result = accept(&mut self.admin) => (true, result),
            }
        } else {
            tokio::select! {
                biased;
                result = accept(&mut self.admin) => (true, result),
                result = accept(&mut self.application) => (false, result),
            }
        };
        // The other listener gets first chance next time both are ready.
        self.application_first = selected.0;
        selected
    }
}

#[cfg(test)]
#[path = "listeners_test.rs"]
mod listeners_test;
