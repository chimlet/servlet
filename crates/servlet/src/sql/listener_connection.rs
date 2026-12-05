//! A PostgreSQL notification driver with directly owned transport.

use super::super::{PgConfig, PgError, PgTls};
use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};
use std::{
    collections::VecDeque,
    fmt,
    future::poll_fn,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio_postgres::{
    AsyncMessage, Client, Config, Connection, Notification, Socket, config::SslMode,
    tls::MakeTlsConnect,
};
use tokio_postgres_rustls::MakeRustlsConnect;

type Driver = Connection<Socket, <MakeRustlsConnect as MakeTlsConnect<Socket>>::Stream>;
const MAX_SUBSCRIPTION_NOTIFICATIONS: usize = 32;

/// An asynchronous notification from the current PostgreSQL subscription.
#[derive(Clone)]
pub struct PgNotification(Notification);

impl PgNotification {
    /// Process ID of the notifying PostgreSQL backend.
    pub fn process_id(&self) -> u32 {
        self.0.process_id().cast_unsigned()
    }

    /// The channel to which the backend sent the notification.
    pub fn channel(&self) -> &str {
        self.0.channel()
    }

    /// Payload supplied by the notifying backend.
    pub fn payload(&self) -> &str {
        self.0.payload()
    }
}

impl fmt::Debug for PgNotification {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PgNotification")
            .finish_non_exhaustive()
    }
}

pub(super) struct Connector {
    config: Config,
    tls: Option<MakeRustlsConnect>,
}

impl Connector {
    pub(super) fn new(config: PgConfig) -> Result<Self, PgError> {
        PgConfig::check_ambient_policy()?;
        let endpoint = &config.endpoint;
        let session = config
            .session
            .settings()
            .map(|(setting, value)| format!("-c {setting}={value}"))
            .join(" ");
        let mut native = Config::new();
        native
            .host(&endpoint.host)
            .port(endpoint.port)
            .user(&endpoint.username)
            .password(&endpoint.password)
            .dbname(&endpoint.database)
            .application_name(&config.application_name)
            .options(session)
            .ssl_mode(match config.tls {
                PgTls::PlaintextLoopback => SslMode::Disable,
                _ => SslMode::Require,
            });
        Ok(Self {
            config: native,
            tls: tls_connector(&config.tls),
        })
    }

    pub(super) async fn subscribe(
        &self,
        command: &str,
        in_use: Arc<AtomicBool>,
    ) -> Option<Subscription> {
        let gauge = ConnectionGauge::new(in_use);
        let (client, mut driver) = self.config.connect(self.tls.clone()?).await.ok()?;
        let queued = establish(&client, &mut driver, command).await?;
        Some(Subscription {
            driver,
            _client: client,
            queued,
            _gauge: gauge,
        })
    }
}

pub(super) struct Subscription {
    driver: Driver,
    // Keep the request channel open while polling the physical connection.
    _client: Client,
    queued: VecDeque<PgNotification>,
    _gauge: ConnectionGauge,
}

impl Subscription {
    pub(super) async fn next(&mut self) -> Option<PgNotification> {
        if let Some(notification) = self.queued.pop_front() {
            return Some(notification);
        }
        receive(&mut self.driver).await.map(PgNotification)
    }
}

async fn establish(
    client: &Client,
    driver: &mut Driver,
    command: &str,
) -> Option<VecDeque<PgNotification>> {
    let listen = client.batch_execute(command);
    tokio::pin!(listen);
    let mut pending = VecDeque::new();
    loop {
        tokio::select! {
            biased;
            result = &mut listen => return result.ok().map(|()| pending),
            notification = receive(driver) => {
                if pending.len() == MAX_SUBSCRIPTION_NOTIFICATIONS {
                    return None;
                }
                pending.push_back(PgNotification(notification?));
            }
        }
    }
}

async fn receive(driver: &mut Driver) -> Option<Notification> {
    while let Some(Ok(message)) = poll_fn(|cx| driver.poll_message(cx)).await {
        if let AsyncMessage::Notification(notification) = message {
            return Some(notification);
        }
    }
    None
}

struct ConnectionGauge(Arc<AtomicBool>);

impl ConnectionGauge {
    fn new(in_use: Arc<AtomicBool>) -> Self {
        in_use.store(true, Ordering::Relaxed);
        Self(in_use)
    }
}

impl Drop for ConnectionGauge {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

fn tls_connector(policy: &PgTls) -> Option<MakeRustlsConnect> {
    let mut roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let PgTls::VerifyFullWithRoot(pem) = policy {
        for certificate in CertificateDer::pem_slice_iter(pem) {
            roots.add(certificate.ok()?).ok()?;
        }
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .ok()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Some(MakeRustlsConnect::new(config))
}
