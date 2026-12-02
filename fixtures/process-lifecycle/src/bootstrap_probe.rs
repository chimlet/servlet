//! Isolated-process proof of subscriber ownership, log formats, and filtering.

use servlet::{
    process::Bootstrap,
    telemetry::{LogFormat, TelemetryConfig},
};

pub(super) fn configure() -> servlet::Result<Bootstrap> {
    let mode = std::env::args().nth(1).unwrap_or_default();
    if mode == "telemetry-conflict" || mode == "telemetry-host" {
        servlet::ecosystem::tracing::subscriber::set_global_default(
            servlet::ecosystem::tracing::subscriber::NoSubscriber::default(),
        )
        .unwrap();
    }
    if mode == "telemetry-host" {
        return Ok(Bootstrap::new().host_telemetry());
    }
    let filter = match mode.as_str() {
        "telemetry-filter" | "telemetry-human" | "telemetry-human-ansi" | "telemetry-panic" => {
            "off,orders=debug,orders::private=off,orders::diagnostic=info"
        }
        "telemetry-invalid" => "orders=known-secret",
        _ => "info",
    };
    let telemetry = TelemetryConfig::default().with_log_filter(filter)?;
    let telemetry = match mode.as_str() {
        "telemetry-human" => telemetry.with_log_format(LogFormat::Human { ansi: false }),
        "telemetry-human-ansi" => telemetry.with_log_format(LogFormat::Human { ansi: true }),
        _ => telemetry,
    };
    Ok(Bootstrap::new().telemetry(telemetry))
}

pub(super) async fn run() -> servlet::Result<()> {
    use servlet::Instrument;
    println!("BOOTSTRAP_RAN");
    if std::env::args().nth(1).as_deref() == Some("telemetry-instrument") {
        return operation(Secret, 7).await;
    }
    async {
        servlet::debug!(target: "orders::db", attempt = 2, "debug operation");
        servlet::debug!(target: "orders::diagnostic", "suppressed verbose operation");
        servlet::info!(target: "orders::private", "suppressed private operation");
        servlet::info!(target: "other", "suppressed unrelated operation");
    }
    .instrument(servlet::info_span!(target: "orders", "business_operation", order_count = 1))
    .await;
    if std::env::args().nth(1).as_deref() == Some("telemetry-panic") {
        panic!("telemetry flush after panic");
    }
    Ok(())
}

struct Secret;

#[servlet::instrument(name = "orders.create", fields(count = count))]
async fn operation(_secret: Secret, count: u32) -> servlet::Result<()> {
    servlet::ecosystem::tokio::task::yield_now().await;
    servlet::info!("instrumented operation");
    assert_eq!(count, 7);
    Ok(())
}
