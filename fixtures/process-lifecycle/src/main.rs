//! Real process fixture for TERM, interrupt, failure, and executor teardown.

mod bootstrap_probe;
mod control;
mod cycles;
use std::{sync::Arc, time::Duration};

use servlet::{
    App, AppConfig, Result,
    ecosystem::tokio,
    sync::{Notify, oneshot},
};

#[servlet::main(bootstrap = bootstrap_probe::configure()?)]
async fn main() -> Result<()> {
    let arguments: Vec<String> = std::env::args().collect();
    let mode = arguments.get(1).cloned().unwrap_or_else(|| "normal".into());
    if mode.starts_with("telemetry-") {
        return bootstrap_probe::run().await;
    }
    if mode == "cycles" {
        return cycles::run().await;
    }
    if mode == "logging" {
        for _ in 0..10000 {
            servlet::info!("bounded log pressure");
        }
        println!("DROPPED_LOGS={}", servlet::telemetry::dropped_log_events());
        return Ok(());
    }
    if mode == "blocking" || mode == "panic-blocking" {
        let (started, starting) = oneshot::channel();
        tokio::task::spawn_blocking(move || {
            let _ = started.send(());
            std::thread::sleep(Duration::from_secs(30));
        });
        starting.await.unwrap();
        if mode == "panic-blocking" {
            panic!("entry-point panic");
        }
        return Ok(());
    }
    let port = 0;
    if mode == "environment" {
        return App::new("environment-fixture")
            .configure(move |config| {
                config.bind.set_port(port);
                config.allow_remote_admin = true;
            })
            .get("/", || async {
                servlet::info!("loading account");
                "hello"
            })
            .cleanup("resource", || async {
                println!("CLEANED");
                Ok(())
            })
            .run()
            .await;
    }
    let mut config = AppConfig::default();
    config.bind.set_port(port);
    config.startup_timeout = Duration::from_secs(5);
    config.shutdown_timeout = Duration::from_secs(2);
    config.cleanup_reserve = Duration::from_millis(500);
    let fail = Arc::new(Notify::new());
    let trigger = fail.clone();
    let control = control::Control::start().await?;
    let release = control.release.clone();
    let result = App::new("process-fixture")
        .config(config)
        .get("/", || async {
            servlet::info!("loading account");
            "hello"
        })
        .get("/fail", move || {
            let trigger = trigger.clone();
            async move {
                trigger.notify_one();
                "triggered"
            }
        })
        .get("/slow", move || {
            let release = release.clone();
            async move {
                println!("REQUEST_STARTED");
                release.notified().await;
                "drained"
            }
        })
        .worker("required", move |ctx| async move {
            if mode != "never-ready" {
                ctx.ready();
            }
            println!("WORKER_STARTED");
            if mode == "worker-error" {
                fail.notified().await;
                return Err(std::io::Error::other("injected worker failure").into());
            }
            ctx.shutdown().cancelled().await;
            println!("ADMISSION_CLOSED");
            println!("WORKER_STOPPED");
            Ok(())
        })
        .cleanup("resource", || async {
            println!("CLEANED");
            Ok(())
        })
        .run()
        .await;
    control.stop().await;
    result
}
