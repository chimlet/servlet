//! Real TLS, identity, redaction, explicit ambient policy, and acquisition bounds.
use super::support::{config, settings, start, stop};
use servlet::{
    App,
    ecosystem::tokio,
    sql::{PgConfig, PgReadiness, PgTls, query_scalar},
    time::Instant,
};
use std::time::Duration;

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn tls_native_queries_and_saturation_are_bounded() {
    let (running, pool) = start(config(false)).await;
    assert!(
        query_scalar::<_, bool>("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()")
            .fetch_one(&pool)
            .await
            .unwrap()
    );
    assert_eq!(
        query_scalar::<_, String>("SHOW application_name")
            .fetch_one(&pool)
            .await
            .unwrap(),
        "servlet-pg-test"
    );
    let first = pool.acquire().await.unwrap();
    let second = pool.acquire().await.unwrap();
    let began = Instant::now();
    assert!(matches!(
        pool.acquire().await,
        Err(servlet::sql::Error::PoolTimedOut)
    ));
    assert!(began.elapsed() >= Duration::from_millis(900));
    assert!(began.elapsed() < Duration::from_secs(2));
    assert_eq!(pool.size(), 2);
    drop((first, second));
    assert_eq!(
        query_scalar::<_, i32>("SELECT 7")
            .fetch_one(&pool)
            .await
            .unwrap(),
        7
    );
    stop(running, pool).await;
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn wrong_tls_root_and_invalid_credentials_fail_without_echoing_secrets() {
    let wrong_root = std::fs::read(std::env::var("SERVLET_TEST_PG_WRONG_ROOT").unwrap()).unwrap();
    let wrong = config(false)
        .with_tls(PgTls::VerifyFullWithRoot(wrong_root))
        .unwrap();
    let url = std::env::var("SERVLET_TEST_PG_URL").unwrap();
    let mut invalid = url::Url::parse(&url).unwrap();
    invalid
        .set_password(Some("secret-for-error-redaction"))
        .unwrap();
    let invalid = PgConfig::new(invalid.as_str(), "test")
        .unwrap()
        .with_tls(PgTls::PlaintextLoopback)
        .unwrap();
    for config in [wrong, invalid] {
        let error = App::new("invalid-db")
            .config(settings())
            .setup(move |mut ctx| async move {
                ctx.postgres("database", config).await?;
                Ok(())
            })
            .start()
            .await
            .err()
            .unwrap();
        let message = format!("{error:?} {error}");
        assert!(
            message.contains("PostgreSQL initialization failed"),
            "{message}"
        );
        assert!(!message.contains("secret-for-error-redaction"));
        assert!(!message.contains(&url));
    }
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
async fn explicit_loopback_plaintext_and_noncritical_pool_work() {
    let config = config(false)
        .with_tls(PgTls::PlaintextLoopback)
        .unwrap()
        .with_readiness(PgReadiness::NotRequired)
        .unwrap();
    let (running, pool) = start(config).await;
    assert!(
        !query_scalar::<_, bool>("SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()")
            .fetch_one(&pool)
            .await
            .unwrap()
    );
    pool.close().await;
    assert!(running.handle().is_ready());
    stop(running, pool).await;
}

#[test]
#[ignore = "requires isolated PostgreSQL; python3 -B scripts/postgres_test.py"]
fn ambient_pg_configuration_is_rejected_before_connection() {
    if std::env::var_os("SERVLET_PG_ENV_PROBE").is_some() {
        let config = config(false);
        let error = servlet::process::Bootstrap::new()
            .host_telemetry()
            .block_on(async {
                let error = App::new("ambient-db")
                    .config(settings())
                    .setup(move |mut ctx| async move {
                        ctx.postgres("database", config).await?;
                        Ok(())
                    })
                    .start()
                    .await
                    .err()
                    .unwrap();
                Ok::<_, servlet::Error>(error)
            })
            .unwrap();
        assert!(format!("{error}").contains("ambient PG settings"));
        assert!(!format!("{error:?}").contains("ambient-secret"));
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "policy::ambient_pg_configuration_is_rejected_before_connection",
            "--ignored",
        ])
        .env("SERVLET_PG_ENV_PROBE", "1")
        .env("PGOPTIONS", "ambient-secret")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
