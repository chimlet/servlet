//! Explicit policy rejects ambiguous endpoints without echoing input secrets.
use super::*;

fn config() -> PgConfig {
    PgConfig::new("postgres://user:secret@127.0.0.1/db", "servlet-test").unwrap()
}
#[test]
fn invalid_endpoints_and_secrets_never_appear_in_diagnostics() {
    for url in [
        "postgres://user:secret@localhost/db?sslmode=disable",
        "postgres://user:secret@localhost/db#secret",
        "https://user:secret@localhost/db",
        "postgres://localhost/db",
        "postgres://user:secret@localhost/",
        "postgres://user:secret@%2Ftmp/db",
        "postgres://user:secret@localhost:0/db",
        "postgres://user:secret@localhost/%00",
        "postgres://user:secret@localhost/%FF",
    ] {
        let error = PgConfig::new(url, "app").unwrap_err();
        assert_eq!(error, PgError::Configuration);
        assert!(!format!("{error:?} {error}").contains("secret"));
    }
    assert!(!format!("{:?}", config()).contains("secret"));
    let parsed = PgConfig::new("postgres://a%40b:p%40ss@[::1]:5433/a%20b", "app").unwrap();
    assert_eq!(parsed.endpoint.username, "a@b");
    assert_eq!(parsed.endpoint.password, "p@ss");
    assert_eq!(parsed.endpoint.database, "a b");
    assert_eq!(parsed.endpoint.port, 5433);
    assert!(parsed.with_tls(PgTls::PlaintextLoopback).is_ok());
}
#[test]
fn application_name_overrides_remain_bounded_and_redacted() {
    let renamed = config()
        .with_application_name("private-listener-name")
        .unwrap();
    assert_eq!(renamed.application_name, "private-listener-name");
    assert!(!format!("{renamed:?}").contains("private-listener-name"));
    for invalid in ["", " ", "bad\nname", &"a".repeat(64)] {
        assert_eq!(
            config().with_application_name(invalid).unwrap_err(),
            PgError::Configuration
        );
    }
}

#[test]
fn tls_and_pool_bounds_require_explicit_valid_policy() {
    assert!(matches!(config().tls, PgTls::VerifyFull));
    assert!(
        PgConfig::new("postgres://user:secret@localhost/db", "app")
            .unwrap()
            .with_tls(PgTls::PlaintextLoopback)
            .is_err()
    );
    assert!(
        config()
            .with_tls(PgTls::VerifyFullWithRoot(Vec::new()))
            .is_err()
    );
    assert!(
        config()
            .with_tls(PgTls::VerifyFullWithRoot(vec![0; 65537]))
            .is_err()
    );
    for limits in [
        PgLimits {
            max_connections: 0,
            ..PgLimits::default()
        },
        PgLimits {
            max_connections: 1025,
            ..PgLimits::default()
        },
        PgLimits {
            min_connections: 17,
            ..PgLimits::default()
        },
        PgLimits {
            acquire_timeout: Duration::ZERO,
            ..PgLimits::default()
        },
        PgLimits {
            startup_timeout: Duration::MAX,
            ..PgLimits::default()
        },
    ] {
        assert!(config().with_limits(limits).is_err());
    }
    assert!(
        config()
            .with_readiness(PgReadiness::Required(CheckPolicy {
                timeout: Duration::ZERO,
                ..CheckPolicy::default()
            }))
            .is_err()
    );
}

#[test]
fn session_limits_are_positive_bounded_whole_milliseconds() {
    assert_eq!(config().session.statement_timeout, Duration::from_secs(15));
    for duration in [
        Duration::ZERO,
        Duration::from_micros(500),
        Duration::from_micros(1500),
        Duration::MAX,
    ] {
        for policy in [
            PgSession {
                statement_timeout: duration,
                ..PgSession::default()
            },
            PgSession {
                lock_timeout: duration,
                ..PgSession::default()
            },
            PgSession {
                idle_transaction_timeout: duration,
                ..PgSession::default()
            },
        ] {
            assert!(config().with_session(policy).is_err());
        }
    }
    assert!(
        config()
            .with_session(PgSession {
                statement_timeout: Duration::from_millis(1),
                lock_timeout: Duration::from_millis(1),
                idle_transaction_timeout: Duration::from_secs(86400),
            })
            .is_ok()
    );
}
