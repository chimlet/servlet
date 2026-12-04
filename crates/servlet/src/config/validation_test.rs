//! Invalid configuration is rejected before resource acquisition.

use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use super::{AppConfig, ConfigError, Role};

#[test]
fn zero_capacities_are_rejected() {
    let body = AppConfig {
        request_body_limit: 0,
        ..AppConfig::default()
    };
    let concurrency = AppConfig {
        max_in_flight: 0,
        ..AppConfig::default()
    };
    assert_eq!(
        body.validate(),
        Err(ConfigError::ZeroValue("request_body_limit"))
    );
    assert_eq!(
        concurrency.validate(),
        Err(ConfigError::ZeroValue("max_in_flight"))
    );
}

#[test]
fn every_budget_must_be_positive() {
    let cases = [
        (
            "request_timeout",
            AppConfig {
                request_timeout: Duration::ZERO,
                ..AppConfig::default()
            },
        ),
        (
            "startup_timeout",
            AppConfig {
                startup_timeout: Duration::ZERO,
                ..AppConfig::default()
            },
        ),
        (
            "shutdown_timeout",
            AppConfig {
                shutdown_timeout: Duration::ZERO,
                ..AppConfig::default()
            },
        ),
        (
            "cleanup_reserve",
            AppConfig {
                cleanup_reserve: Duration::ZERO,
                ..AppConfig::default()
            },
        ),
    ];
    for (field, config) in cases {
        for role in [Role::All, Role::Api, Role::Worker] {
            assert_eq!(
                config.validate_for_role(role),
                Err(ConfigError::ZeroValue(field))
            );
        }
    }
}

#[test]
fn cleanup_must_leave_time_for_drain() {
    for seconds in [25, 26] {
        let config = AppConfig {
            cleanup_reserve: Duration::from_secs(seconds),
            ..AppConfig::default()
        };
        assert_eq!(
            config.validate(),
            Err(ConfigError::CleanupReserveExhaustsShutdown)
        );
    }
}

#[test]
fn remote_admin_requires_explicit_opt_in() {
    let mut config = AppConfig {
        admin_bind: Some(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 9090))),
        ..AppConfig::default()
    };
    assert_eq!(
        config.validate(),
        Err(ConfigError::RemoteAdminRequiresOptIn)
    );
    assert_eq!(
        config.validate_for_role(Role::Worker),
        Err(ConfigError::RemoteAdminRequiresOptIn)
    );
    config.allow_remote_admin = true;
    assert_eq!(config.validate(), Ok(()));
    assert_eq!(config.validate_for_role(Role::Worker), Ok(()));
}

#[test]
fn loopback_admin_is_allowed_without_remote_opt_in() {
    let config = AppConfig {
        admin_bind: Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 9090))),
        ..AppConfig::default()
    };
    assert_eq!(config.validate(), Ok(()));
}

#[test]
fn identical_and_wildcard_listener_conflicts_are_rejected_for_api_roles() {
    for address in [Ipv4Addr::LOCALHOST, Ipv4Addr::UNSPECIFIED] {
        let config = AppConfig {
            bind: SocketAddr::from((address, 8080)),
            admin_bind: Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 8080))),
            ..AppConfig::default()
        };
        assert_eq!(config.validate(), Err(ConfigError::ConflictingListeners));
        for role in [Role::All, Role::Api] {
            assert_eq!(
                config.validate_for_role(role),
                Err(ConfigError::ConflictingListeners)
            );
        }
        assert_eq!(config.validate_for_role(Role::Worker), Ok(()));
    }
}

#[test]
fn independent_os_assigned_ports_do_not_conflict() {
    let config = AppConfig {
        bind: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
        admin_bind: Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))),
        ..AppConfig::default()
    };
    assert_eq!(config.validate(), Ok(()));
}

#[test]
fn impossible_deadlines_and_capacities_fail_without_panicking() {
    let capacity = AppConfig {
        max_in_flight: usize::MAX,
        ..AppConfig::default()
    };
    assert_eq!(capacity.validate(), Err(ConfigError::CapacityTooLarge));
    let connections = AppConfig {
        max_connections: 0,
        ..AppConfig::default()
    };
    assert_eq!(
        connections.validate(),
        Err(ConfigError::ZeroValue("max_connections"))
    );
    let deadline = AppConfig {
        startup_timeout: Duration::MAX,
        ..AppConfig::default()
    };
    assert_eq!(
        deadline.validate(),
        Err(ConfigError::UnrepresentableBudget("startup_timeout"))
    );
}
