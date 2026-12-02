//! Filter precedence, deliberate silence, and redacted configuration failures.

use super::*;
use tracing::Level;

#[test]
fn filters_default_to_info_and_use_longest_target_prefix() {
    let config = TelemetryConfig::default()
        .with_log_filter("orders=debug,orders::secrets=off")
        .unwrap();
    assert!(config.log_filter.would_enable("other", &Level::INFO));
    assert!(!config.log_filter.would_enable("other", &Level::DEBUG));
    assert!(config.log_filter.would_enable("orders::db", &Level::DEBUG));
    assert!(!config.log_filter.would_enable("orders::db", &Level::TRACE));
    assert!(
        !config
            .log_filter
            .would_enable("orders::secrets", &Level::ERROR)
    );
}

#[test]
fn explicit_default_and_off_are_respected() {
    let config = TelemetryConfig::default()
        .with_log_filter("off,orders=warn")
        .unwrap();
    assert!(!config.log_filter.would_enable("other", &Level::ERROR));
    assert!(config.log_filter.would_enable("orders", &Level::WARN));
    assert!(!config.log_filter.would_enable("orders", &Level::INFO));
}

#[test]
fn errors_never_echo_invalid_values() {
    for value in [
        "",
        "  ",
        "orders=known-secret",
        "orders[secret]=trace=extra",
        "orders[{secret}]=trace",
        &"x".repeat(4097),
    ] {
        let error = TelemetryConfig::default()
            .with_log_filter(value)
            .unwrap_err();
        assert_eq!(error.to_string(), "invalid log filter");
        assert!(!format!("{error:?}").contains("known-secret"));
    }
}
