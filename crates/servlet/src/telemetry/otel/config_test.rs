//! Explicit settings reject invalid bounds and never expose collector credentials.
use super::*;
#[test]
fn settings_are_redacted_and_bounded() {
    let config = TraceConfig::new("https://collector.example/v1/traces", "orders", "1", "test")
        .unwrap()
        .with_header("authorization", "Bearer secret-token")
        .unwrap();
    assert!(!format!("{config:?}").contains("secret-token"));
    assert!(!format!("{config:?}").contains("collector.example"));
    config.limits.validate().unwrap();
    for url in [
        "file:///etc/passwd",
        "https://user:secret@host/",
        "https://host/?token=secret",
        "https://host/#secret",
    ] {
        let error = TraceConfig::new(url, "s", "v", "e").unwrap_err();
        assert!(!error.to_string().contains("secret"));
    }
    for ratio in [f64::NAN, f64::INFINITY, -0.1, 1.1] {
        assert!(config.clone().with_sampling_ratio(ratio).is_err());
    }
    assert!(config.clone().with_header("host", "arbitrary").is_err());
    assert!(
        config
            .clone()
            .with_header("authorization", &"a".repeat(1025))
            .is_err()
    );
    assert!(
        config
            .clone()
            .with_limits(TraceLimits {
                queue: 0,
                ..TraceLimits::default()
            })
            .is_err()
    );
    assert!(
        config
            .with_limits(TraceLimits {
                value_bytes: 8192,
                ..TraceLimits::default()
            })
            .is_err()
    );
}
