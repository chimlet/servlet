//! Declaration, storage bounds, and diagnostic safety.

use super::*;

#[test]
fn declaration_rules_and_debug_redaction() {
    for key in ["", "lower", "_KEY", "SECRET\nVALUE", "A-B"] {
        let error = Settings::new().value(key, None).unwrap_err();
        assert_eq!(error.kind(), Kind::InvalidKey);
        assert_eq!(error.key(), None);
        assert!(!format!("{error:?}").contains("SECRET"));
    }
    assert_eq!(
        Settings::new()
            .value(&"A".repeat(97), None)
            .unwrap_err()
            .kind(),
        Kind::InvalidKey
    );
    let builder = Settings::new()
        .value("A1_", Some("default-private"))
        .unwrap()
        .secret("PASSWORD", None)
        .unwrap()
        .secret_file("PASSWORD", "/private/path")
        .unwrap()
        .override_value("A1_", "override-private")
        .unwrap();
    let debug = format!("{builder:?}");
    for private in ["default-private", "override-private", "/private/path"] {
        assert!(!debug.contains(private));
    }
    assert_eq!(
        builder.value("A1_", None).unwrap_err().kind(),
        Kind::DuplicateKey
    );
    assert_eq!(
        Settings::new()
            .override_value("UNKNOWN", "private")
            .unwrap_err()
            .kind(),
        Kind::UnknownKey
    );
    assert_eq!(
        Settings::new()
            .secret_file("UNKNOWN", "private")
            .unwrap_err()
            .kind(),
        Kind::UnknownKey
    );
    assert_eq!(
        Settings::new()
            .value("KEY", None)
            .unwrap()
            .secret_file("KEY", "private")
            .unwrap_err()
            .kind(),
        Kind::SecretAccess
    );
}

#[test]
fn bounded_keys_values_and_replaced_storage() {
    let mut builder = Settings::new();
    for i in 0..MAX_KEYS {
        builder = builder.value(&format!("KEY_{i}"), None).unwrap();
    }
    assert_eq!(
        builder.value("EXCESS", None).unwrap_err().kind(),
        Kind::Limit
    );
    let value = "v".repeat(MAX_VALUE);
    let excessive = "v".repeat(MAX_VALUE + 1);
    assert_eq!(
        Settings::new()
            .value("KEY", Some(&excessive))
            .unwrap_err()
            .kind(),
        Kind::Limit
    );
    assert_eq!(
        Settings::new()
            .value("KEY", None)
            .unwrap()
            .override_value("KEY", &excessive)
            .unwrap_err()
            .kind(),
        Kind::Limit
    );
    let mut builder = Settings::new();
    for i in 0..16 {
        builder = builder.value(&format!("KEY_{i}"), Some(&value)).unwrap();
    }
    assert_eq!(
        builder.override_value("KEY_0", "x").unwrap_err().kind(),
        Kind::Limit
    );
    let builder = Settings::new()
        .secret("KEY", None)
        .unwrap()
        .secret_file("KEY", "p".repeat(4096))
        .unwrap();
    assert_eq!(
        builder
            .secret_file("KEY", "p".repeat(4097))
            .unwrap_err()
            .kind(),
        Kind::Limit
    );
    let mut builder = Settings::new().value("KEY", None).unwrap();
    for _ in 0..20 {
        builder = builder.override_value("KEY", &value).unwrap();
    }
    assert_eq!(
        builder
            .capture_from([] as [(&str, &str); 0])
            .unwrap()
            .get::<String>("KEY")
            .unwrap()
            .len(),
        MAX_VALUE
    );
}
