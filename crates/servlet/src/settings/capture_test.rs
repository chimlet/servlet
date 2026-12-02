//! Source precedence, isolation, and bounded environment selection.

use super::*;

#[test]
fn precedence_is_explicit_and_snapshot_is_owned() {
    let mut source = vec![("LIMIT".to_owned(), "10".to_owned())];
    let snapshot = Settings::new()
        .value("LIMIT", Some("invalid-shadowed"))
        .unwrap()
        .value("FALLBACK", Some("7"))
        .unwrap()
        .value("OVERRIDE", None)
        .unwrap()
        .override_value("OVERRIDE", "20")
        .unwrap()
        .capture_from(source.iter().map(|(k, v)| (k, v)))
        .unwrap();
    source[0].1 = "99".into();
    assert_eq!(snapshot.get::<usize>("LIMIT").unwrap(), 10);
    assert_eq!(snapshot.get::<usize>("OVERRIDE").unwrap(), 20);
    assert_eq!(snapshot.get::<usize>("FALLBACK").unwrap(), 7);
    let second = Settings::new()
        .value("LIMIT", None)
        .unwrap()
        .capture_from(source)
        .unwrap();
    assert_eq!(second.get::<usize>("LIMIT").unwrap(), 99);
    assert_eq!(snapshot.get::<usize>("LIMIT").unwrap(), 10);
}

#[test]
fn unknown_and_overridden_values_are_not_interpreted() {
    let oversized = "x".repeat(MAX_VALUE + 1);
    let snapshot = Settings::new()
        .value("KEY", Some("5"))
        .unwrap()
        .override_value("KEY", "8")
        .unwrap()
        .capture_from([
            ("KEY", oversized.as_str()),
            ("KEY", "duplicate"),
            ("UNKNOWN", oversized.as_str()),
        ])
        .unwrap();
    assert_eq!(snapshot.get::<u32>("KEY").unwrap(), 8);
    let error = Settings::new()
        .value("KEY", None)
        .unwrap()
        .capture_from([("KEY", "1"), ("KEY", "2")])
        .unwrap_err();
    assert_eq!(error.kind(), Kind::DuplicateEnvironment);
    let error = Settings::new()
        .value("KEY", Some("fallback"))
        .unwrap()
        .capture_from([("KEY", oversized.as_str())])
        .unwrap_err();
    assert_eq!(error.kind(), Kind::Limit);
}

#[test]
fn selected_values_and_snapshot_have_aggregate_bounds() {
    let values: Vec<_> = (0..17)
        .map(|i| (format!("KEY_{i}"), "x".repeat(MAX_VALUE)))
        .collect();
    let mut builder = Settings::new();
    for (key, _) in &values {
        builder = builder.value(key, None).unwrap();
    }
    assert_eq!(
        builder
            .capture_from(values.iter().map(|(k, v)| (k, v)))
            .unwrap_err()
            .kind(),
        Kind::Limit
    );
    let mut builder = Settings::new();
    for i in 0..8 {
        builder = builder
            .value(&format!("DEFAULT_{i}"), Some(&"x".repeat(MAX_VALUE)))
            .unwrap();
    }
    for (key, _) in values.iter().take(9) {
        builder = builder.value(key, None).unwrap();
    }
    assert_eq!(
        builder
            .capture_from(values.into_iter().take(9))
            .unwrap_err()
            .kind(),
        Kind::Limit
    );
}

#[cfg(unix)]
#[test]
fn non_utf8_selected_environment_fails_without_disclosure() {
    use std::os::unix::ffi::OsStrExt;
    let invalid = OsStr::from_bytes(b"private\xff");
    let error = Settings::new()
        .secret("KEY", None)
        .unwrap()
        .capture_from([(OsStr::new("KEY"), invalid)])
        .unwrap_err();
    assert_eq!(error.kind(), Kind::Encoding);
    assert!(!format!("{error:?} {error}").contains("private"));
    let snapshot = Settings::new()
        .secret("KEY", None)
        .unwrap()
        .override_value("KEY", "safe")
        .unwrap()
        .capture_from([(OsStr::new("KEY"), invalid)])
        .unwrap();
    assert_eq!(snapshot.secret::<String>("KEY").unwrap().expose(), "safe");
}

#[test]
fn capture_process_environment() {
    if std::env::var_os("SERVLET_SETTINGS_CHILD").is_some() {
        let snapshot = Settings::new()
            .value("SETTINGS_LIMIT", Some("1"))
            .unwrap()
            .value("SETTINGS_OVERRIDE", Some("1"))
            .unwrap()
            .override_value("SETTINGS_OVERRIDE", "3")
            .unwrap()
            .capture()
            .unwrap();
        assert_eq!(snapshot.get::<u32>("SETTINGS_LIMIT").unwrap(), 2);
        assert_eq!(snapshot.get::<u32>("SETTINGS_OVERRIDE").unwrap(), 3);
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "settings::capture::capture_test::capture_process_environment",
        ])
        .env("SERVLET_SETTINGS_CHILD", "1")
        .env("SETTINGS_LIMIT", "2")
        .env("SETTINGS_OVERRIDE", "not-an-integer")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
}
