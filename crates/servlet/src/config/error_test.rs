//! Public configuration errors identify actionable settings.

use super::ConfigError;

#[test]
fn invalid_budget_identifies_the_setting() {
    assert_eq!(
        ConfigError::ZeroValue("startup_timeout").to_string(),
        "startup_timeout must be greater than zero"
    );
}
