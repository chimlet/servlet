//! Declaration validation and shared series capacity precede operation execution.
use super::*;
use crate::metrics::{MetricError, Registry};

#[test]
fn operation_names_are_finite_unique_stable_categories() {
    assert!(validate_names(&["orders.find", "orders-create", "queue_2"]).is_ok());
    for names in [
        vec![],
        vec![""],
        vec!["same", "same"],
        vec!["SELECT 1"],
        vec!["/users/42"],
        vec!["x"; 33],
    ] {
        assert_eq!(validate_names(&names), Err(PgError::Configuration));
    }
    assert_eq!(
        validate_names(&[&"x".repeat(65)]),
        Err(PgError::Configuration)
    );
}

#[test]
fn named_metrics_share_the_series_limit_and_cannot_register_after_setup() {
    let registry = Registry::new();
    let names: Vec<_> = (0..32).map(|index| format!("operation_{index}")).collect();
    let names: Vec<_> = names.iter().map(String::as_str).collect();
    for pool in ["first", "second", "third", "fourth"] {
        assert!(super::super::operation_metrics::register(&registry, pool, &names).is_ok());
    }
    assert!(super::super::operation_metrics::register(&registry, "fifth", &names).is_err());
    assert!(!registry.encode().unwrap().contains("pool=\"fifth\""));
    registry.seal();
    assert!(super::super::operation_metrics::register(&registry, "late", &["operation"]).is_err());
    assert_eq!(
        registry.counter("late", "late").unwrap_err(),
        MetricError::Sealed
    );
}
