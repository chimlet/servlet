//! Registrations are bounded, named, sealed, and transferred exactly once.

use super::Resources;

#[test]
fn registry_rejects_invalid_duplicate_and_excess_names() {
    let resources = Resources::new();
    for name in ["", " ", &"x".repeat(129)] {
        assert!(
            resources
                .register(name.into(), Box::new(|| Box::pin(async { Ok(()) })))
                .is_err()
        );
    }
    for index in 0..64 {
        resources
            .register(
                format!("resource-{index}"),
                Box::new(|| Box::pin(async { Ok(()) })),
            )
            .unwrap();
    }
    for name in ["resource-0", "excess"] {
        assert!(
            resources
                .register(name.into(), Box::new(|| Box::pin(async { Ok(()) })))
                .is_err()
        );
    }
    let cleanups = resources.take();
    assert_eq!(cleanups.len(), 64);
    assert_eq!(cleanups[0].name, "managed:resource-0");
    assert!(resources.take().is_empty());
    assert!(
        resources
            .register("late".into(), Box::new(|| Box::pin(async { Ok(()) })))
            .is_err()
    );
}

#[test]
fn sealing_rejects_late_registration_without_discarding_resources() {
    let resources = Resources::new();
    let owner = resources.clone();
    resources
        .register("first".into(), Box::new(|| Box::pin(async { Ok(()) })))
        .unwrap();
    assert!(
        resources
            .register("first".into(), Box::new(|| Box::pin(async { Ok(()) })))
            .is_err()
    );
    resources.seal();
    assert!(
        resources
            .register("second".into(), Box::new(|| Box::pin(async { Ok(()) })))
            .is_err()
    );
    drop(resources);
    assert_eq!(owner.take().len(), 1);
}

#[test]
fn readiness_registrations_are_validated_bounded_and_sealed() {
    use crate::health::{Check, CheckPolicy};
    let check = |name, policy| Check::new(name, policy, || async { Ok(()) });
    let resources = Resources::new();
    for name in ["", " ", &"x".repeat(129)] {
        assert!(
            resources
                .readiness(check(name.into(), CheckPolicy::default()))
                .is_err()
        );
    }
    let bad = CheckPolicy {
        timeout: std::time::Duration::ZERO,
        ..CheckPolicy::default()
    };
    assert!(resources.readiness(check("bad".into(), bad)).is_err());
    for index in 0..64 {
        resources
            .readiness(check(format!("resource-{index}"), CheckPolicy::default()))
            .unwrap();
    }
    assert!(
        resources
            .readiness(check("extra".into(), CheckPolicy::default()))
            .is_err()
    );
    assert_eq!(resources.take_checks().len(), 64);
    assert!(
        resources
            .readiness(check("after-take".into(), CheckPolicy::default()))
            .is_err()
    );
    assert!(resources.take_checks().is_empty());
    let resources = Resources::new();
    resources
        .readiness(check("same".into(), CheckPolicy::default()))
        .unwrap();
    assert!(
        resources
            .readiness(check("same".into(), CheckPolicy::default()))
            .is_err()
    );
    resources.seal();
    assert!(
        resources
            .readiness(check("sealed".into(), CheckPolicy::default()))
            .is_err()
    );
    assert_eq!(resources.take_checks().len(), 1);
}
