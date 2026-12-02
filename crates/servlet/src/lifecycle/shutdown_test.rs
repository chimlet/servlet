//! An already-ready completion cannot bypass an absolute observation cutoff.
use super::observe_until;
use crate::{FailureKind, lifecycle::Shared, task::Supervisor};
use std::time::Duration;
use tokio::{
    sync::oneshot,
    time::{Instant, advance},
};

#[tokio::test(start_paused = true)]
async fn ready_completions_before_at_and_after_cutoff_preserve_failures() {
    for kind in [
        FailureKind::DrainTimeout,
        FailureKind::CleanupTimeout,
        FailureKind::CancellationIncomplete,
    ] {
        for elapsed_ms in [9, 10, 11] {
            for error in [false, true] {
                let mut tasks = Supervisor::new();
                let shared = Shared::new("cutoff".into());
                shared.request_shutdown();
                let (sent, received) = oneshot::channel();
                tasks.cleanup("ready".into(), shared, async move {
                    sent.send(()).unwrap();
                    if error {
                        Err(std::io::Error::other("ready failure").into())
                    } else {
                        Ok(())
                    }
                });
                received.await.unwrap();
                let deadline = Instant::now() + Duration::from_millis(10);
                advance(Duration::from_millis(elapsed_ms)).await;
                let observed = Instant::now();
                let mut failures = Vec::new();
                let on_time =
                    observe_until(&mut tasks, deadline, kind.clone(), &mut failures).await;
                assert_eq!(on_time, elapsed_ms < 10);
                assert_eq!(Instant::now(), observed, "never obtain another wait budget");
                assert!(
                    tasks.is_empty(),
                    "ready outcomes must be collected even when late"
                );
                assert_eq!(
                    failures
                        .iter()
                        .filter(|failure| failure.kind == kind)
                        .count(),
                    usize::from(elapsed_ms >= 10)
                );
                assert_eq!(failures.iter().filter(|failure| matches!(&failure.kind, FailureKind::Error(message) if message == "ready failure")).count(), usize::from(error));
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn an_error_that_completes_after_the_cutoff_is_retained_with_the_timeout() {
    let mut tasks = Supervisor::new();
    let shared = Shared::new("late-error".into());
    let deadline = Instant::now() + Duration::from_millis(10);
    let (release, released) = oneshot::channel();
    let (sent, received) = oneshot::channel();
    tasks.cleanup("late".into(), shared, async move {
        released.await.unwrap();
        sent.send(()).unwrap();
        Err(std::io::Error::other("late failure").into())
    });
    advance(Duration::from_millis(11)).await;
    release.send(()).unwrap();
    received.await.unwrap();
    let mut failures = Vec::new();
    assert!(
        !observe_until(
            &mut tasks,
            deadline,
            FailureKind::CleanupTimeout,
            &mut failures
        )
        .await
    );
    assert_eq!(failures.len(), 2);
    assert!(
        failures
            .iter()
            .any(|failure| failure.kind == FailureKind::CleanupTimeout)
    );
    assert!(failures.iter().any(
        |failure| matches!(&failure.kind, FailureKind::Error(message) if message == "late failure")
    ));
    assert!(tasks.is_empty());
}

#[tokio::test(start_paused = true)]
async fn successful_drain_does_not_materialize_pending_failures() {
    for count in [256, 1024, 10_000] {
        let mut tasks = Supervisor::new();
        let shared = Shared::new("scaling".into());
        shared.request_shutdown();
        for index in 0..count {
            tasks.cleanup(format!("task-{index}"), shared.clone(), async { Ok(()) });
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        let mut failures = Vec::new();
        let mut observed = 0;
        while !tasks.is_empty() {
            assert!(
                observe_until(
                    &mut tasks,
                    deadline,
                    FailureKind::DrainTimeout,
                    &mut failures
                )
                .await
            );
            observed += 1;
        }
        assert_eq!(observed, count);
        assert!(failures.is_empty());
        assert_eq!(tasks.pending_materializations(), 0);
    }
}
