use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use super::*;

#[tokio::test]
async fn idle_and_retry_are_distinct_from_successful_work() {
    let token = CancellationToken::new();
    let (ready, mut acknowledgements) = mpsc::channel(1);
    let context = WorkerContext::new("jobs".to_owned(), ready, token.clone());
    let progress = PollProgress::default();
    let mut outcomes = [
        PollOutcome::Idle,
        PollOutcome::Worked,
        PollOutcome::RetryAfter(Duration::ZERO),
    ]
    .into_iter();

    context
        .poll(
            PollPolicy {
                idle_interval: Duration::ZERO,
                shutdown: PollShutdown::CancelAttempt,
            },
            Some(&progress),
            || {
                let outcome = outcomes.next().unwrap_or_else(|| {
                    token.cancel();
                    PollOutcome::Idle
                });
                std::future::ready(Ok(outcome))
            },
        )
        .await
        .unwrap();

    assert_eq!(acknowledgements.try_recv().unwrap(), "jobs");
    let snapshot = progress.snapshot();
    assert_eq!(snapshot.idle_polls, 2);
    assert_eq!(snapshot.retries, 1);
    assert!(snapshot.last_success >= snapshot.last_work);
    assert!(snapshot.last_work.is_some());
}

#[tokio::test]
async fn shutdown_respects_the_attempt_policy() {
    for (shutdown, finishes) in [
        (PollShutdown::CancelAttempt, false),
        (PollShutdown::FinishAttempt, true),
    ] {
        let token = CancellationToken::new();
        let (ready, mut acknowledgements) = mpsc::channel(1);
        let context = WorkerContext::new("jobs".to_owned(), ready, token.clone());
        let (started, begun) = oneshot::channel();
        let (release, gate) = oneshot::channel();
        let finished = Arc::new(AtomicBool::new(false));
        let observed = finished.clone();
        let task = tokio::spawn(async move {
            let mut started = Some(started);
            let mut gate = Some(gate);
            context
                .poll(
                    PollPolicy {
                        idle_interval: Duration::from_secs(60),
                        shutdown,
                    },
                    None,
                    || {
                        let started = started.take().unwrap();
                        let gate = gate.take().unwrap();
                        let observed = observed.clone();
                        async move {
                            started.send(()).unwrap();
                            gate.await.unwrap();
                            observed.store(true, Ordering::Relaxed);
                            Ok(PollOutcome::Idle)
                        }
                    },
                )
                .await
                .unwrap();
        });

        assert_eq!(acknowledgements.recv().await.unwrap(), "jobs");
        begun.await.unwrap();
        token.cancel();
        if finishes {
            assert!(!task.is_finished());
            release.send(()).unwrap();
        }
        task.await.unwrap();
        assert_eq!(finished.load(Ordering::Relaxed), finishes);
    }
}
