//! Deterministic stale-snapshot interleaving of connection polling and timeout.
use super::{expired, transfer_timeout};
use std::{task::Poll, time::Duration};
use tokio::{sync::watch, time::Instant};

#[tokio::test(start_paused = true)]
async fn polling_a_new_exchange_invalidates_an_already_ready_old_timer() {
    for replacement in [None, Some(Instant::now() + Duration::from_secs(10))] {
        let old = Instant::now();
        let (sender, deadlines) = watch::channel(Some(old));
        let snapshot = *deadlines.borrow();
        // Connection polling starts B but its handler is pending. The old timer
        // also becomes ready in this same poll of select, exactly the reviewed race.
        let connection = std::future::poll_fn(|_| {
            sender.send_replace(replacement);
            Poll::<()>::Pending
        });
        tokio::select! {
            biased;
            () = connection => panic!("handler remains pending"),
            () = transfer_timeout(snapshot) => assert!(!expired(&deadlines)),
        }
    }
    let (_, current) = watch::channel(Some(Instant::now()));
    assert!(expired(&current));
}
