//! Conservation, exactly-once outcomes, and cumulative latency buckets.
use super::Metrics;
use crate::telemetry::Outcome;
use std::sync::Arc;

#[test]
fn outcomes_are_exclusive_and_snapshots_conserve_admission() {
    let metrics = Arc::new(Metrics::new());
    let mut threads = Vec::new();
    for outcome in [
        Outcome::Completed,
        Outcome::Failed,
        Outcome::TimedOut,
        Outcome::Cancelled,
    ] {
        let metrics = metrics.clone();
        threads.push(std::thread::spawn(move || {
            for _ in 0..100 {
                let exchange = metrics.begin();
                exchange.mark(outcome);
                exchange.mark(Outcome::Completed);
            }
        }));
    }
    for thread in threads {
        thread.join().unwrap();
    }
    let active = metrics.begin();
    let counts = metrics.counts.lock().unwrap().clone();
    assert_eq!(
        counts.admitted,
        counts.active + counts.outcomes.iter().sum::<u64>()
    );
    assert_eq!(counts.outcomes, [100; 4]);
    assert_eq!(counts.active, 1);
    drop(active);
    let rendered = metrics.render();
    assert!(rendered.contains("servlet_exchanges_active 0"));
    assert!(rendered.contains("servlet_exchanges_finished_total 401"));
    assert!(rendered.contains("outcome=\"cancelled\"} 101"));
    assert!(rendered.contains("le=\"+Inf\"} 401"));
}

#[tokio::test(start_paused = true)]
async fn histogram_records_body_ownership_duration() {
    let metrics = Arc::new(Metrics::new());
    let exchange = metrics.begin();
    tokio::time::advance(std::time::Duration::from_millis(60)).await;
    exchange.mark(Outcome::Completed);
    drop(exchange);
    let counts = metrics.counts.lock().unwrap().clone();
    assert_eq!(counts.elapsed_micros, 60000);
    assert_eq!(counts.buckets[4], 0);
    assert_eq!(counts.buckets[5], 1);
}
