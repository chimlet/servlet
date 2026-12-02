//! Bounded logging never blocks producers or emits partial oversized records.
use super::*;

#[test]
fn full_queue_and_oversized_records_are_counted() {
    let (sender, receiver) = mpsc::sync_channel(1);
    let sink = Sink {
        sender,
        dropped: Arc::new(AtomicU64::new(0)),
        closed: Arc::new(AtomicBool::new(false)),
    };
    let mut first = sink.make_writer();
    first.write_all(b"one").unwrap();
    drop(first);
    let mut second = sink.make_writer();
    second.write_all(b"two").unwrap();
    drop(second);
    let mut oversized = sink.make_writer();
    oversized
        .write_all(&vec![b'x'; MAX_EVENT_BYTES + 1])
        .unwrap();
    drop(oversized);
    assert_eq!(sink.dropped.load(Ordering::Relaxed), 2);
    assert_eq!(receiver.try_recv().unwrap(), b"one");
    assert!(receiver.try_recv().is_err());
}
