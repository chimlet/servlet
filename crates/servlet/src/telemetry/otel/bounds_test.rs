//! UTF-8, arrays, keys, names, and status payloads share explicit byte bounds.
use super::*;
#[test]
fn payload_limits_preserve_valid_utf8_and_bound_whole_arrays() {
    let limits = TraceLimits {
        value_bytes: 64,
        ..TraceLimits::default()
    };
    assert_eq!(text("😊".repeat(50), 65).len(), 64);
    let kv = attribute(KeyValue::new("k".repeat(200), "😊".repeat(50)), &limits);
    assert_eq!(kv.key.as_str().len(), 128);
    assert_eq!(kv.value.to_string().len(), 64);
    let value = Value::Array(Array::String(vec!["a".repeat(100).into(); 20]));
    let kv = attribute(KeyValue::new("array", value), &limits);
    let Value::Array(Array::String(values)) = kv.value else {
        panic!("expected array")
    };
    assert_eq!(values.len(), 16);
    assert_eq!(values.iter().map(|s| s.as_str().len()).sum::<usize>(), 64);
    let Status::Error { description } = status(Status::error("e".repeat(100)), &limits) else {
        panic!("expected error")
    };
    assert_eq!(description.len(), 64);
}
