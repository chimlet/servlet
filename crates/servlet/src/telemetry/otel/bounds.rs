//! Bound data before it enters the SDK's recording span and completed-span queue.
use super::config::TraceLimits;
use opentelemetry::{Array, KeyValue, Value, trace::Status};
use std::borrow::Cow;

pub(super) fn text(value: impl Into<Cow<'static, str>>, bytes: usize) -> Cow<'static, str> {
    let value = value.into();
    if value.len() <= bytes {
        return value;
    }
    let mut end = bytes;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    value[..end].to_owned().into()
}
pub(super) fn attribute(mut kv: KeyValue, limits: &TraceLimits) -> KeyValue {
    kv.key = text(kv.key.as_str().to_owned(), 128).into_owned().into();
    match &mut kv.value {
        Value::String(v) => {
            *v = text(v.as_str().to_owned(), limits.value_bytes)
                .into_owned()
                .into()
        }
        Value::Array(array) => match array {
            Array::Bool(v) => v.truncate(limits.value_bytes),
            Array::I64(v) => v.truncate(limits.value_bytes / 8),
            Array::F64(v) => v.truncate(limits.value_bytes / 8),
            Array::String(v) => {
                v.truncate(16);
                let mut remaining = limits.value_bytes;
                for value in v {
                    let bounded = text(value.as_str().to_owned(), remaining).into_owned();
                    remaining -= bounded.len();
                    *value = bounded.into();
                }
            }
            _ => *array = Array::String(Vec::new()),
        },
        Value::Bool(_) | Value::I64(_) | Value::F64(_) => {}
        _ => kv.value = Value::String("[unsupported]".into()),
    }
    kv
}
pub(super) fn attributes(values: Vec<KeyValue>, max: u32, limits: &TraceLimits) -> Vec<KeyValue> {
    values
        .into_iter()
        .take(max as usize)
        .map(|kv| attribute(kv, limits))
        .collect()
}
pub(super) fn status(value: Status, limits: &TraceLimits) -> Status {
    match value {
        Status::Error { description } => Status::error(text(description, limits.value_bytes)),
        other => other,
    }
}
#[cfg(test)]
#[path = "bounds_test.rs"]
mod bounds_test;
