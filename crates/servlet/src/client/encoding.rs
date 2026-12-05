//! Safe serialization errors with bounded JSON request buffering.
use super::ClientError;
use serde::Serialize;
use std::io::{self, Write};

pub(super) fn json<T: Serialize + ?Sized>(value: &T, limit: usize) -> Result<Vec<u8>, ClientError> {
    let mut writer = LimitedBody {
        body: Vec::new(),
        limit,
        overflow: false,
    };
    let result = serde_json::to_writer(&mut writer, value);
    if writer.overflow {
        Err(ClientError::RequestTooLarge)
    } else {
        result
            .map(|()| writer.body)
            .map_err(|_| ClientError::RequestEncoding)
    }
}

pub(super) fn form<T: Serialize + ?Sized>(value: &T) -> Result<String, ClientError> {
    serde_urlencoded::to_string(value).map_err(|_| ClientError::RequestEncoding)
}

struct LimitedBody {
    body: Vec<u8>,
    limit: usize,
    overflow: bool,
}

impl Write for LimitedBody {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit - self.body.len() {
            self.overflow = true;
            return Err(io::Error::other("HTTP request body exceeds its allowance"));
        }
        self.body.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
