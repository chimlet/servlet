//! Bounded regular-file reads; no retained OS errors or paths.

use super::{SettingsError, SettingsErrorKind as Kind};
use std::path::Path;

#[cfg(unix)]
pub(super) fn read(key: &str, path: &Path) -> Result<String, SettingsError> {
    use std::{fs::OpenOptions, io::Read, os::unix::fs::OpenOptionsExt};
    // Open nonblocking before inspecting the descriptor: a FIFO path cannot hang
    // waiting for a writer, including after a metadata/open replacement race.
    // Follow symlinks deliberately for projected Kubernetes secrets.
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)
        .map_err(|_| SettingsError::new(key, Kind::SecretFile))?;
    let metadata = file
        .metadata()
        .map_err(|_| SettingsError::new(key, Kind::SecretFile))?;
    if !metadata.is_file() {
        return Err(SettingsError::new(key, Kind::SecretFile));
    }
    if metadata.len() > super::MAX_VALUE as u64 {
        return Err(SettingsError::new(key, Kind::Limit));
    }
    let mut bytes = Vec::new();
    file.take((super::MAX_VALUE + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|_| SettingsError::new(key, Kind::SecretFile))?;
    if bytes.len() > super::MAX_VALUE {
        return Err(SettingsError::new(key, Kind::Limit));
    }
    String::from_utf8(bytes).map_err(|_| SettingsError::new(key, Kind::Encoding))
}

#[cfg(not(unix))]
pub(super) fn read(key: &str, _: &Path) -> Result<String, SettingsError> {
    // A safe nonblocking descriptor policy has not been qualified on this target.
    Err(SettingsError::new(key, Kind::SecretFile))
}

#[cfg(all(test, unix))]
#[path = "file_test.rs"]
mod file_test;
