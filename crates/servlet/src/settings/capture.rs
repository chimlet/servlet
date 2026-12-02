//! Select each winning source once; never interpret shadowed source contents.

use super::snapshot::Value;
use super::{MAX_TOTAL, MAX_VALUE, Settings, SettingsError, SettingsErrorKind as Kind, Snapshot};
use std::{collections::BTreeMap, ffi::OsStr};

impl Settings {
    /// Consume the declarations into one immutable snapshot.
    /// Reads only declared, non-overridden process environment keys, once each.
    /// Secret-file I/O is synchronous: call before starting an async executor.
    /// Concurrent environment/file writers are not an atomic transaction.
    pub fn capture(self) -> Result<Snapshot, SettingsError> {
        self.resolve(|key| std::env::var_os(key).map(|v| checked(key, &v)).transpose())
    }
    /// Capture a supplied environment instead of reading the process environment.
    /// Unknown keys and overridden keys are ignored, including their values.
    /// Duplicate selected keys fail. This method may still read declared files.
    pub fn capture_from<I, K, V>(self, environment: I) -> Result<Snapshot, SettingsError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<OsStr>,
        V: AsRef<OsStr>,
    {
        let mut selected = BTreeMap::new();
        let mut bytes = 0;
        for (key, value) in environment {
            let Some(key) = key.as_ref().to_str() else {
                continue;
            };
            let Some(entry) = self.declarations.get(key) else {
                continue;
            };
            if entry.override_value.is_some() {
                continue;
            }
            if selected.contains_key(key) {
                return Err(SettingsError::new(key, Kind::DuplicateEnvironment));
            }
            let value = checked(key, value.as_ref())?;
            bytes += value.len();
            if bytes > MAX_TOTAL {
                return Err(SettingsError::new(key, Kind::Limit));
            }
            selected.insert(key.to_owned(), value);
        }
        self.resolve(|key| Ok(selected.remove(key)))
    }
    fn resolve(
        self,
        mut environment: impl FnMut(&str) -> Result<Option<String>, SettingsError>,
    ) -> Result<Snapshot, SettingsError> {
        let mut values = BTreeMap::new();
        let mut bytes = 0;
        for (key, entry) in self.declarations {
            let value = if let Some(value) = entry.override_value {
                Some(value)
            } else if let Some(value) = environment(&key)? {
                Some(value)
            } else if let Some(path) = entry.file {
                Some(super::file::read(&key, &path)?)
            } else {
                entry.default
            };
            bytes += value.as_ref().map_or(0, String::len);
            if bytes > MAX_TOTAL {
                return Err(SettingsError::new(&key, Kind::Limit));
            }
            values.insert(
                key,
                Value {
                    value,
                    secret: entry.secret,
                },
            );
        }
        Ok(Snapshot { values })
    }
}
fn checked(key: &str, value: &OsStr) -> Result<String, SettingsError> {
    if value.len() > MAX_VALUE {
        return Err(SettingsError::new(key, Kind::Limit));
    }
    value
        .to_str()
        .map(str::to_owned)
        .ok_or_else(|| SettingsError::new(key, Kind::Encoding))
}

#[cfg(test)]
#[path = "capture_test.rs"]
mod capture_test;
