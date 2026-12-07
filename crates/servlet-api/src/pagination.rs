//! Bounded cursor helpers for application-defined keyset pagination.

use std::{fmt, io};

use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};

/// Maximum length of an encoded cursor, in ASCII bytes.
pub const MAX_CURSOR_LENGTH: usize = 1024;
const MAX_CURSOR_JSON_BYTES: usize = MAX_CURSOR_LENGTH / 4 * 3;
const CURSOR_VERSION: u8 = 1;

/// A validated page size and its one-row lookahead.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PageLimit(u32);

impl PageLimit {
    /// Apply the default when the request omits a limit. Limits are inclusive from one to `max`.
    pub fn new(requested: Option<u32>, default: u32, max: u32) -> Result<Self, PageLimitError> {
        if default == 0
            || default > max
            || usize::try_from(max)
                .ok()
                .and_then(|max| max.checked_add(1))
                .is_none()
        {
            return Err(PageLimitError::InvalidBounds);
        }
        let limit = requested.unwrap_or(default);
        if !(1..=max).contains(&limit) {
            return Err(PageLimitError::OutOfRange { max });
        }
        Ok(Self(limit))
    }

    /// Number of rows the response can return.
    pub const fn get(self) -> u32 {
        self.0
    }

    /// Number of rows to fetch, including one extra to detect continuation.
    pub const fn fetch(self) -> usize {
        self.0 as usize + 1
    }
}

/// Invalid pagination bounds or a page size outside those bounds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PageLimitError {
    /// The supplied default and maximum must allow a positive page size and lookahead.
    InvalidBounds,
    /// The client requested a limit outside the accepted range.
    OutOfRange {
        /// Maximum accepted page size.
        max: u32,
    },
}

impl fmt::Display for PageLimitError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidBounds => formatter.write_str("invalid page size bounds"),
            Self::OutOfRange { max } => write!(formatter, "page size must be between 1 and {max}"),
        }
    }
}

impl std::error::Error for PageLimitError {}

/// An error encoding or accepting a continuation cursor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CursorError {
    /// The cursor exceeds the encoded byte limit.
    TooLong,
    /// The cursor is invalid for its declared format or position type.
    Malformed,
    /// The cursor uses an unrecognized version.
    UnsupportedVersion,
    /// The cursor was issued for another pagination scope.
    ScopeMismatch,
    /// The position could not be serialized.
    Encoding,
    /// The caller supplied more rows than the page size and one lookahead.
    TooManyRows,
}

impl fmt::Display for CursorError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::TooLong => "cursor exceeds the length limit",
            Self::Malformed => "invalid cursor",
            Self::UnsupportedVersion => "unsupported cursor version",
            Self::ScopeMismatch => "cursor belongs to another pagination scope",
            Self::Encoding => "cursor position could not be encoded",
            Self::TooManyRows => "too many rows for page and lookahead",
        })
    }
}

impl std::error::Error for CursorError {}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Cursor<T> {
    version: u8,
    scope: String,
    position: T,
}

fn scope_fingerprint(scope: &str) -> String {
    URL_SAFE_NO_PAD.encode(Sha256::digest(scope.as_bytes()))
}

/// Encode an application-defined keyset position for this pagination scope.
///
/// Build the scope from the collection, authorized partition, normalized filters, and
/// sort order. Keep it stable between requests for the same traversal. Treat decoded
/// positions as client-controlled data and authorize every request independently.
pub fn encode_cursor<T: Serialize>(scope: &str, position: &T) -> Result<String, CursorError> {
    let mut json = BoundedJson::default();
    let result = serde_json::to_writer(
        &mut json,
        &Cursor {
            version: CURSOR_VERSION,
            scope: scope_fingerprint(scope),
            position,
        },
    );
    if json.full {
        return Err(CursorError::TooLong);
    }
    result.map_err(|_| CursorError::Encoding)?;
    Ok(URL_SAFE_NO_PAD.encode(json.bytes))
}

/// Decode a URL-safe, unpadded cursor for the specified scope and position type.
pub fn decode_cursor<T: DeserializeOwned>(scope: &str, token: &str) -> Result<T, CursorError> {
    if token.len() > MAX_CURSOR_LENGTH {
        return Err(CursorError::TooLong);
    }
    let bytes = URL_SAFE_NO_PAD
        .decode(token)
        .map_err(|_| CursorError::Malformed)?;
    let cursor: Cursor<T> = serde_json::from_slice(&bytes).map_err(|_| CursorError::Malformed)?;
    if cursor.version != CURSOR_VERSION {
        return Err(CursorError::UnsupportedVersion);
    }
    if cursor.scope != scope_fingerprint(scope) {
        return Err(CursorError::ScopeMismatch);
    }
    Ok(cursor.position)
}

/// A keyset page and continuation metadata.
#[derive(Debug, Serialize, JsonSchema)]
pub struct Page<T> {
    /// Records in the query's stable order.
    pub data: Vec<T>,
    /// Limit and continuation information for this page.
    pub meta: PageMeta,
}

/// Continuation metadata returned along with a page of records.
#[derive(Debug, Serialize, JsonSchema)]
pub struct PageMeta {
    /// Limit applied to the page.
    pub limit: u32,
    /// Cursor for the last returned row when another row exists.
    #[schemars(length(max = MAX_CURSOR_LENGTH))]
    pub next_cursor: Option<String>,
}

impl<T> Page<T> {
    /// Build a page from at most `limit.fetch()` rows in keyset order.
    ///
    /// Query with an explicit unique ordering, such as `(name, id)`, and build the
    /// cursor position with the same key. The next query starts strictly after it.
    pub fn from_rows<P: Serialize>(
        mut rows: Vec<T>,
        limit: PageLimit,
        scope: &str,
        position: impl FnOnce(&T) -> P,
    ) -> Result<Self, CursorError> {
        if rows.len() > limit.fetch() {
            return Err(CursorError::TooManyRows);
        }
        let next_cursor = if rows.len() == limit.fetch() {
            rows.truncate(limit.get() as usize);
            rows.last()
                .map(|row| encode_cursor(scope, &position(row)))
                .transpose()?
        } else {
            None
        };

        Ok(Self {
            data: rows,
            meta: PageMeta {
                limit: limit.get(),
                next_cursor,
            },
        })
    }
}

#[derive(Default)]
struct BoundedJson {
    bytes: Vec<u8>,
    full: bool,
}

impl io::Write for BoundedJson {
    fn write(&mut self, chunk: &[u8]) -> io::Result<usize> {
        if self.full || chunk.len() > MAX_CURSOR_JSON_BYTES - self.bytes.len() {
            self.full = true;
            return Err(io::Error::other("cursor JSON limit exceeded"));
        }
        self.bytes.extend_from_slice(chunk);
        Ok(chunk.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn page_size_applies_default_and_enforces_bounds() {
        let default = PageLimit::new(None, 25, 100).unwrap();
        assert_eq!(default.get(), 25);
        assert_eq!(default.fetch(), 26);
        assert_eq!(PageLimit::new(Some(100), 25, 100).unwrap().fetch(), 101);
        assert_eq!(
            PageLimit::new(Some(101), 25, 100),
            Err(PageLimitError::OutOfRange { max: 100 }),
        );
        assert_eq!(
            PageLimit::new(Some(0), 25, 100),
            Err(PageLimitError::OutOfRange { max: 100 }),
        );
        assert_eq!(
            PageLimit::new(None, 0, 100),
            Err(PageLimitError::InvalidBounds)
        );
        assert_eq!(
            PageLimit::new(None, 5, 4),
            Err(PageLimitError::InvalidBounds)
        );
    }

    #[test]
    fn cursors_check_scope_version_format_and_size() {
        let scope = "checks:workspace-1:disk:name";
        let position = ("disk", 42);
        let token = encode_cursor(scope, &position).unwrap();
        assert!(
            token
                .bytes()
                .all(|byte| { byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_') })
        );
        let decoded: (String, u32) = decode_cursor(scope, &token).unwrap();
        assert_eq!(decoded, ("disk".into(), 42));
        assert_eq!(
            decode_cursor::<(String, u32)>("checks:workspace-2:disk:name", &token),
            Err(CursorError::ScopeMismatch),
        );
        assert_eq!(
            decode_cursor::<(String, u32)>(scope, &format!("{token}=")),
            Err(CursorError::Malformed),
        );
        assert_eq!(
            decode_cursor::<u32>(scope, &"a".repeat(MAX_CURSOR_LENGTH + 1)),
            Err(CursorError::TooLong),
        );
        assert_eq!(
            encode_cursor(scope, &"a".repeat(MAX_CURSOR_LENGTH)),
            Err(CursorError::TooLong),
        );

        let mut unknown = json!({ "version": 2, "scope": scope_fingerprint(scope), "position": 1 });
        let token = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&unknown).unwrap());
        assert_eq!(
            decode_cursor::<u32>(scope, &token),
            Err(CursorError::UnsupportedVersion)
        );
        unknown["version"] = json!(CURSOR_VERSION);
        unknown["extra"] = json!(true);
        let token = URL_SAFE_NO_PAD.encode(serde_json::to_vec(&unknown).unwrap());
        assert_eq!(
            decode_cursor::<u32>(scope, &token),
            Err(CursorError::Malformed)
        );
    }

    #[test]
    fn page_continues_after_last_returned_key_including_its_tiebreaker() {
        let limit = PageLimit::new(Some(2), 2, 10).unwrap();
        let scope = "checks:name";
        let rows = [("disk", 1), ("disk", 2), ("disk", 3), ("http", 4)];
        let page = Page::from_rows(rows[..3].to_vec(), limit, scope, |row| *row).unwrap();
        assert_eq!(page.data, rows[..2]);
        let continuation: (String, u32) =
            decode_cursor(scope, page.meta.next_cursor.as_deref().unwrap()).unwrap();
        assert_eq!(continuation, ("disk".into(), 2));
        let next = Page::from_rows(rows[2..].to_vec(), limit, scope, |row| *row).unwrap();
        assert_eq!(next.data, rows[2..]);
        assert!(next.meta.next_cursor.is_none());
        let empty = Page::from_rows(Vec::<(String, u32)>::new(), limit, scope, |_| ()).unwrap();
        assert!(empty.meta.next_cursor.is_none());
        assert!(matches!(
            Page::from_rows(rows.to_vec(), limit, scope, |row| *row),
            Err(CursorError::TooManyRows),
        ));
    }
}
