use super::{Error, encode};
use serde::{
    Serialize, Serializer,
    ser::{SerializeMap, SerializeSeq},
};
use std::{cell::Cell, fmt};

#[test]
fn matches_standard_url_encoding_for_supported_values() {
    #[derive(Serialize)]
    enum Choice {
        #[serde(rename = "n/a")]
        NoneAvailable,
    }

    #[derive(Serialize)]
    struct Marker;

    #[derive(Serialize)]
    struct Wrapper<T>(T);

    #[derive(Serialize)]
    struct Fields {
        signed: i128,
        unsigned: u128,
        float: f64,
        infinity: f32,
        character: char,
        flag: bool,
        choice: Choice,
        marker: Marker,
        skipped: Option<bool>,
        wrapped: Wrapper<Option<&'static str>>,
    }

    verify(&Fields {
        signed: i128::MIN,
        unsigned: u128::MAX,
        float: -1.25e-22,
        infinity: f32::INFINITY,
        character: '雪',
        flag: true,
        choice: Choice::NoneAvailable,
        marker: Marker,
        skipped: None,
        wrapped: Wrapper(Some("a b+&~*")),
    });
    verify(&Some(Wrapper((
        Some(("é", "☃")),
        None::<(&str, &str)>,
        Some(("é", "repeat")),
    ))));
    verify(&[
        (ByteString(b"raw"), ByteString("✈?".as_bytes())),
        (ByteString(&[]), ByteString(&[])),
    ]);
    verify(&SplitMap);
    verify(&());
    verify(&Marker);
    assert!(matches!(encode(&["invalid pair"], 30), Err(Error::Invalid)));
    assert!(matches!(
        encode(&[(Some("invalid key"), "value")], 30),
        Err(Error::Invalid)
    ));
    assert!(matches!(
        encode(&[("key", ByteString(&[0xFF]))], 30),
        Err(Error::Invalid)
    ));
}

#[test]
fn oversized_key_can_be_omitted_without_allocating_it() {
    let key = "路".repeat(2048);
    assert_eq!(encode(&[(key.as_str(), None::<u32>)], 0).unwrap(), "");
    assert!(matches!(
        encode(&[(key.as_str(), Some(1))], 0),
        Err(Error::Limit)
    ));
}

#[test]
fn collect_str_stops_formatting_when_its_percent_encoded_output_cannot_fit() {
    let counters = Cell::new(0);
    let value = LazyDisplay(&counters);
    assert!(matches!(encode(&[("key", &value)], 14), Err(Error::Limit)));
    assert_eq!(counters.get(), 2);

    counters.set(0);
    assert_eq!(encode(&[(&value, None::<u32>)], 14).unwrap(), "");
    assert_eq!(counters.get(), 3);
}

#[test]
fn a_single_huge_borrowed_value_exceeds_the_limit() {
    let value = "a".repeat(32768);
    assert!(matches!(encode(&[("key", value)], 8), Err(Error::Limit)));
}

fn verify(value: &impl Serialize) {
    let expected = serde_urlencoded::to_string(value).unwrap();
    assert_eq!(encode(value, expected.len()).unwrap(), expected);
    if !expected.is_empty() {
        assert!(matches!(
            encode(value, expected.len() - 1),
            Err(Error::Limit)
        ));
    }
}

struct ByteString<'a>(&'a [u8]);

impl Serialize for ByteString<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_bytes(self.0)
    }
}

struct SplitMap;

impl Serialize for SplitMap {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        map.serialize_key(&4)?;
        map.serialize_value(&7.25)?;
        map.serialize_key(&"omitted")?;
        map.serialize_value(&None::<u32>)?;
        map.serialize_entry(&"next", &false)?;
        map.end()
    }
}

struct LazyDisplay<'a>(&'a Cell<usize>);

impl fmt::Display for LazyDisplay<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for _ in 0..2048 {
            self.0.set(self.0.get() + 1);
            formatter.write_str("é")?;
        }
        Ok(())
    }
}

impl Serialize for LazyDisplay<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

// A serializer may omit entire sequence elements, including after a full field.
struct OptionalSequence;

impl Serialize for OptionalSequence {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut pairs = serializer.serialize_seq(None)?;
        pairs.serialize_element(&("x", 5))?;
        pairs.serialize_element(&None::<(&str, u32)>)?;
        pairs.end()
    }
}

#[test]
fn omitted_pair_does_not_consume_the_remaining_allowance() {
    verify(&OptionalSequence);
}
