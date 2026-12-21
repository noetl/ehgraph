use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

use crate::decode::{charged_insert, charged_push, DecodeBudget, StringSeed};
use crate::EhError;

/// Typed property value.
///
/// JSON numbers without a fraction are integers. Nested maps and lists are allowed.
/// A timestamp is a one-key object `{"$timestamp":"<rfc3339>"}` or
/// `{"$timestamp": <unix millis>}`.
#[derive(Debug, Clone, PartialEq)]
pub enum PropValue {
    String(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    Timestamp(i64),
    List(Vec<PropValue>),
    Map(BTreeMap<String, PropValue>),
}

impl PropValue {
    pub fn from_json(value: &Value) -> Result<Self, EhError> {
        match value {
            Value::Null => Err(EhError::invalid("property values must not be null")),
            Value::Bool(b) => Ok(Self::Bool(*b)),
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(Self::Int(i))
                } else if let Some(f) = n.as_f64() {
                    if !f.is_finite() {
                        return Err(EhError::invalid("property floats must be finite"));
                    }
                    Ok(Self::Float(f))
                } else {
                    Err(EhError::invalid("unsupported JSON number"))
                }
            }
            Value::String(s) => Ok(Self::String(s.clone())),
            Value::Array(items) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(Self::from_json(item)?);
                }
                Ok(Self::List(out))
            }
            Value::Object(map) => {
                if map.len() == 1 {
                    if let Some(ts) = map.get("$timestamp") {
                        return parse_timestamp(ts);
                    }
                }
                let mut out = BTreeMap::new();
                for (k, v) in map {
                    out.insert(k.clone(), Self::from_json(v)?);
                }
                Ok(Self::Map(out))
            }
        }
    }

    pub fn to_json(&self) -> Value {
        match self {
            Self::String(s) => Value::String(s.clone()),
            Self::Int(i) => Value::Number((*i).into()),
            Self::Float(f) => serde_json::Number::from_f64(*f)
                .map(Value::Number)
                .unwrap_or(Value::Null),
            Self::Bool(b) => Value::Bool(*b),
            Self::Timestamp(ms) => {
                let dt = DateTime::<Utc>::from_timestamp_millis(*ms)
                    .map(|d| d.to_rfc3339())
                    .unwrap_or_else(|| ms.to_string());
                serde_json::json!({"$timestamp": dt})
            }
            Self::List(items) => Value::Array(items.iter().map(Self::to_json).collect()),
            Self::Map(map) => {
                let mut obj = serde_json::Map::new();
                for (k, v) in map {
                    obj.insert(k.clone(), v.to_json());
                }
                Value::Object(obj)
            }
        }
    }

    pub fn cmp_num(&self, other: &PropValue) -> Option<std::cmp::Ordering> {
        let left = self.as_f64()?;
        let right = other.as_f64()?;
        left.partial_cmp(&right)
    }

    fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Int(i) => Some(*i as f64),
            Self::Float(f) => Some(*f),
            Self::Timestamp(ms) => Some(*ms as f64),
            _ => None,
        }
    }
}

fn parse_timestamp(value: &Value) -> Result<PropValue, EhError> {
    match value {
        Value::Number(n) => n
            .as_i64()
            .map(PropValue::Timestamp)
            .ok_or_else(|| EhError::invalid("timestamp millis must be an integer")),
        Value::String(s) => DateTime::parse_from_rfc3339(s)
            .map(|dt| PropValue::Timestamp(dt.timestamp_millis()))
            .map_err(|err| EhError::invalid(format!("bad timestamp: {err}"))),
        _ => Err(EhError::invalid(
            "$timestamp must be an RFC3339 string or unix millis",
        )),
    }
}

impl Serialize for PropValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_json().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for PropValue {
    /// A streaming visitor with exactly [`PropValue::from_json`]'s semantics and no
    /// intermediate `serde_json::Value` (piece 3, R7-P2-02).
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let budget = DecodeBudget::unlimited();
        PropValueSeed(&budget).deserialize(deserializer)
    }
}

/// Equality or a numeric range. A bare JSON value means equality.
#[derive(Debug, Clone, PartialEq)]
pub enum PropPredicate {
    Eq(PropValue),
    Range {
        gte: Option<PropValue>,
        gt: Option<PropValue>,
        lte: Option<PropValue>,
        lt: Option<PropValue>,
    },
}

impl PropPredicate {
    pub fn matches(&self, value: &PropValue) -> bool {
        match self {
            Self::Eq(expected) => value == expected,
            Self::Range { gte, gt, lte, lt } => {
                if let Some(bound) = gte {
                    match value.cmp_num(bound) {
                        Some(std::cmp::Ordering::Less) | None => return false,
                        _ => {}
                    }
                }
                if let Some(bound) = gt {
                    match value.cmp_num(bound) {
                        Some(std::cmp::Ordering::Greater) => {}
                        _ => return false,
                    }
                }
                if let Some(bound) = lte {
                    match value.cmp_num(bound) {
                        Some(std::cmp::Ordering::Greater) | None => return false,
                        _ => {}
                    }
                }
                if let Some(bound) = lt {
                    match value.cmp_num(bound) {
                        Some(std::cmp::Ordering::Less) => {}
                        _ => return false,
                    }
                }
                true
            }
        }
    }

    pub fn from_json(value: &Value) -> Result<Self, EhError> {
        if let Value::Object(map) = value {
            const KEYS: [&str; 5] = ["eq", "gte", "gt", "lte", "lt"];
            let is_range = map.len() <= KEYS.len()
                && !map.is_empty()
                && map.keys().all(|k| KEYS.contains(&k.as_str()));
            if is_range {
                let one = |key: &str| -> Result<Option<PropValue>, EhError> {
                    match map.get(key) {
                        Some(v) => Ok(Some(PropValue::from_json(v)?)),
                        None => Ok(None),
                    }
                };
                return Ok(Self::Range {
                    gte: one("gte")?,
                    gt: one("gt")?,
                    lte: one("lte")?,
                    lt: one("lt")?,
                });
            }
        }
        Ok(Self::Eq(PropValue::from_json(value)?))
    }
}

impl Serialize for PropPredicate {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Eq(v) => v.serialize(serializer),
            Self::Range { gte, gt, lte, lt } => {
                let mut map = serde_json::Map::new();
                if let Some(v) = gte {
                    map.insert("gte".into(), v.to_json());
                }
                if let Some(v) = gt {
                    map.insert("gt".into(), v.to_json());
                }
                if let Some(v) = lte {
                    map.insert("lte".into(), v.to_json());
                }
                if let Some(v) = lt {
                    map.insert("lt".into(), v.to_json());
                }
                Value::Object(map).serialize(serializer)
            }
        }
    }
}

impl<'de> Deserialize<'de> for PropPredicate {
    /// A streaming visitor with exactly [`PropPredicate::from_json`]'s semantics and
    /// no intermediate `serde_json::Value`.
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let budget = DecodeBudget::unlimited();
        PropPredicateSeed(&budget).deserialize(deserializer)
    }
}

// ---------------------------------------------------------------------------
// Streaming, budget-accounted decoding (no `serde_json::Value`).
//
// Syntax, depth and budget failures fail the serde decode. Semantic failures (a
// `null`, a non-finite float, a bad `$timestamp`) are carried as `Err(String)` up to
// the value that `from_json` would have refused, so a range predicate's ignored `eq`
// bound is never judged, exactly as in `from_json`.

type Sem<T> = Result<T, String>;

/// A decoded JSON value before map finalization.
enum Loose {
    Value(Sem<PropValue>),
    /// Object entries that decoded, and the semantic errors of the others, by key
    /// (disjoint; a later duplicate key replaces an earlier one, as in `Value`).
    Map(BTreeMap<String, PropValue>, BTreeMap<String, String>),
}

impl Loose {
    fn into_value(self) -> Sem<PropValue> {
        match self {
            Self::Value(value) => value,
            Self::Map(map, errors) => finalize_map(map, errors),
        }
    }
}

fn finalize_map(
    mut map: BTreeMap<String, PropValue>,
    errors: BTreeMap<String, String>,
) -> Sem<PropValue> {
    if map.len() + errors.len() == 1 {
        if let Some(err) = errors.get("$timestamp") {
            return Err(err.clone());
        }
        if let Some(value) = map.remove("$timestamp") {
            return timestamp_of(value);
        }
    }
    if let Some((_, err)) = errors.into_iter().next() {
        return Err(err);
    }
    Ok(PropValue::Map(map))
}

fn timestamp_of(value: PropValue) -> Sem<PropValue> {
    match value {
        PropValue::Int(ms) => Ok(PropValue::Timestamp(ms)),
        PropValue::Float(_) => Err("timestamp millis must be an integer".to_string()),
        PropValue::String(s) => DateTime::parse_from_rfc3339(&s)
            .map(|dt| PropValue::Timestamp(dt.timestamp_millis()))
            .map_err(|err| format!("bad timestamp: {err}")),
        _ => Err("$timestamp must be an RFC3339 string or unix millis".to_string()),
    }
}

struct LooseSeed<'b, 'a>(&'b DecodeBudget<'a>);

impl<'de> DeserializeSeed<'de> for LooseSeed<'_, '_> {
    type Value = Loose;

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<Loose, D::Error> {
        de.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for LooseSeed<'_, '_> {
    type Value = Loose;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a property value")
    }

    fn visit_bool<E: de::Error>(self, v: bool) -> Result<Loose, E> {
        Ok(Loose::Value(Ok(PropValue::Bool(v))))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<Loose, E> {
        Ok(Loose::Value(Ok(PropValue::Int(v))))
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Loose, E> {
        // `Number::as_i64` fails above i64::MAX and `as_f64` then succeeds.
        Ok(Loose::Value(Ok(match i64::try_from(v) {
            Ok(i) => PropValue::Int(i),
            Err(_) => PropValue::Float(v as f64),
        })))
    }

    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Loose, E> {
        Ok(Loose::Value(if v.is_finite() {
            Ok(PropValue::Float(v))
        } else {
            Err("property floats must be finite".to_string())
        }))
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<Loose, E> {
        self.0.charge::<E>(v.len())?;
        Ok(Loose::Value(Ok(PropValue::String(v.to_owned()))))
    }

    fn visit_unit<E: de::Error>(self) -> Result<Loose, E> {
        Ok(Loose::Value(Err(
            "property values must not be null".to_string()
        )))
    }

    fn visit_none<E: de::Error>(self) -> Result<Loose, E> {
        self.visit_unit()
    }

    fn visit_some<D: Deserializer<'de>>(self, de: D) -> Result<Loose, D::Error> {
        LooseSeed(self.0).deserialize(de)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Loose, A::Error> {
        let _guard = self.0.enter::<A::Error>()?;
        let mut items = Vec::new();
        let mut first_err = None;
        while let Some(item) = seq.next_element_seed(LooseSeed(self.0))? {
            match item.into_value() {
                Ok(value) => charged_push::<_, A::Error>(self.0, &mut items, value)?,
                Err(err) => {
                    first_err.get_or_insert(err);
                }
            }
        }
        Ok(Loose::Value(match first_err {
            Some(err) => Err(err),
            None => Ok(PropValue::List(items)),
        }))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Loose, A::Error> {
        let _guard = self.0.enter::<A::Error>()?;
        let mut map = BTreeMap::new();
        let mut errors = BTreeMap::new();
        while let Some(key) = access.next_key_seed(StringSeed(self.0))? {
            let value = access.next_value_seed(LooseSeed(self.0))?.into_value();
            map.remove(&key);
            errors.remove(&key);
            match value {
                Ok(value) => charged_insert::<_, A::Error>(self.0, &mut map, key, value)?,
                Err(err) => {
                    self.0.charge::<A::Error>(err.len())?;
                    charged_insert::<_, A::Error>(self.0, &mut errors, key, err)?;
                }
            }
        }
        Ok(Loose::Map(map, errors))
    }
}

/// A [`PropValue`] decoded with every allocation charged to the budget first.
pub struct PropValueSeed<'b, 'a>(pub &'b DecodeBudget<'a>);

impl<'de> DeserializeSeed<'de> for PropValueSeed<'_, '_> {
    type Value = PropValue;

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<PropValue, D::Error> {
        LooseSeed(self.0)
            .deserialize(de)?
            .into_value()
            .map_err(de::Error::custom)
    }
}

/// A [`PropPredicate`] decoded with every allocation charged to the budget first.
pub struct PropPredicateSeed<'b, 'a>(pub &'b DecodeBudget<'a>);

impl<'de> DeserializeSeed<'de> for PropPredicateSeed<'_, '_> {
    type Value = PropPredicate;

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<PropPredicate, D::Error> {
        const KEYS: [&str; 5] = ["eq", "gte", "gt", "lte", "lt"];
        let predicate = match LooseSeed(self.0).deserialize(de)? {
            Loose::Map(mut map, mut errors) => {
                let len = map.len() + errors.len();
                let is_range = len <= KEYS.len()
                    && len > 0
                    && map
                        .keys()
                        .chain(errors.keys())
                        .all(|k| KEYS.contains(&k.as_str()));
                if is_range {
                    // `eq` is accepted and ignored, never judged (as in `from_json`).
                    let mut one = |key: &str| -> Sem<Option<PropValue>> {
                        if let Some(err) = errors.remove(key) {
                            return Err(err);
                        }
                        Ok(map.remove(key))
                    };
                    match (one("gte"), one("gt"), one("lte"), one("lt")) {
                        (Ok(gte), Ok(gt), Ok(lte), Ok(lt)) => {
                            Ok(PropPredicate::Range { gte, gt, lte, lt })
                        }
                        (Err(e), _, _, _)
                        | (_, Err(e), _, _)
                        | (_, _, Err(e), _)
                        | (_, _, _, Err(e)) => Err(e),
                    }
                } else {
                    finalize_map(map, errors).map(PropPredicate::Eq)
                }
            }
            Loose::Value(value) => value.map(PropPredicate::Eq),
        };
        predicate.map_err(de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn int_float_timestamp_and_range() {
        let value = PropValue::from_json(&serde_json::json!(1500)).unwrap();
        assert_eq!(value, PropValue::Int(1500));
        let pred = PropPredicate::from_json(&serde_json::json!({"gte": 1500, "lt": 9000})).unwrap();
        assert!(pred.matches(&value));
        assert!(!pred.matches(&PropValue::Int(9000)));
        let ts = PropValue::from_json(&serde_json::json!({"$timestamp": "2026-11-03T00:00:00Z"}))
            .unwrap();
        assert!(matches!(ts, PropValue::Timestamp(_)));
    }

    #[test]
    fn nested_map_roundtrip() {
        let raw = serde_json::json!({"site": "s1", "tags": ["a", "b"]});
        let parsed = PropValue::from_json(&raw).unwrap();
        assert_eq!(parsed.to_json(), raw);
    }

    /// The streaming visitors decide exactly what `from_json` decides.
    #[test]
    fn streaming_visitors_equal_from_json() {
        let cases = [
            "1500",
            "-3",
            "18446744073709551615",
            "1.5",
            "1e3",
            "true",
            "\"s\"",
            "null",
            "[]",
            "[1,[2,[3]],\"x\"]",
            "[1,null]",
            "{}",
            "{\"a\":1,\"b\":{\"c\":[true]}}",
            "{\"a\":null}",
            "{\"$timestamp\":\"2026-11-03T00:00:00Z\"}",
            "{\"$timestamp\":1700000000000}",
            "{\"$timestamp\":1.5}",
            "{\"$timestamp\":\"bad\"}",
            "{\"$timestamp\":{\"$timestamp\":1}}",
            "{\"$timestamp\":null}",
            "{\"$timestamp\":1,\"other\":2}",
            "{\"a\":1,\"a\":2}",
            "{\"a\":null,\"a\":2}",
            "{\"gte\":1,\"lt\":9}",
            "{\"eq\":null,\"gt\":2}",
            "{\"eq\":[null]}",
            "{\"gte\":null}",
            "{\"gte\":1,\"x\":2}",
            "{\"lte\":{\"$timestamp\":5},\"gt\":{\"k\":[1]}}",
        ];
        for text in cases {
            let value: Value = serde_json::from_str(text).unwrap();
            let want = PropValue::from_json(&value).ok();
            let have = serde_json::from_str::<PropValue>(text).ok();
            assert_eq!(have, want, "PropValue {text}");
            let want = PropPredicate::from_json(&value).ok();
            let have = serde_json::from_str::<PropPredicate>(text).ok();
            assert_eq!(have, want, "PropPredicate {text}");
        }
    }

    #[test]
    fn depth_is_bounded() {
        let ok = format!("{}0{}", "[".repeat(126), "]".repeat(126));
        assert!(serde_json::from_str::<PropValue>(&ok).is_ok());
        // A `Value` deserializer has no recursion limit of its own.
        let mut deep = Value::from(0);
        for _ in 0..200 {
            deep = Value::Array(vec![deep]);
        }
        let budget = DecodeBudget::unlimited();
        assert!(PropValueSeed(&budget).deserialize(deep).is_err());
        assert!(budget.too_deep());
    }
}
