use std::collections::BTreeMap;

use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};

use crate::decode::{
    charged_insert, charged_push, need, once, refuse_str, Buffered, BufferedSeed, DecodeBudget,
    KeySeed, OptStringSeed, OptVecStringSeed, ScalarSeed, StringSeed, VecStringSeed,
};
use crate::props::PropPredicateSeed;
use crate::PropPredicate;

/// What a session or a snapshot export contains.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Scope {
    #[default]
    Full,
    Filter {
        #[serde(rename = "type", default, skip_serializing_if = "Option::is_none")]
        type_name: Option<String>,
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        props: BTreeMap<String, PropPredicate>,
    },
    Khop {
        seeds: Vec<String>,
        k: u32,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        edge_types: Option<Vec<String>>,
    },
    Snapshot {
        snapshot_id: String,
    },
}

impl Scope {
    pub fn canonical(&self) -> String {
        serde_json::to_string(self).unwrap_or_else(|_| "{}".to_string())
    }
}

/// Budget-aware decoding of a [`Scope`] for the read-only metadata path (piece 3,
/// R8-P2-02): the derived impl's tags, field names and defaults, with every `Vec`,
/// `String`, `BTreeMap` entry and property value charged to the [`DecodeBudget`]
/// before it is allocated.
///
/// Order-equivalent to the derived internally tagged impl: `kind` may appear anywhere.
/// Like the derived impl (which buffers the whole object as `Content` until it has
/// the tag), a field that arrives **before** `kind` is buffered undecoded — as a
/// budget-charged [`Buffered`] value — and decoded only once `kind` is known, and only
/// if it belongs to that variant; any other field is ignored whatever its type
/// (`{"seeds":7,"kind":"full"}` is `Full`). Fields after `kind` are decoded directly
/// (writers always put `kind` first, so nothing is buffered for writer output). Only
/// field names some variant owns are buffered; other names are skipped unbuffered, as
/// they are ignored by every variant.
pub struct ScopeSeed<'b, 'a>(pub &'b DecodeBudget<'a>);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Full,
    Filter,
    Khop,
    Snapshot,
}

/// Every field name some variant owns.
const VARIANT_FIELDS: &[&str] = &["type", "props", "seeds", "k", "edge_types", "snapshot_id"];

impl Kind {
    const NAMES: &'static [&'static str] = &["full", "filter", "khop", "snapshot"];

    fn parse<E: de::Error>(name: &str) -> Result<Self, E> {
        Ok(match name {
            "full" => Kind::Full,
            "filter" => Kind::Filter,
            "khop" => Kind::Khop,
            "snapshot" => Kind::Snapshot,
            other => return Err(de::Error::unknown_variant(other, Kind::NAMES)),
        })
    }

    fn owns(self, field: &str) -> bool {
        matches!(
            (self, field),
            (Kind::Filter, "type" | "props")
                | (Kind::Khop, "seeds" | "k" | "edge_types")
                | (Kind::Snapshot, "snapshot_id")
        )
    }
}

/// The static name of `key` if some variant owns it.
fn variant_field(key: &str) -> Option<&'static str> {
    VARIANT_FIELDS.iter().copied().find(|f| *f == key)
}

/// The decoded fields of every variant (only the chosen variant's are ever set).
#[derive(Default)]
struct Fields {
    type_name: Option<Option<String>>,
    props: Option<BTreeMap<String, PropPredicate>>,
    seeds: Option<Vec<String>>,
    k: Option<u32>,
    edge_types: Option<Option<Vec<String>>>,
    snapshot_id: Option<String>,
}

impl Fields {
    /// Decode `field` from `de` (the map's value, or a replayed buffered value), with
    /// the derived impl's duplicate check.
    fn set<'de, D: serde::Deserializer<'de>>(
        &mut self,
        budget: &DecodeBudget<'_>,
        field: &'static str,
        de: D,
    ) -> Result<(), D::Error> {
        match field {
            "type" => {
                once::<_, D::Error>(&self.type_name, "type")?;
                self.type_name = Some(OptStringSeed(budget).deserialize(de)?);
            }
            "props" => {
                once::<_, D::Error>(&self.props, "props")?;
                self.props = Some(PredicateMapSeed(budget).deserialize(de)?);
            }
            "seeds" => {
                once::<_, D::Error>(&self.seeds, "seeds")?;
                self.seeds = Some(VecStringSeed(budget).deserialize(de)?);
            }
            "k" => {
                once::<_, D::Error>(&self.k, "k")?;
                self.k = Some(ScalarSeed::<u32>::new().deserialize(de)?);
            }
            "edge_types" => {
                once::<_, D::Error>(&self.edge_types, "edge_types")?;
                self.edge_types = Some(OptVecStringSeed(budget).deserialize(de)?);
            }
            _ => {
                once::<_, D::Error>(&self.snapshot_id, "snapshot_id")?;
                self.snapshot_id = Some(StringSeed(budget).deserialize(de)?);
            }
        }
        Ok(())
    }
}

/// The map's next value, decoded by [`Fields::set`].
struct FieldSeed<'f, 'b, 'a> {
    fields: &'f mut Fields,
    budget: &'b DecodeBudget<'a>,
    field: &'static str,
}

impl<'de> DeserializeSeed<'de> for FieldSeed<'_, '_, '_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<(), D::Error> {
        self.fields.set(self.budget, self.field, de)
    }
}

impl<'de> DeserializeSeed<'de> for ScopeSeed<'_, '_> {
    type Value = Scope;

    /// `deserialize_any`, as the derived internally tagged impl does, so both the map
    /// and the sequence form are accepted.
    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<Scope, D::Error> {
        de.deserialize_any(self)
    }
}

/// A required element of the sequence form, or the derived impl's `invalid_length`.
fn required<T, E: de::Error>(got: Option<T>, index: usize, expected: &'static str) -> Result<T, E> {
    got.ok_or_else(|| E::invalid_length(index, &expected))
}

impl<'de> Visitor<'de> for ScopeSeed<'_, '_> {
    type Value = Scope;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a scope object with a `kind`, or a sequence starting with the kind")
    }

    /// Bounded (serde's default quotes the whole string).
    fn visit_str<E: de::Error>(self, _v: &str) -> Result<Scope, E> {
        Err(refuse_str(&self))
    }

    /// The sequence form the derived internally tagged impl also accepts: the tag
    /// first, then the variant's fields in declaration order, where a missing trailing
    /// field with `default` takes its default and a missing required one is refused,
    /// and no element after the variant's fields (`["full"]` is `Full`, `["full",1]` is
    /// refused). The tag comes first, so nothing is buffered: every element is decoded
    /// directly by the same charged seeds as the map form.
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Scope, A::Error> {
        let budget = self.0;
        let _guard = budget.enter::<A::Error>()?;
        let name = match seq.next_element_seed(KeySeed)? {
            Some(name) => name,
            None => return Err(de::Error::missing_field("kind")),
        };
        let kind = Kind::parse::<A::Error>(name.as_str())?;
        let (scope, expected, len) = match kind {
            Kind::Full => (Scope::Full, "unit variant Scope::Full", 0),
            Kind::Filter => {
                let type_name = seq.next_element_seed(OptStringSeed(budget))?.flatten();
                let props = seq
                    .next_element_seed(PredicateMapSeed(budget))?
                    .unwrap_or_default();
                (
                    Scope::Filter { type_name, props },
                    "struct variant Scope::Filter with 2 elements",
                    2,
                )
            }
            Kind::Khop => {
                const EXPECTED: &str = "struct variant Scope::Khop with 3 elements";
                let seeds = required(seq.next_element_seed(VecStringSeed(budget))?, 0, EXPECTED)?;
                let k = required(
                    seq.next_element_seed(ScalarSeed::<u32>::new())?,
                    1,
                    EXPECTED,
                )?;
                let edge_types = seq.next_element_seed(OptVecStringSeed(budget))?.flatten();
                (
                    Scope::Khop {
                        seeds,
                        k,
                        edge_types,
                    },
                    EXPECTED,
                    3,
                )
            }
            Kind::Snapshot => {
                const EXPECTED: &str = "struct variant Scope::Snapshot with 1 element";
                let snapshot_id =
                    required(seq.next_element_seed(StringSeed(budget))?, 0, EXPECTED)?;
                (Scope::Snapshot { snapshot_id }, EXPECTED, 1)
            }
        };
        if seq.next_element::<de::IgnoredAny>()?.is_some() {
            return Err(de::Error::invalid_length(len + 1, &expected));
        }
        Ok(scope)
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Scope, A::Error> {
        let budget = self.0;
        let _guard = budget.enter::<A::Error>()?;
        let mut kind: Option<Kind> = None;
        let mut fields = Fields::default();
        // Fields some variant owns that arrived before `kind`, in input order.
        let mut pending: Vec<(&'static str, Buffered)> = Vec::new();
        while let Some(key) = map.next_key_seed(KeySeed)? {
            let key = key.as_str();
            if key == "kind" {
                once::<_, A::Error>(&kind, "kind")?;
                let name = map.next_value_seed(KeySeed)?;
                let chosen = Kind::parse::<A::Error>(name.as_str())?;
                kind = Some(chosen);
                // Decode the buffered fields of this variant now, in their original
                // order (so a duplicate is still refused); the rest are ignored.
                for (field, value) in std::mem::take(&mut pending) {
                    if chosen.owns(field) {
                        fields.set(budget, field, value.into_de::<A::Error>())?;
                    }
                }
                continue;
            }
            match (kind, variant_field(key)) {
                (Some(chosen), Some(field)) if chosen.owns(field) => {
                    map.next_value_seed(FieldSeed {
                        fields: &mut fields,
                        budget,
                        field,
                    })?;
                }
                (None, Some(field)) => {
                    let value = map.next_value_seed(BufferedSeed(budget))?;
                    charged_push::<_, A::Error>(budget, &mut pending, (field, value))?;
                }
                _ => {
                    map.next_value::<de::IgnoredAny>()?;
                }
            }
        }
        let Fields {
            type_name,
            props,
            seeds,
            k,
            edge_types,
            snapshot_id,
        } = fields;
        Ok(match need::<_, A::Error>(kind, "kind")? {
            Kind::Full => Scope::Full,
            Kind::Filter => Scope::Filter {
                type_name: type_name.flatten(),
                props: props.unwrap_or_default(),
            },
            Kind::Khop => Scope::Khop {
                seeds: need::<_, A::Error>(seeds, "seeds")?,
                k: need::<_, A::Error>(k, "k")?,
                edge_types: edge_types.flatten(),
            },
            Kind::Snapshot => Scope::Snapshot {
                snapshot_id: need::<_, A::Error>(snapshot_id, "snapshot_id")?,
            },
        })
    }
}

/// `BTreeMap<String, PropPredicate>`, keys, entries and predicates charged first.
struct PredicateMapSeed<'b, 'a>(&'b DecodeBudget<'a>);

impl<'de> DeserializeSeed<'de> for PredicateMapSeed<'_, '_> {
    type Value = BTreeMap<String, PropPredicate>;

    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        de.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for PredicateMapSeed<'_, '_> {
    type Value = BTreeMap<String, PropPredicate>;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a map of property predicates")
    }

    fn visit_str<E: de::Error>(self, _v: &str) -> Result<Self::Value, E> {
        Err(refuse_str(&self))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let budget = self.0;
        let _guard = budget.enter::<A::Error>()?;
        let mut out = BTreeMap::new();
        while let Some(key) = map.next_key_seed(StringSeed(budget))? {
            let value = map.next_value_seed(PropPredicateSeed(budget))?;
            charged_insert::<_, A::Error>(budget, &mut out, key, value)?;
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::decode::Charge;
    use std::cell::Cell;

    fn seeded(text: &str) -> Result<Scope, serde_json::Error> {
        let budget = DecodeBudget::unlimited();
        let mut de = serde_json::Deserializer::from_str(text);
        ScopeSeed(&budget).deserialize(&mut de)
    }

    #[test]
    fn the_seed_equals_the_derived_impl() {
        for text in [
            r#"{"kind":"full"}"#,
            r#"{"kind":"full","extra":[1,{"x":null}]}"#,
            r#"{"kind":"filter"}"#,
            r#"{"kind":"filter","type":"Device"}"#,
            r#"{"kind":"filter","type":null,"props":{"site":"s1","rank":{"gte":1,"lt":9}}}"#,
            r#"{"kind":"filter","props":{"t":{"$timestamp":"2026-11-03T00:00:00Z"}}}"#,
            r#"{"kind":"filter","props":{"r":{"eq":null,"gt":2}}}"#,
            r#"{"kind":"khop","seeds":["a","b"],"k":2}"#,
            r#"{"kind":"khop","seeds":[],"k":0,"edge_types":["LINK"]}"#,
            r#"{"seeds":["a"],"kind":"khop","k":1,"edge_types":null}"#,
            r#"{"kind":"snapshot","snapshot_id":"snap-1-1"}"#,
            r#"{"kind":"full","seeds":7}"#,
        ] {
            let derived: Scope = serde_json::from_str(text).unwrap();
            assert_eq!(seeded(text).unwrap(), derived, "{text}");
        }
    }

    #[test]
    fn the_seed_refuses_what_the_derived_impl_refuses() {
        for text in [
            r#"{}"#,
            r#"{"kind":"nope"}"#,
            r#"{"kind":"khop","k":1}"#,
            r#"{"kind":"khop","seeds":["a"]}"#,
            r#"{"kind":"snapshot"}"#,
            r#"{"kind":"filter","props":{"a":null}}"#,
            r#"{"kind":"filter","props":{"a":{"$timestamp":true}}}"#,
            r#"{"kind":"khop","seeds":["a"],"k":1,"k":2}"#,
        ] {
            assert!(
                serde_json::from_str::<Scope>(text).is_err(),
                "derived accepted {text}"
            );
            assert!(seeded(text).is_err(), "seed accepted {text}");
        }
    }

    /// Fields before `kind` behave exactly as in the derived internally tagged impl:
    /// buffered, then decoded only if the variant owns them, otherwise ignored
    /// whatever their type.
    #[test]
    fn fields_before_kind_are_order_equivalent_to_the_derived_impl() {
        for text in [
            r#"{"seeds":7,"kind":"full"}"#,
            r#"{"seeds":["a"],"k":2,"kind":"khop"}"#,
            r#"{"type":5,"kind":"khop","seeds":[],"k":1}"#,
            r#"{"snapshot_id":{"x":[1,2.5,null,true]},"kind":"filter","type":"T"}"#,
            r#"{"props":{"a":{"gte":1,"lt":2.5}},"kind":"filter"}"#,
            r#"{"props":{"t":{"$timestamp":"2026-11-03T00:00:00Z"}},"type":null,"kind":"filter"}"#,
            r#"{"edge_types":null,"seeds":["a"],"kind":"khop","k":0}"#,
            r#"{"edge_types":["L"],"k":4294967295,"seeds":["a","b"],"kind":"khop"}"#,
            r#"{"unknown":[[[{"deep":1}]]],"props":-1,"kind":"snapshot","snapshot_id":"snap-1-1"}"#,
            r#"{"k":"not a number","kind":"filter"}"#,
        ] {
            let derived: Scope =
                serde_json::from_str(text).unwrap_or_else(|e| panic!("derived {text}: {e}"));
            assert_eq!(
                seeded(text).unwrap_or_else(|e| panic!("seed {text}: {e}")),
                derived,
                "{text}"
            );
        }
        for text in [
            // A buffered field of the chosen variant is still type-checked...
            r#"{"seeds":7,"kind":"khop","k":1}"#,
            r#"{"k":-1,"seeds":[],"kind":"khop"}"#,
            r#"{"k":4294967296,"seeds":[],"kind":"khop"}"#,
            r#"{"props":{"a":null},"kind":"filter"}"#,
            // ...and a duplicate across the tag is still refused.
            r#"{"k":1,"kind":"khop","k":2,"seeds":[]}"#,
            r#"{"seeds":[],"seeds":[],"kind":"khop","k":1}"#,
            r#"{"kind":"full","kind":"full"}"#,
            r#"{"seeds":[],"k":1}"#,
        ] {
            assert!(
                serde_json::from_str::<Scope>(text).is_err(),
                "derived accepted {text}"
            );
            assert!(seeded(text).is_err(), "seed accepted {text}");
        }
    }

    /// The sequence form (tag first, then the variant's fields in declaration order)
    /// is accepted and refused exactly as by the derived internally tagged impl.
    #[test]
    fn the_sequence_form_is_equivalent_to_the_derived_impl() {
        for text in [
            r#"["full"]"#,
            r#"["filter"]"#,
            r#"["filter",null]"#,
            r#"["filter","Device"]"#,
            r#"["filter",null,{}]"#,
            r#"["filter","T",{"site":"s1","rank":{"gte":1,"lt":9}}]"#,
            r#"["filter",null,{"t":{"$timestamp":"2026-11-03T00:00:00Z"}}]"#,
            r#"["khop",["a","b"],2]"#,
            r#"["khop",[],0,null]"#,
            r#"["khop",["a"],4294967295,["LINK"]]"#,
            r#"["snapshot","snap-1-1"]"#,
        ] {
            let derived: Scope =
                serde_json::from_str(text).unwrap_or_else(|e| panic!("derived {text}: {e}"));
            assert_eq!(
                seeded(text).unwrap_or_else(|e| panic!("seed {text}: {e}")),
                derived,
                "{text}"
            );
        }
        for text in [
            r#"[]"#,
            r#"[null]"#,
            r#"[1]"#,
            r#"["nope"]"#,
            r#"["full",1]"#,
            r#"["full",null]"#,
            r#"["filter",5]"#,
            r#"["filter",null,{"a":null}]"#,
            r#"["filter",null,{},1]"#,
            r#"["khop"]"#,
            r#"["khop",["a"]]"#,
            r#"["khop",7,1]"#,
            r#"["khop",["a"],-1]"#,
            r#"["khop",["a"],4294967296]"#,
            r#"["khop",["a"],1,null,5]"#,
            r#"["snapshot"]"#,
            r#"["snapshot",1]"#,
            r#"["snapshot","s",null]"#,
            r#""full""#,
            r#"7"#,
        ] {
            assert!(
                serde_json::from_str::<Scope>(text).is_err(),
                "derived accepted {text}"
            );
            assert!(seeded(text).is_err(), "seed accepted {text}");
        }
    }

    /// Every scope shape decodes the same with `kind` moved to every position.
    #[test]
    fn every_key_order_decodes_like_the_derived_impl() {
        let mut props = BTreeMap::new();
        props.insert(
            "site".to_string(),
            PropPredicate::Eq(crate::PropValue::String("s1".into())),
        );
        let scopes = [
            Scope::Full,
            Scope::Filter {
                type_name: Some("Device".into()),
                props,
            },
            Scope::Khop {
                seeds: vec!["a".into(), "b".into()],
                k: 3,
                edge_types: Some(vec!["LINK".into()]),
            },
            Scope::Snapshot {
                snapshot_id: "snap-1-1".into(),
            },
        ];
        for scope in scopes {
            let value = serde_json::to_value(&scope).unwrap();
            let object = value.as_object().unwrap();
            let mut entries: Vec<(String, serde_json::Value)> =
                object.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            // Plus an unknown field of the wrong type for every variant.
            entries.push(("seeds_x".into(), serde_json::Value::from(7)));
            for _ in 0..entries.len() {
                entries.rotate_left(1);
                let body: Vec<String> = entries
                    .iter()
                    .map(|(k, v)| format!("{}:{v}", serde_json::to_string(k).unwrap()))
                    .collect();
                let text = format!("{{{}}}", body.join(","));
                let derived: Scope = serde_json::from_str(&text).unwrap();
                assert_eq!(derived, scope, "{text}");
                assert_eq!(seeded(&text).unwrap(), derived, "{text}");
            }
        }
    }

    /// Buffered values are charged too: a short budget refuses before `kind` arrives.
    #[test]
    fn buffered_fields_are_charged() {
        let seeds: Vec<String> = (0..500).map(|i| format!("seed-{i}")).collect();
        let text = format!(
            r#"{{"seeds":{},"k":1,"kind":"khop"}}"#,
            serde_json::to_string(&seeds).unwrap()
        );
        let unlimited = DecodeBudget::unlimited();
        let mut de = serde_json::Deserializer::from_str(&text);
        ScopeSeed(&unlimited).deserialize(&mut de).unwrap();
        let need = unlimited.charged();
        let cap = Cap(Cell::new(need - 1));
        let budget = DecodeBudget::new(&cap);
        let mut de = serde_json::Deserializer::from_str(&text);
        assert!(ScopeSeed(&budget).deserialize(&mut de).is_err());
        assert!(budget.exceeded());
    }

    /// No error quotes an untrusted string whole: a long borrowed (unescaped) or owned
    /// kind, and a long string where a number, list or map is expected (directly or
    /// replayed from a field buffered before `kind`), all give short messages.
    #[test]
    fn errors_never_quote_long_strings() {
        let long = "x".repeat(1 << 20);
        let escaped = format!("{long}\\n");
        for text in [
            format!(r#"{{"kind":"{long}"}}"#),
            format!(r#"{{"kind":"{escaped}"}}"#),
            format!(r#"["{long}"]"#),
            format!(r#""{long}""#),
            format!(r#"{{"kind":"khop","seeds":"{long}","k":1}}"#),
            format!(r#"{{"kind":"khop","seeds":[],"k":"{long}"}}"#),
            format!(r#"{{"k":"{long}","seeds":[],"kind":"khop"}}"#),
            format!(r#"{{"seeds":"{long}","k":1,"kind":"khop"}}"#),
            format!(r#"{{"props":"{long}","kind":"filter"}}"#),
            format!(r#"{{"kind":"filter","props":"{escaped}"}}"#),
            format!(r#"["khop",[],"{long}"]"#),
        ] {
            let err = seeded(&text).unwrap_err().to_string();
            assert!(
                err.len() < 300,
                "{} bytes: {}",
                err.len(),
                &err[..300.min(err.len())]
            );
        }
    }

    struct Cap(Cell<u64>);

    impl Charge for Cap {
        fn try_charge(&self, bytes: u64) -> bool {
            match self.0.get().checked_sub(bytes) {
                Some(left) => {
                    self.0.set(left);
                    true
                }
                None => false,
            }
        }
    }

    #[test]
    fn every_seed_and_key_is_charged_and_a_short_budget_refuses() {
        let seeds: Vec<String> = (0..1000).map(|i| format!("s{i}")).collect();
        let text = serde_json::to_string(&Scope::Khop {
            seeds,
            k: 1,
            edge_types: None,
        })
        .unwrap();
        let unlimited = DecodeBudget::unlimited();
        let mut de = serde_json::Deserializer::from_str(&text);
        ScopeSeed(&unlimited).deserialize(&mut de).unwrap();
        let need = unlimited.charged();
        assert!(need >= 1000 * std::mem::size_of::<String>() as u64);

        let cap = Cap(Cell::new(need));
        let budget = DecodeBudget::new(&cap);
        let mut de = serde_json::Deserializer::from_str(&text);
        ScopeSeed(&budget).deserialize(&mut de).unwrap();
        assert!(!budget.exceeded());

        let cap = Cap(Cell::new(need - 1));
        let budget = DecodeBudget::new(&cap);
        let mut de = serde_json::Deserializer::from_str(&text);
        assert!(ScopeSeed(&budget).deserialize(&mut de).is_err());
        assert!(budget.exceeded());
    }
}
