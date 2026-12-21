//! Budget-accounted streaming decoding of metadata (piece 3, section 5.2 step 0).
//!
//! The read-only snapshot path decodes `manifest.json` entries and `meta.json` without
//! ever building a `serde_json::Value`. Every allocation the decoded value makes is
//! charged to a [`DecodeBudget`] **before** it is made, and nesting is bounded by
//! [`META_MAX_DEPTH`]. A charge that does not fit fails the decode and sets
//! [`DecodeBudget::exceeded`], so the caller can report an admission refusal
//! (`MEMORY_BUDGET_EXCEEDED`) rather than damage. A depth overflow sets
//! [`DecodeBudget::too_deep`] and is damage.
//!
//! The plain `Deserialize` impls of [`crate::PropValue`] and [`crate::PropPredicate`] use
//! the same visitors with [`DecodeBudget::unlimited`], so the writable path keeps its
//! semantics minus the intermediate `Value` copy.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::mem::size_of;

/// Maximum container nesting of decoded metadata. serde_json refuses the 128th nested
/// container of a document (its recursion limit), which is also what d825705's
/// `decode_marked` applied, so no file an older build could read is refused here.
pub const META_MAX_DEPTH: usize = 128;

/// Where a [`DecodeBudget`] charges its allocations.
pub trait Charge {
    /// Reserve `bytes` more, or return `false` without reserving anything.
    fn try_charge(&self, bytes: u64) -> bool;
}

/// Depth, element and byte accounting for one decode.
pub struct DecodeBudget<'a> {
    charge: Option<&'a dyn Charge>,
    depth: Cell<usize>,
    elements: Cell<u64>,
    charged: Cell<u64>,
    exceeded: Cell<bool>,
    too_deep: Cell<bool>,
}

impl<'a> DecodeBudget<'a> {
    /// No byte limit; the depth bound still applies.
    pub fn unlimited() -> DecodeBudget<'static> {
        DecodeBudget {
            charge: None,
            depth: Cell::new(0),
            elements: Cell::new(0),
            charged: Cell::new(0),
            exceeded: Cell::new(false),
            too_deep: Cell::new(false),
        }
    }

    /// Charge every allocation to `charge`.
    pub fn new(charge: &'a dyn Charge) -> Self {
        Self {
            charge: Some(charge),
            depth: Cell::new(0),
            elements: Cell::new(0),
            charged: Cell::new(0),
            exceeded: Cell::new(false),
            too_deep: Cell::new(false),
        }
    }

    /// Charge `bytes` before allocating them.
    pub fn charge<E: serde::de::Error>(&self, bytes: usize) -> Result<(), E> {
        let bytes = bytes as u64;
        if let Some(charge) = self.charge {
            if !charge.try_charge(bytes) {
                self.exceeded.set(true);
                return Err(E::custom(
                    "decoded metadata exceeds the read-only memory budget",
                ));
            }
        }
        self.charged.set(self.charged.get().saturating_add(bytes));
        Ok(())
    }

    /// Enter one container level; the guard leaves it.
    pub fn enter<E: serde::de::Error>(&self) -> Result<DepthGuard<'_, 'a>, E> {
        let depth = self.depth.get() + 1;
        if depth >= META_MAX_DEPTH {
            self.too_deep.set(true);
            return Err(E::custom(format!(
                "metadata nests deeper than {META_MAX_DEPTH} levels"
            )));
        }
        self.depth.set(depth);
        Ok(DepthGuard { budget: self })
    }

    fn count(&self) {
        self.elements.set(self.elements.get().saturating_add(1));
    }

    /// Bytes charged so far.
    pub fn charged(&self) -> u64 {
        self.charged.get()
    }

    /// Decoded values so far.
    pub fn elements(&self) -> u64 {
        self.elements.get()
    }

    /// A charge did not fit (an admission refusal, not damage).
    pub fn exceeded(&self) -> bool {
        self.exceeded.get()
    }

    /// The input nests deeper than [`META_MAX_DEPTH`] (damage).
    pub fn too_deep(&self) -> bool {
        self.too_deep.get()
    }
}

/// Leaves a container level on drop.
pub struct DepthGuard<'b, 'a> {
    budget: &'b DecodeBudget<'a>,
}

impl Drop for DepthGuard<'_, '_> {
    fn drop(&mut self) {
        self.budget.depth.set(self.budget.depth.get() - 1);
    }
}

/// Upper bound of the heap bytes one `BTreeMap<K, V>` insert can cost, amortized.
///
/// A B-tree node holds at most 11 entries plus 12 child edges; every node but the root
/// holds at least 5. Charging a whole internal node for the first insert and a quarter
/// node for every insert covers the leaves (`entries / 5 + 1` nodes) and the internal
/// levels above them (a fifth as many again, geometrically).
pub fn map_entry_bound<K, V>(first: bool) -> usize {
    let node = 11 * (size_of::<K>() + size_of::<V>()) + 12 * size_of::<usize>() + 16;
    if first {
        2 * node
    } else {
        node / 4 + 1
    }
}

/// Push onto `vec`, charging any capacity growth (`size_of::<T>()` per new slot) first.
pub fn charged_push<T, E: serde::de::Error>(
    budget: &DecodeBudget<'_>,
    vec: &mut Vec<T>,
    value: T,
) -> Result<(), E> {
    if vec.len() == vec.capacity() {
        let grow = vec.capacity().max(4);
        budget.charge::<E>(grow.saturating_mul(size_of::<T>()))?;
        vec.reserve_exact(grow);
    }
    vec.push(value);
    Ok(())
}

/// Insert into `map`, charging [`map_entry_bound`] first.
pub fn charged_insert<V, E: serde::de::Error>(
    budget: &DecodeBudget<'_>,
    map: &mut BTreeMap<String, V>,
    key: String,
    value: V,
) -> Result<(), E> {
    budget.charge::<E>(map_entry_bound::<String, V>(map.is_empty()))?;
    map.insert(key, value);
    Ok(())
}

/// An owned `String`, its capacity charged before it is allocated.
pub struct StringSeed<'b, 'a>(pub &'b DecodeBudget<'a>);

impl<'de> serde::de::DeserializeSeed<'de> for StringSeed<'_, '_> {
    type Value = String;

    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<String, D::Error> {
        de.deserialize_str(self)
    }
}

impl serde::de::Visitor<'_> for StringSeed<'_, '_> {
    type Value = String;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a string")
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<String, E> {
        self.0.count();
        self.0.charge::<E>(v.len())?;
        Ok(v.to_owned())
    }
}

/// An `Option<String>` (`null` is `None`), charged as [`StringSeed`].
pub struct OptStringSeed<'b, 'a>(pub &'b DecodeBudget<'a>);

impl<'de> serde::de::DeserializeSeed<'de> for OptStringSeed<'_, '_> {
    type Value = Option<String>;

    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        de.deserialize_option(self)
    }
}

impl<'de> serde::de::Visitor<'de> for OptStringSeed<'_, '_> {
    type Value = Option<String>;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a string or null")
    }

    fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_some<D: serde::Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        StringSeed(self.0).deserialize(de).map(Some)
    }
}

use serde::de::DeserializeSeed as _;

/// A `Vec<String>`, every capacity growth and string charged first.
pub struct VecStringSeed<'b, 'a>(pub &'b DecodeBudget<'a>);

impl<'de> serde::de::DeserializeSeed<'de> for VecStringSeed<'_, '_> {
    type Value = Vec<String>;

    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        de.deserialize_any(self)
    }
}

impl<'de> serde::de::Visitor<'de> for VecStringSeed<'_, '_> {
    type Value = Vec<String>;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a list of strings")
    }

    fn visit_str<E: serde::de::Error>(self, _v: &str) -> Result<Self::Value, E> {
        Err(refuse_str(&self))
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let _guard = self.0.enter::<A::Error>()?;
        let mut out = Vec::new();
        while let Some(item) = seq.next_element_seed(StringSeed(self.0))? {
            charged_push::<_, A::Error>(self.0, &mut out, item)?;
        }
        Ok(out)
    }
}

/// An `Option<Vec<String>>` (`null` is `None`).
pub struct OptVecStringSeed<'b, 'a>(pub &'b DecodeBudget<'a>);

impl<'de> serde::de::DeserializeSeed<'de> for OptVecStringSeed<'_, '_> {
    type Value = Option<Vec<String>>;

    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        de.deserialize_option(self)
    }
}

impl<'de> serde::de::Visitor<'de> for OptVecStringSeed<'_, '_> {
    type Value = Option<Vec<String>>;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a list of strings or null")
    }

    fn visit_none<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_some<D: serde::Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        VecStringSeed(self.0).deserialize(de).map(Some)
    }
}

/// A field name of a **fixed metadata schema**, borrowed when the input allows it (no
/// allocation is charged: the name is compared and dropped).
///
/// Every name it returns is at most [`KEY_COPY_MAX`] bytes, borrowed or not: a longer
/// one (necessarily not a schema name) is replaced by [`LONG_KEY`], so an
/// `unknown_field`/`unknown_variant` error built from it stays bounded. Not for
/// arbitrary keys (property names): those need an exact comparison
/// ([`KeyEqSeed`]).
pub struct KeySeed;

impl<'de> serde::de::DeserializeSeed<'de> for KeySeed {
    type Value = KeyName<'de>;

    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        de.deserialize_identifier(self)
    }
}

/// A decoded field name. `Owned` only when the input escapes it (bounded by the
/// caller's admission limit on serialized bytes).
pub enum KeyName<'de> {
    Borrowed(&'de str),
    Owned(String),
}

impl KeyName<'_> {
    pub fn as_str(&self) -> &str {
        match self {
            Self::Borrowed(s) => s,
            Self::Owned(s) => s,
        }
    }
}

impl<'de> serde::de::Visitor<'de> for KeySeed {
    type Value = KeyName<'de>;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a field name")
    }

    fn visit_borrowed_str<E: serde::de::Error>(self, v: &'de str) -> Result<Self::Value, E> {
        // Bounded like an owned name: a borrowed one also ends up in error messages.
        if v.len() > KEY_COPY_MAX {
            return Ok(KeyName::Borrowed(LONG_KEY));
        }
        Ok(KeyName::Borrowed(v))
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
        // Every known field name is short; a longer one is unknown whatever it says,
        // so it is never copied (the copy would be an uncharged allocation).
        if v.len() > KEY_COPY_MAX {
            return Ok(KeyName::Borrowed(LONG_KEY));
        }
        Ok(KeyName::Owned(v.to_owned()))
    }
}

/// Longest field name [`KeySeed`] returns (and so quotes in an error).
pub const KEY_COPY_MAX: usize = 64;
/// What [`KeySeed`] returns for a longer (necessarily unknown) field name.
pub const LONG_KEY: &str = "<field name longer than 64 bytes>";

/// Whether the next key equals `.0` exactly: no allocation, no length cap (property
/// lookup, where any key is valid). Escaped keys are compared after unescaping.
pub struct KeyEqSeed<'k>(pub &'k str);

impl<'de> serde::de::DeserializeSeed<'de> for KeyEqSeed<'_> {
    type Value = bool;

    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<bool, D::Error> {
        de.deserialize_str(self)
    }
}

impl serde::de::Visitor<'_> for KeyEqSeed<'_> {
    type Value = bool;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a key")
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<bool, E> {
        Ok(v == self.0)
    }
}

// ---------------------------------------------------------------------------
// Bounded type errors
//
// Serde's default `visit_str` (and serde_json's `invalid_type` for a string where
// another type was asked for) formats the **whole** string into the error, so an
// untrusted multi-megabyte string would be copied into an uncharged allocation. On the
// read-only path every visitor that does not want a string refuses it with
// [`refuse_str`] instead, and asks with `deserialize_any` (never a typed
// `deserialize_map`/`_seq`/`_u64`/...), so serde_json hands the string to that visitor
// rather than building the error itself. Every read-only decode error message is
// therefore bounded by a constant (plus [`KEY_COPY_MAX`] for an unknown name).

/// The bounded `invalid_type` error for a string that is not wanted (never quotes it).
pub fn refuse_str<E: serde::de::Error>(exp: &dyn serde::de::Expected) -> E {
    E::invalid_type(serde::de::Unexpected::Other("string"), exp)
}

/// A scalar a [`ScalarSeed`] decodes.
pub trait Scalar: Sized {
    /// `expecting` text (also what the derived impl says).
    const EXPECTING: &'static str;
    /// Integers report an out-of-range number as `invalid_value`, as serde does.
    const INTEGER: bool;
    fn from_u64(_v: u64) -> Option<Self> {
        None
    }
    fn from_i64(_v: i64) -> Option<Self> {
        None
    }
    fn from_bool(_v: bool) -> Option<Self> {
        None
    }
}

macro_rules! scalar_int {
    ($($t:ty => $name:literal),*) => {$(
        impl Scalar for $t {
            const EXPECTING: &'static str = $name;
            const INTEGER: bool = true;
            fn from_u64(v: u64) -> Option<Self> {
                <$t>::try_from(v).ok()
            }
            fn from_i64(v: i64) -> Option<Self> {
                <$t>::try_from(v).ok()
            }
        }
    )*};
}
scalar_int!(u32 => "u32", u64 => "u64", i64 => "i64");

impl Scalar for bool {
    const EXPECTING: &'static str = "a boolean";
    const INTEGER: bool = false;
    fn from_bool(v: bool) -> Option<Self> {
        Some(v)
    }
}

/// A `u32`/`u64`/`i64`/`bool` with the derived impl's accepted inputs, asked with
/// `deserialize_any` so a string in its place is refused by [`refuse_str`] (bounded)
/// instead of serde_json's `invalid_type` (which quotes the whole string).
pub struct ScalarSeed<T>(std::marker::PhantomData<T>);

impl<T> ScalarSeed<T> {
    pub fn new() -> Self {
        Self(std::marker::PhantomData)
    }
}

impl<T> Default for ScalarSeed<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<'de, T: Scalar> serde::de::DeserializeSeed<'de> for ScalarSeed<T> {
    type Value = T;

    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<T, D::Error> {
        de.deserialize_any(self)
    }
}

impl<T: Scalar> serde::de::Visitor<'_> for ScalarSeed<T> {
    type Value = T;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(T::EXPECTING)
    }

    fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<T, E> {
        T::from_bool(v).ok_or_else(|| E::invalid_type(serde::de::Unexpected::Bool(v), &self))
    }

    fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<T, E> {
        let unexpected = serde::de::Unexpected::Unsigned(v);
        T::from_u64(v).ok_or_else(|| {
            if T::INTEGER {
                E::invalid_value(unexpected, &self)
            } else {
                E::invalid_type(unexpected, &self)
            }
        })
    }

    fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<T, E> {
        let unexpected = serde::de::Unexpected::Signed(v);
        T::from_i64(v).ok_or_else(|| {
            if T::INTEGER {
                E::invalid_value(unexpected, &self)
            } else {
                E::invalid_type(unexpected, &self)
            }
        })
    }

    fn visit_str<E: serde::de::Error>(self, _v: &str) -> Result<T, E> {
        Err(refuse_str(&self))
    }
}

/// A JSON value buffered with every allocation charged to the [`DecodeBudget`] first:
/// the budgeted counterpart of serde's private `Content`, used where a derived
/// internally tagged impl buffers fields that arrive before the tag
/// ([`crate::ScopeSeed`]). Replayed through [`Buffered::into_de`] with the exact visits
/// the original input made (`visit_u64`/`visit_i64`/`visit_f64`, `visit_str`, ...).
#[derive(Debug, Clone, PartialEq)]
pub enum Buffered {
    Null,
    Bool(bool),
    I64(i64),
    U64(u64),
    F64(f64),
    Str(String),
    Seq(Vec<Buffered>),
    Map(Vec<(String, Buffered)>),
}

impl Buffered {
    /// A deserializer replaying this value, with the caller's error type.
    pub fn into_de<E: serde::de::Error>(self) -> BufferedDe<E> {
        BufferedDe {
            value: self,
            marker: std::marker::PhantomData,
        }
    }
}

/// Decodes any JSON value into a [`Buffered`], charging every allocation first and
/// counting nesting against [`META_MAX_DEPTH`].
pub struct BufferedSeed<'b, 'a>(pub &'b DecodeBudget<'a>);

impl<'de> serde::de::DeserializeSeed<'de> for BufferedSeed<'_, '_> {
    type Value = Buffered;

    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<Buffered, D::Error> {
        de.deserialize_any(self)
    }
}

impl<'de> serde::de::Visitor<'de> for BufferedSeed<'_, '_> {
    type Value = Buffered;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("any JSON value")
    }

    fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<Buffered, E> {
        Ok(Buffered::Bool(v))
    }

    fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Buffered, E> {
        Ok(Buffered::I64(v))
    }

    fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Buffered, E> {
        Ok(Buffered::U64(v))
    }

    fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Buffered, E> {
        Ok(Buffered::F64(v))
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Buffered, E> {
        self.0.count();
        self.0.charge::<E>(v.len())?;
        Ok(Buffered::Str(v.to_owned()))
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Buffered, E> {
        Ok(Buffered::Null)
    }

    fn visit_none<E: serde::de::Error>(self) -> Result<Buffered, E> {
        Ok(Buffered::Null)
    }

    fn visit_some<D: serde::Deserializer<'de>>(self, de: D) -> Result<Buffered, D::Error> {
        BufferedSeed(self.0).deserialize(de)
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<Buffered, A::Error> {
        let _guard = self.0.enter::<A::Error>()?;
        let mut out = Vec::new();
        while let Some(item) = seq.next_element_seed(BufferedSeed(self.0))? {
            charged_push::<_, A::Error>(self.0, &mut out, item)?;
        }
        Ok(Buffered::Seq(out))
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<Buffered, A::Error> {
        let _guard = self.0.enter::<A::Error>()?;
        let mut out = Vec::new();
        while let Some(key) = map.next_key_seed(StringSeed(self.0))? {
            let value = map.next_value_seed(BufferedSeed(self.0))?;
            charged_push::<_, A::Error>(self.0, &mut out, (key, value))?;
        }
        Ok(Buffered::Map(out))
    }
}

/// Replays a [`Buffered`] value (see [`Buffered::into_de`]).
pub struct BufferedDe<E> {
    value: Buffered,
    marker: std::marker::PhantomData<E>,
}

impl<'de, E: serde::de::Error> serde::de::IntoDeserializer<'de, E> for Buffered {
    type Deserializer = BufferedDe<E>;

    fn into_deserializer(self) -> BufferedDe<E> {
        self.into_de()
    }
}

impl<'de, E: serde::de::Error> serde::Deserializer<'de> for BufferedDe<E> {
    type Error = E;

    fn deserialize_any<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        match self.value {
            Buffered::Null => visitor.visit_unit(),
            Buffered::Bool(v) => visitor.visit_bool(v),
            Buffered::I64(v) => visitor.visit_i64(v),
            Buffered::U64(v) => visitor.visit_u64(v),
            Buffered::F64(v) => visitor.visit_f64(v),
            Buffered::Str(v) => visitor.visit_string(v),
            Buffered::Seq(items) => {
                let mut seq = serde::de::value::SeqDeserializer::<_, E>::new(items.into_iter());
                let value = visitor.visit_seq(&mut seq)?;
                seq.end()?;
                Ok(value)
            }
            Buffered::Map(entries) => {
                let mut map =
                    serde::de::value::MapDeserializer::<'de, _, E>::new(entries.into_iter());
                let value = visitor.visit_map(&mut map)?;
                map.end()?;
                Ok(value)
            }
        }
    }

    /// `null` is `None`, as serde_json does.
    fn deserialize_option<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        match self.value {
            Buffered::Null => visitor.visit_none(),
            _ => visitor.visit_some(self),
        }
    }

    serde::forward_to_deserialize_any! {
        char str string bytes byte_buf unit_struct newtype_struct tuple tuple_struct
        struct enum identifier ignored_any
    }

    // A buffered string replayed where another type is asked for is refused here with
    // a bounded message: a visitor's default `visit_str` would quote it whole.
    fn deserialize_bool<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        self.typed(visitor)
    }
    fn deserialize_i8<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        self.typed(visitor)
    }
    fn deserialize_i16<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        self.typed(visitor)
    }
    fn deserialize_i32<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        self.typed(visitor)
    }
    fn deserialize_i64<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        self.typed(visitor)
    }
    fn deserialize_i128<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        self.typed(visitor)
    }
    fn deserialize_u8<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        self.typed(visitor)
    }
    fn deserialize_u16<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        self.typed(visitor)
    }
    fn deserialize_u32<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        self.typed(visitor)
    }
    fn deserialize_u64<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        self.typed(visitor)
    }
    fn deserialize_u128<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        self.typed(visitor)
    }
    fn deserialize_f32<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        self.typed(visitor)
    }
    fn deserialize_f64<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        self.typed(visitor)
    }
    fn deserialize_unit<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        self.typed(visitor)
    }
    fn deserialize_seq<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        self.typed(visitor)
    }
    fn deserialize_map<V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        self.typed(visitor)
    }
}

impl<E: serde::de::Error> BufferedDe<E> {
    fn typed<'de, V: serde::de::Visitor<'de>>(self, visitor: V) -> Result<V::Value, E> {
        if matches!(self.value, Buffered::Str(_)) {
            return Err(refuse_str(&visitor));
        }
        serde::Deserializer::deserialize_any(self, visitor)
    }
}

/// Refuse a field seen twice, as derived `Deserialize` does.
pub fn once<T, E: serde::de::Error>(slot: &Option<T>, name: &'static str) -> Result<(), E> {
    if slot.is_some() {
        return Err(E::duplicate_field(name));
    }
    Ok(())
}

/// A required field.
pub fn need<T, E: serde::de::Error>(slot: Option<T>, name: &'static str) -> Result<T, E> {
    slot.ok_or_else(|| E::missing_field(name))
}
