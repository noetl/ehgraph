//! The on-disk format marker (clarification E9) and the marker-first metadata
//! decoders of the read-only path (piece 3, section 5.2 step 0).
//!
//! Every JSON file ehgraph writes into a data directory or a backup prefix carries
//! `"format": N`. A reader accepts a file only when
//!
//! 1. `format <= STORE_FORMAT` (a file with no `format` field predates the marker and
//!    is format 1), and
//! 2. the file decodes with **no field this build does not know** — the structs read
//!    through here are `#[serde(deny_unknown_fields)]`.
//!
//! # Why both halves
//!
//! An embedded instance rolls back with its host: taking noetl-server back one
//! release takes ehgraph back with it, onto a data directory the newer build wrote.
//! Before this marker the manifest and head files silently ignored fields they did
//! not know, so an older build would load a newer manifest, drop whatever the new
//! fields meant, and write it back without them. That is the EHDB #439 failure:
//! a reader that "falls back" instead of refusing.
//!
//! The marker makes a deliberate format change refuse cleanly with a message that
//! names the file and both formats. `deny_unknown_fields` catches the change that
//! forgot to bump it.
//!
//! # Rule for future changes
//!
//! Any change to a marked file's shape — a new field, even an optional one — bumps
//! [`STORE_FORMAT`], and the files that use it are written at the new format. Readers
//! before the bump then refuse the data directory rather than misreading it. Roll
//! forward, or restore a backup taken by the older build.
//! Change-log frames carry their own per-frame version (`frame.rs`) and are not
//! covered here.
//!
//! # Read-only decoding (5.2 step 0)
//!
//! The read-only path never builds a `serde_json::Value`. Pass 1 reads only the
//! `format` marker (every other key skipped with `IgnoredAny`), with the E9 messages
//! of [`decode_marked`]. Pass 2 then decodes:
//!
//! * `manifest.json` by streaming ([`select_manifest_entry`]): `parts` skipped one
//!   element at a time, `snapshots` visited one element at a time through the
//!   budget-aware `SnapshotMetaSeed`, every element dropped unless it is the selected
//!   one. A counting reader bounds each element and each top-level key/string (the
//!   spans that can grow serde_json's string scratch): above
//!   `MetadataAdmission::max_meta_bytes` it refuses with `MEMORY_BUDGET_EXCEEDED`;
//!   either way it charges the capacity bound of the scratch high-water mark
//!   ([`scratch_capacity_bound`]) to the budget and holds it until the pass ends.
//!   Memory is independent of the manifest's size.
//! * `meta.json` from an exact-size buffer the caller admitted ([`decode_meta_json`]).
//!   The section-4 check that follows borrows the decoded value (no uncharged copy).

use std::cell::Cell;
use std::fs::File;
use std::io::{self, BufReader, Read};
use std::path::Path;

use ehgraph_core::decode::{
    refuse_str, Charge, DecodeBudget, KeySeed, OptStringSeed, ScalarSeed, StringSeed,
};
use ehgraph_core::{EhError, ErrorCode};
use serde::de::{
    self, DeserializeOwned, DeserializeSeed, IgnoredAny, MapAccess, SeqAccess, Visitor,
};
use serde::Deserializer as _;
use serde_json::Value;

use crate::readonly::SnapshotSelector;
use crate::store::{check_manifest_entry, SnapshotMeta, SnapshotMetaFile, SnapshotMetaSeed};

/// The newest on-disk format this build reads.
///
/// | Format | Change |
/// |---|---|
/// | 1 | the MVP shape (no marker means 1) |
/// | 2 | a **compacted** namespace manifest: `floor_version` and `floor_snapshot` (C02, noetl/ehgraph#4) |
/// | 3 | snapshot `csr` metadata + `graph.csr`: a snapshot's `meta.json` (with `namespace`) and manifest entry carry a `csr` block, and the snapshot directory holds `graph.csr` |
///
/// A file is written at the lowest format that describes it: everything is format 1
/// except the manifest of a namespace that lists a snapshot with a `csr` block (3) or,
/// failing that, has been compacted (2), and the `meta.json` of a v3 snapshot (3). So a
/// format-2 build can open the data directory again once retention has dropped the
/// last CSR snapshot (the manifest is rewritten at 2).
pub const STORE_FORMAT: u32 = 3;

/// The format of a namespace manifest that has a compaction floor.
pub const COMPACTED_MANIFEST_FORMAT: u32 = 2;

/// The format of a manifest that lists at least one snapshot with a `csr` block, and
/// of every v3 snapshot `meta.json`.
pub const CSR_SNAPSHOT_FORMAT: u32 = 3;

/// The only `graph.csr` digest algorithm: the Linux fs-verity file digest with
/// SHA-256 and 4 KiB Merkle tree blocks, no salt (what `FS_IOC_MEASURE_VERITY` returns).
pub const CSR_DIGEST_ALG: &str = "fsverity-sha256-4k";

/// Reader buffer of the streaming manifest decode (5.2 step 0).
pub const MANIFEST_READ_BUFFER: u64 = 64 << 10;

/// Longest text (the file's path excluded) of any error a read-only metadata decode can
/// build. Proven by construction, not measured:
///
/// * no decode error quotes an untrusted string whole: a field or variant name is at
///   most `KEY_COPY_MAX` (64) bytes (`KeySeed` replaces a longer one, borrowed or
///   owned), a string where another type is expected is refused by `refuse_str`
///   without quoting it (every read-only visitor asks with `deserialize_any`, so
///   serde_json never builds that `invalid_type` itself), and other serde errors
///   (`invalid_value`/`invalid_type` of a number or bool, `missing_field`,
///   `duplicate_field`, syntax and EOF) carry fixed-size text;
/// * every validation message quotes an untrusted value through `store::shown`
///   (at most 80 bytes plus a length), and the damaged-entry detail is kept once
///   (`ManifestVisitor::damage`), never copied into the serde error;
/// * the longest fixed text is `unknown_field`'s list of the 11 `meta.json` field
///   names (~150 bytes) and the `EhError` wrappers (~350 bytes).
///
/// 2 KiB covers every message with ample room.
pub(crate) const META_ERROR_TEXT_MAX: u64 = 2 << 10;

/// Reserved up front by each read-only metadata decode, held until it returns, for
/// formatting its error: the serde error (`Box<ErrorImpl>` + message, built with
/// `to_string`, whose capacity can reach twice the length before it is boxed), the
/// damage detail, and the `EhError` message that quotes both plus `path` (again up to
/// twice its length while `format!` grows it). Four copies of the longest text plus
/// the path bound every allocation live at once.
pub(crate) fn error_reserve(path: &Path) -> u64 {
    4 * (META_ERROR_TEXT_MAX + path.as_os_str().len() as u64)
}

/// The `format` of a file written before the marker existed.
pub fn legacy_format() -> u32 {
    1
}

/// The value written into every marked file whose shape is unchanged since format 1.
pub fn current_format() -> u32 {
    1
}

/// Decode a marked JSON file, refusing a newer format or an unknown field (the
/// writable path).
///
/// `path` appears in every error so an operator can tell which file refused.
pub fn decode_marked<T: DeserializeOwned>(bytes: &[u8], path: &Path) -> Result<T, EhError> {
    let value: Value = serde_json::from_slice(bytes).map_err(|err| {
        EhError::unavailable(format!(
            "{} is not valid JSON ({err}); the data directory is damaged",
            path.display()
        ))
    })?;
    let format = match value.get("format") {
        None => legacy_format(),
        Some(Value::Number(n)) => n
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| bad_marker(path, &format!("{:?}", value.get("format"))))?,
        Some(other) => return Err(bad_marker(path, &format!("{:?}", Some(other)))),
    };
    check_format(format, path)?;
    serde_json::from_value(value).map_err(|err| not_understood(path, format, &err))
}

fn check_format(format: u32, path: &Path) -> Result<(), EhError> {
    if format > STORE_FORMAT {
        return Err(EhError::unavailable(format!(
            "{} is on-disk format {format}, newer than this build reads (format {STORE_FORMAT}). \
             It was written by a newer ehgraph. Refusing to open rather than ignore what this \
             build does not understand (E9). Roll forward, or restore a backup taken by this \
             version",
            path.display()
        )));
    }
    Ok(())
}

fn not_understood(path: &Path, format: u32, err: &dyn std::fmt::Display) -> EhError {
    EhError::unavailable(format!(
        "{} (format {format}) has content this build does not understand: {err}. Refusing \
         to open rather than drop it (E9). If a newer ehgraph wrote it without bumping \
         the format, roll forward",
        path.display()
    ))
}

fn bad_marker(path: &Path, shown: &str) -> EhError {
    EhError::unavailable(format!(
        "{} has an unreadable format marker {shown}; refusing to open (E9)",
        path.display()
    ))
}

// ---------------------------------------------------------------------------
// Budget plumbing

/// What the read-only metadata decoders charge: a reservation that can also give
/// bytes back (`crate::readonly::Reservation`).
pub(crate) trait MetaBudget: Charge {
    fn release(&self, bytes: u64);
}

/// A [`MetaBudget`] seen as a plain [`Charge`] (no trait-object upcasting at the MSRV).
struct AsCharge<'a>(&'a dyn MetaBudget);

impl Charge for AsCharge<'_> {
    fn try_charge(&self, bytes: u64) -> bool {
        self.0.try_charge(bytes)
    }
}

fn budget_exceeded(what: &str) -> EhError {
    EhError::new(
        ErrorCode::MemoryBudgetExceeded,
        format!("{what} exceeds the read-only memory budget (ReadOnlyOptions.budget)"),
    )
}

// ---------------------------------------------------------------------------
// Pass 1: the marker only

/// The `format` value as found, without trusting its type.
enum Marker {
    Num(u64),
    Bad(String),
}

struct MarkerValue;

impl<'de> DeserializeSeed<'de> for MarkerValue {
    type Value = Marker;

    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<Marker, D::Error> {
        de.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for MarkerValue {
    type Value = Marker;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a format number")
    }
    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Marker, E> {
        Ok(Marker::Num(v))
    }
    fn visit_i64<E: de::Error>(self, v: i64) -> Result<Marker, E> {
        Ok(u64::try_from(v).map_or_else(|_| Marker::Bad(v.to_string()), Marker::Num))
    }
    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Marker, E> {
        Ok(Marker::Bad(v.to_string()))
    }
    fn visit_bool<E: de::Error>(self, v: bool) -> Result<Marker, E> {
        Ok(Marker::Bad(v.to_string()))
    }
    fn visit_str<E: de::Error>(self, _v: &str) -> Result<Marker, E> {
        Ok(Marker::Bad("(a string)".into()))
    }
    fn visit_unit<E: de::Error>(self) -> Result<Marker, E> {
        Ok(Marker::Bad("null".into()))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Marker, A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(Marker::Bad("(a list)".into()))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Marker, A::Error> {
        while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
        Ok(Marker::Bad("(an object)".into()))
    }
}

/// A top-level object, every key but `format` skipped.
struct MarkerProbe;

impl<'de> DeserializeSeed<'de> for MarkerProbe {
    type Value = Option<Marker>;

    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        de.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for MarkerProbe {
    type Value = Option<Marker>;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a JSON object")
    }

    fn visit_str<E: de::Error>(self, _v: &str) -> Result<Self::Value, E> {
        Err(refuse_str(&self))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut marker = None;
        while let Some(key) = map.next_key_seed(KeySeed)? {
            if key.as_str() == "format" {
                if marker.is_some() {
                    return Err(de::Error::duplicate_field("format"));
                }
                marker = Some(map.next_value_seed(MarkerValue)?);
            } else {
                map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(marker)
    }
}

/// Turn the probed marker into a format, with [`decode_marked`]'s E9 messages.
fn marker_format(marker: Option<Marker>, path: &Path) -> Result<u32, EhError> {
    let format = match marker {
        None => legacy_format(),
        Some(Marker::Num(n)) => u32::try_from(n).map_err(|_| bad_marker(path, &n.to_string()))?,
        Some(Marker::Bad(shown)) => return Err(bad_marker(path, &shown)),
    };
    check_format(format, path)?;
    Ok(format)
}

fn damaged_json(path: &Path, err: &serde_json::Error) -> EhError {
    EhError::unavailable(format!(
        "{} is not valid JSON ({err}); the data directory is damaged",
        path.display()
    ))
}

// ---------------------------------------------------------------------------
// The counting reader (entry admission and scratch high-water, R8-P3-01, R9-P2-01)

/// Why the counting reader stopped the decode.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Over {
    /// A span exceeded `max_meta_bytes`.
    Limit,
    /// A high-water charge did not fit the budget.
    Budget,
}

/// A minimal JSON lexer over the bytes serde_json consumes, tracking only what can
/// grow serde_json's internal `scratch` buffer:
///
/// * a string token is unescaped into `scratch` (always with `from_reader`; with
///   `from_slice` only when it contains an escape), so `scratch` holds at most the
///   string's raw length;
/// * an ignored value (`IgnoredAny`, also inside `parts` and unknown scope fields)
///   keeps one byte per open container in `scratch` as its stack, so `scratch` holds
///   at most the nesting depth;
/// * numbers never use it (no `arbitrary_precision`/`float_roundtrip` features).
///
/// So `scratch <= max(current string's raw length, nesting depth)` at every byte,
/// whatever the visitors do, in pass 1 and pass 2 alike (R9-P2-01 follow-up: the
/// marker pass and any value outside an armed span are bounded too).
#[derive(Clone, Copy, Default)]
struct Lex {
    in_str: bool,
    escape: bool,
    /// Raw bytes of the current string token so far (quotes included).
    str_len: u64,
    /// Whether the current string token contains an escape (`from_slice` only copies
    /// such strings into `scratch`).
    str_escaped: bool,
    depth: u64,
}

impl Lex {
    /// Consume one byte; return the scratch bound at this byte. With `escaped_only`
    /// (slice input), unescaped strings are borrowed and do not count.
    fn step(&mut self, b: u8, escaped_only: bool) -> u64 {
        if self.in_str {
            self.str_len += 1;
            if self.escape {
                self.escape = false;
            } else if b == b'\\' {
                self.escape = true;
                self.str_escaped = true;
            } else if b == b'"' {
                self.in_str = false;
            }
        } else {
            match b {
                b'"' => {
                    self.in_str = true;
                    self.escape = false;
                    self.str_escaped = false;
                    self.str_len = 1;
                }
                b'[' | b'{' => self.depth += 1,
                b']' | b'}' => self.depth = self.depth.saturating_sub(1),
                _ => {}
            }
        }
        let string = if escaped_only && !self.str_escaped {
            0
        } else {
            self.str_len
        };
        // `str_len` keeps the last token's length after it closed; that is still an
        // upper bound of what that token left in `scratch` (its capacity persists).
        string.max(self.depth)
    }
}

/// The heap capacity serde_json's `scratch: Vec<u8>` can reach when its length never
/// exceeds `len`. serde_json only grows it with `push`/`extend_from_slice` (amortized
/// growth, never an exact-size `reserve_exact` and never `shrink`), and `RawVec`'s
/// amortized growth sets `new_cap = max(2 * cap, required, 8)` where `cap < required`
/// (it grows only when full), so `new_cap <= max(2 * required, 8)`. Capacity is
/// monotone and `required <= len` at every growth, hence `capacity <= max(2 * len, 8)`
/// (`0` while nothing was ever pushed). This bound — not the length — is what is
/// charged (R2-P1-2).
pub(crate) fn scratch_capacity_bound(len: u64) -> u64 {
    if len == 0 {
        0
    } else {
        len.saturating_mul(2).max(8)
    }
}

/// The most `scratch` serde_json's `from_slice` deserializer can grow to while
/// decoding `bytes`: the raw length of the longest string that contains an escape, or
/// the deepest nesting, whichever is larger (see [`Lex`]). A linear scan, no
/// allocation, so it can be charged before decoding (meta.json, 5.2 step 0).
pub(crate) fn slice_scratch_bound(bytes: &[u8]) -> u64 {
    let mut lex = Lex::default();
    let mut high = 0u64;
    for &b in bytes {
        high = high.max(lex.step(b, true));
    }
    high
}

/// Shared between the counting reader and the pass-2 visitors.
struct Spans<'b> {
    budget: &'b dyn MetaBudget,
    limit: Option<u64>,
    /// Bytes handed to serde_json so far.
    total: Cell<u64>,
    /// A span is requested; it starts at the next byte that is not whitespace, `,`
    /// or `:`.
    armed: Cell<bool>,
    start: Cell<Option<u64>>,
    /// The scratch lexer (always on).
    lex: Cell<Lex>,
    /// Scratch bytes charged so far: the capacity bound of the high-water length.
    high_water: Cell<u64>,
    over: Cell<Option<Over>>,
    /// A `DecodeBudget` charge did not fit.
    charge_failed: Cell<bool>,
    /// Bytes charged through [`Charge for Spans`] (decoded values) and not yet given
    /// back: what a failed pass releases, and what a successful one hands on.
    net: Cell<u64>,
    /// Largest scratch bound seen (the scratch high-water; tests).
    largest: Cell<u64>,
}

impl<'b> Spans<'b> {
    fn new(budget: &'b dyn MetaBudget, limit: Option<u64>) -> Self {
        Self {
            budget,
            limit,
            total: Cell::new(0),
            armed: Cell::new(false),
            start: Cell::new(None),
            lex: Cell::new(Lex::default()),
            high_water: Cell::new(0),
            over: Cell::new(None),
            charge_failed: Cell::new(false),
            net: Cell::new(0),
            largest: Cell::new(0),
        }
    }

    /// Give back `bytes` of decoded-value charges.
    fn release(&self, bytes: u64) {
        self.net.set(self.net.get() - bytes);
        self.budget.release(bytes);
    }

    fn arm(&self) {
        self.armed.set(true);
        self.start.set(None);
    }

    fn disarm(&self) {
        self.armed.set(false);
        self.start.set(None);
    }

    /// Account one byte handed to serde_json, **before** serde_json sees it (so before
    /// it can grow `scratch` by it).
    fn byte(&self, b: u8) -> io::Result<()> {
        let at = self.total.get();
        self.total.set(at + 1);
        // 1. serde_json's scratch: always bounded, armed or not (pass 1 included).
        let mut lex = self.lex.get();
        let scratch = lex.step(b, false);
        self.lex.set(lex);
        if scratch > self.largest.get() {
            self.largest.set(scratch);
        }
        // Under a limit a longer token or a deeper nesting is over admission.
        if self.limit.is_some_and(|limit| scratch > limit) {
            return Err(self.over(Over::Limit));
        }
        // In both modes the capacity bound of the high-water length (not the length:
        // `Vec` growth can double it) is charged as it grows, before serde_json sees
        // the byte, and held until the pass's `Deserializer` (and its scratch `Vec`)
        // is dropped.
        let charged = self.high_water.get();
        let need = scratch_capacity_bound(scratch);
        if need > charged {
            if !self.budget.try_charge(need - charged) {
                return Err(self.over(Over::Budget));
            }
            self.high_water.set(need);
        }
        // 2. Entry admission: an armed span (a snapshot element, a `parts` element,
        //    a top-level key or value) above `limit`.
        let Some(limit) = self.limit else {
            return Ok(());
        };
        if !self.armed.get() {
            return Ok(());
        }
        let start = match self.start.get() {
            Some(start) => start,
            None if matches!(b, b' ' | b'\t' | b'\n' | b'\r' | b',' | b':') => return Ok(()),
            None => {
                self.start.set(Some(at));
                at
            }
        };
        if at + 1 - start > limit {
            return Err(self.over(Over::Limit));
        }
        Ok(())
    }

    fn over(&self, why: Over) -> io::Error {
        self.over.set(Some(why));
        io::Error::other(match why {
            Over::Limit => "metadata span above max_meta_bytes",
            Over::Budget => "metadata scratch above the budget",
        })
    }
}

impl Charge for Spans<'_> {
    fn try_charge(&self, bytes: u64) -> bool {
        let ok = self.budget.try_charge(bytes);
        if ok {
            self.net.set(self.net.get() + bytes);
        } else {
            self.charge_failed.set(true);
        }
        ok
    }
}

struct Counting<'s, 'b, R> {
    inner: R,
    spans: &'s Spans<'b>,
}

impl<R: Read> Read for Counting<'_, '_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        for &b in &buf[..n] {
            self.spans.byte(b)?;
        }
        Ok(n)
    }
}

/// `Read` by `pread` from a fixed start, so each pass restarts at offset 0 without
/// sharing the fd's file position.
struct PreadReader<'f> {
    file: &'f File,
    pos: u64,
}

impl Read for PreadReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        #[cfg(unix)]
        let n = {
            use std::os::unix::fs::FileExt;
            self.file.read_at(buf, self.pos)?
        };
        #[cfg(windows)]
        let n = {
            use std::os::windows::fs::FileExt;
            self.file.seek_read(buf, self.pos)?
        };
        self.pos += n as u64;
        Ok(n)
    }
}

// ---------------------------------------------------------------------------
// Pass 2: the selective manifest visitor

/// What the streaming manifest decode keeps.
#[derive(Debug)]
pub(crate) struct ManifestSelection {
    pub namespace: String,
    /// The selected entry, if any matched.
    pub entry: Option<SnapshotMeta>,
    /// Bytes still charged to the budget for what this selection owns (the entry and
    /// the decoded strings); the caller releases them when it drops the selection.
    pub held_charge: u64,
    /// Largest counted span (the scratch high-water; asserted by tests).
    #[cfg_attr(not(test), allow(dead_code))]
    pub largest_span: u64,
}

const MANIFEST_FIELDS: &[&str] = &[
    "format",
    "version",
    "namespace",
    "parts",
    "snapshots",
    "floor_version",
    "floor_snapshot",
];

struct ManifestVisitor<'s, 'b> {
    spans: &'s Spans<'b>,
    select: &'s SnapshotSelector,
    format: u32,
    /// The first damage found inside an element (format or canonical relations).
    damage: &'s Cell<Option<String>>,
}

#[derive(Default)]
struct Selected {
    entry: Option<SnapshotMeta>,
    charge: u64,
}

impl<'de> Visitor<'de> for ManifestVisitor<'_, '_> {
    type Value = (u64, String, u64, Selected, u64);

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a namespace manifest object")
    }

    fn visit_str<E: de::Error>(self, _v: &str) -> Result<Self::Value, E> {
        Err(refuse_str(&self))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let spans = self.spans;
        let strings = DecodeBudget::new(spans);
        let mut seen_format = false;
        let mut version: Option<u64> = None;
        let mut namespace: Option<String> = None;
        let mut parts_seen = false;
        let mut selected: Option<Selected> = None;
        let mut floor_version: Option<u64> = None;
        let mut floor_snapshot: Option<Option<String>> = None;
        loop {
            spans.arm();
            let key = map.next_key_seed(KeySeed)?;
            spans.disarm();
            let Some(key) = key else { break };
            // Every top-level value is read inside an armed span, so a value of the
            // wrong type (which serde_json buffers to report it) is admitted like any
            // token. `parts`/`snapshots` re-arm per element: a list's own span only
            // covers its `[`, a non-list value is covered whole.
            spans.arm();
            let step: Result<(), A::Error> = match key.as_str() {
                "format" => {
                    if seen_format {
                        Err(de::Error::duplicate_field("format"))
                    } else {
                        seen_format = true;
                        map.next_value::<IgnoredAny>().map(drop)
                    }
                }
                "version" => ehgraph_core::decode::once::<_, A::Error>(&version, "version")
                    .and_then(|()| {
                        map.next_value_seed(ScalarSeed::new())
                            .map(|v| version = Some(v))
                    }),
                "namespace" => ehgraph_core::decode::once::<_, A::Error>(&namespace, "namespace")
                    .and_then(|()| {
                        map.next_value_seed(StringSeed(&strings))
                            .map(|v| namespace = Some(v))
                    }),
                "parts" => {
                    if parts_seen {
                        Err(de::Error::duplicate_field("parts"))
                    } else {
                        parts_seen = true;
                        map.next_value_seed(SkipElements { spans })
                    }
                }
                "snapshots" => {
                    if selected.is_some() {
                        Err(de::Error::duplicate_field("snapshots"))
                    } else {
                        map.next_value_seed(SelectElements {
                            spans,
                            select: self.select,
                            format: self.format,
                            damage: self.damage,
                        })
                        .map(|v| selected = Some(v))
                    }
                }
                "floor_version" => {
                    ehgraph_core::decode::once::<_, A::Error>(&floor_version, "floor_version")
                        .and_then(|()| {
                            map.next_value_seed(ScalarSeed::new())
                                .map(|v| floor_version = Some(v))
                        })
                }
                "floor_snapshot" => {
                    ehgraph_core::decode::once::<_, A::Error>(&floor_snapshot, "floor_snapshot")
                        .and_then(|()| {
                            map.next_value_seed(OptStringSeed(&strings))
                                .map(|v| floor_snapshot = Some(v))
                        })
                }
                other => Err(de::Error::unknown_field(other, MANIFEST_FIELDS)),
            };
            spans.disarm();
            step?;
        }
        if !parts_seen {
            return Err(de::Error::missing_field("parts"));
        }
        Ok((
            ehgraph_core::decode::need::<_, A::Error>(version, "version")?,
            ehgraph_core::decode::need::<_, A::Error>(namespace, "namespace")?,
            floor_version.unwrap_or(0),
            ehgraph_core::decode::need::<_, A::Error>(selected, "snapshots")?,
            strings.charged(),
        ))
    }
}

/// `parts`: each element skipped with `IgnoredAny` inside its own counted span.
struct SkipElements<'s, 'b> {
    spans: &'s Spans<'b>,
}

impl<'de> DeserializeSeed<'de> for SkipElements<'_, '_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<(), D::Error> {
        de.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for SkipElements<'_, '_> {
    type Value = ();

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a list")
    }

    fn visit_str<E: de::Error>(self, _v: &str) -> Result<(), E> {
        Err(refuse_str(&self))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        loop {
            self.spans.arm();
            let item = seq.next_element::<IgnoredAny>();
            self.spans.disarm();
            if item?.is_none() {
                return Ok(());
            }
        }
    }
}

/// The serde error of a damaged entry (the detail is in `ManifestVisitor::damage`).
const ENTRY_DAMAGED: &str = "a snapshot entry is damaged";

/// `snapshots`: each element decoded by `SnapshotMetaSeed` inside its own counted
/// span, then kept or dropped (its charge released).
struct SelectElements<'s, 'b> {
    spans: &'s Spans<'b>,
    select: &'s SnapshotSelector,
    format: u32,
    damage: &'s Cell<Option<String>>,
}

impl<'de> DeserializeSeed<'de> for SelectElements<'_, '_> {
    type Value = Selected;

    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<Selected, D::Error> {
        de.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for SelectElements<'_, '_> {
    type Value = Selected;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a list of snapshot entries")
    }

    fn visit_str<E: de::Error>(self, _v: &str) -> Result<Selected, E> {
        Err(refuse_str(&self))
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Selected, A::Error> {
        let spans = self.spans;
        let mut kept = Selected::default();
        loop {
            let budget = DecodeBudget::new(spans);
            spans.arm();
            let item = seq.next_element_seed(SnapshotMetaSeed {
                budget: &budget,
                file: false,
            });
            spans.disarm();
            let item = match item {
                Ok(item) => item,
                Err(err) => {
                    spans.release(budget.charged());
                    if budget.too_deep() {
                        self.damage.set(Some(err.to_string()));
                    }
                    return Err(err);
                }
            };
            let Some(file) = item else { break };
            let entry = file.into_entry();
            let charge = budget.charged();
            // Format rules of every entry (section 4), checked as it streams by: the
            // same function the writable manifest reader applies.
            // The (bounded) problem is kept once, in `damage`, for `classify`'s message;
            // the serde error only signals the stop and carries no copy of it.
            // Every charge below is released only after the value it covers is freed
            // (never before: the bytes would be live but uncharged while the error is
            // built; codex review r4, P1).
            if let Err(problem) = check_manifest_entry(self.format, &entry) {
                drop(entry);
                spans.release(charge);
                self.damage.set(Some(problem));
                return Err(de::Error::custom(ENTRY_DAMAGED));
            }
            let keep = match self.select {
                SnapshotSelector::Id(id) => {
                    if entry.snapshot_id == *id && kept.entry.is_some() {
                        drop(entry);
                        spans.release(charge);
                        self.damage.set(Some(format!(
                            "snapshot {} is listed twice",
                            crate::store::shown(id)
                        )));
                        return Err(de::Error::custom(ENTRY_DAMAGED));
                    }
                    entry.snapshot_id == *id
                }
                SnapshotSelector::LatestFull => entry.full,
            };
            if keep {
                let replaced = std::mem::replace(
                    &mut kept,
                    Selected {
                        entry: Some(entry),
                        charge,
                    },
                );
                let replaced_charge = if replaced.entry.is_some() {
                    replaced.charge
                } else {
                    0
                };
                drop(replaced);
                spans.release(replaced_charge);
            } else {
                drop(entry);
                spans.release(charge);
            }
        }
        Ok(kept)
    }
}

/// Stream `manifest.json` (an open, `fstat`ed regular file) and return the entry
/// `select` names (5.2 step 0). Reserves `64 KiB` for the reader while it reads; the
/// capacity bound of serde_json's scratch high-water ([`scratch_capacity_bound`]) is
/// charged as it grows and released when each pass ends (with `Some(limit)` the
/// scratch length is also capped at `limit`). The selected
/// entry's charge stays reserved ([`ManifestSelection::entry_charge`]).
///
/// Errors: a newer format or an unknown field → E9 refusal; an element or top-level
/// token above `limit` or a charge that does not fit → `MEMORY_BUDGET_EXCEEDED`
/// (admission, never damage); anything else → damaged.
pub(crate) fn select_manifest_entry(
    file: &File,
    path: &Path,
    select: &SnapshotSelector,
    limit: Option<u64>,
    budget: &dyn MetaBudget,
) -> Result<ManifestSelection, EhError> {
    // The reader buffer and the error-formatting envelope ([`error_reserve`]);
    // serde_json's scratch is charged by the counting reader.
    let reserved = MANIFEST_READ_BUFFER + error_reserve(path);
    if !budget.try_charge(reserved) {
        return Err(budget_exceeded(&format!("reading {}", path.display())));
    }
    let result = select_with_reserved(file, path, select, limit, budget);
    budget.release(reserved);
    result
}

fn select_with_reserved(
    file: &File,
    path: &Path,
    select: &SnapshotSelector,
    limit: Option<u64>,
    budget: &dyn MetaBudget,
) -> Result<ManifestSelection, EhError> {
    // Pass 1: the marker. Same spans as pass 2, so pass 1 is bounded the same way.
    let format = {
        let spans = Spans::new(budget, limit);
        let reader = Counting {
            inner: BufReader::with_capacity(
                MANIFEST_READ_BUFFER as usize,
                PreadReader { file, pos: 0 },
            ),
            spans: &spans,
        };
        let mut de = serde_json::Deserializer::from_reader(reader);
        let probed = MarkerProbe
            .deserialize(&mut de)
            .and_then(|m| de.end().map(|()| m));
        drop(de);
        budget.release(spans.high_water.get());
        let marker = probed.map_err(|err| classify(&spans, path, &err, None))?;
        marker_format(marker, path)?
    };
    // Pass 2: the selective visitor, restarted at offset 0.
    let spans = Spans::new(budget, limit);
    let damage = Cell::new(None);
    let reader = Counting {
        inner: BufReader::with_capacity(
            MANIFEST_READ_BUFFER as usize,
            PreadReader { file, pos: 0 },
        ),
        spans: &spans,
    };
    let mut de = serde_json::Deserializer::from_reader(reader);
    let decoded = de
        .deserialize_any(ManifestVisitor {
            spans: &spans,
            select,
            format,
            damage: &damage,
        })
        .and_then(|v| de.end().map(|()| v));
    drop(de);
    budget.release(spans.high_water.get());
    let (version, namespace, floor_version, selected, strings_charge) = match decoded {
        Ok(v) => v,
        Err(err) => {
            // Whatever was decoded (the namespace, a kept entry) is dropped with the
            // error: give back every charge still held for it.
            spans.release(spans.net.get());
            let damage = damage.take();
            return Err(classify(&spans, path, &err, Some((format, damage))));
        }
    };
    let _ = (version, floor_version);
    debug_assert_eq!(spans.net.get(), selected.charge + strings_charge);
    Ok(ManifestSelection {
        namespace,
        entry: selected.entry,
        held_charge: spans.net.get(),
        largest_span: spans.largest.get(),
    })
}

/// Map a failed streaming decode to admission (budget), E9 or damage.
fn classify(
    spans: &Spans<'_>,
    path: &Path,
    err: &serde_json::Error,
    pass2: Option<(u32, Option<String>)>,
) -> EhError {
    match spans.over.get() {
        Some(Over::Limit) => {
            return EhError::new(
                ErrorCode::MemoryBudgetExceeded,
                format!(
                    "{}: a manifest snapshot entry, element or token exceeds \
                     ReadOnlyOptions.metadata.max_meta_bytes ({} bytes)",
                    path.display(),
                    spans.limit.unwrap_or(0)
                ),
            )
        }
        Some(Over::Budget) => return budget_exceeded(&format!("decoding {}", path.display())),
        None => {}
    }
    if spans.charge_failed.get() {
        return budget_exceeded(&format!("decoding {}", path.display()));
    }
    match pass2 {
        Some((_, Some(damage))) => {
            EhError::unavailable(format!("{} is damaged: {damage}", path.display()))
        }
        // A syntax, EOF or I/O error is damage; a well-formed document with an
        // unknown or mistyped field is the E9 refusal.
        Some((format, None)) if err.is_data() => not_understood(path, format, err),
        _ => damaged_json(path, err),
    }
}

/// Decode an admitted `meta.json` (`bytes` is the whole file, read into an exact-size
/// buffer the caller reserved): pass 1 the marker, pass 2 the budget-aware
/// `SnapshotMetaSeed`, then the section-4 rules ([`SnapshotMetaFile::check`]).
/// Every allocation of the decoded value is charged to `budget` first; on success it
/// stays charged (the caller's reservation owns it), on failure it is released.
///
/// serde_json's string scratch is charged too, before decoding: [`slice_scratch_bound`]
/// (the longest escaped string or the deepest nesting, found by a linear scan of the
/// admitted bytes) is reserved for both passes and released afterwards.
pub(crate) fn decode_meta_json(
    bytes: &[u8],
    path: &Path,
    budget: &dyn MetaBudget,
) -> Result<SnapshotMetaFile, EhError> {
    // Plus the error-formatting envelope ([`error_reserve`]).
    let scratch = scratch_capacity_bound(slice_scratch_bound(bytes));
    let reserved = scratch.saturating_add(error_reserve(path));
    if !budget.try_charge(reserved) {
        return Err(budget_exceeded(&format!(
            "decoding {} ({scratch} bytes of string scratch)",
            path.display()
        )));
    }
    let result = decode_meta_json_reserved(bytes, path, budget);
    budget.release(reserved);
    result
}

fn decode_meta_json_reserved(
    bytes: &[u8],
    path: &Path,
    budget: &dyn MetaBudget,
) -> Result<SnapshotMetaFile, EhError> {
    let marker = {
        let mut de = serde_json::Deserializer::from_slice(bytes);
        MarkerProbe
            .deserialize(&mut de)
            .and_then(|m| de.end().map(|()| m))
            .map_err(|err| damaged_json(path, &err))?
    };
    let format = marker_format(marker, path)?;
    let charge = AsCharge(budget);
    let decode = DecodeBudget::new(&charge);
    let mut de = serde_json::Deserializer::from_slice(bytes);
    let meta = SnapshotMetaSeed {
        budget: &decode,
        file: true,
    }
    .deserialize(&mut de)
    .and_then(|m| de.end().map(|()| m));
    // On any failure the partly decoded value is dropped, so what it charged is given
    // back; only a successful decode hands its charge on to the caller.
    let refuse = |err: EhError| {
        budget.release(decode.charged());
        Err(err)
    };
    let meta = match meta {
        Ok(meta) => meta,
        Err(_) if decode.exceeded() => {
            return refuse(budget_exceeded(&format!("decoding {}", path.display())))
        }
        Err(err) if decode.too_deep() || !err.is_data() => return refuse(damaged_json(path, &err)),
        Err(err) => return refuse(not_understood(path, format, &err)),
    };
    if let Err(detail) = meta.check() {
        drop(meta);
        return refuse(EhError::unavailable(format!(
            "{} is damaged: {detail}",
            path.display()
        )));
    }
    Ok(meta)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use std::io::Write;

    #[derive(Debug, Deserialize, PartialEq)]
    #[serde(deny_unknown_fields)]
    struct Probe {
        #[serde(default = "legacy_format")]
        format: u32,
        a: u64,
    }

    fn decode(text: &str) -> Result<Probe, EhError> {
        decode_marked(text.as_bytes(), Path::new("probe.json"))
    }

    #[test]
    fn unmarked_file_is_format_one() {
        assert_eq!(decode(r#"{"a":1}"#).unwrap(), Probe { format: 1, a: 1 });
    }

    #[test]
    fn current_format_reads() {
        let text = format!(r#"{{"format":{STORE_FORMAT},"a":2}}"#);
        assert_eq!(decode(&text).unwrap().a, 2);
    }

    #[test]
    fn newer_format_refuses_and_names_the_file() {
        let text = format!(r#"{{"format":{},"a":2}}"#, STORE_FORMAT + 1);
        let err = decode(&text).unwrap_err();
        assert!(err.message.contains("probe.json"), "{}", err.message);
        assert!(
            err.message.contains("newer than this build"),
            "{}",
            err.message
        );
    }

    #[test]
    fn unknown_field_refuses_even_at_the_current_format() {
        let err = decode(r#"{"format":1,"a":2,"added_later":true}"#).unwrap_err();
        assert!(
            err.message.contains("does not understand"),
            "{}",
            err.message
        );
        assert!(err.message.contains("added_later"), "{}", err.message);
    }

    #[test]
    fn non_numeric_marker_refuses() {
        assert!(decode(r#"{"format":"2","a":2}"#).is_err());
        assert!(decode(r#"{"format":-1,"a":2}"#).is_err());
    }

    #[test]
    fn invalid_json_is_damage_not_a_format_question() {
        let err = decode("{\"a\":").unwrap_err();
        assert!(err.message.contains("not valid JSON"), "{}", err.message);
    }

    /// A budget with a cap that records its high-water use.
    struct TestBudget {
        cap: u64,
        used: Cell<u64>,
        peak: Cell<u64>,
    }

    impl TestBudget {
        fn new(cap: u64) -> Self {
            Self {
                cap,
                used: Cell::new(0),
                peak: Cell::new(0),
            }
        }
    }

    impl Charge for TestBudget {
        fn try_charge(&self, bytes: u64) -> bool {
            let next = self.used.get().saturating_add(bytes);
            if next > self.cap {
                return false;
            }
            self.used.set(next);
            self.peak.set(self.peak.get().max(next));
            true
        }
    }

    impl MetaBudget for TestBudget {
        fn release(&self, bytes: u64) {
            self.used.set(self.used.get() - bytes);
        }
    }

    fn entry(id: &str, version: u64, full: bool, scope: &str) -> String {
        format!(
            r#"{{"snapshot_id":"{id}","graph_version":{version},"scope":{scope},"nodes":1,"edges":0,"bytes":10,"created_at_ms":5,"full":{full}}}"#
        )
    }

    fn manifest_file(text: &str) -> (tempfile::TempDir, File, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("manifest.json");
        File::create(&path)
            .unwrap()
            .write_all(text.as_bytes())
            .unwrap();
        let file = File::open(&path).unwrap();
        (dir, file, path)
    }

    fn select(
        text: &str,
        sel: SnapshotSelector,
        limit: Option<u64>,
        cap: u64,
    ) -> (Result<ManifestSelection, EhError>, TestBudget) {
        let (_dir, file, path) = manifest_file(text);
        let budget = TestBudget::new(cap);
        let out = select_manifest_entry(&file, &path, &sel, limit, &budget);
        (out, budget)
    }

    fn manifest(format: u32, entries: &[String], parts: usize) -> String {
        let parts: Vec<String> = (0..parts)
            .map(|i| format!(r#"{{"seq":{i},"file":"part-{i}.log","first_version":1,"last_version":1,"records":1,"bytes":1,"sealed_at_ms":1}}"#))
            .collect();
        format!(
            r#"{{"format":{format},"version":7,"namespace":"a","parts":[{}],"snapshots":[{}]}}"#,
            parts.join(","),
            entries.join(",")
        )
    }

    #[test]
    fn selects_by_id_and_latest_full_and_releases_the_rest() {
        let full = r#"{"kind":"full"}"#;
        let khop = r#"{"kind":"khop","seeds":["x"],"k":1}"#;
        let text = manifest(
            1,
            &[
                entry("snap-1-1", 1, true, full),
                entry("snap-2-2", 2, false, khop),
                entry("snap-3-3", 3, true, full),
            ],
            3,
        );
        let (out, budget) = select(&text, SnapshotSelector::LatestFull, Some(1 << 20), 8 << 20);
        let out = out.unwrap();
        assert_eq!(out.entry.as_ref().unwrap().snapshot_id, "snap-3-3");
        assert_eq!(out.namespace, "a");
        // Only the kept entry stays charged (the namespace string is charged too).
        assert_eq!(budget.used.get(), out.held_charge);
        assert!(out.held_charge > 0);
        let (out, _) = select(
            &text,
            SnapshotSelector::Id("snap-2-2".into()),
            None,
            8 << 20,
        );
        assert_eq!(out.unwrap().entry.unwrap().snapshot_id, "snap-2-2");
        let (out, _) = select(
            &text,
            SnapshotSelector::Id("snap-9-9".into()),
            None,
            8 << 20,
        );
        assert!(out.unwrap().entry.is_none());
    }

    #[test]
    fn duplicate_selected_id_is_damage() {
        let full = r#"{"kind":"full"}"#;
        let text = manifest(
            1,
            &[
                entry("snap-1-1", 1, true, full),
                entry("snap-1-1", 1, true, full),
            ],
            0,
        );
        let (out, _) = select(
            &text,
            SnapshotSelector::Id("snap-1-1".into()),
            None,
            8 << 20,
        );
        let err = out.unwrap_err();
        assert_eq!(err.code, ErrorCode::Unavailable);
        assert!(
            err.message.contains("damaged") && err.message.contains("twice"),
            "{}",
            err.message
        );
    }

    #[test]
    fn manifest_marker_rules() {
        let (out, _) = select(
            &manifest(STORE_FORMAT + 1, &[], 0),
            SnapshotSelector::LatestFull,
            None,
            8 << 20,
        );
        assert!(out.unwrap_err().message.contains("newer than this build"));
        let text =
            r#"{"format":1,"version":1,"namespace":"a","parts":[],"snapshots":[],"added":1}"#;
        let (out, _) = select(text, SnapshotSelector::LatestFull, None, 8 << 20);
        let err = out.unwrap_err();
        assert!(
            err.message.contains("does not understand") && err.message.contains("added"),
            "{}",
            err.message
        );
        let (out, _) = select(
            "{\"format\":1,",
            SnapshotSelector::LatestFull,
            None,
            8 << 20,
        );
        assert!(out.unwrap_err().message.contains("not valid JSON"));
    }

    #[test]
    fn csr_block_needs_format_three_and_canonical_entries() {
        let csr = format!(
            r#"{{"snapshot_id":"snap-1-1","graph_version":1,"scope":{{"kind":"full"}},"nodes":1,"edges":0,"bytes":10,"created_at_ms":5,"full":true,"csr":{{"layout":1,"bytes":704,"digest_alg":"{CSR_DIGEST_ALG}","csr_digest":"{h}","nodes_digest":"{h}","edges_digest":"{h}"}}}}"#,
            h = "ab".repeat(32)
        );
        let (out, _) = select(
            &manifest(2, std::slice::from_ref(&csr), 0),
            SnapshotSelector::LatestFull,
            None,
            8 << 20,
        );
        assert!(out.unwrap_err().message.contains("csr block"));
        let (out, _) = select(
            &manifest(3, &[csr], 0),
            SnapshotSelector::LatestFull,
            None,
            8 << 20,
        );
        assert!(out.unwrap().entry.unwrap().csr.is_some());
        // full = true with a non-Full scope is refused in a format-3 manifest.
        let bad = entry(
            "snap-1-1",
            1,
            true,
            r#"{"kind":"khop","seeds":["x"],"k":1}"#,
        );
        let (out, _) = select(
            &manifest(3, &[bad], 0),
            SnapshotSelector::LatestFull,
            None,
            8 << 20,
        );
        assert!(out.unwrap_err().message.contains("full = true"));
    }

    #[test]
    fn entry_admission_is_a_budget_refusal_not_damage() {
        let full = r#"{"kind":"full"}"#;
        let one = entry("snap-1-1", 1, true, full);
        let limit = one.len() as u64;
        let (out, _) = select(
            &manifest(1, std::slice::from_ref(&one), 2),
            SnapshotSelector::LatestFull,
            Some(limit),
            8 << 20,
        );
        assert!(out.is_ok(), "an entry of exactly `limit` bytes decodes");
        let (out, _) = select(
            &manifest(1, &[one], 2),
            SnapshotSelector::LatestFull,
            Some(limit - 1),
            8 << 20,
        );
        let err = out.unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryBudgetExceeded, "{}", err.message);
        assert!(err.message.contains("max_meta_bytes"), "{}", err.message);
    }

    #[test]
    fn scratch_high_water_is_held_until_the_pass_ends() {
        let big_scope = format!(
            r#"{{"kind":"khop","seeds":["{}"],"k":1}}"#,
            "s".repeat(200_000)
        );
        let mut entries = vec![entry("snap-1-1", 1, false, &big_scope)];
        for i in 2..200 {
            entries.push(entry(
                &format!("snap-{i}-{i}"),
                i,
                true,
                r#"{"kind":"full"}"#,
            ));
        }
        let text = manifest(1, &entries, 100);
        let (out, budget) = select(&text, SnapshotSelector::LatestFull, None, 64 << 20);
        let out = out.unwrap();
        assert!(out.largest_span > 200_000);
        // Peak covers reader buffer + high-water + the big entry's charges.
        assert!(budget.peak.get() >= MANIFEST_READ_BUFFER + out.largest_span);
        // Everything but the kept entry (and the namespace) is released afterwards.
        assert!(budget.used.get() < 4096, "{}", budget.used.get());
        // A cap too small for the high-water refuses as a budget error.
        let (out, _) = select(
            &text,
            SnapshotSelector::LatestFull,
            None,
            MANIFEST_READ_BUFFER + 100_000,
        );
        assert_eq!(out.unwrap_err().code, ErrorCode::MemoryBudgetExceeded);
    }

    #[test]
    fn meta_json_decodes_with_rules() {
        let budget = TestBudget::new(1 << 20);
        let path = Path::new("meta.json");
        let v2 = entry("snap-1-1", 1, true, r#"{"kind":"full"}"#);
        let meta = decode_meta_json(v2.as_bytes(), path, &budget).unwrap();
        assert_eq!(meta.format, 1);
        assert!(meta.namespace.is_none() && meta.csr.is_none());
        let with_ns = v2.replacen('{', r#"{"namespace":"a","#, 1);
        assert!(decode_meta_json(with_ns.as_bytes(), path, &budget)
            .unwrap_err()
            .message
            .contains("damaged"));
        let newer = v2.replacen('{', &format!(r#"{{"format":{},"#, STORE_FORMAT + 1), 1);
        assert!(decode_meta_json(newer.as_bytes(), path, &budget)
            .unwrap_err()
            .message
            .contains("newer than this build"));
        let tiny = TestBudget::new(16);
        assert_eq!(
            decode_meta_json(v2.as_bytes(), path, &tiny)
                .unwrap_err()
                .code,
            ErrorCode::MemoryBudgetExceeded
        );
    }

    /// Tokens no armed span covers — an unknown top-level key, a mistyped top-level
    /// value (which serde_json buffers to report it), a string marker in pass 1, a
    /// non-list `parts`, deep nesting inside an ignored value — are bounded in both
    /// passes: over the limit they are an admission refusal; without a limit their
    /// scratch high-water is charged before serde_json grows it.
    #[test]
    fn long_tokens_and_deep_ignored_values_are_bounded_in_both_passes() {
        let long = "\\u0061".repeat(50_000); // 300 000 raw bytes, 50 000 decoded
        let docs = [
            format!(
                r#"{{"{long}":1,"format":1,"version":1,"namespace":"a","parts":[],"snapshots":[]}}"#
            ),
            format!(
                r#"{{"format":1,"version":"{long}","namespace":"a","parts":[],"snapshots":[]}}"#
            ),
            format!(
                r#"{{"format":"{long}","version":1,"namespace":"a","parts":[],"snapshots":[]}}"#
            ),
            format!(
                r#"{{"format":1,"version":1,"namespace":"a","parts":"{long}","snapshots":[]}}"#
            ),
            format!(
                r#"{{"format":1,"version":1,"namespace":"a","parts":[],"snapshots":"{long}"}}"#
            ),
            format!(
                r#"{{"format":1,"version":1,"namespace":"a","parts":[{}{}],"snapshots":[]}}"#,
                "[".repeat(100_000),
                "]".repeat(100_000)
            ),
        ];
        for (i, doc) in docs.iter().enumerate() {
            // Under a limit: an admission refusal, never damage or E9.
            let (out, budget) = select(doc, SnapshotSelector::LatestFull, Some(64 << 10), 64 << 20);
            let err = out.unwrap_err();
            assert_eq!(
                err.code,
                ErrorCode::MemoryBudgetExceeded,
                "doc {i}: {}",
                err.message
            );
            assert!(
                err.message.contains("max_meta_bytes"),
                "doc {i}: {}",
                err.message
            );
            assert_eq!(budget.used.get(), 0, "doc {i}");
            // Without a limit, a cap below the high-water refuses as a budget error...
            let (out, budget) = select(
                doc,
                SnapshotSelector::LatestFull,
                None,
                MANIFEST_READ_BUFFER + 50_000,
            );
            let err = out.unwrap_err();
            assert_eq!(
                err.code,
                ErrorCode::MemoryBudgetExceeded,
                "doc {i}: {}",
                err.message
            );
            assert_eq!(budget.used.get(), 0, "doc {i}");
            // ...and with room the decode reaches its own verdict, the high-water
            // charged on the way and everything released afterwards.
            let (out, budget) = select(doc, SnapshotSelector::LatestFull, None, 64 << 20);
            assert!(
                budget.peak.get() >= MANIFEST_READ_BUFFER + 100_000,
                "doc {i}: peak {}",
                budget.peak.get()
            );
            let held = out.as_ref().map_or(0, |s| s.held_charge);
            assert_eq!(budget.used.get(), held, "doc {i}: {:?}", out.as_ref().err());
            if let Err(err) = out {
                assert_ne!(
                    err.code,
                    ErrorCode::MemoryBudgetExceeded,
                    "doc {i}: {}",
                    err.message
                );
            }
        }
    }

    /// A failure after the namespace and a kept entry were decoded gives their
    /// charges back.
    #[test]
    fn a_late_failure_releases_every_decoded_charge() {
        let full = r#"{"kind":"full"}"#;
        let text = format!(
            r#"{{"format":1,"version":1,"namespace":"a","parts":[],"snapshots":[{}],"floor_version":"x"}}"#,
            entry("snap-1-1", 1, true, full)
        );
        let (out, budget) = select(&text, SnapshotSelector::LatestFull, None, 8 << 20);
        assert!(out.is_err());
        assert_eq!(budget.used.get(), 0);
    }

    /// meta.json: serde_json copies an escaped string into its scratch even from a
    /// slice; that copy is charged before decoding (and released after).
    #[test]
    fn meta_json_escaped_string_scratch_is_charged() {
        let quotes = "\\\"".repeat(100_000); // 200 000 raw bytes
        let scope = format!(r#"{{"kind":"filter","type":"{quotes}"}}"#);
        let text = entry("snap-1-1", 1, false, &scope);
        assert!(slice_scratch_bound(text.as_bytes()) >= 200_000);
        assert_eq!(
            slice_scratch_bound(entry("snap-1-1", 1, true, r#"{"kind":"full"}"#).as_bytes()),
            2
        );
        let roomy = TestBudget::new(16 << 20);
        let meta = decode_meta_json(text.as_bytes(), Path::new("meta.json"), &roomy).unwrap();
        let decoded = roomy.used.get();
        assert!(
            matches!(&meta.scope, ehgraph_core::Scope::Filter { type_name: Some(t), .. } if t.len() == 100_000)
        );
        // Peak = decoded values + the scratch bound, released afterwards.
        assert!(
            roomy.peak.get() >= decoded + 200_000,
            "peak {} decoded {decoded}",
            roomy.peak.get()
        );
        // A cap that fits the decoded value but not the scratch refuses up front.
        let tight = TestBudget::new(decoded + 100_000);
        assert_eq!(
            decode_meta_json(text.as_bytes(), Path::new("meta.json"), &tight)
                .unwrap_err()
                .code,
            ErrorCode::MemoryBudgetExceeded
        );
        assert_eq!(tight.used.get(), 0);
    }
}
