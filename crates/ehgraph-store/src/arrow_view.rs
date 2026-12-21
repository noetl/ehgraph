//! Fixed-schema reader of the `nodes.arrow` / `edges.arrow` files the snapshot writer
//! produces (piece 3, section 2.6). Safe code; it does not use arrow-ipc's
//! `FileDecoder`, which validates every UTF-8 value and so would read all of
//! `props_json` at open.
//!
//! The writer is `FileWriter` with `IpcWriteOptions::try_new(64, false, V5)`
//! ([`crate::arrow_batch::batches_to_ipc`]). Exact are the body-buffer layout
//! (offsets, lengths, zero padding between and after buffers) and the explicitly
//! checked envelope ranges: the magic and `[6, 64)`, message prefixes and lengths,
//! block placement, EOS and trailer. The flatbuffer metadata (schema message, batch
//! message, footer) is checked semantically (verifier plus field-by-field equality);
//! its unused bytes are covered by the file digest only.
//!
//! [`ArrowLayout::parse`] reads only the envelope, footer, messages, buffer padding,
//! the first and last Utf8 offsets and the `origin` validity bitmap, through
//! [`ReadAt`], so it runs on `pread` before a file is mapped as well as on memory.
//! [`ArrowView`] then reads values on access: every Utf8 value is bounds- and
//! UTF-8-checked when read, properties are decoded lazily into owned values.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_ipc::{Endianness, MetadataVersion};
use arrow_schema::{DataType, SchemaRef};
use ehgraph_core::{validate_id, Edge, EhError, Node, PropValue, PropValueSeed};
use serde::de::{IgnoredAny, MapAccess, Visitor};
use serde::Deserializer as _;

use crate::arrow_batch::{edge_schema, node_schema};
use crate::mapped::{for_each_chunk, Mem, ReadAt, SnapshotBytes};

const MAGIC: &[u8; 6] = b"ARROW1";
const CONTINUATION: [u8; 4] = [0xFF; 4];
/// Arrow alignment of the writer: magic padding, messages and body buffers.
pub const ARROW_ALIGN: u64 = 64;
/// Largest accepted footer, checked before any allocation.
pub const MAX_FOOTER: u64 = 64 * 1024;
/// Largest accepted message metadata (prefix included).
pub const MAX_MSG: u64 = 64 * 1024;

/// Which snapshot table a file holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TableKind {
    Nodes,
    Edges,
}

impl TableKind {
    pub fn file_name(self) -> &'static str {
        match self {
            Self::Nodes => "nodes.arrow",
            Self::Edges => "edges.arrow",
        }
    }

    fn schema(self) -> SchemaRef {
        match self {
            Self::Nodes => node_schema(),
            Self::Edges => edge_schema(),
        }
    }

    /// Buffers of one batch: Utf8 has validity, offsets, values; the rest validity,
    /// values. 28 for nodes, 34 for edges.
    pub fn buffer_count(self) -> usize {
        self.schema()
            .fields()
            .iter()
            .map(|f| {
                if matches!(f.data_type(), DataType::Utf8) {
                    3
                } else {
                    2
                }
            })
            .sum()
    }

    fn id_col(self) -> usize {
        match self {
            Self::Nodes => node_col::ID,
            Self::Edges => edge_col::ID,
        }
    }

    fn active_col(self) -> usize {
        match self {
            Self::Nodes => node_col::ACTIVE,
            Self::Edges => edge_col::ACTIVE,
        }
    }
}

mod node_col {
    pub const ID: usize = 0;
    pub const TYPE: usize = 1;
    pub const PROPS: usize = 2;
    pub const FIRST_SEEN: usize = 3;
    pub const LAST_SEEN: usize = 4;
    pub const ACTIVE: usize = 5;
    pub const ORIGIN: usize = 6;
    pub const SOURCE: usize = 7;
    pub const EXECUTION_ID: usize = 8;
    pub const VERSION_CREATED: usize = 9;
    pub const VERSION_UPDATED: usize = 10;
}

mod edge_col {
    pub const ID: usize = 0;
    pub const SRC: usize = 1;
    pub const DST: usize = 2;
    pub const TYPE: usize = 3;
    pub const PROPS: usize = 4;
    pub const FIRST_SEEN: usize = 5;
    pub const LAST_SEEN: usize = 6;
    pub const ACTIVE: usize = 7;
    pub const ORIGIN: usize = 8;
    pub const SOURCE: usize = 9;
    pub const EXECUTION_ID: usize = 10;
    pub const VERSION_CREATED: usize = 11;
    pub const VERSION_UPDATED: usize = 12;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColKind {
    Utf8,
    Int64,
    UInt64,
    Boolean,
}

#[derive(Debug, Clone)]
struct ColumnLayout {
    kind: ColKind,
    nullable: bool,
    /// Absolute byte ranges in the file.
    validity: Range<usize>,
    /// Utf8: the `i32` offsets; others: the values (or bits).
    values: Range<usize>,
    /// Utf8 only: the character data.
    data: Range<usize>,
}

/// The validated structure of one snapshot Arrow file.
#[derive(Debug, Clone)]
pub struct ArrowLayout {
    kind: TableKind,
    file_len: u64,
    rows: u32,
    columns: Vec<ColumnLayout>,
}

fn align_up(v: u64) -> Option<u64> {
    Some(v.checked_add(ARROW_ALIGN - 1)? & !(ARROW_ALIGN - 1))
}

fn read_vec(src: &dyn ReadAt, range: Range<u64>) -> Result<Vec<u8>, String> {
    let len =
        usize::try_from(range.end - range.start).map_err(|_| "range overflows".to_string())?;
    let mut out = vec![0u8; len];
    src.read_exact_at(&mut out, range.start)
        .map_err(|e| e.message)?;
    Ok(out)
}

fn read_array<const N: usize>(src: &dyn ReadAt, at: u64) -> Result<[u8; N], String> {
    let mut out = [0u8; N];
    src.read_exact_at(&mut out, at).map_err(|e| e.message)?;
    Ok(out)
}

fn verifier_opts() -> flatbuffers::VerifierOptions {
    flatbuffers::VerifierOptions {
        max_depth: 64,
        max_tables: 100_000,
        max_apparent_size: 1 << 20,
        ..Default::default()
    }
}

fn no_metadata(
    md: Option<flatbuffers::Vector<'_, flatbuffers::ForwardsUOffset<arrow_ipc::KeyValue<'_>>>>,
) -> bool {
    md.is_none_or(|v| v.is_empty())
}

/// The flatbuffer schema equals the fixed node or edge schema: names, types,
/// nullability, no children, no dictionary, no custom metadata, little-endian.
fn check_schema(have: arrow_ipc::Schema<'_>, want: &SchemaRef) -> Result<(), String> {
    if have.endianness() != Endianness::Little {
        return Err("schema is not little-endian".into());
    }
    if !no_metadata(have.custom_metadata()) {
        return Err("schema has custom metadata".into());
    }
    let fields = have.fields().ok_or("schema has no fields")?;
    if fields.len() != want.fields().len() {
        return Err(format!(
            "schema has {} fields, expected {}",
            fields.len(),
            want.fields().len()
        ));
    }
    for (index, w) in want.fields().iter().enumerate() {
        let h = fields.get(index);
        let type_ok = match w.data_type() {
            DataType::Utf8 => h.type_type() == arrow_ipc::Type::Utf8,
            DataType::Boolean => h.type_type() == arrow_ipc::Type::Bool,
            DataType::Int64 | DataType::UInt64 => {
                let signed = matches!(w.data_type(), DataType::Int64);
                h.type_type() == arrow_ipc::Type::Int
                    && h.type_as_int()
                        .is_some_and(|int| int.bitWidth() == 64 && int.is_signed() == signed)
            }
            _ => false,
        };
        let plain = h.dictionary().is_none()
            && h.children().is_none_or(|c| c.is_empty())
            && no_metadata(h.custom_metadata());
        if h.name() != Some(w.name().as_str())
            || !type_ok
            || h.nullable() != w.is_nullable()
            || !plain
        {
            return Err(format!(
                "field {index} ({:?}) differs from {:?} {:?} nullable={}",
                h.name(),
                w.name(),
                w.data_type(),
                w.is_nullable()
            ));
        }
    }
    Ok(())
}

impl ArrowLayout {
    /// Check the structure of a snapshot Arrow file (2.6). Returns a damage detail.
    ///
    /// Endian-neutral: the files are little-endian (the schema must say so) and every
    /// integer is read with `from_le_bytes`, here and in [`ArrowView`], so a big-endian
    /// host parses and reads them too. Only the native `graph.csr` views are
    /// unsupported there ([`crate::sys::big_endian_host`]); the Arrow rebuild of
    /// `CsrPolicy::FallbackToArrow` and of v2 snapshots works through this reader.
    pub fn parse(src: &dyn ReadAt, kind: TableKind) -> Result<Self, String> {
        let want = kind.schema();
        let len = src.len();
        // Envelope.
        if len < 64 + 8 + 8 + 10 {
            return Err(format!("{len} bytes is too short for an Arrow file"));
        }
        let head: [u8; 64] = read_array(src, 0)?;
        if &head[..6] != MAGIC {
            return Err("missing ARROW1 magic".into());
        }
        if head[6..].iter().any(|b| *b != 0) {
            return Err("bytes [6, 64) are not zero".into());
        }
        let trailer: [u8; 10] = read_array(src, len - 10)?;
        if &trailer[4..] != MAGIC {
            return Err("missing trailing ARROW1 magic".into());
        }
        let footer_len = i32::from_le_bytes(trailer[..4].try_into().expect("4"));
        let footer_len = u64::try_from(footer_len)
            .ok()
            .filter(|n| *n > 0 && *n <= MAX_FOOTER)
            .ok_or_else(|| format!("footer length {footer_len} outside 1..={MAX_FOOTER}"))?;
        let footer_start = (len - 10)
            .checked_sub(footer_len)
            .ok_or("footer runs past the start of the file")?;

        // Footer.
        let footer_bytes = read_vec(src, footer_start..len - 10)?;
        let footer = arrow_ipc::root_as_footer_with_opts(&verifier_opts(), &footer_bytes)
            .map_err(|err| format!("footer: {err}"))?;
        if footer.version() != MetadataVersion::V5 {
            return Err(format!("footer version {:?}", footer.version()));
        }
        check_schema(footer.schema().ok_or("footer has no schema")?, &want)
            .map_err(|e| format!("footer {e}"))?;
        if footer.dictionaries().is_some_and(|d| !d.is_empty()) {
            return Err("footer lists dictionaries".into());
        }
        if !no_metadata(footer.custom_metadata()) {
            return Err("footer has custom metadata".into());
        }
        let blocks = footer
            .recordBatches()
            .ok_or("footer lists no record batch")?;
        if blocks.len() != 1 {
            return Err(format!("{} record batches, expected 1", blocks.len()));
        }
        let block = blocks.get(0);

        // Schema message at offset 64.
        let prefix: [u8; 8] = read_array(src, 64)?;
        if prefix[..4] != CONTINUATION {
            return Err("no continuation marker at offset 64".into());
        }
        let slen = i32::from_le_bytes(prefix[4..].try_into().expect("4"));
        let slen = u64::try_from(slen)
            .ok()
            .filter(|n| *n > 0 && *n <= MAX_MSG - 8 && (8 + *n) % ARROW_ALIGN == 0)
            .ok_or_else(|| format!("schema message length {slen} is not valid"))?;
        let schema_end = 72 + slen;
        if schema_end > footer_start {
            return Err("schema message runs into the footer".into());
        }
        let schema_bytes = read_vec(src, 72..schema_end)?;
        let schema_msg = arrow_ipc::root_as_message_with_opts(&verifier_opts(), &schema_bytes)
            .map_err(|err| format!("schema message: {err}"))?;
        if schema_msg.version() != MetadataVersion::V5 {
            return Err("schema message version is not V5".into());
        }
        if schema_msg.bodyLength() != 0 || !no_metadata(schema_msg.custom_metadata()) {
            return Err("schema message has a body or custom metadata".into());
        }
        check_schema(
            schema_msg
                .header_as_schema()
                .ok_or("first message is not a schema")?,
            &want,
        )
        .map_err(|e| format!("schema message {e}"))?;

        // Block placement and EOS.
        let offset = u64::try_from(block.offset()).map_err(|_| "negative block offset")?;
        let meta_len =
            u64::try_from(block.metaDataLength()).map_err(|_| "negative metadata length")?;
        let body_len = u64::try_from(block.bodyLength()).map_err(|_| "negative body length")?;
        if offset != schema_end {
            return Err(format!("record batch at {offset}, expected {schema_end}"));
        }
        if meta_len == 0
            || meta_len > MAX_MSG
            || meta_len % ARROW_ALIGN != 0
            || body_len % ARROW_ALIGN != 0
        {
            return Err("record batch metadata or body length is not valid".into());
        }
        let body_start = offset.checked_add(meta_len).ok_or("block overflows")?;
        let body_end = body_start.checked_add(body_len).ok_or("block overflows")?;
        if body_end.checked_add(8) != Some(footer_start) {
            return Err("bytes between the record batch and the footer are not exactly EOS".into());
        }
        let eos: [u8; 8] = read_array(src, body_end)?;
        if eos != [0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0] {
            return Err("end-of-stream marker missing or altered".into());
        }

        // Record batch message.
        let prefix: [u8; 8] = read_array(src, offset)?;
        if prefix[..4] != CONTINUATION {
            return Err("no continuation marker at the record batch".into());
        }
        let mlen = i32::from_le_bytes(prefix[4..].try_into().expect("4"));
        if u64::try_from(mlen).ok().and_then(|m| m.checked_add(8)) != Some(meta_len) {
            return Err("record batch message length disagrees with its block".into());
        }
        let msg_bytes = read_vec(src, offset + 8..body_start)?;
        let msg = arrow_ipc::root_as_message_with_opts(&verifier_opts(), &msg_bytes)
            .map_err(|err| format!("record batch message: {err}"))?;
        if msg.version() != MetadataVersion::V5 || !no_metadata(msg.custom_metadata()) {
            return Err("record batch message version or custom metadata".into());
        }
        if u64::try_from(msg.bodyLength()).ok() != Some(body_len) {
            return Err("record batch body length disagrees with its block".into());
        }
        let batch = msg
            .header_as_record_batch()
            .ok_or("second message is not a record batch")?;
        if batch.compression().is_some() {
            return Err("compressed body".into());
        }
        if batch.variadicBufferCounts().is_some_and(|v| !v.is_empty()) {
            return Err("variadic buffer counts".into());
        }
        let rows = u32::try_from(batch.length()).map_err(|_| "row count out of range")?;
        let rows_u = rows as u64;

        // Field nodes.
        let nodes = batch.nodes().ok_or("no field nodes")?;
        if nodes.len() != want.fields().len() {
            return Err(format!(
                "{} field nodes, expected {}",
                nodes.len(),
                want.fields().len()
            ));
        }
        let mut null_counts = Vec::with_capacity(nodes.len());
        for (index, (node, field)) in nodes.iter().zip(want.fields().iter()).enumerate() {
            if u64::try_from(node.length()).ok() != Some(rows_u) {
                return Err(format!("field node {index} length differs from the batch"));
            }
            let nulls = u64::try_from(node.null_count())
                .ok()
                .filter(|n| *n <= rows_u && (field.is_nullable() || *n == 0))
                .ok_or_else(|| format!("field node {index} has a bad null count"))?;
            null_counts.push(nulls);
        }

        // Buffers: exact count, canonical offsets, exact lengths, zero padding.
        let buffers = batch.buffers().ok_or("no buffers")?;
        if buffers.len() != kind.buffer_count() {
            return Err(format!(
                "{} buffers, expected {}",
                buffers.len(),
                kind.buffer_count()
            ));
        }
        let bitmap = rows_u.div_ceil(8);
        let mut next = 0usize;
        let mut expect_off = 0u64;
        let mut last_end = 0u64;
        let abs = |rel: u64| -> Result<usize, String> {
            usize::try_from(body_start + rel).map_err(|_| "offset overflows".to_string())
        };
        let mut take = |expected_len: Option<u64>| -> Result<(u64, u64), String> {
            let b = buffers.get(next);
            next += 1;
            let off = u64::try_from(b.offset()).map_err(|_| "negative buffer offset")?;
            let blen = u64::try_from(b.length()).map_err(|_| "negative buffer length")?;
            if off != expect_off {
                return Err(format!(
                    "buffer {} at {off}, canonical {expect_off}",
                    next - 1
                ));
            }
            if let Some(want) = expected_len {
                if blen != want {
                    return Err(format!(
                        "buffer {} is {blen} bytes, expected {want}",
                        next - 1
                    ));
                }
            }
            let end = off.checked_add(blen).ok_or("buffer overflows")?;
            if end > body_len {
                return Err(format!("buffer {} runs past the body", next - 1));
            }
            // Padding between the previous buffer and this one is checked by the
            // caller over [last_end, off).
            expect_off = align_up(end).ok_or("buffer overflows")?;
            Ok((off, blen))
        };
        let mut gaps: Vec<Range<u64>> = Vec::new();
        let mut columns = Vec::with_capacity(want.fields().len());
        for (index, field) in want.fields().iter().enumerate() {
            let col_kind = match field.data_type() {
                DataType::Utf8 => ColKind::Utf8,
                DataType::Int64 => ColKind::Int64,
                DataType::UInt64 => ColKind::UInt64,
                DataType::Boolean => ColKind::Boolean,
                _ => return Err("unsupported column type".into()),
            };
            let record = |off: u64, blen: u64, gaps: &mut Vec<Range<u64>>, last_end: &mut u64| {
                gaps.push(*last_end..off);
                *last_end = off + blen;
            };
            let (voff, vlen) = take(Some(bitmap))?;
            record(voff, vlen, &mut gaps, &mut last_end);
            let validity = abs(voff)?..abs(voff + vlen)?;
            let (values, data) = match col_kind {
                ColKind::Utf8 => {
                    let offsets_len = if rows > 0 { (rows_u + 1) * 4 } else { 0 };
                    let (ooff, olen) = take(Some(offsets_len))?;
                    record(ooff, olen, &mut gaps, &mut last_end);
                    let values = abs(ooff)?..abs(ooff + olen)?;
                    let data_len = if rows > 0 {
                        let first: [u8; 4] = read_array(src, body_start + ooff)?;
                        let last: [u8; 4] = read_array(src, body_start + ooff + rows_u * 4)?;
                        if i32::from_le_bytes(first) != 0 {
                            return Err(format!("field {index} first offset is not 0"));
                        }
                        u64::try_from(i32::from_le_bytes(last))
                            .map_err(|_| format!("field {index} last offset is negative"))?
                    } else {
                        0
                    };
                    let (doff, dlen) = take(Some(data_len))?;
                    record(doff, dlen, &mut gaps, &mut last_end);
                    (values, abs(doff)?..abs(doff + dlen)?)
                }
                ColKind::Int64 | ColKind::UInt64 => {
                    let (off, blen) = take(Some(rows_u * 8))?;
                    record(off, blen, &mut gaps, &mut last_end);
                    (abs(off)?..abs(off + blen)?, 0..0)
                }
                ColKind::Boolean => {
                    let (off, blen) = take(Some(bitmap))?;
                    record(off, blen, &mut gaps, &mut last_end);
                    (abs(off)?..abs(off + blen)?, 0..0)
                }
            };
            columns.push(ColumnLayout {
                kind: col_kind,
                nullable: field.is_nullable(),
                validity,
                values,
                data,
            });
        }
        if align_up(last_end) != Some(body_len) {
            return Err(format!(
                "body length {body_len} is not the padded end of its last buffer"
            ));
        }
        gaps.push(last_end..body_len);
        let mut chunk = [0u8; 64];
        for gap in gaps {
            let mut zero = true;
            for_each_chunk(
                src,
                body_start + gap.start..body_start + gap.end,
                &mut chunk,
                |piece| {
                    zero &= piece.iter().all(|b| *b == 0);
                    Ok(())
                },
            )
            .map_err(|e| e.message)?;
            if !zero {
                return Err("non-zero padding in the record batch body".into());
            }
        }

        // `origin` validity: zero bits in [0, rows) equal its null count.
        for (index, col) in columns.iter().enumerate() {
            if !col.nullable {
                continue;
            }
            let mut set = 0u64;
            let full = (rows / 8) as u64;
            let mut seen = 0u64;
            let range = col.validity.start as u64..col.validity.end as u64;
            let mut buf = [0u8; 4096];
            for_each_chunk(src, range, &mut buf, |piece| {
                for byte in piece {
                    if seen < full {
                        set += u64::from(byte.count_ones());
                    } else if seen == full && rows % 8 != 0 {
                        set += u64::from((byte & ((1u8 << (rows % 8)) - 1)).count_ones());
                    }
                    seen += 1;
                }
                Ok(())
            })
            .map_err(|e| e.message)?;
            if rows_u - set != null_counts[index] {
                return Err(format!(
                    "field {index} validity bitmap disagrees with its null count"
                ));
            }
        }
        Ok(Self {
            kind,
            file_len: len,
            rows,
            columns,
        })
    }

    pub fn kind(&self) -> TableKind {
        self.kind
    }

    pub fn rows(&self) -> u32 {
        self.rows
    }

    pub fn file_len(&self) -> u64 {
        self.file_len
    }

    /// The byte ranges `Full` validation reads: the `id` (and for edges `src`, `dst`)
    /// offsets and values, and the `active` bits. Read by `pread` before mapping so
    /// the kernel verifies those pages at open (5.2 step 7).
    pub fn full_ranges(&self) -> Vec<Range<u64>> {
        let mut cols = vec![self.kind.id_col(), self.kind.active_col()];
        if self.kind == TableKind::Edges {
            cols.extend([edge_col::SRC, edge_col::DST]);
        }
        let mut out = Vec::new();
        for c in cols {
            let col = &self.columns[c];
            for r in [&col.values, &col.data] {
                if !r.is_empty() {
                    out.push(r.start as u64..r.end as u64);
                }
            }
        }
        out
    }
}

/// A validated snapshot Arrow file over its bytes. Accessors bounds-check every offset
/// and UTF-8-check every string they return; bad bytes are a `snapshot <id> is
/// damaged` error, never a panic.
#[derive(Debug, Clone)]
pub struct ArrowView {
    layout: Arc<ArrowLayout>,
    bytes: SnapshotBytes,
    label: Arc<str>,
}

impl ArrowView {
    /// Parse `bytes` and wrap them. `label` names the snapshot in errors.
    pub fn open(bytes: SnapshotBytes, kind: TableKind, label: &str) -> Result<Self, EhError> {
        let layout = ArrowLayout::parse(&Mem(bytes.bytes()), kind).map_err(|detail| {
            EhError::unavailable(format!(
                "snapshot {label} is damaged: {}: {detail}",
                kind.file_name()
            ))
        })?;
        Ok(Self::from_layout(layout, bytes, label))
    }

    /// Wrap bytes whose layout was parsed (by `pread`, before mapping).
    pub(crate) fn from_layout(layout: ArrowLayout, bytes: SnapshotBytes, label: &str) -> Self {
        Self {
            layout: Arc::new(layout),
            bytes,
            label: Arc::from(label),
        }
    }

    pub fn kind(&self) -> TableKind {
        self.layout.kind
    }

    pub fn rows(&self) -> usize {
        self.layout.rows as usize
    }

    pub fn bytes(&self) -> &SnapshotBytes {
        &self.bytes
    }

    pub fn layout(&self) -> &ArrowLayout {
        &self.layout
    }

    fn damaged(&self, detail: impl std::fmt::Display) -> EhError {
        EhError::unavailable(format!(
            "snapshot {} is damaged: {}: {detail}",
            self.label,
            self.layout.kind.file_name()
        ))
    }

    fn row_ok(&self, row: u32) -> Result<(), EhError> {
        if row >= self.layout.rows {
            return Err(self.damaged(format!("row {row} out of range")));
        }
        Ok(())
    }

    fn range(&self, r: &Range<usize>) -> Result<&[u8], EhError> {
        self.bytes
            .bytes()
            .get(r.clone())
            .ok_or_else(|| self.damaged("buffer out of bounds"))
    }

    fn str_at(&self, col: usize, row: u32) -> Result<&str, EhError> {
        self.row_ok(row)?;
        let c = &self.layout.columns[col];
        debug_assert_eq!(c.kind, ColKind::Utf8);
        let offsets = self.range(&c.values)?;
        let data = self.range(&c.data)?;
        let at = row as usize * 4;
        let off = |i: usize| -> Option<i32> {
            Some(i32::from_le_bytes(offsets.get(i..i + 4)?.try_into().ok()?))
        };
        let (lo, hi) = match (off(at), off(at + 4)) {
            (Some(lo), Some(hi)) => (lo, hi),
            _ => return Err(self.damaged(format!("offsets of row {row} out of bounds"))),
        };
        let (lo, hi) = match (usize::try_from(lo), usize::try_from(hi)) {
            (Ok(lo), Ok(hi)) if lo <= hi && hi <= data.len() => (lo, hi),
            _ => return Err(self.damaged(format!("offsets {lo}..{hi} of row {row} out of range"))),
        };
        std::str::from_utf8(&data[lo..hi])
            .map_err(|_| self.damaged(format!("row {row} is not UTF-8")))
    }

    fn bit(&self, range: &Range<usize>, row: u32) -> Result<bool, EhError> {
        let bits = self.range(range)?;
        let byte = bits
            .get(row as usize >> 3)
            .ok_or_else(|| self.damaged("bitmap out of bounds"))?;
        Ok((byte >> (row & 7)) & 1 == 1)
    }

    fn opt_str_at(&self, col: usize, row: u32) -> Result<Option<&str>, EhError> {
        self.row_ok(row)?;
        let c = &self.layout.columns[col];
        if c.nullable && !self.bit(&c.validity, row)? {
            return Ok(None);
        }
        self.str_at(col, row).map(Some)
    }

    fn u64_at(&self, col: usize, row: u32) -> Result<u64, EhError> {
        self.row_ok(row)?;
        let c = &self.layout.columns[col];
        let values = self.range(&c.values)?;
        let at = row as usize * 8;
        values
            .get(at..at + 8)
            .map(|b| u64::from_le_bytes(b.try_into().expect("8")))
            .ok_or_else(|| self.damaged(format!("value of row {row} out of bounds")))
    }

    fn i64_at(&self, col: usize, row: u32) -> Result<i64, EhError> {
        self.u64_at(col, row).map(|v| v as i64)
    }

    fn bool_at(&self, col: usize, row: u32) -> Result<bool, EhError> {
        self.row_ok(row)?;
        let c = &self.layout.columns[col];
        self.bit(&c.values, row)
    }

    /// The element id of `row`.
    pub fn id(&self, row: u32) -> Result<&str, EhError> {
        self.str_at(self.layout.kind.id_col(), row)
    }

    pub fn active(&self, row: u32) -> Result<bool, EhError> {
        self.bool_at(self.layout.kind.active_col(), row)
    }

    fn edges_only(&self) -> Result<(), EhError> {
        if self.layout.kind != TableKind::Edges {
            return Err(EhError::invalid("not an edges view"));
        }
        Ok(())
    }

    pub fn src(&self, row: u32) -> Result<&str, EhError> {
        self.edges_only()?;
        self.str_at(edge_col::SRC, row)
    }

    pub fn dst(&self, row: u32) -> Result<&str, EhError> {
        self.edges_only()?;
        self.str_at(edge_col::DST, row)
    }

    fn cols(&self) -> [usize; 9] {
        // type, props, first_seen, last_seen, origin, source, execution_id,
        // version_created, version_updated
        match self.layout.kind {
            TableKind::Nodes => [
                node_col::TYPE,
                node_col::PROPS,
                node_col::FIRST_SEEN,
                node_col::LAST_SEEN,
                node_col::ORIGIN,
                node_col::SOURCE,
                node_col::EXECUTION_ID,
                node_col::VERSION_CREATED,
                node_col::VERSION_UPDATED,
            ],
            TableKind::Edges => [
                edge_col::TYPE,
                edge_col::PROPS,
                edge_col::FIRST_SEEN,
                edge_col::LAST_SEEN,
                edge_col::ORIGIN,
                edge_col::SOURCE,
                edge_col::EXECUTION_ID,
                edge_col::VERSION_CREATED,
                edge_col::VERSION_UPDATED,
            ],
        }
    }

    pub fn type_name(&self, row: u32) -> Result<&str, EhError> {
        self.str_at(self.cols()[0], row)
    }

    /// The raw property JSON object of `row`.
    pub fn props_json(&self, row: u32) -> Result<&str, EhError> {
        self.str_at(self.cols()[1], row)
    }

    pub fn first_seen(&self, row: u32) -> Result<i64, EhError> {
        self.i64_at(self.cols()[2], row)
    }

    pub fn last_seen(&self, row: u32) -> Result<i64, EhError> {
        self.i64_at(self.cols()[3], row)
    }

    pub fn origin(&self, row: u32) -> Result<Option<&str>, EhError> {
        self.opt_str_at(self.cols()[4], row)
    }

    pub fn source(&self, row: u32) -> Result<&str, EhError> {
        self.str_at(self.cols()[5], row)
    }

    pub fn execution_id(&self, row: u32) -> Result<&str, EhError> {
        self.str_at(self.cols()[6], row)
    }

    pub fn version_created(&self, row: u32) -> Result<u64, EhError> {
        self.u64_at(self.cols()[7], row)
    }

    pub fn version_updated(&self, row: u32) -> Result<u64, EhError> {
        self.u64_at(self.cols()[8], row)
    }

    /// All properties of `row`, decoded into owned values.
    pub fn props(&self, row: u32) -> Result<BTreeMap<String, PropValue>, EhError> {
        serde_json::from_str(self.props_json(row)?)
            .map_err(|err| self.damaged(format!("props_json of row {row}: {err}")))
    }

    /// One property of `row`; the other keys are skipped without decoding.
    pub fn prop(&self, row: u32, key: &str) -> Result<Option<PropValue>, EhError> {
        let json = self.props_json(row)?;
        let mut de = serde_json::Deserializer::from_str(json);
        let found = de
            .deserialize_map(OneProp { key })
            .and_then(|v| de.end().map(|_| v))
            .map_err(|err| self.damaged(format!("props_json of row {row}: {err}")))?;
        Ok(found)
    }

    /// An owned [`Node`] for `row`.
    pub fn node(&self, row: u32) -> Result<Node, EhError> {
        if self.layout.kind != TableKind::Nodes {
            return Err(EhError::invalid("not a nodes view"));
        }
        Ok(Node {
            id: self.id(row)?.to_string(),
            type_name: self.type_name(row)?.to_string(),
            props: self.props(row)?,
            first_seen: self.first_seen(row)?,
            last_seen: self.last_seen(row)?,
            active: self.active(row)?,
            origin: self.origin(row)?.map(str::to_string),
            source: self.source(row)?.to_string(),
            execution_id: self.execution_id(row)?.to_string(),
            version_created: self.version_created(row)?,
            version_updated: self.version_updated(row)?,
        })
    }

    /// An owned [`Edge`] for `row`.
    pub fn edge(&self, row: u32) -> Result<Edge, EhError> {
        self.edges_only()?;
        Ok(Edge {
            id: self.id(row)?.to_string(),
            src: self.src(row)?.to_string(),
            dst: self.dst(row)?.to_string(),
            type_name: self.type_name(row)?.to_string(),
            props: self.props(row)?,
            first_seen: self.first_seen(row)?,
            last_seen: self.last_seen(row)?,
            active: self.active(row)?,
            origin: self.origin(row)?.map(str::to_string),
            source: self.source(row)?.to_string(),
            execution_id: self.execution_id(row)?.to_string(),
            version_created: self.version_created(row)?,
            version_updated: self.version_updated(row)?,
        })
    }

    fn search(&self, probe: &str) -> Result<Option<u32>, EhError> {
        let (mut lo, mut hi) = (0u32, self.layout.rows);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.id(mid)?.as_bytes().cmp(probe.as_bytes()) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Ok(Some(mid)),
            }
        }
        Ok(None)
    }

    /// The node ordinal of `probe`: a binary search over the sorted `id` column, at
    /// most `ceil(log2(rows + 1))` comparisons. A probe that fails `validate_id`
    /// cannot be stored and returns `None` unsearched.
    pub fn find_node(&self, probe: &str) -> Result<Option<u32>, EhError> {
        if self.layout.kind != TableKind::Nodes {
            return Err(EhError::invalid("not a nodes view"));
        }
        if validate_id(probe).is_err() {
            return Ok(None);
        }
        self.search(probe)
    }

    /// The edge ordinal of `probe`. Only an empty probe is rejected unsearched: valid
    /// generated edge ids can exceed 512 bytes and contain control characters.
    pub fn find_edge(&self, probe: &str) -> Result<Option<u32>, EhError> {
        self.edges_only()?;
        if probe.is_empty() {
            return Ok(None);
        }
        self.search(probe)
    }
}

/// Visit a props object and decode only `key` (the last occurrence wins, as in a map).
struct OneProp<'k> {
    key: &'k str,
}

impl<'de> Visitor<'de> for OneProp<'_> {
    type Value = Option<PropValue>;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a properties object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let budget = ehgraph_core::DecodeBudget::unlimited();
        let mut found = None;
        // An exact comparison of every key (escaped or not, any length): `KeySeed` is
        // for fixed metadata schemas and collapses long names, so it must not be used
        // for property names.
        while let Some(matched) = map.next_key_seed(ehgraph_core::decode::KeyEqSeed(self.key))? {
            if matched {
                found = Some(map.next_value_seed(PropValueSeed(&budget))?);
            } else {
                map.next_value::<IgnoredAny>()?;
            }
        }
        Ok(found)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arrow_batch::{batches_to_ipc, edges_to_batch, nodes_to_batch};

    fn node(id: &str, active: bool, origin: Option<&str>) -> Node {
        let mut props = BTreeMap::new();
        props.insert("site".to_string(), PropValue::String(format!("s-{id}")));
        props.insert("rank".to_string(), PropValue::Int(id.len() as i64));
        Node {
            id: id.into(),
            type_name: "Device".into(),
            props,
            first_seen: -5,
            last_seen: 1_700_000_000_000,
            active,
            origin: origin.map(str::to_string),
            source: "test".into(),
            execution_id: "exec-ü".into(),
            version_created: 1,
            version_updated: u64::MAX - 1,
        }
    }

    fn nodes() -> Vec<Node> {
        let mut out: Vec<Node> = (0..300)
            .map(|i| {
                node(
                    &format!("device:{i:04}"),
                    i % 3 != 0,
                    (i % 5 == 0).then_some("designed"),
                )
            })
            .collect();
        out.push(node("ü-unicode:ключ", true, None));
        out.sort_by(|a, b| a.id.cmp(&b.id));
        out
    }

    fn view(nodes: &[Node]) -> ArrowView {
        let bytes = batches_to_ipc(&nodes_to_batch(nodes).unwrap()).unwrap();
        ArrowView::open(
            SnapshotBytes::heap_copy(&bytes),
            TableKind::Nodes,
            "snap-1-1",
        )
        .unwrap()
    }

    #[test]
    fn nodes_round_trip_and_search() {
        let nodes = nodes();
        let view = view(&nodes);
        assert_eq!(view.rows(), nodes.len());
        for (row, want) in nodes.iter().enumerate() {
            assert_eq!(&view.node(row as u32).unwrap(), want);
            assert_eq!(view.find_node(&want.id).unwrap(), Some(row as u32));
        }
        for missing in ["", "a", "device:", "device:0000x", "zzz", "bad\nid"] {
            assert_eq!(view.find_node(missing).unwrap(), None, "{missing}");
        }
        let row = view.find_node("device:0007").unwrap().unwrap();
        assert_eq!(view.prop(row, "rank").unwrap(), Some(PropValue::Int(11)));
        assert_eq!(view.prop(row, "absent").unwrap(), None);
        assert!(view.node(nodes.len() as u32).is_err());
    }

    /// `prop` compares property names exactly: a name over 64 bytes containing JSON
    /// escapes (stored escaped in `props_json`, so decoded, not borrowed) is found by
    /// its own name only, never collapsed into a sentinel, and a real key equal to
    /// that sentinel is an ordinary key. `prop` agrees with `props` for every key.
    #[test]
    fn prop_matches_long_escaped_names_exactly() {
        let sentinel = ehgraph_core::decode::LONG_KEY;
        let long_a = format!("{}\"quote\\backslash\nnewline\ttab-a", "k".repeat(70));
        let long_b = format!("{}\"quote\\backslash\nnewline\ttab-b", "k".repeat(70));
        let long_plain = "p".repeat(100);
        assert!(long_a.len() > ehgraph_core::decode::KEY_COPY_MAX);
        let mut n = node("device:0001", true, None);
        n.props.insert(long_a.clone(), PropValue::Int(1));
        n.props.insert(long_b.clone(), PropValue::Int(2));
        n.props.insert(long_plain.clone(), PropValue::Int(3));
        n.props.insert(sentinel.to_string(), PropValue::Int(4));
        let view = view(std::slice::from_ref(&n));
        assert!(
            view.props_json(0).unwrap().contains("\\\""),
            "the long keys are stored escaped"
        );
        let props = view.props(0).unwrap();
        assert_eq!(props, n.props);
        for (key, value) in &props {
            assert_eq!(view.prop(0, key).unwrap().as_ref(), Some(value), "{key:?}");
        }
        assert_eq!(view.prop(0, &long_a).unwrap(), Some(PropValue::Int(1)));
        assert_eq!(view.prop(0, &long_b).unwrap(), Some(PropValue::Int(2)));
        assert_eq!(view.prop(0, sentinel).unwrap(), Some(PropValue::Int(4)));
        // Without a real sentinel key, looking the sentinel up finds nothing.
        let mut m = n.clone();
        m.props.remove(sentinel);
        let view = view_of(&m);
        assert_eq!(view.prop(0, sentinel).unwrap(), None);
        assert_eq!(view.prop(0, &long_a).unwrap(), Some(PropValue::Int(1)));
        let truncated = &long_a[..ehgraph_core::decode::KEY_COPY_MAX];
        assert_eq!(view.prop(0, truncated).unwrap(), None);
    }

    fn view_of(n: &Node) -> ArrowView {
        view(std::slice::from_ref(n))
    }

    #[test]
    fn edges_round_trip() {
        let edge = |id: &str, active: bool| Edge {
            id: id.into(),
            src: "device:0001".into(),
            dst: "device:0002".into(),
            type_name: "LINK".into(),
            props: BTreeMap::new(),
            first_seen: 1,
            last_seen: 2,
            active,
            origin: active.then(|| "o".to_string()),
            source: "s".into(),
            execution_id: "e".into(),
            version_created: 3,
            version_updated: 4,
        };
        let edges = vec![edge("e:1", true), edge("e:2", false), edge("e:3", true)];
        let bytes = batches_to_ipc(&edges_to_batch(&edges).unwrap()).unwrap();
        let view =
            ArrowView::open(SnapshotBytes::heap_copy(&bytes), TableKind::Edges, "s").unwrap();
        for (row, want) in edges.iter().enumerate() {
            assert_eq!(&view.edge(row as u32).unwrap(), want);
            assert_eq!(view.find_edge(&want.id).unwrap(), Some(row as u32));
        }
        assert_eq!(view.find_edge("").unwrap(), None);
        // A nodes file is not an edges file.
        let err =
            ArrowView::open(SnapshotBytes::heap_copy(&bytes), TableKind::Nodes, "s").unwrap_err();
        assert!(err.message.contains("damaged"), "{}", err.message);
    }

    #[test]
    fn every_byte_flip_is_refused_or_stays_in_bounds() {
        let bytes = batches_to_ipc(&nodes_to_batch(&nodes()[..20]).unwrap()).unwrap();
        for cut in [
            0,
            7,
            64,
            100,
            bytes.len() / 2,
            bytes.len() - 11,
            bytes.len() - 1,
        ] {
            assert!(ArrowView::open(
                SnapshotBytes::heap_copy(&bytes[..cut]),
                TableKind::Nodes,
                "s"
            )
            .is_err());
        }
        for at in 0..bytes.len() {
            let mut damaged = bytes.clone();
            damaged[at] ^= 0x5a;
            if let Ok(view) =
                ArrowView::open(SnapshotBytes::heap_copy(&damaged), TableKind::Nodes, "s")
            {
                for row in 0..view.rows() as u32 {
                    let _ = view.node(row);
                    let _ = view.find_node("device:0003");
                }
            }
        }
    }
}
