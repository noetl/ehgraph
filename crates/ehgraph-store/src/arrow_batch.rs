//! Arrow IPC images of nodes and edges.
//!
//! Dynamic properties are a JSON column. The fixed columns are the soft-history and
//! provenance fields the server always has. Session graphs and snapshots share this layout.

use std::io::Cursor;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, UInt64Array,
};
use arrow_ipc::reader::FileReader;
use arrow_ipc::writer::{FileWriter, IpcWriteOptions};
use arrow_ipc::MetadataVersion;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use ehgraph_core::{Edge, EhError, Node};

pub fn node_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("type", DataType::Utf8, false),
        Field::new("props_json", DataType::Utf8, false),
        Field::new("first_seen", DataType::Int64, false),
        Field::new("last_seen", DataType::Int64, false),
        Field::new("active", DataType::Boolean, false),
        Field::new("origin", DataType::Utf8, true),
        Field::new("source", DataType::Utf8, false),
        Field::new("execution_id", DataType::Utf8, false),
        Field::new("version_created", DataType::UInt64, false),
        Field::new("version_updated", DataType::UInt64, false),
    ]))
}

pub fn edge_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("src", DataType::Utf8, false),
        Field::new("dst", DataType::Utf8, false),
        Field::new("type", DataType::Utf8, false),
        Field::new("props_json", DataType::Utf8, false),
        Field::new("first_seen", DataType::Int64, false),
        Field::new("last_seen", DataType::Int64, false),
        Field::new("active", DataType::Boolean, false),
        Field::new("origin", DataType::Utf8, true),
        Field::new("source", DataType::Utf8, false),
        Field::new("execution_id", DataType::Utf8, false),
        Field::new("version_created", DataType::UInt64, false),
        Field::new("version_updated", DataType::UInt64, false),
    ]))
}

/// Elements between two polls of the cancel closure inside each per-element
/// loop of [`nodes_to_batch_unless`] / [`edges_to_batch_unless`] (and of the
/// other cancellable builds that call them, such as `ehgraph-memory`'s base
/// build): a closure that takes a lock is never called per element.
pub const CANCEL_CHECK_EVERY: usize = 4096;

/// The values of one column, `value` of each item in order. `cancelled` is
/// polled before the column allocates and at every nonzero multiple of
/// [`CANCEL_CHECK_EVERY`] items; `Ok(None)` (the partial column dropped) as soon
/// as it returns `true`.
fn column_unless<'a, T, U>(
    items: &'a [T],
    cancelled: &dyn Fn() -> bool,
    mut value: impl FnMut(&'a T) -> Result<U, EhError>,
) -> Result<Option<Vec<U>>, EhError> {
    if cancelled() {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(items.len());
    for (i, item) in items.iter().enumerate() {
        if i != 0 && i % CANCEL_CHECK_EVERY == 0 && cancelled() {
            return Ok(None);
        }
        out.push(value(item)?);
    }
    Ok(Some(out))
}

/// One Arrow column from [`column_unless`]: its value vector is dropped as soon
/// as the array holds it, so only one column is staged at a time (as the
/// original per-column `collect`s did). Returns `Ok(None)` from the enclosing
/// function when cancelled.
macro_rules! column {
    ($items:expr, $cancelled:expr, $array:ident, |$x:ident| $value:expr) => {
        match column_unless($items, $cancelled, |$x| Ok($value))? {
            Some(values) => Arc::new($array::from(values)) as ArrayRef,
            None => return Ok(None),
        }
    };
}

pub fn nodes_to_batch(nodes: &[Node]) -> Result<RecordBatch, EhError> {
    Ok(nodes_to_batch_unless(nodes, &|| false)?.expect("never cancelled"))
}

pub fn edges_to_batch(edges: &[Edge]) -> Result<RecordBatch, EhError> {
    Ok(edges_to_batch_unless(edges, &|| false)?.expect("never cancelled"))
}

/// [`nodes_to_batch`], giving up (`Ok(None)`, the columns built so far dropped)
/// as soon as `cancelled` returns `true`. Columns are built one at a time, props
/// JSON first and then in schema order, as [`nodes_to_batch`] always has;
/// `cancelled` is polled before each of the 11 columns and every
/// [`CANCEL_CHECK_EVERY`] nodes within each: `11 + 11 * ((n - 1) / 4096)` polls
/// for `n > 0` nodes that are never cancelled, 11 for none.
pub fn nodes_to_batch_unless(
    nodes: &[Node],
    cancelled: &dyn Fn() -> bool,
) -> Result<Option<RecordBatch>, EhError> {
    let schema = node_schema();
    let props = column!(nodes, cancelled, StringArray, |n| serde_json::to_string(
        &n.props
    )?);
    let id = column!(nodes, cancelled, StringArray, |n| n.id.as_str());
    let type_name = column!(nodes, cancelled, StringArray, |n| n.type_name.as_str());
    let first_seen = column!(nodes, cancelled, Int64Array, |n| n.first_seen);
    let last_seen = column!(nodes, cancelled, Int64Array, |n| n.last_seen);
    let active = column!(nodes, cancelled, BooleanArray, |n| n.active);
    let origin = column!(nodes, cancelled, StringArray, |n| n.origin.clone());
    let source = column!(nodes, cancelled, StringArray, |n| n.source.as_str());
    let execution_id = column!(nodes, cancelled, StringArray, |n| n.execution_id.as_str());
    let version_created = column!(nodes, cancelled, UInt64Array, |n| n.version_created);
    let version_updated = column!(nodes, cancelled, UInt64Array, |n| n.version_updated);
    let batch = RecordBatch::try_new(
        schema,
        vec![
            id,
            type_name,
            props,
            first_seen,
            last_seen,
            active,
            origin,
            source,
            execution_id,
            version_created,
            version_updated,
        ],
    )
    .map_err(arrow_err)?;
    Ok(Some(batch))
}

/// [`edges_to_batch`], giving up (`Ok(None)`) as soon as `cancelled` returns
/// `true`; as [`nodes_to_batch_unless`] with 13 columns: `13 + 13 * ((m - 1) /
/// 4096)` polls for `m > 0` edges that are never cancelled, 13 for none.
pub fn edges_to_batch_unless(
    edges: &[Edge],
    cancelled: &dyn Fn() -> bool,
) -> Result<Option<RecordBatch>, EhError> {
    let schema = edge_schema();
    let props = column!(edges, cancelled, StringArray, |e| serde_json::to_string(
        &e.props
    )?);
    let id = column!(edges, cancelled, StringArray, |e| e.id.as_str());
    let src = column!(edges, cancelled, StringArray, |e| e.src.as_str());
    let dst = column!(edges, cancelled, StringArray, |e| e.dst.as_str());
    let type_name = column!(edges, cancelled, StringArray, |e| e.type_name.as_str());
    let first_seen = column!(edges, cancelled, Int64Array, |e| e.first_seen);
    let last_seen = column!(edges, cancelled, Int64Array, |e| e.last_seen);
    let active = column!(edges, cancelled, BooleanArray, |e| e.active);
    let origin = column!(edges, cancelled, StringArray, |e| e.origin.clone());
    let source = column!(edges, cancelled, StringArray, |e| e.source.as_str());
    let execution_id = column!(edges, cancelled, StringArray, |e| e.execution_id.as_str());
    let version_created = column!(edges, cancelled, UInt64Array, |e| e.version_created);
    let version_updated = column!(edges, cancelled, UInt64Array, |e| e.version_updated);
    let batch = RecordBatch::try_new(
        schema,
        vec![
            id,
            src,
            dst,
            type_name,
            props,
            first_seen,
            last_seen,
            active,
            origin,
            source,
            execution_id,
            version_created,
            version_updated,
        ],
    )
    .map_err(arrow_err)?;
    Ok(Some(batch))
}

pub fn batch_to_nodes(batch: &RecordBatch) -> Result<Vec<Node>, EhError> {
    let id = strings(batch, "id")?;
    let type_name = strings(batch, "type")?;
    let props_json = strings(batch, "props_json")?;
    let first_seen = i64s(batch, "first_seen")?;
    let last_seen = i64s(batch, "last_seen")?;
    let active = bools(batch, "active")?;
    let origin = opt_strings(batch, "origin")?;
    let source = strings(batch, "source")?;
    let execution_id = strings(batch, "execution_id")?;
    let version_created = u64s(batch, "version_created")?;
    let version_updated = u64s(batch, "version_updated")?;
    let mut nodes = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        let props = serde_json::from_str(props_json.value(i))?;
        nodes.push(Node {
            id: id.value(i).to_string(),
            type_name: type_name.value(i).to_string(),
            props,
            first_seen: first_seen.value(i),
            last_seen: last_seen.value(i),
            active: active.value(i),
            origin: opt_at(origin, i),
            source: source.value(i).to_string(),
            execution_id: execution_id.value(i).to_string(),
            version_created: version_created.value(i),
            version_updated: version_updated.value(i),
        });
    }
    Ok(nodes)
}

pub fn batch_to_edges(batch: &RecordBatch) -> Result<Vec<Edge>, EhError> {
    let id = strings(batch, "id")?;
    let src = strings(batch, "src")?;
    let dst = strings(batch, "dst")?;
    let type_name = strings(batch, "type")?;
    let props_json = strings(batch, "props_json")?;
    let first_seen = i64s(batch, "first_seen")?;
    let last_seen = i64s(batch, "last_seen")?;
    let active = bools(batch, "active")?;
    let origin = opt_strings(batch, "origin")?;
    let source = strings(batch, "source")?;
    let execution_id = strings(batch, "execution_id")?;
    let version_created = u64s(batch, "version_created")?;
    let version_updated = u64s(batch, "version_updated")?;
    let mut edges = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        let props = serde_json::from_str(props_json.value(i))?;
        edges.push(Edge {
            id: id.value(i).to_string(),
            src: src.value(i).to_string(),
            dst: dst.value(i).to_string(),
            type_name: type_name.value(i).to_string(),
            props,
            first_seen: first_seen.value(i),
            last_seen: last_seen.value(i),
            active: active.value(i),
            origin: opt_at(origin, i),
            source: source.value(i).to_string(),
            execution_id: execution_id.value(i).to_string(),
            version_created: version_created.value(i),
            version_updated: version_updated.value(i),
        });
    }
    Ok(edges)
}

/// Write `batch` as an Arrow IPC file with the explicit layout the read-only
/// `arrow_view` reader requires: 64-byte alignment, no legacy format, metadata V5
/// (equal to `IpcWriteOptions::default()` in arrow-ipc 53, so the bytes do not change).
pub fn batches_to_ipc(batch: &RecordBatch) -> Result<Vec<u8>, EhError> {
    let options = IpcWriteOptions::try_new(64, false, MetadataVersion::V5).map_err(arrow_err)?;
    let mut cursor = Cursor::new(Vec::new());
    {
        let mut writer = FileWriter::try_new_with_options(&mut cursor, &batch.schema(), options)
            .map_err(arrow_err)?;
        writer.write(batch).map_err(arrow_err)?;
        writer.finish().map_err(arrow_err)?;
    }
    Ok(cursor.into_inner())
}

pub fn ipc_to_batches(bytes: &[u8]) -> Result<Vec<RecordBatch>, EhError> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    let cursor = Cursor::new(bytes);
    let reader = FileReader::try_new(cursor, None).map_err(arrow_err)?;
    let mut out = Vec::new();
    for batch in reader {
        out.push(batch.map_err(arrow_err)?);
    }
    Ok(out)
}

/// Upper bound of what [`ipc_node_mismatch`] / [`ipc_edge_mismatch`] allocate besides
/// one copy of the file: arrow-ipc's footer and message buffers (each <= 64 KiB, the
/// fixed-schema reader's limit), the converted schema and the array headers.
pub(crate) const IPC_CHECK_SLACK: u64 = 4 * (64 << 10);

/// The first row at which arrow-ipc's own reader of `bytes` differs from the decoded
/// `rows` (every column; `props_json` compared as the raw text `props_json(row)`
/// returns), or the row count where the counts differ; `None` if all agree. It
/// allocates only arrow-ipc's buffers (the footer, each block once: at most the file
/// size plus [`IPC_CHECK_SLACK`]) and no row values.
pub(crate) fn ipc_node_mismatch<'v>(
    bytes: &[u8],
    rows: &[Node],
    props_json: impl Fn(u32) -> Result<&'v str, EhError>,
) -> Result<Option<usize>, EhError> {
    let reader = FileReader::try_new(Cursor::new(bytes), None).map_err(arrow_err)?;
    let mut base = 0usize;
    for batch in reader {
        let batch = batch.map_err(arrow_err)?;
        let id = strings(&batch, "id")?;
        let type_name = strings(&batch, "type")?;
        let props = strings(&batch, "props_json")?;
        let first_seen = i64s(&batch, "first_seen")?;
        let last_seen = i64s(&batch, "last_seen")?;
        let active = bools(&batch, "active")?;
        let origin = opt_strings(&batch, "origin")?;
        let source = strings(&batch, "source")?;
        let execution_id = strings(&batch, "execution_id")?;
        let version_created = u64s(&batch, "version_created")?;
        let version_updated = u64s(&batch, "version_updated")?;
        for i in 0..batch.num_rows() {
            let row = base + i;
            let Some(n) = rows.get(row) else {
                return Ok(Some(row));
            };
            let same = n.id == id.value(i)
                && n.type_name == type_name.value(i)
                && props.value(i) == props_json(row as u32)?
                && n.first_seen == first_seen.value(i)
                && n.last_seen == last_seen.value(i)
                && n.active == active.value(i)
                && n.origin.as_deref() == opt_ref(origin, i)
                && n.source == source.value(i)
                && n.execution_id == execution_id.value(i)
                && n.version_created == version_created.value(i)
                && n.version_updated == version_updated.value(i);
            if !same {
                return Ok(Some(row));
            }
        }
        base += batch.num_rows();
    }
    Ok((base != rows.len()).then_some(base))
}

/// [`ipc_node_mismatch`] for edges.
pub(crate) fn ipc_edge_mismatch<'v>(
    bytes: &[u8],
    rows: &[Edge],
    props_json: impl Fn(u32) -> Result<&'v str, EhError>,
) -> Result<Option<usize>, EhError> {
    let reader = FileReader::try_new(Cursor::new(bytes), None).map_err(arrow_err)?;
    let mut base = 0usize;
    for batch in reader {
        let batch = batch.map_err(arrow_err)?;
        let id = strings(&batch, "id")?;
        let src = strings(&batch, "src")?;
        let dst = strings(&batch, "dst")?;
        let type_name = strings(&batch, "type")?;
        let props = strings(&batch, "props_json")?;
        let first_seen = i64s(&batch, "first_seen")?;
        let last_seen = i64s(&batch, "last_seen")?;
        let active = bools(&batch, "active")?;
        let origin = opt_strings(&batch, "origin")?;
        let source = strings(&batch, "source")?;
        let execution_id = strings(&batch, "execution_id")?;
        let version_created = u64s(&batch, "version_created")?;
        let version_updated = u64s(&batch, "version_updated")?;
        for i in 0..batch.num_rows() {
            let row = base + i;
            let Some(e) = rows.get(row) else {
                return Ok(Some(row));
            };
            let same = e.id == id.value(i)
                && e.src == src.value(i)
                && e.dst == dst.value(i)
                && e.type_name == type_name.value(i)
                && props.value(i) == props_json(row as u32)?
                && e.first_seen == first_seen.value(i)
                && e.last_seen == last_seen.value(i)
                && e.active == active.value(i)
                && e.origin.as_deref() == opt_ref(origin, i)
                && e.source == source.value(i)
                && e.execution_id == execution_id.value(i)
                && e.version_created == version_created.value(i)
                && e.version_updated == version_updated.value(i);
            if !same {
                return Ok(Some(row));
            }
        }
        base += batch.num_rows();
    }
    Ok((base != rows.len()).then_some(base))
}

fn opt_ref(array: &StringArray, index: usize) -> Option<&str> {
    (!array.is_null(index)).then(|| array.value(index))
}

pub fn ipc_to_nodes(bytes: &[u8]) -> Result<Vec<Node>, EhError> {
    let mut nodes = Vec::new();
    for batch in ipc_to_batches(bytes)? {
        nodes.extend(batch_to_nodes(&batch)?);
    }
    Ok(nodes)
}

pub fn ipc_to_edges(bytes: &[u8]) -> Result<Vec<Edge>, EhError> {
    let mut edges = Vec::new();
    for batch in ipc_to_batches(bytes)? {
        edges.extend(batch_to_edges(&batch)?);
    }
    Ok(edges)
}

pub fn batch_memory_size(batch: &RecordBatch) -> u64 {
    batch
        .columns()
        .iter()
        .map(|column| column.get_array_memory_size() as u64)
        .sum()
}

fn strings<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray, EhError> {
    downcast(batch, name)
}

fn opt_strings<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray, EhError> {
    downcast(batch, name)
}

fn i64s<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int64Array, EhError> {
    downcast(batch, name)
}

fn u64s<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a UInt64Array, EhError> {
    downcast(batch, name)
}

fn bools<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a BooleanArray, EhError> {
    downcast(batch, name)
}

fn downcast<'a, T: Array + 'static>(batch: &'a RecordBatch, name: &str) -> Result<&'a T, EhError> {
    let column = batch
        .column_by_name(name)
        .ok_or_else(|| EhError::unavailable(format!("arrow batch missing column {name}")))?;
    column
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| EhError::unavailable(format!("arrow column {name} has an unexpected type")))
}

fn opt_at(array: &StringArray, index: usize) -> Option<String> {
    if array.is_null(index) {
        None
    } else {
        Some(array.value(index).to_string())
    }
}

fn arrow_err(err: impl std::fmt::Display) -> EhError {
    EhError::unavailable(format!("arrow: {err}"))
}
