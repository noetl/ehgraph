//! Acceptance test 1 (piece 3, section 8, R5-P1-01): the real snapshot writer's
//! Arrow files (0, 13 and 64 rows) are byte-equal to the checked-in golden files, the
//! schema message sits at offset 64 with `[6, 64)` zero, and the fixed-schema reader
//! (2.6) returns exactly what `ipc_to_nodes` / `ipc_to_edges` decode.

mod common;

use std::collections::BTreeMap;

use common::*;
use ehgraph_core::{Edge, Node, PropValue};
use ehgraph_store::arrow_view::{ArrowView, TableKind};
use ehgraph_store::mapped::SnapshotBytes;
use ehgraph_store::{batches_to_ipc, edges_to_batch, ipc_to_edges, ipc_to_nodes, nodes_to_batch};

fn nodes(rows: usize) -> Vec<Node> {
    (0..rows)
        .map(|i| {
            let mut props = BTreeMap::new();
            props.insert("i".to_string(), PropValue::Int(i as i64));
            if i % 3 == 0 {
                props.insert("name".to_string(), PropValue::String(format!("n{i}\u{e9}")));
            }
            Node {
                id: format!("node:{i:04}"),
                type_name: if i % 2 == 0 {
                    "Even".into()
                } else {
                    "Odd".into()
                },
                props,
                first_seen: i as i64,
                last_seen: 2 * i as i64,
                active: i % 5 != 4,
                origin: (i % 3 == 1).then(|| format!("origin-{i}")),
                source: "golden".into(),
                execution_id: format!("exec-{}", i % 2),
                version_created: 1 + i as u64,
                version_updated: 2 + i as u64,
            }
        })
        .collect()
}

fn edges(rows: usize) -> Vec<Edge> {
    (0..rows)
        .map(|i| {
            let mut props = BTreeMap::new();
            props.insert("w".to_string(), PropValue::Float(i as f64 / 4.0));
            Edge {
                id: format!("edge:{i:04}"),
                src: format!("node:{:04}", i % 7),
                dst: format!("node:{:04}", (i * 3) % 11),
                type_name: "LINK".into(),
                props,
                first_seen: i as i64,
                last_seen: i as i64 + 1,
                active: i % 6 != 5,
                origin: (i % 4 == 0).then(|| "o".to_string()),
                source: "golden".into(),
                execution_id: "exec".into(),
                version_created: 3,
                version_updated: 4 + i as u64,
            }
        })
        .collect()
}

fn check_envelope(bytes: &[u8]) {
    assert_eq!(&bytes[..6], b"ARROW1");
    assert!(bytes[6..64].iter().all(|b| *b == 0), "[6, 64) is zero");
    assert_eq!(
        &bytes[64..68],
        &[0xFF; 4],
        "the schema message (continuation marker) is at offset 64"
    );
    assert_eq!(&bytes[bytes.len() - 6..], b"ARROW1");
}

fn golden_case(rows: usize) {
    let dir = fixtures().join("arrow-v5-a64").join(format!("rows-{rows}"));
    let n = nodes(rows);
    let e = edges(rows);
    let node_bytes = batches_to_ipc(&nodes_to_batch(&n).unwrap()).unwrap();
    let edge_bytes = batches_to_ipc(&edges_to_batch(&e).unwrap()).unwrap();
    golden(&dir.join("nodes.arrow"), &node_bytes);
    golden(&dir.join("edges.arrow"), &edge_bytes);
    check_envelope(&node_bytes);
    check_envelope(&edge_bytes);

    let nv = ArrowView::open(
        SnapshotBytes::heap_copy(&node_bytes),
        TableKind::Nodes,
        "snap-1-1",
    )
    .unwrap();
    let ev = ArrowView::open(
        SnapshotBytes::heap_copy(&edge_bytes),
        TableKind::Edges,
        "snap-1-1",
    )
    .unwrap();
    let decoded_nodes = ipc_to_nodes(&node_bytes).unwrap();
    let decoded_edges = ipc_to_edges(&edge_bytes).unwrap();
    assert_eq!(decoded_nodes, n);
    assert_eq!(decoded_edges, e);
    assert_eq!(nv.rows(), rows);
    assert_eq!(ev.rows(), rows);
    for (i, node) in decoded_nodes.iter().enumerate() {
        let row = i as u32;
        assert_eq!(&nv.node(row).unwrap(), node);
        assert_eq!(nv.id(row).unwrap(), node.id);
        assert_eq!(nv.active(row).unwrap(), node.active);
        assert_eq!(nv.origin(row).unwrap(), node.origin.as_deref());
        assert_eq!(nv.prop(row, "i").unwrap(), node.props.get("i").cloned());
        assert_eq!(nv.prop(row, "missing").unwrap(), None);
        assert_eq!(nv.find_node(&node.id).unwrap(), Some(row));
    }
    for (j, edge) in decoded_edges.iter().enumerate() {
        let row = j as u32;
        assert_eq!(&ev.edge(row).unwrap(), edge);
        assert_eq!(
            (ev.src(row).unwrap(), ev.dst(row).unwrap()),
            (edge.src.as_str(), edge.dst.as_str())
        );
        assert_eq!(ev.find_edge(&edge.id).unwrap(), Some(row));
    }
    assert_eq!(nv.find_node("node:9999").unwrap(), None);
    assert_eq!(ev.find_edge("").unwrap(), None);
}

/// Regenerate: `cargo test -p ehgraph-store --test arrow_golden -- --ignored`.
#[test]
#[ignore]
fn bless_arrow_golden_files() {
    BLESS.with(|b| b.set(true));
    for rows in [0, 13, 64] {
        golden_case(rows);
    }
}

#[test]
fn writer_output_equals_the_golden_files_with_0_rows() {
    golden_case(0);
}

#[test]
fn writer_output_equals_the_golden_files_with_13_rows() {
    golden_case(13);
}

#[test]
fn writer_output_equals_the_golden_files_with_64_rows() {
    golden_case(64);
}

#[test]
fn a_schema_message_at_offset_8_is_refused() {
    // Move the schema message from offset 64 to 8 (the draft-5 assumption): the
    // reader refuses rather than guessing.
    let bytes = batches_to_ipc(&nodes_to_batch(&nodes(13)).unwrap()).unwrap();
    let mut moved = bytes[..8].to_vec();
    moved.extend_from_slice(&bytes[64..]);
    assert!(ArrowView::open(
        SnapshotBytes::heap_copy(&moved),
        TableKind::Nodes,
        "snap-1-1"
    )
    .is_err());
    let mut dirty = bytes.clone();
    dirty[20] = 1;
    let err = ArrowView::open(
        SnapshotBytes::heap_copy(&dirty),
        TableKind::Nodes,
        "snap-1-1",
    )
    .unwrap_err();
    assert!(err.message.contains("damaged"), "{}", err.message);
    // The nodes file is not an edges file.
    assert!(ArrowView::open(
        SnapshotBytes::heap_copy(&bytes),
        TableKind::Edges,
        "snap-1-1"
    )
    .is_err());
}

// ---------------------------------------------------------------------------
// Adversarial layouts (P2-7): every malformed buffer bound, padding byte, footer and
// alignment is a `damaged` refusal of `ArrowView::open`, never a panic.

/// The 13-row golden nodes file (checked against the fixture first).
fn golden_nodes() -> Vec<u8> {
    let bytes = batches_to_ipc(&nodes_to_batch(&nodes(13)).unwrap()).unwrap();
    let fixture = std::fs::read(
        fixtures()
            .join("arrow-v5-a64")
            .join("rows-13")
            .join("nodes.arrow"),
    )
    .unwrap();
    assert_eq!(bytes, fixture, "writer output equals the golden file");
    bytes
}

/// Where the parts of an Arrow file are, read independently with `arrow_ipc`.
struct Layout {
    footer_start: usize,
    footer_len: usize,
    block_offset: usize,
    meta_len: usize,
    body_start: usize,
    body_len: usize,
    /// `(offset, length)` of every body buffer, relative to the body.
    buffers: Vec<(u64, u64)>,
}

fn layout(bytes: &[u8]) -> Layout {
    let len = bytes.len();
    let footer_len = u32_at(bytes, len - 10) as usize;
    let footer_start = len - 10 - footer_len;
    let footer = arrow_ipc::root_as_footer(&bytes[footer_start..len - 10]).unwrap();
    let block = footer.recordBatches().unwrap().get(0);
    let block_offset = block.offset() as usize;
    let meta_len = block.metaDataLength() as usize;
    let body_len = block.bodyLength() as usize;
    let msg =
        arrow_ipc::root_as_message(&bytes[block_offset + 8..block_offset + meta_len]).unwrap();
    let batch = msg.header_as_record_batch().unwrap();
    let buffers = batch
        .buffers()
        .unwrap()
        .iter()
        .map(|b| (b.offset() as u64, b.length() as u64))
        .collect();
    Layout {
        footer_start,
        footer_len,
        block_offset,
        meta_len,
        body_start: block_offset + meta_len,
        body_len,
        buffers,
    }
}

/// The single position of `needle` inside `bytes[range]`.
fn find_once(bytes: &[u8], range: std::ops::Range<usize>, needle: &[u8]) -> usize {
    let hits: Vec<usize> = (range.start..=range.end - needle.len())
        .filter(|at| &bytes[*at..*at + needle.len()] == needle)
        .collect();
    assert_eq!(
        hits.len(),
        1,
        "needle {needle:?} occurs {} times",
        hits.len()
    );
    hits[0]
}

/// The position of buffer `i`'s `(offset: i64, length: i64)` struct in the record
/// batch message.
fn buffer_struct_at(bytes: &[u8], l: &Layout, i: usize) -> usize {
    let (off, len) = l.buffers[i];
    let mut needle = (off as i64).to_le_bytes().to_vec();
    needle.extend_from_slice(&(len as i64).to_le_bytes());
    find_once(bytes, l.block_offset + 8..l.body_start, &needle)
}

/// The position of the footer's `Block { offset: i64, metaDataLength: i32, pad,
/// bodyLength: i64 }`.
fn block_struct_at(bytes: &[u8], l: &Layout) -> usize {
    let mut needle = (l.block_offset as i64).to_le_bytes().to_vec();
    needle.extend_from_slice(&(l.meta_len as i32).to_le_bytes());
    let at = find_once(
        bytes,
        l.footer_start..l.footer_start + l.footer_len,
        &needle,
    );
    assert_eq!(
        u64_at(bytes, at + 16),
        l.body_len as u64,
        "bodyLength follows at +16"
    );
    at
}

fn refused(bytes: &[u8], what: &str) {
    match ArrowView::open(
        SnapshotBytes::heap_copy(bytes),
        TableKind::Nodes,
        "snap-1-1",
    ) {
        Ok(_) => panic!("{what}: accepted"),
        Err(err) => assert!(err.message.contains("damaged"), "{what}: {}", err.message),
    }
}

#[test]
fn malformed_buffer_bounds_are_refused() {
    let bytes = golden_nodes();
    let l = layout(&bytes);
    assert_eq!(l.buffers.len(), TableKind::Nodes.buffer_count());
    let last = l.buffers.len() - 1;
    let cases: Vec<(&str, usize, i64, i64)> = vec![
        (
            "offsets buffer longer than rows + 1",
            1,
            l.buffers[1].0 as i64,
            l.buffers[1].1 as i64 + 4,
        ),
        (
            "offsets buffer shorter than rows + 1",
            1,
            l.buffers[1].0 as i64,
            l.buffers[1].1 as i64 - 4,
        ),
        ("negative length", 1, l.buffers[1].0 as i64, -1),
        ("negative offset", 1, -64, l.buffers[1].1 as i64),
        (
            "last buffer runs past the body",
            last,
            l.buffers[last].0 as i64,
            l.body_len as i64 * 2,
        ),
        (
            "buffer overlapping its predecessor",
            1,
            0,
            l.buffers[1].1 as i64,
        ),
        (
            "buffer past the body",
            last,
            l.body_len as i64,
            l.buffers[last].1 as i64,
        ),
        ("huge offset", last, i64::MAX - 8, l.buffers[last].1 as i64),
    ];
    for (what, i, off, len) in cases {
        let at = buffer_struct_at(&bytes, &l, i);
        let mut bad = bytes.clone();
        bad[at..at + 8].copy_from_slice(&off.to_le_bytes());
        bad[at + 8..at + 16].copy_from_slice(&len.to_le_bytes());
        refused(&bad, what);
    }
    // A Utf8 column whose last offset points past its data buffer.
    let mut bad = bytes.clone();
    let rows = 13usize;
    let last_offset = l.body_start + l.buffers[1].0 as usize + rows * 4;
    let past = (l.buffers[2].1 as i32) + 64;
    bad[last_offset..last_offset + 4].copy_from_slice(&past.to_le_bytes());
    refused(&bad, "last Utf8 offset past its data");
    // A first offset that is not 0.
    let mut bad = bytes.clone();
    let first_offset = l.body_start + l.buffers[1].0 as usize;
    bad[first_offset..first_offset + 4].copy_from_slice(&1i32.to_le_bytes());
    refused(&bad, "first Utf8 offset not 0");
}

#[test]
fn non_zero_padding_is_refused() {
    let bytes = golden_nodes();
    let l = layout(&bytes);
    // Every gap between canonical buffers (and after the last) must be zero.
    let mut gaps = Vec::new();
    let mut end = 0u64;
    for (off, len) in &l.buffers {
        if *off > end {
            gaps.push(end..*off);
        }
        end = off + len;
    }
    if (l.body_len as u64) > end {
        gaps.push(end..l.body_len as u64);
    }
    assert!(
        !gaps.is_empty(),
        "13 rows leave padding after the 2-byte bitmaps"
    );
    for gap in gaps {
        for at in [gap.start, gap.end - 1] {
            let mut bad = bytes.clone();
            bad[l.body_start + at as usize] = 1;
            refused(&bad, &format!("padding byte at body + {at}"));
        }
    }
    // Header padding [6, 64) and the bytes of the EOS marker.
    for at in [6, 63] {
        let mut bad = bytes.clone();
        bad[at] = 1;
        refused(&bad, &format!("header byte {at}"));
    }
    for at in 0..8 {
        let mut bad = bytes.clone();
        bad[l.body_start + l.body_len + at] ^= 0x01;
        refused(&bad, &format!("EOS byte {at}"));
    }
}

#[test]
fn malformed_footers_are_refused() {
    let bytes = golden_nodes();
    let l = layout(&bytes);
    let len = bytes.len();
    let trailer = len - 10;
    for (what, footer_len) in [
        ("zero footer length", 0i32),
        ("negative footer length", -1),
        ("footer longer than the file", len as i32),
        ("footer above MAX_FOOTER", (64 << 10) + 1),
        (
            "footer reaching into the EOS marker",
            l.footer_len as i32 + 8,
        ),
        ("footer missing its first 8 bytes", l.footer_len as i32 - 8),
    ] {
        let mut bad = bytes.clone();
        bad[trailer..trailer + 4].copy_from_slice(&footer_len.to_le_bytes());
        refused(&bad, what);
    }
    let mut bad = bytes.clone();
    bad[len - 1] = b'2';
    refused(&bad, "trailing magic");
    // The footer's block pointing elsewhere.
    let at = block_struct_at(&bytes, &l);
    for (what, offset) in [
        ("block at offset 8", 8i64),
        ("block at the footer", l.footer_start as i64),
        ("negative block", -8),
    ] {
        let mut bad = bytes.clone();
        bad[at..at + 8].copy_from_slice(&offset.to_le_bytes());
        refused(&bad, what);
    }
    // Truncated files: no footer at all.
    for cut in [len - 1, len - 10, l.footer_start, l.body_start] {
        refused(&bytes[..cut], &format!("truncated at {cut}"));
    }
}

#[test]
fn misaligned_lengths_and_offsets_are_refused() {
    let bytes = golden_nodes();
    let l = layout(&bytes);
    // Schema message length: still a multiple of 8, but not of 64.
    let slen = u32_at(&bytes, 68);
    for (what, v) in [
        ("schema length + 8", slen + 8),
        ("schema length - 8", slen - 8),
        ("schema length + 1", slen + 1),
    ] {
        let mut bad = bytes.clone();
        put_u32(&mut bad, 68, v);
        refused(&bad, what);
    }
    // Block metadata and body lengths off the 64-byte grid.
    let at = block_struct_at(&bytes, &l);
    for (what, meta, body) in [
        (
            "metaDataLength + 8",
            l.meta_len as i32 + 8,
            l.body_len as i64,
        ),
        (
            "metaDataLength - 8",
            l.meta_len as i32 - 8,
            l.body_len as i64,
        ),
        ("bodyLength + 8", l.meta_len as i32, l.body_len as i64 + 8),
        ("bodyLength + 64", l.meta_len as i32, l.body_len as i64 + 64),
        ("bodyLength - 64", l.meta_len as i32, l.body_len as i64 - 64),
    ] {
        let mut bad = bytes.clone();
        bad[at + 8..at + 12].copy_from_slice(&meta.to_le_bytes());
        bad[at + 16..at + 24].copy_from_slice(&body.to_le_bytes());
        refused(&bad, what);
    }
    // A buffer moved off its canonical, 64-aligned offset.
    for (what, delta) in [
        ("buffer offset - 8", -8i64),
        ("buffer offset + 8", 8),
        ("buffer offset + 64", 64),
    ] {
        let at = buffer_struct_at(&bytes, &l, 1);
        let mut bad = bytes.clone();
        let off = l.buffers[1].0 as i64 + delta;
        bad[at..at + 8].copy_from_slice(&off.to_le_bytes());
        refused(&bad, what);
    }
}
