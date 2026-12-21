//! `graph.csr` layout 1 (piece 3, section 2): the exact 512-byte header, the 6 x 32
//! section table, canonical placement, golden bytes and determinism. Every offset and
//! CRC is recomputed here from the spec, not taken from the crate.

mod common;

use std::fs;

use common::*;
use ehgraph_core::Scope;
use ehgraph_store::csr::{write_csr, CsrBuild, CsrIdentity, CsrLayout, SliceSource};
use ehgraph_store::mapped::SnapshotBytes;
use ehgraph_store::vdigest::fsverity_digest;
use ehgraph_store::{SnapshotFiles, SnapshotSelector};

fn align64(v: usize) -> usize {
    (v + 63) & !63
}

/// Every header field at its 2.2 offset, every table entry per 2.3, every gap zero,
/// every CRC right.
fn check_layout(b: &[u8], n: u64, m: u64, graph_version: u64, snapshot_id: &str, namespace: &str) {
    assert_eq!(&b[0..8], b"EHGRCSR\0", "magic");
    assert_eq!(u32_at(b, 8), 1, "layout_version");
    assert_eq!(&b[12..16], &[0x04, 0x03, 0x02, 0x01], "byte_order on disk");
    assert_eq!(u32_at(b, 16), 512, "header_len");
    assert_eq!(u32_at(b, 20), 0, "required_flags");
    assert_eq!(b[24], 4, "ordinal_width");
    assert_eq!(b[25], 4, "offset_width");
    assert_eq!(b[26], 0, "id_lookup");
    assert_eq!(b[27], 1, "checksum_alg");
    assert_eq!(u32_at(b, 28), 6, "section_count");
    assert_eq!(u64_at(b, 32), 512, "section_table_offset");
    assert_eq!(u64_at(b, 40), b.len() as u64, "file_len");
    assert_eq!(u64_at(b, 48), graph_version, "graph_version");
    assert_eq!(u64_at(b, 56), n, "node_count");
    assert_eq!(u64_at(b, 64), m, "edge_count");
    let c = u64_at(b, 72);
    assert!(c <= m, "C <= M");
    assert_eq!(u64_at(b, 80), 0, "reserved at 80");
    let id = &b[168..232];
    assert_eq!(&id[..snapshot_id.len()], snapshot_id.as_bytes());
    assert!(
        id[snapshot_id.len()..].iter().all(|x| *x == 0),
        "snapshot_id NUL padding"
    );
    let ns = &b[232..360];
    assert_eq!(&ns[..namespace.len()], namespace.as_bytes());
    assert!(
        ns[namespace.len()..].iter().all(|x| *x == 0),
        "namespace NUL padding"
    );
    assert_eq!(
        u32_at(b, 360),
        crc32fast::hash(&b[512..704]),
        "section_table_crc32"
    );
    assert_eq!(u32_at(b, 364), 1, "file_digest_alg");
    assert!(b[368..508].iter().all(|x| *x == 0), "reserved [368, 508)");
    assert_eq!(u32_at(b, 508), crc32fast::hash(&b[..508]), "header_crc32");

    // Section table: kinds 1..6, REQUIRED, canonical offsets, exact lengths.
    let (d_off, _) = section(b, 5);
    let d = u64_at(b, d_off);
    let s = u64_at(b, d_off + 8);
    let want_len = [
        8 * m,
        4 * (n + 1),
        4 * c,
        4 * (n + 1),
        4 * c,
        16 + 4 * (d + 1) + s,
    ];
    let mut prev_end = 704usize;
    for (k, want) in want_len.iter().enumerate() {
        let e = 512 + 32 * k;
        assert_eq!(u32_at(b, e), k as u32 + 1, "kind of entry {k}");
        assert_eq!(u32_at(b, e + 4), 1, "flags of entry {k}");
        assert_eq!(u32_at(b, e + 28), 0, "reserved of entry {k}");
        let (off, len) = section(b, k);
        let want_off = if k == 0 { 704 } else { align64(prev_end) };
        assert_eq!(off, want_off, "offset of section {}", k + 1);
        assert_eq!(len as u64, *want, "length of section {}", k + 1);
        assert!(
            b[prev_end..off].iter().all(|x| *x == 0),
            "gap before section {}",
            k + 1
        );
        assert_eq!(
            u32_at(b, e + 24),
            crc32fast::hash(&b[off..off + len]),
            "crc of section {}",
            k + 1
        );
        prev_end = off + len;
    }
    assert_eq!(prev_end, b.len(), "file_len = end of the last section");
}

#[test]
fn the_writer_produces_the_exact_512_byte_header_and_six_sections() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    let sdir = snap_dir(dir.path(), &id);
    let bytes = fs::read(sdir.join("graph.csr")).unwrap();
    let meta = json(&sdir.join("meta.json"));
    let n = meta["nodes"].as_u64().unwrap();
    let m = meta["edges"].as_u64().unwrap();
    check_layout(
        &bytes,
        n,
        m,
        meta["graph_version"].as_u64().unwrap(),
        &id,
        NS,
    );
    // Arrow lengths and digests bound in the header.
    let nodes = fs::read(sdir.join("nodes.arrow")).unwrap();
    let edges = fs::read(sdir.join("edges.arrow")).unwrap();
    assert_eq!(u64_at(&bytes, 88), nodes.len() as u64);
    assert_eq!(u64_at(&bytes, 96), edges.len() as u64);
    assert_eq!(&bytes[104..136], &fsverity_digest(&nodes));
    assert_eq!(&bytes[136..168], &fsverity_digest(&edges));
    // No dangling ids in a full snapshot of a writer-valid graph: DANGLING_IDS is
    // `D = 0, S = 0, off[1] = [0]`.
    let (off, len) = section(&bytes, 5);
    assert_eq!(
        (u64_at(&bytes, off), u64_at(&bytes, off + 8), len),
        (0, 0, 20)
    );
    // C excludes the inactive edge and the edges of the inactive node.
    let c = u64_at(&bytes, 72);
    assert!(c > 0 && c < m, "C = {c}, M = {m}");

    // The read-only open sees the same graph as the writable store.
    let snap =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), &opts())
            .unwrap();
    let graph = store.load_snapshot(NS, &id).unwrap();
    let ehgraph_store::SnapshotBacking::Heap(views) = snap.backing() else {
        panic!(
            "a safe open without fs-verity is Heap, got {:?}",
            snap.kind()
        );
    };
    assert_eq!(views.nodes.rows(), graph.nodes.len());
    for (row, (nid, node)) in graph.nodes.iter().enumerate() {
        assert_eq!(views.nodes.find_node(nid).unwrap(), Some(row as u32));
        assert_eq!(&views.nodes.node(row as u32).unwrap(), node);
    }
    for (row, (eid, edge)) in graph.edges.iter().enumerate() {
        assert_eq!(views.edges.find_edge(eid).unwrap(), Some(row as u32));
        assert_eq!(&views.edges.edge(row as u32).unwrap(), edge);
    }
}

fn tiny_identity() -> CsrIdentity<'static> {
    CsrIdentity {
        graph_version: 9,
        snapshot_id: "snap-9-1",
        namespace: "tiny",
        nodes_arrow_len: 1234,
        edges_arrow_len: 5678,
        nodes_arrow_digest: [0x11; 32],
        edges_arrow_digest: [0x22; 32],
    }
}

/// Regenerate the golden files: `cargo test -p ehgraph-store --test csr_format -- --ignored`.
#[test]
#[ignore]
fn bless_csr_v1_tiny_fixtures() {
    BLESS.with(|b| b.set(true));
    golden_csr_v1_tiny_fixtures_round_trip();
}

#[test]
fn golden_csr_v1_tiny_fixtures_round_trip() {
    // (a) M > N and an empty section: every edge is inactive or dangling, so C = 0
    //     and OUT_EDGES / IN_EDGES are empty.
    let nodes = vec![node("a", true), node("b", true)];
    let edges = vec![
        edge("e1", "a", "b", false),
        edge("e2", "a", "zz", true),
        edge("e3", "yy", "b", true),
    ];
    let src = SliceSource {
        nodes: &nodes,
        edges: &edges,
    };
    let bytes = write_csr(&CsrBuild::from_source(&src).unwrap(), &tiny_identity()).unwrap();
    check_layout(&bytes, 2, 3, 9, "snap-9-1", "tiny");
    assert_eq!(u64_at(&bytes, 72), 0, "C = 0");
    assert_eq!(section(&bytes, 2).1, 0);
    assert_eq!(section(&bytes, 4).1, 0);
    golden(
        &fixtures().join("csr-v1-tiny").join("empty-sections.csr"),
        &bytes,
    );

    // (b) traversable edges, a self-loop, a parallel edge, an inactive node.
    let nodes = vec![node("a", true), node("b", true), node("c", false)];
    let edges = vec![
        edge("e1", "a", "b", true),
        edge("e2", "a", "b", true),
        edge("e3", "b", "b", true),
        edge("e4", "b", "c", true),
        edge("e5", "q", "a", true),
    ];
    let src = SliceSource {
        nodes: &nodes,
        edges: &edges,
    };
    let again = write_csr(&CsrBuild::from_source(&src).unwrap(), &tiny_identity()).unwrap();
    let bytes = write_csr(&CsrBuild::from_source(&src).unwrap(), &tiny_identity()).unwrap();
    assert_eq!(bytes, again, "the same input gives identical bytes");
    check_layout(&bytes, 3, 5, 9, "snap-9-1", "tiny");
    assert_eq!(u64_at(&bytes, 72), 3, "C = 3 (e1, e2, e3)");
    golden(
        &fixtures().join("csr-v1-tiny").join("traversable.csr"),
        &bytes,
    );

    // The checked-in bytes open and expose the adjacency.
    let csr = CsrLayout::open(SnapshotBytes::heap_copy(&bytes), "snap-9-1").unwrap();
    assert_eq!(csr.out_edges_of(0).unwrap(), &[0, 1]);
    assert_eq!(csr.in_edges_of(1).unwrap(), &[0, 1, 2]);
    assert_eq!(csr.out_edges_of(2).unwrap(), &[] as &[u32]);
    assert_eq!(csr.endpoint(4).unwrap(), (u32::MAX, 0));
    assert_eq!(csr.dangling_id(0).unwrap(), "q");
    assert_eq!(csr.find_dangling("q").unwrap(), Some(0));
    assert!(
        csr.out_edges_of(3).is_err(),
        "out-of-range ordinals are errors, not panics"
    );
}

#[test]
fn snapshots_of_generated_graphs_are_deterministic_and_validate() {
    // Empty graph, a hub, M >> N, all-dangling: each snapshot validates under Full.
    let cases: Vec<(
        &str,
        Vec<ehgraph_core::NodeInput>,
        Vec<ehgraph_core::EdgeInput>,
    )> = vec![
        (
            "hub",
            (0..10).map(node_input).collect(),
            (1..10).map(|i| edge_input(&dev(0), &dev(i), "H")).collect(),
        ),
        (
            "dense",
            (0..3).map(node_input).collect(),
            (0..60)
                .map(|i| edge_input(&dev(i % 3), &dev((i / 3) % 3), &format!("T{i}")))
                .collect(),
        ),
        (
            "ring",
            (0..5).map(node_input).collect(),
            (0..5)
                .map(|i| edge_input(&dev(i), &dev((i + 1) % 5), "R"))
                .collect(),
        ),
    ];
    for (name, nodes, edges) in cases {
        let dir = tempfile::tempdir().unwrap();
        let store = ehgraph_store::Store::open(cfg(dir.path())).unwrap();
        write(&store, nodes, edges, 5);
        let a = store.create_snapshot(NS, &Scope::Full).unwrap();
        let b = store.create_snapshot(NS, &Scope::Full).unwrap();
        let bytes_a = fs::read(snap_dir(dir.path(), &a.snapshot_id).join("graph.csr")).unwrap();
        let bytes_b = fs::read(snap_dir(dir.path(), &b.snapshot_id).join("graph.csr")).unwrap();
        // Same graph, different snapshot id: identical except the id field and CRCs.
        assert_eq!(bytes_a.len(), bytes_b.len(), "{name}");
        assert_eq!(
            bytes_a[704..],
            bytes_b[704..],
            "{name}: sections are a function of the Arrow files"
        );
        let mut o = opts();
        o.verify = ehgraph_store::VerifyLevel::Rebuild;
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(b.snapshot_id), &o)
            .unwrap_or_else(|err| panic!("{name}: {}", err.message));
    }
    // An empty namespace snapshot.
    let dir = tempfile::tempdir().unwrap();
    let store = ehgraph_store::Store::open(cfg(dir.path())).unwrap();
    write(&store, vec![node_input(1)], vec![], 1);
    store
        .deactivate(ehgraph_store::DeactivateRequest {
            namespace: NS.into(),
            ids: vec![dev(1)],
            origin: None,
            source: None,
            not_seen_since_ms: None,
            idempotency_key: None,
            execution_id: "e".into(),
            ts_ms: 2,
        })
        .unwrap();
    let info = store.create_snapshot(NS, &Scope::Full).unwrap();
    SnapshotFiles::open_in_data_dir(
        dir.path(),
        NS,
        SnapshotSelector::Id(info.snapshot_id),
        &opts(),
    )
    .unwrap();
}
