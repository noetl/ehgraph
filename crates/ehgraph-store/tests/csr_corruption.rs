//! Corrupt and adversarial `graph.csr` files (piece 3, sections 2.5, 3, O2). Each
//! corrupted file is installed with its digest recorded in `meta.json` and the
//! manifest, and CRCs resealed where stated, so the structural checks — not the
//! identity binding — are what refuse it.

mod common;

use std::fs;
use std::path::Path;

use common::*;
use ehgraph_core::{EdgeInput, ErrorCode, Scope};
use ehgraph_store::csr::{write_csr, CsrBuild, CsrIdentity, SliceSource};
use ehgraph_store::{
    ipc_to_edges, ipc_to_nodes, CsrPolicy, ExpectedSnapshot, ImmutableDir, LegacyBinding, OpenKind,
    RebuildReason, SnapshotFiles, SnapshotSelector, Store,
};

fn open(data: &Path, id: &str) -> Result<SnapshotFiles, ehgraph_core::EhError> {
    SnapshotFiles::open_in_data_dir(data, NS, SnapshotSelector::Id(id.into()), &opts())
}

fn refused(data: &Path, id: &str, what: &str) -> String {
    match open(data, id) {
        Ok(_) => panic!("{what}: a corrupt graph.csr was accepted"),
        Err(err) => {
            assert_eq!(err.code, ErrorCode::Unavailable, "{what}: {}", err.message);
            err.message
        }
    }
}

/// A fresh data dir with one v3 snapshot and its original `graph.csr` bytes.
fn fixture() -> (tempfile::TempDir, String, Vec<u8>) {
    let dir = tempfile::tempdir().unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    let bytes = fs::read(snap_dir(dir.path(), &id).join("graph.csr")).unwrap();
    (dir, id, bytes)
}

#[test]
fn byte_flips_anywhere_are_refused() {
    let (dir, id, original) = fixture();
    let sdir = snap_dir(dir.path(), &id);
    let mut points = vec![
        ("magic", 3usize),
        ("header field", 57),
        ("reserved", 400),
        ("table", 530),
    ];
    for k in 0..6 {
        let (off, len) = section(&original, k);
        if len > 0 {
            points.push(("section", off + len / 2));
        }
        if k > 0 {
            let (prev_off, prev_len) = section(&original, k - 1);
            if prev_off + prev_len < off {
                points.push(("padding", off - 1));
            }
        }
    }
    for (what, at) in points {
        let mut bytes = original.clone();
        bytes[at] ^= 0x5A;
        install_csr(Some(dir.path()), &sdir, &bytes);
        let msg = refused(dir.path(), &id, what);
        assert!(
            msg.contains("damaged") || msg.contains("unsupported"),
            "{what}@{at}: {msg}"
        );
    }
    // Truncated and appended.
    install_csr(Some(dir.path()), &sdir, &original[..original.len() - 1]);
    refused(dir.path(), &id, "truncated");
    let mut longer = original.clone();
    longer.push(0);
    install_csr(Some(dir.path()), &sdir, &longer);
    refused(dir.path(), &id, "appended");
    // A flip without updating meta.json is an identity failure.
    install_csr(Some(dir.path()), &sdir, &original);
    let mut bytes = original.clone();
    bytes[800] ^= 1;
    fs::write(sdir.join("graph.csr"), &bytes).unwrap();
    let msg = refused(dir.path(), &id, "digest");
    assert!(msg.contains("identity") || msg.contains("differs"), "{msg}");
    // The original opens again.
    install_csr(Some(dir.path()), &sdir, &original);
    open(dir.path(), &id).unwrap();
}

#[test]
fn header_values_are_checked_even_with_valid_crcs() {
    let (dir, id, original) = fixture();
    let sdir = snap_dir(dir.path(), &id);
    type Edit = Box<dyn Fn(&mut Vec<u8>)>;
    let cases: Vec<(&str, Edit, bool)> = vec![
        ("bad magic", Box::new(|b: &mut Vec<u8>| b[0] = b'X'), false),
        (
            "byte order",
            Box::new(|b: &mut Vec<u8>| put_u32(b, 12, 0x0403_0201)),
            false,
        ),
        (
            "required flag",
            Box::new(|b: &mut Vec<u8>| put_u32(b, 20, 1)),
            true,
        ),
        ("checksum alg", Box::new(|b: &mut Vec<u8>| b[27] = 2), true),
        (
            "file digest alg",
            Box::new(|b: &mut Vec<u8>| put_u32(b, 364, 2)),
            true,
        ),
        ("id_lookup", Box::new(|b: &mut Vec<u8>| b[26] = 1), false),
        (
            "layout 2",
            Box::new(|b: &mut Vec<u8>| put_u32(b, 8, 2)),
            true,
        ),
        (
            "reserved 80",
            Box::new(|b: &mut Vec<u8>| put_u64(b, 80, 1)),
            false,
        ),
        (
            "ordinal width",
            Box::new(|b: &mut Vec<u8>| b[24] = 8),
            false,
        ),
        (
            "snapshot id padding",
            Box::new(|b: &mut Vec<u8>| b[231] = b'x'),
            false,
        ),
        (
            "C > M",
            Box::new(|b: &mut Vec<u8>| {
                let m = u64_at(b, 64);
                put_u64(b, 72, m + 1)
            }),
            false,
        ),
        (
            "non-canonical offset",
            Box::new(|b: &mut Vec<u8>| {
                // Move section 6 one alignment step later (an extra zero gap).
                let e = 512 + 32 * 5;
                let off = u64_at(b, e + 8);
                let len = u64_at(b, e + 16) as usize;
                let data = b[off as usize..off as usize + len].to_vec();
                b.truncate(off as usize);
                b.extend(std::iter::repeat_n(0u8, 64));
                b.extend_from_slice(&data);
                put_u64(b, e + 8, off + 64);
                let len_total = b.len() as u64;
                put_u64(b, 40, len_total);
            }),
            false,
        ),
    ];
    for (what, edit, unsupported) in cases {
        let mut bytes = original.clone();
        edit(&mut bytes);
        reseal(&mut bytes);
        install_csr(Some(dir.path()), &sdir, &bytes);
        let msg = refused(dir.path(), &id, what);
        if unsupported {
            assert!(msg.contains("unsupported"), "{what}: {msg}");
        } else {
            assert!(msg.contains("damaged"), "{what}: {msg}");
        }
    }
}

/// Rebuild the snapshot's CSR from its own Arrow files, let `edit` break one
/// invariant, serialize it with the original identity (valid CRCs) and install it.
fn install_adversarial(data: &Path, id: &str, edit: impl FnOnce(&mut CsrBuild<'_>)) {
    let sdir = snap_dir(data, id);
    let original = fs::read(sdir.join("graph.csr")).unwrap();
    let nodes = ipc_to_nodes(&fs::read(sdir.join("nodes.arrow")).unwrap()).unwrap();
    let edges = ipc_to_edges(&fs::read(sdir.join("edges.arrow")).unwrap()).unwrap();
    let src = SliceSource {
        nodes: &nodes,
        edges: &edges,
    };
    let mut build = CsrBuild::from_source(&src).unwrap();
    edit(&mut build);
    let digest = |at: usize| -> [u8; 32] { original[at..at + 32].try_into().unwrap() };
    let bytes = write_csr(
        &build,
        &CsrIdentity {
            graph_version: u64_at(&original, 48),
            snapshot_id: id,
            namespace: NS,
            nodes_arrow_len: u64_at(&original, 88),
            edges_arrow_len: u64_at(&original, 96),
            nodes_arrow_digest: digest(104),
            edges_arrow_digest: digest(136),
        },
    )
    .unwrap();
    install_csr(Some(data), &sdir, &bytes);
}

#[test]
fn every_full_invariant_is_refused_with_valid_crcs() {
    type Edit = Box<dyn for<'a> Fn(&mut CsrBuild<'a>)>;
    let cases: Vec<(&str, Edit)> = vec![
        (
            "endpoint points at another node",
            Box::new(|b| b.endpoints[0] = b.endpoints[0].wrapping_add(1) % b.node_count),
        ),
        (
            "endpoint out of range",
            Box::new(|b| b.endpoints[1] = b.node_count + 5),
        ),
        (
            "adjacency entry out of range",
            Box::new(|b| b.out_edges[0] = b.edge_count + 1),
        ),
        (
            "adjacency not traversable",
            Box::new(|b| {
                let inactive = b.edge_count - 1;
                b.out_edges[0] = inactive;
            }),
        ),
        ("in/out disagree", Box::new(|b| b.in_edges.swap(0, 1))),
        (
            "offsets not monotone",
            Box::new(|b| {
                b.out_offsets[1] = b.out_offsets[2] + 1;
            }),
        ),
        (
            "dangling id equals a node id",
            Box::new(|b| b.dangling = vec!["device:000"]),
        ),
        (
            "unreferenced dangling id",
            Box::new(|b| b.dangling = vec!["zzz:unused"]),
        ),
        ("empty dangling id", Box::new(|b| b.dangling = vec![""])),
        (
            "control char dangling id",
            Box::new(|b| b.dangling = vec!["a\u{1}b"]),
        ),
        (
            "C1 control dangling id",
            Box::new(|b| b.dangling = vec!["a\u{85}b"]),
        ),
        (
            "D > 2M",
            Box::new(|b| {
                let many: Vec<&'static str> = (0..(2 * b.edge_count as usize + 1))
                    .map(|i| &*Box::leak(format!("x:{i:06}").into_boxed_str()))
                    .collect();
                b.dangling = many;
            }),
        ),
        (
            "C > M",
            Box::new(|b| {
                let extra = b.edge_count as usize + 1;
                let n = b.node_count as usize;
                b.out_edges.extend(std::iter::repeat_n(0, extra));
                b.in_edges.extend(std::iter::repeat_n(0, extra));
                b.out_offsets[n] += extra as u32;
                b.in_offsets[n] += extra as u32;
            }),
        ),
    ];
    for (what, edit) in cases {
        let (dir, id, _) = fixture();
        install_adversarial(dir.path(), &id, |b| edit(b));
        let msg = refused(dir.path(), &id, what);
        assert!(msg.contains("damaged"), "{what}: {msg}");
    }
    // A 513-byte dangling id is refused (the write rule on ids, 2.5).
    let (dir, id, _) = fixture();
    let long: &'static str = Box::leak("d".repeat(513).into_boxed_str());
    install_adversarial(dir.path(), &id, |b| b.dangling = vec![long]);
    refused(dir.path(), &id, "513-byte dangling id");
}

#[test]
fn strict_refuses_a_corrupt_csr_in_every_constructor_and_fallback_rebuilds() {
    let (dir, id, original) = fixture();
    let sdir = snap_dir(dir.path(), &id);
    let mut bytes = original.clone();
    let (off, _) = section(&bytes, 1);
    bytes[off] ^= 0xFF;
    install_csr(Some(dir.path()), &sdir, &bytes);
    refused(dir.path(), &id, "data dir");
    let expect = ExpectedSnapshot {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    assert!(SnapshotFiles::open_dir(&sdir, &expect, &opts()).is_err());
    // SAFETY: nothing writes this test's private temp directory while it is open.
    let immutable = unsafe { ImmutableDir::assert(&sdir) };
    assert!(SnapshotFiles::open_dir_mapped(immutable, &expect, &opts()).is_err());
    let bind = LegacyBinding {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    let err = SnapshotFiles::open_v2_snapshot_dir(&sdir, &bind, &opts()).unwrap_err();
    assert!(err.message.contains("not a v2 snapshot"), "{}", err.message);

    // FallbackToArrow (tests/tooling only): rebuild, because both Arrow digests verify.
    let mut o = opts();
    o.csr = CsrPolicy::FallbackToArrow;
    let snap =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), &o)
            .unwrap();
    assert!(
        matches!(
            snap.kind(),
            OpenKind::ArrowRebuild {
                reason: RebuildReason::CsrRefused(_)
            }
        ),
        "{:?}",
        snap.kind()
    );
    // ...but not when an Arrow file does not match its digest.
    let mut nodes = fs::read(sdir.join("nodes.arrow")).unwrap();
    let last = nodes.len() - 20;
    nodes[last] ^= 1;
    fs::write(sdir.join("nodes.arrow"), &nodes).unwrap();
    let err =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id), &o).unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable);
}

fn generated_edge(origin: &str, type_name: &str) -> EdgeInput {
    let mut e = edge_input(&dev(1), &dev(2), type_name);
    e.origin = Some(origin.to_string());
    e
}

#[test]
fn generated_long_and_control_character_edge_ids_validate_and_are_found() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(cfg(dir.path())).unwrap();
    write(
        &store,
        (0..4).map(node_input).collect(),
        vec![
            generated_edge(&"o".repeat(600), "LONG"),
            generated_edge("a\u{1}b", "CTRL"),
            generated_edge("c\u{85}d", "CTRL"),
            generated_edge("e\nf", "CTRL"),
            generated_edge("plain", "T\u{1}Y"),
        ],
        1,
    );
    let info = store.create_snapshot(NS, &Scope::Full).unwrap();
    let graph = store.load_snapshot(NS, &info.snapshot_id).unwrap();
    assert!(
        graph.edges.keys().any(|id| id.len() > 512),
        "a generated id above 512 bytes"
    );
    assert!(graph
        .edges
        .keys()
        .any(|id| id.chars().any(char::is_control)));
    let mut o = opts();
    for verify in [
        ehgraph_store::VerifyLevel::Full,
        ehgraph_store::VerifyLevel::Rebuild,
    ] {
        o.verify = verify;
        let snap = SnapshotFiles::open_in_data_dir(
            dir.path(),
            NS,
            SnapshotSelector::Id(info.snapshot_id.clone()),
            &o,
        )
        .unwrap();
        let ehgraph_store::SnapshotBacking::Heap(views) = snap.backing() else {
            panic!()
        };
        for (row, (id, edge)) in graph.edges.iter().enumerate() {
            assert_eq!(
                views.edges.find_edge(id).unwrap(),
                Some(row as u32),
                "{id:?}"
            );
            assert_eq!(&views.edges.edge(row as u32).unwrap(), edge);
        }
    }
    let sdir = snap_dir(dir.path(), &info.snapshot_id);
    // SAFETY: nothing writes this test's private temp directory while it is open.
    let immutable = unsafe { ImmutableDir::assert(&sdir) };
    let expect = ExpectedSnapshot {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    let mapped = SnapshotFiles::open_dir_mapped(immutable, &expect, &opts()).unwrap();
    assert_eq!(mapped.kind(), OpenKind::Mapped { verity: false });
}
