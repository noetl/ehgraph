//! Identity binding of read-only opens (piece 3, 5.2 steps 1-2, 6, 9; R3-P1-01) and
//! the v2 paths (section 3: data-dir rebuild, `open_dir` with authenticated digests,
//! `open_v2_snapshot_dir`).

mod common;

use std::fs;

use common::*;
use ehgraph_core::{ErrorCode, Scope};
use ehgraph_store::vdigest::fsverity_digest;
use ehgraph_store::{
    batches_to_ipc, ipc_to_nodes, nodes_to_batch, DigestAlg, ExpectedDigests, ExpectedSnapshot,
    LegacyBinding, OpenKind, RebuildReason, SnapshotBacking, SnapshotFiles, SnapshotSelector,
};
use serde_json::Value;

fn expect(ns: &str) -> ExpectedSnapshot {
    ExpectedSnapshot {
        namespace: ns.into(),
        snapshot_id: None,
        digests: None,
    }
}

fn digests_of(dir: &std::path::Path, csr: bool) -> ExpectedDigests {
    let d = |name: &str| fsverity_digest(&fs::read(dir.join(name)).unwrap());
    ExpectedDigests {
        alg: DigestAlg::FsVeritySha256_4k,
        nodes: d("nodes.arrow"),
        edges: d("edges.arrow"),
        csr: csr.then(|| d("graph.csr")),
    }
}

#[test]
fn a_substituted_arrow_file_with_valid_structure_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    let sdir = snap_dir(dir.path(), &id);
    // Valid structure, edited valid JSON, same row count; meta digest updated, header
    // unchanged → refused by the header binding.
    let mut nodes = ipc_to_nodes(&fs::read(sdir.join("nodes.arrow")).unwrap()).unwrap();
    nodes[0]
        .props
        .insert("rank".into(), ehgraph_core::PropValue::Int(999));
    let forged = batches_to_ipc(&nodes_to_batch(&nodes).unwrap()).unwrap();
    install_arrow(Some(dir.path()), &sdir, "nodes.arrow", &forged);
    let err =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), &opts())
            .unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable, "{}", err.message);
    // Same file, meta untouched → refused by the digest of the actual bytes.
    let dir2 = tempfile::tempdir().unwrap();
    let (_store2, id2) = store_with_snapshot(dir2.path());
    let sdir2 = snap_dir(dir2.path(), &id2);
    fs::write(sdir2.join("nodes.arrow"), &forged).unwrap();
    let err = SnapshotFiles::open_in_data_dir(
        dir2.path(),
        NS,
        SnapshotSelector::Id(id2.clone()),
        &opts(),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable);
    // Also refused in bundle mode and mapped mode.
    assert!(SnapshotFiles::open_dir(&sdir2, &expect(NS), &opts()).is_err());
    // SAFETY: nothing writes this test's private temp directory while it is open.
    let immutable = unsafe { ehgraph_store::ImmutableDir::assert(&sdir2) };
    assert!(SnapshotFiles::open_dir_mapped(immutable, &expect(NS), &opts()).is_err());
}

#[test]
fn foreign_files_namespaces_and_ids_are_refused() {
    let a = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(a.path());
    let sdir = snap_dir(a.path(), &id);
    // Wrong namespace in bundle mode.
    let err = SnapshotFiles::open_dir(&sdir, &expect("other"), &opts()).unwrap_err();
    assert!(err.message.contains("namespace"), "{}", err.message);
    // Wrong expected id.
    let mut e = expect(NS);
    e.snapshot_id = Some("snap-1-1".into());
    assert!(SnapshotFiles::open_dir(&sdir, &e, &opts()).is_err());
    // A self-consistent graph.csr from another snapshot (valid CRCs, digest recorded).
    let other = store.create_snapshot(NS, &Scope::Full).unwrap();
    let foreign = fs::read(snap_dir(a.path(), &other.snapshot_id).join("graph.csr")).unwrap();
    install_csr(Some(a.path()), &sdir, &foreign);
    let err =
        SnapshotFiles::open_in_data_dir(a.path(), NS, SnapshotSelector::Id(id.clone()), &opts())
            .unwrap_err();
    assert!(
        err.message.contains("identity") || err.message.contains("names"),
        "{}",
        err.message
    );
    // A directory copied under another snapshot's name.
    let b = tempfile::tempdir().unwrap();
    let copied = copy_dir(&snap_dir(a.path(), &other.snapshot_id), b.path());
    let renamed = b.path().join("snap-1-99");
    fs::rename(&copied, &renamed).unwrap();
    let err = SnapshotFiles::open_dir(&renamed, &expect(NS), &opts()).unwrap_err();
    assert!(err.message.contains("identity"), "{}", err.message);
}

#[test]
fn meta_must_equal_the_manifest_entry_and_expected_digests() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    let sdir = snap_dir(dir.path(), &id);
    let mut meta = json(&sdir.join("meta.json"));
    meta["created_at_ms"] = Value::from(1);
    put_json(&sdir.join("meta.json"), &meta);
    let err =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), &opts())
            .unwrap_err();
    assert!(err.message.contains("manifest entry"), "{}", err.message);

    let dir = tempfile::tempdir().unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    let sdir = snap_dir(dir.path(), &id);
    let mut e = expect(NS);
    let mut d = digests_of(&sdir, true);
    e.digests = Some(d.clone());
    SnapshotFiles::open_dir(&sdir, &e, &opts()).unwrap();
    d.nodes[0] ^= 1;
    e.digests = Some(d.clone());
    assert!(SnapshotFiles::open_dir(&sdir, &e, &opts()).is_err());
    d.csr = None;
    e.digests = Some(d);
    let err = SnapshotFiles::open_dir(&sdir, &e, &opts()).unwrap_err();
    assert_eq!(
        err.code,
        ErrorCode::InvalidArgument,
        "csr digest required for v3: {}",
        err.message
    );
    // Listed but missing graph.csr.
    fs::remove_file(sdir.join("graph.csr")).unwrap();
    let err = SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id), &opts())
        .unwrap_err();
    assert!(err.message.contains("missing"), "{}", err.message);
}

#[test]
fn v2_snapshots_open_by_rebuild_in_data_dir_mode() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    let graph = store.load_snapshot(NS, &id).unwrap();
    drop(store);
    make_v2(dir.path(), &id);
    assert_eq!(manifest_format(dir.path()), 1);
    let snap =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::LatestFull, &opts())
            .unwrap();
    assert_eq!(
        snap.kind(),
        OpenKind::ArrowRebuild {
            reason: RebuildReason::V2Snapshot
        }
    );
    assert_eq!(snap.meta().format, 1);
    let SnapshotBacking::LegacyOwned { nodes, edges, .. } = snap.backing() else {
        panic!()
    };
    assert_eq!(nodes.len(), graph.nodes.len());
    assert_eq!(edges.len(), graph.edges.len());
    for (node, (id, want)) in nodes.iter().zip(&graph.nodes) {
        assert_eq!((&node.id, node), (id, want));
    }
    // The writable store reopens the v2 data dir too.
    ehgraph_store::Store::open(cfg(dir.path())).unwrap();
}

#[test]
fn v2_bundles_need_authenticated_digests_or_open_v2_snapshot_dir() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    let bundles = tempfile::tempdir().unwrap();
    let sdir = copy_dir(&snap_dir(dir.path(), &id), bundles.path());
    fs::remove_file(sdir.join("graph.csr")).unwrap();
    v2_meta(&sdir);

    // open_dir without digests: refused, naming open_v2_snapshot_dir.
    let err = SnapshotFiles::open_dir(&sdir, &expect("a"), &opts()).unwrap_err();
    assert!(
        err.message.contains("open_v2_snapshot_dir"),
        "{}",
        err.message
    );
    // With matching digests: rebuild bound to the expected namespace.
    let mut e = expect("a");
    e.digests = Some(digests_of(&sdir, false));
    let snap = SnapshotFiles::open_dir(&sdir, &e, &opts()).unwrap();
    assert_eq!(snap.namespace(), "a");
    assert!(matches!(snap.kind(), OpenKind::ArrowRebuild { .. }));
    // With wrong digests: refused.
    let mut wrong = digests_of(&sdir, false);
    wrong.edges[3] ^= 1;
    e.digests = Some(wrong.clone());
    assert!(SnapshotFiles::open_dir(&sdir, &e, &opts()).is_err());

    // open_v2_snapshot_dir with the caller's namespace.
    let bind = LegacyBinding {
        namespace: "a".into(),
        snapshot_id: None,
        digests: None,
    };
    let snap = SnapshotFiles::open_v2_snapshot_dir(&sdir, &bind, &opts()).unwrap();
    assert_eq!(snap.namespace(), "a");
    assert_eq!(
        snap.kind(),
        OpenKind::ArrowRebuild {
            reason: RebuildReason::V2Snapshot
        }
    );
    // Mismatching supplied digests, wrong id, meta.bytes != sizes: refused.
    let mut b = bind.clone();
    b.digests = Some(wrong);
    assert!(SnapshotFiles::open_v2_snapshot_dir(&sdir, &b, &opts()).is_err());
    let mut b = bind.clone();
    b.snapshot_id = Some("snap-1-1".into());
    assert!(SnapshotFiles::open_v2_snapshot_dir(&sdir, &b, &opts()).is_err());
    let mut meta = json(&sdir.join("meta.json"));
    let real = meta["bytes"].as_u64().unwrap();
    meta["bytes"] = Value::from(real - 1);
    put_json(&sdir.join("meta.json"), &meta);
    let err = SnapshotFiles::open_v2_snapshot_dir(&sdir, &bind, &opts()).unwrap_err();
    assert!(err.message.contains("damaged"), "{}", err.message);
    meta["bytes"] = Value::from(real);
    put_json(&sdir.join("meta.json"), &meta);

    // A stray graph.csr beside a v2 meta, or a v3 directory: refused by this constructor.
    fs::copy(
        snap_dir(dir.path(), &id).join("graph.csr"),
        sdir.join("graph.csr"),
    )
    .unwrap();
    assert!(SnapshotFiles::open_v2_snapshot_dir(&sdir, &bind, &opts()).is_err());
    let v3_parent = tempfile::tempdir().unwrap();
    let v3 = copy_dir(&snap_dir(dir.path(), &id), v3_parent.path());
    let err = SnapshotFiles::open_v2_snapshot_dir(&v3, &bind, &opts()).unwrap_err();
    assert!(err.message.contains("not a v2"), "{}", err.message);
}
