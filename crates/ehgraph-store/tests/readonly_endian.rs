//! The big-endian path of the read-only open (codex review r6, P2-b; design plan 3,
//! the `big-endian host` row: "Unsupported: refused under Strict; rebuild only under
//! FallbackToArrow").
//!
//! The CI hosts are little-endian, so these tests use the thread-local hook
//! `ehgraph_store::sys::simulate_big_endian_host`: while its guard lives, the native
//! `graph.csr` views report `Unsupported` exactly as on a big-endian host, and the
//! Arrow-level decoding takes its endian-neutral path (the fixed-schema reader, every
//! integer `from_le_bytes`), so the fallback rebuild and v2 opens are exercised the way
//! a big-endian host runs them.
//!
//! The hook exists only in test builds: the `test-endian-hook` feature, which this
//! crate's dev-dependency on itself enables for its integration tests (never a default
//! or dependent build; codex review r7, P2-2).

mod common;

use std::fs;

use common::*;
use ehgraph_core::{Edge, ErrorCode, Node};
use ehgraph_store::csr::{write_csr, CsrBuild, CsrIdentity, SliceSource};
use ehgraph_store::sys::{big_endian_host, simulate_big_endian_host};
use ehgraph_store::{
    ipc_to_edges, ipc_to_nodes, CsrPolicy, ExpectedSnapshot, LegacyBinding, OpenKind,
    ReadOnlyOptions, RebuildReason, SnapshotBacking, SnapshotFiles, SnapshotSelector, VerifyLevel,
};

fn open(
    data: &std::path::Path,
    id: &str,
    o: &ReadOnlyOptions,
) -> Result<SnapshotFiles, ehgraph_core::EhError> {
    SnapshotFiles::open_in_data_dir(data, NS, SnapshotSelector::Id(id.to_string()), o)
}

fn fallback() -> ReadOnlyOptions {
    let mut o = opts();
    o.csr = CsrPolicy::FallbackToArrow;
    o
}

/// All rows of a snapshot, from its views or its rebuilt rows.
fn rows(snap: &SnapshotFiles) -> (Vec<Node>, Vec<Edge>) {
    match snap.backing() {
        SnapshotBacking::Heap(views) | SnapshotBacking::Mapped(views) => (
            (0..views.nodes.rows() as u32)
                .map(|r| views.nodes.node(r).unwrap())
                .collect(),
            (0..views.edges.rows() as u32)
                .map(|r| views.edges.edge(r).unwrap())
                .collect(),
        ),
        SnapshotBacking::LegacyOwned { nodes, edges, .. } => ((**nodes).clone(), (**edges).clone()),
    }
}

fn is_unsupported_big_endian(err: &ehgraph_core::EhError) -> bool {
    err.code == ErrorCode::Unavailable
        && err.message.contains("unsupported by this build")
        && err.message.contains("big-endian")
}

#[test]
fn the_hook_is_scoped_to_its_guard_and_thread() {
    assert_eq!(big_endian_host(), cfg!(target_endian = "big"));
    {
        let _be = simulate_big_endian_host();
        assert!(big_endian_host());
        {
            let _nested = simulate_big_endian_host();
            assert!(big_endian_host());
        }
        assert!(big_endian_host(), "a nested guard restores the outer state");
        std::thread::spawn(|| assert_eq!(big_endian_host(), cfg!(target_endian = "big")))
            .join()
            .unwrap();
    }
    assert_eq!(big_endian_host(), cfg!(target_endian = "big"));
}

/// Strict: a v3 snapshot is `Unsupported` (never a fallback, never damage), in every
/// constructor and verify level, and the refused open releases its reservation.
#[test]
fn big_endian_strict_refuses_v3_as_unsupported() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    let little = rows(&open(dir.path(), &id, &opts()).unwrap());

    let _be = simulate_big_endian_host();
    for verify in [VerifyLevel::Full, VerifyLevel::Rebuild] {
        let mut o = opts();
        o.verify = verify;
        let err = open(dir.path(), &id, &o).unwrap_err();
        assert!(
            is_unsupported_big_endian(&err),
            "{verify:?}: {}",
            err.message
        );
        assert_eq!(
            o.budget.owned_in_use(),
            0,
            "{verify:?}: the refused open released its charges"
        );
        assert_eq!(o.budget.mapped_in_use(), 0);
    }
    let sdir = snap_dir(dir.path(), &id);
    let expect = ExpectedSnapshot {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    let err = SnapshotFiles::open_dir(&sdir, &expect, &opts()).unwrap_err();
    assert!(is_unsupported_big_endian(&err), "bundle: {}", err.message);
    drop(_be);

    // Back on the native path the same snapshot opens with views again.
    let snap = open(dir.path(), &id, &opts()).unwrap();
    assert_eq!(snap.kind(), OpenKind::Heap);
    assert_eq!(rows(&snap), little);
}

/// FallbackToArrow: the explicit opt-in rebuilds the graph from the Arrow files
/// through the endian-neutral reader; the rows equal the native little-endian views.
#[test]
fn big_endian_fallback_rebuilds_from_arrow() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    let little = rows(&open(dir.path(), &id, &opts()).unwrap());
    assert!(!little.0.is_empty() && !little.1.is_empty());

    let _be = simulate_big_endian_host();
    for verify in [VerifyLevel::Full, VerifyLevel::Rebuild] {
        let mut o = fallback();
        o.verify = verify;
        let snap =
            open(dir.path(), &id, &o).unwrap_or_else(|err| panic!("{verify:?}: {}", err.message));
        match snap.kind() {
            OpenKind::ArrowRebuild {
                reason: RebuildReason::CsrRefused(detail),
            } => assert!(detail.contains("big-endian"), "{verify:?}: {detail}"),
            other => panic!("{verify:?}: {other:?}"),
        }
        assert_eq!(
            rows(&snap),
            little,
            "{verify:?}: the rebuild equals the little-endian views"
        );
        assert!(
            o.budget.owned_in_use() > 0,
            "the rebuilt graph stays charged"
        );
        drop(snap);
        assert_eq!(o.budget.owned_in_use(), 0);
    }
    // Bundle mode too.
    let sdir = snap_dir(dir.path(), &id);
    let expect = ExpectedSnapshot {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    let snap = SnapshotFiles::open_dir(&sdir, &expect, &fallback()).unwrap();
    assert!(matches!(
        snap.kind(),
        OpenKind::ArrowRebuild {
            reason: RebuildReason::CsrRefused(_)
        }
    ));
    assert_eq!(rows(&snap), little);
}

/// The validation checks are unchanged on the big-endian path: a corrupt `graph.csr`
/// is still reported as damage (not masked as `Unsupported`) and still falls back
/// only under FallbackToArrow; a damaged Arrow file is refused under either policy
/// (its digest no longer matches `meta.json`: no fallback onto unverified bytes).
#[test]
fn big_endian_keeps_corruption_checks() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    let little = rows(&open(dir.path(), &id, &opts()).unwrap());
    let sdir = snap_dir(dir.path(), &id);
    let pristine_csr = fs::read(sdir.join("graph.csr")).unwrap();
    let mut bytes = pristine_csr.clone();
    let (off, _) = section(&bytes, 1);
    bytes[off] ^= 0xFF;
    install_csr(Some(dir.path()), &sdir, &bytes);

    let _be = simulate_big_endian_host();
    let err = open(dir.path(), &id, &opts()).unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable);
    assert!(err.message.contains("is damaged"), "{}", err.message);
    assert!(!err.message.contains("unsupported"), "{}", err.message);
    let snap = open(dir.path(), &id, &fallback()).unwrap();
    assert!(matches!(
        snap.kind(),
        OpenKind::ArrowRebuild {
            reason: RebuildReason::CsrRefused(_)
        }
    ));
    assert_eq!(rows(&snap), little);
    drop(snap);

    // A flipped byte in nodes.arrow (meta.json keeps the original digest).
    install_csr(Some(dir.path()), &sdir, &pristine_csr);
    let mut nodes = fs::read(sdir.join("nodes.arrow")).unwrap();
    let at = nodes.len() / 2;
    nodes[at] ^= 0x01;
    fs::write(sdir.join("nodes.arrow"), &nodes).unwrap();
    for o in [opts(), fallback()] {
        let err = open(dir.path(), &id, &o).unwrap_err();
        assert_eq!(
            err.code,
            ErrorCode::Unavailable,
            "{:?}: {}",
            o.csr,
            err.message
        );
        assert!(
            err.message.contains("digest"),
            "{:?}: {}",
            o.csr,
            err.message
        );
        assert_eq!(o.budget.owned_in_use(), 0);
    }
}

/// Serialize the snapshot's own CSR (rebuilt from its Arrow files, so every CRC and
/// structural check passes) under another `namespace`/`snapshot_id`, and install it
/// with its digest recorded in `meta.json` and the manifest: only the identity binding
/// of the header can refuse it.
fn install_foreign_identity(data: &std::path::Path, id: &str, namespace: &str, snapshot_id: &str) {
    let sdir = snap_dir(data, id);
    let original = fs::read(sdir.join("graph.csr")).unwrap();
    let nodes = ipc_to_nodes(&fs::read(sdir.join("nodes.arrow")).unwrap()).unwrap();
    let edges = ipc_to_edges(&fs::read(sdir.join("edges.arrow")).unwrap()).unwrap();
    let src = SliceSource {
        nodes: &nodes,
        edges: &edges,
    };
    let build = CsrBuild::from_source(&src).unwrap();
    let digest = |at: usize| -> [u8; 32] { original[at..at + 32].try_into().unwrap() };
    let bytes = write_csr(
        &build,
        &CsrIdentity {
            graph_version: u64_at(&original, 48),
            snapshot_id,
            namespace,
            nodes_arrow_len: u64_at(&original, 88),
            edges_arrow_len: u64_at(&original, 96),
            nodes_arrow_digest: digest(104),
            edges_arrow_digest: digest(136),
        },
    )
    .unwrap();
    install_csr(Some(data), &sdir, &bytes);
}

fn is_identity_error(err: &ehgraph_core::EhError) -> bool {
    err.code == ErrorCode::Unavailable
        && err.message.contains("does not match its expected identity")
        && err.message.contains("graph.csr names")
        && !err.message.contains("unsupported")
}

/// Codex review r7, P2-1: the identity binding of the `graph.csr` header runs before
/// the big-endian `Unsupported` decision. A validly checksummed header naming another
/// namespace or snapshot is an identity error on the big-endian path exactly as on the
/// little-endian one: under Strict (not `Unsupported`) and under FallbackToArrow (never
/// a rebuild), in the data dir and in bundle mode, with every charge released.
#[test]
fn big_endian_refuses_foreign_csr_identity_before_unsupported() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    let sdir = snap_dir(dir.path(), &id);
    let pristine = fs::read(sdir.join("graph.csr")).unwrap();
    let (version, seq) = ehgraph_store::csr::snapshot_id_parts(&id).unwrap();
    let other_id = format!("snap-{version}-{}", seq + 1);

    for (what, namespace, snapshot_id) in [
        ("mismatched namespace", "other", id.as_str()),
        ("mismatched snapshot id", NS, other_id.as_str()),
    ] {
        install_csr(Some(dir.path()), &sdir, &pristine);
        install_foreign_identity(dir.path(), &id, namespace, snapshot_id);

        // The little-endian classification the big-endian path must reproduce.
        for o in [opts(), fallback()] {
            let err = open(dir.path(), &id, &o).map(|_| ()).unwrap_err();
            assert!(
                is_identity_error(&err),
                "native {what} {:?}: {}",
                o.csr,
                err.message
            );
        }

        let _be = simulate_big_endian_host();
        for verify in [VerifyLevel::Full, VerifyLevel::Rebuild] {
            for mut o in [opts(), fallback()] {
                o.verify = verify;
                let err = match open(dir.path(), &id, &o) {
                    Ok(snap) => {
                        panic!("{what} {:?} {verify:?}: opened as {:?}", o.csr, snap.kind())
                    }
                    Err(err) => err,
                };
                assert!(
                    is_identity_error(&err),
                    "{what} {:?} {verify:?}: {}",
                    o.csr,
                    err.message
                );
                assert!(!is_unsupported_big_endian(&err), "{what}: {}", err.message);
                assert_eq!(
                    o.budget.owned_in_use(),
                    0,
                    "{what} {:?} {verify:?}: owned released",
                    o.csr
                );
                assert_eq!(
                    o.budget.mapped_in_use(),
                    0,
                    "{what} {:?} {verify:?}: mapped released",
                    o.csr
                );
            }
        }
        // Bundle mode.
        let expect = ExpectedSnapshot {
            namespace: NS.into(),
            snapshot_id: None,
            digests: None,
        };
        for o in [opts(), fallback()] {
            let err = match SnapshotFiles::open_dir(&sdir, &expect, &o) {
                Ok(snap) => panic!("bundle {what} {:?}: opened as {:?}", o.csr, snap.kind()),
                Err(err) => err,
            };
            assert!(
                is_identity_error(&err),
                "bundle {what} {:?}: {}",
                o.csr,
                err.message
            );
            assert_eq!(
                o.budget.owned_in_use(),
                0,
                "bundle {what} {:?}: owned released",
                o.csr
            );
            assert_eq!(
                o.budget.mapped_in_use(),
                0,
                "bundle {what} {:?}: mapped released",
                o.csr
            );
        }
    }

    // The pristine graph.csr is still `Unsupported` (Strict) / rebuilt (fallback).
    install_csr(Some(dir.path()), &sdir, &pristine);
    let _be = simulate_big_endian_host();
    let err = open(dir.path(), &id, &opts()).map(|_| ()).unwrap_err();
    assert!(is_unsupported_big_endian(&err), "{}", err.message);
    let snap = open(dir.path(), &id, &fallback()).unwrap();
    assert!(matches!(
        snap.kind(),
        OpenKind::ArrowRebuild {
            reason: RebuildReason::CsrRefused(_)
        }
    ));
}

/// v2 snapshots (no `graph.csr`) still open on the big-endian path, in the data dir and
/// as a standalone directory, through the endian-neutral reader: the same rows as the
/// native arrow-ipc decode.
#[test]
fn big_endian_v2_legacy_opens_still_work() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    make_v2(dir.path(), &id);
    let native =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::LatestFull, &opts())
            .unwrap();
    assert_eq!(
        native.kind(),
        OpenKind::ArrowRebuild {
            reason: RebuildReason::V2Snapshot
        }
    );
    let little = rows(&native);
    drop(native);

    let standalone = tempfile::tempdir().unwrap();
    let sdir = copy_dir(&snap_dir(dir.path(), &id), standalone.path());
    let bind = LegacyBinding {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };

    let _be = simulate_big_endian_host();
    let o = opts();
    let snap =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::LatestFull, &o).unwrap();
    assert_eq!(
        snap.kind(),
        OpenKind::ArrowRebuild {
            reason: RebuildReason::V2Snapshot
        }
    );
    assert_eq!(
        rows(&snap),
        little,
        "the endian-neutral decode equals arrow-ipc's"
    );
    drop(snap);
    assert_eq!(o.budget.owned_in_use(), 0);

    let snap = SnapshotFiles::open_v2_snapshot_dir(&sdir, &bind, &opts()).unwrap();
    assert_eq!(
        snap.kind(),
        OpenKind::ArrowRebuild {
            reason: RebuildReason::V2Snapshot
        }
    );
    assert_eq!(rows(&snap), little);
}
