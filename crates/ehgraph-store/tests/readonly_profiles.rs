//! Integrity profiles (piece 3, 5.1, O1/O3): a safe open without fs-verity is
//! `Heap`; `open_dir_mapped` is `Mapped { verity: false }`; `Integrity::Verity`
//! refuses files without verity; non-regular files are refused; `Structural` needs
//! authenticated digests. With `EHGRAPH_TEST_VERITY_DIR` set (a verity-capable
//! directory), the V profile is exercised too.

mod common;

use std::fs;

use common::*;
use ehgraph_core::ErrorCode;
use ehgraph_store::vdigest::fsverity_digest;
use ehgraph_store::{
    DigestAlg, ExpectedDigests, ExpectedSnapshot, ImmutableDir, Integrity, OpenKind, SnapshotFiles,
    SnapshotSelector, VerifyLevel,
};

fn expect() -> ExpectedSnapshot {
    ExpectedSnapshot {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    }
}

#[test]
fn safe_opens_without_verity_are_heap_and_mapped_opens_need_the_token() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    let sdir = snap_dir(dir.path(), &id);
    let sizes: u64 = ["nodes.arrow", "edges.arrow", "graph.csr"]
        .iter()
        .map(|f| fs::metadata(sdir.join(f)).unwrap().len())
        .sum();

    for integrity in [Integrity::Auto, Integrity::Hash] {
        let mut o = opts();
        o.integrity = integrity;
        let snap =
            SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), &o)
                .unwrap();
        assert_eq!(snap.kind(), OpenKind::Heap);
        assert_eq!(snap.mapped_bytes(), 0);
        assert!(snap.owned_bytes() >= sizes, "heap images are reserved");
        let snap = SnapshotFiles::open_dir(&sdir, &expect(), &o).unwrap();
        assert_eq!(snap.kind(), OpenKind::Heap);
    }

    // SAFETY: nothing writes this test's private temp directory while it is open.
    let token = unsafe { ImmutableDir::assert(&sdir) };
    let snap = SnapshotFiles::open_dir_mapped(token, &expect(), &opts()).unwrap();
    assert_eq!(snap.kind(), OpenKind::Mapped { verity: false });
    assert_eq!(snap.mapped_bytes(), sizes);
    // The views stay usable after the directory is unlinked.
    let ehgraph_store::SnapshotBacking::Mapped(views) = snap.backing() else {
        panic!()
    };
    let first = views.nodes.id(0).unwrap().to_string();
    fs::remove_dir_all(&sdir).unwrap();
    assert_eq!(views.nodes.id(0).unwrap(), first);
    assert_eq!(views.nodes.find_node(&first).unwrap(), Some(0));
}

#[test]
fn integrity_verity_refuses_files_without_verity() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    let mut o = opts();
    o.integrity = Integrity::Verity;
    let err =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id), &o).unwrap_err();
    assert!(err.message.contains("Integrity::Verity"), "{}", err.message);
}

#[cfg(unix)]
#[test]
fn non_regular_files_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    let sdir = snap_dir(dir.path(), &id);
    fs::remove_file(sdir.join("graph.csr")).unwrap();
    std::os::unix::fs::symlink("/dev/zero", sdir.join("graph.csr")).unwrap();
    let err = SnapshotFiles::open_dir(&sdir, &expect(), &opts()).unwrap_err();
    assert!(
        err.message.contains("not a regular file"),
        "{}",
        err.message
    );
    fs::remove_file(sdir.join("graph.csr")).unwrap();
    fs::create_dir(sdir.join("graph.csr")).unwrap();
    assert!(SnapshotFiles::open_dir(&sdir, &expect(), &opts()).is_err());
}

#[test]
fn structural_requires_authenticated_digests() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    let sdir = snap_dir(dir.path(), &id);
    let mut o = opts();
    o.verify = VerifyLevel::Structural;
    let err = SnapshotFiles::open_dir(&sdir, &expect(), &o).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidArgument);
    assert!(SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id), &o).is_err());
    let d = |f: &str| fsverity_digest(&fs::read(sdir.join(f)).unwrap());
    let mut e = expect();
    e.digests = Some(ExpectedDigests {
        alg: DigestAlg::FsVeritySha256_4k,
        nodes: d("nodes.arrow"),
        edges: d("edges.arrow"),
        csr: Some(d("graph.csr")),
    });
    assert_eq!(
        SnapshotFiles::open_dir(&sdir, &e, &o).unwrap().kind(),
        OpenKind::Heap
    );
}

#[test]
fn verity_profile_when_a_verity_directory_is_available() {
    let Some(root) = std::env::var_os("EHGRAPH_TEST_VERITY_DIR") else {
        eprintln!("EHGRAPH_TEST_VERITY_DIR not set: V profile not exercised");
        return;
    };
    let dir = tempfile::tempdir_in(root).unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    let sdir = snap_dir(dir.path(), &id);
    for f in ["nodes.arrow", "edges.arrow", "graph.csr"] {
        let status = std::process::Command::new("fsverity")
            .arg("enable")
            .arg(sdir.join(f))
            .status()
            .unwrap();
        assert!(status.success(), "fsverity enable {f}");
    }
    let snap = SnapshotFiles::open_dir(&sdir, &expect(), &opts()).unwrap();
    assert_eq!(snap.kind(), OpenKind::Mapped { verity: true });
    assert!(fs::OpenOptions::new()
        .write(true)
        .open(sdir.join("graph.csr"))
        .is_err());
}
