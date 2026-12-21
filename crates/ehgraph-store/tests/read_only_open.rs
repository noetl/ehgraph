//! A read-only open of a `chmod -R a-w` tree (piece 3, section 8): it succeeds,
//! creates no `LOCK` or `instance.json`, and leaves listing, sizes, mtimes and modes
//! unchanged; it also works beside a live writable `Store`. Skipped as root (root
//! ignores permission bits).

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use common::*;
use ehgraph_store::{ExpectedSnapshot, SnapshotFiles, SnapshotSelector};

#[cfg(unix)]
fn listing(root: &Path) -> BTreeMap<PathBuf, (u64, SystemTime, u32)> {
    use std::os::unix::fs::PermissionsExt;
    let mut out = BTreeMap::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let entry = entry.unwrap();
            let meta = entry.metadata().unwrap();
            if meta.is_dir() {
                stack.push(entry.path());
            }
            out.insert(
                entry.path(),
                (
                    meta.len(),
                    meta.modified().unwrap(),
                    meta.permissions().mode(),
                ),
            );
        }
    }
    out
}

#[cfg(unix)]
fn set_mode_recursive(root: &Path, writable: bool) {
    use std::os::unix::fs::PermissionsExt;
    let mut stack = vec![root.to_path_buf()];
    let mut all = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path.clone());
            }
            all.push(path);
        }
    }
    // Directories last when removing write, first when restoring it.
    if !writable {
        all.reverse();
    }
    for path in all {
        let mut perms = fs::metadata(&path).unwrap().permissions();
        let mode = perms.mode();
        perms.set_mode(if writable {
            mode | 0o200
        } else {
            mode & !0o222
        });
        fs::set_permissions(&path, perms).unwrap();
    }
}

#[cfg(unix)]
#[test]
fn a_chmod_a_w_tree_opens_without_writing_anything() {
    // SAFETY: geteuid has no preconditions.
    if unsafe { libc_geteuid() } == 0 {
        eprintln!("skipped as root");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let data = dir.path().join("data");
    let (store, id) = store_with_snapshot(&data);
    drop(store);
    fs::remove_file(data.join("LOCK")).ok();
    let lock_before = data.join("LOCK").exists();
    set_mode_recursive(&data, false);
    let before = listing(&data);

    let result = std::panic::catch_unwind(|| {
        let snap =
            SnapshotFiles::open_in_data_dir(&data, NS, SnapshotSelector::LatestFull, &opts())
                .unwrap();
        assert_eq!(snap.meta().snapshot_id, id);
        let expect = ExpectedSnapshot {
            namespace: NS.into(),
            snapshot_id: None,
            digests: None,
        };
        SnapshotFiles::open_dir(&snap_dir(&data, &id), &expect, &opts()).unwrap();
    });
    let after = listing(&data);
    let lock_after = data.join("LOCK").exists();
    set_mode_recursive(&data, true);
    result.unwrap();
    assert_eq!(before, after, "listing, sizes, mtimes and modes unchanged");
    assert_eq!(lock_before, lock_after, "no LOCK created");
}

#[test]
fn it_opens_beside_a_live_writer() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    let snap =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), &opts())
            .unwrap();
    // The writer keeps writing and snapshotting; the open snapshot is unaffected.
    write(&store, vec![node_input(77)], vec![], 99);
    store
        .create_snapshot(NS, &ehgraph_core::Scope::Full)
        .unwrap();
    assert_eq!(snap.meta().snapshot_id, id);
    let latest =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::LatestFull, &opts())
            .unwrap();
    assert_ne!(latest.meta().snapshot_id, id);
}

#[test]
fn a_restore_in_progress_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (store, _id) = store_with_snapshot(dir.path());
    drop(store);
    fs::write(dir.path().join(ehgraph_store::RESTORE_INCOMPLETE), b"").unwrap();
    let err =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::LatestFull, &opts())
            .unwrap_err();
    assert!(
        err.message.contains("RESTORE_INCOMPLETE"),
        "{}",
        err.message
    );
    let Err(err) = ehgraph_store::Store::open(cfg(dir.path())) else {
        panic!("Store::open accepted a directory with RESTORE_INCOMPLETE");
    };
    assert!(
        err.message.contains("RESTORE_INCOMPLETE"),
        "{}",
        err.message
    );
}

/// A marker that `Path::exists` would miss — a dangling symlink, or a directory — is
/// still present: only `NotFound` from `symlink_metadata` means absent.
#[cfg(unix)]
#[test]
fn a_dangling_symlink_restore_marker_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    let marker = dir.path().join(ehgraph_store::RESTORE_INCOMPLETE);
    std::os::unix::fs::symlink(dir.path().join("no-such-target"), &marker).unwrap();
    assert!(
        !marker.exists(),
        "the symlink dangles (Path::exists says absent)"
    );
    let err =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::LatestFull, &opts())
            .unwrap_err();
    assert!(
        err.message.contains("RESTORE_INCOMPLETE"),
        "{}",
        err.message
    );
    let Err(err) = ehgraph_store::Store::open(cfg(dir.path())) else {
        panic!("Store::open accepted a dangling RESTORE_INCOMPLETE symlink");
    };
    assert!(
        err.message.contains("RESTORE_INCOMPLETE"),
        "{}",
        err.message
    );

    // In a bundle directory too.
    let bundle = tempfile::tempdir().unwrap();
    let copy = copy_dir(&snap_dir(dir.path(), &id), bundle.path());
    std::os::unix::fs::symlink(
        bundle.path().join("gone"),
        copy.join(ehgraph_store::RESTORE_INCOMPLETE),
    )
    .unwrap();
    let expect = ExpectedSnapshot {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    let err = SnapshotFiles::open_dir(&copy, &expect, &opts()).unwrap_err();
    assert!(
        err.message.contains("RESTORE_INCOMPLETE"),
        "{}",
        err.message
    );

    // A directory named like the marker is present as well.
    fs::remove_file(&marker).unwrap();
    fs::create_dir(&marker).unwrap();
    let err =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::LatestFull, &opts())
            .unwrap_err();
    assert!(
        err.message.contains("RESTORE_INCOMPLETE"),
        "{}",
        err.message
    );
    // Removed: both opens work again.
    fs::remove_dir(&marker).unwrap();
    SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::LatestFull, &opts()).unwrap();
    drop(ehgraph_store::Store::open(cfg(dir.path())).unwrap());
}

#[cfg(unix)]
unsafe fn libc_geteuid() -> u32 {
    extern "C" {
        fn geteuid() -> u32;
    }
    // SAFETY: geteuid has no preconditions and cannot fail.
    unsafe { geteuid() }
}
