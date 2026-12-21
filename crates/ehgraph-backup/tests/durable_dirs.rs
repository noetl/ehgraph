//! Durable directory creation (Codex round 2, P1#1 and P1#2): the directory ship
//! wrapper never pre-creates the prefix with `create_dir_all`, and neither ship nor
//! restore trusts a path component because it exists: every component's entry is
//! fsynced in its parent, one directory at a time, before success is reported, and a
//! component left by an interrupted earlier attempt is fsynced again by the retry.

mod common;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use common::*;
use ehgraph_backup::object::{testing_fail_dir_sync_of, testing_take_dir_syncs};
use ehgraph_backup::{read_checkpoint, restore, ship, Backup, FsStore};

/// Every directory from the filesystem root down to `dir`, top-down, `dir` included.
fn chain(dir: &Path) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = dir.ancestors().map(Path::to_path_buf).collect();
    out.reverse();
    out
}

/// A prefix holding one shipped v3 store.
fn shipped_prefix() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let (store, _id) = v3_store(dir.path());
    Backup::new(Arc::new(FsStore::new(prefix.path())))
        .ship(&store, 1_000)
        .unwrap();
    prefix
}

/// P1#1: `ship` to a missing prefix creates it (and its missing ancestors) through
/// `FsStore`, one directory at a time with each parent fsynced — not with
/// `create_dir_all` up front. While the fsync of `x/` (after creating `x/y/`) fails,
/// the ship fails and nothing below `x/y/` exists; a retry finds `x/y/` already there
/// (left by the interrupted attempt) and still fsyncs its parent, so it fails too.
/// Once the fsync succeeds, the ship fsyncs every component of the prefix's path,
/// top-down, before its first object write reports success.
#[test]
fn ship_creates_a_missing_prefix_durably_without_create_dir_all() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    write(&store, &["device:a", "device:b"], "one");
    let out = tempfile::tempdir().unwrap();
    let base = fs::canonicalize(out.path()).unwrap();
    let prefix = base.join("x/y/prefix");

    testing_fail_dir_sync_of(Some(base.join("x")));
    for shipped_at in [1_000, 2_000] {
        let err = ship(&store, &prefix, shipped_at).unwrap_err();
        assert!(
            err.message.contains("injected I/O error fsyncing"),
            "{}",
            err.message
        );
        assert!(
            base.join("x/y").is_dir(),
            "the interrupted attempt left x/y"
        );
        assert!(
            !prefix.exists(),
            "the prefix must not be created before its parent's entry is durable \
             (create_dir_all would have created it up front)"
        );
        assert_eq!(read_checkpoint(&prefix).unwrap(), None);
    }
    testing_fail_dir_sync_of(None);

    testing_take_dir_syncs();
    let checkpoint = ship(&store, &prefix, 3_000).unwrap();
    let syncs = testing_take_dir_syncs();
    let want = chain(&prefix);
    assert!(syncs.len() > want.len(), "{syncs:?}");
    assert_eq!(&syncs[..want.len()], &want[..], "{syncs:?}");
    assert!(want.ends_with(&[
        base.clone(),
        base.join("x"),
        base.join("x/y"),
        prefix.clone()
    ]));
    assert_eq!(read_checkpoint(&prefix).unwrap(), Some(checkpoint.clone()));

    // A pre-existing prefix (made by someone else, never fsynced) gets its entry and
    // its ancestors' entries fsynced by the first write of a new ship too.
    let made = base.join("made/elsewhere");
    fs::create_dir_all(&made).unwrap();
    testing_fail_dir_sync_of(Some(base.join("made")));
    assert!(ship(&store, &made, 4_000).is_err());
    assert_eq!(read_checkpoint(&made).unwrap(), None);
    testing_fail_dir_sync_of(None);
    testing_take_dir_syncs();
    ship(&store, &made, 5_000).unwrap();
    let syncs = testing_take_dir_syncs();
    assert_eq!(&syncs[..chain(&made).len()], &chain(&made)[..], "{syncs:?}");

    drop(store);
    let target = tempfile::tempdir().unwrap();
    let got = restore(&prefix, target.path()).unwrap();
    assert_restored_coherent(target.path(), &got);
}

/// P1#2: restoring into a destination whose parent is several levels missing creates
/// each missing ancestor one at a time and fsyncs its parent (never `create_dir_all`),
/// and fsyncs the entries of the components found present as well. While the fsync
/// of `a/` (after creating `a/b/`) fails, the restore fails with nothing below `a/b/`
/// created and no data written; a retry finds `a/b/` (left by the interrupted attempt)
/// and fsyncs `a/` again, so it fails too; once the fsync succeeds, the restore
/// succeeds having fsynced every component's parent, top-down.
#[test]
fn restore_creates_missing_destination_ancestors_one_at_a_time_with_parent_fsyncs() {
    let prefix = shipped_prefix();
    let out = tempfile::tempdir().unwrap();
    let base = fs::canonicalize(out.path()).unwrap();
    let data = base.join("a/b/c/data");

    testing_fail_dir_sync_of(Some(base.join("a")));
    for _ in 0..2 {
        let err = restore(prefix.path(), &data).unwrap_err();
        assert!(
            err.message.contains("injected I/O error fsyncing"),
            "{}",
            err.message
        );
        assert!(
            base.join("a/b").is_dir(),
            "the interrupted attempt left a/b"
        );
        assert!(!base.join("a/b/c").exists());
        assert!(!data.exists());
    }
    testing_fail_dir_sync_of(None);

    testing_take_dir_syncs();
    let checkpoint = restore(prefix.path(), &data).unwrap();
    let syncs = testing_take_dir_syncs();
    // The parent of every component of the destination's parent path, top-down:
    // ..., base (for the found a/), a/ (for the found a/b/), a/b/ (for the new c/).
    let mut want = chain(&base.join("a/b/c"));
    want.pop();
    assert_eq!(syncs, want);
    assert!(want.ends_with(&[base.clone(), base.join("a"), base.join("a/b")]));
    assert_restored_coherent(&data, &checkpoint);

    // A failing fsync of a fresh multi-level chain's first new parent: nothing below
    // it is created and nothing is restored.
    let data2 = base.join("p/q/r/data");
    testing_fail_dir_sync_of(Some(base.clone()));
    assert!(restore(prefix.path(), &data2).is_err());
    assert!(base.join("p").is_dir());
    assert!(!base.join("p/q").exists());
    testing_fail_dir_sync_of(None);
    testing_take_dir_syncs();
    let checkpoint = restore(prefix.path(), &data2).unwrap();
    let mut want = chain(&base.join("p/q/r"));
    want.pop();
    assert_eq!(testing_take_dir_syncs(), want);
    assert_restored_coherent(&data2, &checkpoint);
}
