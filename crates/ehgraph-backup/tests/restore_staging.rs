//! Staged restore and atomic publish (piece 3, 4.2 steps 6-7; R6-P2-01, R7-P2-03,
//! R8-P2-03, R9-P2-02, R9-P3-01): nothing reaches the destination before every leaf
//! is fetched and validated in a `.restore-*` staging directory owned through its
//! sentinel; failures leave the destination byte-identical with no marker; crashes at
//! every publish boundary leave `RESTORE_INCOMPLETE`, which open refuses and the next
//! restore cleans up; directories a restore does not own are never removed.

mod common;

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use common::*;
use ehgraph_backup::{
    restore, restore_from, testing_fail_publish_stat_of, testing_fail_publish_sync_at,
    testing_fail_staging_discards_after, testing_fail_staging_removal_at,
    testing_restore_crashing_at, Backup, CrashPoint, FsStore, ObjectStore, PublishSync,
    RemovalPoint, CHECKPOINT_KEY, STAGING_MAGIC, STAGING_SENTINEL, STAGING_TOMBSTONE_SUFFIX,
};
use ehgraph_core::ErrorCode;
use ehgraph_store::{SnapshotFiles, SnapshotSelector, MAX_SNAPSHOT_META_BYTES, RESTORE_INCOMPLETE};

/// A prefix with one shipped v3 store.
fn v3_prefix() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let (store, _id) = v3_store(dir.path());
    Backup::new(Arc::new(FsStore::new(prefix.path())))
        .ship(&store, 1_000)
        .unwrap();
    prefix
}

/// The tree an uninterrupted restore of `prefix` produces.
fn reference(prefix: &Path) -> std::collections::BTreeMap<String, Option<Vec<u8>>> {
    let parent = tempfile::tempdir().unwrap();
    let data = parent.path().join("data");
    restore(prefix, &data).unwrap();
    tree(&data)
}

/// An existing empty volume: `data/lost+found` with a file in it.
fn volume(parent: &Path) -> PathBuf {
    let data = parent.join("data");
    fs::create_dir_all(data.join("lost+found")).unwrap();
    fs::write(data.join("lost+found/#123"), b"fsck leftovers").unwrap();
    data
}

fn without_lost_and_found(
    mut t: std::collections::BTreeMap<String, Option<Vec<u8>>>,
) -> std::collections::BTreeMap<String, Option<Vec<u8>>> {
    t.retain(|k, _| !k.starts_with("lost+found"));
    t
}

fn assert_open_refused(data: &Path) {
    let Err(err) = ehgraph_store::Store::open(cfg(data)) else {
        panic!("Store::open accepted {}", data.display());
    };
    assert!(err.message.contains(RESTORE_INCOMPLETE), "{}", err.message);
    let err = SnapshotFiles::open_in_data_dir(data, NS, SnapshotSelector::LatestFull, &opts())
        .unwrap_err();
    assert!(err.message.contains(RESTORE_INCOMPLETE), "{}", err.message);
}

/// Every staging directory present in `dir` holds a valid sentinel for `dest`.
fn staging_dirs_are_owned(dir: &Path, dest: &Path) -> Result<usize, String> {
    let mut n = 0;
    for name in staging_entries(dir) {
        let sentinel = dir.join(&name).join(STAGING_SENTINEL);
        match fs::read(&sentinel) {
            Ok(bytes) if bytes == sentinel_for(dest) => n += 1,
            other => return Err(format!("{name}: {other:?}")),
        }
    }
    Ok(n)
}

/// R6-P2-01 / R8-P2-03: the k-th leaf `get` answers `None`, a truncated body or EIO,
/// for every k, into (a) an absent destination and (b) an existing volume. A fault
/// that persists exhausts the retries: the destination is byte-identical, no staging
/// directory remains, and no marker was ever created. A fault on the first attempt
/// only: the retry succeeds and equals an uninterrupted restore.
#[test]
fn staging_faults_leave_the_destination_untouched_and_never_create_a_marker() {
    let prefix = v3_prefix();
    let want = reference(prefix.path());
    let leaves: Vec<String> = FsStore::new(prefix.path())
        .list()
        .unwrap()
        .into_iter()
        .filter(|k| is_leaf(k))
        .collect();
    assert!(leaves.len() >= 5, "{leaves:?}");
    let faults = [Fault::Missing, Fault::Truncate, Fault::Eio];
    for absent in [true, false] {
        for (k, leaf) in leaves.iter().enumerate() {
            for persistent in [true, false] {
                let fault = faults[k % faults.len()];
                let parent = tempfile::tempdir().unwrap();
                let data = if absent {
                    parent.path().join("data")
                } else {
                    volume(parent.path())
                };
                let before = tree(parent.path());
                let dest = canonical_dest(&data);
                let spy = Spy::new(prefix.path());
                let violation: Arc<Mutex<Option<String>>> = Arc::default();
                let seen = violation.clone();
                let (watch, marker) = if absent {
                    (
                        dest.parent().unwrap().to_path_buf(),
                        dest.join(RESTORE_INCOMPLETE),
                    )
                } else {
                    (dest.clone(), dest.join(RESTORE_INCOMPLETE))
                };
                let mut fired = false;
                let target_leaf = leaf.clone();
                spy.set_hook(move |op, _| {
                    let Op::Get(key) = op else {
                        return Fault::Pass;
                    };
                    if !is_leaf(key) {
                        return Fault::Pass;
                    }
                    // During staging: never a marker, and every staging dir is owned.
                    if fs::symlink_metadata(&marker).is_ok() {
                        *seen.lock().unwrap() = Some("RESTORE_INCOMPLETE during staging".into());
                    }
                    match staging_dirs_are_owned(&watch, &dest) {
                        Ok(1) => {}
                        other => *seen.lock().unwrap() = Some(format!("staging: {other:?}")),
                    }
                    if *key == target_leaf && (persistent || !fired) {
                        fired = true;
                        return fault;
                    }
                    Fault::Pass
                });
                let result = restore_from(&*spy, &data);
                assert_eq!(*violation.lock().unwrap(), None, "{leaf} {fault:?}");
                if persistent {
                    let err = result.unwrap_err();
                    assert_eq!(err.code, ErrorCode::Unavailable, "{leaf}: {}", err.message);
                    assert_eq!(
                        tree(parent.path()),
                        before,
                        "{leaf} {fault:?} absent={absent}"
                    );
                } else {
                    result.unwrap_or_else(|e| panic!("{leaf} {fault:?}: {}", e.message));
                    assert_eq!(without_lost_and_found(tree(&data)), want, "{leaf}");
                    if !absent {
                        assert_eq!(
                            fs::read(data.join("lost+found/#123")).unwrap(),
                            b"fsck leftovers"
                        );
                    }
                    assert!(staging_entries(parent.path()).is_empty());
                    assert!(staging_entries(&data).is_empty());
                    assert!(!data.join(RESTORE_INCOMPLETE).exists());
                }
            }
        }
    }
}

/// R9-P2-02: the sentinel exists (magic + canonical destination) before the first
/// download, and the published destination never contains it.
#[test]
fn the_sentinel_precedes_every_download_and_is_never_published() {
    let prefix = v3_prefix();
    for absent in [true, false] {
        let parent = tempfile::tempdir().unwrap();
        let data = if absent {
            parent.path().join("data")
        } else {
            volume(parent.path())
        };
        let dest = canonical_dest(&data);
        let watch = if absent {
            dest.parent().unwrap().to_path_buf()
        } else {
            dest.clone()
        };
        let spy = Spy::new(prefix.path());
        let checked = Arc::new(AtomicBool::new(false));
        let flag = checked.clone();
        spy.set_hook(move |op, _| {
            if let Op::Get(key) = op {
                if key.starts_with("schemas/") || is_leaf(key) {
                    assert_eq!(staging_dirs_are_owned(&watch, &dest), Ok(1));
                    flag.store(true, Ordering::SeqCst);
                }
            }
            Fault::Pass
        });
        restore_from(&*spy, &data).unwrap();
        assert!(checked.load(Ordering::SeqCst));
        assert!(!tree(&data).keys().any(|k| k.contains(STAGING_SENTINEL)));
        assert!(staging_entries(parent.path()).is_empty());
        assert!(staging_entries(&data).is_empty());
    }
}

/// R9-P3-01: repeated crashes during staging into an absent destination leave owned
/// sibling staging dirs; the next restore removes all of them first, then succeeds.
#[test]
fn sibling_orphans_of_an_absent_destination_are_removed() {
    let prefix = v3_prefix();
    let target = FsStore::new(prefix.path());
    let parent = tempfile::tempdir().unwrap();
    let data = parent.path().join("data");
    // Each crashed attempt first removes the orphan the previous one left, so repeated
    // crashes do not accumulate staging trees.
    for _ in 0..3 {
        assert!(testing_restore_crashing_at(&target, &data, CrashPoint::DuringStaging).is_err());
        assert!(!data.exists());
        assert_eq!(staging_entries(parent.path()).len(), 1);
    }
    // Orphans of earlier crashed processes (e.g. killed mid-cleanup) are removed too.
    let dest = canonical_dest(&data);
    owned_staging(&parent.path().join(".data.restore-older1"), &dest);
    owned_staging(&parent.path().join(".data.restore-older2"), &dest);
    let orphans = staging_entries(parent.path());
    assert_eq!(orphans.len(), 3, "{orphans:?}");
    assert!(orphans.iter().all(|n| n.starts_with(".data.restore-")));
    assert_eq!(staging_dirs_are_owned(parent.path(), &dest), Ok(3));
    restore(prefix.path(), &data).unwrap();
    assert!(staging_entries(parent.path()).is_empty());
    assert_eq!(tree(&data), reference(prefix.path()));
}

/// R9-P2-02: sibling `.restore-*` directories this destination does not own (no,
/// truncated, wrong-magic, other-destination, directory or symlink sentinel, or a
/// valid sentinel of another destination) are left byte-identical; the restore
/// proceeds.
#[test]
fn unowned_siblings_of_an_absent_destination_are_left_untouched() {
    let prefix = v3_prefix();
    let parent = tempfile::tempdir().unwrap();
    let data = parent.path().join("data");
    let dest = canonical_dest(&data);
    for kind in UNOWNED {
        unowned_staging(
            &parent.path().join(format!(".data.restore-{kind}")),
            &dest,
            kind,
        );
    }
    // A sibling owned by another destination in the same parent.
    let other = canonical_dest(&parent.path().join("other"));
    owned_staging(&parent.path().join(".other.restore-x"), &other);
    let before = tree(parent.path());
    restore(prefix.path(), &data).unwrap();
    let mut after = tree(parent.path());
    after.retain(|k, _| !(k == "data" || k.starts_with("data/")));
    assert_eq!(after, before);
    assert_eq!(tree(&data), reference(prefix.path()));
}

/// A crash between the sentinel removal and the rename leaves an unowned sibling: a
/// later restore leaves it alone and succeeds.
#[test]
fn a_crash_after_the_sentinel_removal_leaves_an_unowned_sibling_alone() {
    let prefix = v3_prefix();
    let target = FsStore::new(prefix.path());
    let parent = tempfile::tempdir().unwrap();
    let data = parent.path().join("data");
    assert!(testing_restore_crashing_at(&target, &data, CrashPoint::AfterSentinelRemoval).is_err());
    let left = staging_entries(parent.path());
    assert_eq!(left.len(), 1);
    let before = tree(&parent.path().join(&left[0]));
    restore(prefix.path(), &data).unwrap();
    assert_eq!(staging_entries(parent.path()), left);
    assert_eq!(tree(&parent.path().join(&left[0])), before);
}

/// R8-P2-03: a crash during staging into an existing volume leaves only `lost+found`
/// and an owned `.restore-*` dir, no marker; the next restore removes the orphan.
#[test]
fn an_orphan_staging_dir_in_an_existing_volume_is_cleaned_up() {
    let prefix = v3_prefix();
    let target = FsStore::new(prefix.path());
    let parent = tempfile::tempdir().unwrap();
    let data = volume(parent.path());
    for _ in 0..2 {
        assert!(testing_restore_crashing_at(&target, &data, CrashPoint::DuringStaging).is_err());
        assert!(!data.join(RESTORE_INCOMPLETE).exists());
        assert_eq!(staging_entries(&data).len(), 1);
    }
    owned_staging(&data.join(".restore-older"), &canonical_dest(&data));
    let names: Vec<String> = fs::read_dir(&data)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n != "lost+found")
        .collect();
    assert_eq!(names.len(), 2, "{names:?}");
    assert!(
        names.iter().all(|n| n.starts_with(".restore-")),
        "{names:?}"
    );
    restore(prefix.path(), &data).unwrap();
    assert!(staging_entries(&data).is_empty());
    assert_eq!(
        without_lost_and_found(tree(&data)),
        reference(prefix.path())
    );
    assert_eq!(
        fs::read(data.join("lost+found/#123")).unwrap(),
        b"fsck leftovers"
    );
}

/// R9-P2-02: an existing volume holding a `.restore-*` dir this destination does not
/// own is refused as non-empty with every entry byte-identical, with and without
/// `RESTORE_INCOMPLETE`.
#[test]
fn an_unowned_staging_dir_in_an_existing_volume_is_refused() {
    let prefix = v3_prefix();
    for with_marker in [false, true] {
        for kind in UNOWNED {
            let parent = tempfile::tempdir().unwrap();
            let data = volume(parent.path());
            let dest = canonical_dest(&data);
            unowned_staging(&data.join(format!(".restore-{kind}")), &dest, kind);
            // An owned orphan beside it must not be removed either.
            owned_staging(&data.join(".restore-owned"), &dest);
            if with_marker {
                fs::write(data.join(RESTORE_INCOMPLETE), b"").unwrap();
                fs::create_dir(data.join("namespaces")).unwrap();
            }
            let before = tree(parent.path());
            let err = restore(prefix.path(), &data).unwrap_err();
            assert_eq!(err.code, ErrorCode::Conflict, "{kind}: {}", err.message);
            if with_marker {
                assert!(
                    err.message.contains("no restore of this destination owns"),
                    "{}",
                    err.message
                );
            } else {
                assert!(err.message.contains("is not empty"), "{}", err.message);
            }
            assert_eq!(tree(parent.path()), before, "{kind} marker={with_marker}");
        }
    }
}

/// R7-P2-03 / R8-P2-03: a crash at every publish boundary of an existing volume. Each
/// leaves `RESTORE_INCOMPLETE` (after staging), which `Store::open` and read-only open
/// refuse; a crash during the cleanup itself is cleaned up too; the next restore
/// produces exactly the uninterrupted result and keeps `lost+found` byte-identical.
#[test]
fn a_crash_at_every_publish_boundary_is_recovered() {
    let prefix = v3_prefix();
    let target = FsStore::new(prefix.path());
    let want = reference(prefix.path());
    for point in [
        CrashPoint::BeforeFirstRename,
        CrashPoint::AfterInstance,
        CrashPoint::AfterSchemas,
        CrashPoint::AfterNamespaces,
        CrashPoint::BeforeMarkerRemoval,
    ] {
        let parent = tempfile::tempdir().unwrap();
        let data = volume(parent.path());
        let lost = tree(&data.join("lost+found"));
        assert!(testing_restore_crashing_at(&target, &data, point).is_err());
        assert!(data.join(RESTORE_INCOMPLETE).is_file(), "{point:?}");
        assert_open_refused(&data);
        // A crash in the middle of the next restore's cleanup.
        assert!(testing_restore_crashing_at(&target, &data, CrashPoint::DuringCleanup).is_err());
        assert!(data.join(RESTORE_INCOMPLETE).is_file(), "{point:?}");
        assert_open_refused(&data);
        restore(prefix.path(), &data).unwrap_or_else(|e| panic!("{point:?}: {}", e.message));
        assert_eq!(without_lost_and_found(tree(&data)), want, "{point:?}");
        assert_eq!(tree(&data.join("lost+found")), lost, "{point:?}");
        assert!(!data.join(RESTORE_INCOMPLETE).exists());
        let store = open(&data);
        assert!(store.head(NS).unwrap() > 0);
        drop(store);
        SnapshotFiles::open_in_data_dir(&data, NS, SnapshotSelector::LatestFull, &opts()).unwrap();
    }
}

/// Unknown content is refused with nothing removed: beside `RESTORE_INCOMPLETE`, and
/// without it (`instance.json`, alone or beside an owned orphan staging dir).
#[test]
fn unknown_entries_are_refused_with_nothing_removed() {
    let prefix = v3_prefix();
    let parent = tempfile::tempdir().unwrap();
    let data = volume(parent.path());
    fs::write(data.join(RESTORE_INCOMPLETE), b"").unwrap();
    fs::write(data.join("instance.json"), b"partial").unwrap();
    fs::write(data.join("notes.txt"), b"operator file").unwrap();
    let before = tree(parent.path());
    let err = restore(prefix.path(), &data).unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);
    assert!(err.message.contains("notes.txt"), "{}", err.message);
    assert_eq!(tree(parent.path()), before);

    for with_orphan in [false, true] {
        let parent = tempfile::tempdir().unwrap();
        let data = volume(parent.path());
        fs::write(data.join("instance.json"), b"{}").unwrap();
        if with_orphan {
            owned_staging(&data.join(".restore-orphan"), &canonical_dest(&data));
        }
        let before = tree(parent.path());
        let err = restore(prefix.path(), &data).unwrap_err();
        assert!(err.message.contains("is not empty"), "{}", err.message);
        assert_eq!(tree(parent.path()), before);
    }

    // A marker that is not a regular file is not ours to remove.
    let parent = tempfile::tempdir().unwrap();
    let data = volume(parent.path());
    fs::create_dir(data.join(RESTORE_INCOMPLETE)).unwrap();
    let before = tree(parent.path());
    assert_eq!(
        restore(prefix.path(), &data).unwrap_err().code,
        ErrorCode::Conflict
    );
    assert_eq!(tree(parent.path()), before);
}

/// The first sealed part a prefix names (a leaf whose size check names its own key).
fn first_part(prefix: &Path) -> String {
    FsStore::new(prefix)
        .list()
        .unwrap()
        .into_iter()
        .find(|k| k.starts_with("namespaces/") && k.contains("/changelog/"))
        .expect("a sealed part")
}

/// Attempts a restore made: each reads the checkpoint twice (none of these faults
/// stops an attempt before its final checkpoint read).
fn attempts(spy: &Spy) -> usize {
    spy.gets_of(CHECKPOINT_KEY) / 2
}

/// P2#4: the staged download uses the same classification as the read: a permanent
/// error (authorization, invalid configuration) fails fast after one attempt with its
/// own code; a transient I/O error, a missing object and a validation failure (a
/// truncated body) are retried, then answer `UNAVAILABLE`. The destination is
/// untouched either way.
#[test]
fn permanent_staging_errors_fail_fast_and_transient_ones_retry() {
    let prefix = v3_prefix();
    let leaf = first_part(prefix.path());
    let cases = [
        (Fault::Denied, Some(ErrorCode::Unauthorized)),
        (Fault::Invalid, Some(ErrorCode::InvalidArgument)),
        (Fault::Eio, None),
        (Fault::Missing, None),
        (Fault::Truncate, None),
    ];
    for (fault, permanent) in cases {
        let parent = tempfile::tempdir().unwrap();
        let data = parent.path().join("data");
        let spy = Spy::new(prefix.path());
        let target = leaf.clone();
        spy.set_hook(move |op, _| match op {
            Op::Get(key) if *key == target => fault,
            _ => Fault::Pass,
        });
        let err = restore_from(&*spy, &data).unwrap_err();
        assert!(err.message.contains(&leaf), "{fault:?}: {}", err.message);
        match permanent {
            Some(code) => {
                assert_eq!(err.code, code, "{fault:?}: {}", err.message);
                assert_eq!(attempts(&spy), 1, "{fault:?} must not be retried");
                assert_eq!(spy.gets_of(&leaf), 1);
            }
            None => {
                assert_eq!(
                    err.code,
                    ErrorCode::Unavailable,
                    "{fault:?}: {}",
                    err.message
                );
                assert_eq!(attempts(&spy), 4, "{fault:?} is retried 3 times");
                assert_eq!(spy.gets_of(&leaf), 4);
            }
        }
        assert_destination_untouched(parent.path(), &data);
    }

    // A permanent error on the first attempt only still fails fast (no retry heals
    // it), while a transient one on the first attempt only is healed by the retry.
    for (fault, heals) in [(Fault::Denied, false), (Fault::Eio, true)] {
        let parent = tempfile::tempdir().unwrap();
        let data = parent.path().join("data");
        let spy = Spy::new(prefix.path());
        let target = leaf.clone();
        let mut fired = false;
        spy.set_hook(move |op, _| match op {
            Op::Get(key) if *key == target && !fired => {
                fired = true;
                fault
            }
            _ => Fault::Pass,
        });
        let result = restore_from(&*spy, &data);
        if heals {
            result.unwrap_or_else(|e| panic!("{fault:?}: {}", e.message));
            assert_eq!(attempts(&spy), 2);
            assert_eq!(tree(&data), reference(prefix.path()));
        } else {
            assert_eq!(result.unwrap_err().code, ErrorCode::Unauthorized);
            assert_eq!(attempts(&spy), 1);
            assert_destination_untouched(parent.path(), &data);
        }
    }
}

/// P2#3: a staging cleanup that fails is reported with the restore error, never only
/// logged: when it fails on the last retry, on every attempt, or after a permanent
/// (fail-fast) error, into an absent destination and into an existing volume. The
/// error names the original failure and the directory left behind; exactly one owned
/// staging directory remains (each retry removed its predecessor's), no marker was
/// created, and a later restore removes it and succeeds.
#[test]
fn a_failed_staging_cleanup_is_reported_with_the_restore_error() {
    let prefix = v3_prefix();
    let want = reference(prefix.path());
    let leaf = first_part(prefix.path());
    // (successful discards before they start failing, the leaf fault)
    let cases = [(3u32, Fault::Eio), (0, Fault::Eio), (0, Fault::Denied)];
    for absent in [true, false] {
        for (ok_discards, fault) in cases {
            let label = format!("absent={absent} ok_discards={ok_discards} {fault:?}");
            let parent = tempfile::tempdir().unwrap();
            let data = if absent {
                parent.path().join("data")
            } else {
                volume(parent.path())
            };
            let dest = canonical_dest(&data);
            let spy = Spy::new(prefix.path());
            let target = leaf.clone();
            spy.set_hook(move |op, _| match op {
                Op::Get(key) if *key == target => fault,
                _ => Fault::Pass,
            });
            testing_fail_staging_discards_after(Some(ok_discards));
            let result = restore_from(&*spy, &data);
            testing_fail_staging_discards_after(None);
            let err = result.unwrap_err();
            assert!(
                err.message
                    .contains("injected failure removing restore staging directory"),
                "{label}: {}",
                err.message
            );
            assert!(
                err.message.contains("cleaning up after it failed"),
                "{label}: {}",
                err.message
            );
            assert!(
                err.message.contains(&leaf),
                "{label}: the original error is kept: {}",
                err.message
            );
            if fault == Fault::Denied {
                assert_eq!(err.code, ErrorCode::Unauthorized, "{label}");
                assert_eq!(attempts(&spy), 1, "{label}");
            } else {
                assert_eq!(err.code, ErrorCode::Unavailable, "{label}");
                assert_eq!(attempts(&spy), 4, "{label}");
            }
            let watch = if absent {
                parent.path().to_path_buf()
            } else {
                data.clone()
            };
            let left = staging_entries(&watch);
            assert_eq!(left.len(), 1, "{label}: {left:?}");
            assert!(err.message.contains(&left[0]), "{label}: {}", err.message);
            assert_eq!(staging_dirs_are_owned(&watch, &dest), Ok(1), "{label}");
            if absent {
                assert!(!data.exists(), "{label}");
            } else {
                assert!(!data.join(RESTORE_INCOMPLETE).exists(), "{label}");
            }

            // The next restore removes the owned leftover and succeeds.
            restore(prefix.path(), &data).unwrap_or_else(|e| panic!("{label}: {}", e.message));
            assert!(staging_entries(parent.path()).is_empty(), "{label}");
            assert!(staging_entries(&data).is_empty(), "{label}");
            assert_eq!(without_lost_and_found(tree(&data)), want, "{label}");
        }
    }
}

/// P1#4: every leaf is streamed into staging through `get_to_writer` (one `Get` per
/// leaf per attempt), never fetched whole; the published bytes equal the prefix's.
#[test]
fn leaves_are_streamed_into_staging_once_each() {
    let prefix = v3_prefix();
    let leaves: Vec<String> = FsStore::new(prefix.path())
        .list()
        .unwrap()
        .into_iter()
        .filter(|k| is_leaf(k))
        .collect();
    let spy = Spy::new(prefix.path());
    let parent = tempfile::tempdir().unwrap();
    let data = parent.path().join("data");
    restore_from(&*spy, &data).unwrap();
    assert_eq!(attempts(&spy), 1);
    for leaf in &leaves {
        assert_eq!(spy.gets_of(leaf), 1, "{leaf}");
        assert_eq!(
            fs::read(data.join(leaf)).unwrap(),
            fs::read(prefix.path().join(leaf)).unwrap(),
            "{leaf}"
        );
    }
}

// ---------------------------------------------------------------------------
// Codex round 2, P2#2: staging ownership survives until the removal is durable.

/// One entry that looks like staging: its name, whether it is a directory, whether
/// it holds a sentinel, how many entries it holds, and (for a file, i.e. a tombstone)
/// its content, captured now because the retry removes it.
type Left = (String, bool, bool, usize, Option<Vec<u8>>);

/// What a restore left in `dir` that looks like staging.
fn leftover(dir: &Path) -> Vec<Left> {
    staging_entries(dir)
        .into_iter()
        .map(|name| {
            let path = dir.join(&name);
            let is_dir = fs::symlink_metadata(&path).unwrap().file_type().is_dir();
            let (sentinel, entries, content) = if is_dir {
                (
                    path.join(STAGING_SENTINEL).is_file(),
                    fs::read_dir(&path).unwrap().count(),
                    None,
                )
            } else {
                (false, 0, Some(fs::read(&path).unwrap()))
            };
            (name, is_dir, sentinel, entries, content)
        })
        .collect()
}

/// The leftover an interrupted staging removal stopped at `point` leaves (one staging
/// directory): it is always still owned, by its sentinel or its tombstone, or only an
/// orphan tombstone (whose content is the sentinel) is left. `seen` is the snapshot
/// taken before the retry cleaned up, so tombstone content is asserted from it.
fn assert_owned_leftover(label: &str, point: RemovalPoint, dest: &Path, seen: &[Left]) {
    let tombstones: Vec<&Left> = seen
        .iter()
        .filter(|(name, ..)| name.ends_with(STAGING_TOMBSTONE_SUFFIX))
        .collect();
    let dirs: Vec<&Left> = seen.iter().filter(|(_, is_dir, ..)| *is_dir).collect();
    match point {
        RemovalPoint::ContentsRemoved => {
            // Only the sentinel is left inside; no tombstone yet.
            assert_eq!(dirs.len(), 1, "{label}: {seen:?}");
            assert!(tombstones.is_empty(), "{label}: {seen:?}");
            assert!(dirs[0].2 && dirs[0].3 == 1, "{label}: {seen:?}");
        }
        RemovalPoint::TombstoneWritten => {
            // The exact boundary of the finding: the directory is empty, without its
            // sentinel, and owned through its tombstone.
            assert_eq!(dirs.len(), 1, "{label}: {seen:?}");
            assert_eq!(tombstones.len(), 1, "{label}: {seen:?}");
            assert!(!dirs[0].2 && dirs[0].3 == 0, "{label}: {seen:?}");
            assert_eq!(
                tombstones[0].0,
                format!("{}{STAGING_TOMBSTONE_SUFFIX}", dirs[0].0),
                "{label}"
            );
        }
        RemovalPoint::DirRemoved | RemovalPoint::DirRemovalSynced => {
            assert!(dirs.is_empty(), "{label}: {seen:?}");
            assert_eq!(tombstones.len(), 1, "{label}: {seen:?}");
        }
    }
    for (name, .., content) in tombstones {
        assert_eq!(
            content,
            &Some(sentinel_for(dest)),
            "{label}: the tombstone {name} carries the sentinel"
        );
    }
}

const REMOVAL_POINTS: [RemovalPoint; 4] = [
    RemovalPoint::ContentsRemoved,
    RemovalPoint::TombstoneWritten,
    RemovalPoint::DirRemoved,
    RemovalPoint::DirRemovalSynced,
];

/// P2#2 (Codex round 2), `discard_staging`: a staging attempt fails (one transient
/// leaf error), and removing its staging directory then fails right after the contents
/// were removed, right before `remove_dir`, right before its parent fsync, or right
/// before the tombstone is unlinked. Into an absent destination and an existing volume,
/// the retry finds the leftover still owned (sentinel or tombstone), removes it in its
/// pre-staging cleanup and succeeds with exactly the uninterrupted result; nothing is
/// left behind.
#[test]
fn an_interrupted_staging_discard_leaves_an_owned_leftover_the_retry_removes() {
    let prefix = v3_prefix();
    let want = reference(prefix.path());
    let leaf = first_part(prefix.path());
    for absent in [true, false] {
        for point in REMOVAL_POINTS {
            let label = format!("absent={absent} {point:?}");
            let parent = tempfile::tempdir().unwrap();
            let data = if absent {
                parent.path().join("data")
            } else {
                volume(parent.path())
            };
            let dest = canonical_dest(&data);
            let watch = if absent {
                dest.parent().unwrap().to_path_buf()
            } else {
                dest.clone()
            };
            let spy = Spy::new(prefix.path());
            let seen: Arc<Mutex<Option<Vec<Left>>>> = Arc::default();
            let record = seen.clone();
            let observed = watch.clone();
            let target = leaf.clone();
            let mut checkpoints = 0;
            let mut fired = false;
            spy.set_hook(move |op, _| match op {
                Op::Get(key) if key == CHECKPOINT_KEY => {
                    checkpoints += 1;
                    // The first read of the second attempt: what the first one left.
                    if checkpoints == 3 {
                        *record.lock().unwrap() = Some(leftover(&observed));
                    }
                    Fault::Pass
                }
                Op::Get(key) if *key == target && !fired => {
                    fired = true;
                    Fault::Eio
                }
                _ => Fault::Pass,
            });
            testing_fail_staging_removal_at(Some(point));
            let result = restore_from(&*spy, &data);
            testing_fail_staging_removal_at(None);
            result.unwrap_or_else(|e| panic!("{label}: {}", e.message));
            assert_eq!(attempts(&spy), 2, "{label}");
            let seen = seen.lock().unwrap().take().expect("a second attempt");
            assert_owned_leftover(&label, point, &dest, &seen);
            assert!(!data.join(RESTORE_INCOMPLETE).exists(), "{label}");
            assert!(staging_entries(parent.path()).is_empty(), "{label}");
            assert!(staging_entries(&data).is_empty(), "{label}");
            assert_eq!(without_lost_and_found(tree(&data)), want, "{label}");
        }
    }
}

/// P2#2 (Codex round 2), existing-volume `publish`: after every staged entry was
/// renamed into the volume, removing the (sentinel-only) staging directory fails at
/// each removal point. `RESTORE_INCOMPLETE` stays; the retry finds the leftover owned
/// (not "unknown content" beside the marker), cleans up the partial publish and the
/// leftover, and succeeds.
#[test]
fn an_interrupted_staging_removal_during_publish_is_recovered_by_the_retry() {
    let prefix = v3_prefix();
    let want = reference(prefix.path());
    for point in REMOVAL_POINTS {
        let label = format!("{point:?}");
        let parent = tempfile::tempdir().unwrap();
        let data = volume(parent.path());
        let dest = canonical_dest(&data);
        let spy = Spy::new(prefix.path());
        type Seen = (Vec<Left>, bool);
        let seen: Arc<Mutex<Option<Seen>>> = Arc::default();
        let record = seen.clone();
        let observed = dest.clone();
        let mut checkpoints = 0;
        spy.set_hook(move |op, _| {
            if *op == Op::Get(CHECKPOINT_KEY.into()) {
                checkpoints += 1;
                if checkpoints == 3 {
                    let marker = observed.join(RESTORE_INCOMPLETE).is_file();
                    *record.lock().unwrap() = Some((leftover(&observed), marker));
                }
            }
            Fault::Pass
        });
        testing_fail_staging_removal_at(Some(point));
        let result = restore_from(&*spy, &data);
        testing_fail_staging_removal_at(None);
        result.unwrap_or_else(|e| panic!("{label}: {}", e.message));
        assert_eq!(attempts(&spy), 2, "{label}");
        let (seen, marker) = seen.lock().unwrap().take().expect("a second attempt");
        assert!(
            marker,
            "{label}: the interrupted publish keeps RESTORE_INCOMPLETE"
        );
        assert_owned_leftover(&label, point, &dest, &seen);
        assert!(!data.join(RESTORE_INCOMPLETE).exists(), "{label}");
        assert!(staging_entries(&data).is_empty(), "{label}");
        assert_eq!(without_lost_and_found(tree(&data)), want, "{label}");
        assert_eq!(
            fs::read(data.join("lost+found/#123")).unwrap(),
            b"fsck leftovers"
        );
    }
}

/// P1#2 (Codex round 3): during an existing-directory publish, an error other than
/// `NotFound` inspecting a staged top-level entry is never taken for "absent". For
/// each entry, a persistent injected I/O error fails the restore (retried, then
/// `UNAVAILABLE` naming it); it never reports success with that entry missing,
/// `RESTORE_INCOMPLETE` stays (both opens refuse), and the staged content is kept in
/// an owned staging directory rather than discarded. Once the fault clears, the next
/// restore cleans up and equals an uninterrupted one.
#[test]
fn a_failed_staged_entry_check_during_publish_retries_and_keeps_the_marker() {
    let prefix = v3_prefix();
    let want = reference(prefix.path());
    for entry in ["instance.json", "namespaces"] {
        let parent = tempfile::tempdir().unwrap();
        let data = volume(parent.path());
        let dest = canonical_dest(&data);
        testing_fail_publish_stat_of(Some(entry));
        let result = restore(prefix.path(), &data);
        testing_fail_publish_stat_of(None);
        let err = result.expect_err("a failed staged-entry check must not succeed");
        assert_eq!(err.code, ErrorCode::Unavailable, "{}", err.message);
        assert!(
            err.message.contains("injected I/O error inspecting staged"),
            "{entry}: {}",
            err.message
        );
        assert!(
            !data.join(entry).exists(),
            "{entry}: never published by a skipped check"
        );
        assert!(
            data.join(RESTORE_INCOMPLETE).is_file(),
            "{entry}: the marker must stay"
        );
        assert_open_refused(&data);
        // The staged content was not discarded: the owned staging directory still
        // holds the entry whose check failed.
        let staged = staging_entries(&data);
        assert_eq!(
            staging_dirs_are_owned(&data, &dest),
            Ok(staged.len()),
            "{entry}"
        );
        let kept = staged.iter().any(|n| data.join(n).join(entry).exists());
        assert!(kept, "{entry}: staged content kept in {staged:?}");
        // The fault cleared: a fresh restore recovers.
        restore(prefix.path(), &data).unwrap_or_else(|e| panic!("{entry}: {}", e.message));
        assert!(!data.join(RESTORE_INCOMPLETE).exists(), "{entry}");
        assert!(staging_entries(&data).is_empty(), "{entry}");
        assert_eq!(without_lost_and_found(tree(&data)), want, "{entry}");
        let store = open(&data);
        assert!(store.head(NS).unwrap() > 0);
    }
}

/// Where a final-fsync fault test starts from.
#[derive(Debug, Clone, Copy)]
enum Start {
    /// `data` does not exist.
    Absent,
    /// An existing empty volume (`lost+found` only).
    Volume,
    /// An existing volume an earlier restore was interrupted in, just before its
    /// marker removal: the next publish redoes a marked publication.
    MarkedVolume,
}

fn start(parent: &Path, target: &FsStore, from: Start) -> PathBuf {
    match from {
        Start::Absent => parent.join("data"),
        Start::Volume => volume(parent),
        Start::MarkedVolume => {
            let data = volume(parent);
            let crash = CrashPoint::BeforeMarkerRemoval;
            assert!(testing_restore_crashing_at(target, &data, crash).is_err());
            assert!(data.join(RESTORE_INCOMPLETE).is_file());
            data
        }
    }
}

/// The destination equals an uninterrupted restore, unmarked, with no staging left,
/// `lost+found` kept, and opens writable and read-only.
fn assert_restored(
    label: &str,
    from: Start,
    data: &Path,
    want: &std::collections::BTreeMap<String, Option<Vec<u8>>>,
) {
    assert!(!data.join(RESTORE_INCOMPLETE).exists(), "{label}");
    assert!(staging_entries(data).is_empty(), "{label}");
    assert!(
        staging_entries(data.parent().unwrap()).is_empty(),
        "{label}"
    );
    if matches!(from, Start::Absent) {
        assert_eq!(tree(data), *want, "{label}");
    } else {
        assert_eq!(without_lost_and_found(tree(data)), *want, "{label}");
        assert_eq!(
            fs::read(data.join("lost+found/#123")).unwrap(),
            b"fsck leftovers",
            "{label}"
        );
    }
    let store = open(data);
    assert!(store.head(NS).unwrap() > 0, "{label}");
    drop(store);
    SnapshotFiles::open_in_data_dir(data, NS, SnapshotSelector::LatestFull, &opts()).unwrap();
}

/// P2#1 (Codex round 4): a failure of a publication's final durability fsync (the
/// parent fsync after the absent-destination rename or after a redone, marked
/// publication; the fsync after the existing-volume marker removal) never strands a
/// populated, unmarked destination that a retry refuses as foreign content. The
/// destination is left marked `RESTORE_INCOMPLETE`: a one-off failure is redone by
/// the internal retry, which finds the marker and succeeds; a persistent one returns
/// the error with the marker kept (both opens refuse), and a later restore succeeds.
/// Every success equals an uninterrupted restore.
#[test]
fn a_failed_final_publication_fsync_leaves_a_marked_destination_the_retry_redoes() {
    let prefix = v3_prefix();
    let target = FsStore::new(prefix.path());
    let want = reference(prefix.path());
    let cases = [
        (Start::Absent, PublishSync::Parent),
        (Start::Volume, PublishSync::MarkerRemoval),
        (Start::MarkedVolume, PublishSync::Parent),
        (Start::MarkedVolume, PublishSync::MarkerRemoval),
    ];
    for (from, point) in cases {
        // Once: the internal retry starts from a marked destination and succeeds.
        let label = format!("{from:?} {point:?} once");
        let parent = tempfile::tempdir().unwrap();
        let data = start(parent.path(), &target, from);
        let spy = Spy::new(prefix.path());
        let marked: Arc<Mutex<Option<bool>>> = Arc::default();
        let record = marked.clone();
        let observed = parent.path().join("data");
        let mut checkpoints = 0;
        spy.set_hook(move |op, _| {
            if *op == Op::Get(CHECKPOINT_KEY.into()) {
                checkpoints += 1;
                if checkpoints == 3 {
                    *record.lock().unwrap() = Some(observed.join(RESTORE_INCOMPLETE).is_file());
                }
            }
            Fault::Pass
        });
        testing_fail_publish_sync_at(Some((point, 1)));
        let result = restore_from(&*spy, &data);
        testing_fail_publish_sync_at(None);
        result.unwrap_or_else(|e| panic!("{label}: {}", e.message));
        assert_eq!(attempts(&spy), 2, "{label}");
        assert_eq!(
            marked.lock().unwrap().take(),
            Some(true),
            "{label}: the retry must find the failed publication marked"
        );
        assert_restored(&label, from, &data, &want);

        // Persistent: the error is returned and the destination stays marked.
        let label = format!("{from:?} {point:?} persistent");
        let parent = tempfile::tempdir().unwrap();
        let data = start(parent.path(), &target, from);
        testing_fail_publish_sync_at(Some((point, u32::MAX)));
        let result = restore(prefix.path(), &data);
        testing_fail_publish_sync_at(None);
        let err = result.expect_err("a failed final fsync must not report success");
        assert_eq!(err.code, ErrorCode::Unavailable, "{label}: {}", err.message);
        assert!(
            err.message.contains("injected failure fsyncing"),
            "{label}: {}",
            err.message
        );
        assert!(
            data.join(RESTORE_INCOMPLETE).is_file(),
            "{label}: the destination must stay marked"
        );
        assert_open_refused(&data);
        // The fault cleared: a later restore redoes the publication.
        restore(prefix.path(), &data).unwrap_or_else(|e| panic!("{label}: {}", e.message));
        assert_restored(&label, from, &data, &want);
    }
}

/// `<dir>` + [`STAGING_TOMBSTONE_SUFFIX`].
fn tomb(dir: &Path) -> PathBuf {
    let mut name = dir.file_name().unwrap().to_os_string();
    name.push(STAGING_TOMBSTONE_SUFFIX);
    dir.with_file_name(name)
}

/// The same leftovers, left by a process that died (no retry in the same call): a
/// sentinel-less directory with a valid tombstone, and an orphan tombstone, are owned
/// and removed by a later restore (with and without `RESTORE_INCOMPLETE`, and as
/// siblings of an absent destination). A tombstone whose content is not this
/// destination's sentinel proves nothing: beside it the volume is refused with nothing
/// removed, and as a sibling it is left byte-identical.
#[test]
fn staging_tombstones_are_owned_only_when_they_carry_this_destinations_sentinel() {
    let prefix = v3_prefix();
    let want = reference(prefix.path());

    // Existing volume, with and without the marker.
    for with_marker in [false, true] {
        let parent = tempfile::tempdir().unwrap();
        let data = volume(parent.path());
        let dest = canonical_dest(&data);
        let emptied = data.join(".restore-00000000000000aa");
        fs::create_dir(&emptied).unwrap();
        fs::write(tomb(&emptied), sentinel_for(&dest)).unwrap();
        fs::write(
            tomb(&data.join(".restore-00000000000000bb")),
            sentinel_for(&dest),
        )
        .unwrap();
        if with_marker {
            fs::write(data.join(RESTORE_INCOMPLETE), b"").unwrap();
            fs::create_dir(data.join("namespaces")).unwrap();
        }
        restore(prefix.path(), &data)
            .unwrap_or_else(|e| panic!("marker={with_marker}: {}", e.message));
        assert!(staging_entries(&data).is_empty(), "marker={with_marker}");
        assert_eq!(
            without_lost_and_found(tree(&data)),
            want,
            "marker={with_marker}"
        );

        // A tombstone of another destination, or with damaged content, is unknown.
        for bad in [
            sentinel_for(&dest.with_file_name("elsewhere")),
            STAGING_MAGIC.to_vec(),
        ] {
            let parent = tempfile::tempdir().unwrap();
            let data = volume(parent.path());
            let emptied = data.join(".restore-00000000000000cc");
            fs::create_dir(&emptied).unwrap();
            fs::write(tomb(&emptied), &bad).unwrap();
            if with_marker {
                fs::write(data.join(RESTORE_INCOMPLETE), b"").unwrap();
            }
            let before = tree(parent.path());
            let err = restore(prefix.path(), &data).unwrap_err();
            assert_eq!(err.code, ErrorCode::Conflict, "{}", err.message);
            assert_eq!(tree(parent.path()), before, "marker={with_marker}");
        }
    }

    // Siblings of an absent destination.
    let parent = tempfile::tempdir().unwrap();
    let data = parent.path().join("data");
    let dest = canonical_dest(&data);
    let emptied = parent.path().join(".data.restore-00000000000000dd");
    fs::create_dir(&emptied).unwrap();
    fs::write(tomb(&emptied), sentinel_for(&dest)).unwrap();
    fs::write(
        tomb(&parent.path().join(".data.restore-00000000000000ee")),
        sentinel_for(&dest),
    )
    .unwrap();
    let foreign = parent.path().join(".data.restore-00000000000000ff");
    fs::create_dir(&foreign).unwrap();
    fs::write(foreign.join("payload"), b"someone else's").unwrap();
    fs::write(
        tomb(&foreign),
        sentinel_for(&dest.with_file_name("elsewhere")),
    )
    .unwrap();
    let foreign_before = (tree(&foreign), fs::read(tomb(&foreign)).unwrap());
    restore(prefix.path(), &data).unwrap();
    assert_eq!(
        staging_entries(parent.path()),
        vec![
            ".data.restore-00000000000000ff".to_string(),
            format!(".data.restore-00000000000000ff{STAGING_TOMBSTONE_SUFFIX}"),
        ]
    );
    assert_eq!(
        (tree(&foreign), fs::read(tomb(&foreign)).unwrap()),
        foreign_before
    );
    assert_eq!(tree(&data), want);
}

// ---------------------------------------------------------------------------
// Codex round 2, P2#1: the v3 writer cap on `meta.json` applies to v3 only.

/// Turn the prefix's v3 snapshot `id` of `lab` into the d825705 (v2) shape, as
/// `ship_v3.rs`'s `make_v2` does to a data directory: no `graph.csr`; no `format`,
/// `namespace` or `csr` in `meta.json`; no `csr` in the manifest entry; a format-1
/// manifest.
fn make_prefix_snapshot_v2(prefix: &Path, id: &str) {
    let manifest_path = prefix.join(format!("namespaces/{NS}/manifest.json"));
    let dir = prefix.join(format!("namespaces/{NS}/snapshots/{id}"));
    fs::remove_file(dir.join("graph.csr")).unwrap();
    let mut meta = json(&dir.join("meta.json"));
    let obj = meta.as_object_mut().unwrap();
    obj.remove("format");
    obj.remove("namespace");
    obj.remove("csr");
    put_json(&dir.join("meta.json"), &meta);
    let mut manifest = json(&manifest_path);
    for snap in manifest["snapshots"].as_array_mut().unwrap() {
        if snap["snapshot_id"] == id {
            snap.as_object_mut().unwrap().remove("csr");
        }
    }
    assert!(!manifest["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .any(|s| s.get("csr").is_some()));
    manifest["format"] = serde_json::Value::from(1);
    put_json(&manifest_path, &manifest);
}

/// Grow the JSON object in `path` to at least `len` bytes with insignificant
/// whitespace right after its opening brace: the same document, still valid JSON.
fn pad_json_object(path: &Path, len: u64) {
    let bytes = fs::read(path).unwrap();
    assert_eq!(bytes.first(), Some(&b'{'));
    let pad = usize::try_from(len).unwrap().saturating_sub(bytes.len());
    let mut out = Vec::with_capacity(bytes.len() + pad);
    out.push(b'{');
    out.resize(1 + pad, b' ');
    out.extend_from_slice(&bytes[1..]);
    fs::write(path, out).unwrap();
}

/// The `meta.json` key of the prefix's only snapshot of `lab`, and the snapshot id.
fn snapshot_meta_key(prefix: &Path) -> (String, String) {
    let snapshots = format!("namespaces/{NS}/snapshots/");
    let key = FsStore::new(prefix)
        .list()
        .unwrap()
        .into_iter()
        .find(|k| k.starts_with(&snapshots) && k.ends_with("/meta.json"))
        .expect("a snapshot meta.json");
    let id = key.split('/').nth(3).unwrap().to_string();
    (key, id)
}

/// P2#1 (Codex round 2): a valid legacy (v2) snapshot whose `meta.json` is larger than
/// the v3 writer cap (`MAX_SNAPSHOT_META_BYTES`, 16 MiB) restores cleanly and byte for
/// byte; the restored directory opens writable, and read-only once the read-only
/// admission option is raised (with the default it is an admission refusal naming the
/// option, never "damaged"). A v3 snapshot's `meta.json` above the cap is still not
/// what a v3 writer produces: refused as an invalid leaf, retried, then `UNAVAILABLE`,
/// with the destination untouched.
#[test]
fn a_legacy_snapshot_meta_above_the_v3_writer_cap_restores_and_v3_keeps_its_cap() {
    // Legacy.
    let prefix = v3_prefix();
    let (meta_key, id) = snapshot_meta_key(prefix.path());
    make_prefix_snapshot_v2(prefix.path(), &id);
    pad_json_object(
        &prefix.path().join(&meta_key),
        MAX_SNAPSHOT_META_BYTES + (1 << 20),
    );
    let padded = fs::read(prefix.path().join(&meta_key)).unwrap();
    assert!(padded.len() as u64 > MAX_SNAPSHOT_META_BYTES);
    let parent = tempfile::tempdir().unwrap();
    let data = parent.path().join("data");
    let checkpoint = restore(prefix.path(), &data)
        .unwrap_or_else(|e| panic!("a valid legacy snapshot must restore: {}", e.message));
    assert_eq!(fs::read(data.join(&meta_key)).unwrap(), padded);
    assert!(!data
        .join(format!("namespaces/{NS}/snapshots/{id}/graph.csr"))
        .exists());
    assert!(staging_entries(parent.path()).is_empty());
    {
        let store = open(&data);
        assert!(store.head(NS).unwrap() >= checkpoint.namespaces[NS].backed_up_version);
    }
    let err = SnapshotFiles::open_in_data_dir(&data, NS, SnapshotSelector::LatestFull, &opts())
        .unwrap_err();
    assert!(err.message.contains("max_meta_bytes"), "{}", err.message);
    assert!(!err.message.contains("damaged"), "{}", err.message);
    let mut raised = opts();
    raised.metadata.max_meta_bytes = None;
    SnapshotFiles::open_in_data_dir(&data, NS, SnapshotSelector::LatestFull, &raised)
        .unwrap_or_else(|e| panic!("read-only open with the admission raised: {}", e.message));

    // v3: the writer cap still applies.
    let prefix = v3_prefix();
    let (meta_key, _) = snapshot_meta_key(prefix.path());
    pad_json_object(&prefix.path().join(&meta_key), MAX_SNAPSHOT_META_BYTES + 1);
    let parent = tempfile::tempdir().unwrap();
    let data = parent.path().join("data");
    let err = restore(prefix.path(), &data).unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable, "{}", err.message);
    assert!(err.message.contains(&meta_key), "{}", err.message);
    assert!(err.message.contains("longer than"), "{}", err.message);
    assert_destination_untouched(parent.path(), &data);
}

/// P2#3 (Codex round 3): a legacy (v2) `meta.json` has no size cap, but it is decoded
/// streaming within a content budget derived from its manifest entry, never read
/// whole. Hostile content larger than any writer could produce for the entry (here a
/// 17 MiB `snapshot_id` made of spaces: whitespace inside a string is content, unlike
/// the padding between tokens above) is refused cleanly as an invalid leaf (retried,
/// then `UNAVAILABLE` naming the key and the budget), with the destination
/// untouched. The whitespace-padded 17 MiB document above still restores.
#[test]
fn a_hostile_legacy_snapshot_meta_is_refused_within_its_content_budget() {
    let prefix = v3_prefix();
    let (meta_key, id) = snapshot_meta_key(prefix.path());
    make_prefix_snapshot_v2(prefix.path(), &id);
    let meta_path = prefix.path().join(&meta_key);
    let mut meta = json(&meta_path);
    let len = usize::try_from(MAX_SNAPSHOT_META_BYTES).unwrap() + (1 << 20);
    meta["snapshot_id"] = serde_json::Value::from(" ".repeat(len));
    put_json(&meta_path, &meta);
    let written = fs::metadata(&meta_path).unwrap().len();
    assert!(written > MAX_SNAPSHOT_META_BYTES);

    let parent = tempfile::tempdir().unwrap();
    let data = parent.path().join("data");
    let err = restore(prefix.path(), &data).unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable, "{}", err.message);
    assert!(err.message.contains(&meta_key), "{}", err.message);
    assert!(err.message.contains("bytes of content"), "{}", err.message);
    assert_destination_untouched(parent.path(), &data);
}
