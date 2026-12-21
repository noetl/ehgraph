//! Backup ship (piece 3, 4.1): v3 snapshots ship `graph.csr` behind a sticky format
//! fence, v2 data ships exactly as before, existing leaves are verified against the
//! remote SHA-256 (with a per-handle digest cache), `FsStore` put-if-absent is atomic
//! no-replace, and the plan's pin defers leaf deletions for the whole ship.

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::sync::Arc;
use std::time::Duration;

use common::*;
use ehgraph_backup::{restore, Backup, Checkpoint, FsStore, ObjectStore};
use ehgraph_core::{EhError, ErrorCode, Scope};
use ehgraph_store::{BackupHead, BackupManifest, OpenKind, SnapshotFiles, SnapshotSelector, Store};

fn handle(root: &std::path::Path) -> Backup {
    Backup::new(Arc::new(FsStore::new(root)))
}

fn checkpoint_format(prefix: &std::path::Path) -> u64 {
    json(&prefix.join("checkpoint.json"))["format"]
        .as_u64()
        .unwrap_or(1)
}

#[test]
fn a_v3_ship_includes_graph_csr_and_restores_to_a_read_only_openable_dir() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let (store, id) = v3_store(dir.path());
    let checkpoint = handle(prefix.path()).ship(&store, 1_000).unwrap();
    assert_eq!(checkpoint.format, 3);
    assert_eq!(checkpoint_format(prefix.path()), 3);
    let csr_key = format!("namespaces/{NS}/snapshots/{id}/graph.csr");
    let local_csr = fs::read(dir.path().join(&csr_key)).unwrap();
    assert_eq!(fs::read(prefix.path().join(&csr_key)).unwrap(), local_csr);
    let live = store.graph_at(NS, None).unwrap();
    drop(store);

    // An absent destination: published with one rename, no sentinel, no sibling left.
    let parent = tempfile::tempdir().unwrap();
    let data = parent.path().join("data");
    let restored = restore(prefix.path(), &data).unwrap();
    assert_eq!(restored, checkpoint);
    assert_eq!(fs::read(data.join(&csr_key)).unwrap(), local_csr);
    assert!(staging_entries(parent.path()).is_empty());
    assert!(!tree(&data)
        .keys()
        .any(|k| k.contains(ehgraph_backup::STAGING_SENTINEL)));
    assert!(!data.join("checkpoint.json").exists());

    // Read-only open maps or reads it (no rebuild), and the store reopens equal.
    let snap =
        SnapshotFiles::open_in_data_dir(&data, NS, SnapshotSelector::LatestFull, &opts()).unwrap();
    assert_eq!(snap.meta().snapshot_id, id);
    assert!(
        !matches!(snap.kind(), OpenKind::ArrowRebuild { .. }),
        "{:?}",
        snap.kind()
    );
    drop(snap);
    let reopened = open(&data);
    let got = reopened.graph_at(NS, None).unwrap();
    assert_eq!(got.version, live.version);
    assert_eq!(got.nodes, live.nodes);
}

#[test]
fn v2_data_ships_with_checkpoint_format_1_plain_and_compacted() {
    // Plain: no snapshot at all (manifest format 1).
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    write(&store, &["device:a", "device:b"], "one");
    let backup = handle(prefix.path());
    assert_eq!(backup.ship(&store, 1_000).unwrap().format, 1);
    assert_eq!(
        json(&prefix.path().join("namespaces/lab/manifest.json"))["format"]
            .as_u64()
            .unwrap_or(1),
        1
    );

    // A v2 snapshot (the exact d825705 shape), then a compaction whose floor is made v2
    // too: the manifest is format 2 and the checkpoint stays format 1.
    let info = store
        .create_snapshot(NS, &ehgraph_core::Scope::Full)
        .unwrap();
    drop(store);
    make_v2(dir.path(), &info.snapshot_id);
    let store = open(dir.path());
    assert_eq!(backup.ship(&store, 2_000).unwrap().format, 1);
    for i in 0..6 {
        write(&store, &[&format!("device:x{i}")], "more");
    }
    let shipped = backup.ship(&store, 3_000).unwrap();
    let report = store
        .compact(NS, shipped.namespaces[NS].backed_up_version, 2)
        .unwrap();
    assert!(report.dropped_parts > 0, "{report:?}");
    let manifest = json(&dir.path().join("namespaces/lab/manifest.json"));
    let floor = manifest["floor_snapshot"].as_str().unwrap().to_string();
    let live = store.graph_at(NS, None).unwrap();
    drop(store);
    for snap in manifest["snapshots"].as_array().unwrap() {
        make_v2(dir.path(), snap["snapshot_id"].as_str().unwrap());
    }
    assert_eq!(
        json(&dir.path().join("namespaces/lab/manifest.json"))["format"],
        2
    );
    let store = open(dir.path());
    let checkpoint = backup.ship(&store, 4_000).unwrap();
    assert_eq!(checkpoint.format, 1);
    assert_eq!(checkpoint_format(prefix.path()), 1);
    assert_eq!(
        json(&prefix.path().join("namespaces/lab/manifest.json"))["format"],
        2
    );
    assert!(!fs::read_dir(
        prefix
            .path()
            .join(format!("namespaces/lab/snapshots/{floor}"))
    )
    .unwrap()
    .any(|e| e.unwrap().file_name() == "graph.csr"));
    drop(store);

    let target = tempfile::tempdir().unwrap();
    assert_eq!(restore(prefix.path(), target.path()).unwrap(), checkpoint);
    let snap =
        SnapshotFiles::open_in_data_dir(target.path(), NS, SnapshotSelector::LatestFull, &opts())
            .unwrap();
    assert!(
        matches!(snap.kind(), OpenKind::ArrowRebuild { .. }),
        "{:?}",
        snap.kind()
    );
    drop(snap);
    let reopened = open(target.path());
    let got = reopened.graph_at(NS, None).unwrap();
    assert_eq!(got.version, live.version);
    assert_eq!(got.nodes, live.nodes);
}

/// Turn every listed snapshot of `ns` in a closed data dir into the d825705 shape.
fn make_v2(data: &std::path::Path, id: &str) {
    let manifest_path = data.join("namespaces/lab/manifest.json");
    let dir = data.join("namespaces/lab/snapshots").join(id);
    let _ = fs::remove_file(dir.join("graph.csr"));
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
    let has_csr = manifest["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .any(|s| s.get("csr").is_some());
    let compacted = manifest
        .get("floor_version")
        .and_then(serde_json::Value::as_u64)
        .unwrap_or(0)
        > 0;
    manifest["format"] = serde_json::Value::from(if has_csr {
        3
    } else if compacted {
        2
    } else {
        1
    });
    put_json(&manifest_path, &manifest);
}

#[test]
fn the_fence_raises_the_previous_checkpoint_before_the_first_v3_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    write(&store, &["device:a", "device:b"], "one");
    let spy = Spy::new(prefix.path());
    let backup = Backup::new(spy.clone());
    let first = backup.ship(&store, 1_000).unwrap();
    assert_eq!(first.format, 1);

    store
        .create_snapshot(NS, &ehgraph_core::Scope::Full)
        .unwrap();
    // The raise must be visible to an older build before any format-3 manifest is.
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = seen.clone();
    spy.set_hook(move |op, inner| {
        if let Op::Put(key) = op {
            let checkpoint = inner.get("checkpoint.json").unwrap().unwrap();
            let format = serde_json::from_slice::<serde_json::Value>(&checkpoint).unwrap()
                ["format"]
                .as_u64()
                .unwrap_or(1);
            record.lock().unwrap().push((key.clone(), format));
        }
        Fault::Pass
    });
    let second = backup.ship(&store, 2_000).unwrap();
    assert_eq!(second.format, 3);
    let seen = seen.lock().unwrap().clone();
    let raise = seen
        .iter()
        .position(|(k, _)| k == "checkpoint.json")
        .unwrap();
    let manifest = seen
        .iter()
        .position(|(k, _)| k.ends_with("manifest.json"))
        .unwrap();
    assert!(raise < manifest, "{seen:?}");
    // At the manifest put, the target's checkpoint is already format 3 (only the
    // format was raised: the namespaces and versions are the first ship's).
    assert_eq!(seen[manifest].1, 3, "{seen:?}");
    spy.clear_hook();
    drop(store);

    // Sticky: a later ship of v1-only data to the same prefix keeps format 3, read from
    // the target, not from a (stale) cache.
    let other = tempfile::tempdir().unwrap();
    let plain = open(other.path());
    // Another namespace, so no leaf key collides with the v3 store's.
    write_in(&plain, "other", &["device:z"], "plain");
    let fresh = handle(prefix.path());
    assert_eq!(fresh.ship(&plain, 3_000).unwrap().format, 3);

    // A handle whose cache still says format 1 reads the target's format 3.
    let stale_prefix = tempfile::tempdir().unwrap();
    let stale = handle(stale_prefix.path());
    assert_eq!(stale.ship(&plain, 4_000).unwrap().format, 1);
    assert_eq!(stale.cached_checkpoint().unwrap().format, 1);
    let path = stale_prefix.path().join("checkpoint.json");
    let mut value = json(&path);
    value["format"] = serde_json::Value::from(3);
    put_json(&path, &value);
    assert_eq!(stale.ship(&plain, 5_000).unwrap().format, 3);
}

/// R5-P1-03 / R6-P1-01: the same `Backup` handle ships a store, then a store restored
/// from an older state of the prefix that recreates the same part name with different
/// bytes. The local digest differs from the cached remote one, so the handle reads the
/// remote digest back and refuses, naming the key, before any manifest or checkpoint.
#[test]
fn a_reused_leaf_key_with_different_bytes_is_refused_before_manifest_and_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let old_state = tempfile::tempdir().unwrap();
    let spy = Spy::new(prefix.path());
    let backup = Backup::new(spy.clone());

    let s1 = open(dir.path());
    write(&s1, &["device:a"], "one");
    backup.ship(&s1, 1_000).unwrap();
    copy_tree(prefix.path(), old_state.path());
    write(&s1, &["device:b", "device:c"], "s1-second");
    backup.ship(&s1, 2_000).unwrap();
    assert!(backup.testing_verified_keys() >= 2);
    let part = "namespaces/lab/changelog/part-00000002.sealed";
    assert!(prefix.path().join(part).is_file());
    drop(s1);

    // S2: the older state, reopened in the same process, writes different bytes into
    // the same part sequence number.
    let s2_dir = tempfile::tempdir().unwrap();
    restore(old_state.path(), s2_dir.path()).unwrap();
    let s2 = open(s2_dir.path());
    write(&s2, &["device:q"], "s2-different");
    let checkpoint_before = fs::read(prefix.path().join("checkpoint.json")).unwrap();
    let manifest_before = fs::read(prefix.path().join("namespaces/lab/manifest.json")).unwrap();
    let head_before = fs::read(prefix.path().join("namespaces/lab/head.json")).unwrap();
    spy.clear_log();
    let err = backup.ship(&s2, 3_000).unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable);
    assert!(err.message.contains(part), "{}", err.message);
    assert!(
        err.message.contains("exists with different bytes"),
        "{}",
        err.message
    );
    assert!(err.message.contains("names it"), "{}", err.message);
    assert!(spy.sha_calls.load(Ordering::SeqCst) >= 1);
    assert!(
        !spy.ops().iter().any(|op| matches!(op, Op::Put(_))),
        "{:?}",
        spy.ops()
    );
    assert_eq!(
        fs::read(prefix.path().join("checkpoint.json")).unwrap(),
        checkpoint_before
    );
    assert_eq!(
        fs::read(prefix.path().join("namespaces/lab/manifest.json")).unwrap(),
        manifest_before
    );
    assert_eq!(
        fs::read(prefix.path().join("namespaces/lab/head.json")).unwrap(),
        head_before
    );
    assert_eq!(backup.failures(), 1);
}

/// Identical existing leaves: a fresh handle reads each remote digest back once; the
/// next ship by the same handle hashes the local files but reads nothing back.
#[test]
fn identical_existing_leaves_are_read_back_once_per_handle() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let (store, _id) = v3_store(dir.path());
    handle(prefix.path()).ship(&store, 1_000).unwrap();

    let spy = Spy::new(prefix.path());
    let fresh = Backup::new(spy.clone());
    fresh.ship(&store, 2_000).unwrap();
    let first = spy.sha_calls.load(Ordering::SeqCst);
    let plan = store.prepare_backup().unwrap();
    let leaves: usize = plan.plan.namespaces.iter().map(|ns| ns.files.len()).sum();
    drop(plan);
    assert_eq!(first, leaves, "one read-back per pre-existing leaf");
    spy.clear_log();
    fresh.ship(&store, 3_000).unwrap();
    assert_eq!(spy.sha_calls.load(Ordering::SeqCst), 0, "{:?}", spy.ops());
}

#[test]
fn a_crash_between_copy_and_link_leaves_no_object_under_the_final_key() {
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("leaf");
    fs::write(&src, vec![7u8; 100_000]).unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let store = FsStore::new(prefix.path());
    ehgraph_backup::object::testing_crash_next_link();
    assert!(store
        .put_file_if_absent("namespaces/lab/x.arrow", &src)
        .is_err());
    assert_eq!(store.get("namespaces/lab/x.arrow").unwrap(), None);
    assert!(!store.exists("namespaces/lab/x.arrow").unwrap());
    assert!(
        store.list().unwrap().is_empty(),
        "{:?}",
        store.list().unwrap()
    );
    // The retry completes, and a later put never replaces it.
    assert!(store
        .put_file_if_absent("namespaces/lab/x.arrow", &src)
        .unwrap());
    assert_eq!(
        store.get("namespaces/lab/x.arrow").unwrap().unwrap().len(),
        100_000
    );
    fs::write(&src, b"short").unwrap();
    assert!(!store
        .put_file_if_absent("namespaces/lab/x.arrow", &src)
        .unwrap());
    assert_eq!(
        store.get("namespaces/lab/x.arrow").unwrap().unwrap().len(),
        100_000
    );
    assert_eq!(store.list().unwrap(), vec!["namespaces/lab/x.arrow"]);
}

/// R4-P1-01 / R5-P2-01: while a ship is paused before its first leaf put, a direct
/// `Store::compact` folds the planned parts. The removals are deferred until the
/// ship's pin drops; the ship ships the captured manifest and succeeds; the prefix
/// restores and opens.
#[test]
fn the_ship_pin_defers_compaction_removals_until_the_ship_is_done() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    for i in 0..6 {
        write(&store, &[&format!("device:{i}")], "w");
    }
    let spy = Spy::new(prefix.path());
    let (paused_tx, paused_rx) = mpsc::channel::<()>();
    let (resume_tx, resume_rx) = mpsc::channel::<()>();
    let mut armed = true;
    spy.set_hook(move |op, _| {
        if let Op::PutIfAbsent(key) = op {
            if armed && key.contains("/changelog/") {
                armed = false;
                paused_tx.send(()).unwrap();
                resume_rx.recv().unwrap();
            }
        }
        Fault::Pass
    });
    let backup = Backup::new(spy.clone());
    let parts_dir = dir.path().join("namespaces/lab/changelog");
    let sealed = || {
        fs::read_dir(&parts_dir)
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .file_name()
                    .to_string_lossy()
                    .ends_with(".sealed")
            })
            .count()
    };
    let before = std::thread::scope(|scope| {
        let ship = scope.spawn(|| backup.ship(&store, 1_000));
        paused_rx.recv().unwrap();
        assert_eq!(store.testing_backup_pins(), 1);
        let captured = fs::read(dir.path().join("namespaces/lab/manifest.json")).unwrap();
        let before = sealed();
        let head = store.head(NS).unwrap();
        let report = store.compact(NS, head, 2).unwrap();
        assert!(report.dropped_parts > 0, "{report:?}");
        // Folded, but still on disk while the ship holds its pin.
        assert_eq!(sealed(), before);
        assert!(!store.testing_deferred_removals().is_empty());
        resume_tx.send(()).unwrap();
        let checkpoint = ship.join().unwrap().unwrap();
        assert_eq!(checkpoint.namespaces[NS].backed_up_version, head);
        // The shipped manifest is the one captured under the lock, not the compacted one.
        assert_eq!(
            fs::read(prefix.path().join("namespaces/lab/manifest.json")).unwrap(),
            captured
        );
        before
    });
    // The last pin dropped at the end of the ship: the folded parts are gone now.
    assert_eq!(store.testing_backup_pins(), 0);
    assert!(store.testing_deferred_removals().is_empty());
    assert!(sealed() < before, "{} >= {before}", sealed());
    let live = store.graph_at(NS, None).unwrap();
    drop(store);

    let target = tempfile::tempdir().unwrap();
    restore(prefix.path(), target.path()).unwrap();
    let reopened = open(target.path());
    assert_eq!(reopened.graph_at(NS, None).unwrap().nodes, live.nodes);
}

// ---------------------------------------------------------------------------
// P2#7: paused-ship interleavings (R4-P1-01, R5-P2-01) and manifest-write fault
// injection (R6-P1-04), end to end.

fn manifest_of(data: &Path) -> std::path::PathBuf {
    data.join(format!("namespaces/{NS}/manifest.json"))
}

/// Ship `store` through `backup` (whose target is `spy`), pausing before its first
/// namespace leaf put, i.e. after `prepare_backup` captured the plan under the store
/// lock and took its pin. `during` runs while the ship is paused and gets the durable
/// `manifest.json` bytes as they were at that point (the plan's captured bytes).
/// Returns those bytes, the ship's result and `during`'s value.
fn ship_paused<T>(
    backup: &Backup,
    spy: &Spy,
    store: &Store,
    manifest: &Path,
    during: impl FnOnce(&[u8]) -> T,
) -> (Vec<u8>, Result<Checkpoint, EhError>, T) {
    let (paused_tx, paused_rx) = mpsc::channel::<()>();
    let (resume_tx, resume_rx) = mpsc::channel::<()>();
    let mut armed = true;
    spy.set_hook(move |op, _| {
        if let Op::PutIfAbsent(key) = op {
            if armed && key.starts_with("namespaces/") {
                armed = false;
                paused_tx.send(()).unwrap();
                resume_rx.recv().unwrap();
            }
        }
        Fault::Pass
    });
    let out = std::thread::scope(|scope| {
        let ship = scope.spawn(|| backup.ship(store, 5_000));
        paused_rx.recv().unwrap();
        let captured = fs::read(manifest).unwrap();
        // Always resume the ship, even if `during` panics, so the scope can end.
        let value = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| during(&captured)));
        resume_tx.send(()).unwrap();
        let shipped = ship.join().unwrap();
        match value {
            Ok(value) => (captured, shipped, value),
            Err(panic) => std::panic::resume_unwind(panic),
        }
    });
    spy.clear_hook();
    out
}

/// The local bytes of every leaf `manifest_json` names (key -> bytes).
fn leaf_bytes(data: &Path, manifest_json: &[u8]) -> BTreeMap<String, Vec<u8>> {
    let manifest = BackupManifest::decode(manifest_json, Path::new("manifest.json")).unwrap();
    manifest
        .leaves()
        .into_iter()
        .map(|leaf| {
            let key = format!("namespaces/{NS}/{leaf}");
            let bytes = fs::read(data.join(&key)).unwrap();
            (key, bytes)
        })
        .collect()
}

/// The paused ship shipped exactly the captured plan: the prefix's manifest is the
/// captured bytes, every leaf it names is in the prefix with the local bytes, and the
/// head and checkpoint are derived from the captured manifest.
fn assert_shipped_the_capture(
    prefix: &Path,
    captured: &[u8],
    local: &BTreeMap<String, Vec<u8>>,
    checkpoint: &Checkpoint,
) {
    assert_eq!(fs::read(manifest_of(prefix)).unwrap(), captured);
    for (key, bytes) in local {
        assert_eq!(&fs::read(prefix.join(key)).unwrap(), bytes, "{key}");
    }
    let manifest = BackupManifest::decode(captured, Path::new("manifest.json")).unwrap();
    let head_path = prefix.join(format!("namespaces/{NS}/head.json"));
    let head = BackupHead::decode(&fs::read(&head_path).unwrap(), &head_path).unwrap();
    assert_eq!(head.manifest_version, manifest.version);
    assert_eq!(head.sealed_version, manifest.cover());
    assert_eq!(
        checkpoint.namespaces[NS].backed_up_version,
        manifest.cover()
    );
    let published: Checkpoint =
        serde_json::from_slice(&fs::read(prefix.join("checkpoint.json")).unwrap()).unwrap();
    assert_eq!(&published, checkpoint);
}

/// After a successful ship, the prefix holds exactly the durable state of `data`:
/// manifest bytes, head and checkpoint versions derived from it, and every named
/// leaf with the local bytes.
fn assert_ship_is_the_durable_state(prefix: &Path, data: &Path, checkpoint: &Checkpoint) {
    let durable = fs::read(manifest_of(data)).unwrap();
    let local = leaf_bytes(data, &durable);
    assert_shipped_the_capture(prefix, &durable, &local, checkpoint);
}

/// Checkpoint, manifest and head bytes of a prefix (for "unchanged" assertions).
fn prefix_state(prefix: &Path) -> [Option<Vec<u8>>; 3] {
    [
        fs::read(prefix.join("checkpoint.json")).ok(),
        fs::read(manifest_of(prefix)).ok(),
        fs::read(prefix.join(format!("namespaces/{NS}/head.json"))).ok(),
    ]
}

fn no_mutable_puts(spy: &Spy) -> bool {
    !spy.ops().iter().any(|op| matches!(op, Op::Put(_)))
}

/// (a) Writes that seal new parts while a ship is paused: the ship ships the captured
/// manifest (not the newer one) with every named leaf, and the next ship publishes the
/// sealed writes. The prefix restores coherent.
#[test]
fn sealing_writes_during_a_paused_ship_do_not_change_what_it_ships() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let (store, _id) = v3_store(dir.path());
    let spy = Spy::new(prefix.path());
    let backup = Backup::new(spy.clone());
    let manifest = manifest_of(dir.path());
    let (captured, shipped, local) = ship_paused(&backup, &spy, &store, &manifest, |captured| {
        let local = leaf_bytes(dir.path(), captured);
        assert_eq!(store.testing_backup_pins(), 1);
        for i in 0..3 {
            write(&store, &[&format!("device:s{i}")], "sealed-during-ship");
        }
        assert_ne!(
            fs::read(&manifest).unwrap(),
            captured,
            "the writes sealed new parts"
        );
        local
    });
    let checkpoint = shipped.unwrap();
    assert_shipped_the_capture(prefix.path(), &captured, &local, &checkpoint);
    assert!(checkpoint.namespaces[NS].backed_up_version < store.head(NS).unwrap());
    assert_eq!(store.testing_backup_pins(), 0);

    let next = backup.ship(&store, 6_000).unwrap();
    assert_ship_is_the_durable_state(prefix.path(), dir.path(), &next);
    assert_eq!(
        next.namespaces[NS].backed_up_version,
        store.head(NS).unwrap()
    );
    let live = store.graph_at(NS, None).unwrap();
    drop(store);
    let target = tempfile::tempdir().unwrap();
    let got = restore(prefix.path(), target.path()).unwrap();
    assert_eq!(got, next);
    assert_restored_coherent(target.path(), &got);
    assert_eq!(
        open(target.path()).graph_at(NS, None).unwrap().nodes,
        live.nodes
    );
}

/// (b) Snapshot retention during a paused ship retires the planned snapshot: its
/// directory survives until the ship's pin drops, the ship ships it, and it is
/// removed afterwards.
#[test]
fn retention_during_a_paused_ship_waits_for_its_pin() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let mut c = cfg(dir.path());
    c.snapshot_keep = 1;
    let store = Store::open(c).unwrap();
    write(&store, &["device:a", "device:b"], "one");
    let first = store.create_snapshot(NS, &Scope::Full).unwrap().snapshot_id;
    let first_dir = dir
        .path()
        .join(format!("namespaces/{NS}/snapshots/{first}"));
    let spy = Spy::new(prefix.path());
    let backup = Backup::new(spy.clone());
    let manifest = manifest_of(dir.path());
    let (captured, shipped, local) = ship_paused(&backup, &spy, &store, &manifest, |captured| {
        let local = leaf_bytes(dir.path(), captured);
        write(&store, &["device:c"], "two");
        let second = store.create_snapshot(NS, &Scope::Full).unwrap().snapshot_id;
        assert_ne!(second, first);
        // Retired by retention, but still on disk while the ship holds its pin.
        assert!(first_dir.is_dir());
        assert!(store
            .testing_deferred_removals()
            .iter()
            .any(|path| path.ends_with(&first)));
        local
    });
    let checkpoint = shipped.unwrap();
    assert_shipped_the_capture(prefix.path(), &captured, &local, &checkpoint);
    assert!(
        local.keys().any(|key| key.contains(&first)),
        "the plan names the retired snapshot"
    );
    assert!(prefix
        .path()
        .join(format!("namespaces/{NS}/snapshots/{first}/graph.csr"))
        .is_file());
    // The last pin dropped: the retired directory is gone now.
    assert_eq!(store.testing_backup_pins(), 0);
    assert!(store.testing_deferred_removals().is_empty());
    assert!(!first_dir.exists());
    drop(store);
    let target = tempfile::tempdir().unwrap();
    let got = restore(prefix.path(), target.path()).unwrap();
    assert_eq!(got, checkpoint);
    assert_restored_coherent(target.path(), &got);
}

/// (c) The first v3 snapshot during a paused ship of format-1 data: the ship ships the
/// captured format-1 manifest with a format-1 checkpoint and no `graph.csr`; the next
/// ship raises the fence and ships format 3.
#[test]
fn a_first_v3_snapshot_during_a_paused_ship_is_shipped_by_the_next_ship() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    write(&store, &["device:a", "device:b"], "one");
    write(&store, &["device:c"], "two");
    let spy = Spy::new(prefix.path());
    let backup = Backup::new(spy.clone());
    let manifest = manifest_of(dir.path());
    let (captured, shipped, local) = ship_paused(&backup, &spy, &store, &manifest, |captured| {
        let local = leaf_bytes(dir.path(), captured);
        store.create_snapshot(NS, &Scope::Full).unwrap();
        assert_eq!(json(&manifest)["format"], 3);
        local
    });
    let checkpoint = shipped.unwrap();
    assert_eq!(checkpoint.format, 1);
    assert_eq!(checkpoint_format(prefix.path()), 1);
    assert_shipped_the_capture(prefix.path(), &captured, &local, &checkpoint);
    assert_eq!(
        json(&manifest_of(prefix.path()))["format"]
            .as_u64()
            .unwrap_or(1),
        1
    );
    assert!(!FsStore::new(prefix.path())
        .list()
        .unwrap()
        .iter()
        .any(|key| key.ends_with("graph.csr")));

    let next = backup.ship(&store, 6_000).unwrap();
    assert_eq!(next.format, 3);
    assert_eq!(checkpoint_format(prefix.path()), 3);
    assert_ship_is_the_durable_state(prefix.path(), dir.path(), &next);
    drop(store);
    let target = tempfile::tempdir().unwrap();
    let got = restore(prefix.path(), target.path()).unwrap();
    assert_eq!(got, next);
    assert_restored_coherent(target.path(), &got);
}

/// (e) A second `Backup` handle shipping to another target during a paused ship, after
/// a direct compaction folded planned parts: its pin comes and goes, but the folded
/// parts survive until the **last** pin (the paused ship's) drops.
#[test]
fn a_second_handle_finishing_first_does_not_release_the_last_pin() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let other_prefix = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    for i in 0..6 {
        write(&store, &[&format!("device:{i}")], "w");
    }
    let spy = Spy::new(prefix.path());
    let backup = Backup::new(spy.clone());
    let other = handle(other_prefix.path());
    let manifest = manifest_of(dir.path());
    let (captured, shipped, (local, deferred, other_checkpoint)) =
        ship_paused(&backup, &spy, &store, &manifest, |captured| {
            let local = leaf_bytes(dir.path(), captured);
            let head = store.head(NS).unwrap();
            let report = store.compact(NS, head, 2).unwrap();
            assert!(report.dropped_parts > 0, "{report:?}");
            let deferred = store.testing_deferred_removals();
            assert!(!deferred.is_empty());
            assert!(deferred.iter().all(|path| path.exists()));
            // The second handle ships the compacted state and finishes first.
            let other_checkpoint = other.ship(&store, 5_500).unwrap();
            assert_eq!(
                store.testing_backup_pins(),
                1,
                "only the paused ship's pin is left"
            );
            assert_eq!(store.testing_deferred_removals(), deferred);
            assert!(
                deferred.iter().all(|path| path.exists()),
                "released by a non-last pin"
            );
            (local, deferred, other_checkpoint)
        });
    let checkpoint = shipped.unwrap();
    assert_shipped_the_capture(prefix.path(), &captured, &local, &checkpoint);
    // The last pin dropped: now the folded parts are gone.
    assert_eq!(store.testing_backup_pins(), 0);
    assert!(store.testing_deferred_removals().is_empty());
    assert!(deferred.iter().all(|path| !path.exists()));
    assert_ship_is_the_durable_state(other_prefix.path(), dir.path(), &other_checkpoint);
    let live = store.graph_at(NS, None).unwrap();
    drop(store);
    for (root, want) in [
        (prefix.path(), &checkpoint),
        (other_prefix.path(), &other_checkpoint),
    ] {
        let target = tempfile::tempdir().unwrap();
        let got = restore(root, target.path()).unwrap();
        assert_eq!(&got, want);
        assert_restored_coherent(target.path(), &got);
        assert_eq!(
            open(target.path()).graph_at(NS, None).unwrap().nodes,
            live.nodes
        );
    }
}

/// No-pin negative cases: with pins disabled (test flag), (b) retention and (d)
/// compaction during a paused ship delete planned leaves at once, so the ship fails
/// before any manifest, head or checkpoint put, and the prefix is unchanged. With
/// the pin back, the next ship succeeds.
#[test]
fn without_the_pin_retention_or_compaction_during_a_paused_ship_fails_it_cleanly() {
    for case in ["retention", "compaction"] {
        let dir = tempfile::tempdir().unwrap();
        let prefix = tempfile::tempdir().unwrap();
        let mut c = cfg(dir.path());
        c.snapshot_keep = 1;
        let store = Store::open(c).unwrap();
        for i in 0..6 {
            write(&store, &[&format!("device:{i}")], "w");
        }
        let first = store.create_snapshot(NS, &Scope::Full).unwrap().snapshot_id;
        let first_dir = dir
            .path()
            .join(format!("namespaces/{NS}/snapshots/{first}"));
        let spy = Spy::new(prefix.path());
        let backup = Backup::new(spy.clone());
        backup.ship(&store, 1_000).unwrap();
        write(&store, &["device:late"], "late");
        let before = prefix_state(prefix.path());
        store.testing_disable_backup_pins(true);
        spy.clear_log();
        let manifest = manifest_of(dir.path());
        let (_, shipped, ()) = ship_paused(&backup, &spy, &store, &manifest, |_| {
            if case == "retention" {
                write(&store, &["device:x"], "x");
                store.create_snapshot(NS, &Scope::Full).unwrap();
                assert!(!first_dir.exists(), "deleted at once without the pin");
            } else {
                let head = store.head(NS).unwrap();
                let report = store.compact(NS, head, 2).unwrap();
                assert!(report.dropped_parts > 0, "{report:?}");
            }
            assert!(store.testing_deferred_removals().is_empty());
        });
        let err = shipped.unwrap_err();
        assert_eq!(err.code, ErrorCode::Unavailable, "{case}: {}", err.message);
        assert!(no_mutable_puts(&spy), "{case}: {:?}", spy.ops());
        assert_eq!(
            prefix_state(prefix.path()),
            before,
            "{case}: the prefix changed"
        );

        store.testing_disable_backup_pins(false);
        let checkpoint = backup.ship(&store, 7_000).unwrap();
        assert_ship_is_the_durable_state(prefix.path(), dir.path(), &checkpoint);
        drop(store);
        let target = tempfile::tempdir().unwrap();
        let got = restore(prefix.path(), target.path()).unwrap();
        assert_eq!(got, checkpoint);
        assert_restored_coherent(target.path(), &got);
    }
}

/// R6-P1-04 (a): a faulted seal manifest write (the seal mutates memory before it
/// writes). The ship that hit it, and every ship until the next successful manifest
/// write, fails with zero object operations and the prefix unchanged; then the ship
/// publishes exactly the durable state.
#[test]
fn a_faulted_seal_manifest_write_blocks_ships_with_zero_puts_until_the_next_good_write() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let mut c = cfg(dir.path());
    // Writes stay in the active part; the ship's own seal writes the manifest.
    c.seal_max_age = Duration::from_secs(3600);
    let store = Store::open(c).unwrap();
    write(&store, &["device:a"], "one");
    let spy = Spy::new(prefix.path());
    let backup = Backup::new(spy.clone());
    let first = backup.ship(&store, 1_000).unwrap();
    assert_ship_is_the_durable_state(prefix.path(), dir.path(), &first);
    let before = prefix_state(prefix.path());

    write(&store, &["device:b"], "two");
    store.testing_fail_manifest_writes(1);
    spy.clear_log();
    let err = backup.ship(&store, 2_000).unwrap_err();
    assert!(
        err.message.contains("injected EIO writing"),
        "{}",
        err.message
    );
    assert!(
        spy.ops().is_empty(),
        "zero object operations: {:?}",
        spy.ops()
    );
    assert_eq!(prefix_state(prefix.path()), before);

    // Memory now differs from manifest.json: refused, still with zero puts.
    let err = backup.ship(&store, 3_000).unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable);
    assert!(
        err.message.contains("differs from durable manifest.json"),
        "{}",
        err.message
    );
    assert!(
        spy.ops().is_empty(),
        "zero object operations: {:?}",
        spy.ops()
    );
    assert_eq!(prefix_state(prefix.path()), before);
    assert_eq!(backup.failures(), 2);

    // The next successful manifest write (the next seal) heals it.
    write(&store, &["device:c"], "three");
    let healed = backup.ship(&store, 4_000).unwrap();
    assert_ship_is_the_durable_state(prefix.path(), dir.path(), &healed);
    assert_eq!(
        healed.namespaces[NS].backed_up_version,
        store.head(NS).unwrap()
    );
    let live = store.graph_at(NS, None).unwrap();
    drop(store);
    let target = tempfile::tempdir().unwrap();
    let got = restore(prefix.path(), target.path()).unwrap();
    assert_eq!(got, healed);
    assert_restored_coherent(target.path(), &got);
    assert_eq!(
        open(target.path()).graph_at(NS, None).unwrap().nodes,
        live.nodes
    );
}

/// R6-P1-04 (b), (c): a faulted `create_snapshot` or compaction manifest write fails
/// that call with nothing published and memory still equal to `manifest.json`
/// (clone-then-commit), so the next ship succeeds at once with the durable state;
/// the retried operation then succeeds and the following ship publishes it.
#[test]
fn faulted_snapshot_and_compaction_manifest_writes_keep_the_next_ship_exact() {
    for case in ["snapshot", "compaction"] {
        let dir = tempfile::tempdir().unwrap();
        let prefix = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        for i in 0..6 {
            write(&store, &[&format!("device:{i}")], "w");
        }
        let spy = Spy::new(prefix.path());
        let backup = Backup::new(spy.clone());
        let first = backup.ship(&store, 1_000).unwrap();
        let before = prefix_state(prefix.path());
        let manifest_before = fs::read(manifest_of(dir.path())).unwrap();
        let parts_before = leaf_bytes(dir.path(), &manifest_before);

        let operate = |store: &Store| -> Result<(), EhError> {
            if case == "snapshot" {
                store.create_snapshot(NS, &Scope::Full).map(|_| ())
            } else {
                let report = store.compact(NS, store.head(NS)?, 2)?;
                assert!(report.skipped.is_none(), "{report:?}");
                Ok(())
            }
        };
        store.testing_fail_manifest_writes(1);
        spy.clear_log();
        let err = operate(&store).unwrap_err();
        assert!(
            err.message.contains("injected EIO writing"),
            "{case}: {}",
            err.message
        );
        assert!(spy.ops().is_empty(), "{case}: {:?}", spy.ops());
        assert_eq!(prefix_state(prefix.path()), before, "{case}");
        assert_eq!(
            fs::read(manifest_of(dir.path())).unwrap(),
            manifest_before,
            "{case}"
        );
        for key in parts_before.keys() {
            assert!(dir.path().join(key).is_file(), "{case}: {key} was removed");
        }

        // Clone-then-commit: no divergence, the next ship succeeds at once.
        let next = backup.ship(&store, 2_000).unwrap();
        assert_ship_is_the_durable_state(prefix.path(), dir.path(), &next);
        assert_eq!(
            fs::read(manifest_of(prefix.path())).unwrap(),
            manifest_before,
            "{case}"
        );
        assert_eq!(
            next.namespaces[NS].backed_up_version,
            first.namespaces[NS].backed_up_version
        );

        // The retried operation succeeds and the following ship publishes it.
        operate(&store).unwrap();
        let after = backup.ship(&store, 3_000).unwrap();
        assert_ship_is_the_durable_state(prefix.path(), dir.path(), &after);
        assert_ne!(
            fs::read(manifest_of(prefix.path())).unwrap(),
            manifest_before,
            "{case}"
        );
        let live = store.graph_at(NS, None).unwrap();
        drop(store);
        let target = tempfile::tempdir().unwrap();
        let got = restore(prefix.path(), target.path()).unwrap();
        assert_eq!(got, after);
        assert_restored_coherent(target.path(), &got);
        assert_eq!(
            open(target.path()).graph_at(NS, None).unwrap().nodes,
            live.nodes
        );
    }
}

/// P1#1 end to end: a ship whose new leaf was linked but whose directory entry was
/// never fsynced (failure right after `hard_link`) publishes nothing; a retry that
/// finds the key but cannot fsync its directory still publishes nothing; only once
/// that fsync succeeds does the ship trust the leaf and publish.
#[test]
fn a_linked_leaf_without_a_durable_directory_entry_is_not_trusted_by_a_retried_ship() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    write(&store, &["device:a"], "one");
    let spy = Spy::new(prefix.path());
    let backup = Backup::new(spy.clone());
    backup.ship(&store, 1_000).unwrap();
    write(&store, &["device:b"], "two");
    let changelog = dir.path().join(format!("namespaces/{NS}/changelog"));
    let new_parts: Vec<String> = fs::read_dir(&changelog)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.ends_with(".sealed"))
        .map(|name| format!("namespaces/{NS}/changelog/{name}"))
        .filter(|key| !prefix.path().join(key).exists())
        .collect();
    assert_eq!(new_parts.len(), 1, "{new_parts:?}");
    let new_part = new_parts[0].clone();
    let before = prefix_state(prefix.path());

    // 1. The link lands, then the put fails before unlinking `.tmp` and fsyncing.
    let key = new_part.clone();
    spy.set_hook(move |op, _| {
        if *op == Op::PutIfAbsent(key.clone()) {
            ehgraph_backup::object::testing_fail_after_next_link();
        }
        Fault::Pass
    });
    spy.clear_log();
    let err = backup.ship(&store, 2_000).unwrap_err();
    assert!(
        err.message.contains("injected failure after linking"),
        "{}",
        err.message
    );
    assert!(prefix.path().join(&new_part).is_file());
    assert!(no_mutable_puts(&spy), "{:?}", spy.ops());
    assert_eq!(prefix_state(prefix.path()), before);

    // 2. The retry sees the key, but its directory fsync fails: still an error.
    let key = new_part.clone();
    spy.set_hook(move |op, _| {
        if *op == Op::PutIfAbsent(key.clone()) {
            ehgraph_backup::object::testing_fail_dir_syncs(1);
        }
        Fault::Pass
    });
    spy.clear_log();
    let err = backup.ship(&store, 3_000).unwrap_err();
    assert!(
        err.message.contains("injected I/O error fsyncing"),
        "{}",
        err.message
    );
    assert!(
        !prefix.path().join(format!("{new_part}.tmp")).exists(),
        "the retry removed the leftover"
    );
    assert!(no_mutable_puts(&spy), "{:?}", spy.ops());
    assert_eq!(prefix_state(prefix.path()), before);

    // 3. The directory fsync succeeds: the ship completes with the durable state.
    spy.clear_hook();
    let checkpoint = backup.ship(&store, 4_000).unwrap();
    assert_ship_is_the_durable_state(prefix.path(), dir.path(), &checkpoint);
    drop(store);
    let target = tempfile::tempdir().unwrap();
    let got = restore(prefix.path(), target.path()).unwrap();
    assert_restored_coherent(target.path(), &got);
}
