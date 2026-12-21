//! Restore read and preflight (piece 3, 4.2 steps 1-5): the read is ordered and
//! once-only, the restore set is exactly the final checkpoint's namespaces, and every
//! relation is checked on the captured bytes. Changing prefixes retry, then answer
//! `UNAVAILABLE`; damage and identity mismatches are refused at once. Nothing is
//! written before the preflight passes.

mod common;

use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};

use common::*;
use ehgraph_backup::{
    restore, restore_from, Backup, Checkpoint, FsStore, ObjectStore, CHECKPOINT_KEY,
};
use ehgraph_core::{EhError, ErrorCode, Scope};
use ehgraph_store::Store;

fn handle(root: &Path) -> Backup {
    Backup::new(Arc::new(FsStore::new(root)))
}

/// A prefix with one shipped v3 store; returns the live data dir too.
fn v3_prefix() -> (tempfile::TempDir, tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let (store, id) = v3_store(dir.path());
    handle(prefix.path()).ship(&store, 1_000).unwrap();
    drop(store);
    (dir, prefix, id)
}

fn assert_untouched_absent(parent: &Path, data: &Path) {
    assert!(!data.exists(), "{} was created", data.display());
    assert!(
        staging_entries(parent).is_empty(),
        "{:?}",
        staging_entries(parent)
    );
}

#[test]
fn a_missing_named_leaf_is_retried_then_unavailable_with_nothing_written() {
    let (_dir, prefix, id) = v3_prefix();
    let key = format!("namespaces/{NS}/snapshots/{id}/graph.csr");
    fs::remove_file(prefix.path().join(&key)).unwrap();
    let spy = Spy::new(prefix.path());
    let parent = tempfile::tempdir().unwrap();
    let data = parent.path().join("data");
    let err = restore_from(&*spy, &data).unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable);
    assert!(
        err.message
            .contains("backup prefix is changing or inconsistent"),
        "{}",
        err.message
    );
    assert!(err.message.contains(&key), "{}", err.message);
    assert_untouched_absent(parent.path(), &data);
    // 1 + 3 retries, each reading the checkpoint first and last.
    assert_eq!(spy.gets_of(CHECKPOINT_KEY), 8);
    // No leaf was ever fetched: the preflight failed before staging.
    assert!(!spy
        .ops()
        .iter()
        .any(|op| matches!(op, Op::Get(k) if is_leaf(k))));
}

#[test]
fn a_head_below_the_checkpoint_is_retried_and_a_transient_one_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    write(&store, &["device:a"], "one");
    let backup = handle(prefix.path());
    backup.ship(&store, 1_000).unwrap();
    let old_head = fs::read(prefix.path().join("namespaces/lab/head.json")).unwrap();
    write(&store, &["device:b"], "two");
    let checkpoint = backup.ship(&store, 2_000).unwrap();
    drop(store);
    let head_key = "namespaces/lab/head.json";
    let new_head = fs::read(prefix.path().join(head_key)).unwrap();

    // A persistently stale head (below backed_up_version): UNAVAILABLE after retries.
    fs::write(prefix.path().join(head_key), &old_head).unwrap();
    let parent = tempfile::tempdir().unwrap();
    let data = parent.path().join("data");
    let err = restore(prefix.path(), &data).unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable);
    assert!(
        err.message
            .contains("below the checkpoint's backed_up_version"),
        "{}",
        err.message
    );
    assert_untouched_absent(parent.path(), &data);

    // A stale head served to the first attempt only (bounded staleness): the first
    // read sees the old head, then the current one is visible again before the final
    // checkpoint read. The retry restores the new state, and every attempt fetches
    // each mutable key exactly once.
    let spy = Spy::new(prefix.path());
    let mut healed = false;
    spy.set_hook(move |op, inner| {
        if *op == Op::List && !healed {
            healed = true;
            inner.put(head_key, &new_head).unwrap();
        }
        Fault::Pass
    });
    let data2 = parent.path().join("data2");
    let got = restore_from(&*spy, &data2).unwrap();
    assert_eq!(got, checkpoint);
    let reopened = open(&data2);
    assert_eq!(
        reopened.head(NS).unwrap(),
        checkpoint.namespaces[NS].backed_up_version
    );
    assert_eq!(spy.gets_of(head_key), 2, "one head read per attempt");
    assert_eq!(spy.gets_of("namespaces/lab/manifest.json"), 2);
    assert_eq!(spy.gets_of(CHECKPOINT_KEY), 4);
}

#[test]
fn a_format_3_manifest_under_format_1_checkpoints_is_refused_before_writing() {
    let (_dir, prefix, _id) = v3_prefix();
    let path = prefix.path().join(CHECKPOINT_KEY);
    let mut checkpoint = json(&path);
    checkpoint["format"] = serde_json::Value::from(1);
    put_json(&path, &checkpoint);
    let target = tempfile::tempdir().unwrap();
    let err = restore(prefix.path(), target.path()).unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable);
    assert!(
        err.message.contains("manifest.json is format 3"),
        "{}",
        err.message
    );
    assert_eq!(fs::read_dir(target.path()).unwrap().count(), 0);
}

/// R6-P1-03: the prefix holds namespace B's keys from a later state, but the final
/// checkpoint names only A. Restore returns `C1 = {A}`, writes no `namespaces/B`, and
/// never fetches a `namespaces/B/*` key.
#[test]
fn namespaces_the_final_checkpoint_does_not_name_are_never_fetched_or_written() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let a_only = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    write_in(&store, "alpha", &["device:a1", "device:a2"], "a");
    let backup = handle(prefix.path());
    backup.ship(&store, 1_000).unwrap();
    copy_tree(prefix.path(), a_only.path());
    write_in(&store, "beta", &["device:b1"], "b");
    store
        .create_snapshot("beta", &ehgraph_core::Scope::Full)
        .unwrap();
    let both = backup.ship(&store, 2_000).unwrap();
    assert_eq!(both.namespaces.len(), 2);
    drop(store);

    // The older A-only state, restored and reshipped to the same prefix.
    let older = tempfile::tempdir().unwrap();
    restore(a_only.path(), older.path()).unwrap();
    let older_store = open(older.path());
    let reshipped = Backup::new(Arc::new(FsStore::new(prefix.path())))
        .ship(&older_store, 3_000)
        .unwrap();
    drop(older_store);
    assert_eq!(
        reshipped.namespaces.keys().collect::<Vec<_>>(),
        vec!["alpha"]
    );
    assert!(prefix
        .path()
        .join("namespaces/beta/manifest.json")
        .is_file());

    let spy = Spy::new(prefix.path());
    let target = tempfile::tempdir().unwrap();
    let got = restore_from(&*spy, target.path()).unwrap();
    assert_eq!(got, reshipped);
    assert!(!target.path().join("namespaces/beta").exists());
    assert!(target
        .path()
        .join("namespaces/alpha/manifest.json")
        .is_file());
    let fetched_beta: Vec<_> = spy
        .ops()
        .into_iter()
        .filter(|op| matches!(op, Op::Get(k) if k.starts_with("namespaces/beta/")))
        .collect();
    assert!(fetched_beta.is_empty(), "{fetched_beta:?}");
    let reopened = open(target.path());
    let names: Vec<String> = reopened
        .summaries()
        .unwrap()
        .into_iter()
        .map(|s| s.namespace)
        .collect();
    assert_eq!(names, vec!["alpha".to_string()]);
}

/// A ship that completes between the restore's listing and its final checkpoint read:
/// the R5-P1-02 case (H0/M0 captured, then M1, H1, C1 published) and a namespace the
/// first checkpoint did not name. Each retries, then restores the newer state.
#[test]
fn a_ship_between_the_listing_and_the_final_checkpoint_retries() {
    for new_namespace in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let prefix = tempfile::tempdir().unwrap();
        let store = Arc::new(open(dir.path()));
        write(&store, &["device:a"], "one");
        handle(prefix.path()).ship(&store, 1_000).unwrap();

        let spy = Spy::new(prefix.path());
        let shipper = store.clone();
        let root = prefix.path().to_path_buf();
        let shipped: Arc<Mutex<Option<ehgraph_backup::Checkpoint>>> = Arc::default();
        let record = shipped.clone();
        spy.set_hook(move |op, _| {
            if *op == Op::List && record.lock().unwrap().is_none() {
                if new_namespace {
                    write_in(&shipper, "fresh", &["device:f"], "f");
                } else {
                    write(&shipper, &["device:b"], "two");
                }
                let checkpoint = Backup::new(Arc::new(FsStore::new(&root)))
                    .ship(&shipper, 2_000)
                    .unwrap();
                *record.lock().unwrap() = Some(checkpoint);
            }
            Fault::Pass
        });
        let target = tempfile::tempdir().unwrap();
        let got = restore_from(&*spy, target.path()).unwrap();
        let newer = shipped.lock().unwrap().clone().unwrap();
        assert_eq!(got, newer, "new_namespace = {new_namespace}");
        // Two attempts: the checkpoint was read twice in each.
        assert_eq!(spy.gets_of(CHECKPOINT_KEY), 4);
        drop(spy);
        let live: Vec<_> = newer.namespaces.keys().cloned().collect();
        let reopened = open(target.path());
        for ns in &live {
            assert!(
                reopened.head(ns).unwrap() >= newer.namespaces[ns].backed_up_version,
                "{ns}"
            );
            assert_eq!(
                reopened.graph_at(ns, None).unwrap().nodes,
                store.graph_at(ns, None).unwrap().nodes
            );
        }
    }
}

#[test]
fn an_identity_mismatch_is_refused_at_once_with_nothing_written() {
    let (_dir, prefix, _id) = v3_prefix();

    // The checkpoint changes instance between the first and the last read.
    let spy = Spy::new(prefix.path());
    let lists = Arc::new(AtomicUsize::new(0));
    let seen = lists.clone();
    spy.set_hook(move |op, inner| {
        if *op == Op::List && seen.fetch_add(1, Ordering::SeqCst) == 0 {
            let mut checkpoint: serde_json::Value =
                serde_json::from_slice(&inner.get(CHECKPOINT_KEY).unwrap().unwrap()).unwrap();
            checkpoint["instance_id"] = serde_json::Value::from("ehgraph-intruder");
            inner
                .put(CHECKPOINT_KEY, &serde_json::to_vec(&checkpoint).unwrap())
                .unwrap();
        }
        Fault::Pass
    });
    let parent = tempfile::tempdir().unwrap();
    let data = parent.path().join("data");
    let err = restore_from(&*spy, &data).unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);
    assert!(
        err.message.contains("more than one shipper"),
        "{}",
        err.message
    );
    assert_eq!(lists.load(Ordering::SeqCst), 1, "refused without a retry");
    assert_untouched_absent(parent.path(), &data);

    // instance.json naming another instance than the checkpoints.
    let (_dir, prefix, _id) = v3_prefix();
    let path = prefix.path().join("instance.json");
    let mut instance = json(&path);
    instance["instance_id"] = serde_json::Value::from("ehgraph-other");
    put_json(&path, &instance);
    let err = restore(prefix.path(), &data).unwrap_err();
    assert_eq!(err.code, ErrorCode::Conflict);
    assert!(err.message.contains("instance.json"), "{}", err.message);
    assert_untouched_absent(parent.path(), &data);
}

/// A d825705-style mid-ship crash between the manifest and the head put: the
/// checkpoint is the previous one, the head is behind the manifest. That restores, and
/// `Store::open` fast-forwards.
#[test]
fn a_crash_between_manifest_and_head_put_restores() {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let store = open(dir.path());
    write(&store, &["device:a"], "one");
    let spy = Spy::new(prefix.path());
    let backup = Backup::new(spy.clone());
    let first = backup.ship(&store, 1_000).unwrap();
    write(&store, &["device:b"], "two");
    spy.set_hook(|op, _| match op {
        Op::Put(key) if key.ends_with("head.json") => Fault::Eio,
        _ => Fault::Pass,
    });
    assert!(backup.ship(&store, 2_000).is_err());
    spy.clear_hook();
    drop(store);
    let target = tempfile::tempdir().unwrap();
    let got = restore(prefix.path(), target.path()).unwrap();
    assert_eq!(got, first);
    let reopened = open(target.path());
    assert!(reopened.head(NS).unwrap() >= first.namespaces[NS].backed_up_version);
}

// ---------------------------------------------------------------------------
// P2#8: a concurrent ship at every restore boundary, inside the checkpoint-fence
// interval, and under bounded-staleness randomized per-key delayed visibility.

/// What the concurrent ship publishes.
#[derive(Debug, Clone, Copy)]
enum Concurrent {
    /// New writes and a new v3 snapshot over a v3 prefix.
    Writes,
    /// The first v3 snapshot over a format-1 prefix: the ship raises the checkpoint
    /// (the fence) before its first format-3 manifest.
    FirstV3,
    /// A namespace the first checkpoint does not name.
    NewNamespace,
}

impl Concurrent {
    const ALL: [Concurrent; 3] = [
        Concurrent::Writes,
        Concurrent::FirstV3,
        Concurrent::NewNamespace,
    ];

    /// The state shipped before the restore starts.
    fn seed(self, store: &Store) {
        write(store, &["device:a", "device:b"], "one");
        if !matches!(self, Concurrent::FirstV3) {
            store.create_snapshot(NS, &Scope::Full).unwrap();
        }
    }

    /// The local change the concurrent ship publishes.
    fn mutate(self, store: &Store) {
        match self {
            Concurrent::Writes | Concurrent::FirstV3 => {
                write(store, &["device:c", "device:d"], "two");
                store.create_snapshot(NS, &Scope::Full).unwrap();
            }
            Concurrent::NewNamespace => {
                write_in(store, "fresh", &["device:f"], "f");
            }
        }
    }
}

/// Every checkpoint a restore may legitimately return: the initial one, the initial
/// one with only its format raised (the fence), and the concurrent ship's.
fn candidates(initial: &Checkpoint, newer: Option<&Checkpoint>) -> Vec<Checkpoint> {
    let mut out = vec![
        initial.clone(),
        Checkpoint {
            format: 3,
            ..initial.clone()
        },
    ];
    out.extend(newer.cloned());
    out
}

/// Each attempt reads every mutable key at most once: attempts are the C0 reads
/// (checkpoint reads minus the C1 reads, one per listing).
fn assert_once_per_attempt(label: &str, spy: &Spy) {
    let ops = spy.ops();
    let checkpoint_reads = ops
        .iter()
        .filter(|op| **op == Op::Get(CHECKPOINT_KEY.into()))
        .count();
    let lists = ops.iter().filter(|op| **op == Op::List).count();
    let attempts = checkpoint_reads - lists;
    assert!((1..=4).contains(&attempts), "{label}: {attempts} attempts");
    let mut per_key: HashMap<&str, usize> = HashMap::new();
    for op in &ops {
        if let Op::Get(key) = op {
            if key.ends_with("/head.json")
                || key.ends_with("/manifest.json")
                || key == "instance.json"
            {
                *per_key.entry(key.as_str()).or_default() += 1;
            }
        }
    }
    for (key, n) in per_key {
        assert!(
            n <= attempts,
            "{label}: {key} fetched {n} times in {attempts} attempts"
        );
    }
}

/// A restore outcome is either a coherent restored store returning a checkpoint that
/// was actually shipped, or `UNAVAILABLE` with the destination untouched. Returns
/// whether it succeeded.
fn assert_coherent_or_untouched(
    label: &str,
    result: Result<Checkpoint, EhError>,
    parent: &Path,
    data: &Path,
    shipped: &[Checkpoint],
) -> bool {
    match result {
        Ok(got) => {
            assert!(
                shipped.contains(&got),
                "{label}: restored {got:?}, never shipped"
            );
            assert_restored_coherent(data, &got);
            true
        }
        Err(err) => {
            assert_eq!(err.code, ErrorCode::Unavailable, "{label}: {}", err.message);
            assert_destination_untouched(parent, data);
            false
        }
    }
}

/// A full ship runs just before restore operation `k`, for every `k` from before
/// step 1 (the first checkpoint read) through every boundary between steps 1-4
/// (`C0 | head | manifest | list | C1`) and into staging. Each restore is coherent
/// or fails with the destination untouched, and no mutable key is fetched twice in
/// one attempt.
#[test]
fn a_ship_at_every_restore_boundary_is_coherent_or_leaves_the_destination_untouched() {
    for scenario in Concurrent::ALL {
        for boundary in 0..=8usize {
            let dir = tempfile::tempdir().unwrap();
            let prefix = tempfile::tempdir().unwrap();
            let store = Arc::new(open(dir.path()));
            scenario.seed(&store);
            let initial = handle(prefix.path()).ship(&store, 1_000).unwrap();

            let spy = Spy::new(prefix.path());
            let shipped: Arc<Mutex<Option<Checkpoint>>> = Arc::default();
            let record = shipped.clone();
            let shipper = store.clone();
            let root = prefix.path().to_path_buf();
            let mut seen = 0usize;
            spy.set_hook(move |_, _| {
                if seen == boundary && record.lock().unwrap().is_none() {
                    scenario.mutate(&shipper);
                    let checkpoint = Backup::new(Arc::new(FsStore::new(&root)))
                        .ship(&shipper, 2_000)
                        .unwrap();
                    *record.lock().unwrap() = Some(checkpoint);
                }
                seen += 1;
                Fault::Pass
            });
            let parent = tempfile::tempdir().unwrap();
            let data = parent.path().join("data");
            let result = restore_from(&*spy, &data);
            spy.clear_hook();
            let newer = shipped.lock().unwrap().clone();
            let label = format!("{scenario:?}, ship before restore op {boundary}");
            // Steps 1-4 and instance.json are always at least 6 operations, so the
            // ship ran for every boundary up to and including the final checkpoint.
            if boundary <= 5 {
                assert!(newer.is_some(), "{label}: the ship never ran");
            }
            let ok = assert_coherent_or_untouched(
                &label,
                result,
                parent.path(),
                &data,
                &candidates(&initial, newer.as_ref()),
            );
            if ok {
                assert_once_per_attempt(&label, &spy);
            }
        }
    }
}

/// The checkpoint-fence interval of a first v3 ship: the checkpoint is already raised
/// to format 3, the format-3 manifest is not yet published. A restore that runs
/// entirely inside the interval restores the raised initial state (a format-1
/// manifest); one during which the ship completes just before operation `k`, for every
/// boundary, is coherent or leaves the destination untouched.
#[test]
fn a_restore_overlapping_the_checkpoint_fence_interval_is_coherent_at_every_boundary() {
    let points = std::iter::once(None).chain((0..=6usize).map(Some));
    for point in points {
        let dir = tempfile::tempdir().unwrap();
        let prefix = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        write(&store, &["device:a", "device:b"], "one");
        let ship_spy = Spy::new(prefix.path());
        let backup = Backup::new(ship_spy.clone());
        let initial = backup.ship(&store, 1_000).unwrap();
        assert_eq!(initial.format, 1);
        write(&store, &["device:c"], "two");
        store.create_snapshot(NS, &Scope::Full).unwrap();

        let (paused_tx, paused_rx) = mpsc::channel::<()>();
        let (resume_tx, resume_rx) = mpsc::channel::<()>();
        let (done_tx, done_rx) = mpsc::channel::<()>();
        let mut armed = true;
        ship_spy.set_hook(move |op, _| {
            if let Op::Put(key) = op {
                if armed && key.ends_with("/manifest.json") {
                    armed = false;
                    paused_tx.send(()).unwrap();
                    resume_rx.recv().unwrap();
                }
            }
            Fault::Pass
        });
        let label = format!("fence interval, the ship completes before restore op {point:?}");
        let parent = tempfile::tempdir().unwrap();
        let data = parent.path().join("data");
        let (result, newer, restore_spy) = std::thread::scope(|scope| {
            let (backup, store) = (&backup, &store);
            let ship = scope.spawn(move || {
                let out = backup.ship(store, 2_000);
                done_tx.send(()).unwrap();
                out
            });
            paused_rx.recv().unwrap();
            // Inside the interval: only the format was raised.
            let raised: Checkpoint =
                serde_json::from_slice(&fs::read(prefix.path().join(CHECKPOINT_KEY)).unwrap())
                    .unwrap();
            assert_eq!(
                raised,
                Checkpoint {
                    format: 3,
                    ..initial.clone()
                }
            );
            let manifest = json(&prefix.path().join("namespaces/lab/manifest.json"));
            assert_eq!(manifest["format"].as_u64().unwrap_or(1), 1);

            let pending = Arc::new(Mutex::new(Some((resume_tx, done_rx))));
            let finish = pending.clone();
            let restore_spy = Spy::new(prefix.path());
            let mut seen = 0usize;
            restore_spy.set_hook(move |_, _| {
                if Some(seen) == point {
                    if let Some((resume, done)) = finish.lock().unwrap().take() {
                        resume.send(()).unwrap();
                        done.recv().unwrap();
                    }
                }
                seen += 1;
                Fault::Pass
            });
            let result = restore_from(&*restore_spy, &data);
            restore_spy.clear_hook();
            if let Some((resume, done)) = pending.lock().unwrap().take() {
                resume.send(()).unwrap();
                done.recv().unwrap();
            }
            let newer = ship.join().unwrap().unwrap();
            (result, newer, restore_spy)
        });
        assert_eq!(newer.format, 3, "{label}");
        let raised = Checkpoint {
            format: 3,
            ..initial.clone()
        };
        if point.is_none() {
            let got = result
                .as_ref()
                .unwrap_or_else(|e| panic!("{label}: {}", e.message));
            assert_eq!(*got, raised, "{label}");
        }
        let ok = assert_coherent_or_untouched(
            &label,
            result,
            parent.path(),
            &data,
            &candidates(&initial, Some(&newer)),
        );
        if ok {
            assert_once_per_attempt(&label, &restore_spy);
        }
    }
}

fn splitmix(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Shared state of the delayed-visibility double (R5-P2-03): an [`FsStore`] plus,
/// for every key written during the test, each version with the logical tick it was
/// written at. Ticks advance once per write and once per restore operation (a `get`
/// or a whole `list`), never per horizon draw: a listing draws one horizon per key,
/// and if each draw advanced the clock, one listing would carry the reader past the
/// staleness bound of every key the ship just wrote.
#[derive(Debug)]
struct Versions {
    inner: FsStore,
    state: Mutex<VersionState>,
}

#[derive(Debug)]
struct VersionState {
    clock: u64,
    rng: u64,
    min_lag: u64,
    max_lag: u64,
    /// key -> versions oldest first: `(tick, bytes)`, `None` while absent.
    history: HashMap<String, Vec<(u64, Option<Vec<u8>>)>>,
    stale_served: usize,
}

impl Versions {
    /// Every read is served at a lag in `min_lag..=max_lag` ticks (seeded).
    fn new(root: &Path, seed: u64, min_lag: u64, max_lag: u64) -> Arc<Self> {
        assert!(min_lag <= max_lag);
        Arc::new(Self {
            inner: FsStore::new(root),
            state: Mutex::new(VersionState {
                clock: 0,
                rng: seed,
                min_lag,
                max_lag,
                history: HashMap::new(),
                stale_served: 0,
            }),
        })
    }

    /// Record a completed write of `key`: it held `before`, now `after`.
    fn record(&self, key: &str, before: Option<Vec<u8>>, after: Vec<u8>) {
        let mut st = self.state.lock().unwrap();
        st.clock += 1;
        let tick = st.clock;
        st.history
            .entry(key.to_string())
            .or_insert_with(|| vec![(0, before)])
            .push((tick, Some(after)));
    }

    /// Let `ticks` of logical time pass (the initial ship becomes fully visible).
    fn advance(&self, ticks: u64) {
        self.state.lock().unwrap().clock += ticks;
    }

    /// One restore operation's worth of logical time.
    fn tick(&self) {
        self.state.lock().unwrap().clock += 1;
    }

    /// A random horizon `now - lag`, `lag` in `min_lag..=max_lag` (bounded
    /// staleness). Drawing a horizon does not advance the clock.
    fn horizon(st: &mut VersionState) -> u64 {
        st.rng = splitmix(st.rng);
        let lag = st.min_lag + st.rng % (st.max_lag - st.min_lag + 1);
        st.clock.saturating_sub(lag)
    }

    /// What a stale reader sees of `key` now: `None` when the key was not written
    /// during the test (then the stable bytes are served), else the version current
    /// at a random horizon.
    fn stale(&self, key: &str) -> Option<Option<Vec<u8>>> {
        let mut st = self.state.lock().unwrap();
        let horizon = Self::horizon(&mut st);
        let (seen, stale) = match st.history.get(key) {
            None => return None,
            Some(versions) => {
                let seen = versions
                    .iter()
                    .rev()
                    .find(|(tick, _)| *tick <= horizon)
                    .and_then(|(_, bytes)| bytes.clone());
                let stale = versions.last().map(|(_, bytes)| bytes) != Some(&seen);
                (seen, stale)
            }
        };
        if stale {
            st.stale_served += 1;
        }
        Some(seen)
    }

    /// Whether a stale listing omits `key` (written during the test, absent at a
    /// random horizon).
    fn hidden_from_listing(&self, key: &str) -> bool {
        let mut st = self.state.lock().unwrap();
        let horizon = Self::horizon(&mut st);
        let hidden = st.history.get(key).is_some_and(|versions| {
            versions
                .iter()
                .rev()
                .find(|(tick, _)| *tick <= horizon)
                .is_none_or(|(_, bytes)| bytes.is_none())
        });
        if hidden {
            st.stale_served += 1;
        }
        hidden
    }

    /// Every checkpoint ever written during the test.
    fn checkpoints(&self) -> Vec<Checkpoint> {
        let st = self.state.lock().unwrap();
        st.history
            .get(CHECKPOINT_KEY)
            .map(|versions| {
                versions
                    .iter()
                    .filter_map(|(_, bytes)| bytes.as_ref())
                    .map(|bytes| serde_json::from_slice(bytes).unwrap())
                    .collect()
            })
            .unwrap_or_default()
    }

    fn stale_served(&self) -> usize {
        self.state.lock().unwrap().stale_served
    }
}

/// The shipper's view: strongly consistent, every write recorded.
#[derive(Debug)]
struct ShipView(Arc<Versions>);

impl ObjectStore for ShipView {
    fn describe(&self) -> String {
        self.0.inner.describe()
    }

    fn put_if_absent(&self, key: &str, bytes: &[u8]) -> Result<bool, EhError> {
        let before = self.0.inner.get(key)?;
        let wrote = self.0.inner.put_if_absent(key, bytes)?;
        if wrote {
            self.0.record(key, before, bytes.to_vec());
        }
        Ok(wrote)
    }

    fn put_file_if_absent(&self, key: &str, src: &Path) -> Result<bool, EhError> {
        let before = self.0.inner.get(key)?;
        let wrote = self.0.inner.put_file_if_absent(key, src)?;
        if wrote {
            let after = self.0.inner.get(key)?.expect("just written");
            self.0.record(key, before, after);
        }
        Ok(wrote)
    }

    fn put(&self, key: &str, bytes: &[u8]) -> Result<(), EhError> {
        let before = self.0.inner.get(key)?;
        self.0.inner.put(key, bytes)?;
        self.0.record(key, before, bytes.to_vec());
        Ok(())
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, EhError> {
        self.0.inner.get(key)
    }

    fn get_to_writer(&self, key: &str, writer: &mut dyn Write) -> Result<Option<u64>, EhError> {
        self.0.inner.get_to_writer(key, writer)
    }

    fn exists(&self, key: &str) -> Result<bool, EhError> {
        self.0.inner.exists(key)
    }

    fn list(&self) -> Result<Vec<String>, EhError> {
        self.0.inner.list()
    }

    fn sha256(&self, key: &str) -> Result<Option<[u8; 32]>, EhError> {
        self.0.inner.sha256(key)
    }
}

type Trigger = Box<dyn FnOnce() + Send>;

/// The restorer's view: every `get`/`list` is served at a random horizon of at most
/// `max_lag` ticks in the past, per key (bounded staleness, seeded). `trigger` runs a
/// concurrent ship just before operation number `n`; each operation then advances the
/// clock by one tick, so the operation right after the ship reads at `T + 1` (the
/// ship's final checkpoint write is tick `T`, its heads and manifests just before).
struct RestoreView {
    versions: Arc<Versions>,
    ops: AtomicUsize,
    checkpoint_reads: AtomicUsize,
    trigger: Mutex<Option<(usize, Trigger)>>,
}

impl std::fmt::Debug for RestoreView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RestoreView")
            .field("versions", &self.versions)
            .finish()
    }
}

impl RestoreView {
    fn new(versions: Arc<Versions>, trigger: Option<(usize, Trigger)>) -> Self {
        Self {
            versions,
            ops: AtomicUsize::new(0),
            checkpoint_reads: AtomicUsize::new(0),
            trigger: Mutex::new(trigger),
        }
    }

    fn step(&self) {
        let n = self.ops.fetch_add(1, Ordering::SeqCst);
        let action = {
            let mut trigger = self.trigger.lock().unwrap();
            match trigger.as_ref() {
                Some((at, _)) if *at == n => trigger.take().map(|(_, action)| action),
                _ => None,
            }
        };
        if let Some(action) = action {
            action();
        }
        self.versions.tick();
    }

    fn read(&self, key: &str) -> Result<Option<Vec<u8>>, EhError> {
        self.step();
        if key == CHECKPOINT_KEY {
            self.checkpoint_reads.fetch_add(1, Ordering::SeqCst);
        }
        match self.versions.stale(key) {
            Some(seen) => Ok(seen),
            None => self.versions.inner.get(key),
        }
    }
}

fn read_only() -> EhError {
    EhError::invalid("the restore view is read-only")
}

impl ObjectStore for RestoreView {
    fn describe(&self) -> String {
        self.versions.inner.describe()
    }

    fn put_if_absent(&self, _key: &str, _bytes: &[u8]) -> Result<bool, EhError> {
        Err(read_only())
    }

    fn put(&self, _key: &str, _bytes: &[u8]) -> Result<(), EhError> {
        Err(read_only())
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, EhError> {
        self.read(key)
    }

    fn get_to_writer(&self, key: &str, writer: &mut dyn Write) -> Result<Option<u64>, EhError> {
        match self.read(key)? {
            Some(bytes) => {
                writer
                    .write_all(&bytes)
                    .map_err(|err| EhError::unavailable(err.to_string()))?;
                Ok(Some(bytes.len() as u64))
            }
            None => Ok(None),
        }
    }

    fn exists(&self, key: &str) -> Result<bool, EhError> {
        Ok(self.read(key)?.is_some())
    }

    fn list(&self) -> Result<Vec<String>, EhError> {
        self.step();
        let keys = self.versions.inner.list()?;
        Ok(keys
            .into_iter()
            .filter(|key| !self.versions.hidden_from_listing(key))
            .collect())
    }

    fn sha256(&self, key: &str) -> Result<Option<[u8; 32]>, EhError> {
        self.versions.inner.sha256(key)
    }
}

/// One restore through a [`RestoreView`] with a concurrent ship just before restore
/// operation `fire_at`, every read served at a lag in `min_lag..=max_lag` ticks.
struct StaleRun {
    label: String,
    result: Result<Checkpoint, EhError>,
    /// Every checkpoint written to the prefix, oldest first.
    shipped: Vec<Checkpoint>,
    stale_served: usize,
    checkpoint_reads: usize,
    parent: tempfile::TempDir,
    data: std::path::PathBuf,
    _dirs: (tempfile::TempDir, tempfile::TempDir),
}

fn stale_run(
    scenario: Concurrent,
    seed: u64,
    min_lag: u64,
    max_lag: u64,
    fire_at: usize,
) -> StaleRun {
    let dir = tempfile::tempdir().unwrap();
    let prefix = tempfile::tempdir().unwrap();
    let store = Arc::new(open(dir.path()));
    scenario.seed(&store);
    let versions = Versions::new(prefix.path(), splitmix(seed + 1), min_lag, max_lag);
    let ship_view: Arc<dyn ObjectStore> = Arc::new(ShipView(versions.clone()));
    Backup::new(ship_view.clone()).ship(&store, 1_000).unwrap();
    // The initial state has been visible for longer than the staleness bound.
    versions.advance(max_lag + 1);
    let shipper = store.clone();
    let action: Trigger = Box::new(move || {
        scenario.mutate(&shipper);
        Backup::new(ship_view).ship(&shipper, 2_000).unwrap();
    });
    let view = RestoreView::new(versions.clone(), Some((fire_at, action)));
    let parent = tempfile::tempdir().unwrap();
    let data = parent.path().join("data");
    let result = restore_from(&view, &data);
    let shipped = versions.checkpoints();
    let label =
        format!("seed {seed} ({scenario:?}, lag {min_lag}..={max_lag}, ship before op {fire_at})");
    assert!(!shipped.is_empty(), "{label}");
    StaleRun {
        label,
        result,
        shipped,
        stale_served: versions.stale_served(),
        checkpoint_reads: view.checkpoint_reads.load(Ordering::SeqCst),
        parent,
        data,
        _dirs: (dir, prefix),
    }
}

/// R5-P2-03: a store double that violates the consistency contract, serving every
/// `get` and `list` per key from a random point up to `max_lag` ticks in the past
/// (seeded), while a concurrent ship runs at a given restore operation. Every run
/// either restores a completely coherent store returning a checkpoint that was
/// actually shipped, or fails `UNAVAILABLE` with the destination untouched. A
/// strongly consistent view with no concurrent ship restores on the first attempt.
#[test]
fn bounded_stale_reads_restore_coherently_or_leave_the_destination_untouched() {
    // Strongly consistent (lag 0), no concurrent ship: the first attempt succeeds.
    {
        let dir = tempfile::tempdir().unwrap();
        let prefix = tempfile::tempdir().unwrap();
        let store = open(dir.path());
        Concurrent::Writes.seed(&store);
        let versions = Versions::new(prefix.path(), 1, 0, 0);
        let shipped = Backup::new(Arc::new(ShipView(versions.clone())))
            .ship(&store, 1_000)
            .unwrap();
        let view = RestoreView::new(versions.clone(), None);
        let parent = tempfile::tempdir().unwrap();
        let data = parent.path().join("data");
        assert_eq!(restore_from(&view, &data).unwrap(), shipped);
        assert_eq!(
            view.checkpoint_reads.load(Ordering::SeqCst),
            2,
            "one attempt"
        );
        assert_eq!(versions.stale_served(), 0);
        assert_restored_coherent(&data, &shipped);
    }

    // Pinned lag of exactly 2 ticks, the ship just before C0 (its checkpoint write is
    // tick T, C0 reads at T + 1 with horizon T - 1): C0 is the initial checkpoint, a
    // stale read, while head, manifest, the listing and C1 (T + 2 onwards, horizon
    // >= T) already see the whole ship. R = S = {lab}, so the first attempt restores
    // the new checkpoint coherently.
    {
        let run = stale_run(Concurrent::Writes, 101, 2, 2, 0);
        assert!(run.stale_served >= 1, "{}: no stale read", run.label);
        let newest = run.shipped.last().unwrap().clone();
        let got = run
            .result
            .as_ref()
            .unwrap_or_else(|e| panic!("{}: {}", run.label, e.message));
        assert_eq!(*got, newest, "{}", run.label);
        assert_eq!(run.checkpoint_reads, 2, "{}: one attempt", run.label);
        assert_restored_coherent(&run.data, &newest);
    }
    // The same pinned staleness over a new namespace: the stale C0 does not name
    // `fresh`, the fresh C1 does, so coverage (S ⊆ R) fails and the attempt retries;
    // the retry reads past the staleness bound and recovers the new checkpoint.
    {
        let run = stale_run(Concurrent::NewNamespace, 102, 2, 2, 0);
        assert!(run.stale_served >= 1, "{}: no stale read", run.label);
        let newest = run.shipped.last().unwrap().clone();
        let got = run
            .result
            .as_ref()
            .unwrap_or_else(|e| panic!("{}: {}", run.label, e.message));
        assert_eq!(*got, newest, "{}", run.label);
        assert_eq!(
            run.checkpoint_reads, 4,
            "{}: the stale attempt retried once",
            run.label
        );
        assert_restored_coherent(&run.data, &newest);
    }

    // Randomized per-key lags. `fire_at` cycles through every boundary of the read
    // (C0 | head | manifest | list | C1 | instance.json) and into staging, and since
    // 3 and 8 are coprime each scenario meets each boundary across the 24 runs.
    let runs = 24u64;
    let mut successes = 0;
    let mut stale_total = 0;
    for seed in 0..runs {
        let scenario = Concurrent::ALL[(seed % 3) as usize];
        let max_lag = 2 + seed % 5;
        let fire_at = (seed % 8) as usize;
        let run = stale_run(scenario, seed, 0, max_lag, fire_at);
        stale_total += run.stale_served;
        if assert_coherent_or_untouched(
            &run.label,
            run.result,
            run.parent.path(),
            &run.data,
            &run.shipped,
        ) {
            successes += 1;
        }
    }
    assert!(successes > 0, "no run succeeded within the retries");
    assert!(stale_total > 0, "the double never served a stale read");
}
