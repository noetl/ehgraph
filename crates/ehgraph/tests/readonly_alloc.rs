//! A mapped `ReadOnlySnapshot` answers point lookups, property reads and short
//! traversals without materializing the graph: the heap allocated by each query is
//! a small fraction of the snapshot's files, and the snapshot itself keeps almost
//! nothing resident.
//!
//! A viewed snapshot charges its own allocations (the session graph's `Arc<Base>`
//! and `Arc<Delta>`, the facade's `Arc<SessionGraph>` and copied strings) to the
//! open's `ReadOnlyBudget` before making them.
//!
//! The counting allocator counts only the allocations of the thread that runs the
//! measured step, so the harness and other test threads do not leak in.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ehgraph::{
    ActiveFilter, Caller, ErrorCode, ExpectedSnapshot, ImmutableDir, OpenKind, ReadOnlyBudget,
    ReadOnlyOptions, ReadOnlyQuery, ReadOnlySnapshot,
};
use ehgraph_core::{EdgeInput, NodeInput, PropValue, Scope, WriteRequest};
use ehgraph_memory::SessionGraph;
use ehgraph_store::{SnapshotFiles, Store, StoreConfig};
use serde_json::{json, Map};

struct Counting;

thread_local! {
    static ON: Cell<bool> = const { Cell::new(false) };
    static BYTES: Cell<u64> = const { Cell::new(0) };
    /// Live heap bytes of this thread (allocated minus freed), always counted.
    static LIVE: Cell<i64> = const { Cell::new(0) };
}

fn note(bytes: usize) {
    // `try_with`: never touch a thread-local that is being torn down.
    let _ = ON.try_with(|on| {
        if on.get() {
            let _ = BYTES.try_with(|total| total.set(total.get() + bytes as u64));
        }
    });
}

fn live(delta: i64) {
    let _ = LIVE.try_with(|live| live.set(live.get() + delta));
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        live(layout.size() as i64);
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        note(layout.size());
        live(layout.size() as i64);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        note(new_size.saturating_sub(layout.size()));
        live(new_size as i64 - layout.size() as i64);
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        live(-(layout.size() as i64));
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// Bytes allocated on this thread while `f` runs.
fn allocated<R>(f: impl FnOnce() -> R) -> (R, u64) {
    BYTES.with(|b| b.set(0));
    ON.with(|on| on.set(true));
    let out = f();
    ON.with(|on| on.set(false));
    (out, BYTES.with(Cell::get))
}

/// Heap bytes `f` allocated on this thread and left live (what its value retains).
fn retained<R>(f: impl FnOnce() -> R) -> (R, i64) {
    let start = LIVE.with(Cell::get);
    let out = f();
    (out, LIVE.with(Cell::get) - start)
}

const NS: &str = "lab";
const N: usize = 4000;

fn dev(i: usize) -> String {
    format!("device:{i:05}")
}

/// A ring of `N` devices with a few hundred bytes of properties each.
fn snapshot_dir(data: &Path) -> std::path::PathBuf {
    let mut cfg = StoreConfig::for_tests(data.to_path_buf());
    cfg.seal_max_age = Duration::ZERO;
    let store = Store::open(cfg).unwrap();
    let nodes = (0..N)
        .map(|i| NodeInput {
            id: dev(i),
            type_name: if i % 10 == 0 { "Switch" } else { "Device" }.into(),
            props: BTreeMap::from([
                ("rank".to_string(), PropValue::Int(i as i64)),
                ("note".to_string(), PropValue::String("x".repeat(300))),
            ]),
            origin: None,
            first_seen: None,
            last_seen: None,
        })
        .collect();
    let edges = (0..N)
        .map(|i| EdgeInput {
            id: None,
            src: dev(i),
            dst: dev((i + 1) % N),
            type_name: "LINK".into(),
            props: BTreeMap::from([("w".to_string(), PropValue::Int((i % 7) as i64))]),
            origin: None,
            first_seen: None,
            last_seen: None,
        })
        .collect();
    store
        .upsert(WriteRequest {
            namespace: NS.into(),
            nodes,
            edges,
            idempotency_key: None,
            source: "alloc-test".into(),
            execution_id: "seed".into(),
            ts_ms: 1,
        })
        .unwrap();
    let info = store.create_snapshot(NS, &Scope::Full).unwrap();
    data.join("namespaces")
        .join(NS)
        .join("snapshots")
        .join(info.snapshot_id)
}

/// Copy a snapshot directory into `to` (fresh inodes: no fs-verity).
fn copy_dir(source: &Path, to: &Path) -> PathBuf {
    let dir = to.join(source.file_name().unwrap());
    fs::create_dir_all(&dir).unwrap();
    for entry in fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), dir.join(entry.file_name())).unwrap();
    }
    dir
}

/// Smallest cap in `0..hi` under which `opens` succeeds (`opens(hi)` must hold).
fn min_cap(hi: u64, opens: impl Fn(u64) -> bool) -> u64 {
    assert!(opens(hi), "does not open under {hi}");
    let (mut lo, mut hi) = (0u64, hi);
    while lo + 1 < hi {
        let mid = (lo + hi) / 2;
        if opens(mid) {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    hi
}

/// Codex review r1, P2#1: a viewed (mapped) snapshot's own allocations are charged
/// before they are made and released with the open's reservation:
/// - the `ReadOnlySnapshot` charges at least its `Arc<SessionGraph>`, its copied
///   namespace and snapshot id, and the session graph's `Arc<Base>` and
///   `Arc<Delta>` on top of what the bare `SnapshotFiles` open charges;
/// - the heap it retains on top of that open is covered by that extra charge;
/// - one byte below its exact cap the snapshot is a `MEMORY_BUDGET_EXCEEDED`
///   refusal that leaves nothing reserved;
/// - dropping it releases everything.
#[test]
fn a_viewed_snapshot_charges_its_own_allocations() {
    let data = tempfile::tempdir().unwrap();
    let source = snapshot_dir(data.path());
    let copies = tempfile::tempdir().unwrap();
    let dir = copy_dir(&source, copies.path());
    let expect = ExpectedSnapshot {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    let capped = |cap: u64| ReadOnlyOptions::new(ReadOnlyBudget::new(None, Some(cap), 4));
    // SAFETY (both): a private copy in this test's temp dir; nothing writes it while
    // anything opened from it is alive.
    let open_files = |o: &ReadOnlyOptions| {
        SnapshotFiles::open_dir_mapped(unsafe { ImmutableDir::assert(&dir) }, &expect, o)
    };
    let open_snap = |o: &ReadOnlyOptions| {
        ReadOnlySnapshot::open_dir_mapped(unsafe { ImmutableDir::assert(&dir) }, &expect, o)
    };
    // Warm up lazily initialized state.
    drop(open_snap(&capped(64 << 20)).unwrap());

    let a = capped(64 << 20);
    let (files, files_live) = retained(|| open_files(&a).unwrap());
    let files_owned = a.budget.owned_in_use();
    let snapshot_id = files.meta().snapshot_id.clone();
    let b = capped(64 << 20);
    let (snap, snap_live) = retained(|| open_snap(&b).unwrap());
    let snap_owned = b.budget.owned_in_use();
    assert_eq!(snap.info().kind, OpenKind::Mapped { verity: false });

    let facade = std::mem::size_of::<SessionGraph>()
        + 2 * std::mem::size_of::<usize>()
        + NS.len()
        + snapshot_id.len();
    // Two more `Arc` headers at least: the session graph's base and delta.
    let floor = (facade + 4 * std::mem::size_of::<usize>()) as u64;
    let extra = snap_owned
        .checked_sub(files_owned)
        .expect("the snapshot charges more");
    assert!(extra >= floor, "{extra} extra bytes charged, below {floor}");
    assert!(
        snap_live - files_live <= extra as i64,
        "the snapshot retains {} heap bytes above the bare open, {extra} charged",
        snap_live - files_live
    );
    drop(files);
    assert_eq!(a.budget.owned_in_use(), 0);
    drop(snap);
    assert_eq!(b.budget.owned_in_use(), 0, "released with the snapshot");

    // The exact cap: the snapshot holds its full charge within it, and one byte
    // less is a refusal that reserves nothing (reserving comes before allocating).
    let need = min_cap(64 << 20, |cap| open_snap(&capped(cap)).is_ok());
    assert!(
        need >= files_owned + extra,
        "{need} < {files_owned} + {extra}"
    );
    let below = capped(need - 1);
    let err = open_snap(&below).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryBudgetExceeded, "{}", err.message);
    assert_eq!(below.budget.owned_in_use(), 0, "a refusal reserves nothing");
    let o = capped(need);
    let snap = open_snap(&o).unwrap();
    assert_eq!(o.budget.owned_in_use(), snap_owned);
    drop(snap);
    assert_eq!(o.budget.owned_in_use(), 0);
}

#[test]
fn point_property_and_traversal_queries_do_not_materialize_the_graph() {
    let data = tempfile::tempdir().unwrap();
    let source = snapshot_dir(data.path());
    let copies = tempfile::tempdir().unwrap();
    let dir = copy_dir(&source, copies.path());
    let files: u64 = ["nodes.arrow", "edges.arrow", "graph.csr"]
        .iter()
        .map(|name| fs::metadata(dir.join(name)).unwrap().len())
        .sum();
    assert!(
        files > 1 << 20,
        "{files} bytes of snapshot files: too small to tell"
    );

    // SAFETY: a private copy in this test's temp dir; nothing writes it while open.
    let immutable = unsafe { ImmutableDir::assert(&dir) };
    let expect = ExpectedSnapshot {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    let snap = ReadOnlySnapshot::open_dir_mapped(
        immutable,
        &expect,
        &ReadOnlyOptions::new(ReadOnlyBudget::unlimited()),
    )
    .unwrap();
    assert_eq!(snap.info().kind, OpenKind::Mapped { verity: false });
    assert_eq!(snap.info().nodes, N);
    assert!(snap.info().resident_bytes < files / 100);

    let caller = Caller {
        principal: "reader".into(),
        read_all: false,
        write_all: false,
        read: BTreeSet::from([NS.to_string()]),
        write: BTreeSet::new(),
    };
    let options = ReadOnlyQuery {
        active: ActiveFilter::Active,
        ..ReadOnlyQuery::default()
    };
    let params = Map::new();
    let cases = [
        (
            "MATCH (n {id:'device:01234'}) RETURN n.rank",
            json!([[1234]]),
        ),
        (
            "MATCH (n {id:'device:00007'}) RETURN n.id, labels(n), size(keys(n))",
            json!([["device:00007", ["Device"], 2]]),
        ),
        (
            "MATCH (a {id:'device:02000'})-[r:LINK]->(b) RETURN r.w, b.id, b.rank",
            json!([[2000 % 7, "device:02001", 2001]]),
        ),
        (
            "MATCH (a {id:'device:02000'})<-[:LINK]-(b)<-[:LINK]-(c) RETURN c.id",
            json!([["device:01998"]]),
        ),
        (
            "MATCH p = shortestPath((a {id:'device:00010'})-[*..4]->(b {id:'device:00013'})) RETURN length(p)",
            json!([[3]]),
        ),
    ];
    for (query, want) in cases {
        // Once to warm up lazily initialized state, then measured.
        snap.cypher_as(&caller, query, &params, &options).unwrap();
        let (run, bytes) = allocated(|| snap.cypher_as(&caller, query, &params, &options));
        let run = run.unwrap_or_else(|err| panic!("{query}: {err:?}"));
        assert_eq!(
            serde_json::Value::from(run.outcome.rows_json()),
            want,
            "{query}"
        );
        assert!(
            bytes < files / 16,
            "{query}: allocated {bytes} bytes for {files} bytes of snapshot files"
        );
    }
}
