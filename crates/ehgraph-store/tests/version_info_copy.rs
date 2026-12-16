//! noetl/ehgraph#43: `Store::version_info` (`graph.snapshot.info`) allocates
//! next to nothing at head and at most a single materialization of an older
//! version.
//!
//! The old code cloned the head graph (`graph_at`), cloned every element again
//! (`node_list` / `edge_list`) and built Arrow batches just to read their memory
//! size: a transient of more than twice the graph per call. At head it now reads
//! the counters the store keeps under the lock, and an older version is
//! materialized once and measured by reference.
//!
//! Measurement: a counting global allocator tracks live requested bytes and a
//! resettable high-water mark. The counters are process-wide, so this file holds
//! exactly one test, the store has no background threads, and the measured call
//! runs on the test thread after a warm-up call.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::atomic::{AtomicI64, Ordering};

use ehgraph_core::{Edge, EdgeInput, ErrorCode, Node, NodeInput, PropValue, Scope, WriteRequest};
use ehgraph_store::{MaterializedGraph, Store, StoreConfig, VersionInfo};

struct Counting;

static LIVE: AtomicI64 = AtomicI64::new(0);
static PEAK: AtomicI64 = AtomicI64::new(0);

fn grew(by: i64) {
    let now = LIVE.fetch_add(by, Ordering::SeqCst) + by;
    PEAK.fetch_max(now, Ordering::SeqCst);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        grew(layout.size() as i64);
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        grew(layout.size() as i64);
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size() as i64, Ordering::SeqCst);
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        // Count the new block before the old one is released: a moving realloc
        // holds both for a moment.
        grew(new_size as i64);
        let out = unsafe { System.realloc(ptr, layout, new_size) };
        LIVE.fetch_sub(layout.size() as i64, Ordering::SeqCst);
        out
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// Runs `f` and returns its result with the peak extra live bytes during it
/// (high-water mark minus live bytes at the start).
fn measure<T>(f: impl FnOnce() -> T) -> (T, i64) {
    let start = LIVE.load(Ordering::SeqCst);
    PEAK.store(start, Ordering::SeqCst);
    let out = f();
    let peak = PEAK.load(Ordering::SeqCst) - start;
    (out, peak)
}

const NAMESPACE: &str = "lab";
const NODES: usize = 8_000;
const EDGES: usize = 24_000;
const CHUNK: usize = 4_000;

fn node_props(i: usize, tag: &str) -> BTreeMap<String, PropValue> {
    let mut p = BTreeMap::new();
    p.insert("name".into(), PropValue::String(format!("pod-{i:06}{tag}")));
    p.insert("namespace".into(), PropValue::String("noetl".into()));
    p.insert(
        "image".into(),
        PropValue::String(format!(
            "europe-docker.pkg.dev/noetl/server-rust:v3.{}",
            i % 200
        )),
    );
    p.insert("restarts".into(), PropValue::Int((i % 7) as i64));
    p
}

fn edge_props(i: usize) -> BTreeMap<String, PropValue> {
    let mut p = BTreeMap::new();
    p.insert("port".into(), PropValue::Int(8000 + (i % 100) as i64));
    p.insert("protocol".into(), PropValue::String("TCP".into()));
    p
}

fn request(ts: i64, nodes: Vec<NodeInput>, edges: Vec<EdgeInput>) -> WriteRequest {
    WriteRequest {
        namespace: NAMESPACE.into(),
        nodes,
        edges,
        idempotency_key: None,
        source: "version-info-test".into(),
        execution_id: "x".into(),
        ts_ms: ts,
    }
}

fn node_input(i: usize, ts: i64, tag: &str) -> NodeInput {
    NodeInput {
        id: format!("n{i:06}"),
        type_name: "Pod".into(),
        props: node_props(i, tag),
        origin: None,
        first_seen: Some(ts),
        last_seen: Some(ts),
    }
}

fn nodes(ids: Range<usize>, ts: i64, tag: &str) -> Vec<NodeInput> {
    ids.map(|i| node_input(i, ts, tag)).collect()
}

fn edge_input(i: usize, ts: i64) -> EdgeInput {
    EdgeInput {
        // Explicit ids: derived ones would collide (same endpoints and type).
        id: Some(format!("e{i:06}")),
        src: format!("n{:06}", i % NODES),
        dst: format!("n{:06}", (i * 7 + 1) % NODES),
        type_name: "TALKS_TO".into(),
        props: edge_props(i),
        origin: None,
        first_seen: Some(ts),
        last_seen: Some(ts),
    }
}

/// Writes the graph in chunks; returns the next free timestamp.
fn fill(store: &Store) -> i64 {
    let mut ts = 1;
    for start in (0..NODES).step_by(CHUNK) {
        let chunk = nodes(start..(start + CHUNK).min(NODES), ts, "");
        store.upsert(request(ts, chunk, Vec::new())).unwrap();
        ts += 1;
    }
    for start in (0..EDGES).step_by(CHUNK) {
        let ids = start..(start + CHUNK).min(EDGES);
        let chunk = ids.map(|i| edge_input(i, ts)).collect();
        store.upsert(request(ts, Vec::new(), chunk)).unwrap();
        ts += 1;
    }
    ts
}

/// Estimated resident bytes of a graph, summed from the public per-element
/// estimates (what the store's own `graph_resident_bytes` sums).
fn resident(graph: &MaterializedGraph) -> u64 {
    graph.nodes.values().map(Node::approx_bytes).sum::<u64>()
        + graph.edges.values().map(Edge::approx_bytes).sum::<u64>()
}

fn snapshot_id(info: &VersionInfo) -> Option<&str> {
    info.snapshot.as_ref().map(|s| s.snapshot_id.as_str())
}

#[test]
fn version_info_allocates_near_zero_at_head_and_one_materialization_below() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(StoreConfig::for_tests(dir.path().to_path_buf())).unwrap();
    let mut ts = fill(&store);
    // A snapshot at this head, so the snapshot lookup is exercised on both paths.
    let snap = store.create_snapshot(NAMESPACE, &Scope::Full).unwrap();
    let snap_id = Some(snap.snapshot_id.as_str());

    let head = store.head_footprint(NAMESPACE).unwrap();
    let graph_bytes = head.graph_bytes;
    assert_eq!((head.nodes, head.edges), (NODES as u64, EDGES as u64));
    assert_eq!(snap.graph_version, head.version);
    // Big enough that graph_bytes / 50 is far above the few small allocations
    // (snapshot info strings) the head path makes.
    assert!(
        graph_bytes > 2 << 20,
        "the graph should be big enough to measure: {graph_bytes} bytes"
    );

    // Warm-up: one-time lazy allocations stay out of the measured window.
    drop(store.version_info(NAMESPACE, None).unwrap());

    let (info, peak) = measure(|| store.version_info(NAMESPACE, None).unwrap());
    println!("head: peak {peak} B, graph {graph_bytes} B");
    assert!(
        peak < (graph_bytes / 50) as i64,
        "version_info at head allocated {peak} bytes at peak for a {graph_bytes}-byte graph; \
         it must not copy the graph"
    );
    assert_eq!(info.graph_version, head.version);
    assert_eq!((info.nodes, info.edges), (head.nodes, head.edges));
    assert_eq!(info.bytes, graph_bytes);
    assert_eq!(snapshot_id(&info), snap_id);
    // An explicit version equal to head takes the same path.
    let explicit = store.version_info(NAMESPACE, Some(head.version)).unwrap();
    assert_eq!(
        (explicit.graph_version, explicit.bytes),
        (head.version, graph_bytes)
    );

    // Move on: grow some nodes' props, then add new nodes.
    let grown = nodes(0..500, ts, "-grown");
    store.upsert(request(ts, grown, Vec::new())).unwrap();
    ts += 1;
    let added = nodes(NODES..NODES + 500, ts, "");
    store.upsert(request(ts, added, Vec::new())).unwrap();
    let now = store.head_footprint(NAMESPACE).unwrap();
    assert_eq!(now.version, head.version + 2);
    assert_ne!(now.graph_bytes, graph_bytes);

    // An older version without a snapshot. Also the warm-up of the older path:
    // its one-time allocations stay out of the windows measured below.
    let mid = head.version + 1;
    let middle = store.version_info(NAMESPACE, Some(mid)).unwrap();
    assert_eq!(middle.graph_version, mid);
    assert_eq!(middle.nodes, NODES as u64);
    assert!(middle.snapshot.is_none());

    // The older version with a snapshot: one materialization, measured by
    // reference. The reference is a bare `graph_at`, dropped inside the window.
    let v = head.version;
    let at_v = || store.graph_at(NAMESPACE, Some(v)).unwrap();
    let (recount, one_copy) = measure(|| resident(&at_v()));
    let (old, peak) = measure(|| store.version_info(NAMESPACE, Some(v)).unwrap());
    println!("older: peak {peak} B, graph_at {one_copy} B");
    let bound = one_copy + one_copy / 10 + (64 << 10);
    assert!(
        peak <= bound,
        "version_info below head peaked at {peak} bytes, a bare graph_at at {one_copy}; \
         it must materialize the version once and measure it by reference"
    );
    assert_eq!(old.graph_version, v);
    assert_eq!((old.nodes, old.edges), (head.nodes, head.edges));
    assert_eq!(old.bytes, recount);
    // The kept head counter is the same measure as the recount.
    assert_eq!(old.bytes, graph_bytes);
    assert_eq!(snapshot_id(&old), snap_id);

    // The new head agrees with its counters.
    let at_head = store.version_info(NAMESPACE, None).unwrap();
    assert_eq!(at_head.graph_version, now.version);
    assert_eq!(at_head.bytes, now.graph_bytes);
    assert_eq!(at_head.nodes, now.nodes);
    assert_eq!(at_head.nodes, (NODES + 500) as u64);
    assert!(at_head.snapshot.is_none());

    // Errors are unchanged.
    let next = now.version + 1;
    let past = store.version_info(NAMESPACE, Some(next)).unwrap_err();
    assert_eq!(past.code, ErrorCode::InvalidArgument);
    let missing = store.version_info("nope", None).unwrap_err();
    assert_eq!(missing.code, ErrorCode::NotFound);
}
