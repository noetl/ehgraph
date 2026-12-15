//! noetl/ehgraph#43: rebuilding the head view must not clone the whole graph first.
//!
//! The old rebuild was `store.graph_at(ns, None)` (a full clone of the live
//! `MaterializedGraph`, maps and adjacency indexes included) followed by
//! `SessionGraph::from_materialized` on that clone. The new one copies only the
//! element lists out of the live graph under the store lock
//! (`store.with_head(ns, |g| (g.version, g.node_list(), g.edge_list()))`) and builds
//! the view with `SessionGraph::from_lists`. Both produce the same view; the new
//! one should peak lower by roughly the size of that clone.
//!
//! `Engine::rebuild_head_view` is private to `ehgraph-api` (and an `Engine` cannot
//! be built from outside the crate without the full service wiring), so this test
//! compares the two building-block sequences it is made of rather than the method
//! itself. The in-crate test `rebuild_head_view_is_the_store_head_and_then_advances`
//! (dispatch.rs) pins that the method uses the new sequence's result.
//!
//! Measurement: a counting global allocator tracks live requested bytes and a
//! resettable high-water mark. The counters are process-wide, so this file holds
//! exactly one test, the store has no background threads, and every measured path
//! runs on the test thread with a warm-up run first (one-time lazy allocations do
//! not land in a measured window).

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};

use ehgraph_core::{EdgeInput, NodeInput, PropValue, WriteRequest};
use ehgraph_memory::SessionGraph;
use ehgraph_store::{Store, StoreConfig};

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
/// (high-water mark minus live bytes at the start) and the bytes still live
/// afterwards (held by the result).
fn measure<T>(f: impl FnOnce() -> T) -> (T, i64, i64) {
    let start = LIVE.load(Ordering::SeqCst);
    PEAK.store(start, Ordering::SeqCst);
    let out = f();
    let peak = PEAK.load(Ordering::SeqCst) - start;
    let held = LIVE.load(Ordering::SeqCst) - start;
    (out, peak, held)
}

const NAMESPACE: &str = "lab";
const NODES: usize = 3_000;
const EDGES: usize = 6_000;
const CHUNK: usize = 500;

fn node_props(i: usize) -> BTreeMap<String, PropValue> {
    let mut labels = BTreeMap::new();
    labels.insert("app".into(), PropValue::String(format!("app-{}", i % 50)));
    labels.insert("tier".into(), PropValue::String("control-plane".into()));
    let mut p = BTreeMap::new();
    p.insert("name".into(), PropValue::String(format!("pod-{i:06}")));
    p.insert("namespace".into(), PropValue::String("noetl".into()));
    p.insert(
        "image".into(),
        PropValue::String(format!(
            "europe-docker.pkg.dev/noetl/server-rust:v3.{}",
            i % 200
        )),
    );
    p.insert("restarts".into(), PropValue::Int((i % 7) as i64));
    p.insert("labels".into(), PropValue::Map(labels));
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
        source: "rebuild-peak-test".into(),
        execution_id: "x".into(),
        ts_ms: ts,
    }
}

fn fill(store: &Store) {
    let mut ts = 1;
    for start in (0..NODES).step_by(CHUNK) {
        let nodes = (start..(start + CHUNK).min(NODES))
            .map(|i| NodeInput {
                id: format!("n{i:06}"),
                type_name: "Pod".into(),
                props: node_props(i),
                origin: None,
                first_seen: Some(ts),
                last_seen: Some(ts),
            })
            .collect();
        store.upsert(request(ts, nodes, Vec::new())).unwrap();
        ts += 1;
    }
    for start in (0..EDGES).step_by(CHUNK) {
        let edges = (start..(start + CHUNK).min(EDGES))
            .map(|i| EdgeInput {
                // Explicit ids: derived ones would collide (edge i and i + NODES
                // have the same endpoints and type).
                id: Some(format!("e{i:06}")),
                src: format!("n{:06}", i % NODES),
                dst: format!("n{:06}", (i * 7 + 1) % NODES),
                type_name: "TALKS_TO".into(),
                props: edge_props(i),
                origin: None,
                first_seen: Some(ts),
                last_seen: Some(ts),
            })
            .collect();
        store.upsert(request(ts, Vec::new(), edges)).unwrap();
        ts += 1;
    }
}

/// The pre-#43 rebuild: clone the head graph, then build the view from the clone.
fn old_path(store: &Store) -> SessionGraph {
    let materialized = store.graph_at(NAMESPACE, None).unwrap();
    SessionGraph::from_materialized(&materialized).unwrap()
}

/// The #43 rebuild (what `Engine::rebuild_head_view` does): copy the lists out
/// under the store lock, build the view after.
fn new_path(store: &Store) -> SessionGraph {
    let (version, nodes, edges) = store
        .with_head(NAMESPACE, |g| (g.version, g.node_list(), g.edge_list()))
        .unwrap();
    SessionGraph::from_lists(version, nodes, edges).unwrap()
}

#[test]
fn rebuilding_from_the_head_lists_peaks_lower_than_cloning_the_graph_first() {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = std::env::temp_dir().join(format!(
        "ehgraph-api-rebuild-peak-{}-{nanos}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let store = Store::open(StoreConfig::for_tests(dir.clone())).unwrap();
    fill(&store);
    let (head_version, head_nodes, head_edges) = store
        .with_head(NAMESPACE, |g| (g.version, g.nodes.len(), g.edges.len()))
        .unwrap();
    assert_eq!((head_nodes, head_edges), (NODES, EDGES));

    // Warm-up: one-time lazy allocations stay out of the measured windows.
    drop(old_path(&store));
    drop(new_path(&store));

    // What the old path's extra clone costs: one head-graph clone, held.
    let (clone, _, graph_bytes) = measure(|| store.graph_at(NAMESPACE, None).unwrap());
    assert_eq!(clone.version, head_version);
    drop(clone);
    assert!(
        graph_bytes > 1 << 20,
        "the graph should be big enough to measure: {graph_bytes} bytes"
    );

    let (old_view, old_peak, _) = measure(|| old_path(&store));
    let (old_version, old_nodes, old_edges) = (
        old_view.version,
        old_view.node_count(),
        old_view.edge_count(),
    );
    drop(old_view);

    let (new_view, new_peak, _) = measure(|| new_path(&store));
    let (new_version, new_nodes, new_edges) = (
        new_view.version,
        new_view.node_count(),
        new_view.edge_count(),
    );
    drop(new_view);

    // Same view either way, and it is the head.
    assert_eq!(old_version, head_version);
    assert_eq!(
        (new_version, new_nodes, new_edges),
        (old_version, old_nodes, old_edges)
    );
    assert_eq!((new_nodes, new_edges), (NODES, EDGES));

    eprintln!(
        "graph clone {graph_bytes} B, old peak {old_peak} B, new peak {new_peak} B, saved {} B",
        old_peak - new_peak
    );
    // The old path holds the clone for the whole build and then does the same
    // list copies and view build on an identical graph, so it should peak about
    // `graph_bytes` higher. Require half of that: well clear of noise, and the
    // old implementation (which saves nothing) fails it.
    assert!(
        new_peak + graph_bytes / 2 < old_peak,
        "new path should peak at least half a graph clone ({} B) lower: \
         old {old_peak} B, new {new_peak} B",
        graph_bytes / 2
    );

    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}
