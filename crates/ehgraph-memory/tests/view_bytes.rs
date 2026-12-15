//! Calibrates `SessionGraph::resident_bytes` (the head-view and session size
//! estimate) against the real heap, using a counting global allocator
//! (noetl/ehgraph#43; modeled on `ehgraph-store/tests/resident_bytes.rs`).
//!
//! The estimate once counted only the Arrow batches, one copy of each id and the
//! CSR: about 15x under the real heap of a view at bench size M. Each test here
//! builds a view of one graph shape, measures the heap it retains and fails if
//! the estimate is under 0.9x or over 1.25x of it, so a change that moves the
//! real footprint of a view also has to move the estimate.
//!
//! `LIVE` counts requested bytes, which the bounds apply to. Allocator rounding
//! and per-allocation headers add more in a real process: `CHUNKED` models
//! glibc's chunking and puts it 15–35% over requested bytes for these shapes
//! (most for many short strings). The estimate adds a modest
//! `ALLOCATOR_OVERHEAD_PERCENT` (8%) for that, so it sits a little above the
//! requested bytes; each test prints both ratios and checks the estimate is not
//! below 0.7x of the chunked model either.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use ehgraph_core::{ChangeBatch, Edge, Node, PropValue, StoredOp};
use ehgraph_memory::SessionGraph;

struct Counting;

static LIVE: AtomicI64 = AtomicI64::new(0);
/// The same, with each request rounded as glibc malloc would place it (an
/// 8-byte header, 16-byte granularity, 32-byte minimum): a closer model of RSS.
static CHUNKED: AtomicI64 = AtomicI64::new(0);

fn chunk(size: usize) -> i64 {
    (size + 8).next_multiple_of(16).max(32) as i64
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size() as i64, Ordering::Relaxed);
        CHUNKED.fetch_add(chunk(layout.size()), Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }
    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size() as i64, Ordering::Relaxed);
        CHUNKED.fetch_add(chunk(layout.size()), Ordering::Relaxed);
        unsafe { System.alloc_zeroed(layout) }
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size() as i64, Ordering::Relaxed);
        CHUNKED.fetch_sub(chunk(layout.size()), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        LIVE.fetch_add(new_size as i64 - layout.size() as i64, Ordering::Relaxed);
        CHUNKED.fetch_add(chunk(new_size) - chunk(layout.size()), Ordering::Relaxed);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

/// The counter is process-wide, so the measuring tests must not overlap.
static SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn live() -> i64 {
    LIVE.load(Ordering::SeqCst)
}

fn node(id: String, type_name: &str, props: BTreeMap<String, PropValue>) -> Node {
    Node {
        id,
        type_name: type_name.into(),
        props,
        first_seen: 1_700_000_000_000,
        last_seen: 1_700_000_000_000,
        active: true,
        origin: None,
        source: "bench".into(),
        execution_id: "exec-1".into(),
        version_created: 1,
        version_updated: 1,
    }
}

fn edge(
    i: usize,
    src: &str,
    dst: &str,
    type_name: &str,
    props: BTreeMap<String, PropValue>,
) -> Edge {
    Edge {
        id: format!("{src}->{type_name}->{dst}#{i}"),
        src: src.into(),
        dst: dst.into(),
        type_name: type_name.into(),
        props,
        first_seen: 1_700_000_000_000,
        last_seen: 1_700_000_000_000,
        active: true,
        origin: None,
        source: "bench".into(),
        execution_id: "exec-1".into(),
        version_created: 1,
        version_updated: 1,
    }
}

/// Sorted by id (all ids are unique), as `MaterializedGraph::node_list` /
/// `edge_list` return them.
fn sorted(mut nodes: Vec<Node>, mut edges: Vec<Edge>) -> (Vec<Node>, Vec<Edge>) {
    nodes.sort_by(|a, b| a.id.cmp(&b.id));
    edges.sort_by(|a, b| a.id.cmp(&b.id));
    (nodes, edges)
}

/// No properties, short strings.
fn bare() -> (Vec<Node>, Vec<Edge>) {
    const N: usize = 20_000;
    let id = |i: usize| format!("n:{i}");
    let nodes = (0..N).map(|i| node(id(i), "A", BTreeMap::new())).collect();
    let edges = (0..2 * N)
        .map(|i| edge(i, &id(i % N), &id((i * 7 + 1) % N), "R", BTreeMap::new()))
        .collect();
    sorted(nodes, edges)
}

/// The perf bench's shape (`crates/ehgraph/benches/perf.rs`): services, pods and
/// nodes with five string/int/bool properties and two property-less edges each.
fn bench_like() -> (Vec<Node>, Vec<Edge>) {
    const N: usize = 30_000;
    let id = |i: usize| format!("{}:{i:07}", ["service", "pod", "node"][i % 3]);
    let nodes = (0..N)
        .map(|i| {
            let kind = ["Service", "Pod", "Node"][i % 3];
            let mut p = BTreeMap::new();
            p.insert("name".into(), PropValue::String(format!("{kind}-{i}")));
            p.insert("namespace".into(), PropValue::String("noetl".into()));
            p.insert(
                "image".into(),
                PropValue::String(format!(
                    "europe-docker.pkg.dev/noetl/server-rust:v3.{}",
                    i % 200
                )),
            );
            p.insert("replicas".into(), PropValue::Int((i % 5) as i64));
            p.insert("ready".into(), PropValue::Bool(i % 7 != 0));
            node(id(i), kind, p)
        })
        .collect();
    let edges = (0..N)
        .flat_map(|i| {
            [
                edge(
                    2 * i,
                    &id(i),
                    &id((i + 1) % N),
                    "DISPATCHES_TO",
                    BTreeMap::new(),
                ),
                edge(
                    2 * i + 1,
                    &id(i),
                    &id((i * 7 + 3) % N),
                    "RUNS_ON",
                    BTreeMap::new(),
                ),
            ]
        })
        .collect();
    sorted(nodes, edges)
}

/// Many properties per element, long strings, nested maps and lists.
fn property_heavy() -> (Vec<Node>, Vec<Edge>) {
    const N: usize = 8_000;
    let id = |i: usize| format!("resource:{i:08}");
    let nodes = (0..N)
        .map(|i| {
            let mut labels = BTreeMap::new();
            for k in 0..6 {
                labels.insert(
                    format!("label-{k}"),
                    PropValue::String(format!("value-{k}-{}", i % 97)),
                );
            }
            let mut p = BTreeMap::new();
            for k in 0..14 {
                p.insert(
                    format!("attribute_{k:02}"),
                    PropValue::String(format!("{k}:{i}:{}", "x".repeat(20 + k * 3))),
                );
            }
            p.insert("count".into(), PropValue::Int(i as i64));
            p.insert("ratio".into(), PropValue::Float(i as f64 / 3.0));
            p.insert("labels".into(), PropValue::Map(labels));
            p.insert(
                "tags".into(),
                PropValue::List(
                    (0..5)
                        .map(|t| PropValue::String(format!("tag-{t}")))
                        .collect(),
                ),
            );
            let mut n = node(id(i), "Resource", p);
            n.origin = Some("inventory-scan".into());
            n
        })
        .collect();
    let edges = (0..2 * N)
        .map(|i| {
            let mut p = BTreeMap::new();
            p.insert("weight".into(), PropValue::Float(i as f64));
            p.insert(
                "reason".into(),
                PropValue::String(format!("depends-{}", i % 13)),
            );
            p.insert("since".into(), PropValue::Int(i as i64));
            edge(i, &id(i % N), &id((i * 31 + 5) % N), "DEPENDS_ON", p)
        })
        .collect();
    sorted(nodes, edges)
}

/// One hub node with most edges in and out, plus edges to endpoints that are not
/// nodes (the dangling set).
fn hub() -> (Vec<Node>, Vec<Edge>) {
    const N: usize = 10_000;
    const E: usize = 40_000;
    let id = |i: usize| format!("h:{i:06}");
    let nodes = (0..N).map(|i| node(id(i), "H", BTreeMap::new())).collect();
    let edges = (0..E)
        .map(|i| {
            let other = if i % 10 == 0 {
                format!("missing:{i}")
            } else {
                id(1 + i % (N - 1))
            };
            let mut p = BTreeMap::new();
            p.insert("i".into(), PropValue::Int(i as i64));
            if i % 2 == 0 {
                edge(i, &id(0), &other, "OUT", p)
            } else {
                edge(i, &other, &id(0), "IN", p)
            }
        })
        .collect();
    sorted(nodes, edges)
}

/// Estimate over measured (requested) heap of the view `from_lists` builds from copies of
/// `nodes` / `edges` (the copies are part of the view, as when the head view is
/// built from `node_list` / `edge_list`).
fn base_ratio(name: &str, nodes: &[Node], edges: &[Edge]) -> (SessionGraph, f64) {
    let before = live();
    let before_chunked = CHUNKED.load(Ordering::SeqCst);
    let view = SessionGraph::from_lists(1, nodes.to_vec(), edges.to_vec()).unwrap();
    let measured = (live() - before) as f64;
    let chunked = (CHUNKED.load(Ordering::SeqCst) - before_chunked) as f64;
    let ratio = view.resident_bytes as f64 / measured;
    println!(
        "{name}: {} nodes, {} edges: measured {:.2} MiB, estimate {:.2} MiB, ratio {ratio:.3}, \
         {:.0} B/element; with glibc chunking {:.2} MiB, ratio {:.3}",
        nodes.len(),
        edges.len(),
        measured / 1048576.0,
        view.resident_bytes as f64 / 1048576.0,
        measured / (nodes.len() + edges.len()) as f64,
        chunked / 1048576.0,
        view.resident_bytes as f64 / chunked,
    );
    assert!(
        view.resident_bytes as f64 >= 0.7 * chunked,
        "{name}: estimate is under 0.7x of the glibc-chunked heap"
    );
    (view, ratio)
}

fn check(name: &str, ratio: f64) {
    assert!(
        (0.9..=1.25).contains(&ratio),
        "{name}: estimate / measured = {ratio:.3}, outside 0.9..1.25; recalibrate \
         Base::estimate_bytes in ehgraph-memory/src/graph.rs"
    );
}

/// Generates the shape under the lock too (and drops it before releasing it), so
/// no other test allocates while this one measures.
fn base_case(name: &str, shape: fn() -> (Vec<Node>, Vec<Edge>)) {
    let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    let (nodes, edges) = shape();
    let (view, ratio) = base_ratio(name, &nodes, &edges);
    check(name, ratio);
    drop(view);
}

#[test]
fn a_view_without_properties_is_estimated_within_tolerance() {
    base_case("bare", bare);
}

#[test]
fn a_bench_shaped_view_is_estimated_within_tolerance() {
    base_case("bench", bench_like);
}

#[test]
fn a_property_heavy_view_is_estimated_within_tolerance() {
    base_case("property-heavy", property_heavy);
}

#[test]
fn a_hub_view_with_dangling_endpoints_is_estimated_within_tolerance() {
    base_case("hub", hub);
}

fn batch(version: u64, ops: Vec<StoredOp>) -> Arc<ChangeBatch> {
    Arc::new(ChangeBatch {
        namespace: "lab".into(),
        graph_version: version,
        idempotency_key: None,
        body_hash: String::new(),
        source: "t".into(),
        execution_id: "t".into(),
        ts_ms: 1,
        ops,
    })
}

/// A view advanced by a few thousand changes (updates, new nodes and edges,
/// deactivations) holds its base plus the delta; compacting it builds a fresh
/// flat base. Both stay within tolerance, and so does the delta on its own.
#[test]
fn advanced_and_compacted_views_are_estimated_within_tolerance() {
    let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    let (nodes, edges) = bench_like();
    let before = live();
    let (base, base_ratio) = base_ratio("advance-base", &nodes, &edges);
    check("advance-base", base_ratio);
    let base_measured = live() - before;

    let mut batches = Vec::new();
    let mut version = 1;
    for chunk in 0..4 {
        let mut ops = Vec::new();
        for i in 0..400 {
            let mut n = nodes[chunk * 400 + i].clone();
            n.props.insert("replicas".into(), PropValue::Int(99));
            n.version_updated = version + 1;
            ops.push(StoredOp::UpsertNode { node: n });
        }
        for i in 0..200 {
            let mut n = nodes[0].clone();
            n.id = format!("zz-new:{chunk}:{i:05}");
            ops.push(StoredOp::UpsertNode { node: n });
        }
        for i in 0..400 {
            let src = &nodes[(chunk * 400 + i) % nodes.len()].id;
            let dst = &nodes[(chunk * 977 + i * 13) % nodes.len()].id;
            ops.push(StoredOp::UpsertEdge {
                edge: edge(chunk * 400 + i, src, dst, "NEW", BTreeMap::new()),
            });
        }
        for i in 0..100 {
            ops.push(StoredOp::DeactivateEdge {
                id: edges[chunk * 100 + i].id.clone(),
                ts_ms: 2,
            });
        }
        version += 1;
        batches.push(batch(version, ops));
    }

    let before_advance = live();
    let advanced = base
        .advance(&batches, 8192)
        .expect("the delta patches these");
    let delta_measured = (live() - before_advance) as f64;
    assert!(advanced.delta_len() > 4000);
    let delta_estimate = (advanced.resident_bytes - base.resident_bytes) as f64;
    let delta_ratio = delta_estimate / delta_measured;
    println!(
        "delta: {} elements: measured {:.2} MiB, estimate {:.2} MiB, ratio {delta_ratio:.3}",
        advanced.delta_len(),
        delta_measured / 1048576.0,
        delta_estimate / 1048576.0
    );
    let total_ratio = advanced.resident_bytes as f64 / (base_measured as f64 + delta_measured);
    println!("advanced: ratio {total_ratio:.3}");
    check("advanced", total_ratio);
    assert!(
        (0.75..=1.5).contains(&delta_ratio),
        "delta: estimate / measured = {delta_ratio:.3}; recalibrate node_cost / edge_cost"
    );
    drop(base);

    let before_compact = live();
    let compacted = advanced.compacted().unwrap();
    let measured = (live() - before_compact) as f64;
    let ratio = compacted.resident_bytes as f64 / measured;
    println!(
        "compacted: measured {:.2} MiB, estimate {:.2} MiB, ratio {ratio:.3}",
        measured / 1048576.0,
        compacted.resident_bytes as f64 / 1048576.0
    );
    assert_eq!(compacted.delta_len(), 0);
    check("compacted", ratio);
}

/// A function generating one test graph shape.
type Shape = fn() -> (Vec<Node>, Vec<Edge>);

/// Nodes only, with a few short properties: no edges at all.
fn nodes_only() -> (Vec<Node>, Vec<Edge>) {
    const N: usize = 40_000;
    let nodes = (0..N)
        .map(|i| {
            let mut p = BTreeMap::new();
            p.insert("serial".into(), PropValue::String(format!("SN{i:08}")));
            p.insert("rack".into(), PropValue::Int((i % 40) as i64));
            node(format!("asset:{i:07}"), "Asset", p)
        })
        .collect();
    sorted(nodes, Vec::new())
}

/// Many property-less edges per node (ten), short ids.
fn dense_edges() -> (Vec<Node>, Vec<Edge>) {
    const N: usize = 6_000;
    let id = |i: usize| format!("d:{i}");
    let nodes = (0..N).map(|i| node(id(i), "D", BTreeMap::new())).collect();
    let edges = (0..10 * N)
        .map(|i| edge(i, &id(i % N), &id((i * 13 + 7) % N), "L", BTreeMap::new()))
        .collect();
    sorted(nodes, edges)
}

/// Long node ids (about 60 characters, like qualified resource names) and the
/// edge ids the store generates when a write omits one
/// (`ehgraph_core::default_edge_id`: `edge:{src}:{type}:{dst}:`, so longer than
/// both endpoints together), two property-less edges per node. The store's
/// estimate counts each edge id more often than a view holds it, so this is the
/// shape the prediction overshoots most if it does not correct for that.
fn long_ids() -> (Vec<Node>, Vec<Edge>) {
    const N: usize = 10_000;
    let id = |i: usize| format!("cluster-europe-west1/namespace-production/deployment/svc-{i:06}");
    let nodes = (0..N)
        .map(|i| node(id(i), "Workload", BTreeMap::new()))
        .collect();
    let edges = (0..2 * N)
        .map(|i| {
            let (src, dst) = (id(i % N), id((i * 7 + 1 + i / N) % N));
            let mut e = edge(i, &src, &dst, "CALLS", BTreeMap::new());
            e.id = ehgraph_core::default_edge_id(&src, "CALLS", &dst, None);
            e
        })
        .collect();
    sorted(nodes, edges)
}

/// `SessionGraph::estimate_from_store` predicts a view's `resident_bytes` from
/// what the store keeps per namespace (its estimate of the graph, the sum of
/// `Node::approx_bytes` + `Edge::approx_bytes` as `ehgraph-store`'s
/// `graph_resident_bytes` computes it, the total edge-id length, and the element
/// counts), so the head-view
/// cache can skip building a view that cannot fit. The prediction must be low
/// for every shape, never over the built view (a view that fits is never
/// skipped), and not far under it (0.7x–1.0x; property-heavy graphs sit lowest,
/// as their property JSON in the Arrow batches is not predicted), so the gate still catches
/// views well over the budget.
#[test]
fn the_view_predicted_from_store_bytes_is_slightly_low_for_every_shape() {
    let _serial = SERIAL.lock().unwrap_or_else(|p| p.into_inner());
    let shapes: [(&str, Shape); 7] = [
        ("bare", bare),
        ("bench", bench_like),
        ("property-heavy", property_heavy),
        ("hub", hub),
        ("nodes-only", nodes_only),
        ("dense-edges", dense_edges),
        ("long-ids", long_ids),
    ];
    let mut failures = Vec::new();
    for (name, shape) in shapes {
        let (nodes, edges) = shape();
        let (n, e) = (nodes.len() as u64, edges.len() as u64);
        let graph_bytes = nodes.iter().map(Node::approx_bytes).sum::<u64>()
            + edges.iter().map(Edge::approx_bytes).sum::<u64>();
        let edge_id_bytes = edges.iter().map(|e| e.id.len() as u64).sum::<u64>();
        let view = SessionGraph::from_lists(1, nodes, edges).unwrap();
        let predicted = SessionGraph::estimate_from_store(graph_bytes, n, e, edge_id_bytes);
        let ratio = predicted as f64 / view.resident_bytes as f64;
        println!(
            "{name}: store {:.2} MiB, view {:.2} MiB (view/store {:.3}), predicted {:.2} MiB, \
             predicted/view {ratio:.3}",
            graph_bytes as f64 / 1048576.0,
            view.resident_bytes as f64 / 1048576.0,
            view.resident_bytes as f64 / graph_bytes as f64,
            predicted as f64 / 1048576.0,
        );
        if !(0.7..=1.0).contains(&ratio) {
            failures.push(format!("{name}: {ratio:.3}"));
        }
    }
    assert!(
        failures.is_empty(),
        "predicted / view outside 0.7..1.0 ({}); recalibrate STORE_PREDICTION_PERCENT \
         or SessionGraph::estimate_from_store in ehgraph-memory/src/graph.rs",
        failures.join(", ")
    );
    assert_eq!(SessionGraph::estimate_from_store(0, 0, 0, 0), 0);
    // Absurd inputs saturate instead of overflowing.
    let _ = SessionGraph::estimate_from_store(u64::MAX, u64::MAX, u64::MAX, 0);
    let _ = SessionGraph::estimate_from_store(u64::MAX, u64::MAX, u64::MAX, u64::MAX);
}
