//! Commit-time conflict check cost on a large head with a one-element delta:
//! the full scan (`Footprint::conflict`, the old behaviour) against the indexed
//! check (`Footprint::conflict_with` given the recent commits).
//!
//! Ignored by default; run with
//! `cargo test --release -p ehgraph-cypher --test conflict_bench -- --ignored --nocapture`.

use std::cell::RefCell;
use std::collections::{BTreeMap, HashSet};
use std::time::{Duration, Instant};

use ehgraph_core::{ChangeBatch, EdgeInput, EhError, Expect, NodeInput, PropValue, WriteRequest};
use ehgraph_cypher::{ConflictPath, Footprint};
use ehgraph_memory::SessionGraph;
use ehgraph_store::{MaterializedGraph, Store, StoreConfig, TxRequest};

const NODES: usize = 10_000;
const EDGES: usize = 100_000;
const ITERATIONS: usize = 300;
const CHUNK: usize = 5_000;

fn node(i: usize) -> NodeInput {
    NodeInput {
        id: format!("n{i}"),
        type_name: ["Host", "Port", "Service"][i % 3].into(),
        props: BTreeMap::from([("i".to_string(), PropValue::Int(i as i64))]),
        origin: None,
        first_seen: None,
        last_seen: None,
    }
}

fn write(store: &Store, nodes: Vec<NodeInput>, edges: Vec<EdgeInput>, run: &str) {
    store
        .upsert(WriteRequest {
            namespace: "lab".into(),
            nodes,
            edges,
            idempotency_key: None,
            source: "bench".into(),
            execution_id: run.into(),
            ts_ms: 1,
        })
        .unwrap();
}

fn percentiles(mut samples: Vec<Duration>) -> (f64, f64, f64) {
    samples.sort();
    let at = |q: f64| {
        let i = ((samples.len() as f64 * q).ceil() as usize).clamp(1, samples.len()) - 1;
        samples[i].as_secs_f64() * 1e6
    };
    (at(0.50), at(0.95), at(0.99))
}

#[test]
#[ignore = "benchmark; run with --release -- --ignored --nocapture"]
fn bench_conflict_check_full_scan_vs_indexed() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(StoreConfig::for_tests(dir.path().join("data"))).unwrap();
    let built = Instant::now();
    for (c, start) in (0..NODES).step_by(CHUNK).enumerate() {
        let nodes = (start..(start + CHUNK).min(NODES)).map(node).collect();
        write(&store, nodes, vec![], &format!("nodes-{c}"));
    }
    // Deterministic pseudo-random edges (LCG), unique ids.
    let mut x: u64 = 0x2545_F491_4F6C_DD1D;
    let mut next = || {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (x >> 33) as usize
    };
    let mut edges = Vec::with_capacity(CHUNK);
    for i in 0..EDGES {
        edges.push(EdgeInput {
            id: Some(format!("e{i}")),
            src: format!("n{}", next() % NODES),
            dst: format!("n{}", next() % NODES),
            type_name: "LINK".into(),
            props: BTreeMap::new(),
            origin: None,
            first_seen: None,
            last_seen: None,
        });
        if edges.len() == CHUNK {
            write(
                &store,
                vec![],
                std::mem::take(&mut edges),
                &format!("edges-{i}"),
            );
        }
    }
    if !edges.is_empty() {
        write(&store, vec![], edges, "edges-rest");
    }
    // Keep commits from here on (what a cached head view does), then take the
    // transaction's snapshot.
    store.track_recent_commits("lab", true).unwrap();
    let base = store.graph_at("lab", None).unwrap();
    let since = base.version;
    let snapshot = SessionGraph::from_materialized(&base).unwrap();
    drop(base);
    // One small unrelated commit: head moves past the snapshot.
    write(
        &store,
        vec![NodeInput {
            props: BTreeMap::from([("i".to_string(), PropValue::Int(-1))]),
            ..node(NODES - 1)
        }],
        vec![],
        "unrelated",
    );
    eprintln!(
        "built {NODES} nodes / {EDGES} edges in {:?}; snapshot {since}, head {}",
        built.elapsed(),
        store.head("lab").unwrap()
    );

    // A small footprint: a point read of one node plus its adjacency.
    let fp = Footprint {
        nodes: HashSet::from(["n7".to_string()]),
        out_of: HashSet::from(["n7".to_string()]),
        in_of: HashSet::from(["n7".to_string()]),
        ..Default::default()
    };
    // Time both inside the real commit path (under the store lock, with the
    // borrowed history), then abort the write.
    type Timings = (Vec<Duration>, Vec<Duration>);
    let timings: RefCell<Option<Timings>> = RefCell::new(None);
    let request = TxRequest {
        namespace: "lab".into(),
        nodes: vec![node(3)],
        edges: vec![],
        deactivate: vec![],
        expect: Expect::default(),
        idempotency_key: None,
        source: "bench".into(),
        execution_id: "bench".into(),
        ts_ms: 2,
    };
    let validate = |head: &MaterializedGraph, history: Option<&[&ChangeBatch]>| {
        assert_eq!(head.version, since + 1);
        let history = history.expect("history kept since the snapshot");
        assert_eq!(history.len(), 1);
        let full_answer = fp.conflict(since, &snapshot, head);
        assert_eq!(
            fp.conflict_checked(since, &snapshot, head, Some(history)),
            (full_answer.clone(), ConflictPath::Indexed)
        );
        assert_eq!(full_answer, None);
        let mut full = Vec::with_capacity(ITERATIONS);
        let mut indexed = Vec::with_capacity(ITERATIONS);
        for _ in 0..ITERATIONS {
            let t = Instant::now();
            std::hint::black_box(fp.conflict(since, &snapshot, head));
            full.push(t.elapsed());
            let t = Instant::now();
            std::hint::black_box(fp.conflict_with(since, &snapshot, head, Some(history)));
            indexed.push(t.elapsed());
        }
        *timings.borrow_mut() = Some((full, indexed));
        Err(EhError::invalid("benchmark: abort"))
    };
    let err = store
        .transact_with_history(request, since, &validate)
        .unwrap_err();
    assert_eq!(err.message, "benchmark: abort");
    let (full, indexed) = timings.into_inner().unwrap();
    let (f50, f95, f99) = percentiles(full);
    let (i50, i95, i99) = percentiles(indexed);
    println!(
        "BENCH conflict_full_scan nodes={NODES} edges={EDGES} iters={ITERATIONS} p50_us={f50:.1} p95_us={f95:.1} p99_us={f99:.1}"
    );
    println!(
        "BENCH conflict_indexed nodes={NODES} edges={EDGES} iters={ITERATIONS} p50_us={i50:.1} p95_us={i95:.1} p99_us={i99:.1}"
    );
    println!("BENCH speedup_p50 {:.1}x", f50 / i50.max(1e-3));
}
