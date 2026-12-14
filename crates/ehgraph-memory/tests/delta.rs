//! Head views advanced by committed batches (noetl/ehgraph#36): every read of an
//! advanced view must equal the same read of a fresh rebuild at that version,
//! including order, and an advance must never change the view it started from.

use std::collections::BTreeMap;
use std::sync::Arc;

use ehgraph_core::{ActiveFilter, Edge, EdgeInput, Node, NodeInput, PropPredicate, PropValue};
use ehgraph_core::{ChangeBatch, StoredOp, WriteRequest};
use ehgraph_memory::{Direction, NeighborQuery, NodeQuery, PathQuery, SessionGraph, SubgraphQuery};
use ehgraph_store::{DeactivateRequest, MaterializedGraph, Store, StoreConfig, TxRequest};

const NS: &str = "lab";

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
    fn chance(&mut self, pct: u64) -> bool {
        self.next() % 100 < pct
    }
    fn pick<'a, T>(&mut self, items: &'a [T]) -> Option<&'a T> {
        if items.is_empty() {
            None
        } else {
            Some(&items[self.below(items.len())])
        }
    }
}

fn open(dir: &tempfile::TempDir) -> Store {
    Store::open(StoreConfig::for_tests(dir.path().join("data"))).unwrap()
}

fn rebuild(store: &Store) -> SessionGraph {
    SessionGraph::from_materialized(&store.graph_at(NS, None).unwrap()).unwrap()
}

fn node_input(rng: &mut Rng, id: &str) -> NodeInput {
    let mut props = BTreeMap::new();
    if rng.chance(70) {
        props.insert("v".to_string(), PropValue::Int(rng.below(4) as i64));
    }
    if rng.chance(30) {
        props.insert("w".to_string(), PropValue::Bool(rng.chance(50)));
    }
    NodeInput {
        id: id.to_string(),
        type_name: ["A", "B", "C"][rng.below(3)].to_string(),
        props,
        origin: None,
        first_seen: None,
        last_seen: None,
    }
}

fn edge_input(rng: &mut Rng, id: Option<String>, src: &str, dst: &str) -> EdgeInput {
    let mut props = BTreeMap::new();
    if rng.chance(50) {
        props.insert("w".to_string(), PropValue::Int(rng.below(3) as i64));
    }
    EdgeInput {
        id,
        src: src.to_string(),
        dst: dst.to_string(),
        type_name: ["R", "S"][rng.below(2)].to_string(),
        props,
        origin: None,
        first_seen: None,
        last_seen: None,
    }
}

fn write(nodes: Vec<NodeInput>, edges: Vec<EdgeInput>, ts: i64) -> WriteRequest {
    WriteRequest {
        namespace: NS.into(),
        nodes,
        edges,
        idempotency_key: None,
        source: "fuzz".into(),
        execution_id: format!("x{ts}"),
        ts_ms: ts,
    }
}

fn tx(nodes: Vec<NodeInput>, edges: Vec<EdgeInput>, deactivate: Vec<String>, ts: i64) -> TxRequest {
    TxRequest {
        namespace: NS.into(),
        nodes,
        edges,
        deactivate,
        expect: Default::default(),
        idempotency_key: None,
        source: "fuzz".into(),
        execution_id: format!("x{ts}"),
        ts_ms: ts,
    }
}

fn active_nodes(g: &MaterializedGraph) -> Vec<String> {
    g.nodes
        .values()
        .filter(|n| n.active)
        .map(|n| n.id.clone())
        .collect()
}

/// One random commit (some attempts are rejected by the store, e.g. an edge to an
/// inactive node; those write nothing and are simply skipped).
fn random_commit(store: &Store, rng: &mut Rng, ts: i64, allow_reactivation: bool) {
    let head = store.graph_at(NS, None).unwrap();
    let active = active_nodes(&head);
    let pool: Vec<String> = (0..24).map(|i| format!("n{i:02}")).collect();
    let node_id = |rng: &mut Rng| -> String {
        loop {
            let id = rng.pick(&pool).unwrap().clone();
            let inactive = head.nodes.get(&id).is_some_and(|n| !n.active);
            if !inactive || allow_reactivation || rng.chance(5) {
                return id;
            }
        }
    };
    let _ = match rng.below(10) {
        // Create or replace nodes (props set, replaced, removed; label changes).
        0 | 1 => {
            let n = 1 + rng.below(3);
            let nodes = (0..n).map(|_| node_id(rng)).collect::<Vec<_>>();
            let mut seen = std::collections::BTreeSet::new();
            let nodes = nodes
                .into_iter()
                .filter(|id| seen.insert(id.clone()))
                .map(|id| node_input(rng, &id))
                .collect();
            store.upsert(write(nodes, vec![], ts)).map(|_| ())
        }
        // Explicit-id edge: create, change, reactivate, or move its endpoints.
        2..=4 => {
            let (Some(src), Some(dst)) = (rng.pick(&active).cloned(), rng.pick(&active).cloned())
            else {
                return;
            };
            let id = format!("e{:02}", rng.below(20));
            let e = edge_input(rng, Some(id), &src, &dst);
            store.upsert(write(vec![], vec![e], ts)).map(|_| ())
        }
        // Default-id edge.
        5 => {
            let (Some(src), Some(dst)) = (rng.pick(&active).cloned(), rng.pick(&active).cloned())
            else {
                return;
            };
            let e = edge_input(rng, None, &src, &dst);
            store.upsert(write(vec![], vec![e], ts)).map(|_| ())
        }
        // Deactivate one element.
        6 => {
            let ids: Vec<String> = head
                .nodes
                .values()
                .map(|n| n.id.clone())
                .chain(head.edges.values().map(|e| e.id.clone()))
                .collect();
            let Some(id) = rng.pick(&ids).cloned() else {
                return;
            };
            store
                .deactivate(DeactivateRequest {
                    namespace: NS.into(),
                    ids: vec![id],
                    origin: None,
                    source: None,
                    not_seen_since_ms: None,
                    idempotency_key: None,
                    execution_id: format!("x{ts}"),
                    ts_ms: ts,
                })
                .map(|_| ())
        }
        // DETACH DELETE: a node and its active incident edges, one version.
        7 => {
            let Some(id) = rng.pick(&active).cloned() else {
                return;
            };
            let mut ids: Vec<String> = head
                .edges
                .values()
                .filter(|e| e.active && (e.src == id || e.dst == id))
                .map(|e| e.id.clone())
                .collect();
            ids.push(id);
            store
                .transact(tx(vec![], vec![], ids, ts), &|_| Ok(()))
                .map(|_| ())
        }
        // A mixed batch: nodes, edges and a deactivation in one version.
        _ => {
            let a = node_id(rng);
            let b = node_id(rng);
            let mut nodes = vec![node_input(rng, &a)];
            if a != b {
                nodes.push(node_input(rng, &b));
            }
            let edge_id = format!("e{:02}", rng.below(20));
            let edges = vec![edge_input(rng, Some(edge_id), &a, &b)];
            let others: Vec<String> = head
                .edges
                .values()
                .filter(|e| e.active && e.src != a && e.dst != a && e.src != b && e.dst != b)
                .map(|e| e.id.clone())
                .filter(|id| !id.starts_with('e') || id.len() > 3)
                .collect();
            let deactivate = rng.pick(&others).cloned().into_iter().collect();
            store
                .transact(tx(nodes, edges, deactivate, ts), &|_| Ok(()))
                .map(|_| ())
        }
    };
}

fn cloned_nodes(g: &SessionGraph) -> Vec<Node> {
    g.nodes().cloned().collect()
}

/// Every public read of `a` equals the same read of `b`.
fn assert_same(a: &SessionGraph, b: &SessionGraph, ctx: &str) {
    assert_eq!(a.version, b.version, "{ctx}: version");
    assert_eq!(a.node_count(), b.node_count(), "{ctx}: node count");
    assert_eq!(a.edge_count(), b.edge_count(), "{ctx}: edge count");
    assert_eq!(cloned_nodes(a), cloned_nodes(b), "{ctx}: node scan");
    let a_edges: Vec<Edge> = a.edges().cloned().collect();
    let b_edges: Vec<Edge> = b.edges().cloned().collect();
    assert_eq!(a_edges, b_edges, "{ctx}: edge scan");
    let (a_nodes_batch, a_edges_batch) = a.arrow_batches().expect("arrow batches");
    let (b_nodes_batch, b_edges_batch) = b.arrow_batches().expect("arrow batches");
    assert!(a_nodes_batch == b_nodes_batch, "{ctx}: node Arrow batch");
    assert!(a_edges_batch == b_edges_batch, "{ctx}: edge Arrow batch");
    let mut node_ids: Vec<String> = b.nodes().map(|n| n.id.clone()).collect();
    node_ids.push("missing".into());
    for e in &b_edges {
        assert_eq!(a.edge(&e.id), Some(e), "{ctx}: edge {}", e.id);
    }
    assert_eq!(a.edge("missing"), None);
    for id in &node_ids {
        assert_eq!(a.node(id), b.node(id), "{ctx}: node {id}");
        assert_eq!(a.out_edges(id), b.out_edges(id), "{ctx}: out_edges({id})");
        assert_eq!(a.in_edges(id), b.in_edges(id), "{ctx}: in_edges({id})");
        for direction in [Direction::Out, Direction::In, Direction::Both] {
            for active_only in [true, false] {
                for edge_type in [None, Some("R".to_string())] {
                    let q = NeighborQuery {
                        node_id: id.clone(),
                        edge_type,
                        direction,
                        limit: 1000,
                        cursor: None,
                        active_only,
                    };
                    match (a.neighbors(&q), b.neighbors(&q)) {
                        (Ok(x), Ok(y)) => {
                            assert_eq!(x.items, y.items, "{ctx}: neighbors({id})");
                            assert_eq!(x.truncated, y.truncated);
                        }
                        (Err(x), Err(y)) => assert_eq!(x.message, y.message),
                        (x, y) => {
                            panic!("{ctx}: neighbors({id}) {:?} vs {:?}", x.is_ok(), y.is_ok())
                        }
                    }
                }
            }
        }
        for (k, max_nodes) in [(1, 100), (3, 100), (4, 3)] {
            let q = SubgraphQuery {
                seeds: vec![id.clone()],
                k,
                edge_types: None,
                max_nodes,
            };
            match (a.subgraph(&q), b.subgraph(&q)) {
                (Ok(x), Ok(y)) => {
                    assert_eq!(x.nodes, y.nodes, "{ctx}: subgraph({id}) nodes");
                    assert_eq!(x.edges, y.edges, "{ctx}: subgraph({id}) edges");
                    assert_eq!(x.truncated, y.truncated);
                }
                (Err(x), Err(y)) => assert_eq!(x.message, y.message),
                (x, y) => panic!("{ctx}: subgraph({id}) {:?} vs {:?}", x.is_ok(), y.is_ok()),
            }
        }
    }
    let seeds: Vec<String> = b
        .nodes()
        .filter(|n| n.active)
        .take(3)
        .map(|n| n.id.clone())
        .collect();
    if !seeds.is_empty() {
        let q = SubgraphQuery {
            seeds,
            k: 2,
            edge_types: Some(vec!["S".into()]),
            max_nodes: 100,
        };
        let (x, y) = (a.subgraph(&q).unwrap(), b.subgraph(&q).unwrap());
        assert_eq!(
            (x.nodes, x.edges),
            (y.nodes, y.edges),
            "{ctx}: multi-seed subgraph"
        );
    }
    for src in node_ids.iter().step_by(3) {
        for dst in node_ids.iter().step_by(2) {
            for (edge_types, max_hops) in [(None, 16), (Some(vec!["R".to_string()]), 2)] {
                let q = PathQuery {
                    src: src.clone(),
                    dst: dst.clone(),
                    edge_types,
                    max_hops,
                };
                match (a.path(&q), b.path(&q)) {
                    (Ok(x), Ok(y)) => {
                        assert_eq!(
                            (x.found, x.nodes, x.edges),
                            (y.found, y.nodes, y.edges),
                            "{ctx}: path {src}->{dst}"
                        )
                    }
                    (Err(x), Err(y)) => assert_eq!(x.message, y.message),
                    (x, y) => panic!(
                        "{ctx}: path {src}->{dst} {:?} vs {:?}",
                        x.is_ok(),
                        y.is_ok()
                    ),
                }
            }
        }
    }
    for type_name in [None, Some("A".to_string()), Some("B".to_string())] {
        for active in [
            ActiveFilter::Active,
            ActiveFilter::Inactive,
            ActiveFilter::Any,
        ] {
            for (props, limit, cursor) in [
                (BTreeMap::new(), 1000, None),
                (
                    BTreeMap::from([("v".to_string(), PropPredicate::Eq(PropValue::Int(1)))]),
                    1000,
                    None,
                ),
                (BTreeMap::new(), 3, Some("n05".to_string())),
            ] {
                let q = NodeQuery {
                    type_name: type_name.clone(),
                    origin: None,
                    props,
                    active,
                    limit,
                    cursor,
                };
                let (x, y) = (a.query(&q), b.query(&q));
                assert_eq!(x.items, y.items, "{ctx}: query");
                assert_eq!((x.truncated, x.next_cursor), (y.truncated, y.next_cursor));
            }
        }
    }
}

#[test]
fn advanced_views_equal_fresh_rebuilds() {
    for seed in [0x9E37_79B9_7F4A_7C15u64, 7, 4242, 0xDEAD_BEEF] {
        let dir = tempfile::tempdir().unwrap();
        let store = open(&dir);
        let mut rng = Rng(seed);
        // Seed the namespace.
        let nodes = (0..12)
            .map(|i| node_input(&mut rng, &format!("n{i:02}")))
            .collect();
        store.upsert(write(nodes, vec![], 1)).unwrap();
        store.track_recent_commits(NS, true).unwrap();
        let mut view = rebuild(&store);
        let (mut advances, mut rebuilds) = (0, 0);
        for step in 0..400i64 {
            let allow_reactivation = rng.0 % 7 == 0;
            random_commit(&store, &mut rng, 1000 + step, allow_reactivation);
            if rng.chance(40) {
                continue; // let several commits pile up before the next read
            }
            let (head, batches) = store
                .changes_since(NS, view.version)
                .unwrap()
                .expect("ring covers the gap");
            let before = cloned_nodes(&view);
            let before_version = view.version;
            let fresh = rebuild(&store);
            assert_eq!(fresh.version, head);
            match view.advance(&batches, usize::MAX) {
                Some(next) => {
                    advances += 1;
                    assert_same(&next, &fresh, &format!("seed {seed} step {step}"));
                    // The view it started from is untouched.
                    assert_eq!(view.version, before_version);
                    assert_eq!(cloned_nodes(&view), before);
                    // Rebase now and then, so later bases hold edges and inactive
                    // nodes (reactivation, moves of base edges, base CSR filtering).
                    view = if rng.chance(10) { fresh } else { next };
                }
                None => {
                    rebuilds += 1;
                    view = fresh;
                }
            }
        }
        assert!(
            advances > 100,
            "seed {seed}: only {advances} advances ({rebuilds} rebuilds)"
        );
        assert!(view.delta_len() > 0 || rebuilds > 0);
    }
}

/// Background compaction (`SessionGraph::compacted`) rebuilds a view from itself:
/// every read equals a fresh rebuild from the store at the same version, the delta
/// is empty, and the compacted view keeps advancing like any rebuilt base.
#[test]
fn compacted_views_equal_fresh_rebuilds() {
    for seed in [0x9E37_79B9_7F4A_7C15u64, 11, 4243] {
        let dir = tempfile::tempdir().unwrap();
        let store = open(&dir);
        let mut rng = Rng(seed);
        let nodes = (0..12)
            .map(|i| node_input(&mut rng, &format!("n{i:02}")))
            .collect();
        store.upsert(write(nodes, vec![], 1)).unwrap();
        store.track_recent_commits(NS, true).unwrap();
        let mut view = rebuild(&store);
        let mut compactions = 0;
        for step in 0..250i64 {
            random_commit(&store, &mut rng, 1000 + step, false);
            let (_, batches) = store
                .changes_since(NS, view.version)
                .unwrap()
                .expect("ring covers the gap");
            let fresh = rebuild(&store);
            view = match view.advance(&batches, usize::MAX) {
                Some(next) => next,
                None => fresh.clone(),
            };
            if view.delta_len() > 0 && (rng.chance(25) || step % 50 == 49) {
                let compacted = view.compacted().unwrap();
                assert_eq!(compacted.delta_len(), 0, "seed {seed} step {step}");
                assert_eq!(compacted.base_version(), view.version);
                assert_eq!(compacted.resident_bytes, fresh.resident_bytes);
                assert_same(
                    &compacted,
                    &fresh,
                    &format!("compacted seed {seed} step {step}"),
                );
                // Also against the uncompacted view it came from.
                assert_same(&compacted, &view, &format!("delta seed {seed} step {step}"));
                compactions += 1;
                view = compacted;
            }
        }
        assert!(compactions > 10, "seed {seed}: {compactions} compactions");
    }
}

/// The head-view rebuild path (noetl/ehgraph#43): lists copied out of the live
/// graph through `Store::with_head`, then `SessionGraph::from_lists`, equals
/// `SessionGraph::from_materialized` of a cloned head graph in every read.
#[test]
fn views_from_head_lists_equal_from_materialized() {
    for seed in [0x9E37_79B9_7F4A_7C15u64, 5, 4244] {
        let dir = tempfile::tempdir().unwrap();
        let store = open(&dir);
        let mut rng = Rng(seed);
        let nodes = (0..12)
            .map(|i| node_input(&mut rng, &format!("n{i:02}")))
            .collect();
        store.upsert(write(nodes, vec![], 1)).unwrap();
        for step in 0..120i64 {
            random_commit(&store, &mut rng, 1000 + step, step % 5 == 0);
        }
        let (version, nodes, edges) = store
            .with_head(NS, |g| (g.version, g.node_list(), g.edge_list()))
            .unwrap();
        let from_lists = SessionGraph::from_lists(version, nodes, edges).unwrap();
        let old = rebuild(&store);
        assert_eq!(from_lists.version, store.head(NS).unwrap(), "seed {seed}");
        assert!(old.edge_count() > 0, "seed {seed}: no edges to compare");
        assert_eq!(from_lists.resident_bytes, old.resident_bytes, "seed {seed}");
        assert_eq!(from_lists.delta_len(), 0);
        assert_eq!(from_lists.base_version(), version);
        assert_same(&from_lists, &old, &format!("from_lists seed {seed}"));
    }
    // Lists that are not sorted by unique id are rejected, not built wrong.
    let graph = rebuild_lists_fixture();
    let mut nodes = graph.node_list();
    nodes.reverse();
    assert!(SessionGraph::from_lists(graph.version, nodes, graph.edge_list()).is_err());
    let mut edges = graph.edge_list();
    edges.push(edges[0].clone());
    assert!(SessionGraph::from_lists(graph.version, graph.node_list(), edges).is_err());
}

/// A stale background compaction gives up mid-build (noetl/ehgraph#43):
/// `compacted_unless` checks its cancel closure periodically inside the node and
/// edge copies and every per-element loop of the base build (Arrow batches, id
/// indexes, adjacency, CSRs), not only between phases, and once after the build;
/// it returns `None` from whichever check first sees `true`.
#[test]
fn compacted_unless_gives_up_when_cancelled_mid_build() {
    use std::cell::Cell;
    let node = |i: usize| Node {
        id: format!("n{i:05}"),
        type_name: "T".into(),
        props: BTreeMap::new(),
        first_seen: 1,
        last_seen: 1,
        active: true,
        origin: None,
        source: "t".into(),
        execution_id: "x".into(),
        version_created: 1,
        version_updated: 1,
    };
    // A ring of `n` nodes and `n` edges at version 1, advanced by one new node at
    // version 2: a delta, so compaction really rebuilds (an empty delta is a
    // cheap clone).
    let ring = |n: usize| {
        let nodes: Vec<Node> = (0..n).map(node).collect();
        let edges: Vec<Edge> = (0..n)
            .map(|i| Edge {
                id: format!("e{i:05}"),
                src: format!("n{i:05}"),
                dst: format!("n{:05}", (i + 1) % n),
                type_name: "R".into(),
                props: BTreeMap::new(),
                first_seen: 1,
                last_seen: 1,
                active: true,
                origin: None,
                source: "t".into(),
                execution_id: "x".into(),
                version_created: 1,
                version_updated: 1,
            })
            .collect();
        let base = SessionGraph::from_lists(1, nodes, edges).unwrap();
        let mut extra = node(n);
        extra.version_created = 2;
        extra.version_updated = 2;
        let view = base
            .advance(
                &[batch(2, vec![StoredOp::UpsertNode { node: extra }])],
                usize::MAX,
            )
            .unwrap();
        assert!(view.delta_len() > 0);
        view
    };

    // Never cancelled: builds a flat view (empty delta, same counts) and returns
    // it with how many checks it made.
    let build_counting = |view: &SessionGraph, n: usize| -> (SessionGraph, usize) {
        let calls = Cell::new(0usize);
        let built = view
            .compacted_unless(&|| {
                calls.set(calls.get() + 1);
                false
            })
            .unwrap()
            .expect("not cancelled");
        assert_eq!(built.version, view.version, "ring of {n}: version");
        assert_eq!(built.delta_len(), 0, "ring of {n}: delta");
        assert_eq!(built.node_count(), n + 1, "ring of {n}: node count");
        assert_eq!(built.edge_count(), n, "ring of {n}: edge count");
        (built, calls.get())
    };
    // Cancelled at check `cancel_at`: gives up, never a partial view, and stops
    // at the first `true`.
    let cancel_at_check = |view: &SessionGraph, n: usize, cancel_at: usize, total: usize| {
        let calls = Cell::new(0usize);
        let got = view
            .compacted_unless(&|| {
                calls.set(calls.get() + 1);
                calls.get() >= cancel_at
            })
            .unwrap();
        assert!(
            got.is_none(),
            "ring of {n}: cancel at check {cancel_at} of {total}"
        );
        assert_eq!(
            calls.get(),
            cancel_at,
            "ring of {n}: stops at the first `true`"
        );
    };

    // Small: far below CANCEL_CHECK_EVERY (4096), so no periodic check inside a
    // loop fires; the build still passes every fixed check point: one before
    // each copy and one after the edge copy (3), the base build's six phase
    // checks, and one after the build (so a compaction gone stale during the
    // last step, the incoming CSR, is not returned). Built view equals the
    // source and a fresh build on every read, and cancelling at each of those
    // checks in turn, the post-build one (`total`) included, gives up.
    const SMALL: usize = 48;
    let view = ring(SMALL);
    let (built, total) = build_counting(&view, SMALL);
    assert!(total > 3 + 6, "only {total} checks: base build not checked");
    assert!(
        total < SMALL,
        "{total} checks on a ring of {SMALL}: per element?"
    );
    assert_same(&built, &view, &format!("compacted ring of {SMALL}"));
    let fresh = SessionGraph::from_lists(
        view.version,
        view.nodes().cloned().collect(),
        view.edges().cloned().collect(),
    )
    .unwrap();
    assert_same(&built, &fresh, &format!("fresh ring of {SMALL}"));
    for cancel_at in 1..=total {
        cancel_at_check(&view, SMALL, cancel_at, total);
    }

    // Large: 10k nodes and edges, so every copy and per-element build loop runs
    // past CANCEL_CHECK_EVERY. At least: the 10 fixed checks above, and two
    // periodic checks inside each copy (2 x 2), each Arrow batch build (2 x 2),
    // each id index (2 x 2), the adjacency loop (2) and each CSR (2 x 2): 28.
    // The checks are periodic, not per element. Only cheap checks here (the full
    // read comparison is the small ring's job): the scans match the source, and
    // cancelling at the first check, one inside the node copy (check 2: the
    // first periodic one, after the pre-copy check), one inside the incoming CSR
    // (`total - 1`: its last periodic check, just before the post-build check)
    // and the last (post-build) gives up.
    const N: usize = 10_000;
    let view = ring(N);
    let (built, total) = build_counting(&view, N);
    assert!(
        total >= 10 + 2 * 2 + 2 * 2 + 2 * 2 + 2 + 2 * 2,
        "only {total} cancellation checks"
    );
    assert!(
        total < N / 100,
        "{total} checks: too many for the closure's lock"
    );
    assert_eq!(
        cloned_nodes(&built),
        cloned_nodes(&view),
        "ring of {N}: node scan"
    );
    assert!(built.edges().eq(view.edges()), "ring of {N}: edge scan");
    for cancel_at in [1, 2, total / 2, total - 1, total] {
        cancel_at_check(&view, N, cancel_at, total);
    }
}

/// A small graph with at least two nodes and one edge.
fn rebuild_lists_fixture() -> MaterializedGraph {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut rng = Rng(3);
    let nodes = vec![node_input(&mut rng, "a"), node_input(&mut rng, "b")];
    store.upsert(write(nodes, vec![], 1)).unwrap();
    let edges = vec![edge_input(&mut rng, Some("e1".into()), "a", "b")];
    store.upsert(write(vec![], edges, 2)).unwrap();
    store.graph_at(NS, None).unwrap()
}

fn batch(version: u64, ops: Vec<StoredOp>) -> Arc<ChangeBatch> {
    Arc::new(ChangeBatch {
        namespace: NS.into(),
        graph_version: version,
        idempotency_key: None,
        body_hash: String::new(),
        source: "t".into(),
        execution_id: "t".into(),
        ts_ms: 1,
        ops,
    })
}

fn base_graph() -> SessionGraph {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let mut rng = Rng(3);
    let nodes = (0..4)
        .map(|i| node_input(&mut rng, &format!("n{i:02}")))
        .collect();
    store.upsert(write(nodes, vec![], 1)).unwrap();
    rebuild(&store)
}

#[test]
fn gaps_and_unpatchable_changes_ask_for_a_rebuild() {
    let view = base_graph();
    let v = view.version;
    let mut reactivated = view.node("n00").unwrap().clone();
    // A gap: the next batch must be exactly version + 1.
    assert!(view.advance(&[batch(v + 2, vec![])], usize::MAX).is_none());
    assert!(view.advance(&[batch(v, vec![])], usize::MAX).is_none());
    // Contiguous, empty batches advance.
    let next = view
        .advance(&[batch(v + 1, vec![]), batch(v + 2, vec![])], usize::MAX)
        .unwrap();
    assert_eq!(next.version, v + 2);
    assert_eq!(next.base_version(), v);
    // Deactivating a missing element cannot be patched.
    let missing = StoredOp::DeactivateNode {
        id: "nope".into(),
        ts_ms: 1,
    };
    assert!(view
        .advance(&[batch(v + 1, vec![missing])], usize::MAX)
        .is_none());
    // Reactivating a node that is active in the base (deactivated only in the
    // delta) advances: its base CSR edges are still there.
    let off = view
        .advance(
            &[batch(
                v + 1,
                vec![StoredOp::DeactivateNode {
                    id: "n00".into(),
                    ts_ms: 1,
                }],
            )],
            usize::MAX,
        )
        .unwrap();
    assert!(!off.node("n00").unwrap().active);
    reactivated.version_updated = v + 2;
    let back = off
        .advance(
            &[batch(
                v + 2,
                vec![StoredOp::UpsertNode {
                    node: reactivated.clone(),
                }],
            )],
            usize::MAX,
        )
        .expect("base-active node reactivates in the delta");
    assert!(back.node("n00").unwrap().active);
    // Reactivating a node that is inactive in the base falls back: base edges
    // at it were left out of the CSR.
    let graph =
        MaterializedGraph::from_elements(v + 1, cloned_nodes(&off), off.edges().cloned().collect());
    let inactive_base = SessionGraph::from_materialized(&graph).unwrap();
    assert!(!inactive_base.node("n00").unwrap().active);
    assert!(inactive_base
        .advance(
            &[batch(
                v + 2,
                vec![StoredOp::UpsertNode { node: reactivated }]
            )],
            usize::MAX
        )
        .is_none());
}

#[test]
fn a_delta_over_the_limit_asks_for_a_rebuild() {
    let view = base_graph();
    let v = view.version;
    let mk = |i: usize| StoredOp::UpsertNode {
        node: Node {
            id: format!("new{i:04}"),
            type_name: "A".into(),
            props: Default::default(),
            first_seen: 1,
            last_seen: 1,
            active: true,
            origin: None,
            source: "t".into(),
            execution_id: "t".into(),
            version_created: v + 1,
            version_updated: v + 1,
        },
    };
    assert_eq!(view.delta_limit(), 256, "small graphs get the floor");
    let ok: Vec<StoredOp> = (0..256).map(mk).collect();
    let next = view
        .advance(&[batch(v + 1, ok)], view.delta_limit())
        .unwrap();
    assert_eq!(next.delta_len(), 256);
    assert!(
        next.resident_bytes > view.resident_bytes,
        "delta bytes are counted"
    );
    let over: Vec<StoredOp> = (0..257).map(mk).collect();
    assert!(view
        .advance(&[batch(v + 1, over)], view.delta_limit())
        .is_none());
    // The limit grows with the base: sqrt(2 * (nodes + edges)), capped.
    let big = SessionGraph::from_materialized(&MaterializedGraph::from_elements(
        1,
        (0..200_000)
            .map(|i| match mk(i) {
                StoredOp::UpsertNode { node } => node,
                _ => unreachable!(),
            })
            .collect(),
        vec![],
    ))
    .unwrap();
    assert_eq!(big.delta_limit(), 632);
}
