//! Differential test: `Footprint::conflict_indexed` (only the elements named by
//! the commits after the snapshot, plus the raw adjacency of nodes whose
//! activity changed) must give exactly the answer of the full scan
//! `Footprint::conflict` (the oracle): same first hit, same message.
//!
//! Seeded and deterministic. A small universe (dangling endpoints included) and
//! random stamped batches applied through `MaterializedGraph::apply_batch`, the
//! code the store itself uses to absorb a commit; then every `since` is checked
//! against random footprints.

use std::collections::{BTreeMap, HashSet};

use ehgraph_core::{ChangeBatch, Edge, Node, PropValue, StoredOp};
use ehgraph_cypher::{ConflictPath, Fallback, Footprint};
use ehgraph_memory::SessionGraph;
use ehgraph_store::MaterializedGraph;

/// Node ids: some never created, so edges may dangle.
const NODES: usize = 10;
/// Node ids that get created at all (the rest stay dangling endpoints).
const CREATED: usize = 8;
const EDGES: usize = 12;
const LABELS: [&str; 3] = ["A", "B", "C"];
const SEEDS: u64 = 1500;

/// splitmix64: tiny, deterministic, good enough for test generation.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }

    fn subset(&mut self, ids: impl Iterator<Item = String>, percent: u64) -> HashSet<String> {
        ids.filter(|_| self.chance(percent)).collect()
    }
}

fn node_id(i: usize) -> String {
    format!("n{i}")
}

fn edge_id(i: usize) -> String {
    format!("e{i}")
}

fn new_node(id: String, label: &str, v: u64, active: bool, p: i64) -> Node {
    Node {
        id,
        type_name: label.into(),
        props: BTreeMap::from([("p".to_string(), PropValue::Int(p))]),
        first_seen: 0,
        last_seen: 0,
        active,
        origin: None,
        source: "t".into(),
        execution_id: "t".into(),
        version_created: v,
        version_updated: v,
    }
}

fn new_edge(id: String, src: String, dst: String, v: u64, active: bool) -> Edge {
    Edge {
        id,
        src,
        dst,
        type_name: "R".into(),
        props: BTreeMap::new(),
        first_seen: 0,
        last_seen: 0,
        active,
        origin: None,
        source: "t".into(),
        execution_id: "t".into(),
        version_created: v,
        version_updated: v,
    }
}

/// Any endpoint id: created nodes, never-created (dangling) ones.
fn endpoint(rng: &mut Rng) -> String {
    node_id(rng.below(NODES))
}

/// One random op against `g` (the graph before this batch), stamped at `v`.
fn random_op(rng: &mut Rng, g: &MaterializedGraph, v: u64) -> StoredOp {
    let existing_node = |rng: &mut Rng| -> Option<Node> {
        let ids: Vec<&Node> = g.nodes.values().collect();
        (!ids.is_empty()).then(|| ids[rng.below(ids.len())].clone())
    };
    let existing_edge = |rng: &mut Rng| -> Option<Edge> {
        let ids: Vec<&Edge> = g.edges.values().collect();
        (!ids.is_empty()).then(|| ids[rng.below(ids.len())].clone())
    };
    let label = |rng: &mut Rng| LABELS[rng.below(LABELS.len())];
    let stamp_node = |mut n: Node| {
        n.version_updated = v;
        StoredOp::UpsertNode { node: n }
    };
    let stamp_edge = |mut e: Edge| {
        e.version_updated = v;
        StoredOp::UpsertEdge { edge: e }
    };
    match rng.below(10) {
        // Create (or overwrite) a node, rarely inactive.
        0 => {
            let id = node_id(rng.below(CREATED));
            let created = g.nodes.get(&id).map_or(v, |n| n.version_created);
            let mut n = new_node(id, label(rng), v, !rng.chance(10), rng.below(3) as i64);
            n.version_created = created;
            StoredOp::UpsertNode { node: n }
        }
        // Relabel (or just touch props of) an existing node.
        1 => match existing_node(rng) {
            Some(mut n) => {
                if rng.chance(70) {
                    n.type_name = label(rng).into();
                } else {
                    n.props
                        .insert("p".into(), PropValue::Int(rng.below(3) as i64));
                }
                stamp_node(n)
            }
            None => random_op(rng, g, v),
        },
        // Reactivate an existing node (a no-op image if it is active).
        2 => match existing_node(rng) {
            Some(mut n) => {
                n.active = true;
                stamp_node(n)
            }
            None => random_op(rng, g, v),
        },
        // Deactivate an existing node (no-op, unstamped, if already inactive).
        3 => match existing_node(rng) {
            Some(n) => StoredOp::DeactivateNode { id: n.id, ts_ms: 1 },
            None => random_op(rng, g, v),
        },
        // Create (or overwrite) an edge, endpoints anywhere (dangling allowed).
        4 | 5 => {
            let id = edge_id(rng.below(EDGES));
            let created = g.edges.get(&id).map_or(v, |e| e.version_created);
            let mut e = new_edge(id, endpoint(rng), endpoint(rng), v, !rng.chance(10));
            e.version_created = created;
            StoredOp::UpsertEdge { edge: e }
        }
        // Move an existing edge (one or both endpoints).
        6 => match existing_edge(rng) {
            Some(mut e) => {
                if rng.chance(60) {
                    e.src = endpoint(rng);
                }
                if rng.chance(60) {
                    e.dst = endpoint(rng);
                }
                stamp_edge(e)
            }
            None => random_op(rng, g, v),
        },
        // Reactivate an existing edge.
        7 => match existing_edge(rng) {
            Some(mut e) => {
                e.active = true;
                stamp_edge(e)
            }
            None => random_op(rng, g, v),
        },
        // Deactivate an existing edge (no-op, unstamped, if already inactive).
        _ => match existing_edge(rng) {
            Some(e) => StoredOp::DeactivateEdge { id: e.id, ts_ms: 1 },
            None => random_op(rng, g, v),
        },
    }
}

fn batch(v: u64, ops: Vec<StoredOp>) -> ChangeBatch {
    ChangeBatch {
        namespace: "lab".into(),
        graph_version: v,
        idempotency_key: None,
        body_hash: String::new(),
        source: "t".into(),
        execution_id: "t".into(),
        ts_ms: v as i64,
        ops,
    }
}

fn random_footprint(rng: &mut Rng) -> Footprint {
    let nodes = || (0..NODES).map(node_id);
    // Sparse footprints, so many cases get past the node checks to adjacency.
    let pct = [5, 15, 30][rng.below(3)];
    Footprint {
        nodes: rng.subset(nodes(), pct / 2),
        edges: rng.subset((0..EDGES).map(edge_id), pct / 2),
        labels: rng.subset(LABELS.iter().map(|s| s.to_string()), pct / 2),
        out_of: rng.subset(nodes(), pct),
        in_of: rng.subset(nodes(), pct),
        all_nodes: rng.chance(10),
    }
}

#[test]
fn indexed_conflict_check_matches_the_full_scan() {
    let started = std::time::Instant::now();
    let (mut checks, mut hits, mut toggles) = (0u64, 0u64, 0u64);
    for seed in 0..SEEDS {
        let mut rng = Rng(seed.wrapping_mul(0xA24B_AED4_963E_E407) ^ 0x5EED);
        // Version 1: a random base graph (some nodes inactive, edges dangling).
        let mut g = MaterializedGraph::default();
        let mut base = Vec::new();
        for i in 0..CREATED {
            if rng.chance(80) {
                let label = LABELS[rng.below(LABELS.len())];
                base.push(StoredOp::UpsertNode {
                    node: new_node(node_id(i), label, 1, !rng.chance(20), 0),
                });
            }
        }
        for i in 0..EDGES {
            if rng.chance(75) {
                let (src, dst) = (endpoint(&mut rng), endpoint(&mut rng));
                base.push(StoredOp::UpsertEdge {
                    edge: new_edge(edge_id(i), src, dst, 1, !rng.chance(15)),
                });
            }
        }
        let mut batches = vec![batch(1, base)];
        g.apply_batch(&batches[0]).unwrap();
        // Graph at every version 0..=head (small: clone per version).
        let mut versions = vec![MaterializedGraph::default(), g.clone()];
        for _ in 0..1 + rng.below(6) {
            let v = g.version + 1;
            let ops = (0..1 + rng.below(3))
                .map(|_| random_op(&mut rng, &g, v))
                .collect();
            let b = batch(v, ops);
            g.apply_batch(&b).unwrap();
            batches.push(b);
            versions.push(g.clone());
        }
        let head = &g;
        for since in 0..head.version {
            let snapshot = SessionGraph::from_materialized(&versions[since as usize]).unwrap();
            let history: Vec<&ChangeBatch> = batches[since as usize..].iter().collect();
            for _ in 0..3 {
                let fp = random_footprint(&mut rng);
                let full = fp.conflict(since, &snapshot, head);
                let indexed = fp.conflict_indexed(since, &snapshot, head, &history);
                assert_eq!(
                    indexed,
                    Ok(full.clone()),
                    "seed {seed} since {since} footprint {fp:?}\nbatches {:#?}",
                    &batches[since as usize..]
                );
                assert_eq!(
                    fp.conflict_checked(since, &snapshot, head, Some(&history)),
                    (full.clone(), ConflictPath::Indexed)
                );
                // A gapped history (as after ring eviction) falls back to the
                // exact scan with the identical answer.
                if history.len() > 1 {
                    let gapped: Vec<&ChangeBatch> = history
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| *i != 1)
                        .map(|(_, b)| *b)
                        .collect();
                    assert_eq!(
                        fp.conflict_indexed(since, &snapshot, head, &gapped),
                        Err(Fallback::History)
                    );
                    assert_eq!(
                        fp.conflict_checked(since, &snapshot, head, Some(&gapped)),
                        (full.clone(), ConflictPath::FullScan)
                    );
                }
                checks += 1;
                if let Some(why) = &full {
                    hits += 1;
                    if why.contains("traversable") {
                        toggles += 1;
                    }
                }
            }
        }
    }
    eprintln!(
        "differential: {checks} checks, {hits} conflicts ({toggles} via endpoint activity) in {:?}",
        started.elapsed()
    );
    // The generator must actually exercise both outcomes and the adjacency path.
    assert!(checks > 5_000, "{checks}");
    assert!(
        hits > checks / 10 && hits < checks - checks / 10,
        "{hits}/{checks}"
    );
    assert!(toggles > 50, "{toggles}");
}
