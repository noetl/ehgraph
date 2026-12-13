//! `Store::transact_with_history`: the validate closure gets the committed
//! batches `since + 1 ..= head` (borrowed from the recent-commit ring, under the
//! same lock as head) only when the ring provably has every one of them.

use std::cell::RefCell;
use std::collections::BTreeMap;

use ehgraph_core::{ChangeBatch, Edge, EhError, Expect, Node, NodeInput, StoredOp};
use ehgraph_store::{MaterializedGraph, Store, StoreConfig, TxRequest};

fn open(dir: &tempfile::TempDir) -> Store {
    Store::open(StoreConfig::for_tests(dir.path().join("data"))).unwrap()
}

fn request(id: &str, v: i64) -> TxRequest {
    TxRequest {
        namespace: "lab".into(),
        nodes: vec![NodeInput {
            id: id.into(),
            type_name: "T".into(),
            props: BTreeMap::from([("v".to_string(), ehgraph_core::PropValue::Int(v))]),
            origin: None,
            first_seen: None,
            last_seen: None,
        }],
        edges: vec![],
        deactivate: vec![],
        expect: Expect::default(),
        idempotency_key: None,
        source: "t".into(),
        execution_id: "x".into(),
        ts_ms: 10 + v,
    }
}

fn write(store: &Store, id: &str, v: i64) -> u64 {
    store
        .transact(request(id, v), &|_| Ok(()))
        .unwrap()
        .graph_version
}

/// The history `transact_with_history(since)` hands to validate, as versions,
/// with the head version it saw; the write is then rejected (nothing written).
fn history(store: &Store, since: u64) -> (u64, Option<Vec<u64>>) {
    let seen: RefCell<Option<(u64, Option<Vec<u64>>)>> = RefCell::new(None);
    let err = store
        .transact_with_history(request("probe", 0), since, &|head: &MaterializedGraph,
                                                             history: Option<
            &[&ChangeBatch],
        >| {
            // Every batch is the stamped one the graph absorbed.
            for b in history.unwrap_or_default() {
                for op in &b.ops {
                    if let StoredOp::UpsertNode { node } = op {
                        assert!(node.version_updated == b.graph_version);
                        assert!(head.nodes[&node.id].version_updated >= b.graph_version);
                    }
                }
            }
            *seen.borrow_mut() = Some((
                head.version,
                history.map(|h| h.iter().map(|b| b.graph_version).collect()),
            ));
            Err(EhError::invalid("probe only"))
        })
        .unwrap_err();
    assert_eq!(err.message, "probe only");
    seen.into_inner().expect("validate ran")
}

#[test]
fn history_is_the_contiguous_batches_since_the_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    write(&store, "n0", 0);
    store.track_recent_commits("lab", true).unwrap();
    for i in 1..6 {
        write(&store, &format!("n{i}"), i);
    }
    // Tracking started after version 1: versions 2..=6 are kept.
    assert_eq!(history(&store, 3), (6, Some(vec![4, 5, 6])));
    assert_eq!(history(&store, 1), (6, Some(vec![2, 3, 4, 5, 6])));
    // At head: an empty, complete history.
    assert_eq!(history(&store, 6), (6, Some(vec![])));
    // Before tracking started, or past head: unknown.
    assert_eq!(history(&store, 0), (6, None));
    assert_eq!(history(&store, 7), (6, None));
    // The probes wrote nothing.
    assert_eq!(store.head("lab").unwrap(), 6);
    // A committing transact_with_history passes the history too, then commits.
    let seen = RefCell::new(None);
    let out = store
        .transact_with_history(request("n9", 9), 4, &|_, h| {
            *seen.borrow_mut() = h.map(|h| h.len());
            Ok(())
        })
        .unwrap();
    assert_eq!((out.graph_version, seen.into_inner()), (7, Some(2)));
    assert_eq!(history(&store, 6), (7, Some(vec![7])));
}

#[test]
fn history_is_none_when_the_ring_cannot_prove_it_complete() {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = open(&dir);
        store.track_recent_commits("lab", true).unwrap();
        // Tracking is per existing namespace: the first commit creates it untracked.
        write(&store, "n0", 0);
        assert_eq!(history(&store, 0), (1, None));
        store.track_recent_commits("lab", true).unwrap();
        for i in 1..4 {
            write(&store, &format!("n{i}"), i);
        }
        assert_eq!(history(&store, 1), (4, Some(vec![2, 3, 4])));

        // Tiny ring limits: evicted batches, a gap before head.
        store.set_recent_commits_limits(1, 1).unwrap();
        assert_eq!(history(&store, 1), (4, None));
        write(&store, "n4", 4);
        assert_eq!(history(&store, 4), (5, None));
        assert_eq!(history(&store, 5), (5, Some(vec![])));

        // Back to roomy limits, then tracking off drops everything kept.
        store.set_recent_commits_limits(1 << 20, 1 << 30).unwrap();
        write(&store, "n5", 5);
        write(&store, "n6", 6);
        assert_eq!(history(&store, 5), (7, Some(vec![6, 7])));
        store.track_recent_commits("lab", false).unwrap();
        assert_eq!(history(&store, 5), (7, None));
        write(&store, "n7", 7);
        assert_eq!(history(&store, 7), (8, None));
        store.track_recent_commits("lab", true).unwrap();
        write(&store, "n8", 8);
        assert_eq!(history(&store, 8), (9, Some(vec![9])));
        assert_eq!(history(&store, 7), (9, None));
    }
    // Reopen: the ring is memory only.
    let store = open(&dir);
    store.track_recent_commits("lab", true).unwrap();
    assert_eq!(history(&store, 8), (9, None));
    write(&store, "n9", 9);
    assert_eq!(history(&store, 9), (10, Some(vec![10])));
    assert_eq!(history(&store, 8), (10, None));
}

#[test]
fn an_unknown_namespace_has_no_history() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let seen = RefCell::new(Some(Vec::new()));
    store
        .transact_with_history(request("n0", 0), 0, &|head, h| {
            assert_eq!(head.version, 0);
            *seen.borrow_mut() = h.map(|h| h.iter().map(|b| b.graph_version).collect());
            Ok(())
        })
        .unwrap();
    assert_eq!(seen.into_inner(), None::<Vec<u64>>);
}

/// The indexed conflict check relies on this: deactivating a node does not
/// unlink its edges, so the raw adjacency still finds every active edge at a
/// node whose activity changed, and at endpoints that do not exist at all.
#[test]
fn adjacency_keeps_active_edges_at_inactive_and_missing_endpoints() {
    let node = |id: &str| Node {
        id: id.into(),
        type_name: "T".into(),
        props: BTreeMap::new(),
        first_seen: 0,
        last_seen: 0,
        active: true,
        origin: None,
        source: "t".into(),
        execution_id: "t".into(),
        version_created: 1,
        version_updated: 1,
    };
    let edge = |id: &str, src: &str, dst: &str, active: bool| Edge {
        id: id.into(),
        src: src.into(),
        dst: dst.into(),
        type_name: "R".into(),
        props: BTreeMap::new(),
        first_seen: 0,
        last_seen: 0,
        active,
        origin: None,
        source: "t".into(),
        execution_id: "t".into(),
        version_created: 1,
        version_updated: 1,
    };
    let batch = |v: u64, ops: Vec<StoredOp>| ChangeBatch {
        namespace: "lab".into(),
        graph_version: v,
        idempotency_key: None,
        body_hash: String::new(),
        source: "t".into(),
        execution_id: "t".into(),
        ts_ms: 0,
        ops,
    };
    let mut g = MaterializedGraph::default();
    g.apply_batch(&batch(
        1,
        vec![
            StoredOp::UpsertNode { node: node("a") },
            StoredOp::UpsertNode { node: node("b") },
            StoredOp::UpsertEdge {
                edge: edge("ab", "a", "b", true),
            },
            StoredOp::UpsertEdge {
                edge: edge("ba", "b", "a", true),
            },
            StoredOp::UpsertEdge {
                edge: edge("bz", "b", "z", true),
            },
            StoredOp::UpsertEdge {
                edge: edge("off", "a", "b", false),
            },
        ],
    ))
    .unwrap();
    g.apply_batch(&batch(
        2,
        vec![StoredOp::DeactivateNode {
            id: "b".into(),
            ts_ms: 1,
        }],
    ))
    .unwrap();
    assert!(!g.nodes["b"].active);
    let mut at_b: Vec<&str> = g.adjacent_edge_ids("b").collect();
    at_b.sort();
    assert_eq!(at_b, vec!["ab", "ba", "bz"]);
    assert_eq!(g.adjacent_edge_ids("z").collect::<Vec<_>>(), vec!["bz"]);
    // Moved and deactivated edges leave the index.
    let mut moved = edge("ab", "a", "z", true);
    moved.version_updated = 3;
    g.apply_batch(&batch(
        3,
        vec![
            StoredOp::UpsertEdge { edge: moved },
            StoredOp::DeactivateEdge {
                id: "ba".into(),
                ts_ms: 1,
            },
        ],
    ))
    .unwrap();
    assert_eq!(g.adjacent_edge_ids("b").collect::<Vec<_>>(), vec!["bz"]);
    let mut at_z: Vec<&str> = g.adjacent_edge_ids("z").collect();
    at_z.sort();
    assert_eq!(at_z, vec!["ab", "bz"]);
}
