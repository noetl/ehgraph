//! The in-memory ring of recent commits behind `Store::changes_since` (#36).

use std::collections::BTreeMap;

use ehgraph_core::{ErrorCode, NodeInput, StoredOp, WriteRequest};
use ehgraph_store::{
    DeactivateRequest, Store, StoreConfig, RECENT_COMMITS_MAX, RECENT_COMMITS_MAX_BYTES,
    RECENT_COMMITS_TOTAL_MAX_BYTES,
};

fn open(dir: &tempfile::TempDir) -> Store {
    Store::open(StoreConfig::for_tests(dir.path().join("data"))).unwrap()
}

fn upsert(store: &Store, id: &str, v: i64) -> u64 {
    upsert_in(store, "lab", id, v, "x")
}

fn upsert_in(store: &Store, namespace: &str, id: &str, v: i64, execution_id: &str) -> u64 {
    store
        .upsert(WriteRequest {
            namespace: namespace.into(),
            nodes: vec![NodeInput {
                id: id.into(),
                type_name: "T".into(),
                props: BTreeMap::from([("v".to_string(), ehgraph_core::PropValue::Int(v))]),
                origin: None,
                first_seen: None,
                last_seen: None,
            }],
            edges: vec![],
            idempotency_key: None,
            source: "t".into(),
            execution_id: execution_id.into(),
            ts_ms: 10 + v,
        })
        .unwrap()
        .graph_version
}

#[test]
fn changes_since_returns_the_contiguous_stamped_batches_up_to_head() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    for i in 0..10 {
        assert_eq!(upsert(&store, &format!("n{i}"), i), i as u64 + 1);
        if i == 0 {
            store.track_recent_commits("lab", true).unwrap();
        }
    }
    let (head, batches) = store.changes_since("lab", 4).unwrap().unwrap();
    assert_eq!(head, 10);
    let versions: Vec<u64> = batches.iter().map(|b| b.graph_version).collect();
    assert_eq!(versions, (5..=10).collect::<Vec<_>>());
    // The exact batches the graph absorbed: stamped images.
    for batch in &batches {
        for op in &batch.ops {
            match op {
                StoredOp::UpsertNode { node } => {
                    assert_eq!(node.version_updated, batch.graph_version);
                    let live = store
                        .with_head("lab", |g| g.nodes.get(&node.id).cloned())
                        .unwrap()
                        .unwrap();
                    assert_eq!(&live, node);
                }
                other => panic!("unexpected op {other:?}"),
            }
        }
    }
    // At head: nothing to apply. Past head: not answerable.
    assert_eq!(store.changes_since("lab", 10).unwrap().unwrap().1.len(), 0);
    assert!(store.changes_since("lab", 11).unwrap().is_none());
    assert_eq!(
        store.changes_since("other", 0).unwrap_err().code,
        ErrorCode::NotFound
    );
}

#[test]
fn no_op_writes_add_no_batch_and_deactivations_do() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    upsert(&store, "seed", 0);
    store.track_recent_commits("lab", true).unwrap();
    assert_eq!(upsert(&store, "a", 1), 2);
    // Identical content: no new version, nothing recorded.
    assert_eq!(upsert(&store, "a", 1), 2);
    let (head, batches) = store.changes_since("lab", 1).unwrap().unwrap();
    assert_eq!((head, batches.len()), (2, 1));
    store
        .deactivate(DeactivateRequest {
            namespace: "lab".into(),
            ids: vec!["a".into()],
            origin: None,
            source: None,
            not_seen_since_ms: None,
            idempotency_key: None,
            execution_id: "x".into(),
            ts_ms: 99,
        })
        .unwrap();
    let (head, batches) = store.changes_since("lab", 2).unwrap().unwrap();
    assert_eq!(head, 3);
    assert!(matches!(
        batches[0].ops.as_slice(),
        [StoredOp::DeactivateNode { id, ts_ms: 99 }] if id == "a"
    ));
}

#[test]
fn the_ring_is_capped_and_a_gap_is_reported_as_none() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let total = RECENT_COMMITS_MAX as u64 + 50;
    for i in 0..total {
        upsert(&store, "a", i as i64);
        if i == 0 {
            store.track_recent_commits("lab", true).unwrap();
        }
    }
    assert!(store.changes_since("lab", 0).unwrap().is_none());
    assert!(store.changes_since("lab", 49).unwrap().is_none());
    let (head, batches) = store.changes_since("lab", 50).unwrap().unwrap();
    assert_eq!(head, total);
    assert_eq!(batches.len(), RECENT_COMMITS_MAX);
    assert_eq!(batches[0].graph_version, 51);
}

#[test]
fn the_ring_is_memory_only_and_empty_after_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let store = open(&dir);
        for i in 0..5 {
            upsert(&store, "a", i);
            store.track_recent_commits("lab", true).unwrap();
        }
    }
    let store = open(&dir);
    store.track_recent_commits("lab", true).unwrap();
    assert_eq!(store.head("lab").unwrap(), 5);
    assert!(store.changes_since("lab", 4).unwrap().is_none());
    assert_eq!(store.changes_since("lab", 5).unwrap().unwrap().1.len(), 0);
    upsert(&store, "a", 100);
    let (head, batches) = store.changes_since("lab", 5).unwrap().unwrap();
    assert_eq!((head, batches.len()), (6, 1));
}

/// Nothing is kept for a namespace no cached view tracks (review of #36: the
/// ring's memory must not grow with the number of namespaces), and turning
/// tracking off drops what was kept. The bytes kept are reported.
#[test]
fn only_tracked_namespaces_keep_commits() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    for i in 0..20 {
        upsert(&store, &format!("n{i}"), i);
    }
    assert_eq!(store.recent_commits_bytes(), 0);
    assert!(store.changes_since("lab", 10).unwrap().is_none());
    assert_eq!(store.changes_since("lab", 20).unwrap().unwrap().1.len(), 0);

    store.track_recent_commits("lab", true).unwrap();
    for i in 20..25 {
        upsert(&store, &format!("n{i}"), i);
    }
    let (head, batches) = store.changes_since("lab", 20).unwrap().unwrap();
    assert_eq!((head, batches.len()), (25, 5));
    assert!(store.recent_commits_bytes() > 0);
    // Turning it on again keeps what is there.
    store.track_recent_commits("lab", true).unwrap();
    assert_eq!(store.changes_since("lab", 20).unwrap().unwrap().1.len(), 5);

    store.track_recent_commits("lab", false).unwrap();
    assert_eq!(store.recent_commits_bytes(), 0);
    assert!(store.changes_since("lab", 20).unwrap().is_none());
    upsert(&store, "n99", 99);
    assert_eq!(store.recent_commits_bytes(), 0);
    // Unknown namespaces are ignored.
    store.track_recent_commits("nope", true).unwrap();
}

/// The byte cap counts everything a kept batch retains, including the batch's
/// own strings: one batch over the per-namespace cap (here through a huge
/// `execution_id` on a deactivation) empties the ring instead of overshooting it,
/// and the namespace falls back to a rebuild (`None`) until new commits refill it.
#[test]
fn one_batch_over_the_byte_cap_empties_the_ring() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    const { assert!(RECENT_COMMITS_TOTAL_MAX_BYTES >= RECENT_COMMITS_MAX_BYTES) };
    store.set_recent_commits_limits(64 << 10, 1 << 20).unwrap();
    upsert(&store, "a", 0);
    store.track_recent_commits("lab", true).unwrap();
    upsert(&store, "a", 1);
    upsert(&store, "a", 2);
    assert_eq!(store.changes_since("lab", 1).unwrap().unwrap().1.len(), 2);
    let small = store.recent_commits_bytes();
    assert!(small > 0 && small < 64 << 10);
    store
        .deactivate(DeactivateRequest {
            namespace: "lab".into(),
            ids: vec!["a".into()],
            origin: None,
            source: None,
            not_seen_since_ms: None,
            idempotency_key: None,
            execution_id: "e".repeat(100 << 10),
            ts_ms: 99,
        })
        .unwrap();
    assert_eq!(store.head("lab").unwrap(), 4);
    assert_eq!(store.recent_commits_bytes(), 0);
    assert!(store.changes_since("lab", 1).unwrap().is_none());
    assert!(store.changes_since("lab", 3).unwrap().is_none());
    assert_eq!(store.changes_since("lab", 4).unwrap().unwrap().1.len(), 0);
    upsert(&store, "a", 5);
    let (head, batches) = store.changes_since("lab", 4).unwrap().unwrap();
    assert_eq!((head, batches.len()), (5, 1));
    // Under the cap, a long execution_id is still counted.
    let before = store.recent_commits_bytes();
    upsert_in(&store, "lab", "a", 6, &"e".repeat(20 << 10));
    assert!(store.recent_commits_bytes() >= before + (20 << 10));
}

/// All namespaces together stay within the store-wide cap: the oldest kept
/// batches go first, whichever namespace they belong to, and a namespace that
/// lost the batches a reader needs falls back to a rebuild.
#[test]
fn the_store_wide_cap_drops_the_oldest_history_across_namespaces() {
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir);
    let big = "e".repeat(8 << 10);
    store.set_recent_commits_limits(1 << 20, 1 << 30).unwrap();
    let namespaces = ["ns0", "ns1", "ns2"];
    for ns in namespaces {
        upsert_in(&store, ns, "seed", 0, "x");
        store.track_recent_commits(ns, true).unwrap();
    }
    // Every batch below has the same estimated size `b`.
    upsert_in(&store, "ns0", "a", 1, &big);
    let b = store.recent_commits_bytes();
    assert!(b > 8 << 10, "the execution_id is counted: {b}");
    let cap = 6 * b + b / 2;
    store.set_recent_commits_limits(1 << 20, cap).unwrap();
    // Oldest first: ns0 v2, v3, then ns1 v2, v3, then ns2 v2, v3.
    upsert_in(&store, "ns0", "a", 2, &big);
    for ns in ["ns1", "ns2"] {
        for v in 1..=2 {
            upsert_in(&store, ns, "a", v, &big);
        }
    }
    assert_eq!(store.recent_commits_bytes(), 6 * b);
    for ns in namespaces {
        assert_eq!(
            store.changes_since(ns, 1).unwrap().unwrap().1.len(),
            2,
            "{ns}"
        );
    }
    // A seventh batch (in ns2) evicts the oldest one overall: ns0's v2.
    upsert_in(&store, "ns2", "a", 3, &big);
    assert_eq!(store.recent_commits_bytes(), 6 * b);
    assert!(store.changes_since("ns0", 1).unwrap().is_none());
    assert_eq!(store.changes_since("ns0", 2).unwrap().unwrap().1.len(), 1);
    // The next one evicts ns0's v3: ns0 rebuilds from anything before head.
    upsert_in(&store, "ns2", "a", 4, &big);
    assert_eq!(store.recent_commits_bytes(), 6 * b);
    assert!(store.changes_since("ns0", 2).unwrap().is_none());
    assert_eq!(store.changes_since("ns0", 3).unwrap().unwrap().1.len(), 0);
    assert_eq!(store.changes_since("ns1", 1).unwrap().unwrap().1.len(), 2);
    assert_eq!(store.changes_since("ns2", 1).unwrap().unwrap().1.len(), 4);
    // Lowering the limit applies to what is kept: the newest history survives.
    store
        .set_recent_commits_limits(1 << 20, 2 * b + b / 2)
        .unwrap();
    assert_eq!(store.recent_commits_bytes(), 2 * b);
    assert!(store.changes_since("ns1", 1).unwrap().is_none());
    assert!(store.changes_since("ns2", 1).unwrap().is_none());
    assert_eq!(store.changes_since("ns2", 3).unwrap().unwrap().1.len(), 2);
}
