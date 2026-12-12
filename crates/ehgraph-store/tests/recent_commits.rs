//! The in-memory ring of recent commits behind `Store::changes_since` (#36).

use std::collections::BTreeMap;

use ehgraph_core::{ErrorCode, NodeInput, StoredOp, WriteRequest};
use ehgraph_store::{DeactivateRequest, Store, StoreConfig, RECENT_COMMITS_MAX};

fn open(dir: &tempfile::TempDir) -> Store {
    Store::open(StoreConfig::for_tests(dir.path().join("data"))).unwrap()
}

fn upsert(store: &Store, id: &str, v: i64) -> u64 {
    store
        .upsert(WriteRequest {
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
            idempotency_key: None,
            source: "t".into(),
            execution_id: "x".into(),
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
