//! Viewed (read-only snapshot) bases: a [`SessionGraph`] over a `graph.csr` and two
//! Arrow files, queried in place. Every read equals the same read of an owned
//! rebuild of the same elements, in the same order (dangling edges included); the
//! base is never materialized (no Arrow batches, compaction shares the base);
//! a delta advances copy-on-write; damaged bytes are returned errors, not panics.

use std::collections::BTreeMap;
use std::sync::Arc;

use ehgraph_core::{
    ActiveFilter, ChangeBatch, Edge, ErrorCode, Node, PropPredicate, PropValue, StoredOp,
};
use ehgraph_memory::{Direction, NeighborQuery, NodeQuery, PathQuery, SessionGraph, SubgraphQuery};
use ehgraph_store::arrow_view::{ArrowView, TableKind};
use ehgraph_store::csr::{write_csr, CsrBuild, CsrIdentity, CsrLayout, SliceSource};
use ehgraph_store::mapped::SnapshotBytes;
use ehgraph_store::vdigest::fsverity_digest;
use ehgraph_store::{batches_to_ipc, edges_to_batch, nodes_to_batch};

const SNAP: &str = "snap-7-1";
const VERSION: u64 = 7;

fn node(id: &str, t: &str, active: bool, props: &[(&str, PropValue)]) -> Node {
    Node {
        id: id.into(),
        type_name: t.into(),
        props: props
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
        first_seen: 1,
        last_seen: 2,
        active,
        origin: (t == "Site").then(|| "designed".to_string()),
        source: "t".into(),
        execution_id: "x".into(),
        version_created: 1,
        version_updated: 3,
    }
}

fn edge(src: &str, t: &str, dst: &str, active: bool) -> Edge {
    Edge {
        id: ehgraph_core::default_edge_id(src, t, dst, None),
        src: src.into(),
        dst: dst.into(),
        type_name: t.into(),
        props: BTreeMap::from([("w".to_string(), PropValue::Float(1.5))]),
        first_seen: 1,
        last_seen: 2,
        active,
        origin: None,
        source: "t".into(),
        execution_id: "x".into(),
        version_created: 1,
        version_updated: 1,
    }
}

/// A small topology: a site with devices in a ring, chords, a self-loop, a parallel
/// edge, an inactive node and edge, and edges to and from an id that is not a node
/// (dangling).
fn elements() -> (Vec<Node>, Vec<Edge>) {
    let mut nodes = vec![node(
        "site:s1",
        "Site",
        true,
        &[("name", PropValue::String("Lab".into()))],
    )];
    for i in 0..8 {
        nodes.push(node(
            &format!("device:{i}"),
            "Device",
            i != 5,
            &[
                ("rank", PropValue::Int(i)),
                ("site", PropValue::String(format!("s{}", i % 2))),
                ("marker", PropValue::String(format!("zzzzmarker{i}"))),
            ],
        ));
    }
    let mut edges = Vec::new();
    for i in 0..8 {
        edges.push(edge(
            &format!("device:{i}"),
            "LINK",
            &format!("device:{}", (i + 1) % 8),
            i != 3,
        ));
        edges.push(edge("site:s1", "HAS_DEVICE", &format!("device:{i}"), true));
    }
    edges.push(edge("device:0", "CHORD", "device:4", true));
    edges.push(edge("device:2", "SELF", "device:2", true));
    edges.push(edge("device:1", "ALSO", "device:2", true));
    edges.push(edge("device:6", "LINK", "ghost:1", true));
    edges.push(edge("ghost:2", "LINK", "device:7", true));
    nodes.sort_by(|a, b| a.id.cmp(&b.id));
    edges.sort_by(|a, b| a.id.cmp(&b.id));
    (nodes, edges)
}

/// The three snapshot files of `nodes` and `edges`.
fn files(nodes: &[Node], edges: &[Edge]) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    let nodes_arrow = batches_to_ipc(&nodes_to_batch(nodes).unwrap()).unwrap();
    let edges_arrow = batches_to_ipc(&edges_to_batch(edges).unwrap()).unwrap();
    let source = SliceSource { nodes, edges };
    let build = CsrBuild::from_source(&source).unwrap();
    let csr = write_csr(
        &build,
        &CsrIdentity {
            graph_version: VERSION,
            snapshot_id: SNAP,
            namespace: "lab",
            nodes_arrow_len: nodes_arrow.len() as u64,
            edges_arrow_len: edges_arrow.len() as u64,
            nodes_arrow_digest: fsverity_digest(&nodes_arrow),
            edges_arrow_digest: fsverity_digest(&edges_arrow),
        },
    )
    .unwrap();
    (csr, nodes_arrow, edges_arrow)
}

fn viewed_from(csr: &[u8], nodes_arrow: &[u8], edges_arrow: &[u8]) -> SessionGraph {
    let csr = CsrLayout::open(SnapshotBytes::heap_copy(csr), SNAP)
        .map_err(|err| err.into_eh(SNAP))
        .unwrap();
    let nodes = ArrowView::open(
        SnapshotBytes::heap_copy(nodes_arrow),
        TableKind::Nodes,
        SNAP,
    )
    .unwrap();
    let edges = ArrowView::open(
        SnapshotBytes::heap_copy(edges_arrow),
        TableKind::Edges,
        SNAP,
    )
    .unwrap();
    SessionGraph::from_views(csr, nodes, edges).unwrap()
}

/// The same graph twice: viewed over the snapshot files, and owned.
fn pair() -> (SessionGraph, SessionGraph) {
    let (nodes, edges) = elements();
    let (csr, n, e) = files(&nodes, &edges);
    let viewed = viewed_from(&csr, &n, &e);
    let owned = SessionGraph::from_lists(VERSION, nodes, edges).unwrap();
    (viewed, owned)
}

fn all_nodes(g: &SessionGraph) -> Vec<Node> {
    g.nodes()
        .map(|n| n.and_then(|n| n.to_node()))
        .collect::<Result<_, _>>()
        .unwrap()
}

fn all_edges(g: &SessionGraph) -> Vec<Edge> {
    g.edges()
        .map(|e| e.and_then(|e| e.to_edge()))
        .collect::<Result<_, _>>()
        .unwrap()
}

fn incident(g: &SessionGraph, id: &str, out: bool) -> Vec<Edge> {
    let refs = if out {
        g.out_edges(id).unwrap()
    } else {
        g.in_edges(id).unwrap()
    };
    refs.into_iter().map(|e| e.to_edge().unwrap()).collect()
}

fn assert_same_reads(a: &SessionGraph, b: &SessionGraph, ctx: &str) {
    assert_eq!(a.version, b.version, "{ctx}: version");
    assert_eq!(a.node_count(), b.node_count(), "{ctx}: node count");
    assert_eq!(a.edge_count(), b.edge_count(), "{ctx}: edge count");
    assert_eq!(all_nodes(a), all_nodes(b), "{ctx}: node scan");
    assert_eq!(all_edges(a), all_edges(b), "{ctx}: edge scan");
    let mut ids: Vec<String> = all_nodes(b).into_iter().map(|n| n.id).collect();
    ids.extend(["ghost:1", "ghost:2", "missing"].map(String::from));
    for e in all_edges(b) {
        let got = a.edge(&e.id).unwrap().map(|r| r.to_edge().unwrap());
        assert_eq!(got.as_ref(), Some(&e), "{ctx}: edge {}", e.id);
        let r = a.edge(&e.id).unwrap().unwrap();
        assert_eq!(r.id().unwrap(), e.id);
        assert_eq!(r.src().unwrap(), e.src);
        assert_eq!(r.dst().unwrap(), e.dst);
        assert_eq!(r.prop("w").unwrap(), e.props.get("w").cloned());
    }
    assert!(a.edge("missing").unwrap().is_none());
    for id in &ids {
        let an = a.node(id).unwrap().map(|r| r.to_node().unwrap());
        let bn = b.node(id).unwrap().map(|r| r.to_node().unwrap());
        assert_eq!(an, bn, "{ctx}: node {id}");
        if let (Some(r), Some(n)) = (a.node(id).unwrap(), bn) {
            assert_eq!(r.type_name().unwrap(), n.type_name);
            assert_eq!(r.active().unwrap(), n.active);
            assert_eq!(r.origin().unwrap(), n.origin.as_deref());
            for key in ["rank", "site", "name", "nope"] {
                assert_eq!(
                    r.prop(key).unwrap(),
                    n.props.get(key).cloned(),
                    "{ctx}: {id}.{key}"
                );
            }
            assert_eq!(r.props().unwrap(), n.props);
        }
        assert_eq!(
            incident(a, id, true),
            incident(b, id, true),
            "{ctx}: out {id}"
        );
        assert_eq!(
            incident(a, id, false),
            incident(b, id, false),
            "{ctx}: in {id}"
        );
        for direction in [Direction::Out, Direction::In, Direction::Both] {
            for active_only in [true, false] {
                for edge_type in [None, Some("LINK".to_string())] {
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
                            assert_eq!(x.items, y.items, "{ctx}: neighbors {id}");
                            assert_eq!(x.truncated, y.truncated);
                        }
                        (Err(x), Err(y)) => assert_eq!(x.message, y.message),
                        (x, y) => {
                            panic!("{ctx}: neighbors {id}: {:?} vs {:?}", x.is_ok(), y.is_ok())
                        }
                    }
                }
            }
        }
        for (k, max_nodes) in [(1, 100), (2, 100), (3, 4)] {
            let q = SubgraphQuery {
                seeds: vec![id.clone()],
                k,
                edge_types: None,
                max_nodes,
            };
            match (a.subgraph(&q), b.subgraph(&q)) {
                (Ok(x), Ok(y)) => {
                    assert_eq!(x.nodes, y.nodes, "{ctx}: subgraph {id}");
                    assert_eq!(x.edges, y.edges, "{ctx}: subgraph {id}");
                    assert_eq!(x.truncated, y.truncated);
                }
                (Err(x), Err(y)) => assert_eq!(x.message, y.message),
                (x, y) => panic!("{ctx}: subgraph {id}: {:?} vs {:?}", x.is_ok(), y.is_ok()),
            }
        }
    }
    for src in &ids {
        for dst in ids.iter().step_by(2) {
            for (edge_types, max_hops) in [(None, 16), (Some(vec!["LINK".to_string()]), 3)] {
                let q = PathQuery {
                    src: src.clone(),
                    dst: dst.clone(),
                    edge_types,
                    max_hops,
                };
                match (a.path(&q), b.path(&q)) {
                    (Ok(x), Ok(y)) => assert_eq!(
                        (x.found, x.nodes, x.edges),
                        (y.found, y.nodes, y.edges),
                        "{ctx}: path {src}->{dst}"
                    ),
                    (Err(x), Err(y)) => assert_eq!(x.message, y.message),
                    (x, y) => panic!(
                        "{ctx}: path {src}->{dst}: {:?} vs {:?}",
                        x.is_ok(),
                        y.is_ok()
                    ),
                }
            }
        }
    }
    for type_name in [None, Some("Device".to_string()), Some("Site".to_string())] {
        for active in [
            ActiveFilter::Active,
            ActiveFilter::Inactive,
            ActiveFilter::Any,
        ] {
            for (props, limit, cursor) in [
                (BTreeMap::new(), 1000, None),
                (
                    BTreeMap::from([(
                        "site".to_string(),
                        PropPredicate::Eq(PropValue::String("s1".into())),
                    )]),
                    1000,
                    None,
                ),
                (BTreeMap::new(), 2, Some("device:3".to_string())),
            ] {
                let q = NodeQuery {
                    type_name: type_name.clone(),
                    origin: None,
                    props,
                    active,
                    limit,
                    cursor,
                };
                let (x, y) = (a.query(&q).unwrap(), b.query(&q).unwrap());
                assert_eq!(x.items, y.items, "{ctx}: query");
                assert_eq!((x.truncated, x.next_cursor), (y.truncated, y.next_cursor));
            }
        }
    }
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

#[test]
fn viewed_reads_equal_owned_reads() {
    let (viewed, owned) = pair();
    assert!(viewed.is_viewed());
    assert!(!owned.is_viewed());
    assert_same_reads(&viewed, &owned, "viewed");
}

#[test]
fn adjacency_is_in_edge_id_order() {
    let (viewed, _) = pair();
    for id in ["site:s1", "device:2", "device:6"] {
        for out in [true, false] {
            let ids: Vec<String> = incident(&viewed, id, out)
                .into_iter()
                .map(|e| e.id)
                .collect();
            let mut sorted = ids.clone();
            sorted.sort();
            assert_eq!(ids, sorted, "{id} out={out}");
        }
    }
}

#[test]
fn a_viewed_base_is_never_materialized() {
    let (viewed, _) = pair();
    let err = viewed.arrow_batches().unwrap_err();
    assert_eq!(err.code, ErrorCode::ReadOnlySession);
    assert!(
        err.message.contains("read-only snapshot"),
        "{}",
        err.message
    );
    // No delta: compaction shares the base, builds nothing.
    let same = viewed.compacted().unwrap();
    assert!(same.shares_base(&viewed));
    assert!(same.is_viewed());
    assert_eq!(same.resident_bytes, viewed.resident_bytes);
    let same = viewed.compacted_unless(&|| false).unwrap().unwrap();
    assert!(same.shares_base(&viewed));
}

#[test]
fn a_delta_over_a_viewed_base_is_copy_on_write() {
    let (viewed, owned) = pair();
    let mut added = node("device:9", "Device", true, &[("rank", PropValue::Int(9))]);
    added.version_created = VERSION + 1;
    added.version_updated = VERSION + 1;
    let mut link = edge("device:9", "LINK", "device:0", true);
    link.version_created = VERSION + 1;
    link.version_updated = VERSION + 1;
    let ops = vec![
        StoredOp::UpsertNode { node: added },
        StoredOp::UpsertEdge { edge: link },
        StoredOp::DeactivateNode {
            id: "device:1".into(),
            ts_ms: 5,
        },
    ];
    let next_viewed = viewed
        .advance(&[batch(VERSION + 1, ops.clone())], usize::MAX)
        .expect("a viewed base advances");
    let next_owned = owned
        .advance(&[batch(VERSION + 1, ops)], usize::MAX)
        .expect("an owned base advances");
    assert!(next_viewed.shares_base(&viewed));
    assert!(next_viewed.delta_len() > 0);
    assert_same_reads(&next_viewed, &next_owned, "advanced");
    // The view it started from is unchanged.
    assert_same_reads(&viewed, &owned, "original");
    // Compacting a view with changes is refused, never built.
    let err = next_viewed.compacted().unwrap_err();
    assert_eq!(err.code, ErrorCode::ReadOnlySession, "{}", err.message);
    assert_eq!(
        next_viewed.arrow_batches().unwrap_err().code,
        ErrorCode::ReadOnlySession
    );
}

#[test]
fn heap_views_count_as_resident_not_mapped() {
    let (nodes, edges) = elements();
    let (csr, n, e) = files(&nodes, &edges);
    let viewed = viewed_from(&csr, &n, &e);
    let files_len = (csr.len() + n.len() + e.len()) as u64;
    assert_eq!(viewed.mapped_bytes(), 0);
    assert!(viewed.resident_bytes >= files_len);
    // Fixed overhead only on top of the three images: nothing per element.
    assert!(
        viewed.resident_bytes < files_len + 64 * 1024,
        "{} resident for {files_len} bytes of files",
        viewed.resident_bytes
    );
    let owned = SessionGraph::from_lists(VERSION, nodes, edges).unwrap();
    assert_eq!(owned.mapped_bytes(), 0);
}

#[test]
fn a_view_whose_counts_disagree_is_refused() {
    let (nodes, edges) = elements();
    let (csr, _, e) = files(&nodes, &edges);
    let (_, fewer, _) = files(&nodes[1..], &edges);
    let csr = CsrLayout::open(SnapshotBytes::heap_copy(&csr), SNAP)
        .map_err(|err| err.into_eh(SNAP))
        .unwrap();
    let nodes = ArrowView::open(SnapshotBytes::heap_copy(&fewer), TableKind::Nodes, SNAP).unwrap();
    let edges = ArrowView::open(SnapshotBytes::heap_copy(&e), TableKind::Edges, SNAP).unwrap();
    let err = SessionGraph::from_views(csr, nodes, edges).unwrap_err();
    assert_eq!(err.code, ErrorCode::Unavailable, "{}", err.message);
}

/// Replaces one byte inside the first occurrence of `needle`.
fn corrupt(bytes: &mut [u8], needle: &[u8], at: usize, with: u8) {
    let pos = bytes
        .windows(needle.len())
        .position(|w| w == needle)
        .expect("needle present");
    bytes[pos + at] = with;
}

#[test]
fn damaged_property_bytes_are_returned_errors_not_panics() {
    let (nodes, edges) = elements();
    let (csr, mut n, e) = files(&nodes, &edges);
    // A quote inside a property string: same length, valid UTF-8, invalid JSON.
    corrupt(&mut n, b"zzzzmarker3", 4, b'"');
    let viewed = viewed_from(&csr, &n, &e);
    let damaged = viewed
        .node("device:3")
        .unwrap()
        .expect("row still found by id");
    // Columns other than the properties still read.
    assert_eq!(damaged.type_name().unwrap(), "Device");
    for err in [
        damaged.prop("rank").unwrap_err(),
        damaged.props().unwrap_err(),
        damaged.to_node().unwrap_err(),
    ] {
        assert_eq!(err.code, ErrorCode::Unavailable, "{}", err.message);
        assert!(err.message.contains("damaged"), "{}", err.message);
    }
    // A scan surfaces the error once instead of panicking or skipping the row.
    let scanned: Result<Vec<Node>, _> = viewed
        .nodes()
        .map(|n| n.and_then(|n| n.to_node()))
        .collect();
    assert_eq!(scanned.unwrap_err().code, ErrorCode::Unavailable);
    // A property-filtered query reaching the row fails the same way.
    let q = NodeQuery {
        type_name: Some("Device".into()),
        origin: None,
        props: BTreeMap::from([("rank".to_string(), PropPredicate::Eq(PropValue::Int(3)))]),
        active: ActiveFilter::Any,
        limit: 100,
        cursor: None,
    };
    assert_eq!(viewed.query(&q).unwrap_err().code, ErrorCode::Unavailable);
    // Undamaged rows still read.
    let fine = viewed.node("device:4").unwrap().unwrap().to_node().unwrap();
    assert_eq!(
        fine,
        nodes.iter().find(|n| n.id == "device:4").unwrap().clone()
    );
}
