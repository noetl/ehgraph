//! Cypher over a viewed (read-only snapshot) base: every read-only statement returns
//! exactly what it returns over an owned rebuild of the same elements (dangling
//! edges included), and a damaged value is an `ErrorKind::Storage` error
//! (`UNAVAILABLE`), never a panic.

use std::collections::BTreeMap;

use ehgraph_core::{ActiveFilter, Edge, EhError, ErrorCode, Node, PropValue};
use ehgraph_cypher::{execute, kind_of_message, parse, ErrorKind, ExecOptions, Val};
use ehgraph_memory::SessionGraph;
use ehgraph_store::arrow_view::{ArrowView, TableKind};
use ehgraph_store::csr::{write_csr, CsrBuild, CsrIdentity, CsrLayout, SliceSource};
use ehgraph_store::mapped::SnapshotBytes;
use ehgraph_store::vdigest::fsverity_digest;
use ehgraph_store::{batches_to_ipc, edges_to_batch, nodes_to_batch};

const SNAP: &str = "snap-3-1";

fn node(id: &str, t: &str, active: bool, props: &[(&str, PropValue)]) -> Node {
    Node {
        id: id.into(),
        type_name: t.into(),
        props: props
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
        first_seen: 1,
        last_seen: 1,
        active,
        origin: None,
        source: "t".into(),
        execution_id: "t".into(),
        version_created: 1,
        version_updated: 1,
    }
}

fn edge(src: &str, t: &str, dst: &str, w: i64) -> Edge {
    Edge {
        id: ehgraph_core::default_edge_id(src, t, dst, None),
        src: src.into(),
        dst: dst.into(),
        type_name: t.into(),
        props: BTreeMap::from([("w".to_string(), PropValue::Int(w))]),
        first_seen: 1,
        last_seen: 1,
        active: true,
        origin: None,
        source: "t".into(),
        execution_id: "t".into(),
        version_created: 1,
        version_updated: 1,
    }
}

fn elements() -> (Vec<Node>, Vec<Edge>) {
    let mut nodes = vec![node(
        "site:s1",
        "Site",
        true,
        &[("name", PropValue::String("Lab".into()))],
    )];
    for i in 0..10 {
        nodes.push(node(
            &format!("dev:{i}"),
            if i % 3 == 0 { "Switch" } else { "Device" },
            i != 7,
            &[
                ("rank", PropValue::Int(i)),
                ("site", PropValue::String(format!("s{}", i % 2))),
                ("load", PropValue::Float(i as f64 / 4.0)),
                ("tag", PropValue::String(format!("qqqqtag{i}"))),
            ],
        ));
    }
    let mut edges = Vec::new();
    for i in 0..10 {
        edges.push(edge(
            &format!("dev:{i}"),
            "LINK",
            &format!("dev:{}", (i + 1) % 10),
            i,
        ));
        if i % 2 == 0 {
            edges.push(edge("site:s1", "HAS", &format!("dev:{i}"), 0));
        }
    }
    edges.push(edge("dev:0", "LINK", "dev:5", 9));
    edges.push(edge("dev:4", "SELF", "dev:4", 1));
    edges.push(edge("dev:3", "LINK", "ghost:a", 2));
    edges.push(edge("ghost:b", "LINK", "dev:8", 3));
    nodes.sort_by(|a, b| a.id.cmp(&b.id));
    edges.sort_by(|a, b| a.id.cmp(&b.id));
    (nodes, edges)
}

fn files(nodes: &[Node], edges: &[Edge]) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    let n = batches_to_ipc(&nodes_to_batch(nodes).unwrap()).unwrap();
    let e = batches_to_ipc(&edges_to_batch(edges).unwrap()).unwrap();
    let source = SliceSource { nodes, edges };
    let build = CsrBuild::from_source(&source).unwrap();
    let csr = write_csr(
        &build,
        &CsrIdentity {
            graph_version: 3,
            snapshot_id: SNAP,
            namespace: "lab",
            nodes_arrow_len: n.len() as u64,
            edges_arrow_len: e.len() as u64,
            nodes_arrow_digest: fsverity_digest(&n),
            edges_arrow_digest: fsverity_digest(&e),
        },
    )
    .unwrap();
    (csr, n, e)
}

fn viewed(csr: &[u8], n: &[u8], e: &[u8]) -> SessionGraph {
    let csr = CsrLayout::open(SnapshotBytes::heap_copy(csr), SNAP)
        .map_err(|err| err.into_eh(SNAP))
        .unwrap();
    let nodes = ArrowView::open(SnapshotBytes::heap_copy(n), TableKind::Nodes, SNAP).unwrap();
    let edges = ArrowView::open(SnapshotBytes::heap_copy(e), TableKind::Edges, SNAP).unwrap();
    SessionGraph::from_views(csr, nodes, edges).unwrap()
}

fn run(
    g: &SessionGraph,
    q: &str,
    params: &BTreeMap<String, Val>,
    visibility: ActiveFilter,
) -> Result<(Vec<String>, Vec<serde_json::Value>), String> {
    let opts = ExecOptions {
        visibility,
        ..ExecOptions::default()
    };
    let query = parse(q).map_err(|err| err.to_string())?;
    execute(g, &query, params, &opts)
        .map(|out| (out.columns.clone(), out.rows_json()))
        .map_err(|err| err.to_string())
}

const QUERIES: &[&str] = &[
    // Point lookups.
    "MATCH (n {id:'dev:3'}) RETURN n",
    "MATCH (n) WHERE n.id = 'dev:4' RETURN n.id, labels(n), properties(n), keys(n)",
    "MATCH (n {id:'nope'}) RETURN n",
    "MATCH ()-[r]->() WHERE r.w = 9 RETURN r, type(r), startNode(r).id, endNode(r).id",
    // Label scans and property filters.
    "MATCH (n:Device) RETURN n.id",
    "MATCH (n:Switch) RETURN n.id, n.rank",
    "MATCH (n:Device {site:'s1'}) RETURN n.id",
    "MATCH (n) WHERE n.rank >= 4 AND n.load < 2.0 RETURN n.id, n.load",
    "MATCH (n) WHERE n:Switch OR n.site = 's0' RETURN n.id",
    "MATCH (n) WHERE n.missing IS NULL RETURN count(n)",
    // One and two hops, both directions, typed and untyped.
    "MATCH (a {id:'dev:0'})-[r]->(b) RETURN r.w, b.id",
    "MATCH (a {id:'dev:0'})<-[r]-(b) RETURN r.w, b.id",
    "MATCH (a {id:'dev:4'})-[r]-(b) RETURN type(r), b.id",
    "MATCH (s:Site)-[:HAS]->(d)-[:LINK]->(e) RETURN s.id, d.id, e.id",
    "MATCH (a {id:'dev:2'})-[:LINK*1..3]->(x) RETURN x.id",
    "MATCH p = (a {id:'dev:1'})-[:LINK*2]->(x) RETURN p",
    // Shortest paths.
    "MATCH p = shortestPath((a {id:'dev:1'})-[*..10]->(b {id:'dev:9'})) RETURN p, length(p)",
    "MATCH p = shortestPath((a {id:'site:s1'})-[*..10]-(b {id:'dev:5'})) RETURN length(p)",
    "MATCH p = allShortestPaths((a {id:'dev:0'})-[:LINK*..10]->(b {id:'dev:6'})) RETURN p",
    // Aggregations, ORDER BY, LIMIT, SKIP, DISTINCT.
    "MATCH (n) RETURN labels(n)[0] AS l, count(*) AS c, sum(n.rank) AS s, avg(n.load) AS a ORDER BY l",
    "MATCH (n:Device) RETURN n.site AS site, collect(n.id) AS ids ORDER BY site",
    "MATCH (n) RETURN n.id ORDER BY n.rank DESC, n.id LIMIT 3",
    "MATCH (n) RETURN n.id ORDER BY n.id SKIP 2 LIMIT 4",
    "MATCH (a)-[:LINK]->(b) RETURN DISTINCT b.site ORDER BY b.site",
    "MATCH (a)-[r]->(b) RETURN max(r.w), min(r.w), count(DISTINCT type(r))",
    // OPTIONAL MATCH.
    "MATCH (n:Switch) OPTIONAL MATCH (n)-[:HAS]->(x) RETURN n.id, x.id ORDER BY n.id",
    "MATCH (n {id:'dev:9'}) OPTIONAL MATCH (n)<-[:HAS]-(s) RETURN n.id, s",
    // Dangling edges: edges to and from ids that are not nodes.
    "MATCH ()-[r:LINK]->() RETURN r.src, r.dst ORDER BY r.src, r.dst",
    "MATCH (a {id:'dev:3'})-[r]->(b) RETURN b.id",
    "MATCH (a)<-[r]-(b {id:'dev:8'}) RETURN a.id",
    "MATCH (a {id:'dev:8'})<-[r]-(b) RETURN b.id",
    // WITH pipelines and parameters.
    "MATCH (n:Device) WITH n.site AS s, count(*) AS c WHERE c > 2 RETURN s, c",
    "MATCH (n) WHERE n.rank = $rank RETURN n.id",
    "MATCH (n) WHERE n.id IN $ids RETURN n.id, n.tag",
];

#[test]
fn cypher_over_a_viewed_base_equals_cypher_over_an_owned_one() {
    let (nodes, edges) = elements();
    let (csr, n, e) = files(&nodes, &edges);
    let view = viewed(&csr, &n, &e);
    let owned = SessionGraph::from_lists(3, nodes, edges).unwrap();
    assert!(view.is_viewed());
    let params = BTreeMap::from([
        ("rank".to_string(), Val::from_json(&serde_json::json!(4))),
        (
            "ids".to_string(),
            Val::from_json(&serde_json::json!(["dev:1", "dev:7", "ghost:a"])),
        ),
    ]);
    let mut answered = 0;
    for q in QUERIES {
        for visibility in [
            ActiveFilter::Active,
            ActiveFilter::Any,
            ActiveFilter::Inactive,
        ] {
            let a = run(&view, q, &params, visibility);
            let b = run(&owned, q, &params, visibility);
            assert_eq!(a, b, "{q} ({visibility:?})");
            if visibility == ActiveFilter::Active && b.is_ok() {
                answered += 1;
            }
        }
    }
    // Equal errors prove little: nearly every statement must actually run.
    assert!(
        answered + 3 >= QUERIES.len(),
        "only {answered} of {} statements ran",
        QUERIES.len()
    );
}

#[test]
fn updating_statements_on_a_viewed_base_change_nothing() {
    let (nodes, edges) = elements();
    let (csr, n, e) = files(&nodes, &edges);
    let view = viewed(&csr, &n, &e);
    let owned = SessionGraph::from_lists(3, nodes, edges).unwrap();
    // `execute` never writes: it returns the net changes. They are the same on both.
    for q in [
        "MATCH (n {id:'dev:1'}) SET n.rank = 100 RETURN n.rank",
        "CREATE (x:Device {id:'dev:new'}) RETURN x.id",
        "MATCH (n {id:'dev:2'}) DETACH DELETE n",
        "MERGE (n:Device {id:'dev:3'}) RETURN n.id",
    ] {
        let parsed = parse(q).unwrap();
        let opts = ExecOptions::default();
        let a = execute(&view, &parsed, &BTreeMap::new(), &opts).map(|o| o.rows_json());
        let b = execute(&owned, &parsed, &BTreeMap::new(), &opts).map(|o| o.rows_json());
        assert_eq!(a, b, "{q}");
    }
    assert_eq!(
        view.node("dev:1").unwrap().unwrap().prop("rank").unwrap(),
        Some(PropValue::Int(1))
    );
    assert!(view.node("dev:new").unwrap().is_none());
}

#[test]
fn damaged_viewed_bytes_are_storage_errors() {
    let (nodes, edges) = elements();
    let (csr, mut n, e) = files(&nodes, &edges);
    let needle = b"qqqqtag5";
    let pos = n
        .windows(needle.len())
        .position(|w| w == needle)
        .expect("property bytes present");
    n[pos + 3] = b'"';
    let view = viewed(&csr, &n, &e);
    for q in [
        "MATCH (n {id:'dev:5'}) RETURN n.tag",
        "MATCH (n {id:'dev:5'}) RETURN n",
        "MATCH (n:Device) WHERE n.rank > 0 RETURN n.id",
        "MATCH (a {id:'dev:4'})-[:LINK]->(b) RETURN properties(b)",
    ] {
        let err = execute(
            &view,
            &parse(q).unwrap(),
            &BTreeMap::new(),
            &ExecOptions::default(),
        )
        .unwrap_err();
        assert_eq!(err.kind, ErrorKind::Storage, "{q}: {err}");
        assert!(err.message.contains("damaged"), "{q}: {err}");
        let eh: EhError = err.into();
        assert_eq!(eh.code, ErrorCode::Unavailable);
        assert_eq!(kind_of_message(&eh.message), Some(ErrorKind::Storage));
    }
    assert_eq!(ErrorKind::Storage.as_str(), "storage");
    assert_eq!(
        ErrorKind::Storage.neo4j_code(),
        "Neo.DatabaseError.General.UnknownError"
    );
    // Statements that never touch the damaged value still run.
    let out = execute(
        &view,
        &parse("MATCH (n {id:'dev:4'}) RETURN n.id, n.rank").unwrap(),
        &BTreeMap::new(),
        &ExecOptions::default(),
    )
    .unwrap();
    assert_eq!(out.rows_json(), vec![serde_json::json!(["dev:4", 4])]);
}
