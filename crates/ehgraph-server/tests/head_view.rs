//! The cached head view advances per commit instead of being rebuilt
//! (noetl/ehgraph#36). Real server stack: config, store on disk, router.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use ehgraph::EhGraph;
use ehgraph_server::{boot, Config};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use tower::ServiceExt;

struct Harness {
    app: axum::Router,
    graph: EhGraph,
    _dir: tempfile::TempDir,
}

async fn harness_with(extra: &str) -> Harness {
    let dir = tempfile::tempdir().unwrap();
    let config_path = dir.path().join("ehgraph.toml");
    std::fs::write(
        &config_path,
        format!(
            r#"
instance_id = "ehgraph-test"
domain = "test"
data_dir = "{data}"
backup_prefix = "{backup}"
listen = "127.0.0.1:9"
role = "primary"
build = "test"
backup_interval_s = 0
{extra}

[auth]
mode = "bearer"

[[auth.grants]]
token = "lab-writer"
principal = "fixture"
namespace = "lab"
read = true
write = true
"#,
            data = dir.path().join("data").display(),
            backup = dir.path().join("backup").display(),
        ),
    )
    .unwrap();
    let running = boot(Config::load(&config_path).unwrap()).unwrap();
    Harness {
        app: running.router,
        graph: running.graph,
        _dir: dir,
    }
}

async fn harness() -> Harness {
    harness_with("").await
}

async fn tool(app: &axum::Router, name: &str, body: Value) -> (StatusCode, Value) {
    let request = Request::builder()
        .method("POST")
        .uri(format!("/v1/tools/{name}"))
        .header("content-type", "application/json")
        .header("authorization", "Bearer lab-writer")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn ok(app: &axum::Router, name: &str, body: Value) -> Value {
    let (status, out) = tool(app, name, body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{name} {body}: {out}");
    out
}

async fn cypher(app: &axum::Router, query: &str, params: Value) -> Value {
    ok(
        app,
        "graph.cypher",
        json!({"namespace": "lab", "query": query, "params": params}),
    )
    .await
}

async fn rows(app: &axum::Router, query: &str, params: Value) -> Vec<Value> {
    cypher(app, query, params).await["data"]["rows"]
        .as_array()
        .unwrap()
        .clone()
}

async fn upsert(app: &axum::Router, nodes: Value, edges: Value) -> u64 {
    let out = ok(
        app,
        "graph.upsert",
        json!({"namespace": "lab", "source": "fixture", "execution_id": "x",
               "nodes": nodes, "edges": edges}),
    )
    .await;
    out["data"]["graph_version"].as_u64().unwrap()
}

async fn deactivate(app: &axum::Router, ids: Value) -> u64 {
    let out = ok(
        app,
        "graph.deactivate",
        json!({"namespace": "lab", "execution_id": "x", "ids": ids}),
    )
    .await;
    out["data"]["graph_version"].as_u64().unwrap()
}

/// `(rebuilds, advances, cached bytes)` from the metrics text.
fn counters(graph: &EhGraph) -> (u64, u64, u64) {
    let text = graph.metrics_text();
    let value = |name: &str| -> u64 {
        text.lines()
            .find(|l| l.starts_with(name))
            .and_then(|l| l.rsplit(' ').next())
            .and_then(|v| v.parse().ok())
            .unwrap_or_else(|| panic!("{name} missing from metrics:\n{text}"))
    };
    (
        value("ehgraph_head_view_rebuilds_total{"),
        value("ehgraph_head_view_advances_total{"),
        value("ehgraph_head_view_bytes{"),
    )
}

/// `ehgraph_recent_commits_bytes` from the metrics text.
fn ring_bytes(graph: &EhGraph) -> u64 {
    let text = graph.metrics_text();
    text.lines()
        .find(|l| l.starts_with("ehgraph_recent_commits_bytes{"))
        .and_then(|l| l.rsplit(' ').next())
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("ehgraph_recent_commits_bytes missing:\n{text}"))
}

#[tokio::test]
async fn cypher_writes_advance_the_view_instead_of_rebuilding_it() {
    let h = harness().await;
    let app = &h.app;
    cypher(app, "CREATE (:Counter {id: 'c', n: 0})", json!({})).await;
    rows(app, "MATCH (c:Counter) RETURN c.n", json!({})).await;
    let (rebuilds, advances, _) = counters(&h.graph);
    // Many writes to the same element: the delta stays one element, so no rebuild.
    for i in 1..=300 {
        let out = cypher(
            app,
            "MATCH (c:Counter {id: 'c'}) SET c.n = c.n + 1 RETURN c.n",
            json!({}),
        )
        .await;
        assert_eq!(out["data"]["rows"], json!([[i]]));
        let version = out["graph_version"].as_u64().unwrap();
        let read = cypher(app, "MATCH (c:Counter {id: 'c'}) RETURN c.n", json!({})).await;
        assert_eq!(read["data"]["rows"], json!([[i]]), "read after write #{i}");
        assert_eq!(read["graph_version"].as_u64().unwrap(), version);
    }
    let (rebuilds_after, advances_after, bytes) = counters(&h.graph);
    assert_eq!(rebuilds_after, rebuilds, "no full rebuild over 300 writes");
    assert!(
        advances_after >= advances + 300,
        "{advances} -> {advances_after}"
    );
    assert!(bytes > 0, "the advanced view is cached");
    assert!(
        ring_bytes(&h.graph) > 0,
        "a cached namespace keeps its commits"
    );

    // Many distinct new elements cross the delta limit (256 for a small graph)
    // once: exactly one rebuild, then advancing resumes on the new base.
    for i in 0..300 {
        cypher(
            app,
            "CREATE (:Item {id: $id})",
            json!({"id": format!("i{i}")}),
        )
        .await;
    }
    assert_eq!(
        rows(app, "MATCH (x:Item) RETURN count(x)", json!({})).await,
        vec![json!([300])]
    );
    let (rebuilds_end, _, _) = counters(&h.graph);
    assert_eq!(rebuilds_end, rebuilds + 1);
}

#[tokio::test]
async fn upsert_and_deactivate_are_visible_to_the_next_cypher_read() {
    let h = harness().await;
    let app = &h.app;
    upsert(
        app,
        json!([{"id": "a", "type": "N"}, {"id": "b", "type": "N"}, {"id": "c", "type": "N"}]),
        json!([{"id": "ab", "src": "a", "dst": "b", "type": "R"},
               {"id": "bc", "src": "b", "dst": "c", "type": "R"}]),
    )
    .await;
    assert_eq!(
        rows(app, "MATCH (n:N) RETURN count(n)", json!({})).await,
        vec![json!([3])]
    );
    for i in 0..20 {
        let id = format!("u{i}");
        let version = upsert(
            app,
            json!([{"id": id, "type": "N", "props": {"i": i}}]),
            json!([]),
        )
        .await;
        let out = cypher(app, "MATCH (n:N {id: $id}) RETURN n.i", json!({"id": id})).await;
        assert_eq!(out["data"]["rows"], json!([[i]]));
        assert_eq!(out["graph_version"].as_u64().unwrap(), version);
    }
    let path = ok(
        app,
        "graph.path",
        json!({"namespace": "lab", "src": "a", "dst": "c"}),
    )
    .await;
    assert_eq!(path["data"]["nodes"], json!(["a", "b", "c"]));

    let version = deactivate(app, json!(["b"])).await;
    let out = cypher(app, "MATCH (n:N {id: 'b'}) RETURN n", json!({})).await;
    assert_eq!(out["data"]["rows"], json!([]));
    assert_eq!(out["graph_version"].as_u64().unwrap(), version);
    assert_eq!(
        rows(app, "MATCH (x)-[r:R]->(y) RETURN r.id", json!({})).await,
        Vec::<Value>::new(),
        "edges at an inactive node are not traversable"
    );
    let path = ok(
        app,
        "graph.path",
        json!({"namespace": "lab", "src": "a", "dst": "c"}),
    )
    .await;
    assert_eq!(path["data"]["found"], json!(false));
    let sub = ok(
        app,
        "graph.subgraph",
        json!({"namespace": "lab", "seeds": ["a"], "k": 3}),
    )
    .await;
    assert_eq!(sub["data"]["nodes"].as_array().unwrap().len(), 1);
    let (status, _) = tool(
        app,
        "graph.neighbors",
        json!({"namespace": "lab", "node_id": "b"}),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let neighbors = ok(
        app,
        "graph.neighbors",
        json!({"namespace": "lab", "node_id": "a"}),
    )
    .await;
    assert_eq!(neighbors["data"]["edges"], json!([]));

    // An explicit-id edge moved to new endpoints.
    upsert(
        app,
        json!([]),
        json!([{"id": "ab", "src": "a", "dst": "c", "type": "R"}]),
    )
    .await;
    assert_eq!(
        rows(
            app,
            "MATCH (x)-[r:R]->(y) RETURN x.id, r.id, y.id",
            json!({})
        )
        .await,
        vec![json!(["a", "ab", "c"])]
    );
    deactivate(app, json!(["ab"])).await;
    assert_eq!(
        rows(app, "MATCH ()-[r]->() RETURN count(r)", json!({})).await,
        vec![json!([0])]
    );
}

#[tokio::test]
async fn match_set_right_after_an_upsert_is_not_a_silent_no_op() {
    let h = harness().await;
    let app = &h.app;
    upsert(app, json!([{"id": "seed", "type": "T"}]), json!([])).await;
    rows(app, "MATCH (n) RETURN count(n)", json!({})).await; // cache a view
    for i in 0..25 {
        let id = format!("t{i}");
        upsert(
            app,
            json!([{"id": id, "type": "T", "props": {"v": 0}}]),
            json!([]),
        )
        .await;
        let out = cypher(
            app,
            "MATCH (n:T {id: $id}) SET n.v = $v RETURN n.v",
            json!({"id": id, "v": i + 1}),
        )
        .await;
        assert_eq!(out["data"]["rows"], json!([[i + 1]]), "{id}: {out}");
        assert_eq!(out["data"]["stats"]["properties_set"], json!(1));
        let node = ok(app, "graph.node", json!({"namespace": "lab", "id": id})).await;
        assert_eq!(node["data"]["props"]["v"], json!(i + 1));
    }
}

/// Reads over the advanced head view equal the same reads over a session, which
/// is always a fresh full build at that version. Cypher has no ORDER BY here, so
/// row order (scan and adjacency order) is compared too.
#[tokio::test]
async fn advanced_head_reads_match_a_fresh_session() {
    let h = harness().await;
    let app = &h.app;
    let nodes: Vec<Value> = (0..30)
        .map(|i| json!({"id": format!("n{i:02}"), "type": (["A", "B"][i % 2]), "props": {"v": i % 4}}))
        .collect();
    let edges: Vec<Value> = (0..40)
        .map(|i| {
            json!({"id": format!("e{i:02}"), "src": format!("n{:02}", i % 30),
                        "dst": format!("n{:02}", (i * 7 + 3) % 30), "type": (["R", "S"][i % 2])})
        })
        .collect();
    upsert(app, json!(nodes), json!(edges)).await;
    rows(app, "MATCH (n) RETURN count(n)", json!({})).await; // cache the base
    let (rebuilds, _, _) = counters(&h.graph);

    cypher(
        app,
        "CREATE (:A {id: 'n99', v: 1})-[:R {id: 'new1'}]->(:B {id: 'n98'})",
        json!({}),
    )
    .await;
    cypher(
        app,
        "MATCH (n:A {id: 'n04'}) SET n.v = 9, n.w = true",
        json!({}),
    )
    .await;
    cypher(app, "MATCH (n {id: 'n06'}) REMOVE n.v", json!({})).await;
    cypher(app, "MATCH (n {id: 'n08'}) SET n = {z: 1}", json!({})).await;
    cypher(app, "MATCH (n {id: 'n10'}) DETACH DELETE n", json!({})).await;
    cypher(app, "MATCH ()-[r {id: 'e05'}]->() DELETE r", json!({})).await;
    upsert(app, json!([{"id": "n12", "type": "C"}]), json!([])).await; // relabel
    upsert(
        app,
        json!([]),
        json!([{"id": "e07", "src": "n01", "dst": "n02", "type": "S"}]),
    )
    .await; // move
    upsert(
        app,
        json!([]),
        json!([{"id": "e05", "src": "n03", "dst": "n05", "type": "R"}]),
    )
    .await; // reactivate + move
    deactivate(app, json!(["n14"])).await; // edges stay active, endpoint inactive
    cypher(
        app,
        "MATCH (a {id: 'n00'}), (b {id: 'n99'}) CREATE (a)-[:S]->(b)",
        json!({}),
    )
    .await;

    let session = ok(
        app,
        "graph.session.open",
        json!({"namespace": "lab", "owner": "t"}),
    )
    .await;
    let sid = session["data"]["graph_session_id"]
        .as_str()
        .unwrap()
        .to_string();
    for query in [
        "MATCH (n) RETURN n",
        "MATCH (n:A) RETURN n.id, n.v",
        "MATCH (n:C) RETURN n.id",
        "MATCH (a)-[r]->(b) RETURN a.id, r.id, b.id",
        "MATCH (a)<-[r]-(b) RETURN a.id, r.id, b.id",
        "MATCH (a {id: 'n01'})-[*1..3]->(b) RETURN b.id",
        "MATCH p = shortestPath((a {id: 'n00'})-[*]->(b {id: 'n05'})) RETURN p",
        "MATCH (n) WHERE n.v = 1 RETURN n.id",
    ] {
        let head = cypher(app, query, json!({})).await;
        let fresh = ok(
            app,
            "graph.cypher",
            json!({"namespace": "lab", "query": query, "graph_session_id": sid}),
        )
        .await;
        assert_eq!(head["graph_version"], fresh["graph_version"], "{query}");
        assert_eq!(head["data"]["rows"], fresh["data"]["rows"], "{query}");
    }
    for (tool_name, args) in [
        ("graph.query", json!({"limit": 1000})),
        ("graph.query", json!({"type": "A", "active": "any"})),
        (
            "graph.neighbors",
            json!({"node_id": "n01", "direction": "both"}),
        ),
        ("graph.neighbors", json!({"node_id": "n00"})),
        ("graph.subgraph", json!({"seeds": ["n00", "n03"], "k": 3})),
        ("graph.path", json!({"src": "n00", "dst": "n98"})),
    ] {
        let mut head_args = args.clone();
        head_args["namespace"] = json!("lab");
        let mut session_args = head_args.clone();
        session_args["graph_session_id"] = json!(sid);
        let head = ok(app, tool_name, head_args).await;
        let fresh = ok(app, tool_name, session_args).await;
        assert_eq!(head["data"], fresh["data"], "{tool_name} {args}");
    }
    let (rebuilds_after, _, _) = counters(&h.graph);
    // None of the writes above reactivates a node, so every one was patched in.
    assert_eq!(
        rebuilds_after, rebuilds,
        "reads were served by advanced views"
    );
}

#[tokio::test]
async fn an_explicit_transaction_keeps_its_snapshot_while_head_advances() {
    let h = harness().await;
    let app = &h.app;
    cypher(
        app,
        "CREATE (:Acct {id: 'a', n: 1}), (:Acct {id: 'b', n: 1})",
        json!({}),
    )
    .await;
    let begin = ok(app, "graph.tx.begin", json!({"namespace": "lab"})).await;
    let tx = begin["data"]["tx_id"].as_str().unwrap().to_string();
    let snapshot = begin["data"]["graph_version"].as_u64().unwrap();
    let run = |q: &'static str| {
        let tx = tx.clone();
        async move {
            let out = ok(app, "graph.tx.run", json!({"tx_id": tx, "query": q})).await;
            (
                out["graph_version"].as_u64().unwrap(),
                out["data"]["rows"].clone(),
            )
        }
    };
    assert_eq!(
        run("MATCH (x:Acct {id: 'a'}) RETURN x.n").await,
        (snapshot, json!([[1]]))
    );
    for i in 0..30 {
        cypher(
            app,
            "MATCH (x:Acct {id: 'b'}) SET x.n = $n",
            json!({"n": i + 2}),
        )
        .await;
        cypher(
            app,
            "CREATE (:Other {id: $id})",
            json!({"id": format!("o{i}")}),
        )
        .await;
        rows(app, "MATCH (x:Acct) RETURN x.n", json!({})).await;
    }
    // Still the snapshot: neither the outside SETs nor the CREATEs are visible.
    assert_eq!(
        run("MATCH (x:Acct {id: 'b'}) RETURN x.n").await,
        (snapshot, json!([[1]]))
    );
    assert_eq!(
        run("MATCH (o:Other) RETURN count(o)").await,
        (snapshot, json!([[0]]))
    );
    // Writing what changed outside is a conflict; nothing is written.
    run("MATCH (x:Acct {id: 'b'}) SET x.n = 100").await;
    let (status, out) = tool(app, "graph.tx.commit", json!({"tx_id": tx})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{out}");
    assert_eq!(out["error"]["code"], "VERSION_CONFLICT");
    assert_eq!(
        rows(app, "MATCH (x:Acct {id: 'b'}) RETURN x.n", json!({})).await,
        vec![json!([31])]
    );
}

/// A transaction that expanded a node's adjacency conflicts with a concurrent
/// commit that moves an edge **away** from that node: the edge's new image no
/// longer names the node, only its snapshot image does.
#[tokio::test]
async fn moving_an_edge_away_from_a_read_node_is_a_conflict() {
    let h = harness().await;
    let app = &h.app;
    upsert(
        app,
        json!([{"id": "gw", "type": "Gateway"}, {"id": "ap1", "type": "AP"}, {"id": "ap2", "type": "AP"}]),
        json!([{"id": "link", "src": "gw", "dst": "ap1", "type": "SERVES"}]),
    )
    .await;
    let begin = ok(app, "graph.tx.begin", json!({"namespace": "lab"})).await;
    let tx = begin["data"]["tx_id"].as_str().unwrap().to_string();
    let out = ok(
        app,
        "graph.tx.run",
        json!({"tx_id": tx, "query": "MATCH (g:Gateway {id: 'gw'}) OPTIONAL MATCH (g)-[r]->() WITH g, count(r) AS n SET g.links = n RETURN n"}),
    )
    .await;
    assert_eq!(out["data"]["rows"], json!([[1]]));
    // Elsewhere: the link now leaves ap2, not gw.
    upsert(
        app,
        json!([]),
        json!([{"id": "link", "src": "ap2", "dst": "ap1", "type": "SERVES"}]),
    )
    .await;
    let (status, out) = tool(app, "graph.tx.commit", json!({"tx_id": tx})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{out}");
    assert_eq!(out["error"]["code"], "VERSION_CONFLICT");
    assert_eq!(
        rows(app, "MATCH (g:Gateway) RETURN g.links", json!({})).await,
        vec![json!([null])]
    );
    // Auto-commit re-runs on the new head and succeeds with the right count.
    let out = cypher(
        app,
        "MATCH (g:Gateway {id: 'gw'}) OPTIONAL MATCH (g)-[r]->() WITH g, count(r) AS n SET g.links = n RETURN n",
        json!({}),
    )
    .await;
    assert_eq!(out["data"]["rows"], json!([[0]]));
}

/// An edge hidden from a read adjacency because its other endpoint is inactive
/// becomes traversable when a concurrent commit reactivates that endpoint, though
/// the edge itself does not change: a write based on the old count conflicts.
#[tokio::test]
async fn reactivating_an_endpoint_of_a_read_adjacency_is_a_conflict() {
    let h = harness().await;
    let app = &h.app;
    upsert(
        app,
        json!([{"id": "a", "type": "Hub"}, {"id": "b", "type": "Leaf"}]),
        json!([{"id": "ab", "src": "a", "dst": "b", "type": "R"}]),
    )
    .await;
    deactivate(app, json!(["b"])).await;
    let query = "MATCH (a:Hub {id: 'a'}) OPTIONAL MATCH (a)-[r]->() WITH a, count(r) AS n SET a.links = n RETURN n";
    let begin = ok(app, "graph.tx.begin", json!({"namespace": "lab"})).await;
    let tx = begin["data"]["tx_id"].as_str().unwrap().to_string();
    let out = ok(app, "graph.tx.run", json!({"tx_id": tx, "query": query})).await;
    assert_eq!(out["data"]["rows"], json!([[0]]));
    // Elsewhere: b comes back; `ab` (unchanged) is traversable again.
    upsert(app, json!([{"id": "b", "type": "Leaf"}]), json!([])).await;
    let (status, out) = tool(app, "graph.tx.commit", json!({"tx_id": tx})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{out}");
    assert_eq!(out["error"]["code"], "VERSION_CONFLICT");
    assert_eq!(
        rows(app, "MATCH (a:Hub) RETURN a.links", json!({})).await,
        vec![json!([null])]
    );
    let out = cypher(app, query, json!({})).await;
    assert_eq!(out["data"]["rows"], json!([[1]]));

    // Incoming side: `xc` is hidden from c's in-adjacency while x is inactive.
    upsert(
        app,
        json!([{"id": "c", "type": "Sink"}, {"id": "x", "type": "Leaf"}]),
        json!([{"id": "xc", "src": "x", "dst": "c", "type": "R"}]),
    )
    .await;
    deactivate(app, json!(["x"])).await;
    let query = "MATCH (c:Sink {id: 'c'}) OPTIONAL MATCH (c)<-[r]-() WITH c, count(r) AS n SET c.links = n RETURN n";
    let begin = ok(app, "graph.tx.begin", json!({"namespace": "lab"})).await;
    let tx = begin["data"]["tx_id"].as_str().unwrap().to_string();
    let out = ok(app, "graph.tx.run", json!({"tx_id": tx, "query": query})).await;
    assert_eq!(out["data"]["rows"], json!([[0]]));
    upsert(app, json!([{"id": "x", "type": "Leaf"}]), json!([])).await;
    let (status, out) = tool(app, "graph.tx.commit", json!({"tx_id": tx})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{out}");
    assert_eq!(out["error"]["code"], "VERSION_CONFLICT");
}

/// Activating a node that no read adjacency can reach does not conflict.
#[tokio::test]
async fn reactivating_an_unrelated_node_does_not_conflict() {
    let h = harness().await;
    let app = &h.app;
    upsert(
        app,
        json!([{"id": "a", "type": "Hub"}, {"id": "b", "type": "Leaf"}, {"id": "z", "type": "Leaf"}]),
        json!([{"id": "ab", "src": "a", "dst": "b", "type": "R"}]),
    )
    .await;
    deactivate(app, json!(["z"])).await;
    let begin = ok(app, "graph.tx.begin", json!({"namespace": "lab"})).await;
    let tx = begin["data"]["tx_id"].as_str().unwrap().to_string();
    ok(
        app,
        "graph.tx.run",
        json!({"tx_id": tx, "query": "MATCH (a:Hub {id: 'a'}) OPTIONAL MATCH (a)-[r]->() WITH a, count(r) AS n SET a.links = n RETURN n"}),
    )
    .await;
    upsert(app, json!([{"id": "z", "type": "Leaf"}]), json!([])).await;
    let (status, out) = tool(app, "graph.tx.commit", json!({"tx_id": tx})).await;
    assert_eq!(status, StatusCode::OK, "{out}");
}

#[tokio::test]
async fn a_view_over_the_per_session_budget_is_served_but_not_cached() {
    let h = harness_with("\n[budgets]\nper_session_bytes = 1\nglobal_bytes = 1048576\n").await;
    let app = &h.app;
    cypher(app, "CREATE (:T {id: 'a', n: 0})", json!({})).await;
    let (before, _, _) = counters(&h.graph);
    for i in 1..=5 {
        cypher(app, "MATCH (t:T {id: 'a'}) SET t.n = $n", json!({"n": i})).await;
        assert_eq!(
            rows(app, "MATCH (t:T) RETURN t.n", json!({})).await,
            vec![json!([i])]
        );
    }
    let (after, _, bytes) = counters(&h.graph);
    assert_eq!(bytes, 0, "nothing over the budget is cached");
    assert_eq!(
        ring_bytes(&h.graph),
        0,
        "no recent commits are kept for a namespace with no cached view"
    );
    assert!(
        after >= before + 10,
        "every write and read rebuilt: {before} -> {after}"
    );
}

/// A label scan conflicts with a concurrent relabel **out of** that label (the
/// node's new image no longer carries the scanned label).
#[tokio::test]
async fn relabelling_a_node_out_of_a_scanned_label_is_a_conflict() {
    let h = harness().await;
    let app = &h.app;
    upsert(
        app,
        json!([{"id": "x", "type": "A"}, {"id": "y", "type": "A"}]),
        json!([]),
    )
    .await;
    let begin = ok(app, "graph.tx.begin", json!({"namespace": "lab"})).await;
    let tx = begin["data"]["tx_id"].as_str().unwrap().to_string();
    let out = ok(
        app,
        "graph.tx.run",
        json!({"tx_id": tx, "query": "MATCH (n:A) WITH count(n) AS c CREATE (:Summary {id: 's', a: c}) RETURN c"}),
    )
    .await;
    assert_eq!(out["data"]["rows"], json!([[2]]));
    upsert(app, json!([{"id": "y", "type": "B"}]), json!([])).await;
    let (status, out) = tool(app, "graph.tx.commit", json!({"tx_id": tx})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{out}");
    assert!(rows(app, "MATCH (s:Summary) RETURN s", json!({}))
        .await
        .is_empty());
}
