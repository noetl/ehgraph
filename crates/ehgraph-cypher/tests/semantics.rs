//! Semantics of the openCypher subset over an in-memory view (no server).
//!
//! Every statement runs over each session-graph backing of the same graph (codex
//! review r1, P2#6): an owned base, a viewed heap image and a viewed mapping of a
//! v3 snapshot directory, and each of the three again as an older snapshot
//! advanced to the same version through a delta. All of them must return the same
//! columns, the same rows in the same order, the same errors and the same net
//! changes.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::OnceLock;
use std::time::Duration;

use ehgraph_core::{
    ChangeBatch, Edge, EdgeInput, Node, NodeInput, PropValue, Scope, StoredOp, WriteRequest,
};
use ehgraph_cypher::{execute, parse, ExecOptions, Query, Val};
use ehgraph_memory::SessionGraph;
use ehgraph_store::{
    ExpectedSnapshot, ImmutableDir, MaterializedGraph, ReadOnlyBudget, ReadOnlyOptions,
    SnapshotBacking, SnapshotFiles, Store, StoreConfig,
};
use serde_json::{json, Value};

const NS: &str = "lab";

fn node(id: &str, t: &str, props: &[(&str, PropValue)]) -> Node {
    Node {
        id: id.into(),
        type_name: t.into(),
        props: props
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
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

fn edge(src: &str, t: &str, dst: &str) -> Edge {
    Edge {
        id: ehgraph_core::default_edge_id(src, t, dst, None),
        src: src.into(),
        dst: dst.into(),
        type_name: t.into(),
        props: BTreeMap::new(),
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

// ---------------------------------------------------------------------------
// The graph under test, over every backing

/// One session graph of the test graph and how it is held.
struct Backing {
    name: &'static str,
    graph: SessionGraph,
}

fn input_node(id: &str, t: &str, props: &[(&str, PropValue)]) -> NodeInput {
    NodeInput {
        id: id.into(),
        type_name: t.into(),
        props: props
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
        origin: None,
        first_seen: None,
        last_seen: None,
    }
}

fn input_edge(src: &str, t: &str, dst: &str) -> EdgeInput {
    EdgeInput {
        id: None,
        src: src.into(),
        dst: dst.into(),
        type_name: t.into(),
        props: BTreeMap::new(),
        origin: None,
        first_seen: None,
        last_seen: None,
    }
}

fn write(store: &Store, nodes: Vec<NodeInput>, edges: Vec<EdgeInput>) {
    store
        .upsert(WriteRequest {
            namespace: NS.into(),
            nodes,
            edges,
            idempotency_key: None,
            source: "t".into(),
            execution_id: "t".into(),
            ts_ms: 1,
        })
        .unwrap();
}

/// The session graphs of a snapshot's heap image and of its mapping. The directory
/// is copied first (fresh inodes: no fs-verity, so `open_dir` reads it into the
/// heap).
fn opened(data: &Path, copies: &Path, snapshot_id: &str) -> (SessionGraph, SessionGraph) {
    let source = data
        .join("namespaces")
        .join(NS)
        .join("snapshots")
        .join(snapshot_id);
    let dir = copies.join(snapshot_id);
    fs::create_dir_all(&dir).unwrap();
    for entry in fs::read_dir(&source).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), dir.join(entry.file_name())).unwrap();
    }
    let expect = ExpectedSnapshot {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    let o = ReadOnlyOptions::new(ReadOnlyBudget::unlimited());
    let heap = SnapshotFiles::open_dir(&dir, &expect, &o).unwrap();
    assert!(matches!(heap.backing(), SnapshotBacking::Heap(_)));
    // SAFETY: a private copy in this test's temp dir that nothing writes; removing
    // the directory later only unlinks the mapped files.
    let immutable = unsafe { ImmutableDir::assert(&dir) };
    let mapped = SnapshotFiles::open_dir_mapped(immutable, &expect, &o).unwrap();
    assert!(matches!(mapped.backing(), SnapshotBacking::Mapped(_)));
    (
        SessionGraph::from_snapshot_files(heap).unwrap(),
        SessionGraph::from_snapshot_files(mapped).unwrap(),
    )
}

/// a -> b -> c -> a (a cycle), plus a self-loop on c, over every backing.
///
/// Version 1 has c without its property and without its outgoing edges; version 2
/// adds them. The "+ delta" backings are version-1 snapshots advanced to version 2,
/// so c, its property and its adjacency are read through the delta.
fn backings() -> &'static [Backing] {
    static ALL: OnceLock<Vec<Backing>> = OnceLock::new();
    ALL.get_or_init(|| {
        let data = tempfile::tempdir().unwrap();
        let copies = tempfile::tempdir().unwrap();
        let mut cfg = StoreConfig::for_tests(data.path().to_path_buf());
        cfg.seal_max_age = Duration::ZERO;
        let store = Store::open(cfg).unwrap();
        write(
            &store,
            vec![
                input_node("a", "N", &[("v", PropValue::Int(1))]),
                input_node("b", "N", &[("v", PropValue::Int(2))]),
                input_node("c", "M", &[]),
            ],
            vec![input_edge("a", "R", "b"), input_edge("b", "R", "c")],
        );
        let v1 = store.create_snapshot(NS, &Scope::Full).unwrap();
        store.track_recent_commits(NS, true).unwrap();
        write(
            &store,
            vec![input_node("c", "M", &[("v", PropValue::Float(2.5))])],
            vec![input_edge("c", "R", "a"), input_edge("c", "SELF", "c")],
        );
        let v2 = store.create_snapshot(NS, &Scope::Full).unwrap();
        let (head, batches) = store
            .changes_since(NS, v1.graph_version)
            .unwrap()
            .expect("the commits after version 1 are kept");
        assert_eq!(head, v2.graph_version);

        let owned = |id: &str| {
            SessionGraph::from_materialized(&store.load_snapshot(NS, id).unwrap()).unwrap()
        };
        let advanced = |base: SessionGraph| {
            let next = base.advance(&batches, 1 << 20).expect("advanced");
            assert_eq!(next.version, v2.graph_version);
            assert!(next.delta_len() > 0, "read through a delta");
            next
        };
        let (heap, mapped) = opened(data.path(), copies.path(), &v2.snapshot_id);
        let (old_heap, old_mapped) = opened(data.path(), copies.path(), &v1.snapshot_id);
        let all = vec![
            Backing {
                name: "owned",
                graph: owned(&v2.snapshot_id),
            },
            Backing {
                name: "heap",
                graph: heap,
            },
            Backing {
                name: "mapped",
                graph: mapped,
            },
            Backing {
                name: "owned + delta",
                graph: advanced(owned(&v1.snapshot_id)),
            },
            Backing {
                name: "heap + delta",
                graph: advanced(old_heap),
            },
            Backing {
                name: "mapped + delta",
                graph: advanced(old_mapped),
            },
        ];
        for b in &all {
            assert_eq!(b.graph.version, v2.graph_version, "{}", b.name);
            assert_eq!(
                b.graph.is_viewed(),
                !b.name.starts_with("owned"),
                "{}",
                b.name
            );
        }
        all
    })
}

fn parsed(q: &str) -> Query {
    parse(q).unwrap_or_else(|e| panic!("{q}: {e}"))
}

/// `q` over one backing: its columns and rows, or its error.
fn answer(b: &Backing, query: &Query) -> Result<(Vec<String>, Vec<Value>), String> {
    execute(&b.graph, query, &BTreeMap::new(), &ExecOptions::default())
        .map(|out| (out.columns.clone(), out.rows_json()))
        .map_err(|e| e.to_string())
}

/// `q` over every backing; all must give the same answer (rows in the same order,
/// or the same error), which is returned.
fn answer_all(q: &str, query: &Query) -> Result<(Vec<String>, Vec<Value>), String> {
    let all = backings();
    let want = answer(&all[0], query);
    for b in &all[1..] {
        assert_eq!(
            answer(b, query),
            want,
            "{q}: {} differs from {}",
            b.name,
            all[0].name
        );
    }
    want
}

fn run(q: &str) -> Vec<Value> {
    answer_all(q, &parsed(q))
        .unwrap_or_else(|e| panic!("{q}: {e}"))
        .1
}

fn err(q: &str) -> String {
    match parse(q) {
        Err(e) => e.to_string(),
        Ok(query) => match answer_all(q, &query) {
            Err(e) => e,
            Ok(_) => panic!("{q} should fail"),
        },
    }
}

#[test]
fn every_backing_holds_the_same_graph() {
    for b in backings() {
        assert_eq!(
            (b.graph.node_count(), b.graph.edge_count()),
            (3, 4),
            "{}",
            b.name
        );
    }
    assert_eq!(
        run("MATCH (n) RETURN n.id, labels(n), properties(n) ORDER BY n.id"),
        vec![
            json!(["a", ["N"], {"v": 1}]),
            json!(["b", ["N"], {"v": 2}]),
            json!(["c", ["M"], {"v": 2.5}]),
        ]
    );
    // Unordered scans and expansions come back in the same order on every backing.
    run("MATCH (n) RETURN n.id");
    run("MATCH (a)-[r]->(b) RETURN a.id, type(r), b.id");
    run("MATCH (a)-[r]-(b) RETURN a.id, r, b.id");
    run("MATCH p = (a {id:'a'})-[*]-(b) RETURN p");
}

#[test]
fn parses_comments_backticks_case_insensitive_keywords() {
    let got = run("match (`n`:N) // comment\n /* block */ where n.v = 1 return n.v as `the value`");
    assert_eq!(got, vec![json!([1])]);
}

#[test]
fn variable_length_bounds_and_trail_semantics() {
    // Exactly the cycle from a back to a: 3 hops, no edge reused.
    assert_eq!(
        run("MATCH p = (a {id:'a'})-[:R*]->(a) RETURN length(p)"),
        vec![json!([3])]
    );
    // *0.. includes the start itself.
    assert_eq!(
        run("MATCH (a {id:'a'})-[:R*0..1]->(x) RETURN x.id ORDER BY x.id"),
        vec![json!(["a"]), json!(["b"])]
    );
    // *..2 means 1..2.
    assert_eq!(
        run("MATCH (a {id:'a'})-[:R*..2]->(x) RETURN x.id ORDER BY x.id"),
        vec![json!(["b"]), json!(["c"])]
    );
    // A relationship is never bound twice in one MATCH.
    assert_eq!(
        run("MATCH (x)-[r1:R]->(y)-[r2:R]->(z) WHERE x.id = 'a' RETURN z.id"),
        vec![json!(["c"])]
    );
    // A self-loop is matched once undirected.
    assert_eq!(
        run("MATCH (c {id:'c'})-[r:SELF]-(x) RETURN count(r)"),
        vec![json!([1])]
    );
    // Incoming direction.
    assert_eq!(
        run("MATCH (b {id:'b'})<-[:R]-(x) RETURN x.id"),
        vec![json!(["a"])]
    );
    // Type alternation.
    assert_eq!(
        run("MATCH (c {id:'c'})-[:R|SELF]->(x) RETURN count(*)"),
        vec![json!([2])]
    );
}

#[test]
fn three_valued_logic_and_null_handling() {
    assert_eq!(
        run("RETURN null = null AS a, null OR true AS b, null AND false AS c, NOT null AS d"),
        vec![json!([null, true, false, null])]
    );
    assert_eq!(
        run("RETURN 1 IN [null, 1] AS a, 2 IN [null, 1] AS b, [] IS NULL AS c"),
        vec![json!([true, null, false])]
    );
    assert_eq!(
        run("MATCH (n) WHERE n.missing = 1 RETURN n"),
        Vec::<Value>::new()
    );
    assert_eq!(
        run("RETURN 1 = 1.0 AS a, 'a' < 'b' AS b, 1 < 'a' AS c"),
        vec![json!([true, true, null])]
    );
}

#[test]
fn aggregation_grouping_and_empty_input() {
    assert_eq!(
        run("MATCH (n:Nope) RETURN count(n), collect(n), sum(n.v), avg(n.v), max(n.v)"),
        vec![json!([0, [], 0, null, null])]
    );
    assert_eq!(
        run("MATCH (n:Nope) RETURN n.v, count(*)"),
        Vec::<Value>::new()
    );
    assert_eq!(
        run("MATCH (n) RETURN labels(n)[0] AS l, sum(n.v) AS s, min(n.v) AS lo ORDER BY l"),
        vec![json!(["M", 2.5, 2.5]), json!(["N", 3, 1])]
    );
    assert_eq!(
        run("MATCH (n) RETURN count(*) * 2 + 1 AS x"),
        vec![json!([7])]
    );
    assert_eq!(
        run("MATCH (n) WITH labels(n)[0] AS l, count(*) AS c ORDER BY c DESC LIMIT 1 RETURN l, c"),
        vec![json!(["N", 2])]
    );
}

#[test]
fn expressions_functions_and_comprehensions() {
    assert_eq!(
        run("RETURN [x IN range(1, 6) WHERE x % 2 = 0 | x * 10] AS l"),
        vec![json!([[20, 40, 60]])]
    );
    assert_eq!(run("RETURN all(x IN [1,2] WHERE x > 0) AS a, any(x IN [1,2] WHERE x > 1) AS b, none(x IN [1] WHERE x > 1) AS c, single(x IN [1,2] WHERE x > 1) AS d"), vec![json!([true, true, true, true])]);
    assert_eq!(run("RETURN toUpper('ab') + toString(1) AS s, size('héllo') AS n, split('a,b', ',') AS p, [1,2,3][1..] AS t, [1,2,3][-1] AS l"), vec![json!(["AB1", 5, ["a", "b"], [2, 3], 3])]);
    assert_eq!(run("RETURN coalesce(null, 'x') AS c, toInteger('42') AS i, 7 / 2 AS d, 7 / 2.0 AS f, 2 ^ 3 AS p"), vec![json!(["x", 42, 3, 3.5, 8.0])]);
    assert_eq!(
        run("WITH {a: {b: 1}} AS m RETURN m.a.b AS x, keys(m) AS k"),
        vec![json!([1, ["a"]])]
    );
    assert_eq!(
        run("MATCH (n:N) WHERE n:N RETURN count(n)"),
        vec![json!([2])]
    );
}

/// The net changes of `q` with `params`, identical (`Debug`, so order included) on
/// every backing.
fn changes(q: &str, params: &BTreeMap<String, Val>) -> ehgraph_cypher::Changes {
    let query = parsed(q);
    let opts = ExecOptions::default();
    let all = backings();
    let each = |b: &Backing| {
        execute(&b.graph, &query, params, &opts)
            .unwrap_or_else(|e| panic!("{q} ({}): {e}", b.name))
            .changes
    };
    let want = each(&all[0]);
    for b in &all[1..] {
        let got = each(b);
        assert_eq!(format!("{got:?}"), format!("{want:?}"), "{q}: {}", b.name);
    }
    want
}

#[test]
fn writes_produce_net_changes_only() {
    let params = BTreeMap::from([(
        "rows".to_string(),
        Val::from_json(&json!([{"id": "a", "v": 1}, {"id": "z", "v": 9}])),
    )]);
    let out = changes(
        "UNWIND $rows AS r MERGE (n:N {id: r.id}) SET n.v = r.v",
        &params,
    );
    // `a` already has v = 1: no change. Only `z` is written.
    assert_eq!(out.nodes.len(), 1);
    assert_eq!(out.nodes[0].id, "z");
    assert!(out.deactivate.is_empty());

    // Create-then-delete inside one query nets to nothing.
    let none = BTreeMap::new();
    assert!(changes("CREATE (t:T {id: 'tmp'}) WITH t DELETE t", &none).is_empty());

    // DETACH DELETE: node + every incident edge, as deactivations.
    let out = changes("MATCH (c {id: 'c'}) DETACH DELETE c", &none);
    assert_eq!(out.deactivate.len(), 4);

    // A property write over the delta-held node and an edge write between base nodes.
    let out = changes("MATCH (c {id: 'c'}) SET c.v = 3 RETURN c.v", &none);
    assert_eq!(out.nodes.len(), 1);
    let out = changes(
        "MATCH (a {id: 'a'}) MATCH (b {id: 'b'}) MERGE (b)-[:R]->(a)",
        &none,
    );
    assert_eq!(out.edges.len(), 1);
}

#[test]
fn errors_are_typed() {
    assert!(err("MATCH (n) RETURN").starts_with("cypher syntax"));
    assert!(err("MATCH (n) RETURN n UNION RETURN 1").contains("same column names"));
    assert!(err("CALL db.labels()").starts_with("cypher unsupported"));
    assert!(err("RETURN nosuch(1)").starts_with("cypher unsupported"));
    assert!(err("RETURN x").contains("not defined"));
    assert!(err("RETURN 1 + 'a' - 1").starts_with("cypher type"));
    assert!(err("MATCH (n) RETURN n.v AS a, n.v AS a").contains("multiple result columns"));
    assert!(err("MATCH (n)").contains("must end with RETURN"));
}

#[test]
fn union_and_union_all() {
    assert_eq!(
        run("RETURN 1 AS x UNION RETURN 1 AS x UNION RETURN 2 AS x"),
        vec![json!([1]), json!([2])]
    );
    assert_eq!(
        run("RETURN 1 AS x UNION ALL RETURN 1 AS x"),
        vec![json!([1]), json!([1])]
    );
    assert_eq!(
        run("MATCH (n:N) RETURN n.v AS v UNION MATCH (m:M) RETURN m.v AS v"),
        vec![json!([1]), json!([2]), json!([2.5])]
    );
    assert!(err("RETURN 1 AS a UNION RETURN 1 AS b").contains("same column names"));
    assert!(
        err("RETURN 1 AS a UNION RETURN 1 AS a UNION ALL RETURN 1 AS a")
            .starts_with("cypher syntax")
    );
}

#[test]
fn rand_is_a_float_in_unit_interval() {
    // Random values differ between backings: each is checked on its own.
    let query = parsed("UNWIND range(1, 50) AS i RETURN rand() AS r");
    for b in backings() {
        let (columns, rows) = answer(b, &query).unwrap();
        assert_eq!(columns, vec!["r"], "{}", b.name);
        assert_eq!(rows.len(), 50, "{}", b.name);
        let vals: Vec<f64> = rows.iter().map(|r| r[0].as_f64().unwrap()).collect();
        assert!(vals.iter().all(|v| (0.0..1.0).contains(v)), "{}", b.name);
        assert!(vals.windows(2).any(|w| w[0] != w[1]), "{}", b.name);
    }
    // An aggregate over rand() is rejected before anything runs (TCK Return6 [15]).
    assert!(err("RETURN count(rand())").contains("non-constant expression"));
    assert!(err("UNWIND [1, 2] AS x RETURN sum(x + rand())").contains("non-constant"));
    // rand() outside an aggregate, or an aggregate next to it, is fine.
    assert_eq!(
        run("RETURN count(*) AS n, rand() < 1.0 AS ok"),
        vec![json!([1, true])]
    );
}

#[test]
fn static_variable_checks() {
    // Undefined variables are rejected even when no row would reach them.
    assert!(err("MATCH (n:Nope) RETURN x").contains("not defined"));
    assert!(err("MATCH (n:Nope) WITH n.v AS v RETURN n").contains("not defined"));
    assert!(err("MATCH (n:Nope) SET m.v = 1").contains("not defined"));
    assert!(err("UNWIND [1] AS x RETURN y").contains("not defined"));
    // Comprehension variables are local.
    assert_eq!(
        run("RETURN [x IN [1, 2] | x * 2] AS l"),
        vec![json!([[2, 4]])]
    );
    assert!(err("RETURN [x IN [1] | x] AS l, x").contains("not defined"));
    // A variable keeps one kind.
    assert!(err("MATCH ()-[r]->() MATCH (r) RETURN r").contains("cannot be used as"));
    assert!(err("MATCH (n) MATCH ()-[n]->() RETURN n").contains("cannot be used as"));
    assert!(err("WITH 1 AS n MATCH (n) RETURN n").contains("cannot be used as"));
    assert!(err("MATCH p = ()-->() MATCH (p) RETURN p").contains("cannot be used as"));
    // Rebinding.
    assert!(err("MATCH (a) CREATE (a:N) RETURN a").contains("already bound"));
    assert!(err("MATCH (a)-[r]->(b) CREATE (a)-[r:R]->(b)").contains("already bound"));
    assert!(err("MATCH (a) MERGE (a)").contains("already bound"));
    assert!(
        err("MATCH (n) MATCH p = ()-->() MATCH p = ()-->() RETURN p").contains("already bound")
    );
    // Valid reuse stays valid.
    assert_eq!(
        run("MATCH (a {id: 'a'})-[r:R]->(b) MATCH (b)-[s:R]->(c) RETURN c.id"),
        vec![json!(["c"])]
    );
    assert_eq!(
        run("MATCH (a {id: 'a'}) WITH a MATCH (a)-[:R]->(b) RETURN b.id"),
        vec![json!(["b"])]
    );
    assert!(err("RETURN *").contains("no variables in scope"));
}

#[test]
fn pattern_predicates_comprehensions_and_exists() {
    // a -> b -> c -> a, c -> c (SELF)
    assert_eq!(
        run("MATCH (n:N) WHERE (n)-[:R]->(:M) RETURN n.id"),
        vec![json!(["b"])]
    );
    assert_eq!(
        run("MATCH (n) WHERE NOT (n)-[:SELF]->() RETURN n.id ORDER BY n.id"),
        vec![json!(["a"]), json!(["b"])]
    );
    assert_eq!(
        run("MATCH (n {id: 'c'}) RETURN exists((n)-[:R]->()) AS e"),
        vec![json!([true])]
    );
    assert_eq!(
        run("MATCH (n {id: 'c'}) RETURN [(n)-[:R|SELF]->(m) WHERE m.v > 1 | m.id] AS l"),
        vec![json!([["c"]])]
    );
    assert_eq!(
        run("MATCH (n) WHERE EXISTS { MATCH (n)-[:R]->(m) WHERE m.v = 1 } RETURN n.id"),
        vec![json!(["c"])]
    );
    assert_eq!(
        run("MATCH (n) WHERE exists { (n)<-[:R]-(:M) } RETURN n.id"),
        vec![json!(["a"])]
    );
    // Parenthesized expressions still parse.
    assert_eq!(
        run("RETURN (1 + 2) * 3 AS x, (1) - (2) AS y"),
        vec![json!([9, -1])]
    );
    // Variables introduced inside the pattern stay local.
    assert!(err("MATCH (n) WHERE (n)-->(m) RETURN m").contains("not defined"));
}

#[test]
fn literals_operators_and_with_where_scope() {
    assert_eq!(
        run("RETURN 0x1F AS h, -0x10 AS nh, 0o17 AS o, .5 AS f, -9223372036854775808 AS min"),
        vec![json!([31, -16, 15, 0.5, i64::MIN])]
    );
    assert!(err("RETURN 9223372036854775808 AS x").starts_with("cypher syntax"));
    assert!(err("RETURN 1e400 AS x").starts_with("cypher syntax"));
    // `^` is left-associative; comparisons chain.
    assert_eq!(run("RETURN 2 ^ 3 ^ 2 AS p"), vec![json!([64.0])]);
    assert_eq!(
        run("RETURN 1 < 2 < 3 AS a, 1 < 3 < 2 AS b"),
        vec![json!([true, false])]
    );
    // NaN compares false.
    assert_eq!(
        run("WITH 0.0 / 0.0 AS nan RETURN nan > 1 AS a, nan < 1 AS b, nan >= nan AS c"),
        vec![json!([false, false, false])]
    );
    // WITH ... WHERE sees variables from before the projection.
    assert_eq!(
        run("MATCH (a {id: 'a'})-[r:R]->(b) WITH b WHERE r IS NOT NULL RETURN b.id"),
        vec![json!(["b"])]
    );
    // SET (n).k
    let q = "MATCH (n {id: 'a'}) SET (n).w = 1";
    assert_eq!(changes(q, &BTreeMap::new()).nodes.len(), 1);
    // RETURN * has its columns even with no rows.
    let q = "MATCH (n:Nope) WITH n, 1 AS one RETURN *";
    let (columns, rows) = answer_all(q, &parsed(q)).unwrap();
    assert_eq!(columns, vec!["n", "one"]);
    assert!(rows.is_empty());
    // Aggregation placement.
    assert!(err("MATCH (n) WHERE count(n) > 1 RETURN n").contains("invalid aggregation"));
    assert!(err("MATCH (n) RETURN n.v AS v ORDER BY count(*)").contains("invalid aggregation"));
    assert!(err("RETURN count(count(*)) AS c").contains("invalid aggregation"));
    assert!(err("MATCH (n) RETURN n.v AS v, count(*) AS c ORDER BY n.id").contains("not defined"));
    assert_eq!(
        run("MATCH (n) RETURN labels(n)[0] AS l, count(*) AS c ORDER BY labels(n)[0]"),
        vec![json!(["M", 1]), json!(["N", 2])]
    );
}

// ---------------------------------------------------------------------------
// Footprint::conflict: write skew whose changed element's head image does not
// name anything the transaction read.

fn fp(out_of: &[&str], in_of: &[&str]) -> ehgraph_cypher::Footprint {
    ehgraph_cypher::Footprint {
        out_of: out_of.iter().map(|s| s.to_string()).collect(),
        in_of: in_of.iter().map(|s| s.to_string()).collect(),
        ..Default::default()
    }
}

/// The batches `since + 1 ..= head.version` a store would have recorded to
/// reach `head`: one upsert op per element whose `version_updated` is that
/// version (what `conflict_indexed` reads is which ids each batch names).
fn history(since: u64, head: &MaterializedGraph) -> Vec<ChangeBatch> {
    (since + 1..=head.version)
        .map(|v| ChangeBatch {
            namespace: "lab".into(),
            graph_version: v,
            idempotency_key: None,
            body_hash: String::new(),
            source: "t".into(),
            execution_id: "t".into(),
            ts_ms: 0,
            ops: head
                .nodes
                .values()
                .filter(|n| n.version_updated == v)
                .map(|n| StoredOp::UpsertNode { node: n.clone() })
                .chain(
                    head.edges
                        .values()
                        .filter(|e| e.version_updated == v)
                        .map(|e| StoredOp::UpsertEdge { edge: e.clone() }),
                )
                .collect(),
        })
        .collect()
}

/// `Footprint::conflict` (the oracle), asserting that the indexed check and
/// `conflict_with` give the exact same answer (same element, same message).
trait Checked {
    fn checked(
        &self,
        since: u64,
        snapshot: &SessionGraph,
        head: &MaterializedGraph,
    ) -> Option<String>;
}

impl Checked for ehgraph_cypher::Footprint {
    fn checked(
        &self,
        since: u64,
        snapshot: &SessionGraph,
        head: &MaterializedGraph,
    ) -> Option<String> {
        let full = self.conflict(since, snapshot, head);
        let batches = history(since, head);
        let refs: Vec<&ChangeBatch> = batches.iter().collect();
        assert_eq!(
            self.conflict_indexed(since, snapshot, head, &refs),
            Ok(full.clone()),
            "indexed check disagrees with the full scan for {self:?}"
        );
        assert_eq!(
            self.conflict_checked(since, snapshot, head, Some(&refs)),
            (full.clone(), ehgraph_cypher::ConflictPath::Indexed)
        );
        assert_eq!(
            self.conflict_checked(since, snapshot, head, None),
            (full.clone(), ehgraph_cypher::ConflictPath::FullScan)
        );
        // A history that is not exactly `since + 1 ..= head` is refused.
        if !refs.is_empty() {
            assert_eq!(
                self.conflict_indexed(since, snapshot, head, &refs[1..]),
                Err(ehgraph_cypher::Fallback::History)
            );
            assert_eq!(
                self.conflict_checked(since, snapshot, head, Some(&refs[1..])),
                (full.clone(), ehgraph_cypher::ConflictPath::FullScan)
            );
        }
        full
    }
}

fn at(mut n: Node, version: u64) -> Node {
    n.version_updated = version;
    n
}

/// A node that becomes active after a transaction's snapshot (created at a
/// dangling edge endpoint, or reactivated) makes unchanged edges traversable: a
/// footprint that read the other endpoint's adjacency conflicts; one that did not,
/// does not.
#[test]
fn a_node_activated_at_a_read_adjacency_is_a_conflict() {
    let ab = edge("a", "R", "b");
    let snapshot = SessionGraph::from_materialized(&MaterializedGraph::from_elements(
        1,
        vec![node("a", "N", &[]), node("z", "N", &[])],
        vec![ab.clone()],
    ))
    .unwrap();
    assert!(
        snapshot.out_edges("a").unwrap().is_empty(),
        "b does not exist yet"
    );
    let mut b = at(node("b", "N", &[]), 2);
    b.version_created = 2;
    let head = MaterializedGraph::from_elements(
        2,
        vec![node("a", "N", &[]), b, node("z", "N", &[])],
        vec![ab],
    );
    let why = fp(&["a"], &[])
        .checked(1, &snapshot, &head)
        .expect("conflict");
    assert!(
        why.contains("edge:a:R:b") && why.contains("node b"),
        "{why}"
    );
    assert!(fp(&[], &["b"]).checked(1, &snapshot, &head).is_some());
    assert_eq!(fp(&["z"], &["a"]).checked(1, &snapshot, &head), None);
    assert_eq!(fp(&[], &[]).checked(1, &snapshot, &head), None);
}

/// Reactivation and deactivation of an existing endpoint, both directions.
#[test]
fn an_endpoint_changing_activity_is_a_conflict_for_the_far_adjacency() {
    let edges = vec![edge("a", "R", "b"), edge("b", "R", "c")];
    let mut inactive_b = node("b", "N", &[]);
    inactive_b.active = false;
    let nodes = |b: Node| {
        vec![
            node("a", "N", &[]),
            b,
            node("c", "N", &[]),
            node("z", "N", &[]),
        ]
    };

    // Reactivated b.
    let snapshot = SessionGraph::from_materialized(&MaterializedGraph::from_elements(
        1,
        nodes(inactive_b.clone()),
        edges.clone(),
    ))
    .unwrap();
    let head =
        MaterializedGraph::from_elements(2, nodes(at(node("b", "N", &[]), 2)), edges.clone());
    assert!(fp(&["a"], &[]).checked(1, &snapshot, &head).is_some());
    assert!(fp(&[], &["c"]).checked(1, &snapshot, &head).is_some());
    assert!(fp(&["b"], &[]).checked(1, &snapshot, &head).is_some());
    // a's incoming and c's outgoing adjacency are not reached by b's edges.
    assert_eq!(
        fp(&["c", "z"], &["a", "z"]).checked(1, &snapshot, &head),
        None
    );

    // Deactivated b.
    let snapshot = SessionGraph::from_materialized(&MaterializedGraph::from_elements(
        1,
        nodes(node("b", "N", &[])),
        edges.clone(),
    ))
    .unwrap();
    let head = MaterializedGraph::from_elements(2, nodes(at(inactive_b, 2)), edges);
    let why = fp(&["a"], &[])
        .checked(1, &snapshot, &head)
        .expect("conflict");
    assert!(why.contains("untraversable"), "{why}");
    assert!(fp(&[], &["c"]).checked(1, &snapshot, &head).is_some());
    assert_eq!(
        fp(&["c", "z"], &["a", "z"]).checked(1, &snapshot, &head),
        None
    );
}

/// An explicit-id edge whose endpoints moved is checked at its old endpoints too,
/// even when the footprint never recorded the edge id itself.
#[test]
fn an_edge_moved_away_from_a_read_adjacency_is_a_conflict() {
    let nodes = || {
        ["a", "b", "c", "z"]
            .iter()
            .map(|id| node(id, "N", &[]))
            .collect::<Vec<_>>()
    };
    let mut e = edge("a", "R", "b");
    e.id = "e1".into();
    let snapshot = SessionGraph::from_materialized(&MaterializedGraph::from_elements(
        1,
        nodes(),
        vec![e.clone()],
    ))
    .unwrap();
    let mut moved = e;
    moved.src = "c".into();
    moved.dst = "z".into();
    moved.version_updated = 2;
    let head = MaterializedGraph::from_elements(2, nodes(), vec![moved]);
    assert!(fp(&["a"], &[]).checked(1, &snapshot, &head).is_some());
    assert!(fp(&[], &["b"]).checked(1, &snapshot, &head).is_some());
    assert!(fp(&["c"], &[]).checked(1, &snapshot, &head).is_some());
    assert!(fp(&[], &["z"]).checked(1, &snapshot, &head).is_some());
    // Wrong direction at every endpoint: no conflict.
    assert_eq!(
        fp(&["b", "z"], &["a", "c"]).checked(1, &snapshot, &head),
        None
    );
}

/// Review finding: an edge that was not traversable in the snapshot (inactive,
/// or with an inactive endpoint) was never in any snapshot adjacency, so moving
/// or reactivating it elsewhere must not conflict with a read of its old
/// endpoints' adjacency.
#[test]
fn an_untraversable_snapshot_edge_moved_elsewhere_is_not_a_conflict() {
    let ids = ["a", "b", "c", "d", "z"];
    let nodes = |inactive: &[&str]| {
        ids.iter()
            .map(|id| {
                let mut n = node(id, "N", &[]);
                n.active = !inactive.contains(id);
                n
            })
            .collect::<Vec<_>>()
    };
    let mut e = edge("a", "R", "b");
    e.id = "e1".into();
    let mut moved = e.clone();
    moved.src = "c".into();
    moved.dst = "d".into();
    moved.version_updated = 2;
    let head = MaterializedGraph::from_elements(2, nodes(&[]), vec![moved.clone()]);

    // Inactive e: a->b reactivated as c->d.
    let mut inactive = e.clone();
    inactive.active = false;
    let snapshot = SessionGraph::from_materialized(&MaterializedGraph::from_elements(
        1,
        nodes(&[]),
        vec![inactive],
    ))
    .unwrap();
    assert_eq!(fp(&["a"], &["b"]).checked(1, &snapshot, &head), None);
    // Its new endpoints still conflict.
    assert!(fp(&["c"], &[]).checked(1, &snapshot, &head).is_some());
    assert!(fp(&[], &["d"]).checked(1, &snapshot, &head).is_some());

    // Active e: a->b with an inactive endpoint in the snapshot (b, which stays
    // inactive in head, so only the edge changed).
    let snapshot = SessionGraph::from_materialized(&MaterializedGraph::from_elements(
        1,
        nodes(&["b"]),
        vec![e.clone()],
    ))
    .unwrap();
    let head_b_inactive = MaterializedGraph::from_elements(2, nodes(&["b"]), vec![moved]);
    assert_eq!(
        fp(&["a"], &["b"]).checked(1, &snapshot, &head_b_inactive),
        None
    );

    // Control: the same move of a traversable e conflicts at a.
    let snapshot =
        SessionGraph::from_materialized(&MaterializedGraph::from_elements(1, nodes(&[]), vec![e]))
            .unwrap();
    assert!(fp(&["a"], &[]).checked(1, &snapshot, &head).is_some());
}

/// Review finding (P3): an endpoint changing activity only conflicts through an
/// edge that is active and whose far endpoint is active; otherwise the read
/// adjacency did not change.
#[test]
fn an_endpoint_activity_change_behind_an_untraversable_edge_is_not_a_conflict() {
    let mut inactive_b = node("b", "N", &[]);
    inactive_b.active = false;
    let reactivated_b = at(node("b", "N", &[]), 2);

    // Inactive edge a->b in both views; b reactivated.
    let mut ab = edge("a", "R", "b");
    ab.active = false;
    let snapshot = SessionGraph::from_materialized(&MaterializedGraph::from_elements(
        1,
        vec![node("a", "N", &[]), inactive_b.clone()],
        vec![ab.clone()],
    ))
    .unwrap();
    let head = MaterializedGraph::from_elements(
        2,
        vec![node("a", "N", &[]), reactivated_b.clone()],
        vec![ab],
    );
    assert_eq!(fp(&["a"], &[]).checked(1, &snapshot, &head), None);

    // Active edge a->b, a inactive in both views; b reactivated.
    let mut inactive_a = node("a", "N", &[]);
    inactive_a.active = false;
    let ab = edge("a", "R", "b");
    let snapshot = SessionGraph::from_materialized(&MaterializedGraph::from_elements(
        1,
        vec![inactive_a.clone(), inactive_b],
        vec![ab.clone()],
    ))
    .unwrap();
    let head = MaterializedGraph::from_elements(2, vec![inactive_a, reactivated_b], vec![ab]);
    assert_eq!(fp(&["a"], &[]).checked(1, &snapshot, &head), None);

    // A node created inactive at a dangling endpoint: nothing became traversable.
    let ab = edge("a", "R", "b");
    let snapshot = SessionGraph::from_materialized(&MaterializedGraph::from_elements(
        1,
        vec![node("a", "N", &[])],
        vec![ab.clone()],
    ))
    .unwrap();
    let mut created = at(node("b", "N", &[]), 2);
    created.version_created = 2;
    created.active = false;
    let head = MaterializedGraph::from_elements(2, vec![node("a", "N", &[]), created], vec![ab]);
    assert_eq!(fp(&["a"], &["b"]).checked(1, &snapshot, &head), None);
}

/// Review finding: toggling a hub would pull all its edges into the indexed
/// check's candidate set from a one-op history; past the budget it falls back to
/// the exact full scan, with the identical answer.
#[test]
fn a_hub_toggle_over_the_indexed_budget_falls_back_to_the_full_scan() {
    let leaves: Vec<String> = (0..500).map(|i| format!("l{i:03}")).collect();
    let nodes = |hub: Node| {
        let mut v: Vec<Node> = leaves.iter().map(|id| node(id, "N", &[])).collect();
        v.push(hub);
        v.push(node("z", "N", &[]));
        v
    };
    let edges: Vec<Edge> = leaves.iter().map(|l| edge("h", "R", l)).collect();
    let snapshot = SessionGraph::from_materialized(&MaterializedGraph::from_elements(
        1,
        nodes(node("h", "N", &[])),
        edges.clone(),
    ))
    .unwrap();
    let mut inactive_h = at(node("h", "N", &[]), 2);
    inactive_h.active = false;
    let head = MaterializedGraph::from_elements(2, nodes(inactive_h), edges);
    let batches = history(1, &head);
    assert_eq!(batches[0].ops.len(), 1, "one op: the hub");
    let refs: Vec<&ChangeBatch> = batches.iter().collect();
    for f in [fp(&[], &["l250"]), fp(&["z"], &["z"])] {
        let full = f.conflict(1, &snapshot, &head);
        assert_eq!(
            f.conflict_indexed(1, &snapshot, &head, &refs),
            Err(ehgraph_cypher::Fallback::Budget)
        );
        assert_eq!(
            f.conflict_checked(1, &snapshot, &head, Some(&refs)),
            (full, ehgraph_cypher::ConflictPath::FullScan)
        );
    }
    let why = fp(&[], &["l250"])
        .conflict(1, &snapshot, &head)
        .expect("conflict");
    assert!(why.contains("untraversable"), "{why}");
    assert_eq!(fp(&["z"], &["z"]).conflict(1, &snapshot, &head), None);
}

/// The indexed check reports an op naming an element missing from head (it can
/// not prove the delta complete) instead of guessing.
#[test]
fn an_indexed_check_with_an_inconsistent_history_falls_back() {
    let snapshot = SessionGraph::from_materialized(&MaterializedGraph::from_elements(
        1,
        vec![node("a", "N", &[])],
        vec![],
    ))
    .unwrap();
    let head = MaterializedGraph::from_elements(2, vec![at(node("a", "N", &[]), 2)], vec![]);
    let mut batches = history(1, &head);
    batches[0].ops.push(StoredOp::DeactivateEdge {
        id: "ghost".into(),
        ts_ms: 0,
    });
    let refs: Vec<&ChangeBatch> = batches.iter().collect();
    let f = fp(&["a"], &[]);
    assert_eq!(
        f.conflict_indexed(1, &snapshot, &head, &refs),
        Err(ehgraph_cypher::Fallback::Missing("ghost".into()))
    );
    assert_eq!(
        f.conflict_with(1, &snapshot, &head, Some(&refs)),
        f.conflict(1, &snapshot, &head)
    );
}
