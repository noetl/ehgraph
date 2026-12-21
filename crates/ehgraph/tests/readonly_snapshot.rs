//! `ehgraph::ReadOnlySnapshot`: embedded read-only Cypher over one immutable
//! snapshot directory.
//!
//! - Differential: every statement returns what the writable engine returns at the
//!   same graph version (mapped via `ImmutableDir`, heap image via `open_dir`, data-dir
//!   mode, and the v2 rebuild paths).
//! - Authorization: `cypher_as` authorizes with the engine's check, byte for byte;
//!   updating statements are `READ_ONLY_SESSION`.
//! - Lifetimes: a snapshot keeps working after its directory is unlinked, and a
//!   hot-reload swap releases the old reservation when its last user drops it.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use ehgraph::{
    ActiveFilter, Caller, CsrPolicy, DigestAlg, EhGraph, ErrorCode, ExpectedDigests,
    ExpectedSnapshot, GraphConfig, ImmutableDir, LegacyBinding, OpenKind, ReadOnlyBudget,
    ReadOnlyOptions, ReadOnlyQuery, ReadOnlySnapshot, RebuildReason, SnapshotSelector,
};
use ehgraph_store::vdigest::fsverity_digest;
use serde_json::{json, Map, Value};

const NS: &str = "lab";

fn tag(root: &Path) -> String {
    root.file_name()
        .unwrap()
        .to_string_lossy()
        .trim_start_matches('.')
        .to_string()
}

fn config(root: &Path) -> GraphConfig {
    GraphConfig::from_toml(&format!(
        r#"
instance_id = "ehgraph-readonly-{tag}"
domain = "readonly-{tag}"
data_dir = "{data}"
backup_prefix = "{backup}"
build = "test"

[embedded]
host_replicas = 1

[auth]
mode = "bearer"

[[auth.grants]]
token = "lab-writer"
principal = "fixture"
namespace = "lab"
read = true
write = true
"#,
        tag = tag(root),
        data = root.join("data").display(),
        backup = root.join("backup").display(),
    ))
    .unwrap()
}

fn caller(principal: &str, read: &[&str], write: &[&str]) -> Caller {
    Caller {
        principal: principal.into(),
        read_all: false,
        write_all: false,
        read: read.iter().map(|s| s.to_string()).collect::<BTreeSet<_>>(),
        write: write.iter().map(|s| s.to_string()).collect::<BTreeSet<_>>(),
    }
}

/// 24 devices in a ring with chords, a self-loop and a parallel edge, a site that
/// owns every other device, and assorted properties.
fn topology() -> Value {
    let mut nodes = vec![json!({
        "id": "site:s1", "type": "Site", "props": {"name": "Lab"}, "origin": "designed"
    })];
    for i in 0..24 {
        nodes.push(json!({
            "id": format!("device:{i:02}"),
            "type": if i % 4 == 0 { "Switch" } else { "Device" },
            "props": {
                "rank": i,
                "site": format!("s{}", i % 3),
                "load": i as f64 / 8.0,
                "role": if i % 2 == 0 { "core" } else { "edge" },
            },
            "origin": "discovered",
        }));
    }
    let mut edges = Vec::new();
    for i in 0..24 {
        edges.push(json!({
            "src": format!("device:{i:02}"), "type": "LINK",
            "dst": format!("device:{:02}", (i + 1) % 24), "props": {"w": i % 5}
        }));
        if i % 2 == 0 {
            edges.push(json!({
                "src": "site:s1", "type": "HAS_DEVICE", "dst": format!("device:{i:02}")
            }));
        }
        if i % 6 == 0 {
            edges.push(json!({
                "src": format!("device:{i:02}"), "type": "CHORD",
                "dst": format!("device:{:02}", (i + 11) % 24), "props": {"w": 7}
            }));
        }
    }
    edges.push(json!({"src": "device:03", "type": "SELF", "dst": "device:03"}));
    edges.push(json!({"src": "device:01", "type": "ALSO", "dst": "device:02", "props": {"w": 9}}));
    json!({
        "namespace": NS,
        "source": "readonly-test",
        "execution_id": "seed",
        "ts_ms": 1_700_000_000_000i64,
        "nodes": nodes,
        "edges": edges,
    })
}

struct Fixture {
    _root: tempfile::TempDir,
    graph: EhGraph,
    data: PathBuf,
    snapshot_dir: PathBuf,
    snapshot_id: String,
    version: u64,
}

fn fixture() -> Fixture {
    let root = tempfile::tempdir().unwrap();
    let graph = EhGraph::open_embedded(config(root.path())).unwrap();
    let wrote = graph.call("lab-writer", "graph.upsert", &topology());
    assert!(wrote.ok, "{wrote:?}");
    let snap = graph.call(
        "lab-writer",
        "graph.snapshot.create",
        &json!({"namespace": NS}),
    );
    assert!(snap.ok, "{snap:?}");
    let data = snap.data.unwrap();
    let snapshot_id = data["snapshot_id"].as_str().unwrap().to_string();
    let version = data["graph_version"].as_u64().unwrap();
    let data_dir = root.path().join("data");
    let snapshot_dir = data_dir
        .join("namespaces")
        .join(NS)
        .join("snapshots")
        .join(&snapshot_id);
    Fixture {
        _root: root,
        graph,
        data: data_dir,
        snapshot_dir,
        snapshot_id,
        version,
    }
}

fn opts() -> ReadOnlyOptions {
    ReadOnlyOptions::new(ReadOnlyBudget::unlimited())
}

fn expect(ns: &str) -> ExpectedSnapshot {
    ExpectedSnapshot {
        namespace: ns.into(),
        snapshot_id: None,
        digests: None,
    }
}

/// Copy a snapshot directory to `<to>/<id>` (fresh inodes: no fs-verity).
fn copy_dir(from: &Path, to: &Path) -> PathBuf {
    let dest = to.join(from.file_name().unwrap());
    fs::create_dir_all(&dest).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), dest.join(entry.file_name())).unwrap();
    }
    dest
}

/// Turn a copied v3 snapshot directory into the v2 shape: no `graph.csr`, a
/// `meta.json` without `format`, `namespace` and `csr`.
fn make_v2(dir: &Path) {
    fs::remove_file(dir.join("graph.csr")).unwrap();
    let path = dir.join("meta.json");
    let mut meta: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let obj = meta.as_object_mut().unwrap();
    obj.remove("format");
    obj.remove("namespace");
    obj.remove("csr");
    fs::write(&path, serde_json::to_vec_pretty(&meta).unwrap()).unwrap();
}

fn digests(dir: &Path) -> ExpectedDigests {
    let d = |name: &str| fsverity_digest(&fs::read(dir.join(name)).unwrap());
    ExpectedDigests {
        alg: DigestAlg::FsVeritySha256_4k,
        nodes: d("nodes.arrow"),
        edges: d("edges.arrow"),
        csr: None,
    }
}

fn mapped(dir: &Path) -> ReadOnlySnapshot {
    // SAFETY: the directory is a private copy in this test's temp dir; nothing
    // writes its files while the snapshot (or anything derived from it) is alive.
    let immutable = unsafe { ImmutableDir::assert(dir) };
    ReadOnlySnapshot::open_dir_mapped(immutable, &expect(NS), &opts()).unwrap()
}

const QUERIES: &[&str] = &[
    "MATCH (n {id:'device:05'}) RETURN n",
    "MATCH (n) WHERE n.id = 'device:08' RETURN n.id, labels(n), properties(n)",
    "MATCH (n {id:'nope'}) RETURN n",
    "MATCH (n:Switch) RETURN n.id, n.rank",
    "MATCH (n:Device {role:'core'}) RETURN n.id",
    "MATCH (n) WHERE n.rank >= 10 AND n.load < 2.5 RETURN n.id, n.load",
    "MATCH (n) WHERE n.site = $site RETURN n.id",
    "MATCH (a {id:'device:00'})-[r]->(b) RETURN type(r), r.w, b.id",
    "MATCH (a {id:'device:00'})<-[r]-(b) RETURN type(r), b.id",
    "MATCH (a {id:'device:03'})-[r]-(b) RETURN type(r), b.id",
    "MATCH (s:Site)-[:HAS_DEVICE]->(d)-[:LINK]->(e) RETURN s.id, d.id, e.id",
    "MATCH (a {id:'device:02'})-[:LINK*1..3]->(x) RETURN x.id",
    "MATCH p = shortestPath((a {id:'device:01'})-[*..12]->(b {id:'device:20'})) RETURN p, length(p)",
    "MATCH p = shortestPath((a {id:'site:s1'})-[*..12]-(b {id:'device:13'})) RETURN length(p)",
    "MATCH (n) RETURN labels(n)[0] AS l, count(*) AS c, sum(n.rank) AS s ORDER BY l",
    "MATCH (n:Device) RETURN n.site AS site, collect(n.id) AS ids ORDER BY site",
    "MATCH (n) RETURN n.id ORDER BY n.rank DESC, n.id LIMIT 5",
    "MATCH (a)-[r]->(b) RETURN max(r.w), min(r.w), count(r)",
    "MATCH (n:Switch) OPTIONAL MATCH (n)<-[:HAS_DEVICE]-(s) RETURN n.id, s.id ORDER BY n.id",
    "MATCH (n {id:'device:01'}) OPTIONAL MATCH (n)<-[:HAS_DEVICE]-(s) RETURN n.id, s",
    "MATCH (n:Device) WITH n.role AS r, count(*) AS c RETURN r, c ORDER BY r",
];

fn params() -> Map<String, Value> {
    let mut params = Map::new();
    params.insert("site".into(), json!("s1"));
    params
}

type Answer = Result<(u64, Vec<String>, Vec<Value>), (ErrorCode, String)>;

fn engine_answer(f: &Fixture, caller: &Caller, query: &str, active: Value) -> Answer {
    f.graph
        .cypher_as(
            caller,
            &json!({"namespace": NS, "query": query, "params": params(), "active": active}),
        )
        .map(|run| {
            (
                run.graph_version,
                run.outcome.columns.clone(),
                run.outcome.rows_json(),
            )
        })
        .map_err(|err| (err.code, err.message))
}

fn snapshot_answer(
    snap: &ReadOnlySnapshot,
    caller: &Caller,
    query: &str,
    active: ActiveFilter,
) -> Answer {
    let options = ReadOnlyQuery {
        active,
        ..ReadOnlyQuery::default()
    };
    snap.cypher_as(caller, query, &params(), &options)
        .map(|run| {
            (
                run.graph_version,
                run.outcome.columns.clone(),
                run.outcome.rows_json(),
            )
        })
        .map_err(|err| (err.code, err.message))
}

/// Every statement of [`QUERIES`] returns the engine's answer.
fn assert_equivalent(f: &Fixture, snap: &ReadOnlySnapshot, ctx: &str) {
    let reader = caller("reader", &[NS], &[]);
    let mut ran = 0;
    for q in QUERIES {
        for (active, json_active) in [
            (ActiveFilter::Active, json!(true)),
            (ActiveFilter::Any, json!("any")),
        ] {
            let want = engine_answer(f, &reader, q, json_active);
            let got = snapshot_answer(snap, &reader, q, active);
            assert_eq!(got, want, "{ctx}: {q} ({active:?})");
            ran += usize::from(want.is_ok());
        }
    }
    assert!(
        ran + 4 >= 2 * QUERIES.len(),
        "{ctx}: only {ran} statements ran"
    );
}

#[test]
fn mapped_heap_and_data_dir_snapshots_answer_like_the_engine() {
    let f = fixture();
    let copies = tempfile::tempdir().unwrap();
    let dir = copy_dir(&f.snapshot_dir, copies.path());

    let snap = mapped(&dir);
    assert_eq!(snap.info().kind, OpenKind::Mapped { verity: false });
    assert_eq!(snap.namespace(), NS);
    assert_eq!(snap.info().snapshot_id, f.snapshot_id);
    assert_eq!(snap.info().graph_version, f.version);
    assert_eq!(snap.info().format, 3);
    assert_eq!(snap.info().nodes, 25);
    assert!(snap.info().mapped_bytes > 0);
    assert_equivalent(&f, &snap, "mapped");

    let heap = ReadOnlySnapshot::open_dir(&dir, &expect(NS), &opts()).unwrap();
    assert_eq!(heap.info().kind, OpenKind::Heap);
    assert_eq!(heap.info().mapped_bytes, 0);
    assert_equivalent(&f, &heap, "heap");

    // Data-dir mode, next to the running primary (lock-free).
    let live =
        ReadOnlySnapshot::open_in_data_dir(&f.data, NS, SnapshotSelector::LatestFull, &opts())
            .unwrap();
    assert_eq!(live.info().snapshot_id, f.snapshot_id);
    assert_equivalent(&f, &live, "data dir");
    let by_id = ReadOnlySnapshot::open_in_data_dir(
        &f.data,
        NS,
        SnapshotSelector::Id(f.snapshot_id.clone()),
        &opts(),
    )
    .unwrap();
    assert_eq!(by_id.info().graph_version, f.version);
}

#[test]
fn mapped_bytes_are_not_resident() {
    let f = fixture();
    let copies = tempfile::tempdir().unwrap();
    let dir = copy_dir(&f.snapshot_dir, copies.path());
    let files: u64 = ["nodes.arrow", "edges.arrow", "graph.csr"]
        .iter()
        .map(|name| fs::metadata(dir.join(name)).unwrap().len())
        .sum();
    let snap = mapped(&dir);
    assert_eq!(snap.info().mapped_bytes, files);
    assert!(
        snap.info().resident_bytes < 4096,
        "{} resident bytes for a mapped snapshot",
        snap.info().resident_bytes
    );
    let heap = ReadOnlySnapshot::open_dir(&dir, &expect(NS), &opts()).unwrap();
    assert_eq!(heap.info().mapped_bytes, 0);
    assert!(heap.info().resident_bytes >= files);
}

#[test]
fn cypher_as_authorizes_exactly_like_the_engine() {
    let f = fixture();
    let copies = tempfile::tempdir().unwrap();
    let snap = mapped(&copy_dir(&f.snapshot_dir, copies.path()));
    let read = "MATCH (n) RETURN count(n)";

    // Read access to the namespace: allowed.
    let reader = caller("reader", &[NS], &[]);
    assert!(snapshot_answer(&snap, &reader, read, ActiveFilter::Active).is_ok());
    assert!(snapshot_answer(&snap, &Caller::full("ops"), read, ActiveFilter::Active).is_ok());

    // Another namespace's grant: UNAUTHORIZED, the engine's message byte for byte.
    let other = caller("other", &["other"], &["other"]);
    let got = snapshot_answer(&snap, &other, read, ActiveFilter::Active).unwrap_err();
    let want = engine_answer(&f, &other, read, json!(true)).unwrap_err();
    assert_eq!(got, want);
    assert_eq!(got.0, ErrorCode::Unauthorized);
    assert_eq!(got.1, other.require(NS, false).unwrap_err().message);
    assert_eq!(got.1, "principal other lacks read access to namespace lab");

    // Updating statements need write access first (same check, same message) ...
    for q in [
        "CREATE (n:Device {id:'device:99'}) RETURN n",
        "MATCH (n {id:'device:01'}) DETACH DELETE n",
        "MATCH (n {id:'device:01'}) SET n.rank = 100",
        "MERGE (n:Device {id:'device:98'}) RETURN n.id",
    ] {
        let got = snapshot_answer(&snap, &reader, q, ActiveFilter::Active).unwrap_err();
        let want = engine_answer(&f, &reader, q, json!(true)).unwrap_err();
        assert_eq!(got, want, "{q}");
        assert_eq!(got.0, ErrorCode::Unauthorized, "{q}");
        // ... and are then refused: a read-only snapshot is never written.
        for writer in [caller("writer", &[NS], &[NS]), Caller::full("ops")] {
            let err = snapshot_answer(&snap, &writer, q, ActiveFilter::Active).unwrap_err();
            assert_eq!(err.0, ErrorCode::ReadOnlySession, "{q}: {}", err.1);
        }
    }
    // Nothing was written: the snapshot still answers like before.
    let count = snapshot_answer(&snap, &reader, read, ActiveFilter::Any).unwrap();
    assert_eq!(count.2, vec![json!([25])]);

    // A syntax error is reported before authorization, as by the engine.
    let bad = "MATCH (n RETURN n";
    let got = snapshot_answer(&snap, &other, bad, ActiveFilter::Active).unwrap_err();
    let want = engine_answer(&f, &other, bad, json!(true)).unwrap_err();
    assert_eq!(got, want);
    assert_eq!(got.0, ErrorCode::InvalidArgument);
}

#[test]
fn v2_snapshots_open_through_digests_or_a_binding() {
    let f = fixture();
    let copies = tempfile::tempdir().unwrap();
    let dir = copy_dir(&f.snapshot_dir, copies.path());
    make_v2(&dir);

    // open_dir needs authenticated digests for a v2 bundle.
    let err = ReadOnlySnapshot::open_dir(&dir, &expect(NS), &opts()).unwrap_err();
    assert!(
        err.message.contains("open_v2_snapshot_dir"),
        "{}",
        err.message
    );
    let mut with_digests = expect(NS);
    with_digests.digests = Some(digests(&dir));
    let snap = ReadOnlySnapshot::open_dir(&dir, &with_digests, &opts()).unwrap();
    assert_eq!(
        snap.info().kind,
        OpenKind::ArrowRebuild {
            reason: RebuildReason::V2Snapshot
        }
    );
    assert_eq!(snap.info().mapped_bytes, 0);
    assert!(snap.info().resident_bytes > 0);
    assert_equivalent(&f, &snap, "v2 open_dir");

    // The authorization namespace is the one the digests were verified for.
    let mut elsewhere = expect("other");
    elsewhere.digests = Some(digests(&dir));
    let other_ns = ReadOnlySnapshot::open_dir(&dir, &elsewhere, &opts()).unwrap();
    assert_eq!(other_ns.namespace(), "other");
    let q = "MATCH (n) RETURN count(n)";
    let lab_reader = caller("reader", &[NS], &[]);
    let err = snapshot_answer(&other_ns, &lab_reader, q, ActiveFilter::Active).unwrap_err();
    assert_eq!(err.0, ErrorCode::Unauthorized);
    let other_reader = caller("other", &["other"], &[]);
    assert!(snapshot_answer(&other_ns, &other_reader, q, ActiveFilter::Active).is_ok());

    // open_v2_snapshot_dir binds the caller's namespace.
    let bind = LegacyBinding {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    let bound = ReadOnlySnapshot::open_v2_snapshot_dir(&dir, &bind, &opts()).unwrap();
    assert_eq!(bound.namespace(), NS);
    assert!(matches!(bound.info().kind, OpenKind::ArrowRebuild { .. }));
    assert_equivalent(&f, &bound, "v2 binding");
}

#[test]
fn a_snapshot_outlives_its_directory() {
    let f = fixture();
    let q = "MATCH (a {id:'device:00'})-[r]->(b) RETURN type(r), b.id, b.rank";
    let reader = caller("reader", &[NS], &[]);
    let want = engine_answer(&f, &reader, q, json!(true)).unwrap();
    for heap in [false, true] {
        let copies = tempfile::tempdir().unwrap();
        let dir = copy_dir(&f.snapshot_dir, copies.path());
        let snap = if heap {
            ReadOnlySnapshot::open_dir(&dir, &expect(NS), &opts()).unwrap()
        } else {
            mapped(&dir)
        };
        fs::remove_dir_all(&dir).unwrap();
        drop(copies);
        let got = snapshot_answer(&snap, &reader, q, ActiveFilter::Active).unwrap();
        assert_eq!(got, want, "heap = {heap}");
    }
}

fn assert_send_sync<T: Send + Sync>() {}

#[test]
fn a_hot_reload_swap_releases_the_old_reservation_on_its_last_drop() {
    assert_send_sync::<ReadOnlySnapshot>();
    let f = fixture();
    let budget = ReadOnlyBudget::unlimited();
    let options = ReadOnlyOptions::new(budget.clone());
    let copies = tempfile::tempdir().unwrap();
    let dir = copy_dir(&f.snapshot_dir, copies.path());
    let open = || {
        // SAFETY: a private copy nothing writes while it is open.
        let immutable = unsafe { ImmutableDir::assert(&dir) };
        ReadOnlySnapshot::open_dir_mapped(immutable, &expect(NS), &options).unwrap()
    };
    assert_eq!((budget.mapped_in_use(), budget.owned_in_use()), (0, 0));

    let slot = RwLock::new(Arc::new(open()));
    let first = (budget.mapped_in_use(), budget.owned_in_use());
    assert!(first.0 > 0);

    // A query in flight holds the old snapshot across the swap.
    let in_flight = slot.read().unwrap().clone();
    let next = Arc::new(open());
    let both = (budget.mapped_in_use(), budget.owned_in_use());
    assert_eq!(both.0, 2 * first.0);
    *slot.write().unwrap() = next;
    assert_eq!(
        (budget.mapped_in_use(), budget.owned_in_use()),
        both,
        "the old snapshot is still in use"
    );
    let reader = caller("reader", &[NS], &[]);
    let q = "MATCH (n:Switch) RETURN count(n)";
    let old = snapshot_answer(&in_flight, &reader, q, ActiveFilter::Active).unwrap();
    let new = snapshot_answer(&slot.read().unwrap(), &reader, q, ActiveFilter::Active).unwrap();
    assert_eq!(old, new);

    // Queries on other threads share the current snapshot.
    let current = slot.read().unwrap().clone();
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let snap = current.clone();
            let reader = reader.clone();
            std::thread::spawn(move || snapshot_answer(&snap, &reader, q, ActiveFilter::Active))
        })
        .collect();
    for handle in handles {
        assert_eq!(handle.join().unwrap().unwrap(), new);
    }
    drop(current);

    // The last user of the old snapshot drops it: its reservation is released.
    drop(in_flight);
    assert_eq!(
        (budget.mapped_in_use(), budget.owned_in_use()),
        (both.0 - first.0, both.1 - first.1)
    );
    drop(slot);
    assert_eq!((budget.mapped_in_use(), budget.owned_in_use()), (0, 0));
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Flip one byte of section 1 of a copied `graph.csr` and re-record its digest in
/// `meta.json`: the file is still the snapshot's (identity holds) but refused as a
/// CSR, so `FallbackToArrow` rebuilds the session base from the Arrow rows.
fn corrupt_csr(dir: &Path) {
    let path = dir.join("graph.csr");
    let mut bytes = fs::read(&path).unwrap();
    let entry = 512 + 32;
    let off = u64::from_le_bytes(bytes[entry + 8..entry + 16].try_into().unwrap()) as usize;
    bytes[off] ^= 0xFF;
    fs::write(&path, &bytes).unwrap();
    let meta_path = dir.join("meta.json");
    let mut meta: Value = serde_json::from_slice(&fs::read(&meta_path).unwrap()).unwrap();
    meta["csr"]["csr_digest"] = Value::from(hex(&fsverity_digest(&bytes)));
    meta["csr"]["bytes"] = Value::from(bytes.len() as u64);
    fs::write(&meta_path, serde_json::to_vec_pretty(&meta).unwrap()).unwrap();
}

/// Smallest cap in `0..hi` under which `opens` succeeds (`opens(hi)` must hold).
fn min_cap(hi: u64, opens: impl Fn(u64) -> bool) -> u64 {
    assert!(opens(hi), "does not open under {hi}");
    let (mut lo, mut hi) = (0u64, hi);
    while lo + 1 < hi {
        let mid = (lo + hi) / 2;
        if opens(mid) {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    hi
}

/// Codex review r1, P1#2: the session base a v3 snapshot's Arrow fallback builds is
/// hard-budgeted like the rows it is built from, never the soft v2 heuristic: it
/// opens with `legacy_admission_factor = u32::MAX`, answers like the engine, one
/// byte below its minimum cap is a `MEMORY_BUDGET_EXCEEDED` refusal that leaves
/// nothing reserved, and the last drop releases everything.
#[test]
fn the_v3_arrow_fallback_session_base_is_hard_budgeted() {
    let f = fixture();
    let copies = tempfile::tempdir().unwrap();
    let dir = copy_dir(&f.snapshot_dir, copies.path());
    corrupt_csr(&dir);
    let o = |cap: u64| {
        let mut o = ReadOnlyOptions::new(ReadOnlyBudget::new(None, Some(cap), u32::MAX));
        o.csr = CsrPolicy::FallbackToArrow;
        o
    };
    let open = |o: &ReadOnlyOptions| ReadOnlySnapshot::open_dir(&dir, &expect(NS), o);

    // The default policy refuses the damaged CSR outright.
    assert!(ReadOnlySnapshot::open_dir(&dir, &expect(NS), &opts()).is_err());

    let roomy = o(64 << 20);
    let snap = open(&roomy).unwrap();
    assert!(
        matches!(
            &snap.info().kind,
            OpenKind::ArrowRebuild {
                reason: RebuildReason::CsrRefused(_)
            }
        ),
        "{:?}",
        snap.info().kind
    );
    assert_equivalent(&f, &snap, "v3 Arrow fallback");
    drop(snap);
    assert_eq!(roomy.budget.owned_in_use(), 0);

    let need = min_cap(64 << 20, |cap| open(&o(cap)).is_ok());
    let below = o(need - 1);
    let err = open(&below).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryBudgetExceeded, "{}", err.message);
    assert_eq!(below.budget.owned_in_use(), 0, "a refusal reserves nothing");

    let at = o(need);
    let snap = open(&at).unwrap();
    let held = at.budget.owned_in_use();
    assert!(held > 0 && held <= need, "{held} of {need}");
    let reader = caller("reader", &[NS], &[]);
    let q = "MATCH (n) RETURN count(n)";
    let count = snapshot_answer(&snap, &reader, q, ActiveFilter::Any);
    assert_eq!(count.unwrap().2, vec![json!([25])]);
    drop(snap);
    assert_eq!(at.budget.owned_in_use(), 0);
}

#[test]
fn a_budget_too_small_for_the_files_refuses_the_open() {
    let f = fixture();
    let copies = tempfile::tempdir().unwrap();
    let dir = copy_dir(&f.snapshot_dir, copies.path());
    let tight = ReadOnlyOptions::new(ReadOnlyBudget::new(Some(16), Some(1 << 30), 4));
    // SAFETY: a private copy nothing writes while it is open.
    let immutable = unsafe { ImmutableDir::assert(&dir) };
    let err = ReadOnlySnapshot::open_dir_mapped(immutable, &expect(NS), &tight).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryBudgetExceeded, "{}", err.message);
}
