//! Shared fixtures of the piece-3 snapshot tests. Every byte-level fact (CRCs, field
//! offsets) is recomputed here independently of the crate under test.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use ehgraph_core::{Edge, EdgeInput, Node, NodeInput, PropValue, Scope, WriteRequest};
use ehgraph_store::vdigest::{fsverity_digest, hex};
use ehgraph_store::{DeactivateRequest, ReadOnlyBudget, ReadOnlyOptions, Store, StoreConfig};
use serde_json::Value;

pub const NS: &str = "lab";

pub fn cfg(dir: &Path) -> StoreConfig {
    let mut cfg = StoreConfig::for_tests(dir.to_path_buf());
    cfg.seal_max_age = Duration::ZERO;
    cfg
}

pub fn opts() -> ReadOnlyOptions {
    ReadOnlyOptions::new(ReadOnlyBudget::unlimited())
}

pub fn node_input(i: usize) -> NodeInput {
    let mut props = BTreeMap::new();
    props.insert("rank".to_string(), PropValue::Int(i as i64));
    props.insert("site".to_string(), PropValue::String(format!("s{}", i % 3)));
    NodeInput {
        id: format!("device:{i:03}"),
        type_name: "Device".into(),
        props,
        origin: (i % 4 == 0).then(|| "designed".to_string()),
        first_seen: Some(i as i64),
        last_seen: Some(1000 + i as i64),
    }
}

pub fn edge_input(src: &str, dst: &str, type_name: &str) -> EdgeInput {
    let mut props = BTreeMap::new();
    props.insert("w".to_string(), PropValue::Float(1.5));
    EdgeInput {
        id: None,
        src: src.into(),
        dst: dst.into(),
        type_name: type_name.into(),
        props,
        origin: None,
        first_seen: None,
        last_seen: None,
    }
}

pub fn dev(i: usize) -> String {
    format!("device:{i:03}")
}

pub fn write(store: &Store, nodes: Vec<NodeInput>, edges: Vec<EdgeInput>, ts: i64) -> u64 {
    store
        .upsert(WriteRequest {
            namespace: NS.into(),
            nodes,
            edges,
            idempotency_key: None,
            source: "piece3-test".into(),
            execution_id: "exec".into(),
            ts_ms: ts,
        })
        .unwrap()
        .graph_version
}

/// 40 devices in a ring with chords, a self-loop and a parallel edge; one edge and
/// one node deactivated afterwards. (The writer refuses dangling endpoints; dangling
/// ids are covered by the golden fixtures and the builder tests.)
pub fn seed(store: &Store) {
    let nodes = (0..40).map(node_input).collect();
    let mut edges: Vec<EdgeInput> = (0..40)
        .map(|i| edge_input(&dev(i), &dev((i + 1) % 40), "LINK"))
        .collect();
    edges.extend(
        (0..40)
            .step_by(5)
            .map(|i| edge_input(&dev(i), &dev((i + 17) % 40), "CHORD")),
    );
    edges.push(edge_input(&dev(7), &dev(7), "SELF"));
    edges.push(edge_input(&dev(1), &dev(2), "ALSO"));
    write(store, nodes, edges, 10);
    store
        .deactivate(DeactivateRequest {
            namespace: NS.into(),
            ids: vec!["edge:device:005:LINK:device:006:".into(), dev(20)],
            origin: None,
            source: None,
            not_seen_since_ms: None,
            idempotency_key: None,
            execution_id: "exec".into(),
            ts_ms: 20,
        })
        .unwrap();
}

/// A data dir with one seeded v3 full snapshot; returns the store and snapshot id.
pub fn store_with_snapshot(dir: &Path) -> (Store, String) {
    let store = Store::open(cfg(dir)).unwrap();
    seed(&store);
    let info = store.create_snapshot(NS, &Scope::Full).unwrap();
    (store, info.snapshot_id)
}

pub fn ns_dir(data: &Path) -> PathBuf {
    data.join("namespaces").join(NS)
}

pub fn snap_dir(data: &Path, id: &str) -> PathBuf {
    ns_dir(data).join("snapshots").join(id)
}

pub fn manifest_path(data: &Path) -> PathBuf {
    ns_dir(data).join("manifest.json")
}

pub fn json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

pub fn put_json(path: &Path, value: &Value) {
    fs::write(path, serde_json::to_vec_pretty(value).unwrap()).unwrap();
}

pub fn manifest_format(data: &Path) -> u64 {
    json(&manifest_path(data))["format"].as_u64().unwrap_or(1)
}

/// Turn a v3 snapshot of a data dir into the exact v2 shape d825705 wrote: no
/// `graph.csr`, an unmarked `meta.json` without `namespace`/`csr`, manifest entries
/// without `csr` at the lowest format.
pub fn make_v2(data: &Path, id: &str) {
    let dir = snap_dir(data, id);
    let _ = fs::remove_file(dir.join("graph.csr"));
    v2_meta(&dir);
    let mut manifest = json(&manifest_path(data));
    for snap in manifest["snapshots"].as_array_mut().unwrap() {
        if snap["snapshot_id"] == id {
            snap.as_object_mut().unwrap().remove("csr");
        }
    }
    let has_csr = manifest["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .any(|s| s.get("csr").is_some());
    let compacted = manifest
        .get("floor_version")
        .and_then(Value::as_u64)
        .unwrap_or(0)
        > 0;
    let format = if has_csr {
        3
    } else if compacted {
        2
    } else {
        1
    };
    manifest["format"] = Value::from(format);
    put_json(&manifest_path(data), &manifest);
}

/// Rewrite a snapshot directory's `meta.json` in the v2 shape.
pub fn v2_meta(dir: &Path) {
    let mut meta = json(&dir.join("meta.json"));
    let obj = meta.as_object_mut().unwrap();
    obj.remove("format");
    obj.remove("namespace");
    obj.remove("csr");
    put_json(&dir.join("meta.json"), &meta);
}

/// Copy a snapshot directory to `<to>/<id>`.
pub fn copy_dir(from: &Path, to: &Path) -> PathBuf {
    let name = from.file_name().unwrap();
    let dest = to.join(name);
    fs::create_dir_all(&dest).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), dest.join(entry.file_name())).unwrap();
    }
    dest
}

// ---------------------------------------------------------------------------
// graph.csr bytes, recomputed independently

pub fn u32_at(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().unwrap())
}

pub fn u64_at(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
}

pub fn put_u32(b: &mut [u8], at: usize, v: u32) {
    b[at..at + 4].copy_from_slice(&v.to_le_bytes());
}

pub fn put_u64(b: &mut [u8], at: usize, v: u64) {
    b[at..at + 8].copy_from_slice(&v.to_le_bytes());
}

/// `(offset, length)` of section `k` (0-based) from the table.
pub fn section(b: &[u8], k: usize) -> (usize, usize) {
    let e = 512 + 32 * k;
    (u64_at(b, e + 8) as usize, u64_at(b, e + 16) as usize)
}

/// Recompute every section CRC, the table CRC and the header CRC.
pub fn reseal(b: &mut [u8]) {
    for k in 0..6 {
        let (off, len) = section(b, k);
        if off + len <= b.len() {
            let crc = crc32fast::hash(&b[off..off + len]);
            put_u32(b, 512 + 32 * k + 24, crc);
        }
    }
    let table = crc32fast::hash(&b[512..704]);
    put_u32(b, 360, table);
    let header = crc32fast::hash(&b[..508]);
    put_u32(b, 508, header);
}

/// Write `bytes` as the snapshot's `graph.csr` and record its digest and length in
/// `meta.json` and (if present) the data dir manifest, so only the structural checks
/// can refuse it.
pub fn install_csr(data: Option<&Path>, dir: &Path, bytes: &[u8]) {
    fs::write(dir.join("graph.csr"), bytes).unwrap();
    let digest = hex(&fsverity_digest(bytes));
    let update = |csr: &mut Value| {
        csr["csr_digest"] = Value::from(digest.clone());
        csr["bytes"] = Value::from(bytes.len() as u64);
    };
    let mut meta = json(&dir.join("meta.json"));
    update(&mut meta["csr"]);
    put_json(&dir.join("meta.json"), &meta);
    if let Some(data) = data {
        let id = dir.file_name().unwrap().to_str().unwrap().to_string();
        let mut manifest = json(&manifest_path(data));
        for snap in manifest["snapshots"].as_array_mut().unwrap() {
            if snap["snapshot_id"] == id.as_str() {
                update(&mut snap["csr"]);
            }
        }
        put_json(&manifest_path(data), &manifest);
    }
}

/// Write `bytes` as one Arrow file and record its digest in `meta.json` (and the
/// manifest), leaving `graph.csr` and its header untouched.
pub fn install_arrow(data: Option<&Path>, dir: &Path, name: &str, bytes: &[u8]) {
    fs::write(dir.join(name), bytes).unwrap();
    let key = if name == "nodes.arrow" {
        "nodes_digest"
    } else {
        "edges_digest"
    };
    let digest = hex(&fsverity_digest(bytes));
    let total = |dir: &Path| {
        fs::metadata(dir.join("nodes.arrow")).unwrap().len()
            + fs::metadata(dir.join("edges.arrow")).unwrap().len()
    };
    let bytes_total = total(dir);
    let mut meta = json(&dir.join("meta.json"));
    meta["csr"][key] = Value::from(digest.clone());
    meta["bytes"] = Value::from(bytes_total);
    put_json(&dir.join("meta.json"), &meta);
    if let Some(data) = data {
        let id = dir.file_name().unwrap().to_str().unwrap().to_string();
        let mut manifest = json(&manifest_path(data));
        for snap in manifest["snapshots"].as_array_mut().unwrap() {
            if snap["snapshot_id"] == id.as_str() {
                snap["csr"][key] = Value::from(digest.clone());
                snap["bytes"] = Value::from(bytes_total);
            }
        }
        put_json(&manifest_path(data), &manifest);
    }
}

// ---------------------------------------------------------------------------
// Owned elements

pub fn node(id: &str, active: bool) -> Node {
    Node {
        id: id.into(),
        type_name: "T".into(),
        props: BTreeMap::new(),
        first_seen: 0,
        last_seen: 0,
        active,
        origin: None,
        source: "s".into(),
        execution_id: "e".into(),
        version_created: 1,
        version_updated: 1,
    }
}

pub fn edge(id: &str, src: &str, dst: &str, active: bool) -> Edge {
    Edge {
        id: id.into(),
        src: src.into(),
        dst: dst.into(),
        type_name: "R".into(),
        props: BTreeMap::new(),
        first_seen: 0,
        last_seen: 0,
        active,
        origin: None,
        source: "s".into(),
        execution_id: "e".into(),
        version_created: 1,
        version_updated: 1,
    }
}

thread_local! {
    /// Set by the `#[ignore]`d `bless_*` tests: write golden files instead of comparing.
    pub static BLESS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Compare (or, with `EHGRAPH_BLESS=1` or inside a `bless_*` test, write) a checked-in
/// golden file.
pub fn golden(path: &Path, bytes: &[u8]) {
    if std::env::var_os("EHGRAPH_BLESS").is_some() || BLESS.with(|b| b.get()) {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, bytes).unwrap();
        return;
    }
    let want = fs::read(path).unwrap_or_else(|err| {
        panic!(
            "golden file {} is missing ({err}); run with EHGRAPH_BLESS=1 to create it",
            path.display()
        )
    });
    assert!(
        want == bytes,
        "{} differs from the writer's output",
        path.display()
    );
}

pub fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("fixtures")
}
