//! Shared fixture of the `csr_open_bench` and `ro_mount_verify` examples (included
//! with `#[path]`; not an example itself): a deterministic, realistic service graph,
//! the snapshot-directory transformations the read-only open paths need (a private
//! copy, the v2 shape, a refused `graph.csr` for the v3 `CsrPolicy::FallbackToArrow`
//! rebuild), and the PoC Cypher query mix with comparable answers over a
//! `ReadOnlySnapshot` or a bare `SessionGraph` ([`Queryable`]).
//!
//! Copies never overwrite: [`copy_snapshot_to`] creates its destination directory and
//! every file exclusively and fails on any existing entry.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use ehgraph::{
    Caller, CsrPolicy, DigestAlg, EhError, ErrorCode, ExpectedDigests, ExpectedSnapshot, Integrity,
    LegacyBinding, OpenKind, ReadOnlyBudget, ReadOnlyOptions, ReadOnlyQuery, ReadOnlySnapshot,
    VerifyLevel,
};
use ehgraph_core::{EdgeInput, NodeInput, PropValue, Scope, WriteRequest};
use ehgraph_cypher::{ExecOptions, Outcome};
use ehgraph_memory::SessionGraph;
use ehgraph_store::{SnapshotInfo, Store, StoreConfig};
use serde_json::{json, Map, Value};

/// The namespace every fixture graph lives in.
pub const NS: &str = "prod";
/// Observation time of every generated element (deterministic snapshots).
pub const TS_MS: i64 = 1_700_000_000_000;
/// Smallest node count the layout supports (every type gets at least one node).
pub const MIN_NODES: usize = 64;
/// Elements per `Store::upsert` batch.
const BATCH: usize = 25_000;
/// Services the hub node calls.
const HUB_FANOUT: usize = 2_000;

const REGIONS: [&str; 4] = ["us-east-1", "us-west-2", "eu-central-1", "ap-south-1"];
const TIERS: [&str; 3] = ["gold", "silver", "bronze"];

/// A `StoreConfig` for a fixture data directory (the same identity every time, so
/// `prepare` and `append` open the same directory).
pub fn store_config(data_dir: &Path) -> StoreConfig {
    let mut cfg = StoreConfig::for_tests(data_dir.to_path_buf());
    cfg.instance_id = "ehgraph-ro-fixture".into();
    cfg.domain = "ro-fixture".into();
    cfg
}

/// SplitMix64: a tiny deterministic PRNG (no external crate).
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in `0..n` (`n > 0`).
    pub fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }

    /// Uniform in `[0, 1)`.
    pub fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// How many nodes of each label a graph of `nodes` nodes has. A pure function of the
/// total, so a reader can recover the ids from `ReadOnlySnapshotInfo::nodes`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Layout {
    pub teams: usize,
    pub hosts: usize,
    pub dbs: usize,
    pub endpoints: usize,
    /// Services besides the hub (`svc:hub`).
    pub services: usize,
}

impl Layout {
    pub fn new(nodes: usize) -> Result<Self, String> {
        if nodes < MIN_NODES {
            return Err(format!("--nodes must be at least {MIN_NODES}, got {nodes}"));
        }
        let teams = (nodes / 100).max(1);
        let hosts = (nodes / 10).max(1);
        let dbs = (nodes / 25).max(1);
        let endpoints = (nodes * 2 / 5).max(1);
        let services = nodes - 1 - teams - hosts - dbs - endpoints;
        Ok(Self {
            teams,
            hosts,
            dbs,
            endpoints,
            services,
        })
    }

    pub fn total(&self) -> usize {
        self.teams + self.hosts + self.dbs + self.endpoints + self.services + 1
    }

    pub fn team(i: usize) -> String {
        format!("team:{i:06}")
    }

    pub fn host(i: usize) -> String {
        format!("host:{i:06}")
    }

    pub fn db(i: usize) -> String {
        format!("db:{i:06}")
    }

    pub fn endpoint(i: usize) -> String {
        format!("ep:{i:06}")
    }

    pub fn service(i: usize) -> String {
        format!("svc:{i:06}")
    }

    pub const HUB: &'static str = "svc:hub";

    /// The service the point lookup, 1-hop and 2-hop queries start from.
    pub fn probe_service(&self) -> String {
        Self::service(42 % self.services)
    }

    /// `ep:7 -CALLS-> svc:7 -CALLS-> ... svc:10 -DEPENDS_ON-> db:10` (5 hops) when the
    /// graph is large enough; the shortest path may be shorter through random edges.
    pub fn path_ends(&self) -> (String, String) {
        (Self::endpoint(7 % self.endpoints), Self::db(10 % self.dbs))
    }
}

fn props<const N: usize>(pairs: [(&str, PropValue); N]) -> BTreeMap<String, PropValue> {
    pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect()
}

fn s(v: impl Into<String>) -> PropValue {
    PropValue::String(v.into())
}

/// Buffers inputs and writes them in `BATCH`-sized upserts.
struct Writer<'s> {
    store: &'s Store,
    nodes: Vec<NodeInput>,
    edges: Vec<EdgeInput>,
    edge_target: usize,
    edges_sent: usize,
    writes: u64,
    tag: String,
}

impl Writer<'_> {
    fn node(
        &mut self,
        id: String,
        type_name: &str,
        props: BTreeMap<String, PropValue>,
    ) -> Result<(), EhError> {
        self.nodes.push(NodeInput {
            id,
            type_name: type_name.to_string(),
            props,
            origin: Some("discovered".into()),
            first_seen: None,
            last_seen: None,
        });
        if self.nodes.len() >= BATCH {
            self.flush()?;
        }
        Ok(())
    }

    fn full(&self) -> bool {
        self.edges_sent >= self.edge_target
    }

    /// Queues one edge unless the edge target is reached.
    fn edge(
        &mut self,
        src: String,
        type_name: &str,
        dst: String,
        rng: &mut Rng,
    ) -> Result<(), EhError> {
        if self.full() {
            return Ok(());
        }
        let weight = (rng.unit() * 1000.0).round() / 1000.0;
        let mut p = props([("weight", PropValue::Float(weight))]);
        if type_name == "CALLS" {
            p.insert("qps".into(), PropValue::Int(rng.below(5_000) as i64));
        }
        self.edges.push(EdgeInput {
            // An explicit, unique id per input: parallel edges never merge, so the
            // stored edge count is exactly the requested target.
            id: Some(format!("e-{}", self.edges_sent)),
            src,
            dst,
            type_name: type_name.to_string(),
            props: p,
            origin: Some("discovered".into()),
            first_seen: None,
            last_seen: None,
        });
        self.edges_sent += 1;
        if self.edges.len() >= BATCH {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), EhError> {
        if self.nodes.is_empty() && self.edges.is_empty() {
            return Ok(());
        }
        self.writes += 1;
        self.store.upsert(WriteRequest {
            namespace: NS.to_string(),
            nodes: std::mem::take(&mut self.nodes),
            edges: std::mem::take(&mut self.edges),
            idempotency_key: None,
            source: "ro-fixture".into(),
            execution_id: format!("{}-{}", self.tag, self.writes),
            ts_ms: TS_MS,
        })?;
        Ok(())
    }
}

/// What [`generate_into`] wrote.
#[derive(Debug, Clone, Copy)]
pub struct Generated {
    pub layout: Layout,
    /// Edge inputs sent: exactly the requested target, each with a unique id, so the
    /// stored edge count equals it (checked by [`generate_into`]).
    pub edge_inputs: usize,
    pub writes: u64,
}

/// Writes a deterministic service graph of exactly `nodes` nodes and `edges` edges
/// (explicit ids `e-0` .. `e-<edges-1>`) into `store`, and fails unless the store then
/// holds exactly that many: labels Service, Host, Database, Endpoint, Team; relationship
/// types CALLS, DEPENDS_ON, RUNS_ON, OWNS; mixed string/int/float/bool properties; a
/// hub service with a large fan-out; and a CALLS ring through every service so
/// multi-hop paths exist.
pub fn generate_into(
    store: &Store,
    nodes: usize,
    edges: usize,
    seed: u64,
) -> Result<Generated, String> {
    let layout = Layout::new(nodes)?;
    let mut rng = Rng::new(seed);
    let mut w = Writer {
        store,
        nodes: Vec::with_capacity(BATCH),
        edges: Vec::with_capacity(BATCH),
        edge_target: edges,
        edges_sent: 0,
        writes: 0,
        tag: format!("gen-{seed}"),
    };
    let err = |e: EhError| format!("upsert failed: {e}");
    let region = |rng: &mut Rng| s(REGIONS[rng.below(REGIONS.len())]);
    let tier = |rng: &mut Rng| s(TIERS[rng.below(TIERS.len())]);

    for i in 0..layout.teams {
        let p = props([
            ("name", s(format!("team-{i}"))),
            ("region", region(&mut rng)),
        ]);
        w.node(Layout::team(i), "Team", p).map_err(err)?;
    }
    for i in 0..layout.hosts {
        let p = props([
            ("name", s(format!("host-{i}.cluster.local"))),
            ("region", region(&mut rng)),
            ("tier", tier(&mut rng)),
            ("enabled", PropValue::Bool(rng.below(10) != 0)),
        ]);
        w.node(Layout::host(i), "Host", p).map_err(err)?;
    }
    for i in 0..layout.dbs {
        let p = props([
            ("name", s(format!("db-{i}"))),
            ("region", region(&mut rng)),
            ("tier", tier(&mut rng)),
            ("latency_ms", PropValue::Int(1 + rng.below(40) as i64)),
            ("enabled", PropValue::Bool(rng.below(20) != 0)),
        ]);
        w.node(Layout::db(i), "Database", p).map_err(err)?;
    }
    for i in 0..layout.endpoints {
        let p = props([
            ("name", s(format!("/api/v1/resource-{i}"))),
            ("latency_ms", PropValue::Int(1 + rng.below(800) as i64)),
            ("enabled", PropValue::Bool(rng.below(8) != 0)),
        ]);
        w.node(Layout::endpoint(i), "Endpoint", p).map_err(err)?;
    }
    for i in 0..layout.services {
        let p = props([
            ("name", s(format!("service-{i}"))),
            ("tier", tier(&mut rng)),
            ("region", region(&mut rng)),
            ("latency_ms", PropValue::Int(1 + rng.below(500) as i64)),
            (
                "weight",
                PropValue::Float((rng.unit() * 100.0).round() / 100.0),
            ),
            ("enabled", PropValue::Bool(rng.below(10) != 0)),
        ]);
        w.node(Layout::service(i), "Service", p).map_err(err)?;
    }
    let hub = props([
        ("name", s("gateway")),
        ("tier", s("gold")),
        ("region", s("us-east-1")),
        ("latency_ms", PropValue::Int(3)),
        ("weight", PropValue::Float(1.0)),
        ("enabled", PropValue::Bool(true)),
    ]);
    w.node(Layout::HUB.to_string(), "Service", hub)
        .map_err(err)?;
    // Every edge's endpoints exist before the edge is written.
    w.flush().map_err(err)?;

    let (svc, hosts, dbs, eps, teams) = (
        layout.services,
        layout.hosts,
        layout.dbs,
        layout.endpoints,
        layout.teams,
    );
    // Structural edges: deployment, the CALLS ring, ownership, entry points, storage.
    for i in 0..svc {
        w.edge(
            Layout::service(i),
            "RUNS_ON",
            Layout::host(i % hosts),
            &mut rng,
        )
        .map_err(err)?;
        w.edge(
            Layout::service(i),
            "CALLS",
            Layout::service((i + 1) % svc),
            &mut rng,
        )
        .map_err(err)?;
        w.edge(
            Layout::team(i % teams),
            "OWNS",
            Layout::service(i),
            &mut rng,
        )
        .map_err(err)?;
    }
    for k in 0..eps {
        w.edge(
            Layout::endpoint(k),
            "CALLS",
            Layout::service(k % svc),
            &mut rng,
        )
        .map_err(err)?;
    }
    for j in 0..dbs {
        let host = rng.below(hosts);
        w.edge(Layout::db(j), "RUNS_ON", Layout::host(host), &mut rng)
            .map_err(err)?;
        w.edge(
            Layout::service(j % svc),
            "DEPENDS_ON",
            Layout::db(j),
            &mut rng,
        )
        .map_err(err)?;
    }
    let fanout = HUB_FANOUT.min(svc);
    for f in 0..fanout {
        let dst = Layout::service(f * svc / fanout);
        w.edge(Layout::HUB.to_string(), "CALLS", dst, &mut rng)
            .map_err(err)?;
    }
    for j in 0..dbs.min(16) {
        w.edge(
            Layout::HUB.to_string(),
            "DEPENDS_ON",
            Layout::db(j),
            &mut rng,
        )
        .map_err(err)?;
    }
    // Random edges up to the target.
    while !w.full() {
        let roll = rng.below(10);
        let (src, ty, dst) = match roll {
            0..=4 => {
                let a = rng.below(svc);
                let b = (a + 1 + rng.below(svc.max(2) - 1)) % svc;
                (Layout::service(a), "CALLS", Layout::service(b))
            }
            5..=7 => (
                Layout::service(rng.below(svc)),
                "DEPENDS_ON",
                Layout::db(rng.below(dbs)),
            ),
            8 => (
                Layout::endpoint(rng.below(eps)),
                "CALLS",
                Layout::service(rng.below(svc)),
            ),
            _ => (
                Layout::team(rng.below(teams)),
                "OWNS",
                Layout::endpoint(rng.below(eps)),
            ),
        };
        w.edge(src, ty, dst, &mut rng).map_err(err)?;
    }
    w.flush().map_err(err)?;
    let head = store
        .head_footprint(NS)
        .map_err(|e| format!("head_footprint({NS}) failed: {e}"))?;
    if head.nodes != nodes as u64 || head.edges != edges as u64 {
        return Err(format!(
            "the store holds {} nodes / {} edges, requested exactly {nodes} / {edges}",
            head.nodes, head.edges
        ));
    }
    Ok(Generated {
        layout,
        edge_inputs: w.edges_sent,
        writes: w.writes,
    })
}

/// Appends `count` new nodes `ep:live-<start>` .. `ep:live-<start+count-1>`, each with
/// one edge to an existing service, one upsert per element pair (a live writer next to
/// a read-only reader).
pub fn append_into(
    store: &Store,
    start: usize,
    count: usize,
    pause: std::time::Duration,
) -> Result<u64, String> {
    let mut last = 0;
    for i in start..start + count {
        let id = format!("ep:live-{i:06}");
        let out = store
            .upsert(WriteRequest {
                namespace: NS.to_string(),
                nodes: vec![NodeInput {
                    id: id.clone(),
                    type_name: "Endpoint".into(),
                    props: props([
                        ("name", s(format!("/live/{i}"))),
                        ("latency_ms", PropValue::Int(1 + (i % 97) as i64)),
                    ]),
                    origin: Some("live".into()),
                    first_seen: None,
                    last_seen: None,
                }],
                edges: vec![EdgeInput {
                    id: None,
                    src: id,
                    dst: Layout::service(i % 16),
                    type_name: "CALLS".into(),
                    props: BTreeMap::new(),
                    origin: Some("live".into()),
                    first_seen: None,
                    last_seen: None,
                }],
                idempotency_key: None,
                source: "ro-fixture-live".into(),
                execution_id: format!("live-{i}"),
                ts_ms: TS_MS + 1 + i as i64,
            })
            .map_err(|e| format!("live upsert {i} failed: {e}"))?;
        last = out.graph_version;
        if !pause.is_zero() {
            std::thread::sleep(pause);
        }
    }
    Ok(last)
}

/// Appends a small delta in one upsert: `nodes` new Endpoint nodes (`ep:delta-<i>`)
/// and `edges` new CALLS edges (explicit ids `e-delta-<j>`) from those nodes to
/// existing services. Used to make a second, distinct snapshot. Returns the new graph
/// version.
pub fn append_delta(store: &Store, nodes: usize, edges: usize) -> Result<u64, String> {
    if nodes == 0 {
        return Err("a delta needs at least one node".into());
    }
    let node_inputs = (0..nodes)
        .map(|i| NodeInput {
            id: format!("ep:delta-{i:06}"),
            type_name: "Endpoint".into(),
            props: props([
                ("name", s(format!("/delta/{i}"))),
                ("latency_ms", PropValue::Int(1 + (i % 89) as i64)),
                ("enabled", PropValue::Bool(true)),
            ]),
            origin: Some("delta".into()),
            first_seen: None,
            last_seen: None,
        })
        .collect();
    let edge_inputs = (0..edges)
        .map(|j| EdgeInput {
            id: Some(format!("e-delta-{j:06}")),
            src: format!("ep:delta-{:06}", j % nodes),
            dst: Layout::service(j % 16),
            type_name: "CALLS".into(),
            props: props([("weight", PropValue::Float(0.5))]),
            origin: Some("delta".into()),
            first_seen: None,
            last_seen: None,
        })
        .collect();
    let out = store
        .upsert(WriteRequest {
            namespace: NS.to_string(),
            nodes: node_inputs,
            edges: edge_inputs,
            idempotency_key: None,
            source: "ro-fixture-delta".into(),
            execution_id: "delta-0".into(),
            ts_ms: TS_MS + 1,
        })
        .map_err(|e| format!("delta upsert failed: {e}"))?;
    Ok(out.graph_version)
}

/// `store.create_snapshot(NS, Full)` and the snapshot's directory inside the store.
pub fn snapshot_full(store: &Store) -> Result<(SnapshotInfo, PathBuf), String> {
    let info = store
        .create_snapshot(NS, &Scope::Full)
        .map_err(|e| format!("create_snapshot failed: {e}"))?;
    let dir = snapshot_dir_in(store.data_dir(), &info.snapshot_id);
    Ok((info, dir))
}

/// `<data_dir>/namespaces/<NS>/snapshots/<id>`.
pub fn snapshot_dir_in(data_dir: &Path, snapshot_id: &str) -> PathBuf {
    data_dir
        .join("namespaces")
        .join(NS)
        .join("snapshots")
        .join(snapshot_id)
}

/// Copies the regular files of snapshot directory `from` to `<to>/<snapshot id>`
/// (fresh inodes: no fs-verity, nothing else writes them). `to` is created if missing;
/// `<to>/<snapshot id>` must not exist ([`copy_snapshot_to`]).
pub fn copy_snapshot(from: &Path, to: &Path) -> Result<PathBuf, String> {
    let name = from
        .file_name()
        .ok_or_else(|| format!("{} has no directory name", from.display()))?;
    fs::create_dir_all(to).map_err(|e| format!("create {}: {e}", to.display()))?;
    let dest = to.join(name);
    copy_snapshot_to(from, &dest)?;
    Ok(dest)
}

/// Copies the regular files of snapshot directory `from` into exactly `dest`, which
/// this call creates and which must not exist yet (any existing entry at `dest`,
/// directory, file or symlink, dangling or not, is an error).
///
/// Never overwrites and never follows a destination symlink: `dest` is made with
/// `mkdir` (`EEXIST` on any existing entry, symlinks included, without following them)
/// and every file with `O_CREAT | O_EXCL` (`OpenOptions::create_new`), which fails
/// atomically with `EEXIST` on any existing entry, a dangling symlink included. Only
/// source entries that are regular files (not symlinks) are copied.
pub fn copy_snapshot_to(from: &Path, dest: &Path) -> Result<(), String> {
    fs::create_dir(dest).map_err(|e| {
        format!(
            "create {} (it must not exist yet; nothing is overwritten): {e}",
            dest.display()
        )
    })?;
    let entries = fs::read_dir(from).map_err(|e| format!("read {}: {e}", from.display()))?;
    for entry in entries {
        let entry = entry.map_err(|e| format!("read {}: {e}", from.display()))?;
        // `DirEntry::file_type` does not follow symlinks: a symlink is skipped.
        if !entry.file_type().map(|t| t.is_file()).unwrap_or(false) {
            continue;
        }
        let source = entry.path();
        let target = dest.join(entry.file_name());
        let err = |what: &str, e: std::io::Error| {
            format!(
                "copy {} -> {}: {what}: {e}",
                source.display(),
                target.display()
            )
        };
        let mut src = fs::File::open(&source).map_err(|e| err("open source", e))?;
        let mut dst = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&target)
            .map_err(|e| err("create destination (create_new)", e))?;
        std::io::copy(&mut src, &mut dst).map_err(|e| err("write", e))?;
        dst.sync_all().map_err(|e| err("fsync", e))?;
    }
    Ok(())
}

/// Lists a v2-shaped copy of the v3 snapshot directory `from` (a snapshot of
/// `data_dir`'s namespace [`NS`]) in that namespace's `manifest.json` as snapshot
/// `v2_id`, the shape a store upgraded from v2 carries: the files land in
/// `<data_dir>/namespaces/<NS>/snapshots/<v2_id>` ([`make_v2`]: no `graph.csr`, a
/// `meta.json` without `format`, `namespace` and `csr`, renamed to `v2_id`), and its
/// manifest entry (the eight `meta.json` entry fields, no `csr` block) is inserted
/// just before `from`'s entry, so `from` stays the newest full snapshot for
/// `SnapshotSelector::LatestFull` and for the store's own recovery. The manifest
/// `version` is bumped, as a snapshot publication does, and the manifest is replaced
/// atomically ([`atomic_write`]). `v2_id` must name the same graph version as `from`.
/// The store must not be open. Returns the new snapshot directory.
pub fn list_v2_snapshot(data_dir: &Path, from: &Path, v2_id: &str) -> Result<PathBuf, String> {
    let v3_id = from
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| format!("{} has no usable directory name", from.display()))?
        .to_string();
    let dest = snapshot_dir_in(data_dir, v2_id);
    if dest.exists() {
        return Err(format!("{} already exists", dest.display()));
    }
    copy_snapshot_to(from, &dest)?;
    make_v2(&dest)?;
    let meta_path = dest.join("meta.json");
    let mut meta = read_json(&meta_path)?;
    meta["snapshot_id"] = Value::from(v2_id);
    write_json(&meta_path, &meta)?;
    let mut entry = Map::new();
    for key in [
        "snapshot_id",
        "graph_version",
        "scope",
        "nodes",
        "edges",
        "bytes",
        "created_at_ms",
        "full",
    ] {
        let value = meta
            .get(key)
            .cloned()
            .ok_or_else(|| format!("{} has no {key}", meta_path.display()))?;
        entry.insert(key.to_string(), value);
    }

    let manifest_path = data_dir.join("namespaces").join(NS).join("manifest.json");
    let mut manifest = read_json(&manifest_path)?;
    let snapshots = manifest["snapshots"]
        .as_array_mut()
        .ok_or_else(|| format!("{} has no snapshots list", manifest_path.display()))?;
    if snapshots
        .iter()
        .any(|s| s["snapshot_id"].as_str() == Some(v2_id))
    {
        return Err(format!("{} already lists {v2_id}", manifest_path.display()));
    }
    let at = snapshots
        .iter()
        .position(|s| s["snapshot_id"].as_str() == Some(v3_id.as_str()))
        .ok_or_else(|| format!("{} does not list {v3_id}", manifest_path.display()))?;
    snapshots.insert(at, Value::Object(entry));
    let version = manifest["version"]
        .as_u64()
        .ok_or_else(|| format!("{} has no version", manifest_path.display()))?;
    manifest["version"] = Value::from(version + 1);
    let bytes = serde_json::to_vec_pretty(&manifest).map_err(|e| e.to_string())?;
    atomic_write(&manifest_path, &bytes)?;
    Ok(dest)
}

/// The store's publication of one file (`ehgraph_store`'s `atomic_write`): create the
/// parent directory if missing, write `<path>.tmp` and fsync it, rename it over
/// `path`, then fsync the parent directory.
pub fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), String> {
    use std::io::Write;
    let err = |what: &str, p: &Path, e: std::io::Error| format!("{what} {}: {e}", p.display());
    let parent = path
        .parent()
        .ok_or_else(|| format!("{} has no parent directory", path.display()))?;
    fs::create_dir_all(parent).map_err(|e| err("create", parent, e))?;
    let tmp = path.with_extension("tmp");
    {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)
            .map_err(|e| err("create", &tmp, e))?;
        file.write_all(bytes)
            .and_then(|()| file.sync_all())
            .map_err(|e| err("write", &tmp, e))?;
    }
    fs::rename(&tmp, path).map_err(|e| err("rename onto", path, e))?;
    fs::File::open(parent)
        .and_then(|dir| dir.sync_all())
        .map_err(|e| err("fsync", parent, e))
}

/// Turns a copied v3 snapshot directory into the v2 shape: no `graph.csr`, and a
/// `meta.json` without `format`, `namespace` and `csr` (the shape a pre-v3 store
/// wrote; the same transformation `tests/readonly_snapshot.rs` uses).
pub fn make_v2(dir: &Path) -> Result<(), String> {
    let csr = dir.join("graph.csr");
    fs::remove_file(&csr).map_err(|e| format!("remove {}: {e}", csr.display()))?;
    let path = dir.join("meta.json");
    let mut meta = read_json(&path)?;
    let obj = meta
        .as_object_mut()
        .ok_or_else(|| format!("{} is not a JSON object", path.display()))?;
    for key in ["format", "namespace", "csr"] {
        obj.remove(key);
    }
    write_json(&path, &meta)
}

/// Makes a copied v3 snapshot's `graph.csr` refused at its first check (its size no
/// longer matches `meta.json`), so an open with [`CsrPolicy::FallbackToArrow`] skips
/// the CSR at once and rebuilds the graph from the (digest-verified) Arrow files: the
/// owned Arrow rebuild of exactly this snapshot's rows. There is no "always rebuild"
/// policy; this is how a tool forces one.
pub fn make_csr_refused(dir: &Path) -> Result<(), String> {
    let csr = dir.join("graph.csr");
    fs::write(&csr, b"").map_err(|e| format!("truncate {}: {e}", csr.display()))
}

pub fn read_json(path: &Path) -> Result<Value, String> {
    let bytes = fs::read(path).map_err(|e| format!("read {}: {e}", path.display()))?;
    serde_json::from_slice(&bytes).map_err(|e| format!("parse {}: {e}", path.display()))
}

pub fn write_json(path: &Path, value: &Value) -> Result<(), String> {
    let bytes = serde_json::to_vec_pretty(value).map_err(|e| e.to_string())?;
    fs::write(path, bytes).map_err(|e| format!("write {}: {e}", path.display()))
}

fn parse_hex32(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(text.get(2 * i..2 * i + 2)?, 16).ok()?;
    }
    Some(out)
}

/// The digests a v3 `meta.json` records, as [`ExpectedDigests`]. Only for benchmarks
/// of `VerifyLevel::Structural` over a fixture this process generated: in production
/// the digests must come from an authenticated source, never the bundle itself.
pub fn digests_from_meta(dir: &Path) -> Result<ExpectedDigests, String> {
    let meta = read_json(&dir.join("meta.json"))?;
    let field = |name: &str| {
        meta["csr"][name]
            .as_str()
            .and_then(parse_hex32)
            .ok_or_else(|| format!("meta.json csr.{name} is missing or not a hex digest"))
    };
    Ok(ExpectedDigests {
        alg: DigestAlg::FsVeritySha256_4k,
        nodes: field("nodes_digest")?,
        edges: field("edges_digest")?,
        csr: Some(field("csr_digest")?),
    })
}

pub fn expect() -> ExpectedSnapshot {
    ExpectedSnapshot {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    }
}

pub fn options(integrity: Integrity, verify: VerifyLevel, csr: CsrPolicy) -> ReadOnlyOptions {
    let mut o = ReadOnlyOptions::new(ReadOnlyBudget::unlimited());
    o.integrity = integrity;
    o.verify = verify;
    o.csr = csr;
    o
}

/// The owned Arrow rebuild of a [`make_csr_refused`] copy.
pub fn open_arrow_rebuild(dir: &Path, o: &ReadOnlyOptions) -> Result<ReadOnlySnapshot, String> {
    let mut o = o.clone();
    o.csr = CsrPolicy::FallbackToArrow;
    let snap = ReadOnlySnapshot::open_dir(dir, &expect(), &o)
        .map_err(|e| format!("Arrow rebuild open of {}: {e}", dir.display()))?;
    match &snap.info().kind {
        OpenKind::ArrowRebuild { .. } => Ok(snap),
        other => Err(format!("expected an Arrow rebuild, got {other:?}")),
    }
}

/// A v2 directory bound to [`NS`] (`open_v2_snapshot_dir`).
pub fn open_v2(dir: &Path, o: &ReadOnlyOptions) -> Result<ReadOnlySnapshot, String> {
    let bind = LegacyBinding {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    ReadOnlySnapshot::open_v2_snapshot_dir(dir, &bind, o)
        .map_err(|e| format!("v2 open of {}: {e}", dir.display()))
}

/// Compact text of an open kind for reports.
pub fn kind_label(kind: &OpenKind) -> String {
    match kind {
        OpenKind::Mapped { verity } => format!("Mapped{{verity:{verity}}}"),
        OpenKind::Heap => "Heap".into(),
        OpenKind::ArrowRebuild { reason } => format!("ArrowRebuild({reason:?})"),
    }
}

/// One named statement of the PoC mix.
#[derive(Debug, Clone)]
pub struct Query {
    pub name: &'static str,
    pub cypher: String,
}

/// The point lookup (by id) of the probe service. Answer-equivalence checks only
/// ([`all_queries`]): it is not part of the timed [`query_mix`].
pub fn point_lookup(layout: &Layout) -> Query {
    Query {
        name: "point_lookup",
        cypher: format!("MATCH (n {{id:'{}'}}) RETURN n", layout.probe_service()),
    }
}

/// The 1-hop expansion. `csr_open_bench sample` runs it as the very first statement
/// after an open (`first_query_ms`, the open-to-first-answer claim), and again as the
/// first query of the timed [`query_mix`].
pub fn one_hop(layout: &Layout) -> Query {
    let probe = layout.probe_service();
    Query {
        name: "one_hop",
        cypher: format!(
            "MATCH (a {{id:'{probe}'}})-[r]-(b) RETURN type(r) AS t, b.id AS id ORDER BY t, id"
        ),
    }
}

/// The section 8 query mix, exactly these four statements in this order: 1-hop,
/// 2-hop distinct, shortestPath (up to 6 hops), filtered 2-hop aggregation. This is
/// what `csr_open_bench sample` times as `query_mix_ms`; the point lookup and the
/// property aggregation are not part of it.
pub fn query_mix(layout: &Layout) -> Vec<Query> {
    let probe = layout.probe_service();
    let (from, to) = layout.path_ends();
    vec![
        one_hop(layout),
        Query {
            name: "two_hop_distinct",
            cypher: format!("MATCH (a {{id:'{probe}'}})-[*2]->(x) RETURN count(DISTINCT x) AS c"),
        },
        Query {
            name: "shortest_path_6",
            cypher: format!(
                "MATCH p = shortestPath((a {{id:'{from}'}})-[*..6]->(b {{id:'{to}'}})) \
                 RETURN p, length(p)"
            ),
        },
        Query {
            name: "filtered_two_hop_agg",
            cypher: format!(
                "MATCH (h {{id:'{}'}})-[:CALLS]->(s:Service)-[:DEPENDS_ON]->(d:Database) \
                 WHERE s.tier = 'gold' \
                 RETURN d.region AS region, count(*) AS c, sum(s.latency_ms) AS lat \
                 ORDER BY region",
                Layout::HUB
            ),
        },
    ]
}

/// The parse-and-discard property aggregation (every node's properties decoded). Run
/// apart from [`query_mix`] (`prop_agg_ms`, after the `after_mix` RSS reading).
pub fn prop_agg() -> Query {
    Query {
        name: "prop_agg",
        cypher:
            "MATCH (n) WHERE n.latency_ms IS NOT NULL RETURN count(*) AS c, sum(n.latency_ms) AS s"
                .into(),
    }
}

/// Every statement whose answers are compared across open paths, in a fixed order:
/// the point lookup, the four [`query_mix`] queries and the property aggregation.
pub fn all_queries(layout: &Layout) -> Vec<Query> {
    let mut all = vec![point_lookup(layout)];
    all.extend(query_mix(layout));
    all.push(prop_agg());
    all
}

/// Something the PoC statements can run against: a [`ReadOnlySnapshot`] (through its
/// public `cypher_as`), or a bare [`SessionGraph`], the graph today's direct Arrow
/// snapshot loader builds (`csr_open_bench`'s `arrow-rebuild` baseline).
pub trait Queryable {
    /// `(graph_version, outcome)` of one read-only statement run for `caller`.
    fn run_cypher(&self, caller: &Caller, cypher: &str) -> Result<(u64, Outcome), EhError>;
}

/// Row bound both [`Queryable`] impls run with: the `graph.cypher` cap (1 000 000),
/// not the 100 000 default, so whole-graph statements such as [`prop_agg`] (which
/// visits every node) work at Size M (~100k nodes) and above.
pub const QUERY_MAX_ROWS: usize = 1_000_000;

impl Queryable for ReadOnlySnapshot {
    fn run_cypher(&self, caller: &Caller, cypher: &str) -> Result<(u64, Outcome), EhError> {
        let query = ReadOnlyQuery {
            max_rows: Some(QUERY_MAX_ROWS),
            ..ReadOnlyQuery::default()
        };
        let run = self.cypher_as(caller, cypher, &Map::new(), &query)?;
        Ok((run.graph_version, run.outcome))
    }
}

/// Executes exactly as `ReadOnlySnapshot::cypher_as` does with
/// `ReadOnlyQuery { max_rows: Some(QUERY_MAX_ROWS), .. }` (same parse, authorization
/// against [`NS`], read-only refusal and `ExecOptions`, including the row bound), so
/// answers compare equal across both.
impl Queryable for SessionGraph {
    fn run_cypher(&self, caller: &Caller, cypher: &str) -> Result<(u64, Outcome), EhError> {
        let parsed = ehgraph_cypher::parse(cypher)?;
        let updating = parsed.is_updating();
        caller.require(NS, updating)?;
        if updating {
            return Err(EhError::new(
                ErrorCode::ReadOnlySession,
                "updating Cypher is not supported on a read-only graph",
            ));
        }
        let opts = ExecOptions {
            execution_id: "cypher:0".to_string(),
            max_rows: QUERY_MAX_ROWS,
            ..ExecOptions::default()
        };
        let outcome = ehgraph_cypher::execute(self, &parsed, &BTreeMap::new(), &opts)
            .map_err(EhError::from)?;
        Ok((self.version, outcome))
    }
}

/// `(graph_version, columns, rows)` of one statement, or its error, as JSON.
pub fn answer<Q: Queryable + ?Sized>(snap: &Q, cypher: &str) -> Value {
    let caller = Caller::full("ro-fixture");
    match snap.run_cypher(&caller, cypher) {
        Ok((graph_version, outcome)) => {
            let rows = outcome.rows_json();
            json!({
                "graph_version": graph_version,
                "columns": outcome.columns,
                "rows": rows,
            })
        }
        Err(err) => json!({"error": {"code": format!("{:?}", err.code), "message": err.message}}),
    }
}

/// Every answer of [`all_queries`], keyed by query name.
pub fn answers<Q: Queryable + ?Sized>(snap: &Q, layout: &Layout) -> Map<String, Value> {
    all_queries(layout)
        .into_iter()
        .map(|q| (q.name.to_string(), answer(snap, &q.cypher)))
        .collect()
}

/// `Err` naming every query whose answer differs (or failed).
pub fn compare_answers(
    what: &str,
    got: &Map<String, Value>,
    want: &Map<String, Value>,
) -> Result<(), String> {
    let mut bad = Vec::new();
    for (name, w) in want {
        if w.get("error").is_some() {
            bad.push(format!("{name}: the reference failed: {w}"));
        } else if got.get(name) != Some(w) {
            bad.push(format!(
                "{name}: got {}, want {w}",
                got.get(name).cloned().unwrap_or(Value::Null)
            ));
        }
    }
    for name in got.keys() {
        if !want.contains_key(name) {
            bad.push(format!("{name}: not in the reference"));
        }
    }
    if bad.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "{what}: {} mismatches:\n  {}",
            bad.len(),
            bad.join("\n  ")
        ))
    }
}
