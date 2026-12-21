//! Shared fixtures of the piece-3 backup/restore tests (4.1, 4.2).
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ehgraph_backup::{FsStore, ObjectStore, STAGING_MAGIC, STAGING_SENTINEL};
use ehgraph_core::{EdgeInput, EhError, NodeInput, Scope, WriteRequest};
use ehgraph_store::{ReadOnlyBudget, ReadOnlyOptions, Store, StoreConfig};
use serde_json::Value;

pub const NS: &str = "lab";

pub fn cfg(dir: &Path) -> StoreConfig {
    let mut cfg = StoreConfig::for_tests(dir.to_path_buf());
    cfg.seal_max_age = Duration::ZERO;
    cfg.idempotency.max_age_ms = 1;
    cfg
}

pub fn open(dir: &Path) -> Store {
    Store::open(cfg(dir)).unwrap()
}

pub fn opts() -> ReadOnlyOptions {
    ReadOnlyOptions::new(ReadOnlyBudget::unlimited())
}

pub fn node(id: &str, tag: &str) -> NodeInput {
    let mut props = BTreeMap::new();
    props.insert(
        "tag".to_string(),
        ehgraph_core::PropValue::String(tag.into()),
    );
    NodeInput {
        id: id.into(),
        type_name: "Device".into(),
        props,
        origin: None,
        first_seen: Some(10),
        last_seen: Some(10),
    }
}

pub fn link(src: &str, dst: &str) -> EdgeInput {
    EdgeInput {
        id: None,
        src: src.into(),
        dst: dst.into(),
        type_name: "LINK".into(),
        props: Default::default(),
        origin: None,
        first_seen: None,
        last_seen: None,
    }
}

/// One write of `nodes` (tagged `tag`) and a chain of links between them.
pub fn write_in(store: &Store, ns: &str, ids: &[&str], tag: &str) -> u64 {
    let nodes = ids.iter().map(|id| node(id, tag)).collect();
    let edges = ids.windows(2).map(|w| link(w[0], w[1])).collect();
    store
        .upsert(WriteRequest {
            namespace: ns.into(),
            nodes,
            edges,
            idempotency_key: None,
            source: "backup-piece3".into(),
            execution_id: "exec".into(),
            ts_ms: 10,
        })
        .unwrap()
        .graph_version
}

pub fn write(store: &Store, ids: &[&str], tag: &str) -> u64 {
    write_in(store, NS, ids, tag)
}

/// A store in `dir` with a few writes and one v3 full snapshot of `lab`.
pub fn v3_store(dir: &Path) -> (Store, String) {
    let store = open(dir);
    write(&store, &["device:a", "device:b", "device:c"], "one");
    write(&store, &["device:c", "device:d"], "two");
    let info = store.create_snapshot(NS, &Scope::Full).unwrap();
    (store, info.snapshot_id)
}

pub fn json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

pub fn put_json(path: &Path, value: &Value) {
    fs::write(path, serde_json::to_vec_pretty(value).unwrap()).unwrap();
}

/// Every entry under `dir` (relative path -> file bytes, `None` for a directory,
/// `Some(b"-> target")` for a symlink), for byte-identical comparisons.
pub fn tree(dir: &Path) -> BTreeMap<String, Option<Vec<u8>>> {
    fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<String, Option<Vec<u8>>>) {
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries {
            let entry = entry.unwrap();
            let path = entry.path();
            let rel = path
                .strip_prefix(root)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/");
            let kind = entry.file_type().unwrap();
            if kind.is_symlink() {
                let target = fs::read_link(&path).unwrap();
                out.insert(rel, Some(format!("-> {}", target.display()).into_bytes()));
            } else if kind.is_dir() {
                out.insert(rel, None);
                walk(root, &path, out);
            } else {
                out.insert(rel, Some(fs::read(&path).unwrap()));
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(dir, dir, &mut out);
    out
}

/// Names in `dir` that look like restore staging directories (`.restore-*` or
/// `.<name>.restore-*`).
pub fn staging_entries(dir: &Path) -> Vec<String> {
    let Ok(entries) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut out: Vec<String> = entries
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.contains(".restore-"))
        .collect();
    out.sort();
    out
}

/// The sentinel content a restore into `dest` writes.
pub fn sentinel_for(dest: &Path) -> Vec<u8> {
    let mut out = STAGING_MAGIC.to_vec();
    out.extend_from_slice(dest.as_os_str().to_string_lossy().as_bytes());
    out
}

/// The canonical destination of `data_dir` (it may not exist yet).
pub fn canonical_dest(data_dir: &Path) -> PathBuf {
    if data_dir.exists() {
        fs::canonicalize(data_dir).unwrap()
    } else {
        fs::canonicalize(data_dir.parent().unwrap())
            .unwrap()
            .join(data_dir.file_name().unwrap())
    }
}

/// A staging directory at `path` holding a valid sentinel for `dest`, plus a file.
pub fn owned_staging(path: &Path, dest: &Path) {
    fs::create_dir_all(path).unwrap();
    fs::write(path.join(STAGING_SENTINEL), sentinel_for(dest)).unwrap();
    fs::write(path.join("instance.json"), b"partial").unwrap();
}

/// Kinds of `.restore-*` directories that a restore must never treat as its own.
pub const UNOWNED: [&str; 6] = [
    "no-sentinel",
    "wrong-magic",
    "truncated",
    "other-dest",
    "dir-sentinel",
    "symlink-sentinel",
];

/// Create an unowned staging directory of kind `kind` at `path` (relative to `dest`).
pub fn unowned_staging(path: &Path, dest: &Path, kind: &str) {
    fs::create_dir_all(path).unwrap();
    fs::write(path.join("payload"), b"someone else's").unwrap();
    let sentinel = path.join(STAGING_SENTINEL);
    match kind {
        "no-sentinel" => {}
        "wrong-magic" => {
            let mut bytes = b"EHGRAPH-RESTORE-STAGING v2\n".to_vec();
            bytes.extend_from_slice(dest.to_string_lossy().as_bytes());
            fs::write(&sentinel, bytes).unwrap();
        }
        "truncated" => fs::write(&sentinel, &STAGING_MAGIC[..10]).unwrap(),
        "other-dest" => {
            fs::write(&sentinel, sentinel_for(&dest.with_file_name("elsewhere"))).unwrap()
        }
        "dir-sentinel" => fs::create_dir(&sentinel).unwrap(),
        "symlink-sentinel" => {
            let real = path.join("real-sentinel");
            fs::write(&real, sentinel_for(dest)).unwrap();
            #[cfg(unix)]
            std::os::unix::fs::symlink(&real, &sentinel).unwrap();
        }
        other => panic!("unknown kind {other}"),
    }
}

/// One observed object-store call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    Get(String),
    List,
    Put(String),
    PutIfAbsent(String),
    Sha(String),
}

/// What the hook makes of a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    Pass,
    /// `get` answers `None` (or a put/list fails, for other ops).
    Missing,
    /// `get` answers the first half of the bytes.
    Truncate,
    /// The call fails with an I/O error (`UNAVAILABLE`, transient).
    Eio,
    /// The call fails with an authorization error (`UNAUTHORIZED`, permanent).
    Denied,
    /// The call fails with an invalid-configuration error (`INVALID_ARGUMENT`,
    /// permanent).
    Invalid,
}

impl Fault {
    /// The error a failing call returns for this fault.
    pub fn error(self, what: &str) -> EhError {
        match self {
            Fault::Denied => EhError::unauthorized(format!("injected permission denied on {what}")),
            Fault::Invalid => EhError::invalid(format!("injected invalid configuration on {what}")),
            _ => eio(what),
        }
    }
}

pub type Hook = Box<dyn FnMut(&Op, &FsStore) -> Fault + Send>;

/// An [`FsStore`] that records every call and lets a hook interleave other work or
/// inject a fault.
pub struct Spy {
    pub inner: FsStore,
    pub log: Mutex<Vec<Op>>,
    hook: Mutex<Option<Hook>>,
    pub sha_calls: AtomicUsize,
}

impl std::fmt::Debug for Spy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Spy").field("inner", &self.inner).finish()
    }
}

impl Spy {
    pub fn new(root: &Path) -> Arc<Self> {
        Arc::new(Self {
            inner: FsStore::new(root),
            log: Mutex::new(Vec::new()),
            hook: Mutex::new(None),
            sha_calls: AtomicUsize::new(0),
        })
    }

    pub fn set_hook(&self, hook: impl FnMut(&Op, &FsStore) -> Fault + Send + 'static) {
        *self.hook.lock().unwrap() = Some(Box::new(hook));
    }

    pub fn clear_hook(&self) {
        *self.hook.lock().unwrap() = None;
    }

    pub fn ops(&self) -> Vec<Op> {
        self.log.lock().unwrap().clone()
    }

    pub fn clear_log(&self) {
        self.log.lock().unwrap().clear();
        self.sha_calls.store(0, Ordering::SeqCst);
    }

    pub fn gets_of(&self, key: &str) -> usize {
        self.ops()
            .iter()
            .filter(|op| **op == Op::Get(key.into()))
            .count()
    }

    fn observe(&self, op: Op) -> Fault {
        self.log.lock().unwrap().push(op.clone());
        let mut hook = self.hook.lock().unwrap();
        match hook.as_mut() {
            Some(hook) => hook(&op, &self.inner),
            None => Fault::Pass,
        }
    }
}

fn eio(what: &str) -> EhError {
    EhError::unavailable(format!("injected EIO on {what}"))
}

impl ObjectStore for Spy {
    fn describe(&self) -> String {
        self.inner.describe()
    }

    fn put_if_absent(&self, key: &str, bytes: &[u8]) -> Result<bool, EhError> {
        match self.observe(Op::PutIfAbsent(key.into())) {
            Fault::Pass => self.inner.put_if_absent(key, bytes),
            _ => Err(eio(key)),
        }
    }

    fn put_file_if_absent(&self, key: &str, src: &Path) -> Result<bool, EhError> {
        match self.observe(Op::PutIfAbsent(key.into())) {
            Fault::Pass => self.inner.put_file_if_absent(key, src),
            _ => Err(eio(key)),
        }
    }

    fn put(&self, key: &str, bytes: &[u8]) -> Result<(), EhError> {
        match self.observe(Op::Put(key.into())) {
            Fault::Pass => self.inner.put(key, bytes),
            _ => Err(eio(key)),
        }
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, EhError> {
        match self.observe(Op::Get(key.into())) {
            Fault::Pass => self.inner.get(key),
            Fault::Missing => Ok(None),
            Fault::Truncate => Ok(self.inner.get(key)?.map(|mut b| {
                b.truncate(b.len() / 2);
                b
            })),
            fault => Err(fault.error(key)),
        }
    }

    /// Logged as [`Op::Get`] (one read of `key`), with the same faults: a truncated
    /// read streams the first half of the bytes.
    fn get_to_writer(&self, key: &str, writer: &mut dyn Write) -> Result<Option<u64>, EhError> {
        match self.observe(Op::Get(key.into())) {
            Fault::Pass => self.inner.get_to_writer(key, writer),
            Fault::Missing => Ok(None),
            Fault::Truncate => match self.inner.get(key)? {
                Some(bytes) => {
                    let half = &bytes[..bytes.len() / 2];
                    writer
                        .write_all(half)
                        .map_err(|err| EhError::unavailable(err.to_string()))?;
                    Ok(Some(half.len() as u64))
                }
                None => Ok(None),
            },
            fault => Err(fault.error(key)),
        }
    }

    fn exists(&self, key: &str) -> Result<bool, EhError> {
        self.inner.exists(key)
    }

    fn list(&self) -> Result<Vec<String>, EhError> {
        match self.observe(Op::List) {
            Fault::Pass => self.inner.list(),
            _ => Err(eio("list")),
        }
    }

    fn sha256(&self, key: &str) -> Result<Option<[u8; 32]>, EhError> {
        self.sha_calls.fetch_add(1, Ordering::SeqCst);
        match self.observe(Op::Sha(key.into())) {
            Fault::Pass => self.inner.sha256(key),
            _ => Err(eio(key)),
        }
    }
}

/// The destination of a failed restore into an absent `data` is untouched: it does
/// not exist and no staging sibling is left in `parent`.
pub fn assert_destination_untouched(parent: &Path, data: &Path) {
    assert!(!data.exists(), "{} was created", data.display());
    assert!(
        staging_entries(parent).is_empty(),
        "{:?}",
        staging_entries(parent)
    );
}

/// The post-conditions of a successful restore into `data` that returned
/// `checkpoint` (4.2): exactly the checkpoint's namespaces; per namespace head <=
/// manifest, the head reaching the returned `backed_up_version`, every named leaf
/// present and nothing unnamed; no sentinel or marker. These are checked on the
/// files before anything opens them (an open may tidy the directory); then the
/// directory opens writable (reaching every `backed_up_version`) and, for every
/// namespace with a full snapshot, read-only.
pub fn assert_restored_coherent(data: &Path, checkpoint: &ehgraph_backup::Checkpoint) {
    use ehgraph_store::{BackupHead, BackupManifest, SnapshotFiles, SnapshotSelector};
    let ns_root = data.join("namespaces");
    let mut on_disk: Vec<String> = fs::read_dir(&ns_root)
        .map(|entries| {
            entries
                .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                .collect()
        })
        .unwrap_or_default();
    on_disk.sort();
    let want: Vec<String> = checkpoint.namespaces.keys().cloned().collect();
    assert_eq!(on_disk, want, "restored namespaces of {}", data.display());
    let mut with_full_snapshot = Vec::new();
    for (ns, shipped) in &checkpoint.namespaces {
        let dir = ns_root.join(ns);
        let manifest_path = dir.join("manifest.json");
        let head_path = dir.join("head.json");
        let manifest =
            BackupManifest::decode(&fs::read(&manifest_path).unwrap(), &manifest_path).unwrap();
        let head = BackupHead::decode(&fs::read(&head_path).unwrap(), &head_path).unwrap();
        assert!(
            head.manifest_version <= manifest.version && head.sealed_version <= manifest.cover(),
            "{ns}: head {head:?} is ahead of manifest version {} cover {}",
            manifest.version,
            manifest.cover()
        );
        assert!(
            head.sealed_version >= shipped.backed_up_version,
            "{ns}: head sealed_version {} below backed_up_version {}",
            head.sealed_version,
            shipped.backed_up_version
        );
        let named: std::collections::BTreeSet<String> = manifest.leaves().into_iter().collect();
        let present: std::collections::BTreeSet<String> = tree(&dir)
            .into_iter()
            .filter(|(rel, bytes)| bytes.is_some() && rel != "manifest.json" && rel != "head.json")
            .map(|(rel, _)| rel)
            .collect();
        assert_eq!(
            present, named,
            "{ns}: restored leaves must be exactly the named ones"
        );
        if manifest.snapshots.iter().any(|snap| snap.full) {
            with_full_snapshot.push(ns.clone());
        }
    }
    assert!(!tree(data).keys().any(|k| k.contains(STAGING_SENTINEL)));
    assert!(!data.join(ehgraph_store::RESTORE_INCOMPLETE).exists());
    {
        let store = open(data);
        for (ns, shipped) in &checkpoint.namespaces {
            assert!(
                store.head(ns).unwrap() >= shipped.backed_up_version,
                "{ns}: reopened head below backed_up_version {}",
                shipped.backed_up_version
            );
        }
    }
    for ns in with_full_snapshot {
        SnapshotFiles::open_in_data_dir(data, &ns, SnapshotSelector::LatestFull, &opts())
            .unwrap_or_else(|e| panic!("{ns}: read-only open: {}", e.message));
    }
}

/// Is `key` an immutable leaf restore downloads (a part or a snapshot file)?
pub fn is_leaf(key: &str) -> bool {
    key.starts_with("namespaces/") && (key.contains("/changelog/") || key.contains("/snapshots/"))
}

/// Copy a directory tree.
pub fn copy_tree(from: &Path, to: &Path) {
    fs::create_dir_all(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let dest = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &dest);
        } else {
            fs::copy(entry.path(), &dest).unwrap();
        }
    }
}
