//! Restore (piece 3, section 4.2): a coherent, once-only read of the prefix, a
//! preflight on the captured bytes, a staged and validated download, and an atomic
//! publish.
//!
//! **Safety rests only on checks of captured bytes**, never on cross-key timing: every
//! cross-object relation restore relies on is checked on the bytes it will write, so a
//! stale or reordered read makes it retry or refuse, never write an incoherent
//! directory. The [`ObjectStore`] consistency contract is needed for progress only.
//!
//! Nothing is written to the destination until every object is fetched and validated
//! in a private staging directory on the destination's filesystem. A staging directory
//! is **ours** only if it holds a regular-file [`STAGING_SENTINEL`] whose content is
//! [`STAGING_MAGIC`] followed by this restore's canonical destination path, or if its
//! sibling tombstone (`<dir>`[`STAGING_TOMBSTONE_SUFFIX`], the same content) exists
//! because its removal was under way; every orphan removal removes only such
//! directories (and orphan tombstones with that content).

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use ehgraph_core::{validate_namespace, EhError, ErrorCode};
use ehgraph_store::format::{CSR_SNAPSHOT_FORMAT, STORE_FORMAT};
use ehgraph_store::vdigest::{parse_hex_digest, FsVerityHasher};
use ehgraph_store::{
    BackupHead, BackupInstance, BackupManifest, SnapshotMeta, SnapshotMetaFile,
    MAX_SNAPSHOT_META_BYTES, RESTORE_INCOMPLETE,
};

use serde::Deserialize;

use crate::object::{check_key, create_dir_durable, ObjectStore};
use crate::{decode_checkpoint, Checkpoint, CHECKPOINT_KEY};

/// The ownership sentinel inside every `.restore-*` staging directory (R9-P2-02).
pub const STAGING_SENTINEL: &str = ".ehgraph-restore-staging";

/// The sentinel's fixed header; the canonical destination path follows it.
pub const STAGING_MAGIC: &[u8] = b"EHGRAPH-RESTORE-STAGING v1\n";

/// The suffix of a staging directory's tombstone: the sibling file that carries the
/// directory's ownership (the same content as its sentinel) while the directory is
/// being removed (P2#2, Codex round 2). Staging names end in 16 hex digits, so a
/// tombstone name never collides with a staging directory.
pub const STAGING_TOMBSTONE_SUFFIX: &str = ".removing";

/// Whole-read retries after the first attempt (4.2 step 5).
const RETRIES: u32 = 3;

/// Top-level entries a restore publishes into an existing directory, in order.
const PUBLISHED: [&str; 3] = ["instance.json", "schemas", "namespaces"];

/// Where an injected crash stops a restore (feature `test-hooks`). A crash returns
/// at once and skips every cleanup a failure would run, as a killed process would.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashPoint {
    /// After the first removal of the pre-staging cleanup.
    DuringCleanup,
    /// After the staging sentinel and the instance/schema objects, before any leaf.
    DuringStaging,
    /// Absent destination: after the sentinel is removed, before the rename.
    AfterSentinelRemoval,
    /// Existing directory: after `RESTORE_INCOMPLETE` and its fsyncs.
    BeforeFirstRename,
    AfterInstance,
    AfterSchemas,
    AfterNamespaces,
    /// Existing directory: after the staging directory is removed.
    BeforeMarkerRemoval,
}

/// Why one attempt stopped.
enum Stop {
    /// Refused: retrying cannot help (E9, damage, identity, unknown content).
    Refuse(EhError),
    /// The prefix is changing, a read was stale, or a download failed: retry the whole
    /// read from step 1.
    Retry(EhError),
    /// An injected crash (tests).
    Crash(CrashPoint),
}

impl From<std::io::Error> for Stop {
    fn from(err: std::io::Error) -> Self {
        Stop::Refuse(err.into())
    }
}

fn inconsistent(detail: impl std::fmt::Display) -> Stop {
    Stop::Retry(EhError::unavailable(format!(
        "backup prefix is changing or inconsistent: {detail}; retry"
    )))
}

/// A target read error, in every step (the once-only read and the staged download):
/// a transient (`UNAVAILABLE`) or missing-object (`NOT_FOUND`) one is retried;
/// anything else (authorization, invalid configuration, permission denied) is
/// permanent and refused at once, without a retry.
fn read_failed(err: EhError) -> Stop {
    match err.code {
        ErrorCode::Unavailable | ErrorCode::NotFound => inconsistent(err.message),
        _ => Stop::Refuse(err),
    }
}

fn crash_at(crash: Option<CrashPoint>, here: CrashPoint) -> Result<(), Stop> {
    if crash == Some(here) {
        return Err(Stop::Crash(here));
    }
    Ok(())
}

pub(crate) fn restore_from(
    target: &dyn ObjectStore,
    data_dir: &Path,
) -> Result<Checkpoint, EhError> {
    run(target, data_dir, None)
}

/// [`crate::restore_from`] with a crash injected at `crash` (tests only).
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn testing_restore_crashing_at(
    target: &dyn ObjectStore,
    data_dir: &Path,
    crash: CrashPoint,
) -> Result<Checkpoint, EhError> {
    run(target, data_dir, Some(crash))
}

fn run(
    target: &dyn ObjectStore,
    data_dir: &Path,
    crash: Option<CrashPoint>,
) -> Result<Checkpoint, EhError> {
    // An existing destination that can never be restored into is refused up front,
    // read-only, before the prefix is read.
    if fs::symlink_metadata(data_dir).is_ok() {
        let dest = Destination::resolve(data_dir, false)?;
        inspect(&dest)?;
    }
    let mut last = None;
    for attempt in 0..=RETRIES {
        if attempt > 0 {
            std::thread::sleep(Duration::from_millis(25 << attempt));
        }
        match attempt_once(target, data_dir, crash) {
            Ok(checkpoint) => return Ok(checkpoint),
            Err(Stop::Refuse(err)) => return Err(err),
            Err(Stop::Crash(point)) => {
                return Err(EhError::unavailable(format!(
                    "injected crash at {point:?} (test hook)"
                )))
            }
            Err(Stop::Retry(err)) => {
                tracing::warn!(
                    attempt,
                    source = %target.describe(),
                    error = %err.message,
                    "restore attempt did not complete; retrying the whole read"
                );
                last = Some(err);
            }
        }
    }
    Err(last.unwrap_or_else(|| EhError::unavailable("restore did not complete")))
}

fn attempt_once(
    target: &dyn ObjectStore,
    data_dir: &Path,
    crash: Option<CrashPoint>,
) -> Result<Checkpoint, Stop> {
    let captured = read_prefix(target)?;
    let dest = Destination::resolve(data_dir, true).map_err(Stop::Refuse)?;
    let state = inspect(&dest).map_err(Stop::Refuse)?;
    cleanup(&dest, &state, crash)?;
    let staging = create_staging(&dest, &state)?;
    if let Err(stop) = stage(target, &staging, &captured, crash) {
        // An injected crash skips every cleanup, as a killed process would.
        if matches!(stop, Stop::Crash(_)) {
            return Err(stop);
        }
        // The classification is kept (P2#4): a permanent error stays a refusal and is
        // not retried; a missing object, a validation failure or a transient I/O
        // error retries. A failed staging cleanup is combined into it (P2#3).
        return Err(discard_after(&staging, stop));
    }
    publish(&dest, &state, &staging, crash)?;
    let objects: usize = captured
        .namespaces
        .values()
        .map(|ns| ns.manifest.leaves().len() + 2)
        .sum::<usize>()
        + captured.schema_keys.len()
        + usize::from(captured.instance_json.is_some());
    tracing::info!(
        instance_id = %captured.c1.instance_id,
        domain = %captured.c1.domain,
        namespaces = captured.c1.namespaces.len(),
        objects,
        source = %target.describe(),
        "backup restored"
    );
    Ok(captured.c1)
}

// ---------------------------------------------------------------------------
// Steps 1-5: the ordered, once-only read and the preflight.

/// One namespace of the restore set, as captured.
struct NsCapture {
    manifest_json: Vec<u8>,
    head_json: Vec<u8>,
    manifest: BackupManifest,
}

/// Everything an attempt captured and preflighted. Only these bytes are written.
struct Captured {
    c1: Checkpoint,
    namespaces: BTreeMap<String, NsCapture>,
    instance_json: Option<Vec<u8>>,
    schema_keys: Vec<String>,
}

fn ns_key(ns: &str, leaf: &str) -> String {
    format!("namespaces/{ns}/{leaf}")
}

fn get_checkpoint(target: &dyn ObjectStore) -> Result<Option<Checkpoint>, Stop> {
    match target.get(CHECKPOINT_KEY).map_err(read_failed)? {
        None => Ok(None),
        Some(bytes) => decode_checkpoint(target, &bytes)
            .map(Some)
            .map_err(Stop::Refuse),
    }
}

fn read_prefix(target: &dyn ObjectStore) -> Result<Captured, Stop> {
    // 1. C0, decoded and format-checked (E9). Its namespaces are the read set R.
    let Some(c0) = get_checkpoint(target)? else {
        return Err(Stop::Refuse(EhError::not_found(format!(
            "no checkpoint in {}",
            target.describe()
        ))));
    };
    for ns in c0.namespaces.keys() {
        validate_namespace(ns).map_err(|err| {
            Stop::Refuse(EhError::unavailable(format!(
                "{CHECKPOINT_KEY} in {} names an invalid namespace: {}",
                target.describe(),
                err.message
            )))
        })?;
    }
    // 2. Per namespace of R: head.json first, then manifest.json (the ship puts the
    //    manifest before the head), each fetched once.
    let mut raw: BTreeMap<String, (Vec<u8>, Vec<u8>)> = BTreeMap::new();
    for ns in c0.namespaces.keys() {
        let fetch = |leaf: &str| -> Result<Vec<u8>, Stop> {
            let key = ns_key(ns, leaf);
            target
                .get(&key)
                .map_err(read_failed)?
                .ok_or_else(|| inconsistent(format!("{key} is missing")))
        };
        let head = fetch("head.json")?;
        let manifest = fetch("manifest.json")?;
        raw.insert(ns.clone(), (head, manifest));
    }
    // 3. One listing, after every manifest read.
    let listed: BTreeSet<String> = target.list().map_err(read_failed)?.into_iter().collect();
    // 4. C1, last. Its namespaces are the restore set S.
    let Some(c1) = get_checkpoint(target)? else {
        return Err(inconsistent(format!("{CHECKPOINT_KEY} disappeared")));
    };
    let fmt = c0.format.max(c1.format);
    let instance_json = if listed.contains("instance.json") {
        Some(
            target
                .get("instance.json")
                .map_err(read_failed)?
                .ok_or_else(|| inconsistent("instance.json was listed but is missing"))?,
        )
    } else {
        None
    };

    // 5a. Decode every captured manifest and head of S (canonical relations
    //     included); the manifest names its namespace. A failure is a refusal.
    let mut namespaces = BTreeMap::new();
    let mut heads = BTreeMap::new();
    for ns in c1.namespaces.keys() {
        validate_namespace(ns).map_err(|err| {
            Stop::Refuse(EhError::unavailable(format!(
                "{CHECKPOINT_KEY} in {} names an invalid namespace: {}",
                target.describe(),
                err.message
            )))
        })?;
        let Some((head_json, manifest_json)) = raw.remove(ns) else {
            continue; // not in R: coverage (5c) retries.
        };
        let label =
            |leaf: &str| PathBuf::from(format!("{}/{}", target.describe(), ns_key(ns, leaf)));
        let manifest = BackupManifest::decode(&manifest_json, &label("manifest.json"))
            .map_err(Stop::Refuse)?;
        if manifest.namespace != ns.as_str() {
            return Err(Stop::Refuse(EhError::unavailable(format!(
                "{} is damaged: it names namespace {:?}",
                label("manifest.json").display(),
                manifest.namespace
            ))));
        }
        for snap in &manifest.snapshots {
            if snap.snapshot_id.is_empty()
                || snap.snapshot_id.contains(['/', '\\'])
                || snap.snapshot_id.starts_with('.')
            {
                return Err(Stop::Refuse(EhError::unavailable(format!(
                    "{} is damaged: snapshot id {:?} is not a single path segment",
                    label("manifest.json").display(),
                    snap.snapshot_id
                ))));
            }
        }
        for leaf in manifest.leaves() {
            check_key(&ns_key(ns, &leaf)).map_err(|err| {
                Stop::Refuse(EhError::unavailable(format!(
                    "{} is damaged: {}",
                    label("manifest.json").display(),
                    err.message
                )))
            })?;
        }
        let head = BackupHead::decode(&head_json, &label("head.json")).map_err(Stop::Refuse)?;
        heads.insert(ns.clone(), head);
        namespaces.insert(
            ns.clone(),
            NsCapture {
                manifest_json,
                head_json,
                manifest,
            },
        );
    }
    // Captured namespaces in R \ S are discarded (never written).
    drop(raw);

    // 5b. Identity: one instance owns the prefix. A mismatch is a refusal.
    if c1.instance_id != c0.instance_id || c1.domain != c0.domain {
        return Err(Stop::Refuse(EhError::conflict(format!(
            "{} holds checkpoints of two instances ({}/{} then {}/{}): the prefix has more \
             than one shipper, which is not supported",
            target.describe(),
            c0.instance_id,
            c0.domain,
            c1.instance_id,
            c1.domain
        ))));
    }
    if let Some(bytes) = &instance_json {
        let label = PathBuf::from(format!("{}/instance.json", target.describe()));
        let instance = BackupInstance::decode(bytes, &label).map_err(Stop::Refuse)?;
        if instance.instance_id != c1.instance_id || instance.domain != c1.domain {
            return Err(Stop::Refuse(EhError::conflict(format!(
                "{} belongs to instance {}/{}, but {CHECKPOINT_KEY} names {}/{}",
                label.display(),
                instance.instance_id,
                instance.domain,
                c1.instance_id,
                c1.domain
            ))));
        }
    }

    for (ns, shipped) in &c1.namespaces {
        // 5c. Coverage: S ⊆ R.
        let Some(capture) = namespaces.get(ns) else {
            return Err(inconsistent(format!(
                "namespace {ns} is named by the final checkpoint but not by the first (a ship \
                 ran during the read)"
            )));
        };
        let head = &heads[ns];
        let manifest = &capture.manifest;
        // 5d. Head <= manifest.
        if head.manifest_version > manifest.version || manifest.cover() < head.sealed_version {
            return Err(inconsistent(format!(
                "namespace {ns}: head.json (manifest_version {}, sealed_version {}) is ahead \
                 of manifest.json (version {}, cover {})",
                head.manifest_version,
                head.sealed_version,
                manifest.version,
                manifest.cover()
            )));
        }
        // 5e. Heads reach the returned checkpoint (R5-P1-02).
        if head.sealed_version < shipped.backed_up_version {
            return Err(inconsistent(format!(
                "namespace {ns}: head.json sealed_version {} is below the checkpoint's \
                 backed_up_version {}",
                head.sealed_version, shipped.backed_up_version
            )));
        }
        // 5f. A format-3 manifest requires a fenced checkpoint.
        if manifest.format >= CSR_SNAPSHOT_FORMAT && fmt < CSR_SNAPSHOT_FORMAT {
            return Err(inconsistent(format!(
                "namespace {ns}: manifest.json is format {} but the checkpoints are format {fmt}",
                manifest.format
            )));
        }
        // 5g. Every named leaf was listed.
        for leaf in manifest.leaves() {
            let key = ns_key(ns, &leaf);
            if !listed.contains(&key) {
                return Err(inconsistent(format!(
                    "{key} is named by manifest.json version {} but not listed",
                    manifest.version
                )));
            }
        }
    }
    let schema_keys: Vec<String> = listed
        .iter()
        .filter(|key| key.starts_with("schemas/"))
        .cloned()
        .collect();
    for key in &schema_keys {
        check_key(key).map_err(Stop::Refuse)?;
    }
    Ok(Captured {
        c1,
        namespaces,
        instance_json,
        schema_keys,
    })
}

// ---------------------------------------------------------------------------
// The destination, ownership sentinels and pre-staging cleanup.

struct Destination {
    /// The canonical destination: `canonicalize(data_dir)`, or the canonical parent
    /// joined with the file name when `data_dir` does not exist yet.
    canonical: PathBuf,
    /// The canonical parent directory.
    parent: PathBuf,
    name: OsString,
}

impl Destination {
    fn resolve(data_dir: &Path, create_parent: bool) -> Result<Self, EhError> {
        match fs::symlink_metadata(data_dir) {
            Ok(_) => {
                let canonical = fs::canonicalize(data_dir)?;
                let name = canonical
                    .file_name()
                    .map(|n| n.to_os_string())
                    .unwrap_or_default();
                let parent = canonical
                    .parent()
                    .map(Path::to_path_buf)
                    .unwrap_or_default();
                Ok(Self {
                    canonical,
                    parent,
                    name,
                })
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let name = data_dir
                    .file_name()
                    .ok_or_else(|| {
                        EhError::invalid(format!(
                            "restore target {} has no directory name",
                            data_dir.display()
                        ))
                    })?
                    .to_os_string();
                let parent = match data_dir.parent() {
                    Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
                    _ => PathBuf::from("."),
                };
                if create_parent {
                    // P1#2 (Codex round 2): never `create_dir_all`. Each missing
                    // ancestor is created one at a time with its parent fsynced, and
                    // the entries of components found present (possibly left by an
                    // interrupted earlier attempt) are fsynced as well, so a restore
                    // that returns success cannot lose the parent subtree on a crash.
                    // Every one of those fsyncs is strict, ancestors included (P1#1,
                    // Codex round 3). Publication then fsyncs the parent itself after
                    // the rename.
                    create_dir_durable(&parent, None)?;
                }
                let parent = fs::canonicalize(&parent)?;
                Ok(Self {
                    canonical: parent.join(&name),
                    parent,
                    name,
                })
            }
            Err(err) => Err(err.into()),
        }
    }

    /// The sentinel content for this destination.
    fn sentinel(&self) -> Vec<u8> {
        let mut out = STAGING_MAGIC.to_vec();
        out.extend_from_slice(&path_bytes(&self.canonical));
        out
    }

    /// The prefix of a sibling staging directory of an absent destination.
    fn sibling_prefix(&self) -> String {
        format!(".{}.restore-", self.name.to_string_lossy())
    }
}

#[cfg(unix)]
fn path_bytes(path: &Path) -> Vec<u8> {
    use std::os::unix::ffi::OsStrExt;
    path.as_os_str().as_bytes().to_vec()
}

#[cfg(not(unix))]
fn path_bytes(path: &Path) -> Vec<u8> {
    path.to_string_lossy().into_owned().into_bytes()
}

/// Whether `path` is a regular file (not a symlink) whose content is exactly `want`
/// (a sentinel: the magic header and a canonical destination path). Any error reads
/// as "no".
fn valid_sentinel_file(path: &Path, want: &[u8]) -> bool {
    let regular = fs::symlink_metadata(path)
        .is_ok_and(|m| m.file_type().is_file() && m.len() == want.len() as u64);
    if !regular {
        return false;
    }
    let mut got = Vec::with_capacity(want.len());
    let read =
        fs::File::open(path).and_then(|f| f.take(want.len() as u64 + 1).read_to_end(&mut got));
    read.is_ok() && got == want
}

/// The staging tombstone of staging directory `dir`: the sibling `<dir>`
/// [`STAGING_TOMBSTONE_SUFFIX`] (P2#2, Codex round 2).
///
/// Removing a staging directory needs its inside sentinel gone before `remove_dir`
/// can succeed, but ownership must survive until the directory's removal is durable.
/// So the sentinel is first **hard-linked** out to this sibling name (atomic and
/// no-replace, same filesystem) and the parent fsynced; only then is the inside
/// sentinel removed, the directory removed and the parent fsynced, and only after
/// that is the tombstone unlinked (and the parent fsynced). A crash or error at any
/// point leaves the directory owned through its inside sentinel or its tombstone, or
/// leaves an orphan tombstone, all of which the next restore recognizes and removes.
fn tombstone_of(dir: &Path) -> PathBuf {
    let mut name = dir.file_name().unwrap_or_default().to_os_string();
    name.push(STAGING_TOMBSTONE_SUFFIX);
    dir.with_file_name(name)
}

/// Whether `dir` is a staging directory this restore owns: a real directory (not a
/// symlink) holding a regular-file sentinel whose content is exactly the magic header
/// and this destination's canonical path, **or** a real directory whose sibling
/// tombstone ([`tombstone_of`]) is such a file (its removal was under way). Any error
/// reads as "not ours".
fn owned_staging(dir: &Path, dest: &Destination) -> bool {
    let is_dir = fs::symlink_metadata(dir).is_ok_and(|m| m.file_type().is_dir());
    if !is_dir {
        return false;
    }
    let want = dest.sentinel();
    valid_sentinel_file(&dir.join(STAGING_SENTINEL), &want)
        || valid_sentinel_file(&tombstone_of(dir), &want)
}

/// If `path` is a staging tombstone this destination owns (a name ending in
/// [`STAGING_TOMBSTONE_SUFFIX`], a valid matching sentinel file), the staging
/// directory it belongs to, provided that is absent (an orphan tombstone, left after
/// the directory's removal) or a real directory (removal under way). `None` for
/// anything else, including a tombstone whose name is taken by a file or symlink.
fn owned_tombstone(path: &Path, dest: &Destination) -> Option<PathBuf> {
    let name = path.file_name()?.to_str()?;
    let stem = name.strip_suffix(STAGING_TOMBSTONE_SUFFIX)?;
    if stem.is_empty() || !valid_sentinel_file(path, &dest.sentinel()) {
        return None;
    }
    let dir = path.with_file_name(stem);
    match fs::symlink_metadata(&dir) {
        Ok(meta) if meta.file_type().is_dir() => Some(dir),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Some(dir),
        _ => None,
    }
}

/// What the destination holds and what a restore removes before staging.
enum DestState {
    /// `data_dir` does not exist; `orphans` are sibling staging directories owned by
    /// this destination (R9-P3-01), including ones only an orphan tombstone is left
    /// of.
    Absent { orphans: Vec<PathBuf> },
    /// `data_dir` is an existing directory that counts as empty. `staging` lists the
    /// owned `.restore-*` directories (or orphan tombstones) an interrupted restore
    /// left; `entries`, when it holds `RESTORE_INCOMPLETE`, the partially published
    /// entries. The marker is kept until the next publish completes, which removes
    /// it; `marked` records that it was found, i.e. this restore redoes an
    /// interrupted publication (which may have been an absent-destination publish
    /// whose rename never became durable, so the publish fsyncs the parent too).
    Existing {
        staging: Vec<PathBuf>,
        entries: Vec<PathBuf>,
        marked: bool,
    },
}

/// Classify the destination, read-only. Unknown content is refused with nothing
/// removed.
fn inspect(dest: &Destination) -> Result<DestState, EhError> {
    let dir = &dest.canonical;
    if fs::symlink_metadata(dir).is_err() {
        let mut orphans = BTreeSet::new();
        let prefix = dest.sibling_prefix();
        for entry in fs::read_dir(&dest.parent)? {
            let entry = entry?;
            let path = entry.path();
            if !entry.file_name().to_string_lossy().starts_with(&prefix) {
                continue;
            }
            if let Some(stem) = owned_tombstone(&path, dest) {
                orphans.insert(stem);
            } else if owned_staging(&path, dest) {
                orphans.insert(path);
            }
        }
        return Ok(DestState::Absent {
            orphans: orphans.into_iter().collect(),
        });
    }
    if !fs::metadata(dir)?.is_dir() {
        return Err(EhError::conflict(format!(
            "restore target {} is not empty (it is not a directory)",
            dir.display()
        )));
    }
    let incomplete = match fs::symlink_metadata(dir.join(RESTORE_INCOMPLETE)) {
        Ok(meta) if meta.file_type().is_file() => true,
        Ok(_) => {
            return Err(EhError::conflict(format!(
                "restore target {} holds a {RESTORE_INCOMPLETE} that is not a regular file; \
                 nothing removed",
                dir.display()
            )))
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
        Err(err) => return Err(err.into()),
    };
    let mut staging = BTreeSet::new();
    let mut entries = Vec::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let path = entry.path();
        if name == RESTORE_INCOMPLETE {
            continue;
        }
        if name == "lost+found" && entry.file_type()?.is_dir() {
            continue;
        }
        if name.starts_with(".restore-") {
            if let Some(stem) = owned_tombstone(&path, dest) {
                staging.insert(stem);
                continue;
            }
            if owned_staging(&path, dest) {
                staging.insert(path);
                continue;
            }
        }
        if incomplete && PUBLISHED.contains(&&*name) {
            entries.push(path);
            continue;
        }
        return Err(if incomplete {
            EhError::conflict(format!(
                "restore target {} holds {RESTORE_INCOMPLETE} beside {name:?}, which no \
                 restore of this destination owns; nothing removed",
                dir.display()
            ))
        } else {
            EhError::conflict(format!("restore target {} is not empty", dir.display()))
        });
    }
    entries.sort();
    Ok(DestState::Existing {
        staging: staging.into_iter().collect(),
        entries,
        marked: incomplete,
    })
}

fn fsync_dir(dir: &Path) -> std::io::Result<()> {
    fs::File::open(dir)?.sync_all()
}

/// Remove a file, symlink or directory tree; a missing entry is not an error.
fn remove_entry(path: &Path) -> std::io::Result<()> {
    let removed = match fs::symlink_metadata(path) {
        Ok(meta) if meta.file_type().is_dir() => fs::remove_dir_all(path),
        Ok(_) => fs::remove_file(path),
        Err(err) => Err(err),
    };
    match removed {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

/// Remove what an interrupted restore left, fsyncing the parent after each removal.
/// Owned staging directories go through [`remove_staging_dir`], so each stays owned
/// (sentinel or tombstone) until its removal is durable. Idempotent: a crash here is
/// cleaned up by the next attempt. The marker stays.
fn cleanup(dest: &Destination, state: &DestState, crash: Option<CrashPoint>) -> Result<(), Stop> {
    let (parent, staging, entries): (&Path, &[PathBuf], &[PathBuf]) = match state {
        DestState::Absent { orphans } => (dest.parent.as_path(), orphans.as_slice(), &[][..]),
        DestState::Existing {
            staging, entries, ..
        } => (
            dest.canonical.as_path(),
            staging.as_slice(),
            entries.as_slice(),
        ),
    };
    let sentinel = dest.sentinel();
    for dir in staging {
        remove_staging_dir(dir, parent, &sentinel)?;
        tracing::info!(path = %dir.display(), "removed a staging directory an interrupted restore left");
        crash_at(crash, CrashPoint::DuringCleanup)?;
    }
    for path in entries {
        remove_entry(path)?;
        fsync_dir(parent)?;
        tracing::info!(path = %path.display(), "removed what an interrupted restore left");
        crash_at(crash, CrashPoint::DuringCleanup)?;
    }
    Ok(())
}

fn random_suffix() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let count = COUNTER.fetch_add(1, Ordering::Relaxed);
    // splitmix64 over the inputs: unpredictable enough to avoid collisions; the
    // directory is created with `create_dir`, which never reuses an existing one.
    let mut x =
        nanos ^ (u64::from(std::process::id()) << 32) ^ count.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    format!("{:016x}", x ^ (x >> 31))
}

/// The staging directory of one attempt.
struct Staging {
    dir: PathBuf,
    /// Its parent (the destination's parent, or the destination itself).
    parent: PathBuf,
    /// Its sentinel content (magic header + canonical destination).
    sentinel: Vec<u8>,
}

/// Create the staging directory on the destination's filesystem and, before any
/// download, its ownership sentinel (fsynced with the directory and its parent).
fn create_staging(dest: &Destination, state: &DestState) -> Result<Staging, Stop> {
    let (parent, prefix) = match state {
        DestState::Absent { .. } => (dest.parent.clone(), dest.sibling_prefix()),
        DestState::Existing { .. } => (dest.canonical.clone(), ".restore-".to_string()),
    };
    let dir = loop {
        let dir = parent.join(format!("{prefix}{}", random_suffix()));
        match fs::create_dir(&dir) {
            Ok(()) => break dir,
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => return Err(Stop::Refuse(err.into())),
        }
    };
    let staging = Staging {
        dir,
        parent,
        sentinel: dest.sentinel(),
    };
    let written = (|| -> std::io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(staging.dir.join(STAGING_SENTINEL))?;
        file.write_all(&staging.sentinel)?;
        file.sync_all()?;
        fsync_dir(&staging.dir)?;
        fsync_dir(&staging.parent)
    })();
    if let Err(err) = written {
        return Err(discard_after(&staging, Stop::Refuse(err.into())));
    }
    Ok(staging)
}

#[cfg(feature = "test-hooks")]
thread_local! {
    static DISCARD_FAULT: std::cell::Cell<Option<u32>> = const { std::cell::Cell::new(None) };
}

/// Test hook (feature `test-hooks`): on this thread, the first `ok` staging discards
/// succeed and every later one fails (persistently) with an injected error, leaving
/// the owned staging directory behind. `None` clears the fault.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn testing_fail_staging_discards_after(ok: Option<u32>) {
    DISCARD_FAULT.with(|fault| fault.set(ok));
}

#[cfg(feature = "test-hooks")]
fn take_discard_fault() -> bool {
    DISCARD_FAULT.with(|fault| match fault.get() {
        None => false,
        Some(0) => true,
        Some(left) => {
            fault.set(Some(left - 1));
            false
        }
    })
}

#[cfg(not(feature = "test-hooks"))]
fn take_discard_fault() -> bool {
    false
}

#[cfg(feature = "test-hooks")]
thread_local! {
    static PUBLISH_STAT_FAULT: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}

/// Test hook (feature `test-hooks`): on this thread, every existence check of staged
/// top-level entry `entry` (one of `instance.json`, `schemas`, `namespaces`) during
/// an existing-directory publish fails with an injected I/O error (not `NotFound`)
/// until the hook is cleared with `None`.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn testing_fail_publish_stat_of(entry: Option<&'static str>) {
    PUBLISH_STAT_FAULT.with(|fault| fault.set(entry));
}

#[cfg(feature = "test-hooks")]
fn publish_stat_fault(entry: &str) -> bool {
    PUBLISH_STAT_FAULT.with(|fault| fault.get() == Some(entry))
}

#[cfg(not(feature = "test-hooks"))]
fn publish_stat_fault(_entry: &str) -> bool {
    false
}

/// `symlink_metadata` of staged entry `entry` at `from`, for the existing-directory
/// publish (with an injected failure under feature `test-hooks`).
fn publish_stat(entry: &str, from: &Path) -> io::Result<fs::Metadata> {
    if publish_stat_fault(entry) {
        return Err(io::Error::other(format!(
            "injected I/O error inspecting staged {} (test hook)",
            from.display()
        )));
    }
    fs::symlink_metadata(from)
}

/// The final durability barriers of a publication, where an injected fsync failure
/// stops it (feature `test-hooks`; P2#1, Codex round 4).
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishSync {
    /// The fsync of the destination's parent that makes the published directory's
    /// own entry durable: after the absent-destination rename, and before the marker
    /// removal when an interrupted publication is redone.
    Parent,
    /// Existing directory: the fsync after `RESTORE_INCOMPLETE` is removed.
    MarkerRemoval,
}

#[cfg(feature = "test-hooks")]
thread_local! {
    static PUBLISH_SYNC_FAULT: std::cell::Cell<Option<(PublishSync, u32)>> = const { std::cell::Cell::new(None) };
}

/// Test hook (feature `test-hooks`): on this thread, the next `times` publication
/// fsyncs at `point` fail with an injected I/O error (the fsync is not attempted);
/// `None` clears the fault.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn testing_fail_publish_sync_at(fault: Option<(PublishSync, u32)>) {
    PUBLISH_SYNC_FAULT.with(|cell| cell.set(fault));
}

#[cfg(feature = "test-hooks")]
fn take_publish_sync_fault(here: PublishSync) -> bool {
    PUBLISH_SYNC_FAULT.with(|cell| match cell.get() {
        Some((point, left)) if point == here && left > 0 => {
            cell.set(Some((point, left - 1)));
            true
        }
        _ => false,
    })
}

#[cfg(not(feature = "test-hooks"))]
fn take_publish_sync_fault(_here: PublishSync) -> bool {
    false
}

/// `fsync_dir(dir)` at publication barrier `here` (with an injected failure under
/// feature `test-hooks`).
fn publish_sync(here: PublishSync, dir: &Path) -> io::Result<()> {
    if take_publish_sync_fault(here) {
        return Err(io::Error::other(format!(
            "injected failure fsyncing {} at {here:?} (test hook)",
            dir.display()
        )));
    }
    fsync_dir(dir)
}

/// Points inside `remove_staging_dir` where an injected failure stops it (feature
/// `test-hooks`), leaving the state a crash or an I/O error there would leave.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RemovalPoint {
    /// Every entry but the sentinel is removed; no tombstone yet.
    ContentsRemoved,
    /// The tombstone is linked and fsynced and the inside sentinel removed; the
    /// (empty) directory still exists.
    TombstoneWritten,
    /// `remove_dir` succeeded; its parent is not fsynced yet.
    DirRemoved,
    /// The directory's removal is fsynced; the tombstone is not unlinked yet.
    DirRemovalSynced,
}

#[cfg(feature = "test-hooks")]
thread_local! {
    static REMOVAL_FAULT: std::cell::Cell<Option<RemovalPoint>> = const { std::cell::Cell::new(None) };
}

/// Test hook (feature `test-hooks`): the next staging-directory removal on this
/// thread (a discard after a failed attempt, the existing-volume publish, or the
/// pre-staging cleanup) fails once at `point`; `None` clears it.
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub fn testing_fail_staging_removal_at(point: Option<RemovalPoint>) {
    REMOVAL_FAULT.with(|fault| fault.set(point));
}

#[cfg(feature = "test-hooks")]
fn removal_point(here: RemovalPoint) -> io::Result<()> {
    if REMOVAL_FAULT.with(|fault| fault.get()) == Some(here) {
        REMOVAL_FAULT.with(|fault| fault.set(None));
        return Err(io::Error::other(format!(
            "injected failure at {here:?} removing a restore staging directory (test hook)"
        )));
    }
    Ok(())
}

#[cfg(not(feature = "test-hooks"))]
fn removal_point(_here: RemovalPoint) -> io::Result<()> {
    Ok(())
}

/// Remove an owned staging directory `dir` (child of `parent`) so that it stays
/// recognizably **ours** until its removal is durable (P2#2, Codex round 2):
///
/// 1. remove every entry except the sentinel;
/// 2. hard-link the sentinel to the sibling tombstone ([`tombstone_of`]; atomic and
///    no-replace: an existing tombstone must be a valid one for this destination),
///    fsync `parent`, then remove the inside sentinel;
/// 3. `remove_dir`, fsync `parent`;
/// 4. unlink the tombstone, fsync `parent`.
///
/// At every point in between, the directory holds its sentinel or has a valid
/// tombstone, or only an orphan tombstone is left, and [`inspect`] treats each of
/// those as owned, so the next restore finishes the removal. A missing directory or
/// tombstone is not an error (a retried removal). A directory without either (the
/// absent-destination publish removed the sentinel just before a failed rename) is
/// still removed: this attempt created it.
fn remove_staging_dir(dir: &Path, parent: &Path, sentinel: &[u8]) -> io::Result<()> {
    let tomb = tombstone_of(dir);
    match fs::symlink_metadata(dir) {
        Ok(meta) if meta.file_type().is_dir() => {
            for entry in fs::read_dir(dir)? {
                let entry = entry?;
                if entry.file_name().as_os_str() != std::ffi::OsStr::new(STAGING_SENTINEL) {
                    remove_entry(&entry.path())?;
                }
            }
            removal_point(RemovalPoint::ContentsRemoved)?;
            let inside = dir.join(STAGING_SENTINEL);
            match fs::symlink_metadata(&inside) {
                Ok(_) => {
                    match fs::hard_link(&inside, &tomb) {
                        Ok(()) => {}
                        Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                            if !valid_sentinel_file(&tomb, sentinel) {
                                return Err(io::Error::other(format!(
                                    "{} exists and is not this restore's staging tombstone",
                                    tomb.display()
                                )));
                            }
                        }
                        Err(err) => return Err(err),
                    }
                    // The tombstone is durable before the inside sentinel goes.
                    fsync_dir(parent)?;
                    remove_entry(&inside)?;
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
            removal_point(RemovalPoint::TombstoneWritten)?;
            match fs::remove_dir(dir) {
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                other => other?,
            }
            removal_point(RemovalPoint::DirRemoved)?;
            fsync_dir(parent)?;
            removal_point(RemovalPoint::DirRemovalSynced)?;
        }
        Ok(_) => {
            return Err(io::Error::other(format!(
                "{} is not a directory",
                dir.display()
            )))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        Err(err) => return Err(err),
    }
    // The directory's removal is durable: ownership may go now.
    match fs::remove_file(&tomb) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => {}
        other => other?,
    }
    fsync_dir(parent)
}

/// Remove a staging directory after a failed attempt and fsync its parent, so the
/// destination is as it was before the attempt ([`remove_staging_dir`]: the directory
/// stays owned, through its sentinel or its tombstone, until its removal is durable,
/// so a removal that fails part-way leaves something the next attempt's pre-staging
/// cleanup recognizes and removes). A missing directory is not an error. Any failure
/// is returned, never only logged (P2#3).
fn discard_staging(staging: &Staging) -> Result<(), EhError> {
    if take_discard_fault() {
        return Err(EhError::unavailable(format!(
            "injected failure removing restore staging directory {} (test hook)",
            staging.dir.display()
        )));
    }
    remove_staging_dir(&staging.dir, &staging.parent, &staging.sentinel).map_err(|err| {
        EhError::unavailable(format!(
            "could not remove restore staging directory {}: {err}",
            staging.dir.display()
        ))
    })
}

/// `err` with a staging-cleanup failure appended; the code of `err` is kept.
fn with_cleanup_failure(err: EhError, cleanup: &EhError) -> EhError {
    EhError::new(
        err.code,
        format!(
            "{}; in addition, cleaning up after it failed: {}",
            err.message, cleanup.message
        ),
    )
}

/// Discard `staging` after an attempt stopped with `stop`, and return the stop to
/// report. A cleanup failure is combined into the stop's error, never dropped
/// (P2#3); the stop's kind is kept. A retried attempt first removes an owned leftover
/// in its pre-staging cleanup; after the last attempt the combined error is what the
/// caller sees, naming the directory left behind.
fn discard_after(staging: &Staging, stop: Stop) -> Stop {
    match discard_staging(staging) {
        Ok(()) => stop,
        Err(cleanup) => {
            tracing::warn!(
                dir = %staging.dir.display(),
                error = %cleanup.message,
                "could not remove a restore staging directory"
            );
            match stop {
                Stop::Refuse(err) => Stop::Refuse(with_cleanup_failure(err, &cleanup)),
                Stop::Retry(err) => Stop::Retry(with_cleanup_failure(err, &cleanup)),
                crash @ Stop::Crash(_) => crash,
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Step 6: the staged, validated download.

/// A local staging I/O error: a permission problem is permanent (refused), anything
/// else (a full disk, a transient device error) retries the whole read.
fn staging_io(err: io::Error) -> Stop {
    let refuse = err.kind() == io::ErrorKind::PermissionDenied;
    let err = EhError::unavailable(format!("restore staging: {err}"));
    if refuse {
        Stop::Refuse(err)
    } else {
        Stop::Retry(err)
    }
}

/// Create a new file at `staging/key` (and its parent directories).
fn create_new(staging: &Path, key: &str) -> Result<(PathBuf, fs::File), Stop> {
    let path = staging.join(key);
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(staging_io)?;
    }
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .map_err(staging_io)?;
    Ok((path, file))
}

/// Write `bytes` (captured mutable objects only: `instance.json`, manifests, heads)
/// as a new file at `staging/key` and fsync it.
fn write_new(staging: &Path, key: &str, bytes: &[u8]) -> Result<(), Stop> {
    let (_, mut file) = create_new(staging, key)?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(staging_io)
}

/// Why a [`StagingSink`] refused a write.
enum SinkFailure {
    /// The local staging file could not be written.
    Io(io::Error),
    /// The object is longer than the manifest says (validation, retried).
    TooLong,
}

/// A new staging file that counts every byte written to it and, for a v3 leaf,
/// feeds it to an fs-verity hasher on the fly. It remembers its own failure, so a
/// local write error is told apart from a target read error, and it stops an object
/// that runs past its expected size instead of filling the disk.
struct StagingSink {
    file: fs::File,
    written: u64,
    limit: u64,
    verity: Option<FsVerityHasher>,
    failed: Option<SinkFailure>,
}

impl Write for StagingSink {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.written.saturating_add(buf.len() as u64) > self.limit {
            self.failed = Some(SinkFailure::TooLong);
            return Err(io::Error::other(
                "the object is longer than the manifest says",
            ));
        }
        match self.file.write(buf) {
            Ok(n) => {
                self.written += n as u64;
                if let Some(hasher) = self.verity.as_mut() {
                    hasher.update(&buf[..n]);
                }
                Ok(n)
            }
            Err(err) if err.kind() == io::ErrorKind::Interrupted => Err(err),
            Err(err) => {
                let echo = io::Error::new(err.kind(), err.to_string());
                self.failed = Some(SinkFailure::Io(err));
                Err(echo)
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

/// What streaming one object into staging measured.
struct Streamed {
    path: PathBuf,
    bytes: u64,
    /// The fs-verity digest, when it was requested.
    digest: Option<[u8; 32]>,
}

/// Stream object `key` straight into a new staging file at `staging/key` (step 6),
/// never holding it whole in memory: bytes are counted, and with `verity` hashed,
/// as they arrive; at most `limit` bytes are accepted. The file is fsynced before
/// this returns. Target errors are classified with [`read_failed`] (permanent ones
/// refuse at once); a missing object or an over-long one retries.
fn stream_new(
    target: &dyn ObjectStore,
    staging: &Path,
    key: &str,
    limit: u64,
    verity: bool,
) -> Result<Streamed, Stop> {
    let (path, file) = create_new(staging, key)?;
    let mut sink = StagingSink {
        file,
        written: 0,
        limit,
        verity: verity.then(FsVerityHasher::new),
        failed: None,
    };
    let got = target.get_to_writer(key, &mut sink);
    match sink.failed.take() {
        Some(SinkFailure::TooLong) => {
            return Err(invalid_leaf(
                key,
                format!("longer than the {limit} bytes the manifest allows"),
            ))
        }
        Some(SinkFailure::Io(err)) => return Err(staging_io(err)),
        None => {}
    }
    match got {
        Ok(Some(reported)) if reported == sink.written => {}
        Ok(Some(reported)) => {
            return Err(invalid_leaf(
                key,
                format!(
                    "the target reported {reported} bytes but {} arrived",
                    sink.written
                ),
            ))
        }
        Ok(None) => return Err(inconsistent(format!("{key} is named but missing"))),
        Err(err) => return Err(read_failed(err)),
    }
    sink.file.sync_all().map_err(staging_io)?;
    Ok(Streamed {
        path,
        bytes: sink.written,
        digest: sink.verity.map(FsVerityHasher::finish),
    })
}

/// Fsync every directory under `dir`, children first.
fn fsync_tree(dir: &Path) -> std::io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            fsync_tree(&entry.path())?;
        }
    }
    fsync_dir(dir)
}

fn invalid_leaf(key: &str, detail: impl std::fmt::Display) -> Stop {
    inconsistent(format!("{key}: {detail}"))
}

/// Compare a streamed fs-verity digest with the manifest's hex digest.
fn check_digest(key: &str, got: Option<[u8; 32]>, want: &str) -> Result<(), Stop> {
    let want = parse_hex_digest(want)
        .ok_or_else(|| invalid_leaf(key, "the manifest digest is not hex"))?;
    if got != Some(want) {
        return Err(invalid_leaf(
            key,
            "fs-verity digest differs from the manifest",
        ));
    }
    Ok(())
}

/// The most bytes a snapshot's `meta.json` may have in a restore (P2#1, Codex
/// round 2).
///
/// - A **format-3** snapshot (one with a `csr` entry) was written by a format-3
///   writer, which refuses metadata above `max_snapshot_meta_bytes` (at most
///   [`MAX_SNAPSHOT_META_BYTES`]) before writing any file (piece 3, section 4,
///   R6-P1-02). A longer object is not what the writer produced: it is treated as an
///   invalid leaf (retried, then `UNAVAILABLE`).
/// - A **legacy** (v1/v2) snapshot has no such writer limit, and the design allows
///   valid legacy metadata of any size ("no fixed damage caps for any format"). The
///   v3 writer cap must not refuse it, so its `meta.json` is streamed to staging with
///   no size cap. Restore is a writable path with no read-only budget; the read-only
///   admission option (`ReadOnlyOptions.metadata.max_meta_bytes`) applies when the
///   restored snapshot is later opened read-only, where raising it opens the file.
///   The staged file is never read whole into memory (P2#3, Codex round 3):
///   [`decode_staged_meta`] streams it, and the bytes that can reach the decoder are
///   bounded by [`meta_content_budget`], so neither insignificant whitespace (free)
///   nor hostile content (refused once over the budget) can force an unbounded
///   allocation.
fn meta_limit(snap: &SnapshotMeta) -> u64 {
    if snap.csr.is_some() {
        MAX_SNAPSHOT_META_BYTES
    } else {
        u64::MAX
    }
}

/// The most **significant** bytes (see [`MetaContentBudget`]) a staged `meta.json`
/// may have, for any format (P2#3, Codex round 3).
///
/// A valid `meta.json` must decode to its manifest entry (plus `format` and, for v3,
/// a validated `namespace`), and that entry is already in memory in the captured
/// manifest, so its significant content is bounded by the entry's own size: at most
/// six times its compact JSON length (every character written as a `\uXXXX`
/// escape), plus a fixed slack of [`MAX_SNAPSHOT_META_BYTES`] for the extra fields
/// and any formatting a writer may have used inside values. Whitespace between
/// tokens is free, so a legacy `meta.json` of any size whose content is valid stays
/// within it; only content no writer produced for this entry exceeds it.
///
/// The entry's length is counted through a [`ByteCount`] writer, never by
/// materializing its serialization (P1#1, Codex round 4): a legacy entry has no fixed
/// size limit, so a `Vec` of it would be another unbounded allocation.
fn meta_content_budget(snap: &SnapshotMeta) -> u64 {
    MAX_SNAPSHOT_META_BYTES.saturating_add(compact_json_len(snap).saturating_mul(6))
}

/// A [`Write`] that keeps nothing and only counts the bytes written to it.
struct ByteCount(u64);

impl Write for ByteCount {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len() as u64);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The length of `value`'s compact JSON serialization (what `serde_json::to_vec`
/// would return), computed in constant memory. A serialization error counts as 0.
fn compact_json_len<T: serde::Serialize + ?Sized>(value: &T) -> u64 {
    let mut count = ByteCount(0);
    serde_json::to_writer(&mut count, value).map_or(0, |()| count.0)
}

/// A reader over a staged `meta.json` that counts every byte it passes on and
/// charges the **significant** ones against a budget: every byte inside a JSON
/// string (escapes included) and every byte outside strings that is not JSON
/// whitespace. Insignificant whitespace between tokens is free (a whitespace-padded
/// legacy `meta.json` of any size decodes in constant memory); content past the
/// budget fails the read, so the decoder never holds more than the budget (plus one
/// buffer) of the file. A local read error is kept, to be told apart from a decode
/// error.
struct MetaContentBudget<R> {
    inner: R,
    read: u64,
    significant: u64,
    budget: u64,
    in_string: bool,
    escaped: bool,
    exceeded: bool,
    failed: Option<io::Error>,
}

impl<R: Read> Read for MetaContentBudget<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.exceeded {
            return Err(io::Error::other("meta.json content budget exceeded"));
        }
        let n = match self.inner.read(buf) {
            Ok(n) => n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => return Err(err),
            Err(err) => {
                let echo = io::Error::new(err.kind(), err.to_string());
                self.failed = Some(err);
                return Err(echo);
            }
        };
        for &byte in &buf[..n] {
            if self.in_string {
                self.significant += 1;
                if self.escaped {
                    self.escaped = false;
                } else if byte == b'\\' {
                    self.escaped = true;
                } else if byte == b'"' {
                    self.in_string = false;
                }
            } else if !matches!(byte, b' ' | b'\t' | b'\n' | b'\r') {
                self.significant += 1;
                self.in_string = byte == b'"';
            }
        }
        self.read += n as u64;
        if self.significant > self.budget {
            self.exceeded = true;
            return Err(io::Error::other("meta.json content budget exceeded"));
        }
        Ok(n)
    }
}

/// Decode a staged `meta.json` (`meta`, object `key`) **streaming**, never reading the
/// file whole (P2#3, Codex round 3): through a [`MetaContentBudget`] of `budget`
/// significant bytes, straight into [`SnapshotMetaFile`] (unknown fields are refused,
/// never collected), then to the end of the file (only whitespace may follow). A
/// marker newer than this build reads is refused (E9) like any other content this
/// restore cannot vouch for: an invalid leaf (retried, then `UNAVAILABLE`).
fn decode_staged_meta(meta: &Streamed, key: &str, budget: u64) -> Result<SnapshotMetaFile, Stop> {
    let file = fs::File::open(&meta.path).map_err(staging_io)?;
    let mut counted = MetaContentBudget {
        inner: file,
        read: 0,
        significant: 0,
        budget,
        in_string: false,
        escaped: false,
        exceeded: false,
        failed: None,
    };
    let decoded = {
        let mut de = serde_json::Deserializer::from_reader(io::BufReader::new(&mut counted));
        SnapshotMetaFile::deserialize(&mut de).and_then(|decoded| de.end().map(|()| decoded))
    };
    if let Some(err) = counted.failed.take() {
        return Err(staging_io(err));
    }
    if counted.exceeded {
        return Err(invalid_leaf(
            key,
            format!(
                "more than {budget} bytes of content (beyond whitespace), more than its \
                 manifest entry can need"
            ),
        ));
    }
    let decoded = decoded.map_err(|err| {
        invalid_leaf(
            key,
            format!("is not valid snapshot metadata ({err}); the backup is damaged"),
        )
    })?;
    if counted.read != meta.bytes {
        return Err(staging_io(io::Error::other(format!(
            "{} changed while staging",
            meta.path.display()
        ))));
    }
    if decoded.format > STORE_FORMAT {
        return Err(invalid_leaf(
            key,
            format!(
                "is on-disk format {}, newer than this build reads (format {STORE_FORMAT}) \
                 (E9)",
                decoded.format
            ),
        ));
    }
    Ok(decoded)
}

/// Stream, validate and fsync one snapshot's leaves into staging. Each leaf goes
/// straight to its staging file (sizes counted and v3 digests computed on the fly);
/// nothing is held whole in memory: `meta.json` is decoded streaming from its staging
/// file ([`decode_staged_meta`]) within a content budget ([`meta_content_budget`]);
/// its size limit depends on the snapshot's format ([`meta_limit`]: the v3 writer
/// cap for v3, none for legacy snapshots).
fn stage_snapshot(
    target: &dyn ObjectStore,
    staging: &Path,
    ns: &str,
    snap: &SnapshotMeta,
) -> Result<(), Stop> {
    let dir = format!("snapshots/{}", snap.snapshot_id);
    let nodes_key = ns_key(ns, &format!("{dir}/nodes.arrow"));
    let edges_key = ns_key(ns, &format!("{dir}/edges.arrow"));
    let verity = snap.csr.is_some();
    // `snap.bytes` is the Arrow total: neither file may exceed it, and edges may not
    // exceed what nodes left of it.
    let nodes = stream_new(target, staging, &nodes_key, snap.bytes, verity)?;
    let edges = stream_new(
        target,
        staging,
        &edges_key,
        snap.bytes.saturating_sub(nodes.bytes),
        verity,
    )?;
    let arrow = nodes.bytes.checked_add(edges.bytes);
    if arrow != Some(snap.bytes) {
        return Err(invalid_leaf(
            &nodes_key,
            format!(
                "nodes.arrow + edges.arrow are {} + {} bytes, the manifest says {}",
                nodes.bytes, edges.bytes, snap.bytes
            ),
        ));
    }
    if let Some(csr) = &snap.csr {
        let csr_key = ns_key(ns, &format!("{dir}/graph.csr"));
        let streamed = stream_new(target, staging, &csr_key, csr.bytes, true)?;
        if streamed.bytes != csr.bytes {
            return Err(invalid_leaf(
                &csr_key,
                format!("{} bytes, the manifest says {}", streamed.bytes, csr.bytes),
            ));
        }
        check_digest(&nodes_key, nodes.digest, &csr.nodes_digest)?;
        check_digest(&edges_key, edges.digest, &csr.edges_digest)?;
        check_digest(&csr_key, streamed.digest, &csr.csr_digest)?;
    }
    let meta_key = ns_key(ns, &format!("{dir}/meta.json"));
    let meta = stream_new(target, staging, &meta_key, meta_limit(snap), false)?;
    let decoded = decode_staged_meta(&meta, &meta_key, meta_content_budget(snap))?;
    decoded
        .check()
        .map_err(|detail| invalid_leaf(&meta_key, detail))?;
    if !decoded.matches_entry(snap) {
        return Err(invalid_leaf(&meta_key, "differs from its manifest entry"));
    }
    if decoded
        .namespace
        .as_deref()
        .is_some_and(|named| named != ns)
    {
        return Err(invalid_leaf(&meta_key, "names another namespace"));
    }
    Ok(())
}

/// Download into staging: `instance.json`, `schemas/*`, only the leaves the captured
/// manifests of S name (each streamed straight into its staging file and validated
/// as it arrives), and the captured manifest and head bytes of S. Mutable objects
/// are never fetched again.
fn stage(
    target: &dyn ObjectStore,
    staging: &Staging,
    captured: &Captured,
    crash: Option<CrashPoint>,
) -> Result<(), Stop> {
    let root = &staging.dir;
    if let Some(bytes) = &captured.instance_json {
        write_new(root, "instance.json", bytes)?;
    }
    for key in &captured.schema_keys {
        // Schema files have no manifest size; they are streamed all the same.
        stream_new(target, root, key, u64::MAX, false)?;
    }
    crash_at(crash, CrashPoint::DuringStaging)?;
    for (ns, capture) in &captured.namespaces {
        for part in &capture.manifest.parts {
            let key = ns_key(ns, &part.file);
            let streamed = stream_new(target, root, &key, part.bytes, false)?;
            if streamed.bytes != part.bytes {
                return Err(invalid_leaf(
                    &key,
                    format!("{} bytes, the manifest says {}", streamed.bytes, part.bytes),
                ));
            }
        }
        for snap in &capture.manifest.snapshots {
            stage_snapshot(target, root, ns, snap)?;
        }
        write_new(root, &ns_key(ns, "manifest.json"), &capture.manifest_json)?;
        write_new(root, &ns_key(ns, "head.json"), &capture.head_json)?;
    }
    fsync_tree(root).map_err(|err| Stop::Retry(err.into()))?;
    fsync_dir(&staging.parent).map_err(|err| Stop::Retry(err.into()))
}

// ---------------------------------------------------------------------------
// Step 7: the atomic publish.

/// Create (or keep) `RESTORE_INCOMPLETE` at `marker` and fsync the file. The caller
/// fsyncs its directory.
fn write_marker(marker: &Path) -> io::Result<()> {
    OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .open(marker)
        .and_then(|file| file.sync_all())
}

/// After a failed final durability fsync of a publication into `dir` (P2#1, Codex
/// round 4): `dir` holds a complete restore, unmarked, whose durability is unknown,
/// which a retry would refuse as foreign content. Mark it `RESTORE_INCOMPLETE` (file
/// and `dir` fsynced) and retry: the retry, or any later restore of this destination,
/// finds the marker beside only the published entries, treats the publication as
/// interrupted, removes it and publishes again. Only if marking fails too is the
/// destination left unmarked; that is refused with both errors, naming it.
fn remark(dir: &Path, failed: String) -> Stop {
    match write_marker(&dir.join(RESTORE_INCOMPLETE)).and_then(|()| fsync_dir(dir)) {
        Ok(()) => Stop::Retry(EhError::unavailable(format!(
            "{failed}; {} is marked {RESTORE_INCOMPLETE} and the publication is redone",
            dir.display()
        ))),
        Err(again) => Stop::Refuse(EhError::unavailable(format!(
            "{failed}; in addition, marking it {RESTORE_INCOMPLETE} failed: {again}; {} \
             holds a complete restore whose durability is unknown: remove it and restore \
             again",
            dir.display()
        ))),
    }
}

/// Publish the validated staging directory.
///
/// A failure at either final durability barrier (P2#1, Codex round 4), the parent
/// fsync after the absent-destination rename or the fsync after the existing-volume
/// marker removal, leaves the destination marked `RESTORE_INCOMPLETE` ([`remark`]),
/// so the internal retry or a later restore of this destination recognizes it as an
/// interrupted publication and redoes it, rather than refusing a populated, unmarked
/// directory as foreign. The marker is written only on that failure, never on the
/// absent-destination success path, so a concurrent restore still finds a published
/// destination unmarked and refuses it; ownership is unchanged ([`inspect`] honours
/// the marker only beside the published entries and this destination's own staging
/// directories).
fn publish(
    dest: &Destination,
    state: &DestState,
    staging: &Staging,
    crash: Option<CrashPoint>,
) -> Result<(), Stop> {
    match state {
        DestState::Absent { .. } => {
            // The sentinel is never published into data_dir.
            let unmark = fs::remove_file(staging.dir.join(STAGING_SENTINEL))
                .and_then(|()| fsync_dir(&staging.dir));
            if let Err(err) = unmark {
                return Err(discard_after(staging, Stop::Retry(err.into())));
            }
            crash_at(crash, CrashPoint::AfterSentinelRemoval)?;
            if let Err(err) = fs::rename(&staging.dir, &dest.canonical) {
                // Ours (created by this attempt): remove it rather than leave an
                // unowned sibling. The next attempt re-inspects the destination. A
                // failed removal is reported with the publish error.
                let stop = Stop::Retry(EhError::unavailable(format!(
                    "could not publish {} as {}: {err}",
                    staging.dir.display(),
                    dest.canonical.display()
                )));
                return Err(discard_after(staging, stop));
            }
            // On failure the published directory is marked: the retry finds an existing
            // directory with RESTORE_INCOMPLETE and redoes the publication, whose
            // marked publish fsyncs this parent again.
            if let Err(err) = publish_sync(PublishSync::Parent, &dest.parent) {
                let failed = format!(
                    "could not make the publication of {} durable: {err}",
                    dest.canonical.display()
                );
                return Err(remark(&dest.canonical, failed));
            }
            Ok(())
        }
        DestState::Existing { marked, .. } => {
            // A publish failure leaves the marker (and an owned staging directory):
            // the retry's cleanup removes the partial entries.
            let dir = &dest.canonical;
            let retry = |err: std::io::Error| Stop::Retry(err.into());
            let marker = dir.join(RESTORE_INCOMPLETE);
            write_marker(&marker).map_err(retry)?;
            fsync_dir(dir).map_err(retry)?;
            crash_at(crash, CrashPoint::BeforeFirstRename)?;
            let points = [
                CrashPoint::AfterInstance,
                CrashPoint::AfterSchemas,
                CrashPoint::AfterNamespaces,
            ];
            for (entry, point) in PUBLISHED.iter().zip(points) {
                let from = staging.dir.join(entry);
                // Three-way (P1#2, Codex round 3): only a staged entry that is truly
                // absent is skipped. Any other error (EIO, a permission error) is not
                // "absent": skipping would let the staging removal below discard
                // staged content and drop the marker, reporting success with content
                // missing. It retries instead, with the marker and staging kept.
                match publish_stat(entry, &from) {
                    Ok(_) => {
                        fs::rename(&from, dir.join(entry)).map_err(retry)?;
                        fsync_dir(dir).map_err(retry)?;
                    }
                    Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                    Err(err) => {
                        return Err(Stop::Retry(EhError::unavailable(format!(
                            "could not inspect staged {}: {err}",
                            from.display()
                        ))))
                    }
                }
                crash_at(crash, point)?;
            }
            // The staging directory now holds only its sentinel. It stays owned
            // (sentinel, then tombstone) until its removal is durable, so a failure or
            // crash here leaves it recognizable to the retry's cleanup (P2#2).
            remove_staging_dir(&staging.dir, &staging.parent, &staging.sentinel).map_err(retry)?;
            crash_at(crash, CrashPoint::BeforeMarkerRemoval)?;
            if *marked {
                // Redoing an interrupted publication, possibly an absent-destination
                // one whose rename was never made durable: make this directory's own
                // entry durable before the marker goes (P2#1, Codex round 4).
                publish_sync(PublishSync::Parent, &dest.parent).map_err(retry)?;
            }
            fs::remove_file(&marker).map_err(retry)?;
            // The removal may or may not be durable: on failure the marker is put back.
            if let Err(err) = publish_sync(PublishSync::MarkerRemoval, dir) {
                let failed = format!(
                    "could not make the removal of {} durable: {err}",
                    marker.display()
                );
                return Err(remark(dir, failed));
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ehgraph_core::Scope;
    use ehgraph_store::CsrMeta;

    /// P1#1 (Codex round 4): the budget's entry length is counted, not materialized,
    /// and equals the length `serde_json::to_vec` gives, for representative entries
    /// (legacy and v3, plain and with escapes and non-ASCII text).
    #[test]
    fn the_counted_entry_length_equals_the_serialized_length() {
        let legacy = SnapshotMeta {
            snapshot_id: "snap-7-3".into(),
            graph_version: 7,
            scope: Scope::Full,
            nodes: 10,
            edges: 20,
            bytes: 4096,
            created_at_ms: -1,
            full: true,
            csr: None,
        };
        let khop = SnapshotMeta {
            snapshot_id: "snap-\"quoted\"-\u{7}-\u{e9}\u{1f600}".into(),
            scope: Scope::Khop {
                seeds: (0..1000).map(|i| format!("seed-{i}\n\\")).collect(),
                k: 3,
                edge_types: Some(vec!["KNOWS".into(), "\u{2028}".into()]),
            },
            full: false,
            ..legacy.clone()
        };
        let v3 = SnapshotMeta {
            csr: Some(CsrMeta {
                layout: 1,
                bytes: u64::MAX,
                digest_alg: "fsverity-sha256-4k".into(),
                csr_digest: "a".repeat(64),
                nodes_digest: "b".repeat(64),
                edges_digest: "c".repeat(64),
            }),
            ..legacy.clone()
        };
        for snap in [&legacy, &khop, &v3] {
            let want = serde_json::to_vec(snap).unwrap().len() as u64;
            assert_eq!(compact_json_len(snap), want, "{snap:?}");
            let budget = MAX_SNAPSHOT_META_BYTES.saturating_add(want.saturating_mul(6));
            assert_eq!(meta_content_budget(snap), budget);
        }
        assert_eq!(compact_json_len(&serde_json::json!({"a": [1, "b"]})), 13);
    }

    fn budgeted<R: Read>(inner: R, budget: u64) -> MetaContentBudget<R> {
        MetaContentBudget {
            inner,
            read: 0,
            significant: 0,
            budget,
            in_string: false,
            escaped: false,
            exceeded: false,
            failed: None,
        }
    }

    /// P2#3 (Codex round 3): whitespace between tokens is free, however much of it
    /// there is; bytes inside strings (spaces and escapes included) and every other
    /// byte are charged; content past the budget fails the read before the decoder
    /// can take it.
    #[test]
    fn the_meta_content_budget_charges_content_and_not_insignificant_whitespace() {
        // 24 MiB of padding (more than the 16 MiB v3 cap) around a tiny document,
        // under a 64-byte budget.
        let pad = 8u64 << 20;
        let doc = io::Cursor::new(&b"{"[..])
            .chain(io::repeat(b' ').take(pad))
            .chain(io::Cursor::new(&br#""a" : [1, "b\"c"]"#[..]))
            .chain(io::repeat(b'\n').take(pad))
            .chain(io::Cursor::new(&b"}"[..]))
            .chain(io::repeat(b'\t').take(pad));
        let mut counted = budgeted(doc, 64);
        let value: serde_json::Value = {
            let mut de = serde_json::Deserializer::from_reader(io::BufReader::new(&mut counted));
            let value = serde_json::Value::deserialize(&mut de).unwrap();
            de.end().unwrap();
            value
        };
        assert_eq!(value, serde_json::json!({"a": [1, "b\"c"]}));
        assert!(!counted.exceeded);
        // `{` `"a"` `:` `[` `1` `,` `"b\"c"` `]` `}`: whitespace was not charged.
        assert_eq!(counted.significant, 1 + 3 + 1 + 1 + 1 + 1 + 6 + 1 + 1);
        assert_eq!(counted.read, 3 * pad + 19);

        // Spaces inside a string are content: charged, and refused past the budget.
        let doc = io::Cursor::new(&br#"{"snapshot_id": ""#[..])
            .chain(io::repeat(b' ').take(1 << 20))
            .chain(io::Cursor::new(&br#""}"#[..]));
        let mut counted = budgeted(doc, 4096);
        let decoded = {
            let mut de = serde_json::Deserializer::from_reader(io::BufReader::new(&mut counted));
            serde_json::Value::deserialize(&mut de)
        };
        assert!(decoded.is_err());
        assert!(counted.exceeded);
        assert!(counted.failed.is_none());
        // It stopped within one buffer of the budget, not at the end of the string.
        assert!(counted.read < 4096 + (64 << 10), "{}", counted.read);
    }
}
