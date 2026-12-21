//! Backup and restore for one ehgraph instance.
//!
//! A backup ships through an [`ObjectStore`]: a local directory ([`FsStore`]) or a
//! Google Cloud Storage prefix ([`gcs::GcsStore`], register C19). The target comes
//! from `backup_prefix`: `gs://bucket/prefix` is GCS; anything else is a directory.
//!
//! The ordering is the same on every target (see [`object`] for the per-object
//! rules):
//!
//! 1. immutable objects (`instance.json`, schema files, sealed parts, snapshots),
//!    put-if-absent;
//! 2. per namespace, the manifest, then the head pointer;
//! 3. `checkpoint.json`, last.
//!
//! A crash at any point leaves the previous checkpoint naming objects that all
//! exist. Restore reads and format-checks (E9) the checkpoint before it writes
//! anything.
//!
//! **Ship** (piece 3, 4.1) publishes exactly one coherent durable state per namespace:
//! everything comes from the plan [`Store::prepare_backup`] built from the
//! `manifest.json` bytes captured under the store lock, and the plan's
//! [`ehgraph_store::BackupPin`] defers every leaf deletion until the ship is done.
//! Existing leaves are verified against the remote SHA-256 (with a per-handle
//! `key -> verified remote digest` cache checked against the current local digest),
//! and the checkpoint carries a v3-only, sticky format fence.
//!
//! **Restore** (4.2) is an ordered, once-only read of the prefix, a preflight on the
//! captured bytes, a staged and validated download, and an atomic publish; see
//! [`restore`](crate::restore()).
//!
//! **Single shipper per prefix** is a precondition (one [`Backup`] per instance); it is
//! documented, not enforced.

pub mod gcs;
pub mod object;
mod restore;

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ehgraph_core::EhError;
use ehgraph_store::format::CSR_SNAPSHOT_FORMAT;
use ehgraph_store::{BackupManifest, BackupPlan, PreparedBackup, Store};
use serde::{Deserialize, Serialize};

pub use gcs::{
    AdcToken, EnvToken, FileToken, GcsLocation, GcsStore, MetadataToken, NoAuth, TokenProvider,
};
pub use object::{key_for, sha256_file, FsStore, ObjectStore};
#[cfg(feature = "test-hooks")]
#[doc(hidden)]
pub use restore::{
    testing_fail_publish_stat_of, testing_fail_publish_sync_at,
    testing_fail_staging_discards_after, testing_fail_staging_removal_at,
    testing_restore_crashing_at, CrashPoint, PublishSync, RemovalPoint,
};
pub use restore::{STAGING_MAGIC, STAGING_SENTINEL, STAGING_TOMBSTONE_SUFFIX};

pub const CHECKPOINT_KEY: &str = "checkpoint.json";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct NamespaceCheckpoint {
    pub backed_up_version: u64,
    pub head_version_at_ship: u64,
    pub shipped_at_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    /// On-disk format marker (E9). A restore by an older build refuses a newer one.
    #[serde(default = "ehgraph_store::format::legacy_format")]
    pub format: u32,
    pub instance_id: String,
    pub domain: String,
    pub shipped_at_ms: i64,
    pub namespaces: BTreeMap<String, NamespaceCheckpoint>,
}

/// How to reach a non-directory backup target. The `[backup]` config section.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TargetConfig {
    /// GCS JSON API endpoint. Override only for an emulator.
    #[serde(default = "default_endpoint")]
    pub endpoint: String,
    /// `adc` (the default): a service-account key at `GOOGLE_APPLICATION_CREDENTIALS`
    /// if that file exists, otherwise the GKE metadata server (Workload Identity).
    /// Other values: `metadata`, `env:VAR` (a bearer token in an environment
    /// variable), `file:PATH`, or `none` (an emulator).
    #[serde(default = "default_auth")]
    pub auth: String,
    /// Per-request timeout.
    #[serde(default = "default_timeout_s")]
    pub timeout_s: u64,
}

fn default_endpoint() -> String {
    gcs::DEFAULT_ENDPOINT.to_string()
}

fn default_auth() -> String {
    "adc".to_string()
}

fn default_timeout_s() -> u64 {
    60
}

impl Default for TargetConfig {
    fn default() -> Self {
        Self {
            endpoint: default_endpoint(),
            auth: default_auth(),
            timeout_s: default_timeout_s(),
        }
    }
}

impl TargetConfig {
    /// The token provider `auth` names.
    pub fn token_provider(&self) -> Result<Arc<dyn TokenProvider>, EhError> {
        match self.auth.as_str() {
            "adc" => Ok(Arc::new(AdcToken::from_env())),
            "metadata" => Ok(Arc::new(MetadataToken::default())),
            "none" => Ok(Arc::new(NoAuth)),
            other => {
                if let Some(var) = other.strip_prefix("env:") {
                    if !var.is_empty() {
                        return Ok(Arc::new(EnvToken(var.to_string())));
                    }
                }
                if let Some(path) = other.strip_prefix("file:") {
                    if !path.is_empty() {
                        return Ok(Arc::new(FileToken::new(path)));
                    }
                }
                Err(EhError::invalid(format!(
                    "[backup] auth = {other:?}: expected \"adc\", \"metadata\", \"env:VAR\", \"file:PATH\", or \"none\""
                )))
            }
        }
    }
}

/// Open the target `backup_prefix` names. `token` overrides `[backup] auth` (a
/// host sharing its own credentials).
pub fn open_target(
    backup_prefix: &str,
    config: &TargetConfig,
    token: Option<Arc<dyn TokenProvider>>,
) -> Result<Arc<dyn ObjectStore>, EhError> {
    if backup_prefix.starts_with("gs://") {
        let location = GcsLocation::parse(backup_prefix)?;
        let token = match token {
            Some(token) => token,
            None => config.token_provider()?,
        };
        return Ok(Arc::new(GcsStore::new(
            location,
            &config.endpoint,
            Duration::from_secs(config.timeout_s.max(1)),
            token,
        )));
    }
    if let Some((scheme, _)) = backup_prefix.split_once("://") {
        return Err(EhError::invalid(format!(
            "backup_prefix {backup_prefix:?}: {scheme}:// is not supported; use gs://bucket/prefix \
             or a directory"
        )));
    }
    if backup_prefix.trim().is_empty() {
        return Err(EhError::invalid("backup_prefix is empty"));
    }
    Ok(Arc::new(FsStore::new(backup_prefix)))
}

#[derive(Debug)]
enum Cached {
    Unknown,
    Known(Option<Checkpoint>),
}

/// One instance's backup target, with the last checkpoint cached so metrics and
/// `graph.backup.status` do not read the bucket on every call.
///
/// **Single shipper per prefix:** one `Backup` per instance and prefix. The `shipping`
/// mutex serializes ships through this handle; nothing serializes two handles (or two
/// processes) shipping to one prefix, and that is not supported.
#[derive(Debug)]
pub struct Backup {
    target: Arc<dyn ObjectStore>,
    cached: Mutex<Cached>,
    /// One ship at a time per instance (the scheduler and the admin route can race).
    shipping: Mutex<()>,
    failures: AtomicU64,
    /// Object key -> SHA-256 of the **remote** object, as last verified or written by
    /// this handle (4.1, R5-P1-03, R6-P1-01). Sound for any store this handle ships,
    /// because a leaf key's remote bytes never change once present (single shipper,
    /// put-if-absent); a remote read is skipped only when the current local digest
    /// equals the cached one.
    verified: Mutex<HashMap<String, [u8; 32]>>,
}

impl Backup {
    pub fn new(target: Arc<dyn ObjectStore>) -> Self {
        Self {
            target,
            cached: Mutex::new(Cached::Unknown),
            shipping: Mutex::new(()),
            failures: AtomicU64::new(0),
            verified: Mutex::new(HashMap::new()),
        }
    }

    fn verified(&self) -> std::sync::MutexGuard<'_, HashMap<String, [u8; 32]>> {
        self.verified.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Number of leaf keys whose remote digest this handle has verified or written.
    #[doc(hidden)]
    pub fn testing_verified_keys(&self) -> usize {
        self.verified().len()
    }

    pub fn target(&self) -> &Arc<dyn ObjectStore> {
        &self.target
    }

    pub fn describe(&self) -> String {
        self.target.describe()
    }

    /// The last checkpoint: from the cache, or read from the target once.
    pub fn checkpoint(&self) -> Result<Option<Checkpoint>, EhError> {
        if let Cached::Known(known) = &*self.cache() {
            return Ok(known.clone());
        }
        let read = read_checkpoint_from(self.target.as_ref())?;
        *self.cache() = Cached::Known(read.clone());
        Ok(read)
    }

    /// The cached checkpoint without any I/O. `None` when nothing is known yet.
    pub fn cached_checkpoint(&self) -> Option<Checkpoint> {
        match &*self.cache() {
            Cached::Known(known) => known.clone(),
            Cached::Unknown => None,
        }
    }

    fn cache(&self) -> std::sync::MutexGuard<'_, Cached> {
        self.cached.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Ships that returned an error since this handle was created.
    pub fn failures(&self) -> u64 {
        self.failures.load(Ordering::Relaxed)
    }

    /// Seal and ship: immutable objects, then manifest and head per namespace, then
    /// the checkpoint.
    pub fn ship(&self, store: &Store, shipped_at_ms: i64) -> Result<Checkpoint, EhError> {
        self.ship_then(store, shipped_at_ms, |_| ())
            .map(|(checkpoint, ())| checkpoint)
    }

    /// [`Backup::ship`], then `after` with the new checkpoint while still holding the
    /// ship lock. Compaction runs here: it deletes sealed parts, so it must not overlap
    /// a ship that is still copying them.
    pub fn ship_then<T>(
        &self,
        store: &Store,
        shipped_at_ms: i64,
        after: impl FnOnce(&Checkpoint) -> T,
    ) -> Result<(Checkpoint, T), EhError> {
        let _one = self.shipping.lock().unwrap_or_else(|p| p.into_inner());
        match self.ship_locked(store, shipped_at_ms) {
            Ok(checkpoint) => {
                let extra = after(&checkpoint);
                Ok((checkpoint, extra))
            }
            Err(err) => {
                self.failures.fetch_add(1, Ordering::Relaxed);
                Err(err)
            }
        }
    }

    fn ship_locked(&self, store: &Store, shipped_at_ms: i64) -> Result<Checkpoint, EhError> {
        // The whole `PreparedBackup` is held to the end of this function: `pin` defers
        // every leaf deletion (compaction, retention) until the ship is done with the
        // files `plan` names, or has failed (4.1, R4-P1-01, R5-P2-01).
        let PreparedBackup { plan, pin } = store.prepare_backup()?;
        let _pin = pin;
        if plan.instance_id != store.instance_id() {
            return Err(EhError::unavailable("backup plan identity mismatch"));
        }
        let target = self.target.as_ref();
        let mut written = 0usize;
        // `instance.json` and schema files keep their behaviour (put-if-absent, not
        // verified): schema files are mutable by name, outside this change.
        written += target.put_file_if_absent("instance.json", &plan.instance_file)? as usize;
        for (src, relative) in &plan.schema_files {
            written += target.put_file_if_absent(&key_for(relative), src)? as usize;
        }
        // Every namespace's leaves are put (or verified) before any manifest, so a
        // refused leaf publishes no manifest, head or checkpoint at all.
        for ns in &plan.namespaces {
            let manifest_key = key_for(&ns.manifest_relative);
            for (src, relative) in &ns.files {
                written += self.ship_leaf(&key_for(relative), src, &manifest_key)? as usize;
            }
        }
        // Format fence (format >= 3 only), from the captured durable manifests and the
        // previous checkpoint as the target holds it now (never the cache).
        let fence = plan.max_manifest_format();
        let previous = read_checkpoint_from(target)?;
        let previous_format = previous.as_ref().map_or(0, |c| c.format);
        if fence >= CSR_SNAPSHOT_FORMAT {
            if let Some(previous) = previous.filter(|c| c.format < CSR_SNAPSHOT_FORMAT) {
                // Raise the format only: its versions still name existing objects (the
                // prefix is never pruned). From here on an older build refuses the
                // prefix before any format-3 manifest is in it.
                let raised = Checkpoint {
                    format: CSR_SNAPSHOT_FORMAT,
                    ..previous
                };
                target.put(CHECKPOINT_KEY, &serde_json::to_vec_pretty(&raised)?)?;
            }
        }
        let format = if fence >= CSR_SNAPSHOT_FORMAT || previous_format >= CSR_SNAPSHOT_FORMAT {
            CSR_SNAPSHOT_FORMAT
        } else {
            ehgraph_store::format::current_format()
        };
        let mut namespaces = BTreeMap::new();
        for ns in &plan.namespaces {
            // The manifest names the leaves above, so it follows them. Ship the bytes
            // captured with the plan, never a later read of the file (4.1).
            target.put(&key_for(&ns.manifest_relative), &ns.manifest_json)?;
            // Head is written after the immutable objects it names.
            target.put(&key_for(&ns.head_relative), ns.head_json.as_bytes())?;
            namespaces.insert(
                ns.namespace.clone(),
                NamespaceCheckpoint {
                    backed_up_version: ns.sealed_version,
                    head_version_at_ship: ns.head_version,
                    shipped_at_ms,
                },
            );
        }
        let checkpoint = Checkpoint {
            format,
            instance_id: plan.instance_id,
            domain: plan.domain,
            shipped_at_ms,
            namespaces,
        };
        // Last object: a reader that trusts the checkpoint never sees a version whose
        // objects are missing.
        target.put(CHECKPOINT_KEY, &serde_json::to_vec_pretty(&checkpoint)?)?;
        *self.cache() = Cached::Known(Some(checkpoint.clone()));
        tracing::info!(
            instance_id = %checkpoint.instance_id,
            domain = %checkpoint.domain,
            namespaces = checkpoint.namespaces.len(),
            new_objects = written,
            target = %target.describe(),
            "backup shipped"
        );
        Ok(checkpoint)
    }

    /// Put one immutable leaf if absent, or verify the existing object (4.1, R5-P1-03,
    /// R6-P1-01). Returns whether this call wrote it.
    ///
    /// The current local SHA-256 is always computed (streamed). A written key is
    /// recorded with that digest. For a key that already exists, the remote read is
    /// skipped only when this handle's cached remote digest equals the local one;
    /// otherwise the remote digest is read and compared: equal is recorded, different
    /// (or unreadable) is `UNAVAILABLE` naming the key, before any manifest or the
    /// checkpoint is put.
    fn ship_leaf(&self, key: &str, src: &Path, manifest_key: &str) -> Result<bool, EhError> {
        let local = sha256_file(src)?;
        let target = self.target.as_ref();
        if target.put_file_if_absent(key, src)? {
            self.verified().insert(key.to_string(), local);
            return Ok(true);
        }
        if self.verified().get(key) == Some(&local) {
            return Ok(false);
        }
        match target.sha256(key)? {
            Some(remote) if remote == local => {
                self.verified().insert(key.to_string(), local);
                Ok(false)
            }
            remote => {
                let named = match self.published_names(manifest_key, key) {
                    Ok(true) => "the published manifest of this namespace names it",
                    Ok(false) => {
                        "the published manifest of this namespace does not name it (a \
                         partial-ship leftover: delete that object, or ship to a fresh prefix)"
                    }
                    Err(_) => "the published manifest of this namespace could not be read",
                };
                let what = if remote.is_some() {
                    "exists with different bytes"
                } else {
                    "was reported present but cannot be read back"
                };
                Err(EhError::unavailable(format!(
                    "backup object {key} {what}; {named} (local source {}). Nothing was \
                     published by this ship (no manifest, head or checkpoint)",
                    src.display()
                )))
            }
        }
    }

    /// Whether the namespace manifest currently published at `manifest_key` names
    /// leaf `key`.
    fn published_names(&self, manifest_key: &str, key: &str) -> Result<bool, EhError> {
        let Some(bytes) = self.target.get(manifest_key)? else {
            return Ok(false);
        };
        let manifest = BackupManifest::decode(&bytes, Path::new(manifest_key))?;
        let ns_prefix = manifest_key.trim_end_matches("manifest.json");
        Ok(key
            .strip_prefix(ns_prefix)
            .is_some_and(|leaf| manifest.leaves().iter().any(|named| named == leaf)))
    }

    /// Restore into an empty data directory (4.2). The caller then opens the store,
    /// which rebuilds from what was restored.
    pub fn restore(&self, data_dir: &Path) -> Result<Checkpoint, EhError> {
        restore::restore_from(self.target.as_ref(), data_dir)
    }
}

fn read_checkpoint_from(target: &dyn ObjectStore) -> Result<Option<Checkpoint>, EhError> {
    let Some(bytes) = target.get(CHECKPOINT_KEY)? else {
        return Ok(None);
    };
    decode_checkpoint(target, &bytes).map(Some)
}

/// Decode and format-check (E9) checkpoint bytes read from `target`.
fn decode_checkpoint(target: &dyn ObjectStore, bytes: &[u8]) -> Result<Checkpoint, EhError> {
    let label = checkpoint_label(target);
    ehgraph_store::format::decode_marked(bytes, Path::new(&label))
}

fn checkpoint_label(target: &dyn ObjectStore) -> String {
    format!(
        "{}/{CHECKPOINT_KEY}",
        target.describe().trim_end_matches('/')
    )
}

/// [`Backup::ship`] to a directory prefix. A missing prefix (and any missing ancestor)
/// is created by [`FsStore`] itself, one directory at a time with each parent fsynced,
/// and the entries of pre-existing components are fsynced too, before the first
/// object write succeeds (P1#1, Codex round 2): never with `create_dir_all`, whose
/// directories' entries would not be durable.
pub fn ship(
    store: &Store,
    backup_prefix: &Path,
    shipped_at_ms: i64,
) -> Result<Checkpoint, EhError> {
    Backup::new(Arc::new(FsStore::new(backup_prefix))).ship(store, shipped_at_ms)
}

/// The checkpoint in a directory prefix, if any.
pub fn read_checkpoint(backup_prefix: &Path) -> Result<Option<Checkpoint>, EhError> {
    let path = backup_prefix.join(CHECKPOINT_KEY);
    if !path.exists() {
        return Ok(None);
    }
    Ok(Some(ehgraph_store::format::decode_marked(
        &fs::read(&path)?,
        &path,
    )?))
}

/// Restore a directory prefix into an empty data directory (or an absent one).
///
/// Section 4.2, in order: (1) `C0 = checkpoint`; (2) per namespace of `C0`, `head.json`
/// then `manifest.json` into memory; (3) one `list`; (4) `C1 = checkpoint`, whose
/// namespaces are the restore set; (5) a preflight on those captured bytes (decode,
/// identity, coverage, head <= manifest, heads reach `C1`, the format fence, every named
/// leaf listed), retried up to 3 times when the prefix is changing; (6) a staged
/// download of only the named leaves into a `.restore-*` directory owned through its
/// [`STAGING_SENTINEL`], each leaf validated (sizes, fs-verity digests); (7) an atomic
/// publish (one rename for an absent destination; `RESTORE_INCOMPLETE`-guarded renames
/// into an existing empty directory). Returns `C1`.
pub fn restore(backup_prefix: &Path, data_dir: &Path) -> Result<Checkpoint, EhError> {
    restore::restore_from(&FsStore::new(backup_prefix), data_dir)
}

/// [`restore`] from any target.
pub fn restore_from(target: &dyn ObjectStore, data_dir: &Path) -> Result<Checkpoint, EhError> {
    restore::restore_from(target, data_dir)
}

/// Lag of the live head behind the last shipped version.
pub fn lag(head_version: u64, checkpoint: Option<&NamespaceCheckpoint>, now_ms: i64) -> (u64, i64) {
    let Some(checkpoint) = checkpoint else {
        if head_version == 0 {
            return (0, 0);
        }
        return (head_version, 0);
    };
    let versions = head_version.saturating_sub(checkpoint.backed_up_version);
    let seconds = if versions == 0 {
        0
    } else {
        now_ms.saturating_sub(checkpoint.shipped_at_ms) / 1000
    };
    (versions, seconds.max(0))
}

/// Files a plan will ship, used by tests that want the relative names.
pub fn planned_relative_paths(plan: &BackupPlan) -> Vec<PathBuf> {
    plan.namespaces
        .iter()
        .flat_map(|ns| {
            ns.files
                .iter()
                .map(|(_, rel)| rel.clone())
                .chain([ns.manifest_relative.clone(), ns.head_relative.clone()])
        })
        .collect()
}
