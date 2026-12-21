//! Lock-free, zero-write, read-only access to one snapshot (piece 3, section 5).
//!
//! [`SnapshotFiles`] opens one snapshot directory without the data directory's `LOCK`,
//! without `instance.json`, without recovery, `create_dir_all`, `atomic_write`, fsync
//! or any write-capable `open`. Every fd is `O_RDONLY | O_CLOEXEC` (and `O_NONBLOCK`,
//! so a FIFO cannot block the open) and must `fstat` as a regular file. It works on a
//! read-only mount, a `chmod a-w` copy, or next to a live writer.
//!
//! # Integrity profiles (5.1, O1)
//!
//! Every profile validates identity, `meta.json`, the `graph.csr` header, table and
//! **every section CRC**, the header ↔ meta binding, the Arrow structure (2.6), the
//! chosen [`VerifyLevel`], and the **digests of the actual bytes** of all three files.
//!
//! * **V (Verity):** `FS_VERITY_FL` + `FS_IOC_MEASURE_VERITY` on the three open fds;
//!   the safe constructors map the files ([`OpenKind::Mapped`] `{ verity: true }`).
//! * **H (Hash):** the userspace fs-verity digest of the bytes. The safe constructors
//!   read each file once into its final heap buffer ([`OpenKind::Heap`]);
//!   [`SnapshotFiles::open_dir_mapped`] streams the digest with `pread` and then maps
//!   (`Mapped { verity: false }`) under the [`ImmutableDir`] contract.
//!
//! [`Integrity::Auto`] (default) is V when all three files have fs-verity, else H.
//!
//! # Validation sequence (5.2)
//!
//! Fail fast; reserve against [`ReadOnlyBudget`] before reading or mapping; `pread`
//! before `mmap`. Steps: (0) bounded metadata reads ([`crate::format`]); (1) identity
//! and `RESTORE_INCOMPLETE`; (2) `meta.json` and manifest equality; (3) v2 →
//! [`SnapshotBacking::LegacyOwned`] (soft admission); (4) `fstat` + `pread` of the
//! `graph.csr` header and table; (5) reserve; (6) digests; (7) `pread` validation;
//! (8) map; (9) binding; (10) the [`VerifyLevel`] checks.
//!
//! # Corrupt `graph.csr` (O2)
//!
//! Under the default [`CsrPolicy::Strict`] a corrupt or unsupported `graph.csr` is a
//! returned error, never an Arrow fallback. [`CsrPolicy::FallbackToArrow`] (tests and
//! tooling only) rebuilds from the Arrow files, and only if both Arrow digests verify.
//! [`SnapshotFiles::open_v2_snapshot_dir`] refuses every v3 directory, so it cannot be
//! used as a fallback either.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use ehgraph_core::decode::{charged_insert, charged_push, Charge, DecodeBudget, StringSeed};
use ehgraph_core::{validate_namespace, Edge, EhError, ErrorCode, Node, PropValue, PropValueSeed};
use serde::de::{self, DeserializeSeed};
use serde::{Deserialize, Serialize};

use crate::arrow_batch::{
    ipc_edge_mismatch, ipc_node_mismatch, ipc_to_edges, ipc_to_nodes, IPC_CHECK_SLACK,
};
use crate::arrow_view::{ArrowLayout, ArrowView, TableKind};
use crate::csr::{
    build_heap_bound, full_scratch_bytes, read_head, serialized_len, snapshot_id_parts,
    validate_full, verify_sections, write_csr, CsrBuild, CsrHead, CsrIdentity, CsrLayout,
    SliceSource,
};
use crate::format::{
    decode_meta_json, error_reserve, scratch_capacity_bound, select_manifest_entry,
    slice_scratch_bound, ManifestSelection, MetaBudget, META_ERROR_TEXT_MAX,
};
use crate::mapped::{
    for_each_chunk, FileSource, HeapFile, MapProof, MappedFile, Mem, ReadAt, SnapshotBytes,
};
use crate::open_timing::{enter, OpenPhase};
use crate::store::{
    check_csr_supported, CsrMeta, SnapshotMeta, SnapshotMetaFile, RESTORE_INCOMPLETE,
};
use crate::vdigest::{digest_source, fsverity_digest, hex, parse_hex_digest};

// ---------------------------------------------------------------------------
// Options

/// How the digests of the actual bytes are obtained (5.1, O1).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Integrity {
    /// V if all three files have fs-verity, else H.
    #[default]
    Auto,
    /// Refuse files without fs-verity.
    Verity,
    /// Always hash in userspace (H).
    Hash,
}

/// How much of 2.5 is checked at open.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum VerifyLevel {
    /// Every 2.5 invariant (default; untrusted bundles always get it).
    #[default]
    Full,
    /// Header, table, CRCs, Arrow structure and binding only. Refused unless
    /// `expect.digests` is supplied (an authenticated source, O1).
    Structural,
    /// Full, plus an owned rebuild compared byte for byte (tests).
    Rebuild,
}

/// What a corrupt or unsupported `graph.csr` does (O2).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CsrPolicy {
    /// A returned error (default).
    #[default]
    Strict,
    /// Rebuild from the Arrow files if both Arrow digests verify (tests, tooling).
    FallbackToArrow,
}

/// The only accepted digest algorithm. Plain SHA-256 is not interchangeable (R4-P3-02).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DigestAlg {
    #[serde(rename = "fsverity-sha256-4k")]
    FsVeritySha256_4k,
}

/// Authenticated digests of a snapshot's files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedDigests {
    pub alg: DigestAlg,
    pub nodes: [u8; 32],
    pub edges: [u8; 32],
    /// Required for a v3 snapshot; `None` for a v2 one.
    pub csr: Option<[u8; 32]>,
}

/// What a bundle-mode open expects ([`SnapshotFiles::open_dir`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectedSnapshot {
    pub namespace: String,
    /// Default: the directory name.
    pub snapshot_id: Option<String>,
    /// Authenticated digests; required for a v2 bundle.
    pub digests: Option<ExpectedDigests>,
}

/// Mapped and owned byte caps shared by every open that holds this `Arc` (O8).
#[derive(Debug)]
pub struct ReadOnlyBudget {
    max_mapped: Option<u64>,
    max_owned: Option<u64>,
    legacy_admission_factor: u32,
    mapped: AtomicU64,
    owned: AtomicU64,
}

fn try_grow(counter: &AtomicU64, max: Option<u64>, bytes: u64) -> bool {
    let mut cur = counter.load(Ordering::Relaxed);
    loop {
        let Some(next) = cur.checked_add(bytes) else {
            return false;
        };
        if max.is_some_and(|max| next > max) {
            return false;
        }
        match counter.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => return true,
            Err(seen) => cur = seen,
        }
    }
}

impl ReadOnlyBudget {
    /// `legacy_admission_factor` is the heuristic multiplier of the v2 soft admission
    /// (6.2, O8b): **not a memory bound**.
    pub fn new(
        max_mapped: Option<u64>,
        max_owned: Option<u64>,
        legacy_admission_factor: u32,
    ) -> Arc<Self> {
        Arc::new(Self {
            max_mapped,
            max_owned,
            legacy_admission_factor,
            mapped: AtomicU64::new(0),
            owned: AtomicU64::new(0),
        })
    }

    /// No caps, legacy factor 4 (tests and tools).
    pub fn unlimited() -> Arc<Self> {
        Self::new(None, None, 4)
    }

    pub fn mapped_in_use(&self) -> u64 {
        self.mapped.load(Ordering::Acquire)
    }

    pub fn owned_in_use(&self) -> u64 {
        self.owned.load(Ordering::Acquire)
    }

    pub fn legacy_admission_factor(&self) -> u32 {
        self.legacy_admission_factor
    }
}

/// One open's share of a [`ReadOnlyBudget`], released on drop (its last `Arc`).
#[derive(Debug)]
pub struct Reservation {
    budget: Arc<ReadOnlyBudget>,
    mapped: AtomicU64,
    owned: AtomicU64,
}

impl Reservation {
    fn new(budget: Arc<ReadOnlyBudget>) -> Arc<Self> {
        Arc::new(Self {
            budget,
            mapped: AtomicU64::new(0),
            owned: AtomicU64::new(0),
        })
    }

    fn try_owned(&self, bytes: u64) -> bool {
        if !try_grow(&self.budget.owned, self.budget.max_owned, bytes) {
            return false;
        }
        self.owned.fetch_add(bytes, Ordering::AcqRel);
        true
    }

    fn release_owned(&self, bytes: u64) {
        self.owned.fetch_sub(bytes, Ordering::AcqRel);
        self.budget.owned.fetch_sub(bytes, Ordering::AcqRel);
    }

    fn try_mapped(&self, bytes: u64) -> bool {
        if !try_grow(&self.budget.mapped, self.budget.max_mapped, bytes) {
            return false;
        }
        self.mapped.fetch_add(bytes, Ordering::AcqRel);
        true
    }

    fn release_mapped(&self, bytes: u64) {
        self.mapped.fetch_sub(bytes, Ordering::AcqRel);
        self.budget.mapped.fetch_sub(bytes, Ordering::AcqRel);
    }

    /// Bytes of mapped files this open holds.
    pub fn mapped(&self) -> u64 {
        self.mapped.load(Ordering::Acquire)
    }

    /// Owned bytes this open holds (heap file images, decoded metadata, rebuilt graph).
    pub fn owned(&self) -> u64 {
        self.owned.load(Ordering::Acquire)
    }

    /// Charge `bytes` more owned memory to this open, against `max_owned`; `false`
    /// (nothing charged) when it does not fit. For a structure built on the open's
    /// bytes and kept for its lifetime (the session base of a `LegacyOwned` backing:
    /// its Arrow batches, id indexes and CSR, beyond the rows already charged here).
    pub fn try_charge_owned(&self, bytes: u64) -> bool {
        self.try_owned(bytes)
    }

    /// Give back `bytes` charged by [`Reservation::try_charge_owned`] (never more than
    /// this open holds).
    pub fn release_charged_owned(&self, bytes: u64) {
        let bytes = bytes.min(self.owned());
        self.release_owned(bytes);
    }

    /// The heuristic multiplier of the v2 soft admission (O8b) of the budget this open
    /// reserves against: **not a memory bound**.
    pub fn legacy_admission_factor(&self) -> u32 {
        self.budget.legacy_admission_factor
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mapped = *self.mapped.get_mut();
        let owned = *self.owned.get_mut();
        self.budget.mapped.fetch_sub(mapped, Ordering::AcqRel);
        self.budget.owned.fetch_sub(owned, Ordering::AcqRel);
    }
}

impl Charge for Reservation {
    fn try_charge(&self, bytes: u64) -> bool {
        self.try_owned(bytes)
    }
}

impl MetaBudget for Reservation {
    fn release(&self, bytes: u64) {
        self.release_owned(bytes);
    }
}

/// Owned bytes held only until the guard drops (transient buffers, scratch).
struct Transient<'r> {
    res: &'r Reservation,
    bytes: u64,
}

impl<'r> Transient<'r> {
    fn reserve(res: &'r Reservation, bytes: u64, what: &str) -> Result<Self, EhError> {
        if !res.try_owned(bytes) {
            return Err(over_budget(what, bytes, "max_owned"));
        }
        Ok(Self { res, bytes })
    }
}

impl Drop for Transient<'_> {
    fn drop(&mut self) {
        self.res.release_owned(self.bytes);
    }
}

/// Bytes reserved for the lifetime of the backing, released again if the step that
/// reserved them fails ([`Pending::keep`] hands them to the backing on success).
struct Pending<'r> {
    res: &'r Reservation,
    mapped: u64,
    owned: u64,
}

impl Pending<'_> {
    fn keep(self) {
        std::mem::forget(self);
    }
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        self.res.release_mapped(self.mapped);
        self.res.release_owned(self.owned);
    }
}

/// `a + b + ...` with overflow as a validation error (never a wrapped reservation).
fn checked_total(
    id: &str,
    what: &str,
    values: impl IntoIterator<Item = u64>,
) -> Result<u64, EhError> {
    values
        .into_iter()
        .try_fold(0u64, u64::checked_add)
        .ok_or_else(|| damaged(id, format!("{what} overflow u64")))
}

fn over_budget(what: &str, bytes: u64, cap: &str) -> EhError {
    EhError::new(
        ErrorCode::MemoryBudgetExceeded,
        format!("{what} needs {bytes} bytes, above ReadOnlyBudget {cap}"),
    )
}

/// Default [`MetadataAdmission::max_meta_bytes`]: 16 MiB.
pub const DEFAULT_MAX_META_BYTES: u64 = 16 << 20;

/// Metadata admission: a limit on serialized bytes, never a damage verdict (R6-P1-02).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetadataAdmission {
    /// `meta.json` length and manifest entry span limit. `None` = budget only.
    pub max_meta_bytes: Option<u64>,
}

impl Default for MetadataAdmission {
    fn default() -> Self {
        Self {
            max_meta_bytes: Some(DEFAULT_MAX_META_BYTES),
        }
    }
}

/// How [`SnapshotFiles`] opens. Every open reserves against `budget` (R3-P2-02).
#[derive(Debug, Clone)]
pub struct ReadOnlyOptions {
    pub integrity: Integrity,
    pub verify: VerifyLevel,
    pub csr: CsrPolicy,
    pub metadata: MetadataAdmission,
    pub budget: Arc<ReadOnlyBudget>,
}

impl ReadOnlyOptions {
    /// The defaults (`Auto`, `Full`, `Strict`, 16 MiB admission) over `budget`.
    pub fn new(budget: Arc<ReadOnlyBudget>) -> Self {
        Self {
            integrity: Integrity::default(),
            verify: VerifyLevel::default(),
            csr: CsrPolicy::default(),
            metadata: MetadataAdmission::default(),
            budget,
        }
    }
}

/// Which manifest entry [`SnapshotFiles::open_in_data_dir`] opens (R6-P3-03).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SnapshotSelector {
    /// The newest manifest entry with `full == true`.
    LatestFull,
    Id(String),
}

/// The caller's binding of a standalone v2 directory (R6-P2-03): v2 files carry no
/// identity, so `namespace` is the caller's assertion and becomes the authorization
/// namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LegacyBinding {
    pub namespace: String,
    /// Default: the directory name.
    pub snapshot_id: Option<String>,
    /// Verified if present.
    pub digests: Option<ExpectedDigests>,
}

/// Proof token for the immutability contract. The single `# Safety` text of the
/// feature lives here.
#[derive(Debug)]
pub struct ImmutableDir {
    path: PathBuf,
}

impl ImmutableDir {
    /// # Safety
    /// From before this call until every value opened with the returned token, and
    /// everything derived from it, is dropped: each file any constructor opens under
    /// `path` (`nodes.arrow`, `edges.arrow`, `graph.csr`) is a regular file whose inode
    /// contents no process changes (no write, truncate, fallocate/punch, or
    /// remount-writable modification). Unlinking or renaming entries is allowed.
    /// Read-only permissions, read-only mounts, `MAP_PRIVATE` and digest checks do NOT
    /// by themselves satisfy this: the host, root, another mount or another process can
    /// still write the inode.
    pub unsafe fn assert(path: &Path) -> Self {
        Self {
            path: path.to_path_buf(),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

// ---------------------------------------------------------------------------
// Result types

/// Why a snapshot was rebuilt from its Arrow files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RebuildReason {
    /// A v2 snapshot (no `graph.csr`).
    V2Snapshot,
    /// `graph.csr` was refused and [`CsrPolicy::FallbackToArrow`] was set; the detail
    /// is the refusal.
    CsrRefused(String),
}

/// How a [`SnapshotFiles`] holds its bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OpenKind {
    Mapped { verity: bool },
    Heap,
    ArrowRebuild { reason: RebuildReason },
}

/// The three validated views of a v3 snapshot. Every clone holds the open's
/// [`Reservation`], and so does every file behind the views (`MappedFile`/`HeapFile`):
/// a detached clone of `csr`, `nodes`, `edges` or of their [`SnapshotBytes`] keeps the
/// bytes reserved in the [`ReadOnlyBudget`] too, until the last owner of any of them
/// is dropped (6.2).
#[derive(Debug, Clone)]
pub struct Views {
    pub csr: CsrLayout,
    pub nodes: ArrowView,
    pub edges: ArrowView,
    reservation: Arc<Reservation>,
}

impl Views {
    /// The reservation these views keep alive.
    pub fn reservation(&self) -> &Arc<Reservation> {
        &self.reservation
    }
}

/// A budgeted value bound to the [`Reservation`] it is charged to (6.2): the value and
/// the reservation live in **one** `Arc`, so no owner of the value exists without the
/// reservation. A clone shares both (it allocates nothing, the one charged copy stays
/// the only copy); the budget is released only after the last clone drops, and the
/// value is freed before its charge is (field order).
///
/// Read access is by `Deref`. There is deliberately no way to take the value (or an
/// `Arc` of it) out of the binding; a deep copy (`(*charged).clone()`) is a fresh,
/// caller-owned allocation, never the charged one.
pub struct Charged<T> {
    inner: Arc<ChargedInner<T>>,
}

struct ChargedInner<T> {
    // Declared first: dropped before the reservation releases its charge.
    value: T,
    reservation: Arc<Reservation>,
}

impl<T> Charged<T> {
    fn new(value: T, reservation: Arc<Reservation>) -> Self {
        Self {
            inner: Arc::new(ChargedInner { value, reservation }),
        }
    }

    /// The reservation this value keeps alive.
    pub fn reservation(&self) -> &Arc<Reservation> {
        &self.inner.reservation
    }

    /// Whether `a` and `b` share one charged value.
    pub fn ptr_eq(a: &Self, b: &Self) -> bool {
        Arc::ptr_eq(&a.inner, &b.inner)
    }
}

impl<T> Clone for Charged<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T> std::ops::Deref for Charged<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.inner.value
    }
}

impl<T> AsRef<T> for Charged<T> {
    fn as_ref(&self) -> &T {
        &self.inner.value
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for Charged<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.inner.value, f)
    }
}

/// The bytes behind a [`SnapshotFiles`] (6.2). Every variant, and every independently
/// cloneable owner inside it, holds the open's [`Reservation`]: the views' files
/// (`MappedFile`/`HeapFile`) and the `LegacyOwned` rows ([`Charged`]) each keep the
/// budget reserved after the [`SnapshotFiles`] (and the backing) they came from are
/// dropped. A clone never copies the graph: the views share their files and
/// `LegacyOwned` shares its rebuilt rows, so the one charged copy is the only copy
/// (R2-P1-1).
#[derive(Debug, Clone)]
pub enum SnapshotBacking {
    Mapped(Views),
    Heap(Views),
    LegacyOwned {
        nodes: Charged<Vec<Node>>,
        edges: Charged<Vec<Edge>>,
        reservation: Arc<Reservation>,
        /// Where the rows came from, and so how anything built on them is admitted:
        /// [`LegacyAdmission::Soft`] for a v2 snapshot (O8b), [`LegacyAdmission::Hard`]
        /// for the Arrow fallback of a v3 snapshot (O8).
        admission: LegacyAdmission,
        /// The owned bytes `reservation` holds for `nodes` and `edges` exactly as the
        /// open charged them (the v2 true-up estimate, or every allocation the v3
        /// decoder charged), so a session base built on the rows charges only what it
        /// adds and never subtracts a different estimate of the rows.
        rows_charged: u64,
    },
}

/// How the owned rows of a [`SnapshotBacking::LegacyOwned`] were admitted, and so how a
/// session base built on them must be (6.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LegacyAdmission {
    /// A v2 snapshot: soft, heuristic admission (O8b): reserved from the Arrow sizes,
    /// trued up after the build. **Not a memory bound.**
    Soft,
    /// The [`CsrPolicy::FallbackToArrow`] rebuild of a v3 snapshot: the hard budget of
    /// O8. Every allocation was charged before it was made, and every allocation of a
    /// base built on the rows must be too (no heuristic factor, no after-the-fact
    /// true-up).
    Hard,
}

impl SnapshotBacking {
    /// The reservation this backing keeps alive.
    pub fn reservation(&self) -> &Arc<Reservation> {
        match self {
            SnapshotBacking::Mapped(views) | SnapshotBacking::Heap(views) => &views.reservation,
            SnapshotBacking::LegacyOwned { reservation, .. } => reservation,
        }
    }
}

/// One opened, validated snapshot.
#[derive(Debug)]
pub struct SnapshotFiles {
    backing: SnapshotBacking,
    meta: Charged<SnapshotMetaFile>,
    namespace: String,
    kind: OpenKind,
    reservation: Arc<Reservation>,
}

impl SnapshotFiles {
    /// Bundle mode. Maps only fs-verity files (kernel-enforced immutability);
    /// otherwise reads into `Heap`. A v2 directory is refused unless `expect.digests`
    /// authenticates both Arrow files (the error names `open_v2_snapshot_dir`).
    pub fn open_dir(
        dir: &Path,
        expect: &ExpectedSnapshot,
        o: &ReadOnlyOptions,
    ) -> Result<Self, EhError> {
        open_bundle(dir, expect, o, Mapping::VerityOnly)
    }

    /// Data-dir mode: `manifest.json` binds the namespace and lists the snapshot.
    pub fn open_in_data_dir(
        data_dir: &Path,
        ns: &str,
        at: SnapshotSelector,
        o: &ReadOnlyOptions,
    ) -> Result<Self, EhError> {
        validate_namespace(ns)?;
        if let SnapshotSelector::Id(id) = &at {
            check_id_grammar(id)?;
        }
        let reservation = Reservation::new(o.budget.clone());
        refuse_restore_incomplete(data_dir)?;
        if matches!(o.verify, VerifyLevel::Structural) {
            return Err(structural_needs_digests());
        }
        let ns_dir = data_dir.join("namespaces").join(ns);
        let manifest_path = ns_dir.join("manifest.json");
        let (file, _) = open_regular(&manifest_path).map_err(|err| match err {
            OpenFail::Missing => EhError::not_found(format!("namespace {ns} has no manifest.json")),
            OpenFail::Error(err) => err,
        })?;
        let selection = select_manifest_entry(
            &file,
            &manifest_path,
            &at,
            o.metadata.max_meta_bytes,
            reservation.as_ref(),
        )?;
        drop(file);
        // The decoder's error envelope is released when it returns; the binding checks
        // below format their (bounded) errors under this one (codex review r4, P1).
        let allowance = Transient::reserve(
            reservation.as_ref(),
            error_reserve(&manifest_path),
            "checking manifest.json",
        )?;
        let ManifestSelection {
            namespace: listed_ns,
            entry,
            held_charge: held,
            ..
        } = selection;
        if listed_ns != ns {
            return Err(EhError::unavailable(format!(
                "{} is damaged: it names namespace {}",
                manifest_path.display(),
                crate::store::shown(&listed_ns)
            )));
        }
        // Freed now; its charge (in `held`) is released later, never before.
        drop(listed_ns);
        let Some(entry) = entry else {
            return Err(EhError::not_found(match &at {
                SnapshotSelector::Id(id) => {
                    format!("snapshot {id} is not listed in namespace {ns}")
                }
                SnapshotSelector::LatestFull => format!("namespace {ns} lists no full snapshot"),
            }));
        };
        let dir = ns_dir.join("snapshots").join(&entry.snapshot_id);
        let ctx = Ctx {
            dir,
            namespace: ns.to_string(),
            snapshot_id: entry.snapshot_id.clone(),
            manifest_entry: Some(entry),
            digests: None,
            mode: Mode::DataDir,
            mapping: Mapping::VerityOnly,
            o,
        };
        drop(allowance);
        let kept = reservation.clone();
        let opened = open_snapshot(ctx, reservation);
        // The selected entry was dropped with `ctx` (and the namespace above): only now
        // is their charge released.
        kept.release_owned(held);
        opened
    }

    /// Maps without verity under the [`ImmutableDir`] contract. Still hashes the actual
    /// bytes (H) or measures them (V).
    pub fn open_dir_mapped(
        dir: ImmutableDir,
        expect: &ExpectedSnapshot,
        o: &ReadOnlyOptions,
    ) -> Result<Self, EhError> {
        open_bundle(&dir.path, expect, o, Mapping::Immutable)
    }

    /// A standalone v2 directory (`nodes.arrow`, `edges.arrow`, a `meta.json` with no
    /// marker or `format <= 2`, no `namespace`, no `csr`, no `graph.csr`), bound to the
    /// caller's namespace; Arrow rebuild. Refuses every v3 directory (O2).
    pub fn open_v2_snapshot_dir(
        dir: &Path,
        bind: &LegacyBinding,
        o: &ReadOnlyOptions,
    ) -> Result<Self, EhError> {
        validate_namespace(&bind.namespace)?;
        let reservation = Reservation::new(o.budget.clone());
        let snapshot_id = expected_id(dir, bind.snapshot_id.as_deref())?;
        let ctx = Ctx {
            dir: dir.to_path_buf(),
            namespace: bind.namespace.clone(),
            snapshot_id,
            manifest_entry: None,
            digests: bind.digests.clone(),
            mode: Mode::LegacyStandalone,
            mapping: Mapping::VerityOnly,
            o,
        };
        open_snapshot(ctx, reservation)
    }

    pub fn meta(&self) -> &SnapshotMetaFile {
        &self.meta
    }

    /// The decoded metadata as a shareable owner bound to the reservation it is
    /// charged to (a clone allocates nothing and keeps the budget reserved).
    pub fn meta_owner(&self) -> &Charged<SnapshotMetaFile> {
        &self.meta
    }

    /// The verified (or, for `open_v2_snapshot_dir`, caller-asserted) namespace.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    pub fn kind(&self) -> OpenKind {
        self.kind.clone()
    }

    /// [`SnapshotFiles::kind`] without the copy (a caller can size what it will
    /// copy, and charge it, before allocating).
    pub fn kind_ref(&self) -> &OpenKind {
        &self.kind
    }

    pub fn backing(&self) -> &SnapshotBacking {
        &self.backing
    }

    /// The reservation the backing holds; released when the last holder drops.
    pub fn reservation(&self) -> &Arc<Reservation> {
        &self.reservation
    }

    pub fn mapped_bytes(&self) -> u64 {
        self.reservation.mapped()
    }

    pub fn owned_bytes(&self) -> u64 {
        self.reservation.owned()
    }

    /// Split into parts (for a session base). Each part keeps the reservation alive on
    /// its own: the backing (and every owner inside it) and the metadata ([`Charged`])
    /// both hold it, so retaining any one of them and dropping the rest keeps the open's
    /// bytes reserved until that part is dropped too.
    pub fn into_parts(self) -> (SnapshotBacking, Charged<SnapshotMetaFile>, Arc<Reservation>) {
        (self.backing, self.meta, self.reservation)
    }
}

// ---------------------------------------------------------------------------
// The open

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mode {
    DataDir,
    Bundle,
    LegacyStandalone,
}

/// Which files may be mapped.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Mapping {
    /// Safe constructors: only fs-verity files.
    VerityOnly,
    /// `open_dir_mapped`: always (the `ImmutableDir` contract).
    Immutable,
}

struct Ctx<'o> {
    dir: PathBuf,
    namespace: String,
    snapshot_id: String,
    manifest_entry: Option<SnapshotMeta>,
    digests: Option<ExpectedDigests>,
    mode: Mode,
    mapping: Mapping,
    o: &'o ReadOnlyOptions,
}

/// Reader buffers of one open: two Arrow footers and four messages (each <= 64 KiB,
/// 2.6), one 1 MiB streaming buffer and the digest state.
const TRANSIENT_BYTES: u64 = 6 * (64 << 10) + (1 << 20) + (64 << 10);
/// The streaming chunk for `pread` CRC, digest and page-verification passes.
const STREAM_CHUNK: usize = 1 << 20;
/// Reader slack reserved beside an admitted `meta.json`.
const META_SLACK: u64 = 64 << 10;
/// Held from the end of the `meta.json` decode (whose own error envelope is released
/// when it returns) through the post-decode identity, binding and CSR-support checks:
/// every error those build quotes untrusted values through `store::shown` and names
/// only the (grammar-bounded) snapshot id, never a path, so the decoder's text bound
/// [`META_ERROR_TEXT_MAX`], four copies live at once, covers them (codex review r4, P1).
const POST_DECODE_ERROR_RESERVE: u64 = 4 * META_ERROR_TEXT_MAX;

fn open_bundle(
    dir: &Path,
    expect: &ExpectedSnapshot,
    o: &ReadOnlyOptions,
    mapping: Mapping,
) -> Result<SnapshotFiles, EhError> {
    if expect.namespace.is_empty() {
        return Err(EhError::invalid("ExpectedSnapshot.namespace is required"));
    }
    validate_namespace(&expect.namespace)?;
    if matches!(o.verify, VerifyLevel::Structural) && expect.digests.is_none() {
        return Err(structural_needs_digests());
    }
    let reservation = Reservation::new(o.budget.clone());
    let snapshot_id = expected_id(dir, expect.snapshot_id.as_deref())?;
    let ctx = Ctx {
        dir: dir.to_path_buf(),
        namespace: expect.namespace.clone(),
        snapshot_id,
        manifest_entry: None,
        digests: expect.digests.clone(),
        mode: Mode::Bundle,
        mapping,
        o,
    };
    open_snapshot(ctx, reservation)
}

fn structural_needs_digests() -> EhError {
    EhError::invalid(
        "VerifyLevel::Structural requires authenticated expect.digests; untrusted snapshots always get Full",
    )
}

fn check_id_grammar(id: &str) -> Result<(), EhError> {
    if snapshot_id_parts(id).is_none() {
        return Err(EhError::invalid(format!(
            "{id:?} is not a snapshot id (snap-<graph_version>-<n>)"
        )));
    }
    Ok(())
}

/// The expected snapshot id: given, or the directory name; and the directory name
/// must equal it (step 1).
fn expected_id(dir: &Path, given: Option<&str>) -> Result<String, EhError> {
    let canonical = fs::canonicalize(dir).map_err(|err| {
        EhError::not_found(format!("snapshot directory {}: {err}", dir.display()))
    })?;
    let name = canonical
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| EhError::invalid(format!("{} has no usable directory name", dir.display())))?
        .to_string();
    let id = given.map(str::to_string).unwrap_or_else(|| name.clone());
    check_id_grammar(&id)?;
    if name != id {
        return Err(identity(&id, format!("its directory is named {name:?}")));
    }
    Ok(id)
}

/// Refuse a directory holding `RESTORE_INCOMPLETE` in any form (file, directory,
/// symlink — dangling or not); an error checking for it is returned, never read as
/// "absent".
fn refuse_restore_incomplete(dir: &Path) -> Result<(), EhError> {
    if crate::store::restore_marker_present(dir)? {
        return Err(EhError::unavailable(format!(
            "{} holds {RESTORE_INCOMPLETE}: a restore into it did not finish; refusing to open",
            dir.display()
        )));
    }
    Ok(())
}

/// Whether `dir` holds a `graph.csr` entry of any kind (file, directory, symlink —
/// dangling or not), by `symlink_metadata`: only `NotFound` means absent; any other
/// error refuses the open (it is never read as "absent", which would let a v3
/// directory take the v2 path).
fn csr_entry_present(dir: &Path) -> Result<bool, EhError> {
    let path = dir.join("graph.csr");
    match fs::symlink_metadata(&path) {
        Ok(_) => Ok(true),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(EhError::unavailable(format!(
            "could not check for {}: {err}; refusing to open",
            path.display()
        ))),
    }
}

fn identity(snapshot: &str, detail: impl std::fmt::Display) -> EhError {
    EhError::unavailable(format!(
        "snapshot {snapshot} does not match its expected identity: {detail}"
    ))
}

fn damaged(snapshot: &str, detail: impl std::fmt::Display) -> EhError {
    EhError::unavailable(format!("snapshot {snapshot} is damaged: {detail}"))
}

enum OpenFail {
    Missing,
    Error(EhError),
}

/// `O_RDONLY | O_CLOEXEC | O_NONBLOCK`, then `fstat` as a regular file.
fn open_regular(path: &Path) -> Result<(File, u64), OpenFail> {
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options.open(path).map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound {
            OpenFail::Missing
        } else {
            OpenFail::Error(EhError::unavailable(format!(
                "could not open {}: {err}",
                path.display()
            )))
        }
    })?;
    let stat = file.metadata().map_err(|err| {
        OpenFail::Error(EhError::unavailable(format!(
            "could not stat {}: {err}",
            path.display()
        )))
    })?;
    if !stat.is_file() {
        return Err(OpenFail::Error(EhError::unavailable(format!(
            "{} is not a regular file; refusing to open it",
            path.display()
        ))));
    }
    Ok((file, stat.len()))
}

fn open_data_file(ctx: &Ctx<'_>, name: &str) -> Result<(File, u64), EhError> {
    open_regular(&ctx.dir.join(name)).map_err(|err| match err {
        OpenFail::Missing => damaged(&ctx.snapshot_id, format!("{name} is missing")),
        OpenFail::Error(err) => err,
    })
}

fn open_snapshot(ctx: Ctx<'_>, reservation: Arc<Reservation>) -> Result<SnapshotFiles, EhError> {
    let opened = open_snapshot_steps(ctx, reservation);
    // What the caller does with the files (for `ReadOnlySnapshot`, the session graph)
    // is timed apart from the open's own steps (`open_timing`, benchmarks only).
    enter(OpenPhase::AfterFiles);
    opened
}

fn open_snapshot_steps(
    ctx: Ctx<'_>,
    reservation: Arc<Reservation>,
) -> Result<SnapshotFiles, EhError> {
    let id = ctx.snapshot_id.clone();
    // Step 1: identity.
    let canonical = fs::canonicalize(&ctx.dir).map_err(|err| {
        EhError::not_found(format!("snapshot directory {}: {err}", ctx.dir.display()))
    })?;
    if ctx.mode != Mode::DataDir {
        refuse_restore_incomplete(&canonical)?;
    }
    if canonical.file_name().and_then(|n| n.to_str()) != Some(id.as_str()) {
        return Err(identity(&id, "the directory name differs"));
    }
    let csr_present = csr_entry_present(&ctx.dir)?;
    if ctx.mode == Mode::LegacyStandalone && csr_present {
        return Err(EhError::invalid(format!(
            "{} holds graph.csr: it is not a v2 snapshot directory (open it with open_dir)",
            ctx.dir.display()
        )));
    }

    // Step 2: meta.json (admission, budgeted decode, section-4 rules, binding).
    enter(OpenPhase::Meta);
    let meta = read_meta(&ctx, &reservation)?;
    // Post-decode checks: no copy of the decoded value (the `csr` block is borrowed,
    // never cloned) and their errors are formatted under a fixed allowance, released
    // before any later step reserves (codex review r4, P1).
    let allowance = Transient::reserve(
        &reservation,
        POST_DECODE_ERROR_RESERVE,
        "checking meta.json",
    )?;
    if meta.snapshot_id != id {
        return Err(identity(
            &id,
            format!(
                "meta.json names snapshot {}",
                crate::store::shown(&meta.snapshot_id)
            ),
        ));
    }
    if let Some(entry) = &ctx.manifest_entry {
        if !meta.matches_entry(entry) {
            return Err(damaged(&id, "meta.json differs from its manifest entry"));
        }
    }
    if let Some(ns) = &meta.namespace {
        if *ns != ctx.namespace {
            return Err(identity(
                &id,
                format!(
                    "it belongs to namespace {}, not {:?}",
                    crate::store::shown(ns),
                    ctx.namespace
                ),
            ));
        }
    }
    if let Some(digests) = &ctx.digests {
        check_expected_against_meta(&id, digests, meta.csr.as_ref())?;
    }

    // Step 3: v2 → LegacyOwned.
    let Some(csr_meta) = meta.csr.as_ref() else {
        if csr_present {
            return Err(damaged(&id, "a v2 meta.json beside a graph.csr"));
        }
        if ctx.mode == Mode::Bundle && ctx.digests.is_none() {
            return Err(EhError::invalid(format!(
                "snapshot {id} is a v2 snapshot (no graph.csr). Open it with open_v2_snapshot_dir and a caller \
                 namespace binding, or pass authenticated expect.digests"
            )));
        }
        drop(allowance);
        enter(OpenPhase::Rebuild);
        let (nodes, edges, rows_charged) = legacy_rebuild(&ctx, &meta, &reservation)?;
        return Ok(SnapshotFiles {
            backing: SnapshotBacking::LegacyOwned {
                nodes: Charged::new(nodes, reservation.clone()),
                edges: Charged::new(edges, reservation.clone()),
                reservation: reservation.clone(),
                admission: LegacyAdmission::Soft,
                rows_charged,
            },
            meta: Charged::new(meta, reservation.clone()),
            namespace: ctx.namespace,
            kind: OpenKind::ArrowRebuild {
                reason: RebuildReason::V2Snapshot,
            },
            reservation,
        });
    };
    if ctx.mode == Mode::LegacyStandalone {
        return Err(EhError::invalid(format!(
            "snapshot {id} is a v3 snapshot (meta.json format {}): open_v2_snapshot_dir refuses it; use open_dir",
            meta.format
        )));
    }

    // Step 4 begins with the CSR-support check, still under the allowance: an
    // unsupported (possibly huge) `digest_alg` is quoted through `shown`, never copied.
    let unsupported = check_csr_supported(&id, csr_meta).err().map(|detail| {
        EhError::unavailable(format!(
            "snapshot {id} is unsupported by this build: {detail}"
        ))
    });
    drop(allowance);

    // Steps 4-10.
    let opened = match unsupported {
        Some(err) => Err(Fail::Csr(err)),
        None => open_v3(&ctx, &meta, csr_meta, &reservation),
    };
    match opened {
        Ok((backing, kind)) => Ok(SnapshotFiles {
            backing,
            meta: Charged::new(meta, reservation.clone()),
            namespace: ctx.namespace,
            kind,
            reservation,
        }),
        Err(Fail::Fatal(err)) => Err(err),
        Err(Fail::Csr(err)) if ctx.o.csr == CsrPolicy::Strict => Err(err),
        Err(Fail::Csr(err)) => {
            // A v3 snapshot keeps the hard budget of O8 on the fallback too: every
            // allocation of the rebuild is charged before it is made (no soft factor).
            enter(OpenPhase::Rebuild);
            let (nodes, edges, rows_charged) =
                v3_arrow_rebuild(&ctx, &meta, &reservation, csr_meta)?;
            Ok(SnapshotFiles {
                backing: SnapshotBacking::LegacyOwned {
                    nodes: Charged::new(nodes, reservation.clone()),
                    edges: Charged::new(edges, reservation.clone()),
                    reservation: reservation.clone(),
                    admission: LegacyAdmission::Hard,
                    rows_charged,
                },
                meta: Charged::new(meta, reservation.clone()),
                namespace: ctx.namespace,
                kind: OpenKind::ArrowRebuild {
                    reason: RebuildReason::CsrRefused(err.message),
                },
                reservation,
            })
        }
    }
}

/// Step 0/2: admit, read and decode `meta.json`.
fn read_meta(ctx: &Ctx<'_>, reservation: &Reservation) -> Result<SnapshotMetaFile, EhError> {
    let path = ctx.dir.join("meta.json");
    let (file, len) = open_regular(&path).map_err(|err| match err {
        OpenFail::Missing => damaged(&ctx.snapshot_id, "meta.json is missing"),
        OpenFail::Error(err) => err,
    })?;
    if let Some(limit) = ctx.o.metadata.max_meta_bytes {
        if len > limit {
            return Err(EhError::new(
                ErrorCode::MemoryBudgetExceeded,
                format!(
                    "snapshot metadata is {len} bytes, above ReadOnlyOptions.metadata.max_meta_bytes ({limit})"
                ),
            ));
        }
    }
    let len_usize =
        usize::try_from(len).map_err(|_| damaged(&ctx.snapshot_id, "meta.json is too large"))?;
    let _buffer = Transient::reserve(
        reservation,
        len.saturating_add(META_SLACK),
        "reading meta.json",
    )?;
    let what = format!("snapshot {} meta.json", ctx.snapshot_id);
    let bytes = HeapFile::read_from(&file, len_usize, &what)?;
    decode_meta_json(bytes.bytes(), &path, reservation)
}

fn check_expected_against_meta(
    id: &str,
    digests: &ExpectedDigests,
    csr: Option<&CsrMeta>,
) -> Result<(), EhError> {
    let Some(csr) = csr else {
        if digests.csr.is_some() {
            return Err(identity(
                id,
                "expect.digests names a graph.csr but the snapshot is v2",
            ));
        }
        return Ok(());
    };
    let Some(expected_csr) = digests.csr else {
        return Err(EhError::invalid(format!(
            "snapshot {id} is v3: expect.digests.csr is required"
        )));
    };
    for (name, want, have) in [
        ("nodes.arrow", digests.nodes, &csr.nodes_digest),
        ("edges.arrow", digests.edges, &csr.edges_digest),
        ("graph.csr", expected_csr, &csr.csr_digest),
    ] {
        if parse_hex_digest(have) != Some(want) {
            return Err(identity(
                id,
                format!("{name} digest differs from expect.digests"),
            ));
        }
    }
    Ok(())
}

/// A failure of steps 4-10: `Csr` failures may fall back under `FallbackToArrow`;
/// everything else (identity, budget, I/O) is always returned.
enum Fail {
    Fatal(EhError),
    Csr(EhError),
}

impl From<EhError> for Fail {
    fn from(err: EhError) -> Self {
        Fail::Fatal(err)
    }
}

/// Which profile this open runs.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Profile {
    Verity,
    Hash,
}

fn open_v3(
    ctx: &Ctx<'_>,
    meta: &SnapshotMetaFile,
    csr_meta: &CsrMeta,
    reservation: &Arc<Reservation>,
) -> Result<(SnapshotBacking, OpenKind), Fail> {
    // `check_csr_supported` already ran in `open_snapshot`, under the post-decode
    // error allowance.
    enter(OpenPhase::Header);
    let id = ctx.snapshot_id.as_str();
    let meta_digest = |hex_text: &str, name: &str| {
        parse_hex_digest(hex_text).ok_or_else(|| damaged(id, format!("{name} digest is not hex")))
    };
    let want_nodes = meta_digest(&csr_meta.nodes_digest, "nodes")?;
    let want_edges = meta_digest(&csr_meta.edges_digest, "edges")?;
    let want_csr = meta_digest(&csr_meta.csr_digest, "csr")?;

    // Step 4: open + fstat, sizes, header + table by pread, D_bound.
    let (nodes_file, nodes_len) = open_data_file(ctx, "nodes.arrow")?;
    let (edges_file, edges_len) = open_data_file(ctx, "edges.arrow")?;
    let (csr_file, csr_len) = match open_regular(&ctx.dir.join("graph.csr")) {
        Ok(v) => v,
        Err(OpenFail::Missing) => {
            return Err(Fail::Csr(damaged(id, "graph.csr is listed but missing")))
        }
        Err(OpenFail::Error(err)) => return Err(Fail::Fatal(err)),
    };
    let arrow_sum = nodes_len
        .checked_add(edges_len)
        .ok_or_else(|| damaged(id, "Arrow sizes overflow"))?;
    if arrow_sum != meta.bytes {
        return Err(Fail::Fatal(damaged(
            id,
            format!(
                "nodes.arrow + edges.arrow are {arrow_sum} bytes, meta.json records {}",
                meta.bytes
            ),
        )));
    }
    if csr_len != csr_meta.bytes {
        return Err(Fail::Csr(damaged(
            id,
            format!(
                "graph.csr is {csr_len} bytes, meta.json records {}",
                csr_meta.bytes
            ),
        )));
    }
    let nodes_what = format!("snapshot {id} nodes.arrow");
    let edges_what = format!("snapshot {id} edges.arrow");
    let csr_what = format!("snapshot {id} graph.csr");
    let nodes_src = FileSource {
        file: &nodes_file,
        len: nodes_len,
        what: &nodes_what,
    };
    let edges_src = FileSource {
        file: &edges_file,
        len: edges_len,
        what: &edges_what,
    };
    let csr_src = FileSource {
        file: &csr_file,
        len: csr_len,
        what: &csr_what,
    };
    let head = read_head(&csr_src).map_err(|err| Fail::Csr(err.into_eh(id)))?;
    if head.header.nodes_arrow_len != nodes_len || head.header.edges_arrow_len != edges_len {
        return Err(Fail::Csr(damaged(
            id,
            "graph.csr records other Arrow file sizes",
        )));
    }
    check_arrow_trailer(&nodes_src, id, "nodes.arrow")?;
    check_arrow_trailer(&edges_src, id, "edges.arrow")?;

    // Profile: V if all three fds have fs-verity (Auto), else H.
    let verity = |file: &File| crate::sys::is_verity(file).unwrap_or(false);
    let all_verity = verity(&nodes_file) && verity(&edges_file) && verity(&csr_file);
    let profile = match ctx.o.integrity {
        Integrity::Auto if all_verity => Profile::Verity,
        Integrity::Auto | Integrity::Hash => Profile::Hash,
        Integrity::Verity if all_verity => Profile::Verity,
        Integrity::Verity => {
            return Err(Fail::Fatal(EhError::unavailable(format!(
                "snapshot {id}: Integrity::Verity requires fs-verity on nodes.arrow, edges.arrow and graph.csr"
            ))))
        }
    };
    let mapped = profile == Profile::Verity || ctx.mapping == Mapping::Immutable;

    // Step 5: reserve before any further read or map. Sizes are summed with checked
    // arithmetic (an overflow is a validation error, never a wrapped reservation); the
    // file reservation is released again if any later step fails.
    let file_lens = [nodes_len, edges_len, csr_len];
    let files_reserved = if mapped {
        let total = checked_total(id, "the mapped file sizes", file_lens)?;
        if !reservation.try_mapped(total) {
            return Err(Fail::Fatal(over_budget(
                &format!("mapping snapshot {id}"),
                total,
                "max_mapped",
            )));
        }
        Pending {
            res: &**reservation,
            mapped: total,
            owned: 0,
        }
    } else {
        let total = checked_total(
            id,
            "the heap file sizes",
            file_lens.map(HeapFile::reserved_len),
        )?;
        if !reservation.try_owned(total) {
            return Err(Fail::Fatal(over_budget(
                &format!("reading snapshot {id} into memory"),
                total,
                "max_owned",
            )));
        }
        Pending {
            res: &**reservation,
            mapped: 0,
            owned: total,
        }
    };
    // `Rebuild` reserves the rest of its work (the owned graph, arrow-ipc's buffers,
    // the CSR build and its serialization) step by step in `compare_rebuild`, each
    // charge before its allocation: no heuristic factor, a hard bound (O8).
    let scratch = match ctx.o.verify {
        VerifyLevel::Full | VerifyLevel::Rebuild => full_scratch_bytes(head.dangling_bound()),
        VerifyLevel::Structural => 0,
    };
    let _transient = Transient::reserve(
        reservation,
        TRANSIENT_BYTES.saturating_add(scratch),
        &format!("validating snapshot {id}"),
    )?;

    // Step 6: digests of the actual bytes.
    enter(OpenPhase::Digest);
    let mut chunk = vec![0u8; STREAM_CHUNK];
    let mut heap: Option<[HeapFile; 3]> = None;
    let have: [[u8; 32]; 3] = match profile {
        Profile::Verity => {
            let measure = |file: &File, name: &str| -> Result<[u8; 32], EhError> {
                crate::sys::measure_verity(file)
                    .map_err(|err| {
                        damaged(id, format!("{name}: FS_IOC_MEASURE_VERITY failed: {err}"))
                    })?
                    .ok_or_else(|| {
                        damaged(id, format!("{name}: fs-verity digest is not SHA-256/4K"))
                    })
            };
            [
                measure(&nodes_file, "nodes.arrow")?,
                measure(&edges_file, "edges.arrow")?,
                measure(&csr_file, "graph.csr")?,
            ]
        }
        Profile::Hash if mapped => [
            digest_source(&nodes_src, &mut chunk)?,
            digest_source(&edges_src, &mut chunk)?,
            digest_source(&csr_src, &mut chunk)?,
        ],
        Profile::Hash => {
            let read = |file: &File, len: u64, what: &str| -> Result<HeapFile, EhError> {
                let len = usize::try_from(len).map_err(|_| damaged(id, "file too large"))?;
                HeapFile::read_from(file, len, what)
            };
            enter(OpenPhase::Read);
            let files = [
                read(&nodes_file, nodes_len, &nodes_what)?,
                read(&edges_file, edges_len, &edges_what)?,
                read(&csr_file, csr_len, &csr_what)?,
            ];
            enter(OpenPhase::Digest);
            let digests = [
                fsverity_digest(files[0].bytes()),
                fsverity_digest(files[1].bytes()),
                fsverity_digest(files[2].bytes()),
            ];
            heap = Some(files);
            digests
        }
    };
    for (name, have, want) in [
        ("nodes.arrow", have[0], want_nodes),
        ("edges.arrow", have[1], want_edges),
        ("graph.csr", have[2], want_csr),
    ] {
        if have != want {
            return Err(Fail::Fatal(identity(
                id,
                format!(
                    "the digest of {name} ({}) differs from meta.json ({})",
                    hex(&have),
                    hex(&want)
                ),
            )));
        }
    }
    if let Some(digests) = &ctx.digests {
        if have[0] != digests.nodes || have[1] != digests.edges || Some(have[2]) != digests.csr {
            return Err(Fail::Fatal(identity(
                id,
                "the file digests differ from expect.digests",
            )));
        }
    }
    if head.header.nodes_arrow_digest != have[0] || head.header.edges_arrow_digest != have[1] {
        return Err(Fail::Csr(damaged(
            id,
            "graph.csr records other Arrow digests",
        )));
    }

    // Step 7: pre-map validation by pread (V, H-Mapped) or on the heap images.
    enter(OpenPhase::Crc);
    let (nodes_layout, edges_layout) = match &heap {
        Some([n, e, c]) => {
            verify_sections(&Mem(c.bytes()), &head, &mut [])
                .map_err(|err| Fail::Csr(err.into_eh(id)))?;
            enter(OpenPhase::ArrowStructure);
            (
                parse_arrow(&Mem(n.bytes()), TableKind::Nodes, id)?,
                parse_arrow(&Mem(e.bytes()), TableKind::Edges, id)?,
            )
        }
        None => {
            verify_sections(&csr_src, &head, &mut chunk)
                .map_err(|err| Fail::Csr(err.into_eh(id)))?;
            enter(OpenPhase::ArrowStructure);
            let n = parse_arrow(&nodes_src, TableKind::Nodes, id)?;
            let e = parse_arrow(&edges_src, TableKind::Edges, id)?;
            if ctx.o.verify != VerifyLevel::Structural {
                // Read the Full columns now so the kernel verifies those pages before
                // anything is mapped: a bad page is EIO here, not SIGBUS later.
                enter(OpenPhase::PageVerify);
                for (src, layout) in [(&nodes_src, &n), (&edges_src, &e)] {
                    for range in layout.full_ranges() {
                        for_each_chunk(src, range, &mut chunk, |_| Ok(()))?;
                    }
                }
            }
            (n, e)
        }
    };
    drop(chunk);

    // Step 8: map, only after 6-7 succeeded.
    enter(OpenPhase::MapBind);
    let to_bytes = |file: &File,
                    len: u64,
                    idx: usize,
                    heap: &mut Option<[HeapFile; 3]>|
     -> Result<SnapshotBytes, EhError> {
        // Each file holds the reservation itself, so no clone of its bytes (a
        // `SnapshotBytes`, `ArrowView` or `CsrLayout`) can outlive the charge.
        if let Some(files) = heap.as_mut() {
            let taken = std::mem::replace(&mut files[idx], HeapFile::from_bytes(&[]));
            return Ok(SnapshotBytes::Heap(Arc::new(
                taken.held_by(reservation.clone()),
            )));
        }
        let proof = if profile == Profile::Verity {
            MapProof::Verity
        } else {
            MapProof::Immutable
        };
        let len = usize::try_from(len).map_err(|_| damaged(id, "file too large to map"))?;
        Ok(SnapshotBytes::Map(Arc::new(MappedFile::map(
            file,
            len,
            proof,
            reservation.clone(),
        )?)))
    };
    let nodes_bytes = to_bytes(&nodes_file, nodes_len, 0, &mut heap)?;
    let edges_bytes = to_bytes(&edges_file, edges_len, 1, &mut heap)?;
    let csr_bytes = to_bytes(&csr_file, csr_len, 2, &mut heap)?;
    let nodes = ArrowView::from_layout(nodes_layout, nodes_bytes, id);
    let edges = ArrowView::from_layout(edges_layout, edges_bytes, id);

    // Step 9: binding of the header and the Arrow row counts to meta.json. Endian-
    // neutral (the head is decoded `from_le_bytes`), so it runs before the native-view
    // decision of `from_verified`: a big-endian host classifies an identity mismatch
    // (fatal, never a fallback) and header damage exactly as a little-endian one, and
    // only a snapshot that passes them is refused as `Unsupported` there.
    check_binding(ctx, meta, &head, &nodes, &edges)?;
    let csr = CsrLayout::from_verified(csr_bytes, head.clone(), id)
        .map_err(|err| Fail::Csr(err.into_eh(id)))?;

    // Step 10: the verify level.
    enter(OpenPhase::Invariants);
    match ctx.o.verify {
        VerifyLevel::Structural => {}
        VerifyLevel::Full => validate_full(&csr, &nodes, &edges).map_err(Fail::Csr)?,
        VerifyLevel::Rebuild => {
            validate_full(&csr, &nodes, &edges).map_err(Fail::Csr)?;
            enter(OpenPhase::RebuildCompare);
            compare_rebuild(ctx, &head, &csr, &nodes, &edges, reservation)?;
        }
    }
    let views = Views {
        csr,
        nodes,
        edges,
        reservation: reservation.clone(),
    };
    // Success: the file bytes stay reserved until the last holder of the views drops.
    files_reserved.keep();
    Ok(if mapped {
        (
            SnapshotBacking::Mapped(views),
            OpenKind::Mapped {
                verity: profile == Profile::Verity,
            },
        )
    } else {
        (SnapshotBacking::Heap(views), OpenKind::Heap)
    })
}

fn parse_arrow(src: &dyn ReadAt, kind: TableKind, id: &str) -> Result<ArrowLayout, Fail> {
    ArrowLayout::parse(src, kind)
        .map_err(|detail| Fail::Csr(damaged(id, format!("{}: {detail}", kind.file_name()))))
}

/// The 10-byte Arrow trailer (`footer_len`, `ARROW1`) by `pread` into a stack buffer:
/// `footer_len <= 64 KiB` before anything is allocated for it (step 4, 2.6).
fn check_arrow_trailer(src: &FileSource<'_>, id: &str, name: &str) -> Result<(), Fail> {
    if src.len < 10 + 8 {
        return Err(Fail::Csr(damaged(
            id,
            format!("{name} is too short for an Arrow file"),
        )));
    }
    let mut trailer = [0u8; 10];
    src.read_exact_at(&mut trailer, src.len - 10)?;
    if &trailer[4..] != b"ARROW1" {
        return Err(Fail::Csr(damaged(id, format!("{name} has a bad trailer"))));
    }
    let footer = i32::from_le_bytes(trailer[..4].try_into().expect("4 bytes"));
    if footer <= 0 || footer > 64 << 10 || footer as u64 + 18 > src.len {
        return Err(Fail::Csr(damaged(
            id,
            format!("{name} footer length {footer} is out of range"),
        )));
    }
    Ok(())
}

fn check_binding(
    ctx: &Ctx<'_>,
    meta: &SnapshotMetaFile,
    head: &CsrHead,
    nodes: &ArrowView,
    edges: &ArrowView,
) -> Result<(), Fail> {
    let id = ctx.snapshot_id.as_str();
    let h = &head.header;
    if h.namespace != ctx.namespace || h.snapshot_id != id {
        return Err(Fail::Fatal(identity(
            id,
            format!(
                "graph.csr names {}/{}",
                crate::store::shown(&h.namespace),
                crate::store::shown(&h.snapshot_id)
            ),
        )));
    }
    if h.graph_version != meta.graph_version
        || h.node_count != meta.nodes
        || h.edge_count != meta.edges
    {
        return Err(Fail::Csr(damaged(
            id,
            "the graph.csr header differs from meta.json",
        )));
    }
    if nodes.rows() as u64 != meta.nodes || edges.rows() as u64 != meta.edges {
        return Err(Fail::Csr(damaged(
            id,
            "the Arrow row counts differ from meta.json",
        )));
    }
    Ok(())
}

/// `VerifyLevel::Rebuild`: decode the Arrow files into an owned graph, cross-check
/// every row against arrow-ipc's own reader, rebuild `graph.csr` and compare it byte
/// for byte.
///
/// Hard-bounded like the v3 fallback (O8, 5.2 step 5): every allocation is charged to
/// the reservation **before** it is made, and every charge is released when this
/// returns (the result is discarded; only the views are kept):
///
/// 1. the rows, through the budgeted row decoder of [`v3_arrow_rebuild`] (strings,
///    `Vec` growth, `props_json` through the budgeted `PropValue` visitors with
///    serde_json's scratch reserved first): compact high-expansion properties are
///    refused with `MEMORY_BUDGET_EXCEEDED` as they grow, never decoded uncharged;
/// 2. arrow-ipc's reader for the cross-check, one table at a time: its block copy (at
///    most the file size) plus [`IPC_CHECK_SLACK`]; it compares columns in place and
///    allocates no row values;
/// 3. [`CsrBuild::from_source`] at [`build_heap_bound`], then the exact
///    [`serialized_len`] of [`write_csr`]'s output.
fn compare_rebuild(
    ctx: &Ctx<'_>,
    head: &CsrHead,
    csr: &CsrLayout,
    nodes: &ArrowView,
    edges: &ArrowView,
    reservation: &Reservation,
) -> Result<(), Fail> {
    let id = ctx.snapshot_id.as_str();
    let what = format!("rebuilding graph.csr of snapshot {id} (VerifyLevel::Rebuild)");
    // Declared before the rows: released only after they are freed.
    let mut rows_held = Transient {
        res: reservation,
        bytes: 0,
    };
    let (owned_nodes, owned_edges, charged) = decode_rows(id, nodes, edges, reservation, &what)?;
    rows_held.bytes = charged;

    // Independent cross-check of the fixed-schema reader by arrow-ipc's reader.
    for kind in [TableKind::Nodes, TableKind::Edges] {
        let view = if kind == TableKind::Nodes {
            nodes
        } else {
            edges
        };
        let bytes = view.bytes().bytes();
        let need = (bytes.len() as u64).saturating_add(IPC_CHECK_SLACK);
        let _ipc = Transient::reserve(reservation, need, &what)?;
        let mismatch = match kind {
            TableKind::Nodes => ipc_node_mismatch(bytes, &owned_nodes, |row| nodes.props_json(row)),
            TableKind::Edges => ipc_edge_mismatch(bytes, &owned_edges, |row| edges.props_json(row)),
        }
        .map_err(|err| {
            Fail::Csr(damaged(
                id,
                format!("{}: {}", kind.file_name(), err.message),
            ))
        })?;
        if let Some(row) = mismatch {
            return Err(Fail::Csr(damaged(
                id,
                format!(
                    "{} row {row} differs from the arrow-ipc decode",
                    kind.file_name()
                ),
            )));
        }
    }

    let source = SliceSource {
        nodes: &owned_nodes,
        edges: &owned_edges,
    };
    let bound = build_heap_bound(owned_nodes.len() as u64, owned_edges.len() as u64)
        .ok_or_else(|| Fail::Csr(damaged(id, "the CSR build size overflows u64")))?;
    let _build_held = Transient::reserve(reservation, bound, &what)?;
    let build = CsrBuild::from_source(&source).map_err(Fail::Csr)?;
    let out_len = serialized_len(&build).map_err(Fail::Csr)?;
    let _out_held = Transient::reserve(reservation, out_len, &what)?;
    let rebuilt = write_csr(
        &build,
        &CsrIdentity {
            graph_version: head.header.graph_version,
            snapshot_id: &head.header.snapshot_id,
            namespace: &head.header.namespace,
            nodes_arrow_len: head.header.nodes_arrow_len,
            edges_arrow_len: head.header.edges_arrow_len,
            nodes_arrow_digest: head.header.nodes_arrow_digest,
            edges_arrow_digest: head.header.edges_arrow_digest,
        },
    )
    .map_err(Fail::Csr)?;
    if rebuilt != csr.bytes().bytes() {
        return Err(Fail::Csr(damaged(
            id,
            "graph.csr differs from a rebuild of the Arrow files",
        )));
    }
    Ok(())
}

/// The fallback rebuild of a **v3** snapshot whose `graph.csr` was refused under
/// [`CsrPolicy::FallbackToArrow`] (O2). Unlike the v2 path this is hard-bounded (O8):
///
/// 1. both Arrow files are reserved at their rounded heap size before reading, read
///    once into exact-size buffers, and their fs-verity digests must equal
///    `meta.json` (and `expect.digests`): no fallback onto unverified bytes;
/// 2. the fixed-schema Arrow reader (2.6) checks the structure, never `FileDecoder`;
/// 3. every row is decoded with each allocation charged to the reservation **before**
///    it is made: strings, the `Vec<Node>`/`Vec<Edge>` growth, and `props_json`
///    through the budgeted `PropValue` visitors (nested values included), with
///    serde_json's string scratch for each `props_json` reserved first. A charge that
///    does not fit refuses the open with `MEMORY_BUDGET_EXCEEDED`;
/// 4. the file images are released after the build; the decoded graph stays charged,
///    and the exact bytes charged for it are returned with it (the backing's
///    `rows_charged`).
fn v3_arrow_rebuild(
    ctx: &Ctx<'_>,
    meta: &SnapshotMetaFile,
    reservation: &Reservation,
    csr: &CsrMeta,
) -> Result<(Vec<Node>, Vec<Edge>, u64), EhError> {
    let id = ctx.snapshot_id.as_str();
    let (nodes_file, nodes_len) = open_data_file(ctx, "nodes.arrow")?;
    let (edges_file, edges_len) = open_data_file(ctx, "edges.arrow")?;
    let sum = checked_total(id, "the Arrow sizes", [nodes_len, edges_len])?;
    if sum != meta.bytes {
        return Err(damaged(
            id,
            format!(
                "nodes.arrow + edges.arrow are {sum} bytes, meta.json records {}",
                meta.bytes
            ),
        ));
    }
    let images = checked_total(
        id,
        "the Arrow image sizes",
        [
            HeapFile::reserved_len(nodes_len),
            HeapFile::reserved_len(edges_len),
        ],
    )?;
    let transient = checked_total(id, "the rebuild buffers", [images, TRANSIENT_BYTES])?;
    let _images = Transient::reserve(
        reservation,
        transient,
        &format!("rebuilding snapshot {id} from Arrow"),
    )?;
    let read = |file: &File, len: u64, name: &str| -> Result<HeapFile, EhError> {
        let len = usize::try_from(len).map_err(|_| damaged(id, format!("{name} is too large")))?;
        HeapFile::read_from(file, len, &format!("snapshot {id} {name}"))
    };
    let nodes_bytes = read(&nodes_file, nodes_len, "nodes.arrow")?;
    let edges_bytes = read(&edges_file, edges_len, "edges.arrow")?;
    let have_nodes = fsverity_digest(nodes_bytes.bytes());
    let have_edges = fsverity_digest(edges_bytes.bytes());
    if parse_hex_digest(&csr.nodes_digest) != Some(have_nodes)
        || parse_hex_digest(&csr.edges_digest) != Some(have_edges)
    {
        return Err(identity(
            id,
            "the Arrow digests differ from meta.json; no fallback",
        ));
    }
    if let Some(digests) = &ctx.digests {
        if digests.nodes != have_nodes || digests.edges != have_edges {
            return Err(identity(
                id,
                "the Arrow digests differ from the expected digests",
            ));
        }
    }
    let view = |bytes: HeapFile, kind: TableKind| -> Result<ArrowView, EhError> {
        let layout = ArrowLayout::parse(&Mem(bytes.bytes()), kind)
            .map_err(|detail| damaged(id, format!("{}: {detail}", kind.file_name())))?;
        Ok(ArrowView::from_layout(
            layout,
            SnapshotBytes::Heap(Arc::new(bytes)),
            id,
        ))
    };
    let nodes_view = view(nodes_bytes, TableKind::Nodes)?;
    let edges_view = view(edges_bytes, TableKind::Edges)?;
    if nodes_view.rows() as u64 != meta.nodes || edges_view.rows() as u64 != meta.edges {
        return Err(damaged(id, "the Arrow row counts differ from meta.json"));
    }
    // The decoded graph stays charged: the backing keeps it.
    match decode_rows(
        id,
        &nodes_view,
        &edges_view,
        reservation,
        &format!("rebuilding snapshot {id} from Arrow"),
    ) {
        Ok((nodes, edges, charged)) => Ok((nodes, edges, charged)),
        Err(Fail::Fatal(err) | Fail::Csr(err)) => Err(err),
    }
}

/// Every row of both views as owned values, each allocation charged to `reservation`
/// before it is made ([`Rows`], [`charged_push`]). On success the rows and the bytes
/// charged for them are returned (the caller keeps or releases that charge); on failure
/// everything decoded so far is freed and its charge released: a charge that does not
/// fit is `Fail::Fatal(MEMORY_BUDGET_EXCEEDED)` (admission, never a fallback), damaged
/// bytes are `Fail::Csr`.
fn decode_rows(
    id: &str,
    nodes_view: &ArrowView,
    edges_view: &ArrowView,
    reservation: &Reservation,
    what: &str,
) -> Result<(Vec<Node>, Vec<Edge>, u64), Fail> {
    let budget = DecodeBudget::new(reservation);
    let rows = Rows {
        id,
        budget: &budget,
        reservation,
    };
    let decoded = (|| -> Result<(Vec<Node>, Vec<Edge>), RowFail> {
        let mut nodes = Vec::new();
        for row in 0..nodes_view.rows() as u32 {
            let node = rows.node(nodes_view, row)?;
            charged_push::<_, de::value::Error>(&budget, &mut nodes, node)
                .map_err(|_| RowFail::Budget)?;
        }
        let mut edges = Vec::new();
        for row in 0..edges_view.rows() as u32 {
            let edge = rows.edge(edges_view, row)?;
            charged_push::<_, de::value::Error>(&budget, &mut edges, edge)
                .map_err(|_| RowFail::Budget)?;
        }
        Ok((nodes, edges))
    })();
    let charged = budget.charged();
    match decoded {
        Ok((nodes, edges)) => Ok((nodes, edges, charged)),
        Err(fail) => {
            // Everything decoded so far was dropped with the closure: give its charges back.
            reservation.release_owned(charged);
            Err(match fail {
                RowFail::Damaged(err) => Fail::Csr(err),
                RowFail::Budget => Fail::Fatal(over_budget(what, charged, "max_owned")),
            })
        }
    }
}

/// Why one charged row decode failed.
enum RowFail {
    /// A charge did not fit the reservation (admission, not damage).
    Budget,
    /// The row's bytes are damaged.
    Damaged(EhError),
}

impl From<EhError> for RowFail {
    fn from(err: EhError) -> Self {
        RowFail::Damaged(err)
    }
}

/// Charged owned decoding of Arrow rows ([`v3_arrow_rebuild`]).
struct Rows<'x, 'a> {
    id: &'x str,
    budget: &'x DecodeBudget<'a>,
    reservation: &'x Reservation,
}

impl Rows<'_, '_> {
    /// An owned copy of `s`, its bytes charged first.
    fn string(&self, s: &str) -> Result<String, RowFail> {
        self.budget
            .charge::<de::value::Error>(s.len())
            .map_err(|_| RowFail::Budget)?;
        Ok(s.to_owned())
    }

    fn opt_string(&self, s: Option<&str>) -> Result<Option<String>, RowFail> {
        s.map(|s| self.string(s)).transpose()
    }

    /// `props_json` of one row, every allocation charged first; serde_json's string
    /// scratch for it is reserved (and released) around the decode: the capacity its
    /// `Vec` can reach ([`scratch_capacity_bound`], amortized doubling), not just the
    /// length it holds (codex review r4, P1).
    fn props(&self, view: &ArrowView, row: u32) -> Result<BTreeMap<String, PropValue>, RowFail> {
        let json = view.props_json(row)?;
        let scratch = scratch_capacity_bound(slice_scratch_bound(json.as_bytes()));
        if !self.reservation.try_owned(scratch) {
            return Err(RowFail::Budget);
        }
        let mut reader = serde_json::Deserializer::from_str(json);
        let decoded = PropsSeed(self.budget)
            .deserialize(&mut reader)
            .and_then(|map| reader.end().map(|()| map));
        drop(reader);
        self.reservation.release_owned(scratch);
        match decoded {
            Ok(map) => Ok(map),
            Err(_) if self.budget.exceeded() => Err(RowFail::Budget),
            Err(err) => Err(RowFail::Damaged(damaged(
                self.id,
                format!(
                    "{}: props_json of row {row}: {err}",
                    view.kind().file_name()
                ),
            ))),
        }
    }

    fn node(&self, view: &ArrowView, row: u32) -> Result<Node, RowFail> {
        Ok(Node {
            id: self.string(view.id(row)?)?,
            type_name: self.string(view.type_name(row)?)?,
            props: self.props(view, row)?,
            first_seen: view.first_seen(row)?,
            last_seen: view.last_seen(row)?,
            active: view.active(row)?,
            origin: self.opt_string(view.origin(row)?)?,
            source: self.string(view.source(row)?)?,
            execution_id: self.string(view.execution_id(row)?)?,
            version_created: view.version_created(row)?,
            version_updated: view.version_updated(row)?,
        })
    }

    fn edge(&self, view: &ArrowView, row: u32) -> Result<Edge, RowFail> {
        Ok(Edge {
            id: self.string(view.id(row)?)?,
            src: self.string(view.src(row)?)?,
            dst: self.string(view.dst(row)?)?,
            type_name: self.string(view.type_name(row)?)?,
            props: self.props(view, row)?,
            first_seen: view.first_seen(row)?,
            last_seen: view.last_seen(row)?,
            active: view.active(row)?,
            origin: self.opt_string(view.origin(row)?)?,
            source: self.string(view.source(row)?)?,
            execution_id: self.string(view.execution_id(row)?)?,
            version_created: view.version_created(row)?,
            version_updated: view.version_updated(row)?,
        })
    }
}

/// `BTreeMap<String, PropValue>` with the derived impl's semantics (a repeated key:
/// the last value wins), keys, entries and values charged first.
struct PropsSeed<'b, 'a>(&'b DecodeBudget<'a>);

impl<'de> DeserializeSeed<'de> for PropsSeed<'_, '_> {
    type Value = BTreeMap<String, PropValue>;

    /// `deserialize_any` + a bounded `visit_str`: serde_json's `invalid_type` would
    /// quote a top-level string `props_json` whole in an uncharged error.
    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        de.deserialize_any(self)
    }
}

impl<'de> de::Visitor<'de> for PropsSeed<'_, '_> {
    type Value = BTreeMap<String, PropValue>;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("a properties object")
    }

    fn visit_str<E: de::Error>(self, _v: &str) -> Result<Self::Value, E> {
        Err(ehgraph_core::decode::refuse_str(&self))
    }

    fn visit_map<A: de::MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let budget = self.0;
        let _guard = budget.enter::<A::Error>()?;
        let mut out = BTreeMap::new();
        while let Some(key) = map.next_key_seed(StringSeed(budget))? {
            let value = map.next_value_seed(PropValueSeed(budget))?;
            charged_insert::<_, A::Error>(budget, &mut out, key, value)?;
        }
        Ok(out)
    }
}

/// The Arrow rebuild of a **v2** snapshot (6.2).
///
/// **Soft admission (O8b), not a memory bound:** `legacy_admission_factor x` the
/// Arrow sizes is reserved before reading, and the reservation is trued up to the
/// decoded graph's resident estimate after the build. Compact nested `props_json` can
/// expand by more than any fixed factor before the true-up sees it. (v3 snapshots
/// never take this path: their fallback is [`v3_arrow_rebuild`], hard-bounded.)
/// Returns the rows and the bytes the reservation holds for them after the true-up.
fn legacy_rebuild(
    ctx: &Ctx<'_>,
    meta: &SnapshotMetaFile,
    reservation: &Reservation,
) -> Result<(Vec<Node>, Vec<Edge>, u64), EhError> {
    let id = ctx.snapshot_id.as_str();
    let (nodes_file, nodes_len) = open_data_file(ctx, "nodes.arrow")?;
    let (edges_file, edges_len) = open_data_file(ctx, "edges.arrow")?;
    let sum = nodes_len
        .checked_add(edges_len)
        .ok_or_else(|| damaged(id, "Arrow sizes overflow"))?;
    if sum != meta.bytes {
        return Err(damaged(
            id,
            format!(
                "nodes.arrow + edges.arrow are {sum} bytes, meta.json records {}",
                meta.bytes
            ),
        ));
    }
    let factor = u64::from(ctx.o.budget.legacy_admission_factor.max(1));
    let admitted = sum.saturating_mul(factor).max(sum);
    if !reservation.try_owned(admitted) {
        return Err(over_budget(
            &format!("rebuilding v2 snapshot {id} (heuristic {factor}x admission)"),
            admitted,
            "max_owned",
        ));
    }
    let result = (|| {
        let read = |file: &File, len: u64, name: &str| -> Result<HeapFile, EhError> {
            let len =
                usize::try_from(len).map_err(|_| damaged(id, format!("{name} is too large")))?;
            HeapFile::read_from(file, len, &format!("snapshot {id} {name}"))
        };
        let nodes_bytes = read(&nodes_file, nodes_len, "nodes.arrow")?;
        let edges_bytes = read(&edges_file, edges_len, "edges.arrow")?;
        let have_nodes = fsverity_digest(nodes_bytes.bytes());
        let have_edges = fsverity_digest(edges_bytes.bytes());
        if let Some(digests) = &ctx.digests {
            if digests.nodes != have_nodes || digests.edges != have_edges {
                return Err(identity(
                    id,
                    "the Arrow digests differ from the expected digests",
                ));
            }
        }
        let (nodes, edges) = if crate::sys::big_endian_host() {
            // arrow-ipc's reader refuses little-endian files on a big-endian host; the
            // fixed-schema reader is endian-neutral (`from_le_bytes`), so decode with it.
            (
                endian_neutral_rows(nodes_bytes, TableKind::Nodes, id, ArrowView::node)?,
                endian_neutral_rows(edges_bytes, TableKind::Edges, id, ArrowView::edge)?,
            )
        } else {
            (
                ipc_to_nodes(nodes_bytes.bytes())
                    .map_err(|err| damaged(id, format!("nodes.arrow: {}", err.message)))?,
                ipc_to_edges(edges_bytes.bytes())
                    .map_err(|err| damaged(id, format!("edges.arrow: {}", err.message)))?,
            )
        };
        if nodes.len() as u64 != meta.nodes || edges.len() as u64 != meta.edges {
            return Err(damaged(id, "the Arrow row counts differ from meta.json"));
        }
        Ok((nodes, edges))
    })();
    let (nodes, edges) = match result {
        Ok(v) => v,
        Err(err) => {
            reservation.release_owned(admitted);
            return Err(err);
        }
    };
    // True up to the resident estimate of what is kept.
    let resident = nodes.iter().map(Node::approx_bytes).sum::<u64>()
        + edges.iter().map(Edge::approx_bytes).sum::<u64>()
        + (nodes.capacity() * std::mem::size_of::<Node>()) as u64
        + (edges.capacity() * std::mem::size_of::<Edge>()) as u64;
    if resident > admitted {
        if !reservation.try_owned(resident - admitted) {
            reservation.release_owned(admitted);
            return Err(over_budget(
                &format!("the rebuilt v2 snapshot {id}"),
                resident,
                "max_owned",
            ));
        }
    } else {
        reservation.release_owned(admitted - resident);
    }
    Ok((nodes, edges, resident))
}

/// Every row of a v2 Arrow file through the endian-neutral fixed-schema reader (2.6),
/// for a big-endian host ([`crate::sys::big_endian_host`]). Inside the v2 soft
/// admission of [`legacy_rebuild`], like the arrow-ipc decode it replaces there. An
/// empty file holds no rows (as for `ipc_to_batches`).
fn endian_neutral_rows<T>(
    bytes: HeapFile,
    kind: TableKind,
    id: &str,
    row: impl Fn(&ArrowView, u32) -> Result<T, EhError>,
) -> Result<Vec<T>, EhError> {
    if bytes.bytes().is_empty() {
        return Ok(Vec::new());
    }
    let layout = ArrowLayout::parse(&Mem(bytes.bytes()), kind)
        .map_err(|detail| damaged(id, format!("{}: {detail}", kind.file_name())))?;
    let view = ArrowView::from_layout(layout, SnapshotBytes::Heap(Arc::new(bytes)), id);
    (0..view.rows() as u32).map(|r| row(&view, r)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// R2-P2-2: `graph.csr` presence is three-way: present, `NotFound`, or an error
    /// that refuses the open (never read as "absent").
    #[test]
    fn csr_probe_is_three_way() {
        let dir = tempfile::tempdir().unwrap();
        assert!(!csr_entry_present(dir.path()).unwrap());
        // A dangling symlink is present.
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(dir.path().join("nowhere"), dir.path().join("graph.csr"))
                .unwrap();
            assert!(csr_entry_present(dir.path()).unwrap());
            fs::remove_file(dir.path().join("graph.csr")).unwrap();
        }
        // `dir/graph.csr` where `dir` is a regular file: ENOTDIR, not NotFound.
        let file = dir.path().join("plain");
        fs::write(&file, b"x").unwrap();
        let err = csr_entry_present(&file).unwrap_err();
        assert_eq!(err.code, ErrorCode::Unavailable, "{}", err.message);
        assert!(err.message.contains("refusing to open"), "{}", err.message);
        // A directory without search permission: EACCES (root bypasses it).
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let locked = dir.path().join("locked");
            fs::create_dir(&locked).unwrap();
            fs::write(locked.join("graph.csr"), b"x").unwrap();
            fs::set_permissions(&locked, fs::Permissions::from_mode(0o600)).unwrap();
            let probed = csr_entry_present(&locked);
            fs::set_permissions(&locked, fs::Permissions::from_mode(0o700)).unwrap();
            match probed {
                Err(err) => assert!(err.message.contains("refusing to open"), "{}", err.message),
                // Only a privileged user can look inside; then the entry is present.
                Ok(present) => assert!(present),
            }
        }
    }
}
