//! Durable storage for one ehgraph instance.
//!
//! The change log is the authority. Snapshots and the in-memory materialized graph are
//! derived and can be rebuilt. This crate does not link EHDB. The on-disk framing
//! follows the same shape EHDB L0 uses (magic, length, crc32, body; immutable sealed
//! parts; a versioned manifest; a head pointer written after the payload) so a later
//! replica can tail `graph_version` without adopting EHDB's dataset model.
//!
//! Graph bytes never go to an EHDB instance or dataset. They live under `data_dir`.
//!
//! Snapshots written by this build (format 3) also carry `graph.csr`, a binary
//! adjacency index ([`csr`]), and fs-verity digests of their files in `meta.json`, so
//! [`SnapshotFiles`] can open them lock-free and without writing anything, mapping them
//! when their immutability is proven ([`mapped`], [`arrow_view`], [`readonly`]).

mod arrow_batch;
pub mod arrow_view;
pub mod csr;
pub mod format;
mod frame;
mod lock;
pub mod mapped;
#[doc(hidden)]
pub mod open_timing;
pub mod readonly;
mod state;
mod store;
pub mod sys;
pub mod vdigest;

pub use lock::{DirLock, IdentityClaim};

pub use arrow_batch::{
    batch_memory_size, batches_to_ipc, edges_to_batch, edges_to_batch_unless, ipc_to_edges,
    ipc_to_nodes, nodes_to_batch, nodes_to_batch_unless, CANCEL_CHECK_EVERY,
};
pub use readonly::{
    Charged, CsrPolicy, DigestAlg, ExpectedDigests, ExpectedSnapshot, ImmutableDir, Integrity,
    LegacyAdmission, LegacyBinding, MetadataAdmission, OpenKind, ReadOnlyBudget, ReadOnlyOptions,
    RebuildReason, Reservation, SnapshotBacking, SnapshotFiles, SnapshotSelector, VerifyLevel,
    Views,
};
pub use state::{KeyLimits, KeyWindow, MaterializedGraph};
pub use store::{
    check_snapshot_entry, BackupHead, BackupInstance, BackupManifest, BackupNamespace, BackupPart,
    BackupPin, BackupPlan, CommitsSince, CompactCrash, CompactionReport, CsrMeta,
    DeactivateRequest, HeadFootprint, HistoryValidate, NsSummary, PreparedBackup, SnapshotInfo,
    SnapshotMeta, SnapshotMetaFile, Store, StoreConfig, TxRequest, VersionInfo, WriteOutcome,
    DEFAULT_SNAPSHOT_META_BYTES, MAX_SNAPSHOT_META_BYTES, MIN_SNAPSHOT_META_BYTES,
    RECENT_COMMITS_MAX, RECENT_COMMITS_MAX_BYTES, RECENT_COMMITS_TOTAL_MAX_BYTES,
    RESTORE_INCOMPLETE,
};
