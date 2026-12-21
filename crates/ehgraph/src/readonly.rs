//! Embedded read-only queries over one immutable snapshot directory.
//!
//! A [`ReadOnlySnapshot`] opens a snapshot written by a `STORE_FORMAT 3` store (or,
//! with an explicit binding, a v2 one) without a data-directory lock, a [`Store`], an
//! [`Engine`] or a listener, and answers read-only Cypher over it. A v3 snapshot is
//! queried in place: its `graph.csr` adjacency and Arrow files are mapped (verity or
//! [`ImmutableDir`]) or read once into the heap, and nodes, edges and properties are
//! decoded per access, never materialized as a whole graph. A v2 snapshot has no
//! `graph.csr` and is rebuilt once into an owned graph, charged to the
//! [`ReadOnlyBudget`].
//!
//! The only query entry is [`ReadOnlySnapshot::cypher_as`]: every query names the
//! [`Caller`] it runs for and is authorized against the snapshot's verified namespace
//! with the same check (and message) as the engine's tools. Updating statements are
//! refused with [`ErrorCode::ReadOnlySession`].
//!
//! Hot reload is a pointer swap: keep the current snapshot in an
//! `RwLock<Arc<ReadOnlySnapshot>>`, open the next one, swap. Queries still running on
//! the old one keep it (and its budget reservation) alive until they finish; the last
//! drop releases its reservation and unmaps its files. Unlinking the directory while
//! it is open is fine.
//!
//! [`Store`]: ehgraph_store::Store
//! [`Engine`]: ehgraph_api::Engine

use std::path::Path;
use std::sync::Arc;

use ehgraph_api::{Caller, CypherRun};
use ehgraph_core::{ActiveFilter, EhError, ErrorCode};
use ehgraph_memory::SessionGraph;
use ehgraph_store::{
    ExpectedSnapshot, ImmutableDir, LegacyBinding, OpenKind, ReadOnlyOptions, RebuildReason,
    Reservation, SnapshotFiles, SnapshotSelector,
};
use serde_json::Value;

/// The hop bound of variable-length patterns, as in `graph.cypher`.
const DEFAULT_MAX_HOPS: u32 = 16;
/// The row bound of one statement, as in `graph.cypher`.
const DEFAULT_MAX_ROWS: usize = 100_000;
const MAX_ROWS_CAP: usize = 1_000_000;

/// Per-query options of [`ReadOnlySnapshot::cypher_as`] (the read-only subset of the
/// `graph.cypher` arguments).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReadOnlyQuery {
    /// Which elements the statement sees (default: active only).
    pub active: ActiveFilter,
    /// Row bound; clamped to `1..=1_000_000` like `graph.cypher` (default 100 000).
    pub max_rows: Option<usize>,
    /// The time functions such as `timestamp()` see (default: 0). Never written.
    pub now_ms: i64,
}

/// What a [`ReadOnlySnapshot`] holds and how.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadOnlySnapshotInfo {
    /// The verified namespace (for a v2 directory opened with
    /// [`ReadOnlySnapshot::open_v2_snapshot_dir`], the caller's binding). Every query is
    /// authorized against it.
    pub namespace: String,
    pub snapshot_id: String,
    pub graph_version: u64,
    /// `meta.json` format (3 for a native snapshot, 2 or less for a legacy one).
    pub format: u32,
    pub created_at_ms: i64,
    pub nodes: usize,
    pub edges: usize,
    /// Mapped, heap image, or rebuilt from the Arrow files.
    pub kind: OpenKind,
    /// File-backed bytes (mapped files).
    pub mapped_bytes: u64,
    /// Owned heap bytes the graph holds (heap file images, indexes of a rebuild).
    pub resident_bytes: u64,
}

/// One open, immutable snapshot, queried with [`ReadOnlySnapshot::cypher_as`].
#[derive(Debug)]
pub struct ReadOnlySnapshot {
    graph: Arc<SessionGraph>,
    info: ReadOnlySnapshotInfo,
    /// The open's reservation, which holds the charge for this snapshot's own
    /// allocations (the `Arc<SessionGraph>` and the copied `info` strings; see
    /// [`ReadOnlySnapshot::retained_bytes`]). Declared last: the charge is released
    /// only after `graph` and `info` are freed.
    _reservation: Arc<Reservation>,
}

impl ReadOnlySnapshot {
    /// Bundle mode ([`SnapshotFiles::open_dir`]): maps the files only if they carry
    /// fs-verity, else reads them into the heap. A v2 directory is accepted only when
    /// `expect.digests` authenticates both Arrow files.
    pub fn open_dir(
        dir: &Path,
        expect: &ExpectedSnapshot,
        options: &ReadOnlyOptions,
    ) -> Result<Self, EhError> {
        Self::from_files(SnapshotFiles::open_dir(dir, expect, options)?)
    }

    /// Data-dir mode ([`SnapshotFiles::open_in_data_dir`]): the namespace's
    /// `manifest.json` binds the namespace and lists the snapshot. Takes no lock and
    /// writes nothing, so it is safe next to a running primary.
    pub fn open_in_data_dir(
        data_dir: &Path,
        namespace: &str,
        at: SnapshotSelector,
        options: &ReadOnlyOptions,
    ) -> Result<Self, EhError> {
        Self::from_files(SnapshotFiles::open_in_data_dir(
            data_dir, namespace, at, options,
        )?)
    }

    /// Maps the files without fs-verity under the [`ImmutableDir`] contract
    /// ([`SnapshotFiles::open_dir_mapped`]).
    pub fn open_dir_mapped(
        dir: ImmutableDir,
        expect: &ExpectedSnapshot,
        options: &ReadOnlyOptions,
    ) -> Result<Self, EhError> {
        Self::from_files(SnapshotFiles::open_dir_mapped(dir, expect, options)?)
    }

    /// A standalone v2 directory bound to `bind.namespace`
    /// ([`SnapshotFiles::open_v2_snapshot_dir`]); rebuilt once from its Arrow files.
    pub fn open_v2_snapshot_dir(
        dir: &Path,
        bind: &LegacyBinding,
        options: &ReadOnlyOptions,
    ) -> Result<Self, EhError> {
        Self::from_files(SnapshotFiles::open_v2_snapshot_dir(dir, bind, options)?)
    }

    /// Heap bytes a snapshot over `files` retains beyond what the open and its
    /// session graph charge themselves: the `Arc<SessionGraph>` allocation and the
    /// `info` copies of the namespace, the snapshot id and the open kind's detail.
    fn retained_bytes(files: &SnapshotFiles) -> u64 {
        let kind = match files.kind_ref() {
            OpenKind::ArrowRebuild {
                reason: RebuildReason::CsrRefused(detail),
            } => detail.len(),
            _ => 0,
        };
        let graph = std::mem::size_of::<SessionGraph>() + 2 * std::mem::size_of::<usize>();
        (graph + files.namespace().len() + files.meta().snapshot_id.len() + kind) as u64
    }

    fn from_files(files: SnapshotFiles) -> Result<Self, EhError> {
        // Everything this snapshot retains is charged to the open's `ReadOnlyBudget`
        // before it is allocated (O8): the session graph charges its base, and this
        // charges the facade's own copies and the `Arc` holding the graph. The charge
        // is held by the reservation and released with it.
        let reservation = files.reservation().clone();
        let retained = Self::retained_bytes(&files);
        if !reservation.try_charge_owned(retained) {
            return Err(EhError::new(
                ErrorCode::MemoryBudgetExceeded,
                format!(
                    "the read-only snapshot handle needs {retained} bytes, above \
                     ReadOnlyBudget max_owned"
                ),
            ));
        }
        let namespace = files.namespace().to_string();
        let meta = files.meta();
        let (snapshot_id, format, created_at_ms) =
            (meta.snapshot_id.clone(), meta.format, meta.created_at_ms);
        let kind = files.kind();
        let graph = SessionGraph::from_snapshot_files(files)?;
        let info = ReadOnlySnapshotInfo {
            namespace,
            snapshot_id,
            graph_version: graph.version,
            format,
            created_at_ms,
            nodes: graph.node_count(),
            edges: graph.edge_count(),
            kind,
            mapped_bytes: graph.mapped_bytes(),
            resident_bytes: graph.resident_bytes,
        };
        Ok(Self {
            graph: Arc::new(graph),
            info,
            _reservation: reservation,
        })
    }

    /// What this snapshot holds and how much memory it uses.
    pub fn info(&self) -> &ReadOnlySnapshotInfo {
        &self.info
    }

    /// The namespace every query is authorized against.
    pub fn namespace(&self) -> &str {
        &self.info.namespace
    }

    /// Runs one read-only Cypher statement for `caller`.
    ///
    /// The statement is parsed first (a syntax error is `INVALID_ARGUMENT`), then
    /// authorized with [`Caller::require`] against [`ReadOnlySnapshot::namespace`]:
    /// read access for a read-only statement, write access for an updating one,
    /// exactly as `graph.cypher` does (`UNAUTHORIZED`, same message). An updating
    /// statement that passes is then refused with `READ_ONLY_SESSION`. A damaged
    /// mapped or heap image read during the query is `UNAVAILABLE` (Cypher error kind
    /// `storage`), never a panic.
    pub fn cypher_as(
        &self,
        caller: &Caller,
        query: &str,
        params: &serde_json::Map<String, Value>,
        options: &ReadOnlyQuery,
    ) -> Result<CypherRun, EhError> {
        let parsed = ehgraph_cypher::parse(query)?;
        let updating = parsed.is_updating();
        caller.require(&self.info.namespace, updating)?;
        if updating {
            return Err(EhError::new(
                ErrorCode::ReadOnlySession,
                "updating Cypher is not supported on a read-only snapshot",
            ));
        }
        let params = params
            .iter()
            .map(|(k, v)| (k.clone(), ehgraph_cypher::Val::from_json(v)))
            .collect();
        let opts = ehgraph_cypher::ExecOptions {
            source: "cypher".to_string(),
            execution_id: format!("cypher:{}", options.now_ms),
            now_ms: options.now_ms,
            max_hops: DEFAULT_MAX_HOPS,
            max_rows: options
                .max_rows
                .unwrap_or(DEFAULT_MAX_ROWS)
                .clamp(1, MAX_ROWS_CAP),
            visibility: options.active,
        };
        let outcome =
            ehgraph_cypher::execute(&self.graph, &parsed, &params, &opts).map_err(EhError::from)?;
        Ok(CypherRun {
            graph_version: self.graph.version,
            outcome,
            writes: Vec::new(),
        })
    }
}
