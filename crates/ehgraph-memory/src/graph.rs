//! One query view of a graph version: a flat base, optionally with a copy-on-write
//! delta of later commits (head views, noetl/ehgraph#36).
//!
//! The base is either **owned** (sorted elements, Arrow record batches, id indexes and
//! CSR adjacency, built in RAM: the writable server's views and sessions) or
//! **viewed** (piece 3, 6.1): the validated `graph.csr` and Arrow files of a read-only
//! snapshot, read in place through [`ehgraph_store::SnapshotFiles`], mapped or on the
//! heap, never rebuilt and never copied into an owned graph. Reads return borrowed
//! handles ([`NodeRef`] / [`EdgeRef`]) over either kind, so both run the same code.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;

use ehgraph_core::{
    ActiveFilter, ChangeBatch, Edge, EhError, ErrorCode, Node, PropPredicate, StoredOp,
};
use ehgraph_store::arrow_view::{ArrowView, TableKind};
use ehgraph_store::csr::{
    build_heap_bound, layout_counts, CsrBuild, CsrLayout, SliceSource, CSR_NONE,
};
use ehgraph_store::{
    batch_memory_size, edges_to_batch, edges_to_batch_unless, nodes_to_batch,
    nodes_to_batch_unless, Charged, LegacyAdmission, MaterializedGraph, Reservation,
    SnapshotBacking, SnapshotFiles, CANCEL_CHECK_EVERY,
};
use serde::Serialize;

use crate::handle::{EdgeRef, Element, NodeRef};

/// Estimated bytes of one Arrow batch's schema, fields and array handles (a
/// few small allocations each, independent of the row count).
const ARROW_SCHEMA_BYTES: u64 = 2048;

/// Allocator overhead added on top of the requested bytes a base counts, in
/// percent: see `OwnedBase::estimate_bytes`. Modeling glibc's chunking in
/// `tests/view_bytes.rs` puts real use 15–35% over the requested bytes (most for
/// many short strings); 8% moves the estimate toward that while keeping it within
/// the test's 1.25x ceiling over requested bytes for property-heavy graphs, whose
/// property maps the element estimate already overcounts a little.
const ALLOCATOR_OVERHEAD_PERCENT: u64 = 8;

/// Arrow bytes per node row that do not depend on its strings: six `Utf8`
/// offsets (4 bytes each), four 8-byte columns, the `active` bit and the
/// `origin` validity bit, and an empty `props_json` (`{}`).
const ARROW_NODE_ROW_BYTES: u64 = 6 * 4 + 4 * 8 + 1 + 2;
/// The same per edge row: eight `Utf8` offsets.
const ARROW_EDGE_ROW_BYTES: u64 = 8 * 4 + 4 * 8 + 1 + 2;

/// Scale applied last by [`SessionGraph::estimate_from_store`], in percent: a
/// margin that keeps the prediction under a built view's `resident_bytes`. For
/// the shapes in `tests/view_bytes.rs` the prediction lands at 0.72x–0.92x of
/// the built view with it (about 0.75x–0.96x without); a prediction that comes
/// out over costs a namespace its cached view, while one that comes out under
/// only costs a build the exact check then refuses, so the margin errs low.
const STORE_PREDICTION_PERCENT: u64 = 96;

/// An immutable query view of one graph version.
///
/// Two levels (noetl/ehgraph#36): a flat **base** built once (by
/// [`SessionGraph::from_materialized`], or opened in place from a read-only snapshot
/// by [`SessionGraph::from_snapshot_files`]), plus a small copy-on-write **delta** of
/// the committed changes after the base, applied by [`SessionGraph::advance`]. A view
/// is never mutated once built, so a reader or a transaction holding an `Arc` keeps
/// exactly its version. Every read through the delta returns what a fresh rebuild at
/// the same version returns, in the same order. Session graphs always have an empty
/// delta.
///
/// Reads return handles ([`NodeRef`], [`EdgeRef`]) and are fallible: on a viewed base
/// a damaged value is a returned `UNAVAILABLE` error (`snapshot <id> is damaged:
/// ...`), never a panic. On an owned base they never fail.
#[derive(Debug, Clone)]
pub struct SessionGraph {
    pub version: u64,
    /// Estimated owned (heap) bytes: base plus delta. An owned base counts every
    /// heap allocation it owns (elements, Arrow batches, id indexes, CSR, dangling
    /// set; see `OwnedBase::estimate_bytes`), checked against a counting allocator
    /// by `tests/view_bytes.rs`. A viewed base counts its heap file images (the
    /// `Heap` backing) and its fixed allocations; its mapped files are
    /// [`SessionGraph::mapped_bytes`], not resident heap.
    pub resident_bytes: u64,
    base_version: u64,
    base: Arc<Base>,
    delta: Arc<Delta>,
}

/// The flat base of a view.
#[derive(Debug)]
struct Base {
    store: BaseStore,
    /// Estimated owned heap bytes of the base.
    bytes: u64,
    /// File-backed (mapped) bytes of a viewed base; 0 for an owned one.
    mapped: u64,
    /// Nodes and edges of the base as layout-1 counts, checked when it was built
    /// ([`layout_counts`]), so ordinals and iteration ranges never truncate.
    node_total: u32,
    edge_total: u32,
    /// The read-only open's share of its `ReadOnlyBudget`, released when the last
    /// view on this base drops. Declared last: released after the store is freed.
    _reservation: Option<Arc<Reservation>>,
}

#[derive(Debug)]
enum BaseStore {
    Owned(OwnedBase),
    Viewed(ViewedBase),
}

/// An owned base: everything in RAM. Its CSR comes from the one shared builder,
/// [`ehgraph_store::csr::CsrBuild`] (the snapshot writer's).
#[derive(Debug)]
struct OwnedBase {
    nodes: Rows<Node>,
    edges: Rows<Edge>,
    /// The `(nodes, edges)` Arrow batches. `None` on the hard-budgeted base of a v3
    /// snapshot's Arrow fallback (O8): a read-only snapshot never materializes them
    /// (R6-P3-03), so [`SessionGraph::arrow_batches`] is refused there as on a viewed
    /// base, and nothing has to be bounded for a build whose transient allocations
    /// depend on the Arrow writer's internals.
    batches: Option<(arrow_array::RecordBatch, arrow_array::RecordBatch)>,
    node_index: HashMap<String, u32>,
    edge_index: HashMap<String, u32>,
    out_offsets: Vec<u32>,
    out_edges: Vec<u32>,
    in_offsets: Vec<u32>,
    in_edges: Vec<u32>,
    /// Edge endpoints that are not nodes of the base, sorted by bytes, each once (the
    /// builder's dangling ids). Creating such a node later would make base edges
    /// traversable, which the delta does not track.
    dangling: Vec<String>,
}

/// A zero-copy base over a read-only snapshot's validated files (6.1). Node ordinal
/// `i` is row `i` of `nodes.arrow`, edge ordinal `j` row `j` of `edges.arrow`; ids
/// are found by binary search over the sorted `id` columns, adjacency and dangling
/// ids come from `graph.csr`.
#[derive(Debug)]
struct ViewedBase {
    csr: CsrLayout,
    nodes: ArrowView,
    edges: ArrowView,
}

/// The element rows of an owned base: built here, or the charged rows of a
/// `LegacyOwned` backing's one-time rebuild (a v2 snapshot, or a v3 snapshot's Arrow
/// fallback; kept in place, never copied).
#[derive(Debug)]
enum Rows<T> {
    Plain(Vec<T>),
    Charged(Charged<Vec<T>>),
}

impl<T> std::ops::Deref for Rows<T> {
    type Target = Vec<T>;

    fn deref(&self) -> &Vec<T> {
        match self {
            Rows::Plain(rows) => rows,
            Rows::Charged(rows) => &**rows,
        }
    }
}

/// The four CSR arrays of a base, borrowed from either kind. Adjacency entries are
/// edge ordinals in edge-id order.
struct CsrSlices<'a> {
    out_offsets: &'a [u32],
    out_edges: &'a [u32],
    in_offsets: &'a [u32],
    in_edges: &'a [u32],
    label: &'a str,
}

impl<'a> CsrSlices<'a> {
    /// Edge ordinals of the traversable edges leaving (`out`) or entering node
    /// ordinal `node`, bounds-checked.
    fn ords(&self, out: bool, node: u32) -> Result<&'a [u32], EhError> {
        let (offsets, entries) = if out {
            (self.out_offsets, self.out_edges)
        } else {
            (self.in_offsets, self.in_edges)
        };
        let i = node as usize;
        let bounds = match (
            offsets.get(i),
            i.checked_add(1).and_then(|j| offsets.get(j)),
        ) {
            (Some(&lo), Some(&hi)) => Some((lo as usize, hi as usize)),
            _ => None,
        };
        match bounds {
            Some((lo, hi)) if lo <= hi && hi <= entries.len() => Ok(&entries[lo..hi]),
            _ => Err(damaged(
                self.label,
                format!("graph.csr: adjacency of node ordinal {node} out of range"),
            )),
        }
    }
}

/// Committed changes after the base: latest images of changed elements and the
/// adjacency of changed edges, keyed by their current endpoints.
#[derive(Debug, Clone, Default)]
struct Delta {
    nodes: HashMap<String, Node>,
    edges: HashMap<String, Edge>,
    /// Ids of `nodes` / `edges` that the base does not have.
    new_nodes: BTreeSet<String>,
    new_edges: BTreeSet<String>,
    /// Every id of `edges`, by its current `src` / `dst`.
    out: HashMap<String, BTreeSet<String>>,
    inn: HashMap<String, BTreeSet<String>>,
    bytes: u64,
}

impl Delta {
    fn is_empty(&self) -> bool {
        self.nodes.is_empty() && self.edges.is_empty()
    }

    fn len(&self) -> usize {
        self.nodes.len() + self.edges.len()
    }
}

fn damaged(snapshot: &str, detail: impl std::fmt::Display) -> EhError {
    EhError::unavailable(format!("snapshot {snapshot} is damaged: {detail}"))
}

/// `READ_ONLY_SESSION`: `what` would build an owned copy of a read-only snapshot
/// (R6-P3-03: no materialization escape hatch).
fn read_only(what: &str) -> EhError {
    EhError::new(
        ErrorCode::ReadOnlySession,
        format!("{what} is not supported on a read-only snapshot"),
    )
}

fn over_budget(what: &str, bytes: u64) -> EhError {
    EhError::new(
        ErrorCode::MemoryBudgetExceeded,
        format!("{what} needs {bytes} bytes, above ReadOnlyBudget max_owned"),
    )
}

/// Heap bytes of a `hashbrown` table (std `HashMap` / `HashSet`) of `capacity`
/// (as `capacity()` reports it) holding entries of `entry` bytes: its buckets
/// (a power of two, at most 7/8 full) with one control byte each, plus one
/// trailing control group. Entries' own heap is not included.
fn table_bytes(capacity: usize, entry: usize) -> u64 {
    table_bytes_u64(capacity as u64, entry as u64)
}

/// [`table_bytes`] in `u64`, saturating, so a predicted (not yet built) table
/// of any size cannot overflow, on 32-bit targets too.
fn table_bytes_u64(capacity: u64, entry: u64) -> u64 {
    if capacity == 0 {
        return 0;
    }
    let buckets = (capacity.saturating_mul(8) / 7)
        .checked_next_power_of_two()
        .unwrap_or(u64::MAX);
    buckets
        .saturating_mul(entry.saturating_add(1))
        .saturating_add(16)
}

/// Upper bound of the heap bytes `HashMap::with_capacity(capacity)` allocates for
/// entries of `entry` bytes, before the map exists: hashbrown's bucket rule (4 buckets
/// below a capacity of 4, 8 below 8, else the next power of two of `capacity * 8 / 7`;
/// one control byte per bucket plus one trailing group). What a hard-budgeted base
/// charges for an id index before it allocates it ([`SessionGraph::from_sorted_unless`]).
fn table_alloc_bound(capacity: u64, entry: u64) -> u64 {
    if capacity == 0 {
        return 0;
    }
    let buckets = match capacity {
        0..=3 => 4,
        4..=7 => 8,
        _ => (capacity.saturating_mul(8) / 7)
            .checked_next_power_of_two()
            .unwrap_or(u64::MAX),
    };
    buckets
        .saturating_mul(entry.saturating_add(1))
        .saturating_add(16)
}

/// `requested` heap bytes plus the [`ALLOCATOR_OVERHEAD_PERCENT`] share of them.
fn with_overhead(requested: u64) -> u64 {
    requested.saturating_add(requested.saturating_mul(ALLOCATOR_OVERHEAD_PERCENT) / 100)
}

/// Bytes the `Vec` heap allocation of `v` takes (its capacity, not its length).
fn vec_bytes<T>(v: &Vec<T>) -> u64 {
    (v.capacity() * std::mem::size_of::<T>()) as u64
}

/// The fixed allocations of a view: the `Arc<Base>` and the empty `Arc<Delta>`.
fn fixed_bytes() -> u64 {
    (std::mem::size_of::<Base>() + 16) as u64 + (std::mem::size_of::<Delta>() + 16) as u64
}

impl OwnedBase {
    /// Estimated heap bytes this base retains (noetl/ehgraph#43), calibrated by
    /// `tests/view_bytes.rs` against a counting allocator. Every owned
    /// allocation is counted once:
    /// - the `Arc<Base>` (and the view's empty `Arc<Delta>`) allocations;
    /// - `nodes` / `edges` by capacity, plus each element's own heap
    ///   ([`Node::heap_bytes`] / [`Edge::heap_bytes`]: strings and properties);
    /// - the Arrow batches (their buffers and arrays), plus their schemas;
    /// - both id indexes: hash buckets and each cloned id key;
    /// - the four CSR vectors by capacity;
    /// - the sorted dangling ids: the vector by capacity and each cloned id.
    ///
    /// These are requested bytes. A real process also pays allocator rounding
    /// and per-allocation headers (glibc: about 8 to 23 bytes per small
    /// allocation, i.e. per string here), so RSS runs higher;
    /// [`ALLOCATOR_OVERHEAD_PERCENT`] adds a modest share of that.
    fn estimate_bytes(&self) -> u64 {
        with_overhead(self.element_bytes() + self.structure_bytes())
    }

    /// Requested heap bytes of the rows: the vectors and each element's own heap.
    fn element_bytes(&self) -> u64 {
        vec_bytes(&*self.nodes)
            + self.nodes.iter().map(Node::heap_bytes).sum::<u64>()
            + vec_bytes(&*self.edges)
            + self.edges.iter().map(Edge::heap_bytes).sum::<u64>()
    }

    /// Requested heap bytes of everything the base built on its rows: the fixed
    /// allocations, the Arrow batches (if any) and their schemas, the id indexes, the
    /// CSR and the dangling ids.
    fn structure_bytes(&self) -> u64 {
        let id_entry = std::mem::size_of::<(String, u32)>();
        let arrow = match &self.batches {
            Some((nodes, edges)) => {
                2 * ARROW_SCHEMA_BYTES + batch_memory_size(nodes) + batch_memory_size(edges)
            }
            None => 0,
        };
        let indexes = table_bytes(self.node_index.capacity(), id_entry)
            + self.node_index.keys().map(|k| k.len() as u64).sum::<u64>()
            + table_bytes(self.edge_index.capacity(), id_entry)
            + self.edge_index.keys().map(|k| k.len() as u64).sum::<u64>();
        let csr = vec_bytes(&self.out_offsets)
            + vec_bytes(&self.out_edges)
            + vec_bytes(&self.in_offsets)
            + vec_bytes(&self.in_edges);
        let dangling =
            vec_bytes(&self.dangling) + self.dangling.iter().map(|id| id.len() as u64).sum::<u64>();
        fixed_bytes() + arrow + indexes + csr + dangling
    }
}

/// Owned bytes charged to a read-only open's reservation **before** the
/// hard-budgeted session base of a v3 snapshot's Arrow fallback allocates them (O8;
/// [`SessionGraph::from_snapshot_files`]). Each charge covers one allocation step of
/// [`SessionGraph::from_sorted_unless`] (an upper bound, plus the allocator share);
/// whatever is not settled is released when the guard drops, so a refused or failed
/// build gives every charge back.
struct Precharge<'r> {
    reservation: &'r Reservation,
    /// The snapshot id, for the refusal message (formatted only on refusal).
    label: &'r str,
    /// The bytes the reservation already holds for the rows (`rows_charged`).
    rows: u64,
    charged: Cell<u64>,
}

impl Precharge<'_> {
    /// Charge `requested` bytes (plus the allocator share) before they are allocated;
    /// `MEMORY_BUDGET_EXCEEDED` (nothing charged by this call) if they do not fit.
    fn charge(&self, requested: u64) -> Result<(), EhError> {
        let bytes = with_overhead(requested);
        if !self.reservation.try_charge_owned(bytes) {
            let what = format!(
                "the session base of v3 snapshot {} (Arrow fallback)",
                self.label
            );
            return Err(over_budget(&what, self.charged.get().saturating_add(bytes)));
        }
        self.charged.set(self.charged.get().saturating_add(bytes));
        Ok(())
    }

    /// Keep exactly `retained` bytes charged (what the built base holds beyond its
    /// rows) for the reservation's lifetime and give the rest of the upper bounds
    /// back. The bounds cover every retained structure, so this only releases; a
    /// shortfall (allocator-share rounding at most) is charged, or refused.
    fn settle(&self, retained: u64) -> Result<(), EhError> {
        let charged = self.charged.get();
        if retained > charged {
            if !self.reservation.try_charge_owned(retained - charged) {
                let what = format!("the session base of v3 snapshot {}", self.label);
                return Err(over_budget(&what, retained));
            }
        } else {
            self.reservation.release_charged_owned(charged - retained);
        }
        self.charged.set(0);
        Ok(())
    }
}

impl Drop for Precharge<'_> {
    fn drop(&mut self) {
        self.reservation.release_charged_owned(self.charged.get());
    }
}

impl Base {
    fn is_viewed(&self) -> bool {
        matches!(self.store, BaseStore::Viewed(_))
    }

    /// Whether reads that would build an owned copy of the base (Arrow batches, a
    /// compaction with changes) are refused with `READ_ONLY_SESSION`: a viewed base,
    /// and the hard-budgeted base of a v3 snapshot's Arrow fallback (both read-only
    /// snapshots under O8; R6-P3-03).
    fn refuses_materialization(&self) -> bool {
        match &self.store {
            BaseStore::Viewed(_) => true,
            BaseStore::Owned(o) => o.batches.is_none(),
        }
    }

    fn node_count(&self) -> usize {
        self.node_total as usize
    }

    fn edge_count(&self) -> usize {
        self.edge_total as usize
    }

    /// The node ordinal of `id`: the id index of an owned base, a binary search
    /// over the sorted Arrow `id` column of a viewed one.
    fn node_ord(&self, id: &str) -> Result<Option<u32>, EhError> {
        match &self.store {
            BaseStore::Owned(o) => Ok(o.node_index.get(id).copied()),
            BaseStore::Viewed(v) => v.nodes.find_node(id),
        }
    }

    fn edge_ord(&self, id: &str) -> Result<Option<u32>, EhError> {
        match &self.store {
            BaseStore::Owned(o) => Ok(o.edge_index.get(id).copied()),
            BaseStore::Viewed(v) => v.edges.find_edge(id),
        }
    }

    /// The node at ordinal `ord` (in range for an owned base; a viewed handle
    /// bounds-checks every access).
    fn node_at(&self, ord: u32) -> NodeRef<'_> {
        match &self.store {
            BaseStore::Owned(o) => NodeRef::owned(&o.nodes[ord as usize]),
            BaseStore::Viewed(v) => NodeRef::viewed(&v.nodes, ord),
        }
    }

    fn edge_at(&self, ord: u32) -> EdgeRef<'_> {
        match &self.store {
            BaseStore::Owned(o) => EdgeRef::owned(&o.edges[ord as usize]),
            BaseStore::Viewed(v) => EdgeRef::viewed(&v.edges, ord),
        }
    }

    fn node(&self, id: &str) -> Result<Option<NodeRef<'_>>, EhError> {
        Ok(self.node_ord(id)?.map(|ord| self.node_at(ord)))
    }

    fn edge(&self, id: &str) -> Result<Option<EdgeRef<'_>>, EhError> {
        Ok(self.edge_ord(id)?.map(|ord| self.edge_at(ord)))
    }

    fn has_node(&self, id: &str) -> Result<bool, EhError> {
        Ok(self.node_ord(id)?.is_some())
    }

    fn has_edge(&self, id: &str) -> Result<bool, EhError> {
        Ok(self.edge_ord(id)?.is_some())
    }

    /// Whether `id` is an edge endpoint that is not a node of the base: a binary
    /// search of the sorted dangling ids of an owned base, or of `DANGLING_IDS` on a
    /// viewed one.
    fn is_dangling(&self, id: &str) -> Result<bool, EhError> {
        match &self.store {
            BaseStore::Owned(o) => {
                let found = o.dangling.binary_search_by(|d| d.as_str().cmp(id));
                Ok(found.is_ok())
            }
            BaseStore::Viewed(v) => Ok(v.csr.find_dangling(id)?.is_some()),
        }
    }

    fn csr(&self) -> Result<CsrSlices<'_>, EhError> {
        match &self.store {
            BaseStore::Owned(o) => Ok(CsrSlices {
                out_offsets: &o.out_offsets,
                out_edges: &o.out_edges,
                in_offsets: &o.in_offsets,
                in_edges: &o.in_edges,
                label: "(owned)",
            }),
            BaseStore::Viewed(v) => Ok(CsrSlices {
                out_offsets: v.csr.out_offsets()?,
                out_edges: v.csr.out_edges()?,
                in_offsets: v.csr.in_offsets()?,
                in_edges: v.csr.in_edges()?,
                label: &v.csr.header().snapshot_id,
            }),
        }
    }

    /// The node ordinal of the `dst` of edge ordinal `ord`, `None` if it is not a
    /// node of the base.
    fn edge_dst_ord(&self, ord: u32) -> Result<Option<u32>, EhError> {
        match &self.store {
            BaseStore::Owned(o) => Ok(o.node_index.get(&o.edges[ord as usize].dst).copied()),
            BaseStore::Viewed(v) => {
                let (_, dst) = v.csr.endpoint(ord)?;
                Ok((dst != CSR_NONE).then_some(dst))
            }
        }
    }

    /// The traversable edges at `id` (empty for an unknown id), in edge-id order.
    fn csr_edges(&self, out: bool, id: &str) -> Result<Vec<EdgeRef<'_>>, EhError> {
        let Some(ord) = self.node_ord(id)? else {
            return Ok(Vec::new());
        };
        let csr = self.csr()?;
        Ok(csr
            .ords(out, ord)?
            .iter()
            .map(|&e| self.edge_at(e))
            .collect())
    }
}

/// Whether `cancelled` says to stop at element `i` of a long loop: checked at
/// every nonzero multiple of [`CANCEL_CHECK_EVERY`] (the caller checks before
/// the loop), so never per element.
fn cancelled_at(i: usize, cancelled: &dyn Fn() -> bool) -> bool {
    i != 0 && i % CANCEL_CHECK_EVERY == 0 && cancelled()
}

/// Owned copies of `items` in a vector (of expected length `capacity`), checking
/// `cancelled` before allocating it and then every [`CANCEL_CHECK_EVERY`] items;
/// `Ok(None)` (the partial copy dropped) as soon as it returns `true`.
fn owned_unless<H, T>(
    items: impl Iterator<Item = Result<H, EhError>>,
    capacity: usize,
    cancelled: &dyn Fn() -> bool,
    own: impl Fn(H) -> Result<T, EhError>,
) -> Result<Option<Vec<T>>, EhError> {
    if cancelled() {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(capacity);
    for item in items {
        if cancelled_at(out.len(), cancelled) {
            return Ok(None);
        }
        out.push(own(item?)?);
    }
    Ok(Some(out))
}

/// Heap bytes an id index of `capacity` entries allocates at most, keys included
/// (`ids` yields each key's length): what a hard-budgeted base charges before it
/// builds one.
fn index_bound(capacity: usize, ids: impl Iterator<Item = usize>) -> u64 {
    let id_entry = std::mem::size_of::<(String, u32)>() as u64;
    table_alloc_bound(capacity as u64, id_entry)
        .saturating_add(ids.fold(0u64, |acc, len| acc.saturating_add(len as u64)))
}

/// The parts of a `LegacyOwned` backing that its one-time session base is built from.
struct LegacyRows<'a> {
    version: u64,
    /// The snapshot id, for error messages.
    label: &'a str,
    nodes: Charged<Vec<Node>>,
    edges: Charged<Vec<Edge>>,
    reservation: Arc<Reservation>,
    /// What `reservation` holds for `nodes` and `edges`, exactly as the open charged it.
    rows_charged: u64,
}

impl LegacyRows<'_> {
    /// Refuse rows that are not sorted by unique id (nothing is allocated).
    fn check_sorted(&self) -> Result<(), EhError> {
        if !self.nodes.windows(2).all(|w| w[0].id < w[1].id) {
            return Err(damaged(
                self.label,
                "nodes.arrow is not sorted by unique id",
            ));
        }
        if !self.edges.windows(2).all(|w| w[0].id < w[1].id) {
            return Err(damaged(
                self.label,
                "edges.arrow is not sorted by unique id",
            ));
        }
        Ok(())
    }
}

impl SessionGraph {
    pub fn from_materialized(graph: &MaterializedGraph) -> Result<Self, EhError> {
        Self::from_lists(graph.version, graph.node_list(), graph.edge_list())
    }

    /// The view of `version` built from its element lists, as
    /// [`MaterializedGraph::node_list`] / [`MaterializedGraph::edge_list`] return
    /// them: each sorted by id with unique ids (rejected otherwise). Equals
    /// [`SessionGraph::from_materialized`] of the graph the lists came from.
    ///
    /// Lets a caller copy the lists out of the store's live graph under its lock
    /// ([`ehgraph_store::Store::with_head`]) and build the view after releasing
    /// it, instead of cloning the whole graph first (noetl/ehgraph#43).
    pub fn from_lists(version: u64, nodes: Vec<Node>, edges: Vec<Edge>) -> Result<Self, EhError> {
        if !nodes.windows(2).all(|w| w[0].id < w[1].id) {
            return Err(EhError::invalid("node list is not sorted by unique id"));
        }
        if !edges.windows(2).all(|w| w[0].id < w[1].id) {
            return Err(EhError::invalid("edge list is not sorted by unique id"));
        }
        Self::from_sorted(version, nodes, edges)
    }

    /// The view of one opened read-only snapshot (piece 3, 6.1 and 6.2).
    ///
    /// - `Mapped` / `Heap` backing: a **viewed** base over the validated files, zero
    ///   copy: no owned rebuild, nothing of the graph copied into RAM.
    ///   `resident_bytes` is the heap file images (`Heap`) plus the view's fixed
    ///   allocations; [`SessionGraph::mapped_bytes`] the mapped files.
    ///   The view's own allocations (its `Arc<Base>` and empty `Arc<Delta>`) are
    ///   charged to the open's reservation before they are made.
    /// - `LegacyOwned`: a one-time owned base over the rows the open already decoded
    ///   and charged (`rows_charged`), which are kept in place (not copied). How what
    ///   the base builds on them is admitted depends on where the rows came from:
    ///   - a **v2 snapshot** ([`LegacyAdmission::Soft`], O8b): its Arrow batches, id
    ///     indexes and CSR are admitted heuristically first
    ///     (`legacy_admission_factor - 1` times the rows; not a memory bound), then
    ///     trued up to their actual estimate; a true-up above `max_owned` refuses the
    ///     open with `MEMORY_BUDGET_EXCEEDED`;
    ///   - a **v3 snapshot's Arrow fallback** (a refused `graph.csr` under
    ///     `CsrPolicy::FallbackToArrow`; [`LegacyAdmission::Hard`], O8): the hard
    ///     budget. Every allocation of the base (id indexes, the shared CSR builder's
    ///     arrays, the dangling ids, the fixed allocations) is charged as an upper
    ///     bound **before** it is made, refused with `MEMORY_BUDGET_EXCEEDED` if it
    ///     does not fit, and the bounds are settled to the retained structures after
    ///     the build. No Arrow batches are built: [`SessionGraph::arrow_batches`] and a
    ///     compaction with changes are refused (`READ_ONLY_SESSION`) as on a viewed
    ///     base.
    ///
    /// The base holds the open's reservation: the budget is released when the last
    /// view on it drops (dropping `files` and unlinking its directory change nothing
    /// for the view). Arrow batches and compaction are refused on a viewed base
    /// ([`SessionGraph::arrow_batches`], [`SessionGraph::compacted`]).
    pub fn from_snapshot_files(files: SnapshotFiles) -> Result<SessionGraph, EhError> {
        // The charged metadata is kept until the base is built: error messages borrow
        // its snapshot id instead of copying it outside the budget.
        let (backing, meta, _reservation) = files.into_parts();
        let (version, label) = (meta.graph_version, meta.snapshot_id.as_str());
        match backing {
            SnapshotBacking::Mapped(views) | SnapshotBacking::Heap(views) => {
                let held = views.reservation().clone();
                if views.csr.header().graph_version != version {
                    let detail = "graph.csr names another graph version than meta.json";
                    return Err(damaged(label, detail));
                }
                Self::viewed(views.csr, views.nodes, views.edges, Some(held))
            }
            SnapshotBacking::LegacyOwned {
                nodes,
                edges,
                reservation,
                admission,
                rows_charged,
            } => {
                let rows = LegacyRows {
                    version,
                    label,
                    nodes,
                    edges,
                    reservation,
                    rows_charged,
                };
                match admission {
                    LegacyAdmission::Soft => Self::legacy(rows),
                    LegacyAdmission::Hard => Self::legacy_hard(rows),
                }
            }
        }
    }

    /// A viewed base over `csr`, `nodes` and `edges` as given, at the CSR header's
    /// graph version. Views not opened through [`ehgraph_store::SnapshotFiles`]
    /// carry no validation beyond their constructors' and the per-access bounds and
    /// UTF-8 checks (sound, never a panic, but unverified): for tests and tooling.
    /// Read-only snapshots are opened with [`SessionGraph::from_snapshot_files`].
    pub fn from_views(csr: CsrLayout, nodes: ArrowView, edges: ArrowView) -> Result<Self, EhError> {
        Self::viewed(csr, nodes, edges, None)
    }

    fn viewed(
        csr: CsrLayout,
        nodes: ArrowView,
        edges: ArrowView,
        reservation: Option<Arc<Reservation>>,
    ) -> Result<Self, EhError> {
        if nodes.kind() != TableKind::Nodes || edges.kind() != TableKind::Edges {
            return Err(EhError::invalid(
                "a viewed base needs a nodes view and an edges view",
            ));
        }
        let (node_total, edge_total) = (csr.node_count(), csr.edge_count());
        if node_total as usize != nodes.rows() || edge_total as usize != edges.rows() {
            return Err(damaged(
                &csr.header().snapshot_id,
                format!(
                    "graph.csr indexes {} nodes and {} edges but the Arrow files hold {} and {}",
                    node_total,
                    edge_total,
                    nodes.rows(),
                    edges.rows()
                ),
            ));
        }
        let version = csr.header().graph_version;
        let (mut mapped, mut heap) = (0u64, 0u64);
        for bytes in [csr.bytes(), nodes.bytes(), edges.bytes()] {
            let len = bytes.bytes().len() as u64;
            if bytes.is_mapped() {
                mapped += len;
            } else {
                heap += len;
            }
        }
        // The view's own allocations (the `Arc<Base>` and the empty `Arc<Delta>`, both
        // retained) are charged to the open's reservation before they are made; the
        // reservation, held by the base, releases them with everything else of the open.
        if let Some(reservation) = &reservation {
            if !reservation.try_charge_owned(fixed_bytes()) {
                let what = format!("the view of snapshot {}", csr.header().snapshot_id);
                return Err(over_budget(&what, fixed_bytes()));
            }
        }
        let bytes = fixed_bytes() + heap;
        let base = Base {
            store: BaseStore::Viewed(ViewedBase { csr, nodes, edges }),
            bytes,
            mapped,
            node_total,
            edge_total,
            _reservation: reservation,
        };
        Ok(Self {
            version,
            resident_bytes: bytes,
            base_version: version,
            base: Arc::new(base),
            delta: Arc::new(Delta::default()),
        })
    }

    /// The one-time owned base of a **v2** snapshot's `LegacyOwned` backing: soft,
    /// heuristic admission (O8b; see [`SessionGraph::from_snapshot_files`]). Never
    /// used for a v3 snapshot ([`SessionGraph::legacy_hard`]).
    fn legacy(rows: LegacyRows<'_>) -> Result<Self, EhError> {
        rows.check_sorted()?;
        let LegacyRows {
            version,
            label,
            nodes,
            edges,
            reservation,
            rows_charged,
        } = rows;
        // The rows are already charged to the reservation (the store's admission and
        // true-up, exactly `rows_charged`); only what the base builds on them is
        // charged here.
        let factor = u64::from(reservation.legacy_admission_factor().max(2)) - 1;
        let admitted = rows_charged.saturating_mul(factor);
        if !reservation.try_charge_owned(admitted) {
            let what = format!("the session base of v2 snapshot {label} (heuristic admission)");
            return Err(over_budget(&what, admitted));
        }
        let (nodes, edges) = (Rows::Charged(nodes), Rows::Charged(edges));
        let built = Self::from_sorted_unless(version, nodes, edges, &|| false, None);
        let mut graph = match built {
            Ok(graph) => graph.expect("never cancelled"),
            Err(err) => {
                reservation.release_charged_owned(admitted);
                return Err(err);
            }
        };
        // True-up to the actual estimate of what the base added beyond the rows.
        let extra = graph.base.bytes.saturating_sub(rows_charged);
        if extra > admitted {
            if !reservation.try_charge_owned(extra - admitted) {
                drop(graph);
                reservation.release_charged_owned(admitted);
                let what = format!("the session base of v2 snapshot {label}");
                return Err(over_budget(&what, extra));
            }
        } else {
            reservation.release_charged_owned(admitted - extra);
        }
        Arc::get_mut(&mut graph.base)
            .expect("a freshly built base is not shared")
            ._reservation = Some(reservation);
        Ok(graph)
    }

    /// The one-time owned base of a **v3** snapshot's Arrow fallback: the hard budget
    /// of O8 (see [`SessionGraph::from_snapshot_files`]). Every allocation of the
    /// build is charged to the open's reservation before it is made
    /// ([`Precharge`]); a charge that does not fit refuses the open with
    /// `MEMORY_BUDGET_EXCEEDED` and gives every earlier charge back. After the build
    /// the reservation holds exactly `rows_charged` plus the retained structures'
    /// estimate, which is the base's `resident_bytes`.
    fn legacy_hard(rows: LegacyRows<'_>) -> Result<Self, EhError> {
        rows.check_sorted()?;
        let LegacyRows {
            version,
            label,
            nodes,
            edges,
            reservation,
            rows_charged,
        } = rows;
        let mut graph = {
            let precharge = Precharge {
                reservation: &reservation,
                label,
                rows: rows_charged,
                charged: Cell::new(0),
            };
            let (nodes, edges) = (Rows::Charged(nodes), Rows::Charged(edges));
            let hard = Some(&precharge);
            let built = Self::from_sorted_unless(version, nodes, edges, &|| false, hard)?;
            // Declared after `precharge`: on a refused settlement the base is freed
            // first, then every charge is given back.
            let graph = built.expect("never cancelled");
            precharge.settle(graph.base.bytes.saturating_sub(rows_charged))?;
            graph
        };
        Arc::get_mut(&mut graph.base)
            .expect("a freshly built base is not shared")
            ._reservation = Some(reservation);
        Ok(graph)
    }

    /// Predicted `resident_bytes` of the flat view of a graph of `nodes` nodes and
    /// `edges` edges that the store estimates at `graph_bytes` (the sum of
    /// [`Node::approx_bytes`] and [`Edge::approx_bytes`]) and whose edge ids
    /// total `edge_id_bytes`, as `ehgraph_store::Store::head_footprint` reports
    /// them, without building it: O(1).
    ///
    /// The store's estimate is each element's own heap (strings and properties,
    /// the [`Node::heap_bytes`] / [`Edge::heap_bytes`] a view holds too) plus a
    /// per-element share of its maps. Most of that share depends only on the
    /// element type; the rest is copies of the ids: [`Edge::approx_bytes`]
    /// counts each edge id five times where a view holds three (the element, the
    /// id index, the Arrow column), so two copies are subtracted from
    /// `edge_id_bytes`. What is left is the heap; the view then adds what it
    /// holds per element on top: the inline element, the id-index bucket, the
    /// CSR and the Arrow columns that do not depend on the strings. The Arrow
    /// copies of the other strings and the property JSON are not predicted
    /// (their size is not known here), which keeps the prediction low: 0.7x–1.0x
    /// of the built view for the shapes in `tests/view_bytes.rs` (short and long
    /// ids, with and without properties). Other shapes are expected to land
    /// low too, but that is not proven for every graph, so the built view's
    /// exact `resident_bytes` stays the final check when it is cached.
    pub fn estimate_from_store(
        graph_bytes: u64,
        nodes: u64,
        edges: u64,
        edge_id_bytes: u64,
    ) -> u64 {
        let string = std::mem::size_of::<String>() as u64;
        let node = std::mem::size_of::<Node>() as u64;
        let edge = std::mem::size_of::<Edge>() as u64;
        // The store's per-element map share (see `Node::approx_bytes` and
        // `Edge::approx_bytes`): the parts that depend only on the element
        // type, plus the two edge-id copies a view does not hold.
        let store_node = 2 * (string + node);
        let store_edge = 2 * (string + edge) + 3 * string + 4 * string;
        let heap = graph_bytes.saturating_sub(
            nodes
                .saturating_mul(store_node)
                .saturating_add(edges.saturating_mul(store_edge))
                .saturating_add(edge_id_bytes.saturating_mul(2)),
        );
        let id_entry = std::mem::size_of::<(String, u32)>() as u64;
        let indexes =
            table_bytes_u64(nodes, id_entry).saturating_add(table_bytes_u64(edges, id_entry));
        let u32_bytes = std::mem::size_of::<u32>() as u64;
        let csr = (2 * u32_bytes)
            .saturating_mul(nodes.saturating_add(1))
            .saturating_add((2 * u32_bytes).saturating_mul(edges));
        let rows = nodes
            .saturating_mul(node + ARROW_NODE_ROW_BYTES)
            .saturating_add(edges.saturating_mul(edge + ARROW_EDGE_ROW_BYTES));
        let requested = heap
            .saturating_add(indexes)
            .saturating_add(csr)
            .saturating_add(rows);
        let with_overhead = requested.saturating_add(requested / 100 * ALLOCATOR_OVERHEAD_PERCENT);
        with_overhead / 100 * STORE_PREDICTION_PERCENT
    }

    /// This view rebuilt as a flat base with an empty delta, at the same version.
    /// Reads equal a fresh [`SessionGraph::from_materialized`] at `version`
    /// (`nodes()` / `edges()` already yield the merged elements in id order), but
    /// this needs no store access: background head-view compaction builds from the
    /// cached view, so it holds the store lock for no time at all.
    ///
    /// Public because that compaction lives in another crate (`ehgraph-api`'s
    /// head-view cache); it is an ordinary, side-effect-free read of this view.
    ///
    /// On a viewed (read-only snapshot) base, and on the hard-budgeted base of a v3
    /// snapshot's Arrow fallback, it never builds anything: with no delta it returns
    /// a view sharing the same base; with a delta it is refused with
    /// `READ_ONLY_SESSION` (R6-P3-03).
    pub fn compacted(&self) -> Result<Self, EhError> {
        Ok(self.compacted_unless(&|| false)?.expect("never cancelled"))
    }

    /// [`SessionGraph::compacted`], giving up (`Ok(None)`) as soon as `cancelled`
    /// returns `true`. It is checked before each of the node and edge copies
    /// allocates, every `CANCEL_CHECK_EVERY` (4096) elements within them, after
    /// the edge copy, then throughout the base build (see
    /// [`SessionGraph::from_sorted_unless`]: after each phase, before each Arrow
    /// column and every `CANCEL_CHECK_EVERY` elements of each per-element loop,
    /// the Arrow columns and the shared CSR builder's passes included), and once
    /// more after the build, so a compaction that went stale during the last step
    /// is not returned as a success. A stale compaction stops (and drops whatever
    /// it copied or built) within a few thousand elements instead of building a
    /// whole base.
    ///
    /// With `n` nodes and `m` edges in the view, `d` dangling ids (edge endpoints
    /// that are not nodes) and `p(k)` the nonzero multiples of
    /// `CANCEL_CHECK_EVERY` below `k` (`(k - 1) / 4096`, 0 for `k == 0`), a
    /// build that is never cancelled calls `cancelled`
    /// `36 + 15 p(n) + 17 p(m) + p(d)` times:
    /// - 36 fixed checks: 2 before the copies, 1 after them, 5 build phase checks
    ///   (after each Arrow batch, each id index and the CSR), 1 before each of the
    ///   11 node and 13 edge Arrow columns, the CSR builder's 3 (see
    ///   [`ehgraph_store::csr::CsrBuild::from_source_unless`]), and 1 after the
    ///   build;
    /// - `p(n)` in each pass over the nodes: the node copy, each of the 11 node
    ///   columns, the node index and the CSR builder's two prefix sums (15);
    /// - `p(m)` in each pass over the edges: the edge copy, each of the 13 edge
    ///   columns, the edge index and the CSR builder's endpoint and fill passes
    ///   (17; both per edge, so a hub node's adjacency is polled inside too);
    /// - `p(d)` in the copy of the dangling ids.
    ///
    /// `cancelled` may take a lock: it is never called per element.
    pub fn compacted_unless(&self, cancelled: &dyn Fn() -> bool) -> Result<Option<Self>, EhError> {
        if self.base.refuses_materialization() {
            if self.delta.is_empty() {
                return Ok(Some(self.clone()));
            }
            return Err(read_only("compacting a view with changes"));
        }
        if self.delta.is_empty() && self.base_version == self.version {
            return Ok(Some(self.clone()));
        }
        let copy = owned_unless(self.nodes(), self.node_count(), cancelled, |n| n.to_node())?;
        let Some(nodes) = copy else {
            return Ok(None);
        };
        // The edge copy checks before it allocates: no separate check here.
        let copy = owned_unless(self.edges(), self.edge_count(), cancelled, |e| e.to_edge())?;
        let Some(edges) = copy else {
            return Ok(None);
        };
        if cancelled() {
            return Ok(None);
        }
        let (nodes, edges) = (Rows::Plain(nodes), Rows::Plain(edges));
        let built = Self::from_sorted_unless(self.version, nodes, edges, cancelled, None)?;
        let Some(built) = built else {
            return Ok(None);
        };
        // Went stale during the last build step: the caller would only discard it
        // (and count it as a successful compaction).
        if cancelled() {
            return Ok(None);
        }
        Ok(Some(built))
    }

    /// The flat base of `nodes` / `edges`, each sorted by id with unique ids.
    fn from_sorted(version: u64, nodes: Vec<Node>, edges: Vec<Edge>) -> Result<Self, EhError> {
        let (nodes, edges) = (Rows::Plain(nodes), Rows::Plain(edges));
        let built = Self::from_sorted_unless(version, nodes, edges, &|| false, None)?;
        Ok(built.expect("never cancelled"))
    }

    /// [`SessionGraph::from_sorted`], giving up (`Ok(None)`, everything built so
    /// far dropped) as soon as `cancelled` returns `true`.
    ///
    /// The node and edge counts are checked first, before anything is allocated
    /// ([`layout_counts`]): a graph that layout 1 cannot index is refused with
    /// `invalid("graph too large for graph.csr layout 1")`, never truncated. The
    /// adjacency (CSR, dangling ids) comes from the one shared builder,
    /// [`ehgraph_store::csr::CsrBuild::from_source_unless`], the snapshot writer's.
    ///
    /// `cancelled` is checked after each of the first five phases (the node batch,
    /// the edge batch, each id index, the CSR), and inside the long loops: before
    /// each column and every [`CANCEL_CHECK_EVERY`] elements of each column of the
    /// node and edge Arrow batches ([`ehgraph_store::nodes_to_batch_unless`] /
    /// [`ehgraph_store::edges_to_batch_unless`], built a column at a time as the
    /// non-cancelling builders always have), every `CANCEL_CHECK_EVERY` elements of
    /// both id indexes and of the dangling-id copy, and as the CSR builder documents
    /// (3 fixed polls, then per node in its prefix sums and per edge in its endpoint
    /// and fill passes).
    ///
    /// With `hard` (the base of a v3 snapshot's Arrow fallback, O8) every allocation
    /// is charged to its reservation before it is made: an upper bound of each id
    /// index, [`build_heap_bound`] for the CSR builder, the exact dangling-id copy and
    /// the fixed `Arc`s; no Arrow batches are built; and `resident_bytes` is the
    /// rows' charge plus the retained structures' estimate.
    fn from_sorted_unless(
        version: u64,
        nodes: Rows<Node>,
        edges: Rows<Edge>,
        cancelled: &dyn Fn() -> bool,
        hard: Option<&Precharge<'_>>,
    ) -> Result<Option<Self>, EhError> {
        // Layout-1 representability before anything is allocated or cast: every
        // ordinal below and every iteration range of the base is a checked `u32`.
        let (node_total, edge_total) = layout_counts(nodes.len(), edges.len())?;
        let node_rows: &[Node] = nodes.as_slice();
        let edge_rows: &[Edge] = edges.as_slice();
        let batches = if hard.is_some() {
            None
        } else {
            let Some(node_batch) = nodes_to_batch_unless(node_rows, cancelled)? else {
                return Ok(None);
            };
            if cancelled() {
                return Ok(None);
            }
            let Some(edge_batch) = edges_to_batch_unless(edge_rows, cancelled)? else {
                return Ok(None);
            };
            if cancelled() {
                return Ok(None);
            }
            Some((node_batch, edge_batch))
        };
        if let Some(charge) = hard {
            let ids = node_rows.iter().map(|n| n.id.len());
            charge.charge(index_bound(node_rows.len(), ids))?;
        }
        let mut node_index = HashMap::with_capacity(node_rows.len());
        for (node, ordinal) in node_rows.iter().zip(0u32..) {
            if cancelled_at(ordinal as usize, cancelled) {
                return Ok(None);
            }
            node_index.insert(node.id.clone(), ordinal);
        }
        if cancelled() {
            return Ok(None);
        }
        if let Some(charge) = hard {
            let ids = edge_rows.iter().map(|e| e.id.len());
            charge.charge(index_bound(edge_rows.len(), ids))?;
        }
        let mut edge_index = HashMap::with_capacity(edge_rows.len());
        for (edge, ordinal) in edge_rows.iter().zip(0u32..) {
            if cancelled_at(ordinal as usize, cancelled) {
                return Ok(None);
            }
            edge_index.insert(edge.id.clone(), ordinal);
        }
        if cancelled() {
            return Ok(None);
        }
        if let Some(charge) = hard {
            let (n, m) = (u64::from(node_total), u64::from(edge_total));
            charge.charge(build_heap_bound(n, m).unwrap_or(u64::MAX))?;
        }
        let source = SliceSource {
            nodes: node_rows,
            edges: edge_rows,
        };
        let Some(build) = CsrBuild::from_source_unless(&source, cancelled)? else {
            return Ok(None);
        };
        if cancelled() {
            return Ok(None);
        }
        let CsrBuild {
            node_count: _,
            edge_count: _,
            endpoints,
            out_offsets,
            out_edges,
            in_offsets,
            in_edges,
            dangling: dangling_ids,
        } = build;
        // The owned base finds endpoints through its node index.
        drop(endpoints);
        if let Some(charge) = hard {
            let string = std::mem::size_of::<String>() as u64;
            let ids = dangling_ids.iter().map(|id| id.len() as u64).sum::<u64>();
            let slots = (dangling_ids.len() as u64).saturating_mul(string);
            charge.charge(slots.saturating_add(ids))?;
        }
        let mut dangling = Vec::with_capacity(dangling_ids.len());
        for (i, id) in dangling_ids.iter().enumerate() {
            if cancelled_at(i, cancelled) {
                return Ok(None);
            }
            dangling.push((*id).to_string());
        }
        drop(dangling_ids);
        let owned = OwnedBase {
            nodes,
            edges,
            batches,
            node_index,
            edge_index,
            out_offsets,
            out_edges,
            in_offsets,
            in_edges,
            dangling,
        };
        let bytes = match hard {
            Some(charge) => {
                // The `Arc<Base>` and the empty `Arc<Delta>` below.
                charge.charge(fixed_bytes())?;
                charge
                    .rows
                    .saturating_add(with_overhead(owned.structure_bytes()))
            }
            None => owned.estimate_bytes(),
        };
        let base = Base {
            store: BaseStore::Owned(owned),
            bytes,
            mapped: 0,
            node_total,
            edge_total,
            _reservation: None,
        };
        Ok(Some(Self {
            version,
            resident_bytes: bytes,
            base_version: version,
            base: Arc::new(base),
            delta: Arc::new(Delta::default()),
        }))
    }

    /// The version of the flat base under the delta. An empty delta means the
    /// elements equal the base's, though `version` may be later (a batch of no-op
    /// deactivations moves the version without changing any element).
    pub fn base_version(&self) -> u64 {
        self.base_version
    }

    /// Whether `self` and `other` sit on the same flat base, so dropping one while
    /// the other lives frees only its delta (cheap), never the base (O(graph)).
    pub fn shares_base(&self, other: &SessionGraph) -> bool {
        Arc::ptr_eq(&self.base, &other.base)
    }

    /// Whether `self` and `other` hold the very same delta allocation. Each
    /// [`SessionGraph::advance`] copies the delta, so views at different
    /// versions on one base hold distinct deltas, each its own memory.
    pub fn shares_delta(&self, other: &SessionGraph) -> bool {
        Arc::ptr_eq(&self.delta, &other.delta)
    }

    /// Whether the base is a zero-copy view of a read-only snapshot's files
    /// ([`SessionGraph::from_snapshot_files`] of a `Mapped` or `Heap` backing).
    pub fn is_viewed(&self) -> bool {
        self.base.is_viewed()
    }

    /// Estimated resident bytes of the flat base alone (shared by every view
    /// on it); `resident_bytes` is this plus [`SessionGraph::delta_bytes`].
    pub fn base_bytes(&self) -> u64 {
        self.base.bytes
    }

    /// File-backed bytes of a viewed base (its mapped `graph.csr` and Arrow
    /// files); 0 for an owned base or a `Heap` backing (whose bytes are resident).
    pub fn mapped_bytes(&self) -> u64 {
        self.base.mapped
    }

    /// Estimated resident bytes of this view's own delta.
    pub fn delta_bytes(&self) -> u64 {
        self.delta.bytes
    }

    /// Elements (nodes plus edges) changed after the base.
    pub fn delta_len(&self) -> usize {
        self.delta.len()
    }

    /// Nodes plus edges of the base.
    pub fn base_len(&self) -> usize {
        self.base.node_count() + self.base.edge_count()
    }

    /// Largest delta worth carrying over a base of this size, in elements:
    /// `clamp(sqrt(2 * (nodes + edges)), 256, 8192)`. Copying the delta costs
    /// O(delta) per commit and a rebuild O(base) per `limit` commits; this balances
    /// the two.
    pub fn delta_limit(&self) -> usize {
        ((2.0 * self.base_len() as f64).sqrt() as usize).clamp(256, 8192)
    }

    /// Arrow `(nodes, edges)` batches of this view's version, in id order: what a
    /// fresh rebuild at `version` holds. With no delta these are the resident base
    /// batches (cheap `Arc` clones); otherwise they are built from the merged view
    /// and not retained, so `resident_bytes` stays exact. There is no accessor for
    /// the base batches alone: a view never exposes a version other than its own.
    ///
    /// Refused with `READ_ONLY_SESSION` on a viewed base and on the hard-budgeted
    /// base of a v3 snapshot's Arrow fallback: they hold no batches, and building
    /// them would copy the snapshot into RAM (R6-P3-03).
    pub fn arrow_batches(
        &self,
    ) -> Result<(arrow_array::RecordBatch, arrow_array::RecordBatch), EhError> {
        let BaseStore::Owned(owned) = &self.base.store else {
            return Err(read_only("arrow_batches"));
        };
        let Some((node_batch, edge_batch)) = &owned.batches else {
            return Err(read_only("arrow_batches"));
        };
        if self.delta.is_empty() {
            return Ok((node_batch.clone(), edge_batch.clone()));
        }
        let nodes: Vec<Node> = self
            .nodes()
            .map(|n| n.and_then(|n| n.to_node()))
            .collect::<Result<_, _>>()?;
        let edges: Vec<Edge> = self
            .edges()
            .map(|e| e.and_then(|e| e.to_edge()))
            .collect::<Result<_, _>>()?;
        Ok((nodes_to_batch(&nodes)?, edges_to_batch(&edges)?))
    }

    /// Every node, in id order (as a rebuild lists them). On a viewed base each
    /// item is a row handle (nothing is copied).
    pub fn nodes(&self) -> impl Iterator<Item = Result<NodeRef<'_>, EhError>> + '_ {
        let base: &Base = &self.base;
        Merged::new(
            (0..base.node_total).map(move |ord| base.node_at(ord)),
            &self.delta.new_nodes,
            &self.delta.nodes,
            self.delta.is_empty(),
        )
    }

    /// Every edge, in id order.
    pub fn edges(&self) -> impl Iterator<Item = Result<EdgeRef<'_>, EhError>> + '_ {
        let base: &Base = &self.base;
        Merged::new(
            (0..base.edge_total).map(move |ord| base.edge_at(ord)),
            &self.delta.new_edges,
            &self.delta.edges,
            self.delta.is_empty(),
        )
    }

    pub fn node_count(&self) -> usize {
        self.base.node_count() + self.delta.new_nodes.len()
    }

    pub fn edge_count(&self) -> usize {
        self.base.edge_count() + self.delta.new_edges.len()
    }

    /// The view at the last version of `batches`, which must be the contiguous
    /// committed batches right after `self.version`. `self` is not changed.
    ///
    /// `None` means "rebuild instead": a version gap, a change the delta does not
    /// patch (a node reactivated, or created at a dangling base edge endpoint, an
    /// element missing or of the other kind), a delta over `limit` elements, or (on
    /// a viewed base only) a base read that failed ([`SessionGraph::try_advance`]
    /// returns that error).
    pub fn advance(&self, batches: &[Arc<ChangeBatch>], limit: usize) -> Option<SessionGraph> {
        self.try_advance(batches, limit).ok().flatten()
    }

    /// [`SessionGraph::advance`], returning a failed base read (a damaged viewed
    /// base) as an error. Changed base elements are copied into the delta
    /// (copy-on-write); the base itself is never copied.
    pub fn try_advance(
        &self,
        batches: &[Arc<ChangeBatch>],
        limit: usize,
    ) -> Result<Option<SessionGraph>, EhError> {
        if batches.is_empty() {
            return Ok(Some(self.clone()));
        }
        let mut delta = (*self.delta).clone();
        let mut version = self.version;
        for batch in batches {
            if batch.graph_version != version + 1 {
                return Ok(None);
            }
            for op in &batch.ops {
                if apply_op(&self.base, &mut delta, op, batch.graph_version)?.is_none() {
                    return Ok(None);
                }
            }
            version = batch.graph_version;
            if delta.len() > limit {
                return Ok(None);
            }
        }
        Ok(Some(SessionGraph {
            version,
            resident_bytes: self.base.bytes + delta.bytes,
            base_version: self.base_version,
            base: self.base.clone(),
            delta: Arc::new(delta),
        }))
    }

    /// The node `id`, if any (active or not).
    pub fn node(&self, id: &str) -> Result<Option<NodeRef<'_>>, EhError> {
        if !self.delta.is_empty() {
            if let Some(node) = self.delta.nodes.get(id) {
                return Ok(Some(NodeRef::owned(node)));
            }
        }
        self.base.node(id)
    }

    /// The edge `id`, if any (active or not).
    pub fn edge(&self, id: &str) -> Result<Option<EdgeRef<'_>>, EhError> {
        if !self.delta.is_empty() {
            if let Some(edge) = self.delta.edges.get(id) {
                return Ok(Some(EdgeRef::owned(edge)));
            }
        }
        self.base.edge(id)
    }

    /// Whether `id` is an active node.
    fn node_active(&self, id: &str) -> Result<bool, EhError> {
        Ok(match self.node(id)? {
            Some(node) => node.active()?,
            None => false,
        })
    }

    /// Active outgoing edges of an active node (empty for an unknown id), in id
    /// order; only edges whose other endpoint is an active node.
    pub fn out_edges(&self, id: &str) -> Result<Vec<EdgeRef<'_>>, EhError> {
        self.adjacent(id, true)
    }

    /// Active incoming edges of an active node (empty for an unknown id).
    pub fn in_edges(&self, id: &str) -> Result<Vec<EdgeRef<'_>>, EhError> {
        self.adjacent(id, false)
    }

    fn adjacent(&self, id: &str, out: bool) -> Result<Vec<EdgeRef<'_>>, EhError> {
        if self.delta.is_empty() {
            return self.base.csr_edges(out, id);
        }
        if !self.node_active(id)? {
            return Ok(Vec::new());
        }
        // Base CSR edges the delta did not touch: still active; their endpoints were
        // active at the base and may have been deactivated since.
        let mut base: Vec<(&str, EdgeRef<'_>)> = Vec::new();
        for e in self.base.csr_edges(out, id)? {
            let eid = e.id()?;
            if self.delta.edges.contains_key(eid) {
                continue;
            }
            if !self.node_active(if out { e.dst()? } else { e.src()? })? {
                continue;
            }
            base.push((eid, e));
        }
        let index = if out {
            &self.delta.out
        } else {
            &self.delta.inn
        };
        let mut extra: Vec<(&str, EdgeRef<'_>)> = Vec::new();
        for eid in index.get(id).into_iter().flatten() {
            let Some(e) = self.delta.edges.get(eid) else {
                continue;
            };
            if e.active && self.node_active(&e.src)? && self.node_active(&e.dst)? {
                extra.push((e.id.as_str(), EdgeRef::owned(e)));
            }
        }
        if extra.is_empty() {
            return Ok(base.into_iter().map(|(_, e)| e).collect());
        }
        let mut merged = Vec::with_capacity(base.len() + extra.len());
        let (mut a, mut b) = (base.into_iter().peekable(), extra.into_iter().peekable());
        loop {
            let take_a = match (a.peek(), b.peek()) {
                (Some(x), Some(y)) => x.0 < y.0,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) => break,
            };
            let next = if take_a { a.next() } else { b.next() };
            merged.push(next.expect("peeked").1);
        }
        Ok(merged)
    }

    pub fn query(&self, query: &NodeQuery) -> Result<Page<Node>, EhError> {
        let mut matched: Vec<(&str, NodeRef<'_>)> = Vec::new();
        for node in self.nodes() {
            let node = node?;
            if query.matches(node)? {
                matched.push((node.id()?, node));
            }
        }
        matched.sort_by(|a, b| a.0.cmp(b.0));
        page_after(matched, query.cursor.as_deref(), query.limit, |item| item.0)
            .try_map(|(_, node)| node.to_node())
    }

    pub fn neighbors(&self, query: &NeighborQuery) -> Result<Page<Edge>, EhError> {
        let Some(node) = self.node(&query.node_id)? else {
            return Err(EhError::not_found(format!(
                "node {} not found",
                query.node_id
            )));
        };
        if !node.active()? && query.active_only {
            return Err(EhError::not_found(format!(
                "node {} is inactive",
                query.node_id
            )));
        }
        let mut edges = Vec::new();
        if matches!(query.direction, Direction::Out | Direction::Both) {
            edges.extend(self.out_edges(&query.node_id)?);
        }
        if matches!(query.direction, Direction::In | Direction::Both) {
            edges.extend(self.in_edges(&query.node_id)?);
        }
        let mut keyed: Vec<(&str, EdgeRef<'_>)> = Vec::with_capacity(edges.len());
        for edge in edges {
            if let Some(type_name) = &query.edge_type {
                if edge.type_name()? != type_name.as_str() {
                    continue;
                }
            }
            keyed.push((edge.id()?, edge));
        }
        keyed.sort_by(|a, b| a.0.cmp(b.0));
        keyed.dedup_by(|a, b| a.0 == b.0);
        page_after(keyed, query.cursor.as_deref(), query.limit, |item| item.0)
            .try_map(|(_, edge)| edge.to_edge())
    }

    pub fn subgraph(&self, query: &SubgraphQuery) -> Result<Subgraph, EhError> {
        for seed in &query.seeds {
            let Some(node) = self.node(seed)? else {
                return Err(EhError::not_found(format!("seed {seed} not found")));
            };
            if !node.active()? {
                return Err(EhError::invalid(format!("seed {seed} is inactive")));
            }
        }
        if self.delta.is_empty() {
            return self.base.subgraph(query);
        }
        // The same walk as `Base::subgraph`, keyed by id over the merged view.
        let mut nodes = Vec::new();
        let mut seen: HashMap<&str, u32> = HashMap::new();
        let mut frontier: VecDeque<&str> = VecDeque::new();
        for seed in &query.seeds {
            let node = self.node(seed)?.expect("checked");
            let id = node.id()?;
            if seen.insert(id, 0).is_none() {
                nodes.push(node.to_node()?);
                frontier.push_back(id);
            }
        }
        let mut edges = Vec::new();
        let mut truncated = false;
        while let Some(id) = frontier.pop_front() {
            let depth = seen[id];
            if depth >= query.k {
                continue;
            }
            for edge in self.out_edges(id)? {
                if let Some(types) = &query.edge_types {
                    let t = edge.type_name()?;
                    if !types.iter().any(|x| x.as_str() == t) {
                        continue;
                    }
                }
                let Some(dst) = self.node(edge.dst()?)? else {
                    continue;
                };
                if !dst.active()? {
                    continue;
                }
                let dst_id = dst.id()?;
                if !seen.contains_key(dst_id) && nodes.len() >= query.max_nodes {
                    truncated = true;
                    continue;
                }
                edges.push(edge.to_edge()?);
                if let std::collections::hash_map::Entry::Vacant(slot) = seen.entry(dst_id) {
                    slot.insert(depth + 1);
                    nodes.push(dst.to_node()?);
                    frontier.push_back(dst_id);
                }
            }
        }
        Ok(Subgraph {
            nodes,
            edges,
            truncated,
        })
    }

    pub fn path(&self, query: &PathQuery) -> Result<PathResult, EhError> {
        let src = self
            .node(&query.src)?
            .ok_or_else(|| EhError::not_found(format!("node {} not found", query.src)))?;
        let dst = self
            .node(&query.dst)?
            .ok_or_else(|| EhError::not_found(format!("node {} not found", query.dst)))?;
        if !src.active()? || !dst.active()? {
            return Err(EhError::not_found(
                "path endpoints must be active nodes".to_string(),
            ));
        }
        let (src, dst) = (src.id()?, dst.id()?);
        if src == dst {
            return Ok(PathResult {
                found: true,
                nodes: vec![query.src.clone()],
                edges: vec![],
            });
        }
        if self.delta.is_empty() {
            return self.base.path(query);
        }
        let mut prev: HashMap<&str, (&str, &str)> = HashMap::new();
        let mut queue = VecDeque::from([src]);
        let mut seen: HashMap<&str, u32> = HashMap::from([(src, 0u32)]);
        let mut found = false;
        while let Some(id) = queue.pop_front() {
            let depth = seen[id];
            if depth >= query.max_hops {
                continue;
            }
            for edge in self.out_edges(id)? {
                if let Some(types) = &query.edge_types {
                    let t = edge.type_name()?;
                    if !types.iter().any(|x| x.as_str() == t) {
                        continue;
                    }
                }
                let Some(next) = self.node(edge.dst()?)? else {
                    continue;
                };
                let next_id = next.id()?;
                if seen.contains_key(next_id) || !next.active()? {
                    continue;
                }
                prev.insert(next_id, (id, edge.id()?));
                seen.insert(next_id, depth + 1);
                if next_id == dst {
                    found = true;
                    break;
                }
                queue.push_back(next_id);
            }
            if found {
                break;
            }
        }
        if !found {
            return Ok(PathResult {
                found: false,
                nodes: vec![],
                edges: vec![],
            });
        }
        let mut node_ids = vec![dst.to_string()];
        let mut edge_ids = Vec::new();
        let mut cursor = dst;
        while cursor != src {
            let (prev_node, edge) = prev[cursor];
            edge_ids.push(edge.to_string());
            node_ids.push(prev_node.to_string());
            cursor = prev_node;
        }
        node_ids.reverse();
        edge_ids.reverse();
        Ok(PathResult {
            found: true,
            nodes: node_ids,
            edges: edge_ids,
        })
    }
}

impl Base {
    /// Breadth-first walk over ordinals on [`CsrSlices`] (seeds already checked).
    fn subgraph(&self, query: &SubgraphQuery) -> Result<Subgraph, EhError> {
        let csr = self.csr()?;
        let mut nodes = Vec::new();
        let mut seen: HashMap<u32, u32> = HashMap::new();
        let mut frontier: VecDeque<u32> = VecDeque::new();
        for seed in &query.seeds {
            let Some(ord) = self.node_ord(seed)? else {
                return Err(EhError::not_found(format!("seed {seed} not found")));
            };
            if seen.insert(ord, 0).is_none() {
                nodes.push(self.node_at(ord).to_node()?);
                frontier.push_back(ord);
            }
        }
        let mut edges = Vec::new();
        let mut truncated = false;
        while let Some(ord) = frontier.pop_front() {
            let depth = seen[&ord];
            if depth >= query.k {
                continue;
            }
            for &edge_ord in csr.ords(true, ord)? {
                let edge = self.edge_at(edge_ord);
                if let Some(types) = &query.edge_types {
                    let t = edge.type_name()?;
                    if !types.iter().any(|x| x.as_str() == t) {
                        continue;
                    }
                }
                let Some(dst) = self.edge_dst_ord(edge_ord)? else {
                    continue;
                };
                if !self.node_at(dst).active()? {
                    continue;
                }
                if !seen.contains_key(&dst) && nodes.len() >= query.max_nodes {
                    truncated = true;
                    continue;
                }
                edges.push(edge.to_edge()?);
                // Never overwrite a known depth: a seed reached from another seed
                // keeps depth 0, or its own out-edges are skipped (noetl/ehgraph#20).
                if let std::collections::hash_map::Entry::Vacant(slot) = seen.entry(dst) {
                    slot.insert(depth + 1);
                    nodes.push(self.node_at(dst).to_node()?);
                    frontier.push_back(dst);
                }
            }
        }
        Ok(Subgraph {
            nodes,
            edges,
            truncated,
        })
    }

    /// Breadth-first shortest path over ordinals on [`CsrSlices`] (endpoints
    /// checked, distinct).
    fn path(&self, query: &PathQuery) -> Result<PathResult, EhError> {
        let csr = self.csr()?;
        let missing = |id: &str| EhError::not_found(format!("node {id} not found"));
        let src = self
            .node_ord(&query.src)?
            .ok_or_else(|| missing(&query.src))?;
        let dst = self
            .node_ord(&query.dst)?
            .ok_or_else(|| missing(&query.dst))?;
        let mut prev: HashMap<u32, (u32, u32)> = HashMap::new();
        let mut queue = VecDeque::from([src]);
        let mut seen = HashMap::from([(src, 0u32)]);
        let mut found = false;
        while let Some(ord) = queue.pop_front() {
            let depth = seen[&ord];
            if depth >= query.max_hops {
                continue;
            }
            for &edge_ord in csr.ords(true, ord)? {
                if let Some(types) = &query.edge_types {
                    let t = self.edge_at(edge_ord).type_name()?;
                    if !types.iter().any(|x| x.as_str() == t) {
                        continue;
                    }
                }
                let Some(next) = self.edge_dst_ord(edge_ord)? else {
                    continue;
                };
                if seen.contains_key(&next) || !self.node_at(next).active()? {
                    continue;
                }
                prev.insert(next, (ord, edge_ord));
                seen.insert(next, depth + 1);
                if next == dst {
                    found = true;
                    break;
                }
                queue.push_back(next);
            }
            if found {
                break;
            }
        }
        if !found {
            return Ok(PathResult {
                found: false,
                nodes: vec![],
                edges: vec![],
            });
        }
        let mut node_ords = vec![dst];
        let mut edge_ords = Vec::new();
        let mut cursor = dst;
        while cursor != src {
            let (prev_node, edge_ord) = prev[&cursor];
            edge_ords.push(edge_ord);
            node_ords.push(prev_node);
            cursor = prev_node;
        }
        node_ords.reverse();
        edge_ords.reverse();
        let nodes = node_ords
            .into_iter()
            .map(|ord| self.node_at(ord).id().map(str::to_string))
            .collect::<Result<Vec<_>, _>>()?;
        let edges = edge_ords
            .into_iter()
            .map(|ord| self.edge_at(ord).id().map(str::to_string))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(PathResult {
            found: true,
            nodes,
            edges,
        })
    }
}

/// `(active, active in the base)` of node `id`: from its delta image or the base.
fn prior_node_active(
    base: &Base,
    delta: &Delta,
    id: &str,
) -> Result<(Option<bool>, Option<bool>), EhError> {
    let in_base = match base.node(id)? {
        Some(node) => Some(node.active()?),
        None => None,
    };
    let prior = match delta.nodes.get(id) {
        Some(node) => Some(node.active),
        None => in_base,
    };
    Ok((prior, in_base))
}

/// Apply one committed op to `delta`, exactly as `MaterializedGraph::apply_op`
/// changes the store's graph. `Ok(None)` when the delta cannot represent the
/// result; an error when a viewed base could not be read.
fn apply_op(
    base: &Base,
    delta: &mut Delta,
    op: &StoredOp,
    version: u64,
) -> Result<Option<()>, EhError> {
    match op {
        StoredOp::UpsertNode { node } => {
            if delta.edges.contains_key(&node.id) || base.has_edge(&node.id)? {
                return Ok(None);
            }
            let (prior, in_base) = prior_node_active(base, delta, &node.id)?;
            match prior {
                // Reactivating a node inactive in the base would make base edges
                // traversable that the base CSR left out. A node active in the base
                // (deactivated only in the delta) keeps its CSR edges, which reads
                // filter on the current active flag, so it needs no rebuild.
                Some(prior_active) => {
                    if !prior_active && node.active && in_base.is_none_or(|active| !active) {
                        return Ok(None);
                    }
                }
                None => {
                    if base.is_dangling(&node.id)? {
                        return Ok(None);
                    }
                }
            }
            put_node(base, delta, node.clone())?;
        }
        StoredOp::UpsertEdge { edge } => {
            if delta.nodes.contains_key(&edge.id) || base.has_node(&edge.id)? {
                return Ok(None);
            }
            put_edge(base, delta, edge.clone())?;
        }
        StoredOp::DeactivateNode { id, ts_ms } => {
            // Copy-on-write: only an active prior is copied (into the delta).
            let prior = match delta.nodes.get(id) {
                Some(node) => node.active.then(|| node.clone()),
                None => match base.node(id)? {
                    Some(node) => {
                        if node.active()? {
                            Some(node.to_node()?)
                        } else {
                            None
                        }
                    }
                    None => return Ok(None),
                },
            };
            if let Some(mut node) = prior {
                node.active = false;
                node.last_seen = *ts_ms;
                node.version_updated = version;
                put_node(base, delta, node)?;
            }
        }
        StoredOp::DeactivateEdge { id, ts_ms } => {
            let prior = match delta.edges.get(id) {
                Some(edge) => edge.active.then(|| edge.clone()),
                None => match base.edge(id)? {
                    Some(edge) => {
                        if edge.active()? {
                            Some(edge.to_edge()?)
                        } else {
                            None
                        }
                    }
                    None => return Ok(None),
                },
            };
            if let Some(mut edge) = prior {
                edge.active = false;
                edge.last_seen = *ts_ms;
                edge.version_updated = version;
                put_edge(base, delta, edge)?;
            }
        }
    }
    Ok(Some(()))
}

fn node_cost(node: &Node) -> u64 {
    node.approx_bytes() + node.id.len() as u64 + 32
}

fn edge_cost(edge: &Edge) -> u64 {
    edge.approx_bytes() + 3 * edge.id.len() as u64 + 96
}

fn put_node(base: &Base, delta: &mut Delta, node: Node) -> Result<(), EhError> {
    if !base.has_node(&node.id)? {
        delta.new_nodes.insert(node.id.clone());
    }
    delta.bytes += node_cost(&node);
    if let Some(old) = delta.nodes.insert(node.id.clone(), node) {
        delta.bytes = delta.bytes.saturating_sub(node_cost(&old));
    }
    Ok(())
}

fn put_edge(base: &Base, delta: &mut Delta, edge: Edge) -> Result<(), EhError> {
    if !base.has_edge(&edge.id)? {
        delta.new_edges.insert(edge.id.clone());
    }
    if let Some(old) = delta.edges.get(&edge.id) {
        let (src, dst) = (old.src.clone(), old.dst.clone());
        unindex(&mut delta.out, &src, &edge.id);
        unindex(&mut delta.inn, &dst, &edge.id);
    }
    delta
        .out
        .entry(edge.src.clone())
        .or_default()
        .insert(edge.id.clone());
    delta
        .inn
        .entry(edge.dst.clone())
        .or_default()
        .insert(edge.id.clone());
    delta.bytes += edge_cost(&edge);
    if let Some(old) = delta.edges.insert(edge.id.clone(), edge) {
        delta.bytes = delta.bytes.saturating_sub(edge_cost(&old));
    }
    Ok(())
}

fn unindex(index: &mut HashMap<String, BTreeSet<String>>, key: &str, id: &str) {
    if let Some(set) = index.get_mut(key) {
        set.remove(id);
        if set.is_empty() {
            index.remove(key);
        }
    }
}

/// Base elements (id order) through their delta images, merged with the delta's
/// new ids (id order): the order a rebuild yields. After a failed base read it
/// yields that error once and ends.
struct Merged<'a, H: Element<'a>, I: Iterator<Item = H>> {
    base: std::iter::Peekable<I>,
    new: std::iter::Peekable<std::collections::btree_set::Iter<'a, String>>,
    images: &'a HashMap<String, H::Owned>,
    plain: bool,
    failed: bool,
}

impl<'a, H: Element<'a>, I: Iterator<Item = H>> Merged<'a, H, I> {
    fn new(
        base: I,
        new: &'a BTreeSet<String>,
        images: &'a HashMap<String, H::Owned>,
        plain: bool,
    ) -> Self {
        Self {
            base: base.peekable(),
            new: new.iter().peekable(),
            images,
            plain,
            failed: false,
        }
    }

    fn fail(&mut self, err: EhError) -> Option<Result<H, EhError>> {
        self.failed = true;
        Some(Err(err))
    }
}

impl<'a, H: Element<'a>, I: Iterator<Item = H>> Iterator for Merged<'a, H, I> {
    type Item = Result<H, EhError>;

    fn next(&mut self) -> Option<Result<H, EhError>> {
        if self.failed {
            return None;
        }
        if self.plain {
            return self.base.next().map(Ok);
        }
        let peeked = match (self.base.peek(), self.new.peek()) {
            (Some(b), Some(n)) => Some(b.element_id().map(|id| id < n.as_str())),
            (Some(_), None) => Some(Ok(true)),
            (None, Some(_)) => Some(Ok(false)),
            (None, None) => None,
        };
        let take_base = match peeked? {
            Ok(take_base) => take_base,
            Err(err) => return self.fail(err),
        };
        if take_base {
            let item = self.base.next()?;
            match item.element_id() {
                Ok(id) => Some(Ok(self.images.get(id).map(H::of_owned).unwrap_or(item))),
                Err(err) => self.fail(err),
            }
        } else {
            let id = self.new.next()?;
            self.images.get(id).map(|owned| Ok(H::of_owned(owned)))
        }
    }
}

#[derive(Debug, Clone)]
pub struct NodeQuery {
    pub type_name: Option<String>,
    pub origin: Option<String>,
    pub props: BTreeMap<String, PropPredicate>,
    pub active: ActiveFilter,
    pub limit: usize,
    pub cursor: Option<String>,
}

impl NodeQuery {
    /// Fixed columns first, then one targeted property read per predicate.
    fn matches(&self, node: NodeRef<'_>) -> Result<bool, EhError> {
        if !self.active.matches(node.active()?) {
            return Ok(false);
        }
        if let Some(type_name) = &self.type_name {
            if node.type_name()? != type_name.as_str() {
                return Ok(false);
            }
        }
        if let Some(origin) = &self.origin {
            if node.origin()? != Some(origin.as_str()) {
                return Ok(false);
            }
        }
        for (key, pred) in &self.props {
            if !node.with_prop(key, |value| value.is_some_and(|value| pred.matches(value)))? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Out,
    In,
    Both,
}

#[derive(Debug, Clone)]
pub struct NeighborQuery {
    pub node_id: String,
    pub edge_type: Option<String>,
    pub direction: Direction,
    pub limit: usize,
    pub cursor: Option<String>,
    pub active_only: bool,
}

#[derive(Debug, Clone)]
pub struct SubgraphQuery {
    pub seeds: Vec<String>,
    pub k: u32,
    pub edge_types: Option<Vec<String>>,
    pub max_nodes: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct Subgraph {
    pub nodes: Vec<Node>,
    pub edges: Vec<Edge>,
    pub truncated: bool,
}

#[derive(Debug, Clone)]
pub struct PathQuery {
    pub src: String,
    pub dst: String,
    pub edge_types: Option<Vec<String>>,
    pub max_hops: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct PathResult {
    pub found: bool,
    pub nodes: Vec<String>,
    pub edges: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct Page<T> {
    pub items: Vec<T>,
    pub truncated: bool,
    pub next_cursor: Option<String>,
}

impl<T> Page<T> {
    fn try_map<U>(self, f: impl Fn(T) -> Result<U, EhError>) -> Result<Page<U>, EhError> {
        Ok(Page {
            items: self.items.into_iter().map(f).collect::<Result<_, _>>()?,
            truncated: self.truncated,
            next_cursor: self.next_cursor,
        })
    }
}

fn page_after<T>(
    items: Vec<T>,
    cursor: Option<&str>,
    limit: usize,
    id_of: impl Fn(&T) -> &str,
) -> Page<T> {
    let limit = limit.clamp(1, 1000);
    let start = match cursor {
        Some(cursor) => items
            .iter()
            .position(|item| id_of(item) > cursor)
            .unwrap_or(items.len()),
        None => 0,
    };
    let rest = items.len().saturating_sub(start);
    let take = rest.min(limit);
    let truncated = rest > limit;
    let slice: Vec<T> = items.into_iter().skip(start).take(take).collect();
    let next_cursor = if truncated {
        slice.last().map(|item| id_of(item).to_string())
    } else {
        None
    };
    Page {
        items: slice,
        truncated,
        next_cursor,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};

    use ehgraph_core::{Edge, Node};
    use ehgraph_store::csr::{CsrBuild, SliceSource};

    use super::{table_alloc_bound, table_bytes, BaseStore, EdgeRef, SessionGraph};

    fn ids(list: Vec<EdgeRef<'_>>) -> Vec<String> {
        list.iter().map(|e| e.id().unwrap().to_string()).collect()
    }

    fn node(id: &str, active: bool) -> Node {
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

    fn edge(id: &str, src: &str, dst: &str, active: bool) -> Edge {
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

    /// P1#3: an owned base's CSR and dangling ids are exactly what the shared
    /// builder (the snapshot writer's `CsrBuild`) produces for the same rows
    /// (inactive edges and endpoints, dangling ids on both sides, a self-loop, a
    /// parallel edge), and its iteration ranges are its checked layout-1 counts.
    #[test]
    fn an_owned_base_uses_the_shared_csr_builder() {
        let nodes = vec![
            node("a", true),
            node("b", true),
            node("c", false),
            node("d", true),
        ];
        let edges = vec![
            edge("e1", "a", "b", true),
            edge("e2", "a", "b", true),
            edge("e3", "b", "c", true),
            edge("e4", "c", "a", true),
            edge("e5", "d", "d", true),
            edge("e6", "a", "d", false),
            edge("e7", "a", "zz-ghost", true),
            edge("e8", "ghost", "d", true),
            edge("e9", "ghost", "a", true),
        ];
        let source = SliceSource {
            nodes: &nodes,
            edges: &edges,
        };
        let want = CsrBuild::from_source(&source).unwrap();
        let graph = SessionGraph::from_lists(1, nodes.clone(), edges.clone()).unwrap();
        let BaseStore::Owned(owned) = &graph.base.store else {
            panic!("from_lists builds an owned base");
        };
        assert_eq!(owned.out_offsets, want.out_offsets);
        assert_eq!(owned.out_edges, want.out_edges);
        assert_eq!(owned.in_offsets, want.in_offsets);
        assert_eq!(owned.in_edges, want.in_edges);
        assert_eq!(
            owned.dangling,
            vec!["ghost".to_string(), "zz-ghost".to_string()]
        );
        assert_eq!(owned.dangling, want.dangling);
        assert_eq!(graph.base.node_total, want.node_count);
        assert_eq!(graph.base.edge_total, want.edge_count);
        assert_eq!(graph.nodes().count(), nodes.len());
        assert_eq!(graph.edges().count(), edges.len());
        for (id, dangling) in [
            ("ghost", true),
            ("zz-ghost", true),
            ("a", false),
            ("x", false),
        ] {
            assert_eq!(graph.base.is_dangling(id).unwrap(), dangling, "{id}");
        }
        assert_eq!(ids(graph.out_edges("a").unwrap()), ["e1", "e2"]);
        assert_eq!(ids(graph.in_edges("d").unwrap()), ["e5"]);
        assert!(graph.out_edges("c").unwrap().is_empty(), "inactive node");
    }

    /// The bound a hard-budgeted base charges for an id index before building it
    /// covers the table it then allocates (as the post-build estimate counts it),
    /// for every capacity below 300 and a few large ones, so the settlement only
    /// releases.
    #[test]
    fn the_index_bound_covers_the_built_table() {
        let entry = std::mem::size_of::<(String, u32)>();
        let caps = (0..300usize).chain([1_000, 4_096, 65_537, 1 << 20]);
        for cap in caps {
            let map: HashMap<String, u32> = HashMap::with_capacity(cap);
            assert!(map.capacity() >= cap);
            let built = table_bytes(map.capacity(), entry);
            let bound = table_alloc_bound(cap as u64, entry as u64);
            assert!(
                built <= bound,
                "capacity {cap}: table {built} > bound {bound}"
            );
        }
        assert_eq!(table_alloc_bound(0, entry as u64), 0);
    }
}
