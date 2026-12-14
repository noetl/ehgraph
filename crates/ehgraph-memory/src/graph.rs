//! One resident graph: Arrow record batches plus CSR adjacency, optionally with a
//! copy-on-write delta of later commits (head views, noetl/ehgraph#36).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;

use arrow_array::{BooleanArray, Int64Array, RecordBatch, StringArray, UInt64Array};
use ehgraph_core::{ActiveFilter, ChangeBatch, Edge, EhError, Node, PropPredicate, StoredOp};
use ehgraph_store::{batch_memory_size, edges_to_batch, nodes_to_batch, MaterializedGraph};
use serde::Serialize;

/// An immutable query view of one graph version.
///
/// Two levels (noetl/ehgraph#36): a flat **base** (sorted elements, Arrow batches,
/// id maps, CSR adjacency) built once by [`SessionGraph::from_materialized`], plus
/// a small copy-on-write **delta** of the committed changes after the base, applied
/// by [`SessionGraph::advance`]. A view is never mutated once built, so a reader or
/// a transaction holding an `Arc` keeps exactly its version. Every read through the
/// delta returns what a fresh rebuild at the same version returns, in the same
/// order. Session graphs always have an empty delta.
#[derive(Debug, Clone)]
pub struct SessionGraph {
    pub version: u64,
    /// Estimated resident bytes: base plus delta.
    pub resident_bytes: u64,
    base_version: u64,
    base: Arc<Base>,
    delta: Arc<Delta>,
}

#[derive(Debug)]
struct Base {
    nodes: Vec<Node>,
    edges: Vec<Edge>,
    node_batch: arrow_array::RecordBatch,
    edge_batch: arrow_array::RecordBatch,
    node_index: HashMap<String, u32>,
    edge_index: HashMap<String, u32>,
    out_offsets: Vec<u32>,
    out_edges: Vec<u32>,
    in_offsets: Vec<u32>,
    in_edges: Vec<u32>,
    /// Edge endpoints that are not nodes of the base. Creating such a node later
    /// would make base edges traversable, which the delta does not track.
    dangling: HashSet<String>,
    bytes: u64,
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

impl Base {
    fn node(&self, id: &str) -> Option<&Node> {
        self.node_index
            .get(id)
            .map(|ord| &self.nodes[*ord as usize])
    }

    fn edge(&self, id: &str) -> Option<&Edge> {
        self.edge_index
            .get(id)
            .map(|ord| &self.edges[*ord as usize])
    }

    fn csr_ords(&self, out: bool, node: u32) -> &[u32] {
        let (offsets, edges) = if out {
            (&self.out_offsets, &self.out_edges)
        } else {
            (&self.in_offsets, &self.in_edges)
        };
        let start = offsets[node as usize] as usize;
        let end = offsets[node as usize + 1] as usize;
        &edges[start..end]
    }

    fn csr_edges(&self, out: bool, id: &str) -> Vec<&Edge> {
        match self.node_index.get(id) {
            Some(&ord) => self
                .csr_ords(out, ord)
                .iter()
                .map(|e| &self.edges[*e as usize])
                .collect(),
            None => Vec::new(),
        }
    }
}

/// Elements processed between two cancellation checks in
/// [`SessionGraph::compacted_unless`] (the copies and the per-element loops of
/// the base build).
const CANCEL_CHECK_EVERY: usize = 4096;

/// Whether `cancelled` says to stop at element `i` of a long loop: checked at
/// every nonzero multiple of [`CANCEL_CHECK_EVERY`] (the caller checks before
/// the loop), so never per element.
fn cancelled_at(i: usize, cancelled: &dyn Fn() -> bool) -> bool {
    i != 0 && i % CANCEL_CHECK_EVERY == 0 && cancelled()
}

/// Clone `items` into a vector (of expected length `capacity`), checking
/// `cancelled` before allocating it and then every [`CANCEL_CHECK_EVERY`]
/// items; `None` (the partial copy dropped) as soon as it returns `true`.
fn cloned_unless<'a, T: Clone + 'a>(
    items: impl Iterator<Item = &'a T>,
    capacity: usize,
    cancelled: &dyn Fn() -> bool,
) -> Option<Vec<T>> {
    if cancelled() {
        return None;
    }
    let mut out = Vec::with_capacity(capacity);
    for item in items {
        if cancelled_at(out.len(), cancelled) {
            return None;
        }
        out.push(item.clone());
    }
    Some(out)
}

fn arrow_err(err: impl std::fmt::Display) -> EhError {
    EhError::unavailable(format!("arrow: {err}"))
}

/// [`ehgraph_store::nodes_to_batch`], checking `cancelled` every
/// [`CANCEL_CHECK_EVERY`] nodes of its single pass over them (props JSON and
/// every column); `Ok(None)` (the partial columns dropped) as soon as it returns
/// `true`. Not cancelled, the batch equals `nodes_to_batch(nodes)`: the same
/// schema (taken from it) and the same column vectors (so the same arrays and
/// memory size), and the same error for an unserializable props map. That
/// function (in `ehgraph-store`) stays the non-cancelling entry point for every
/// other caller.
fn nodes_to_batch_unless(
    nodes: &[Node],
    cancelled: &dyn Fn() -> bool,
) -> Result<Option<RecordBatch>, EhError> {
    let n = nodes.len();
    let mut id = Vec::with_capacity(n);
    let mut type_name = Vec::with_capacity(n);
    let mut props = Vec::with_capacity(n);
    let mut first_seen = Vec::with_capacity(n);
    let mut last_seen = Vec::with_capacity(n);
    let mut active = Vec::with_capacity(n);
    let mut origin: Vec<Option<String>> = Vec::with_capacity(n);
    let mut source = Vec::with_capacity(n);
    let mut execution_id = Vec::with_capacity(n);
    let mut version_created = Vec::with_capacity(n);
    let mut version_updated = Vec::with_capacity(n);
    for (i, node) in nodes.iter().enumerate() {
        if cancelled_at(i, cancelled) {
            return Ok(None);
        }
        props.push(serde_json::to_string(&node.props)?);
        id.push(node.id.as_str());
        type_name.push(node.type_name.as_str());
        first_seen.push(node.first_seen);
        last_seen.push(node.last_seen);
        active.push(node.active);
        origin.push(node.origin.clone());
        source.push(node.source.as_str());
        execution_id.push(node.execution_id.as_str());
        version_created.push(node.version_created);
        version_updated.push(node.version_updated);
    }
    let schema = nodes_to_batch(&[])?.schema();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(id)),
            Arc::new(StringArray::from(type_name)),
            Arc::new(StringArray::from(props)),
            Arc::new(Int64Array::from(first_seen)),
            Arc::new(Int64Array::from(last_seen)),
            Arc::new(BooleanArray::from(active)),
            Arc::new(StringArray::from(origin)),
            Arc::new(StringArray::from(source)),
            Arc::new(StringArray::from(execution_id)),
            Arc::new(UInt64Array::from(version_created)),
            Arc::new(UInt64Array::from(version_updated)),
        ],
    )
    .map_err(arrow_err)?;
    Ok(Some(batch))
}

/// [`ehgraph_store::edges_to_batch`], checking `cancelled` every
/// [`CANCEL_CHECK_EVERY`] edges; otherwise as [`nodes_to_batch_unless`].
fn edges_to_batch_unless(
    edges: &[Edge],
    cancelled: &dyn Fn() -> bool,
) -> Result<Option<RecordBatch>, EhError> {
    let n = edges.len();
    let mut id = Vec::with_capacity(n);
    let mut src = Vec::with_capacity(n);
    let mut dst = Vec::with_capacity(n);
    let mut type_name = Vec::with_capacity(n);
    let mut props = Vec::with_capacity(n);
    let mut first_seen = Vec::with_capacity(n);
    let mut last_seen = Vec::with_capacity(n);
    let mut active = Vec::with_capacity(n);
    let mut origin: Vec<Option<String>> = Vec::with_capacity(n);
    let mut source = Vec::with_capacity(n);
    let mut execution_id = Vec::with_capacity(n);
    let mut version_created = Vec::with_capacity(n);
    let mut version_updated = Vec::with_capacity(n);
    for (i, edge) in edges.iter().enumerate() {
        if cancelled_at(i, cancelled) {
            return Ok(None);
        }
        props.push(serde_json::to_string(&edge.props)?);
        id.push(edge.id.as_str());
        src.push(edge.src.as_str());
        dst.push(edge.dst.as_str());
        type_name.push(edge.type_name.as_str());
        first_seen.push(edge.first_seen);
        last_seen.push(edge.last_seen);
        active.push(edge.active);
        origin.push(edge.origin.clone());
        source.push(edge.source.as_str());
        execution_id.push(edge.execution_id.as_str());
        version_created.push(edge.version_created);
        version_updated.push(edge.version_updated);
    }
    let schema = edges_to_batch(&[])?.schema();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(id)),
            Arc::new(StringArray::from(src)),
            Arc::new(StringArray::from(dst)),
            Arc::new(StringArray::from(type_name)),
            Arc::new(StringArray::from(props)),
            Arc::new(Int64Array::from(first_seen)),
            Arc::new(Int64Array::from(last_seen)),
            Arc::new(BooleanArray::from(active)),
            Arc::new(StringArray::from(origin)),
            Arc::new(StringArray::from(source)),
            Arc::new(StringArray::from(execution_id)),
            Arc::new(UInt64Array::from(version_created)),
            Arc::new(UInt64Array::from(version_updated)),
        ],
    )
    .map_err(arrow_err)?;
    Ok(Some(batch))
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

    /// This view rebuilt as a flat base with an empty delta, at the same version.
    /// Reads equal a fresh [`SessionGraph::from_materialized`] at `version`
    /// (`nodes()` / `edges()` already yield the merged elements in id order), but
    /// this needs no store access: background head-view compaction builds from the
    /// cached view, so it holds the store lock for no time at all.
    ///
    /// Public because that compaction lives in another crate (`ehgraph-api`'s
    /// head-view cache); it is an ordinary, side-effect-free read of this view.
    pub fn compacted(&self) -> Result<Self, EhError> {
        Ok(self.compacted_unless(&|| false)?.expect("never cancelled"))
    }

    /// [`SessionGraph::compacted`], giving up (`Ok(None)`) as soon as `cancelled`
    /// returns `true`. It is checked before each of the node and edge copies
    /// allocates, every `CANCEL_CHECK_EVERY` (4096) elements within them, after
    /// the edge copy, then throughout the base build (see
    /// [`SessionGraph::from_sorted_unless`]: after each phase and every
    /// `CANCEL_CHECK_EVERY` elements of each per-element loop, the Arrow batch
    /// and CSR builders included), and once more after the build, so a
    /// compaction that went stale during the last step is not returned as a
    /// success. A stale compaction stops (and drops whatever it copied or built)
    /// within a few thousand elements instead of building a whole base.
    ///
    /// With `n` nodes and `m` edges in the view and `p(k)` the nonzero multiples
    /// of `CANCEL_CHECK_EVERY` below `k` (`(k - 1) / 4096`, 0 for `k == 0`), a
    /// build that is never cancelled calls `cancelled` `10 + 5 p(n) + 4 p(m)`
    /// times: 10 fixed checks (2 before the copies, 1 after them, 6 build phase
    /// checks, 1 after the build), plus periodic ones in the node copy, node
    /// batch, node index and both CSRs (one pass over the nodes each) and in the
    /// edge copy, edge batch, edge index and adjacency (one pass over the edges
    /// each). `cancelled` may take a lock: it is never called per element.
    pub fn compacted_unless(&self, cancelled: &dyn Fn() -> bool) -> Result<Option<Self>, EhError> {
        if self.delta.is_empty() && self.base_version == self.version {
            return Ok(Some(self.clone()));
        }
        let Some(nodes) = cloned_unless(self.nodes(), self.node_count(), cancelled) else {
            return Ok(None);
        };
        // The edge copy checks before it allocates: no separate check here.
        let Some(edges) = cloned_unless(self.edges(), self.edge_count(), cancelled) else {
            return Ok(None);
        };
        if cancelled() {
            return Ok(None);
        }
        let Some(built) = Self::from_sorted_unless(self.version, nodes, edges, cancelled)? else {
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
        Ok(Self::from_sorted_unless(version, nodes, edges, &|| false)?.expect("never cancelled"))
    }

    /// [`SessionGraph::from_sorted`], giving up (`Ok(None)`, everything built so
    /// far dropped) as soon as `cancelled` returns `true`. It is checked after
    /// each of the first six phases (the node batch, the edge batch, each id
    /// index, the adjacency lists, the outgoing CSR; not after the incoming CSR,
    /// the last) and every [`CANCEL_CHECK_EVERY`] elements of each per-element
    /// loop: the node and edge Arrow batch builds, both id indexes, the
    /// adjacency lists (per edge) and both CSRs (per node).
    fn from_sorted_unless(
        version: u64,
        nodes: Vec<Node>,
        edges: Vec<Edge>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Option<Self>, EhError> {
        let Some(node_batch) = nodes_to_batch_unless(&nodes, cancelled)? else {
            return Ok(None);
        };
        if cancelled() {
            return Ok(None);
        }
        let Some(edge_batch) = edges_to_batch_unless(&edges, cancelled)? else {
            return Ok(None);
        };
        if cancelled() {
            return Ok(None);
        }
        let mut node_index = HashMap::with_capacity(nodes.len());
        for (ordinal, node) in nodes.iter().enumerate() {
            if cancelled_at(ordinal, cancelled) {
                return Ok(None);
            }
            node_index.insert(node.id.clone(), ordinal as u32);
        }
        if cancelled() {
            return Ok(None);
        }
        let mut edge_index = HashMap::with_capacity(edges.len());
        for (ordinal, edge) in edges.iter().enumerate() {
            if cancelled_at(ordinal, cancelled) {
                return Ok(None);
            }
            edge_index.insert(edge.id.clone(), ordinal as u32);
        }
        if cancelled() {
            return Ok(None);
        }
        let mut dangling = HashSet::new();
        let mut out_lists = vec![Vec::new(); nodes.len()];
        let mut in_lists = vec![Vec::new(); nodes.len()];
        for (ordinal, edge) in edges.iter().enumerate() {
            if cancelled_at(ordinal, cancelled) {
                return Ok(None);
            }
            for end in [&edge.src, &edge.dst] {
                if !node_index.contains_key(end) {
                    dangling.insert(end.clone());
                }
            }
            if !edge.active {
                continue;
            }
            let Some(&src) = node_index.get(&edge.src) else {
                continue;
            };
            let Some(&dst) = node_index.get(&edge.dst) else {
                continue;
            };
            if !nodes[src as usize].active || !nodes[dst as usize].active {
                continue;
            }
            out_lists[src as usize].push(ordinal as u32);
            in_lists[dst as usize].push(ordinal as u32);
        }
        if cancelled() {
            return Ok(None);
        }
        let Some((out_offsets, out_edges)) = csr_unless(&out_lists, cancelled) else {
            return Ok(None);
        };
        drop(out_lists);
        if cancelled() {
            return Ok(None);
        }
        let Some((in_offsets, in_edges)) = csr_unless(&in_lists, cancelled) else {
            return Ok(None);
        };
        let arrow_bytes = batch_memory_size(&node_batch) + batch_memory_size(&edge_batch);
        let id_bytes = nodes.iter().map(|n| n.id.len() as u64).sum::<u64>()
            + edges.iter().map(|e| e.id.len() as u64).sum::<u64>();
        let csr_bytes = ((out_edges.len() + in_edges.len() + out_offsets.len() + in_offsets.len())
            * std::mem::size_of::<u32>()) as u64;
        let dangling_bytes = dangling.iter().map(|id| id.len() as u64 + 32).sum::<u64>();
        let resident_bytes = arrow_bytes + id_bytes + csr_bytes + dangling_bytes + 64;
        Ok(Some(Self {
            version,
            resident_bytes,
            base_version: version,
            base: Arc::new(Base {
                nodes,
                edges,
                node_batch,
                edge_batch,
                node_index,
                edge_index,
                out_offsets,
                out_edges,
                in_offsets,
                in_edges,
                dangling,
                bytes: resident_bytes,
            }),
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

    /// Elements (nodes plus edges) changed after the base.
    pub fn delta_len(&self) -> usize {
        self.delta.len()
    }

    /// Nodes plus edges of the base.
    pub fn base_len(&self) -> usize {
        self.base.nodes.len() + self.base.edges.len()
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
    pub fn arrow_batches(
        &self,
    ) -> Result<(arrow_array::RecordBatch, arrow_array::RecordBatch), EhError> {
        if self.delta.is_empty() {
            return Ok((self.base.node_batch.clone(), self.base.edge_batch.clone()));
        }
        let nodes: Vec<Node> = self.nodes().cloned().collect();
        let edges: Vec<Edge> = self.edges().cloned().collect();
        Ok((nodes_to_batch(&nodes)?, edges_to_batch(&edges)?))
    }

    /// Every node, in id order (as a rebuild lists them).
    pub fn nodes(&self) -> impl Iterator<Item = &Node> + '_ {
        Merged::new(
            &self.base.nodes,
            &self.delta.new_nodes,
            &self.delta.nodes,
            self.delta.is_empty(),
        )
    }

    /// Every edge, in id order.
    pub fn edges(&self) -> impl Iterator<Item = &Edge> + '_ {
        Merged::new(
            &self.base.edges,
            &self.delta.new_edges,
            &self.delta.edges,
            self.delta.is_empty(),
        )
    }

    pub fn node_count(&self) -> usize {
        self.base.nodes.len() + self.delta.new_nodes.len()
    }

    pub fn edge_count(&self) -> usize {
        self.base.edges.len() + self.delta.new_edges.len()
    }

    /// The view at the last version of `batches`, which must be the contiguous
    /// committed batches right after `self.version`. `self` is not changed.
    ///
    /// `None` means "rebuild instead": a version gap, a change the delta does not
    /// patch (a node reactivated, or created at a dangling base edge endpoint, an
    /// element missing or of the other kind), or a delta over `limit` elements.
    pub fn advance(&self, batches: &[Arc<ChangeBatch>], limit: usize) -> Option<SessionGraph> {
        if batches.is_empty() {
            return Some(self.clone());
        }
        let mut delta = (*self.delta).clone();
        let mut version = self.version;
        for batch in batches {
            if batch.graph_version != version + 1 {
                return None;
            }
            for op in &batch.ops {
                apply_op(&self.base, &mut delta, op, batch.graph_version)?;
            }
            version = batch.graph_version;
            if delta.len() > limit {
                return None;
            }
        }
        Some(SessionGraph {
            version,
            resident_bytes: self.base.bytes + delta.bytes,
            base_version: self.base_version,
            base: self.base.clone(),
            delta: Arc::new(delta),
        })
    }

    pub fn node(&self, id: &str) -> Option<&Node> {
        if !self.delta.is_empty() {
            if let Some(node) = self.delta.nodes.get(id) {
                return Some(node);
            }
        }
        self.base.node(id)
    }

    pub fn edge(&self, id: &str) -> Option<&Edge> {
        if !self.delta.is_empty() {
            if let Some(edge) = self.delta.edges.get(id) {
                return Some(edge);
            }
        }
        self.base.edge(id)
    }

    /// Active outgoing edges of an active node (empty for an unknown id), in id
    /// order; only edges whose other endpoint is an active node.
    pub fn out_edges(&self, id: &str) -> Vec<&Edge> {
        self.adjacent(id, true)
    }

    /// Active incoming edges of an active node (empty for an unknown id).
    pub fn in_edges(&self, id: &str) -> Vec<&Edge> {
        self.adjacent(id, false)
    }

    fn adjacent(&self, id: &str, out: bool) -> Vec<&Edge> {
        if self.delta.is_empty() {
            return self.base.csr_edges(out, id);
        }
        if !self.node(id).is_some_and(|n| n.active) {
            return Vec::new();
        }
        let active = |node: &str| self.node(node).is_some_and(|n| n.active);
        // Base CSR edges the delta did not touch: still active; their endpoints were
        // active at the base and may have been deactivated since.
        let base: Vec<&Edge> = self
            .base
            .csr_edges(out, id)
            .into_iter()
            .filter(|e| !self.delta.edges.contains_key(&e.id))
            .filter(|e| active(if out { &e.dst } else { &e.src }))
            .collect();
        let index = if out {
            &self.delta.out
        } else {
            &self.delta.inn
        };
        let extra: Vec<&Edge> = index
            .get(id)
            .into_iter()
            .flatten()
            .filter_map(|eid| self.delta.edges.get(eid))
            .filter(|e| e.active && active(&e.src) && active(&e.dst))
            .collect();
        if extra.is_empty() {
            return base;
        }
        let mut merged = Vec::with_capacity(base.len() + extra.len());
        let (mut a, mut b) = (base.into_iter().peekable(), extra.into_iter().peekable());
        loop {
            let take_a = match (a.peek(), b.peek()) {
                (Some(x), Some(y)) => x.id < y.id,
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (None, None) => break,
            };
            merged.push(if take_a { a.next() } else { b.next() }.expect("peeked"));
        }
        merged
    }

    pub fn query(&self, query: &NodeQuery) -> Page<Node> {
        let mut matched: Vec<&Node> = self.nodes().filter(|node| query.matches(node)).collect();
        matched.sort_by(|a, b| a.id.cmp(&b.id));
        page_after(matched, query.cursor.as_deref(), query.limit, |node| {
            &node.id
        })
        .map(Node::clone)
    }

    pub fn neighbors(&self, query: &NeighborQuery) -> Result<Page<Edge>, EhError> {
        let Some(node) = self.node(&query.node_id) else {
            return Err(EhError::not_found(format!(
                "node {} not found",
                query.node_id
            )));
        };
        if !node.active && query.active_only {
            return Err(EhError::not_found(format!(
                "node {} is inactive",
                query.node_id
            )));
        }
        let mut edges = Vec::new();
        if matches!(query.direction, Direction::Out | Direction::Both) {
            edges.extend(self.out_edges(&query.node_id));
        }
        if matches!(query.direction, Direction::In | Direction::Both) {
            edges.extend(self.in_edges(&query.node_id));
        }
        if let Some(type_name) = &query.edge_type {
            edges.retain(|edge| &edge.type_name == type_name);
        }
        edges.sort_by(|a, b| a.id.cmp(&b.id));
        edges.dedup_by(|a, b| a.id == b.id);
        Ok(
            page_after(edges, query.cursor.as_deref(), query.limit, |edge| &edge.id)
                .map(Edge::clone),
        )
    }

    pub fn subgraph(&self, query: &SubgraphQuery) -> Result<Subgraph, EhError> {
        for seed in &query.seeds {
            match self.node(seed) {
                Some(node) if node.active => {}
                Some(_) => return Err(EhError::invalid(format!("seed {seed} is inactive"))),
                None => return Err(EhError::not_found(format!("seed {seed} not found"))),
            }
        }
        if self.delta.is_empty() {
            return Ok(self.base.subgraph(query));
        }
        // The same walk as `Base::subgraph`, keyed by id over the merged view.
        let mut nodes = Vec::new();
        let mut seen: HashMap<&str, u32> = HashMap::new();
        let mut frontier: VecDeque<&str> = VecDeque::new();
        for seed in &query.seeds {
            let node = self.node(seed).expect("checked");
            if seen.insert(node.id.as_str(), 0).is_none() {
                nodes.push(node.clone());
                frontier.push_back(node.id.as_str());
            }
        }
        let mut edges = Vec::new();
        let mut truncated = false;
        while let Some(id) = frontier.pop_front() {
            let depth = seen[id];
            if depth >= query.k {
                continue;
            }
            for edge in self.out_edges(id) {
                if let Some(types) = &query.edge_types {
                    if !types.iter().any(|t| t == &edge.type_name) {
                        continue;
                    }
                }
                let Some(dst) = self.node(&edge.dst) else {
                    continue;
                };
                if !dst.active {
                    continue;
                }
                if !seen.contains_key(dst.id.as_str()) && nodes.len() >= query.max_nodes {
                    truncated = true;
                    continue;
                }
                edges.push(edge.clone());
                if let std::collections::hash_map::Entry::Vacant(slot) = seen.entry(dst.id.as_str())
                {
                    slot.insert(depth + 1);
                    nodes.push(dst.clone());
                    frontier.push_back(dst.id.as_str());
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
            .node(&query.src)
            .ok_or_else(|| EhError::not_found(format!("node {} not found", query.src)))?;
        let dst = self
            .node(&query.dst)
            .ok_or_else(|| EhError::not_found(format!("node {} not found", query.dst)))?;
        if !src.active || !dst.active {
            return Err(EhError::not_found(
                "path endpoints must be active nodes".to_string(),
            ));
        }
        if src.id == dst.id {
            return Ok(PathResult {
                found: true,
                nodes: vec![query.src.clone()],
                edges: vec![],
            });
        }
        if self.delta.is_empty() {
            return Ok(self.base.path(query));
        }
        let (src, dst) = (src.id.as_str(), dst.id.as_str());
        let mut prev: HashMap<&str, (&str, &str)> = HashMap::new();
        let mut queue = VecDeque::from([src]);
        let mut seen: HashMap<&str, u32> = HashMap::from([(src, 0u32)]);
        let mut found = false;
        while let Some(id) = queue.pop_front() {
            let depth = seen[id];
            if depth >= query.max_hops {
                continue;
            }
            for edge in self.out_edges(id) {
                if let Some(types) = &query.edge_types {
                    if !types.iter().any(|t| t == &edge.type_name) {
                        continue;
                    }
                }
                let Some(next) = self.node(&edge.dst) else {
                    continue;
                };
                let next_id = next.id.as_str();
                if seen.contains_key(next_id) || !next.active {
                    continue;
                }
                prev.insert(next_id, (id, edge.id.as_str()));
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
    /// Breadth-first walk over ordinals (seeds already checked).
    fn subgraph(&self, query: &SubgraphQuery) -> Subgraph {
        let mut nodes = Vec::new();
        let mut seen = HashMap::new();
        let mut frontier: VecDeque<u32> = VecDeque::new();
        for seed in &query.seeds {
            let ord = self.node_index[seed];
            if seen.insert(ord, 0).is_none() {
                nodes.push(self.nodes[ord as usize].clone());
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
            for &edge_ord in self.csr_ords(true, ord) {
                let edge = &self.edges[edge_ord as usize];
                if let Some(types) = &query.edge_types {
                    if !types.iter().any(|t| t == &edge.type_name) {
                        continue;
                    }
                }
                let Some(&dst) = self.node_index.get(&edge.dst) else {
                    continue;
                };
                if !self.nodes[dst as usize].active {
                    continue;
                }
                if !seen.contains_key(&dst) && nodes.len() >= query.max_nodes {
                    truncated = true;
                    continue;
                }
                edges.push(edge.clone());
                // Never overwrite a known depth: a seed reached from another seed
                // keeps depth 0, or its own out-edges are skipped (noetl/ehgraph#20).
                if let std::collections::hash_map::Entry::Vacant(slot) = seen.entry(dst) {
                    slot.insert(depth + 1);
                    nodes.push(self.nodes[dst as usize].clone());
                    frontier.push_back(dst);
                }
            }
        }
        Subgraph {
            nodes,
            edges,
            truncated,
        }
    }

    /// Breadth-first shortest path over ordinals (endpoints checked, distinct).
    fn path(&self, query: &PathQuery) -> PathResult {
        let src = self.node_index[&query.src];
        let dst = self.node_index[&query.dst];
        let mut prev: HashMap<u32, (u32, u32)> = HashMap::new();
        let mut queue = VecDeque::from([src]);
        let mut seen = HashMap::from([(src, 0u32)]);
        let mut found = false;
        while let Some(ord) = queue.pop_front() {
            let depth = seen[&ord];
            if depth >= query.max_hops {
                continue;
            }
            for &edge_ord in self.csr_ords(true, ord) {
                let edge = &self.edges[edge_ord as usize];
                if let Some(types) = &query.edge_types {
                    if !types.iter().any(|t| t == &edge.type_name) {
                        continue;
                    }
                }
                let Some(&next) = self.node_index.get(&edge.dst) else {
                    continue;
                };
                if seen.contains_key(&next) || !self.nodes[next as usize].active {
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
            return PathResult {
                found: false,
                nodes: vec![],
                edges: vec![],
            };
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
        PathResult {
            found: true,
            nodes: node_ords
                .into_iter()
                .map(|ord| self.nodes[ord as usize].id.clone())
                .collect(),
            edges: edge_ords
                .into_iter()
                .map(|ord| self.edges[ord as usize].id.clone())
                .collect(),
        }
    }
}

/// Apply one committed op to `delta`, exactly as `MaterializedGraph::apply_op`
/// changes the store's graph. `None` when the delta cannot represent the result.
fn apply_op(base: &Base, delta: &mut Delta, op: &StoredOp, version: u64) -> Option<()> {
    match op {
        StoredOp::UpsertNode { node } => {
            if delta.edges.contains_key(&node.id) || base.edge(&node.id).is_some() {
                return None;
            }
            match delta.nodes.get(&node.id).or_else(|| base.node(&node.id)) {
                // Reactivating a node inactive in the base would make base edges
                // traversable that the base CSR left out. A node active in the base
                // (deactivated only in the delta) keeps its CSR edges, which reads
                // filter on the current active flag, so it needs no rebuild.
                Some(prior)
                    if !prior.active
                        && node.active
                        && base.node(&node.id).is_none_or(|b| !b.active) =>
                {
                    return None
                }
                Some(_) => {}
                None if base.dangling.contains(&node.id) => return None,
                None => {}
            }
            put_node(base, delta, node.clone());
        }
        StoredOp::UpsertEdge { edge } => {
            if delta.nodes.contains_key(&edge.id) || base.node(&edge.id).is_some() {
                return None;
            }
            put_edge(base, delta, edge.clone());
        }
        StoredOp::DeactivateNode { id, ts_ms } => {
            let prior = delta.nodes.get(id).or_else(|| base.node(id))?;
            if prior.active {
                let mut node = prior.clone();
                node.active = false;
                node.last_seen = *ts_ms;
                node.version_updated = version;
                put_node(base, delta, node);
            }
        }
        StoredOp::DeactivateEdge { id, ts_ms } => {
            let prior = delta.edges.get(id).or_else(|| base.edge(id))?;
            if prior.active {
                let mut edge = prior.clone();
                edge.active = false;
                edge.last_seen = *ts_ms;
                edge.version_updated = version;
                put_edge(base, delta, edge);
            }
        }
    }
    Some(())
}

fn node_cost(node: &Node) -> u64 {
    node.approx_bytes() + node.id.len() as u64 + 32
}

fn edge_cost(edge: &Edge) -> u64 {
    edge.approx_bytes() + 3 * edge.id.len() as u64 + 96
}

fn put_node(base: &Base, delta: &mut Delta, node: Node) {
    if base.node(&node.id).is_none() {
        delta.new_nodes.insert(node.id.clone());
    }
    delta.bytes += node_cost(&node);
    if let Some(old) = delta.nodes.insert(node.id.clone(), node) {
        delta.bytes = delta.bytes.saturating_sub(node_cost(&old));
    }
}

fn put_edge(base: &Base, delta: &mut Delta, edge: Edge) {
    if base.edge(&edge.id).is_none() {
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
}

fn unindex(index: &mut HashMap<String, BTreeSet<String>>, key: &str, id: &str) {
    if let Some(set) = index.get_mut(key) {
        set.remove(id);
        if set.is_empty() {
            index.remove(key);
        }
    }
}

trait HasId {
    fn id(&self) -> &str;
}

impl HasId for Node {
    fn id(&self) -> &str {
        &self.id
    }
}

impl HasId for Edge {
    fn id(&self) -> &str {
        &self.id
    }
}

/// Base elements (id order) through their delta images, merged with the delta's
/// new ids (id order): the order a rebuild yields.
struct Merged<'a, T> {
    base: std::iter::Peekable<std::slice::Iter<'a, T>>,
    new: std::iter::Peekable<std::collections::btree_set::Iter<'a, String>>,
    images: &'a HashMap<String, T>,
    plain: bool,
}

impl<'a, T> Merged<'a, T> {
    fn new(
        base: &'a [T],
        new: &'a BTreeSet<String>,
        images: &'a HashMap<String, T>,
        plain: bool,
    ) -> Self {
        Self {
            base: base.iter().peekable(),
            new: new.iter().peekable(),
            images,
            plain,
        }
    }
}

impl<'a, T: HasId> Iterator for Merged<'a, T> {
    type Item = &'a T;

    fn next(&mut self) -> Option<&'a T> {
        if self.plain {
            return self.base.next();
        }
        let take_base = match (self.base.peek(), self.new.peek()) {
            (Some(b), Some(n)) => b.id() < n.as_str(),
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => return None,
        };
        if take_base {
            let item = self.base.next()?;
            Some(self.images.get(item.id()).unwrap_or(item))
        } else {
            let id = self.new.next()?;
            self.images.get(id)
        }
    }
}

/// CSR `(offsets, edges)` of per-node adjacency `lists`, checking `cancelled`
/// every [`CANCEL_CHECK_EVERY`] lists (nodes); `None` as soon as it returns
/// `true`. Its only caller is the base build, which always passes a closure
/// (never-cancel for [`SessionGraph::from_sorted`]).
fn csr_unless(lists: &[Vec<u32>], cancelled: &dyn Fn() -> bool) -> Option<(Vec<u32>, Vec<u32>)> {
    let mut offsets = Vec::with_capacity(lists.len() + 1);
    let mut edges = Vec::new();
    offsets.push(0);
    for (i, list) in lists.iter().enumerate() {
        if cancelled_at(i, cancelled) {
            return None;
        }
        edges.extend(list);
        offsets.push(edges.len() as u32);
    }
    Some((offsets, edges))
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
    fn matches(&self, node: &Node) -> bool {
        if !self.active.matches(node.active) {
            return false;
        }
        if let Some(type_name) = &self.type_name {
            if &node.type_name != type_name {
                return false;
            }
        }
        if let Some(origin) = &self.origin {
            if node.origin.as_deref() != Some(origin.as_str()) {
                return false;
            }
        }
        self.props
            .iter()
            .all(|(key, pred)| node.props.get(key).is_some_and(|value| pred.matches(value)))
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
    fn map<U>(self, f: impl Fn(T) -> U) -> Page<U> {
        Page {
            items: self.items.into_iter().map(f).collect(),
            truncated: self.truncated,
            next_cursor: self.next_cursor,
        }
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
