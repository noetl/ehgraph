//! `graph.csr`, layout version 1 (piece 3, section 2): the binary adjacency index of a
//! format-3 snapshot, its one deterministic builder, and its validation.
//!
//! # Global rules (2.1)
//!
//! Little-endian. Ordinals and offsets are `u32`; `u32::MAX` ([`CSR_NONE`]) means
//! "none". Node ordinal `i` is row `i` of `nodes.arrow`; edge ordinal `j` is row `j` of
//! `edges.arrow`. Both Arrow files are sorted by id in byte order, so `id -> ordinal`
//! is a binary search over the Arrow `id` column (`id_lookup = 0`, no index section).
//!
//! # Header (2.2, 512 bytes at offset 0)
//!
//! | Off | Size | Field |
//! |---|---|---|
//! | 0 | 8 | magic `"EHGRCSR\0"` |
//! | 8 | 4 | `layout_version` = 1 |
//! | 12 | 4 | `byte_order` = `0x01020304` (on disk `04 03 02 01`) |
//! | 16 | 4 | `header_len` = 512 |
//! | 20 | 4 | `required_flags` = 0 |
//! | 24 | 1 | `ordinal_width` = 4 |
//! | 25 | 1 | `offset_width` = 4 |
//! | 26 | 1 | `id_lookup` = 0 (binary search over the sorted Arrow `id` columns) |
//! | 27 | 1 | `checksum_alg` = 1 (CRC-32/ISO-HDLC per section) |
//! | 28 | 4 | `section_count` = 6 |
//! | 32 | 8 | `section_table_offset` = 512 |
//! | 40 | 8 | `file_len` |
//! | 48 | 8 | `graph_version` |
//! | 56 | 8 | `node_count` N (incl. inactive) |
//! | 64 | 8 | `edge_count` M (incl. inactive) |
//! | 72 | 8 | `csr_edge_count` C |
//! | 80 | 8 | reserved, 0 |
//! | 88 | 8 | `nodes_arrow_len` |
//! | 96 | 8 | `edges_arrow_len` |
//! | 104 | 32 | `nodes_arrow_digest` (fs-verity SHA-256 file digest) |
//! | 136 | 32 | `edges_arrow_digest` |
//! | 168 | 64 | `snapshot_id` (NUL padded) |
//! | 232 | 128 | `namespace` (NUL padded) |
//! | 360 | 4 | `section_table_crc32` over `[512, 704)` |
//! | 364 | 4 | `file_digest_alg` = 1 (fs-verity SHA-256, 4 KiB, no salt) |
//! | 368 | 140 | reserved, 0 |
//! | 508 | 4 | `header_crc32` over `[0, 508)` |
//!
//! # Section table (2.3, 6 x 32 bytes at offset 512)
//!
//! `kind u32, flags u32 (bit 0 REQUIRED), offset u64, length u64, crc32 u32,
//! reserved u32 = 0`. Kinds 1..6 in order; `offset[1] = 704`;
//! `offset[k] = align_up(offset[k-1] + length[k-1], 64)`; `file_len = offset[6] +
//! length[6]`; gaps are zero. Given N, M, C, D, S there is exactly one valid layout.
//!
//! # Sections (2.4)
//!
//! | Kind | Name | Length | Content |
//! |---|---|---|---|
//! | 1 | `EDGE_ENDPOINTS` | `8 M` | `(src_ord, dst_ord)` per edge; `u32::MAX` = not a node |
//! | 2 | `OUT_OFFSETS` | `4 (N+1)` | into `OUT_EDGES` |
//! | 3 | `OUT_EDGES` | `4 C` | edge ordinals |
//! | 4 | `IN_OFFSETS` | `4 (N+1)` | into `IN_EDGES` |
//! | 5 | `IN_EDGES` | `4 C` | edge ordinals |
//! | 6 | `DANGLING_IDS` | `16 + 4 (D+1) + S` | `u64 D`, `u64 S`, `u32 off[D+1]`, `S` UTF-8 bytes |
//!
//! An edge is in the CSR (traversable) iff it is active and both endpoints are
//! existing, active nodes; entries are edge ordinals in edge-id order. Endpoints that
//! are not node ids are the dangling ids, sorted, each once.

use std::ops::Range;
use std::sync::Arc;

use ehgraph_core::{validate_id, validate_namespace, EhError};

use crate::arrow_view::ArrowView;
use crate::mapped::{for_each_chunk, Mem, ReadAt, SnapshotBytes};

pub const CSR_MAGIC: &[u8; 8] = b"EHGRCSR\0";
pub const CSR_LAYOUT_VERSION: u32 = 1;
pub const CSR_BYTE_ORDER: u32 = 0x0102_0304;
pub const CSR_HEADER_LEN: usize = 512;
pub const CSR_SECTION_COUNT: usize = 6;
pub const CSR_TABLE_OFFSET: usize = 512;
pub const CSR_ENTRY_LEN: usize = 32;
/// End of the section table, where the first section starts.
pub const CSR_TABLE_END: usize = CSR_TABLE_OFFSET + CSR_SECTION_COUNT * CSR_ENTRY_LEN;
pub const CSR_ALIGN: u64 = 64;
/// "None": an endpoint that is not a node.
pub const CSR_NONE: u32 = u32::MAX;
pub const CSR_ORDINAL_WIDTH: u8 = 4;
pub const CSR_OFFSET_WIDTH: u8 = 4;
/// Binary search over the sorted Arrow `id` columns.
pub const CSR_ID_LOOKUP_BINARY_SEARCH: u8 = 0;
/// CRC-32/ISO-HDLC (`crc32fast`).
pub const CSR_CHECKSUM_CRC32: u8 = 1;
/// fs-verity SHA-256, 4 KiB blocks, no salt.
pub const CSR_FILE_DIGEST_FSVERITY_SHA256_4K: u32 = 1;
/// Section flag bit 0.
pub const CSR_SECTION_REQUIRED: u32 = 1;

/// Header field offsets (2.2).
pub mod field {
    pub const MAGIC: usize = 0;
    pub const LAYOUT_VERSION: usize = 8;
    pub const BYTE_ORDER: usize = 12;
    pub const HEADER_LEN: usize = 16;
    pub const REQUIRED_FLAGS: usize = 20;
    pub const ORDINAL_WIDTH: usize = 24;
    pub const OFFSET_WIDTH: usize = 25;
    pub const ID_LOOKUP: usize = 26;
    pub const CHECKSUM_ALG: usize = 27;
    pub const SECTION_COUNT: usize = 28;
    pub const SECTION_TABLE_OFFSET: usize = 32;
    pub const FILE_LEN: usize = 40;
    pub const GRAPH_VERSION: usize = 48;
    pub const NODE_COUNT: usize = 56;
    pub const EDGE_COUNT: usize = 64;
    pub const CSR_EDGE_COUNT: usize = 72;
    pub const RESERVED_80: usize = 80;
    pub const NODES_ARROW_LEN: usize = 88;
    pub const EDGES_ARROW_LEN: usize = 96;
    pub const NODES_ARROW_DIGEST: usize = 104;
    pub const EDGES_ARROW_DIGEST: usize = 136;
    pub const SNAPSHOT_ID: usize = 168;
    pub const SNAPSHOT_ID_LEN: usize = 64;
    pub const NAMESPACE: usize = 232;
    pub const NAMESPACE_LEN: usize = 128;
    pub const SECTION_TABLE_CRC32: usize = 360;
    pub const FILE_DIGEST_ALG: usize = 364;
    pub const RESERVED_368: usize = 368;
    pub const HEADER_CRC32: usize = 508;
}

/// Section kinds (2.4), in file order.
pub mod section {
    pub const EDGE_ENDPOINTS: u32 = 1;
    pub const OUT_OFFSETS: u32 = 2;
    pub const OUT_EDGES: u32 = 3;
    pub const IN_OFFSETS: u32 = 4;
    pub const IN_EDGES: u32 = 5;
    pub const DANGLING_IDS: u32 = 6;
}

/// The decoded header of a `graph.csr`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsrHeader {
    pub file_len: u64,
    pub graph_version: u64,
    pub node_count: u64,
    pub edge_count: u64,
    pub csr_edge_count: u64,
    pub nodes_arrow_len: u64,
    pub edges_arrow_len: u64,
    pub nodes_arrow_digest: [u8; 32],
    pub edges_arrow_digest: [u8; 32],
    pub snapshot_id: String,
    pub namespace: String,
}

/// Exact section lengths for N, M, C, D, S (2.4), checked.
pub fn section_lengths(n: u64, m: u64, c: u64, d: u64, s: u64) -> Option<[u64; CSR_SECTION_COUNT]> {
    let offsets = n.checked_add(1)?.checked_mul(4)?;
    let csr = c.checked_mul(4)?;
    let dangling = d
        .checked_add(1)?
        .checked_mul(4)?
        .checked_add(16)?
        .checked_add(s)?;
    Some([m.checked_mul(8)?, offsets, csr, offsets, csr, dangling])
}

fn align_up(v: u64) -> Option<u64> {
    Some(v.checked_add(CSR_ALIGN - 1)? & !(CSR_ALIGN - 1))
}

/// Canonical section offsets and the file length for the given lengths (2.3).
pub fn canonical_placement(
    lengths: &[u64; CSR_SECTION_COUNT],
) -> Option<([u64; CSR_SECTION_COUNT], u64)> {
    let mut offsets = [0u64; CSR_SECTION_COUNT];
    let mut end = CSR_TABLE_END as u64;
    for (k, len) in lengths.iter().enumerate() {
        offsets[k] = if k == 0 { end } else { align_up(end)? };
        end = offsets[k].checked_add(*len)?;
    }
    Some((offsets, end))
}

/// The parts of a snapshot id `snap-<graph_version>-<n>`
/// (`^snap-(0|[1-9][0-9]*)-([1-9][0-9]*)$`, both parts `u64`).
pub fn snapshot_id_parts(id: &str) -> Option<(u64, u64)> {
    let rest = id.strip_prefix("snap-")?;
    let (version, seq) = rest.split_once('-')?;
    let canonical = |digits: &str, allow_zero: bool| {
        !digits.is_empty()
            && digits.bytes().all(|b| b.is_ascii_digit())
            && (digits == "0" && allow_zero || !digits.starts_with('0'))
    };
    if !canonical(version, true) || !canonical(seq, false) {
        return None;
    }
    Some((version.parse().ok()?, seq.parse().ok()?))
}

// ---------------------------------------------------------------------------
// Builder (one, deterministic, shared by the snapshot writer and the session base)

/// What [`CsrBuild`] indexes, in row order: nodes and edges each sorted by id.
pub trait CsrSource {
    fn node_count(&self) -> usize;
    fn edge_count(&self) -> usize;
    fn node_id(&self, row: usize) -> &str;
    fn node_active(&self, row: usize) -> bool;
    fn edge_src(&self, row: usize) -> &str;
    fn edge_dst(&self, row: usize) -> &str;
    fn edge_active(&self, row: usize) -> bool;
}

/// Id-sorted element slices, as a snapshot writes them.
pub struct SliceSource<'a> {
    pub nodes: &'a [ehgraph_core::Node],
    pub edges: &'a [ehgraph_core::Edge],
}

impl CsrSource for SliceSource<'_> {
    fn node_count(&self) -> usize {
        self.nodes.len()
    }
    fn edge_count(&self) -> usize {
        self.edges.len()
    }
    fn node_id(&self, row: usize) -> &str {
        &self.nodes[row].id
    }
    fn node_active(&self, row: usize) -> bool {
        self.nodes[row].active
    }
    fn edge_src(&self, row: usize) -> &str {
        &self.edges[row].src
    }
    fn edge_dst(&self, row: usize) -> &str {
        &self.edges[row].dst
    }
    fn edge_active(&self, row: usize) -> bool {
        self.edges[row].active
    }
}

fn too_large() -> EhError {
    EhError::invalid("graph too large for graph.csr layout 1")
}

/// `(N, M)` of a graph of `nodes` nodes and `edges` edges as layout-1 counts, checked
/// **before anything is allocated or cast**: both must fit `u32` (then every node
/// ordinal, `< N <= u32::MAX`, differs from [`CSR_NONE`]). Otherwise
/// `invalid("graph too large for graph.csr layout 1")`. [`CsrBuild`] and the session
/// base (`ehgraph-memory`) both call this first, so neither truncates an ordinal or an
/// iteration range.
pub fn layout_counts(nodes: usize, edges: usize) -> Result<(u32, u32), EhError> {
    let n = u32::try_from(nodes).map_err(|_| too_large())?;
    let m = u32::try_from(edges).map_err(|_| too_large())?;
    Ok((n, m))
}

/// Whether `cancelled` says to stop at item `i` of a long loop of a cancellable build:
/// polled at every nonzero multiple of [`crate::CANCEL_CHECK_EVERY`] only (never per
/// item; the caller polls before the loop).
fn cancelled_at(i: usize, cancelled: &dyn Fn() -> bool) -> bool {
    i != 0 && i % crate::CANCEL_CHECK_EVERY == 0 && cancelled()
}

/// The CSR of one graph, before serialization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsrBuild<'a> {
    pub node_count: u32,
    pub edge_count: u32,
    /// `2 M` values: `(src_ord, dst_ord)` per edge.
    pub endpoints: Vec<u32>,
    pub out_offsets: Vec<u32>,
    pub out_edges: Vec<u32>,
    pub in_offsets: Vec<u32>,
    pub in_edges: Vec<u32>,
    /// Endpoint ids that are not node ids, sorted by bytes, each once.
    pub dangling: Vec<&'a str>,
}

impl<'a> CsrBuild<'a> {
    /// Build the CSR of `src` (layout 1 requires `N, M, C, D, S <= u32::MAX`, otherwise
    /// `invalid("graph too large for graph.csr layout 1")`; `N` and `M` are checked by
    /// [`layout_counts`] before anything is allocated, the others with checked
    /// arithmetic).
    pub fn from_source(src: &'a dyn CsrSource) -> Result<Self, EhError> {
        Ok(Self::from_source_unless(src, &|| false)?.expect("never cancelled"))
    }

    /// [`CsrBuild::from_source`], giving up (`Ok(None)`, everything built so far
    /// dropped) as soon as `cancelled` returns `true`: the one builder of both the
    /// snapshot writer and the session base's cancellable build (`ehgraph-memory`'s
    /// `from_sorted_unless`). The representability checks come first, before
    /// `cancelled` is polled or anything is allocated.
    ///
    /// `cancelled` is polled `3 + 2 p(n) + 2 p(m)` times when it never returns `true`,
    /// with `p(k)` the nonzero multiples of [`crate::CANCEL_CHECK_EVERY`] below `k`
    /// (`(k - 1) / 4096`, 0 for `k == 0`):
    /// - before anything is allocated, after the endpoint pass (before the dangling
    ///   ids are sorted), and after both prefix sums (before the adjacency arrays are
    ///   allocated): 3 fixed polls;
    /// - `p(m)` in the endpoint pass and `p(m)` in the fill pass (per edge, so a hub
    ///   node's long list is interruptible too);
    /// - `p(n)` in each of the two prefix sums.
    ///
    /// `cancelled` may take a lock: it is never called per element.
    pub fn from_source_unless(
        src: &'a dyn CsrSource,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Option<Self>, EhError> {
        let n = src.node_count();
        let m = src.edge_count();
        let (node_count, edge_count) = layout_counts(n, m)?;
        let two_m = m.checked_mul(2).ok_or_else(too_large)?;
        if cancelled() {
            return Ok(None);
        }
        let lookup = |id: &str| -> Option<u32> {
            let (mut lo, mut hi) = (0usize, n);
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                match src.node_id(mid).as_bytes().cmp(id.as_bytes()) {
                    std::cmp::Ordering::Less => lo = mid + 1,
                    std::cmp::Ordering::Greater => hi = mid,
                    std::cmp::Ordering::Equal => return u32::try_from(mid).ok(),
                }
            }
            None
        };
        let n1 = n.checked_add(1).ok_or_else(too_large)?;
        let mut endpoints = Vec::with_capacity(two_m);
        let mut dangling: Vec<&'a str> = Vec::new();
        let mut out_deg = vec![0u32; n];
        let mut in_deg = vec![0u32; n];
        let mut qualifying = Vec::with_capacity(m);
        for j in 0..m {
            if cancelled_at(j, cancelled) {
                return Ok(None);
            }
            let (src_id, dst_id) = (src.edge_src(j), src.edge_dst(j));
            let s = lookup(src_id);
            let d = lookup(dst_id);
            endpoints.push(s.unwrap_or(CSR_NONE));
            endpoints.push(d.unwrap_or(CSR_NONE));
            if s.is_none() {
                dangling.push(src_id);
            }
            if d.is_none() {
                dangling.push(dst_id);
            }
            let traversable = match (s, d) {
                (Some(s), Some(d)) => {
                    src.edge_active(j) && src.node_active(s as usize) && src.node_active(d as usize)
                }
                _ => false,
            };
            qualifying.push(traversable);
            if let (true, Some(s), Some(d)) = (traversable, s, d) {
                out_deg[s as usize] += 1;
                in_deg[d as usize] += 1;
            }
        }
        if cancelled() {
            return Ok(None);
        }
        dangling.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        dangling.dedup();
        u32::try_from(dangling.len()).map_err(|_| too_large())?;
        let s_total = dangling
            .iter()
            .try_fold(0u64, |acc, id| acc.checked_add(id.len() as u64))
            .ok_or_else(too_large)?;
        u32::try_from(s_total).map_err(|_| too_large())?;
        let prefix = |deg: &[u32]| -> Result<Option<Vec<u32>>, EhError> {
            let mut offsets = Vec::with_capacity(n1);
            let mut total = 0u32;
            offsets.push(0);
            for (i, d) in deg.iter().enumerate() {
                if cancelled_at(i, cancelled) {
                    return Ok(None);
                }
                total = total.checked_add(*d).ok_or_else(too_large)?;
                offsets.push(total);
            }
            Ok(Some(offsets))
        };
        let Some(out_offsets) = prefix(&out_deg)? else {
            return Ok(None);
        };
        let Some(in_offsets) = prefix(&in_deg)? else {
            return Ok(None);
        };
        drop((out_deg, in_deg));
        if cancelled() {
            return Ok(None);
        }
        // C <= M <= u32::MAX: the sums above are checked, so this cannot truncate.
        let c = out_offsets[n] as usize;
        let mut out_fill: Vec<u32> = out_offsets[..n].to_vec();
        let mut in_fill: Vec<u32> = in_offsets[..n].to_vec();
        let mut out_edges = vec![0u32; c];
        let mut in_edges = vec![0u32; c];
        for (j, traversable) in qualifying.iter().enumerate() {
            if cancelled_at(j, cancelled) {
                return Ok(None);
            }
            if !traversable {
                continue;
            }
            let (s, d) = (endpoints[2 * j] as usize, endpoints[2 * j + 1] as usize);
            // `j < M <= u32::MAX` (checked by `layout_counts`).
            out_edges[out_fill[s] as usize] = j as u32;
            out_fill[s] += 1;
            in_edges[in_fill[d] as usize] = j as u32;
            in_fill[d] += 1;
        }
        Ok(Some(Self {
            node_count,
            edge_count,
            endpoints,
            out_offsets,
            out_edges,
            in_offsets,
            in_edges,
            dangling,
        }))
    }

    /// C: the number of traversable edges (saturating at `u32::MAX`; [`Self::check`]
    /// refuses a build whose `out_edges` is longer).
    pub fn csr_edge_count(&self) -> u32 {
        u32::try_from(self.out_edges.len()).unwrap_or(u32::MAX)
    }

    /// The shape [`write_csr`] serializes, checked before anything is allocated (the
    /// fields are public, so a hand-made build may be inconsistent; R2-P2-1):
    ///
    /// * `endpoints.len() == 2 M`, `out_offsets.len() == in_offsets.len() == N + 1`,
    ///   `out_edges.len() == in_edges.len() == C <= u32::MAX`;
    /// * `D = dangling.len()` and `S = Σ dangling[i].len()` fit `u32` (checked sum).
    ///
    /// Any violation is `invalid(..)`, never a panic. Only the **shape** is checked:
    /// the values themselves (offset monotonicity, ordinal ranges, the CSR rule) are
    /// the reader's `VerifyLevel::Full` checks, and the adversarial tests rely on
    /// serializing shape-consistent builds that break them.
    pub fn check(&self) -> Result<(), EhError> {
        let bad = |what: &str| EhError::invalid(format!("inconsistent CsrBuild: {what}"));
        let n = self.node_count as usize;
        let m = self.edge_count as usize;
        let two_m = m.checked_mul(2).ok_or_else(too_large)?;
        if self.endpoints.len() != two_m {
            return Err(bad("endpoints.len() != 2 * edge_count"));
        }
        let n1 = n.checked_add(1).ok_or_else(too_large)?;
        if self.out_offsets.len() != n1 || self.in_offsets.len() != n1 {
            return Err(bad("an offsets array is not node_count + 1 long"));
        }
        let c = self.out_edges.len();
        if self.in_edges.len() != c {
            return Err(bad("out_edges and in_edges differ in length"));
        }
        u32::try_from(c).map_err(|_| too_large())?;
        u32::try_from(self.dangling.len()).map_err(|_| too_large())?;
        let s_total = self
            .dangling
            .iter()
            .try_fold(0u64, |acc, id| acc.checked_add(id.len() as u64))
            .ok_or_else(too_large)?;
        u32::try_from(s_total).map_err(|_| too_large())?;
        Ok(())
    }
}

/// The identity fields of a `graph.csr` header.
#[derive(Debug, Clone)]
pub struct CsrIdentity<'a> {
    pub graph_version: u64,
    pub snapshot_id: &'a str,
    pub namespace: &'a str,
    pub nodes_arrow_len: u64,
    pub edges_arrow_len: u64,
    pub nodes_arrow_digest: [u8; 32],
    pub edges_arrow_digest: [u8; 32],
}

fn put_u32(b: &mut [u8], at: usize, v: u32) {
    b[at..at + 4].copy_from_slice(&v.to_le_bytes());
}

fn put_u64(b: &mut [u8], at: usize, v: u64) {
    b[at..at + 8].copy_from_slice(&v.to_le_bytes());
}

fn put_u32s(b: &mut [u8], at: usize, values: &[u32]) {
    for (i, v) in values.iter().enumerate() {
        put_u32(b, at + 4 * i, *v);
    }
}

/// Section sizes and placement of a serialized build.
struct Placement {
    d: u64,
    s: u64,
    lengths: [u64; CSR_SECTION_COUNT],
    offsets: [u64; CSR_SECTION_COUNT],
    file_len: u64,
}

/// The placement [`write_csr`] serializes `build` with. [`CsrBuild::check`] must have
/// passed: it proved C, D, S <= u32::MAX and every vector's exact length, so the sizes
/// match the sections written and the dangling offsets cannot wrap.
fn placement(build: &CsrBuild<'_>) -> Result<Placement, EhError> {
    let n = u64::from(build.node_count);
    let m = u64::from(build.edge_count);
    let c = u64::from(build.csr_edge_count());
    let d = build.dangling.len() as u64;
    let s = build
        .dangling
        .iter()
        .try_fold(0u64, |acc, id| acc.checked_add(id.len() as u64))
        .ok_or_else(too_large)?;
    let lengths = section_lengths(n, m, c, d, s).ok_or_else(too_large)?;
    let (offsets, file_len) = canonical_placement(&lengths).ok_or_else(too_large)?;
    Ok(Placement {
        d,
        s,
        lengths,
        offsets,
        file_len,
    })
}

/// The exact length of the `Vec<u8>` [`write_csr`] returns for `build` (it allocates
/// exactly this much, once), so a caller can reserve it first. An inconsistent build
/// is refused as [`write_csr`] refuses it.
pub fn serialized_len(build: &CsrBuild<'_>) -> Result<u64, EhError> {
    build.check()?;
    Ok(placement(build)?.file_len)
}

/// Upper bound of the heap bytes [`CsrBuild::from_source`] allocates for `n` nodes and
/// `m` edges, all live at once: `endpoints` (`2 M` ordinals), `qualifying` (`M`
/// bytes), the degree, offset and fill arrays (`N` or `N + 1` ordinals each),
/// `out_edges`/`in_edges` (`C <= M` each), and `dangling` (at most `2 M` pushes of a
/// `&str`, amortized doubling from 4, counted twice for the moment a reallocation
/// holds the old and the new buffer). `None` if it overflows `u64`.
pub fn build_heap_bound(n: u64, m: u64) -> Option<u64> {
    const ORD: u64 = 4;
    let two_m = m.checked_mul(2)?;
    let n1 = n.checked_add(1)?;
    let dangling_slots = two_m.max(4).checked_next_power_of_two()?;
    let dangling = dangling_slots
        .checked_mul(std::mem::size_of::<&str>() as u64)?
        .checked_mul(2)?;
    [
        two_m.checked_mul(ORD)?,  // endpoints
        m,                        // qualifying
        n.checked_mul(2 * ORD)?,  // out_deg, in_deg
        n1.checked_mul(2 * ORD)?, // out_offsets, in_offsets
        n.checked_mul(2 * ORD)?,  // out_fill, in_fill
        m.checked_mul(2 * ORD)?,  // out_edges, in_edges
        dangling,
    ]
    .into_iter()
    .try_fold(0u64, u64::checked_add)
}

/// Serialize `build` as a layout-1 `graph.csr` (deterministic: the same input gives
/// the same bytes). An inconsistent `build` is refused by [`CsrBuild::check`] before
/// anything is allocated; this never panics.
pub fn write_csr(build: &CsrBuild<'_>, id: &CsrIdentity<'_>) -> Result<Vec<u8>, EhError> {
    build.check()?;
    validate_namespace(id.namespace)?;
    if id.namespace.len() > field::NAMESPACE_LEN {
        return Err(EhError::invalid("namespace does not fit graph.csr"));
    }
    match snapshot_id_parts(id.snapshot_id) {
        Some((version, _))
            if version == id.graph_version && id.snapshot_id.len() <= field::SNAPSHOT_ID_LEN => {}
        _ => {
            return Err(EhError::invalid(format!(
                "snapshot id {:?} does not match graph version {}",
                id.snapshot_id, id.graph_version
            )))
        }
    }
    let n = u64::from(build.node_count);
    let m = u64::from(build.edge_count);
    let c = u64::from(build.csr_edge_count());
    let Placement {
        d,
        s,
        lengths,
        offsets,
        file_len,
    } = placement(build)?;
    let total = usize::try_from(file_len).map_err(|_| too_large())?;
    let mut out = vec![0u8; total];
    let at = |k: usize| offsets[k] as usize;
    put_u32s(&mut out, at(0), &build.endpoints);
    put_u32s(&mut out, at(1), &build.out_offsets);
    put_u32s(&mut out, at(2), &build.out_edges);
    put_u32s(&mut out, at(3), &build.in_offsets);
    put_u32s(&mut out, at(4), &build.in_edges);
    let base = at(5);
    put_u64(&mut out, base, d);
    put_u64(&mut out, base + 8, s);
    let mut off = 0u32;
    let mut text = base + 16 + 4 * (d as usize + 1);
    put_u32(&mut out, base + 16, 0);
    for (i, dangling) in build.dangling.iter().enumerate() {
        let len = u32::try_from(dangling.len()).map_err(|_| too_large())?;
        off = off.checked_add(len).ok_or_else(too_large)?;
        put_u32(&mut out, base + 16 + 4 * (i + 1), off);
        out[text..text + dangling.len()].copy_from_slice(dangling.as_bytes());
        text += dangling.len();
    }
    for k in 0..CSR_SECTION_COUNT {
        let e = CSR_TABLE_OFFSET + k * CSR_ENTRY_LEN;
        let data = &out[at(k)..at(k) + lengths[k] as usize];
        let crc = crc32fast::hash(data);
        put_u32(&mut out, e, k as u32 + 1);
        put_u32(&mut out, e + 4, CSR_SECTION_REQUIRED);
        put_u64(&mut out, e + 8, offsets[k]);
        put_u64(&mut out, e + 16, lengths[k]);
        put_u32(&mut out, e + 24, crc);
        put_u32(&mut out, e + 28, 0);
    }
    let h = &mut out[..CSR_HEADER_LEN];
    h[field::MAGIC..field::MAGIC + 8].copy_from_slice(CSR_MAGIC);
    put_u32(h, field::LAYOUT_VERSION, CSR_LAYOUT_VERSION);
    put_u32(h, field::BYTE_ORDER, CSR_BYTE_ORDER);
    put_u32(h, field::HEADER_LEN, CSR_HEADER_LEN as u32);
    put_u32(h, field::REQUIRED_FLAGS, 0);
    h[field::ORDINAL_WIDTH] = CSR_ORDINAL_WIDTH;
    h[field::OFFSET_WIDTH] = CSR_OFFSET_WIDTH;
    h[field::ID_LOOKUP] = CSR_ID_LOOKUP_BINARY_SEARCH;
    h[field::CHECKSUM_ALG] = CSR_CHECKSUM_CRC32;
    put_u32(h, field::SECTION_COUNT, CSR_SECTION_COUNT as u32);
    put_u64(h, field::SECTION_TABLE_OFFSET, CSR_TABLE_OFFSET as u64);
    put_u64(h, field::FILE_LEN, file_len);
    put_u64(h, field::GRAPH_VERSION, id.graph_version);
    put_u64(h, field::NODE_COUNT, n);
    put_u64(h, field::EDGE_COUNT, m);
    put_u64(h, field::CSR_EDGE_COUNT, c);
    put_u64(h, field::NODES_ARROW_LEN, id.nodes_arrow_len);
    put_u64(h, field::EDGES_ARROW_LEN, id.edges_arrow_len);
    h[field::NODES_ARROW_DIGEST..field::NODES_ARROW_DIGEST + 32]
        .copy_from_slice(&id.nodes_arrow_digest);
    h[field::EDGES_ARROW_DIGEST..field::EDGES_ARROW_DIGEST + 32]
        .copy_from_slice(&id.edges_arrow_digest);
    h[field::SNAPSHOT_ID..field::SNAPSHOT_ID + id.snapshot_id.len()]
        .copy_from_slice(id.snapshot_id.as_bytes());
    h[field::NAMESPACE..field::NAMESPACE + id.namespace.len()]
        .copy_from_slice(id.namespace.as_bytes());
    put_u32(
        h,
        field::FILE_DIGEST_ALG,
        CSR_FILE_DIGEST_FSVERITY_SHA256_4K,
    );
    let table_crc = crc32fast::hash(&out[CSR_TABLE_OFFSET..CSR_TABLE_END]);
    put_u32(&mut out, field::SECTION_TABLE_CRC32, table_crc);
    let header_crc = crc32fast::hash(&out[..field::HEADER_CRC32]);
    put_u32(&mut out, field::HEADER_CRC32, header_crc);
    Ok(out)
}

// ---------------------------------------------------------------------------
// Reader: header, table, CRCs (2.5 items 1-2)

/// Why a `graph.csr` was refused: damage, or a valid file of a layout, flag or
/// algorithm this build does not support (section 3: `Unsupported`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CsrError {
    pub unsupported: bool,
    pub detail: String,
}

impl CsrError {
    fn corrupt(detail: impl Into<String>) -> Self {
        Self {
            unsupported: false,
            detail: detail.into(),
        }
    }

    fn unsupported(detail: impl Into<String>) -> Self {
        Self {
            unsupported: true,
            detail: detail.into(),
        }
    }

    /// As a returned error naming the snapshot.
    pub fn into_eh(self, snapshot: &str) -> EhError {
        if self.unsupported {
            EhError::unavailable(format!(
                "snapshot {snapshot} is unsupported by this build: graph.csr: {}",
                self.detail
            ))
        } else {
            EhError::unavailable(format!(
                "snapshot {snapshot} is damaged: graph.csr: {}",
                self.detail
            ))
        }
    }
}

fn rd_u32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(b[at..at + 4].try_into().expect("4 bytes"))
}

fn rd_u64(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(b[at..at + 8].try_into().expect("8 bytes"))
}

/// A fixed NUL-padded string field: content before the first NUL, every byte from it
/// on zero, content non-empty ASCII.
fn fixed_str(field: &[u8], name: &str) -> Result<String, CsrError> {
    let end = field.iter().position(|b| *b == 0).unwrap_or(field.len());
    if field[end..].iter().any(|b| *b != 0) {
        return Err(CsrError::corrupt(format!(
            "{name} has bytes after its NUL padding"
        )));
    }
    let content = &field[..end];
    if content.is_empty() || !content.is_ascii() {
        return Err(CsrError::corrupt(format!("{name} is empty or not ASCII")));
    }
    Ok(String::from_utf8(content.to_vec()).expect("ASCII"))
}

/// The header, section table and counts of a `graph.csr`, before its section CRCs
/// are checked (5.2 step 4).
#[derive(Debug, Clone)]
pub struct CsrHead {
    pub header: CsrHeader,
    pub ranges: [Range<u64>; CSR_SECTION_COUNT],
    pub crcs: [u32; CSR_SECTION_COUNT],
    /// D and S, read from `DANGLING_IDS`.
    pub dangling_count: u64,
    pub dangling_bytes: u64,
}

impl CsrHead {
    /// `D_bound = min((L6 - 20) / 4, 2M, u32::MAX)` (5.2 step 4).
    pub fn dangling_bound(&self) -> u64 {
        let l6 = self.ranges[5].end - self.ranges[5].start;
        ((l6.saturating_sub(20)) / 4)
            .min(self.header.edge_count.saturating_mul(2))
            .min(u64::from(u32::MAX))
    }
}

/// Read and check the header and section table (`pread` of the first 704 bytes plus
/// the 16-byte `DANGLING_IDS` prefix): magic, versions, algorithms, flags, reserved
/// bytes, string rules, both CRCs, the count relations and the canonical placement.
pub fn read_head(src: &dyn ReadAt) -> Result<CsrHead, CsrError> {
    let len = src.len();
    if len < CSR_TABLE_END as u64 {
        return Err(CsrError::corrupt(format!(
            "{len} bytes is shorter than the header and section table (truncated)"
        )));
    }
    let mut b = [0u8; CSR_TABLE_END];
    src.read_exact_at(&mut b, 0)
        .map_err(|err| CsrError::corrupt(err.message))?;
    if &b[..8] != CSR_MAGIC {
        return Err(CsrError::corrupt("bad magic"));
    }
    let layout = rd_u32(&b, field::LAYOUT_VERSION);
    if layout > CSR_LAYOUT_VERSION {
        return Err(CsrError::unsupported(format!(
            "layout version {layout}; this build reads layout {CSR_LAYOUT_VERSION}"
        )));
    }
    if layout != CSR_LAYOUT_VERSION {
        return Err(CsrError::corrupt(format!("layout version {layout}")));
    }
    let order = rd_u32(&b, field::BYTE_ORDER);
    if order != CSR_BYTE_ORDER {
        return Err(CsrError::corrupt(format!("byte order mark {order:#010x}")));
    }
    if crc32fast::hash(&b[..field::HEADER_CRC32]) != rd_u32(&b, field::HEADER_CRC32) {
        return Err(CsrError::corrupt("header CRC mismatch"));
    }
    let required = rd_u32(&b, field::REQUIRED_FLAGS);
    if required != 0 {
        return Err(CsrError::unsupported(format!(
            "unknown required flags {required:#x}"
        )));
    }
    if b[field::CHECKSUM_ALG] != CSR_CHECKSUM_CRC32 {
        return Err(CsrError::unsupported(format!(
            "checksum algorithm {}",
            b[field::CHECKSUM_ALG]
        )));
    }
    let digest_alg = rd_u32(&b, field::FILE_DIGEST_ALG);
    if digest_alg != CSR_FILE_DIGEST_FSVERITY_SHA256_4K {
        return Err(CsrError::unsupported(format!(
            "file digest algorithm {digest_alg}"
        )));
    }
    if rd_u32(&b, field::HEADER_LEN) as usize != CSR_HEADER_LEN
        || b[field::ORDINAL_WIDTH] != CSR_ORDINAL_WIDTH
        || b[field::OFFSET_WIDTH] != CSR_OFFSET_WIDTH
        || b[field::ID_LOOKUP] != CSR_ID_LOOKUP_BINARY_SEARCH
        || rd_u32(&b, field::SECTION_COUNT) as usize != CSR_SECTION_COUNT
        || rd_u64(&b, field::SECTION_TABLE_OFFSET) != CSR_TABLE_OFFSET as u64
    {
        return Err(CsrError::corrupt(
            "unexpected header length, widths, id lookup, section count or table offset",
        ));
    }
    if rd_u64(&b, field::RESERVED_80) != 0
        || b[field::RESERVED_368..field::HEADER_CRC32]
            .iter()
            .any(|v| *v != 0)
    {
        return Err(CsrError::corrupt("reserved header bytes are not zero"));
    }
    let file_len = rd_u64(&b, field::FILE_LEN);
    if file_len != len {
        return Err(CsrError::corrupt(format!(
            "header records {file_len} bytes but the file has {len} (truncated or extended)"
        )));
    }
    let snapshot_id = fixed_str(
        &b[field::SNAPSHOT_ID..field::SNAPSHOT_ID + field::SNAPSHOT_ID_LEN],
        "snapshot_id",
    )?;
    let namespace = fixed_str(
        &b[field::NAMESPACE..field::NAMESPACE + field::NAMESPACE_LEN],
        "namespace",
    )?;
    validate_namespace(&namespace).map_err(|_| CsrError::corrupt("namespace is not valid"))?;
    let graph_version = rd_u64(&b, field::GRAPH_VERSION);
    match snapshot_id_parts(&snapshot_id) {
        Some((version, _)) if version == graph_version => {}
        _ => {
            return Err(CsrError::corrupt(format!(
                "snapshot_id {snapshot_id:?} does not name graph version {graph_version}"
            )))
        }
    }
    if crc32fast::hash(&b[CSR_TABLE_OFFSET..CSR_TABLE_END])
        != rd_u32(&b, field::SECTION_TABLE_CRC32)
    {
        return Err(CsrError::corrupt("section table CRC mismatch"));
    }
    let n = rd_u64(&b, field::NODE_COUNT);
    let m = rd_u64(&b, field::EDGE_COUNT);
    let c = rd_u64(&b, field::CSR_EDGE_COUNT);
    let max = u64::from(u32::MAX);
    if n > max || m > max || c > max {
        return Err(CsrError::corrupt("a count exceeds u32::MAX"));
    }
    if c > m || (n == 0 && c != 0) || (m == 0 && c != 0) {
        return Err(CsrError::corrupt(format!(
            "count relations violated: N = {n}, M = {m}, C = {c}"
        )));
    }
    let mut ranges: [Range<u64>; CSR_SECTION_COUNT] = Default::default();
    let mut crcs = [0u32; CSR_SECTION_COUNT];
    let mut lengths = [0u64; CSR_SECTION_COUNT];
    let mut offsets = [0u64; CSR_SECTION_COUNT];
    for k in 0..CSR_SECTION_COUNT {
        let e = CSR_TABLE_OFFSET + k * CSR_ENTRY_LEN;
        let kind = rd_u32(&b, e);
        if kind != k as u32 + 1 {
            return Err(CsrError::corrupt(format!(
                "section {} has kind {kind}",
                k + 1
            )));
        }
        if rd_u32(&b, e + 4) != CSR_SECTION_REQUIRED {
            return Err(CsrError::corrupt(format!(
                "section kind {kind} has flags other than REQUIRED"
            )));
        }
        if rd_u32(&b, e + 28) != 0 {
            return Err(CsrError::corrupt(format!(
                "section kind {kind} reserved field is not zero"
            )));
        }
        offsets[k] = rd_u64(&b, e + 8);
        lengths[k] = rd_u64(&b, e + 16);
        crcs[k] = rd_u32(&b, e + 24);
    }
    // Exact lengths of kinds 1..5 from N, M, C; kind 6 from D and S below.
    let want =
        section_lengths(n, m, c, 0, 0).ok_or_else(|| CsrError::corrupt("counts overflow"))?;
    for k in 0..5 {
        if lengths[k] != want[k] {
            return Err(CsrError::corrupt(format!(
                "section kind {} is {} bytes, expected {} for N = {n}, M = {m}, C = {c}",
                k + 1,
                lengths[k],
                want[k]
            )));
        }
    }
    if lengths[5] < 20 {
        return Err(CsrError::corrupt(
            "DANGLING_IDS is shorter than its fixed part",
        ));
    }
    let (canonical, end) = canonical_placement(&lengths)
        .ok_or_else(|| CsrError::corrupt("section placement overflows"))?;
    for k in 0..CSR_SECTION_COUNT {
        if offsets[k] != canonical[k] {
            return Err(CsrError::corrupt(format!(
                "section kind {} at offset {}, canonical {}",
                k + 1,
                offsets[k],
                canonical[k]
            )));
        }
        ranges[k] = offsets[k]..offsets[k] + lengths[k];
    }
    if end != file_len {
        return Err(CsrError::corrupt(format!(
            "file_len {file_len} is not the end of the last section ({end})"
        )));
    }
    let mut prefix = [0u8; 16];
    src.read_exact_at(&mut prefix, offsets[5])
        .map_err(|err| CsrError::corrupt(err.message))?;
    let d = rd_u64(&prefix, 0);
    let s = rd_u64(&prefix, 8);
    if d > max || d > m.saturating_mul(2) || (m == 0 && d != 0) || s > max {
        return Err(CsrError::corrupt(format!(
            "count relations violated: M = {m}, D = {d}, S = {s}"
        )));
    }
    let l6 = section_lengths(n, m, c, d, s).ok_or_else(|| CsrError::corrupt("counts overflow"))?[5];
    if l6 != lengths[5] {
        return Err(CsrError::corrupt(format!(
            "DANGLING_IDS is {} bytes, expected {l6} for D = {d}, S = {s}",
            lengths[5]
        )));
    }
    let mut nodes_arrow_digest = [0u8; 32];
    nodes_arrow_digest
        .copy_from_slice(&b[field::NODES_ARROW_DIGEST..field::NODES_ARROW_DIGEST + 32]);
    let mut edges_arrow_digest = [0u8; 32];
    edges_arrow_digest
        .copy_from_slice(&b[field::EDGES_ARROW_DIGEST..field::EDGES_ARROW_DIGEST + 32]);
    Ok(CsrHead {
        header: CsrHeader {
            file_len,
            graph_version,
            node_count: n,
            edge_count: m,
            csr_edge_count: c,
            nodes_arrow_len: rd_u64(&b, field::NODES_ARROW_LEN),
            edges_arrow_len: rd_u64(&b, field::EDGES_ARROW_LEN),
            nodes_arrow_digest,
            edges_arrow_digest,
            snapshot_id,
            namespace,
        },
        ranges,
        crcs,
        dangling_count: d,
        dangling_bytes: s,
    })
}

/// Stream every section through its CRC and check every gap byte is zero (5.2 step 7;
/// with [`read_head`], every byte of the file is covered).
pub fn verify_sections(src: &dyn ReadAt, head: &CsrHead, chunk: &mut [u8]) -> Result<(), CsrError> {
    let mut prev_end = CSR_TABLE_END as u64;
    for k in 0..CSR_SECTION_COUNT {
        let range = head.ranges[k].clone();
        let mut gap_ok = true;
        for_each_chunk(src, prev_end..range.start, chunk, |gap| {
            gap_ok &= gap.iter().all(|b| *b == 0);
            Ok(())
        })
        .map_err(|err| CsrError::corrupt(err.message))?;
        if !gap_ok {
            return Err(CsrError::corrupt(format!(
                "non-zero padding before section kind {}",
                k + 1
            )));
        }
        let mut hasher = crc32fast::Hasher::new();
        for_each_chunk(src, range.clone(), chunk, |piece| {
            hasher.update(piece);
            Ok(())
        })
        .map_err(|err| CsrError::corrupt(err.message))?;
        if hasher.finalize() != head.crcs[k] {
            return Err(CsrError::corrupt(format!(
                "section kind {} CRC mismatch",
                k + 1
            )));
        }
        prev_end = range.end;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Views over the bytes

/// A checked `graph.csr` over its backing bytes: header, table and every CRC verified.
/// Accessors bounds-check every ordinal and offset; a violation is a returned
/// `snapshot <id> is damaged` error, never a panic (soundness never depends on the
/// `Full` invariants).
#[derive(Debug, Clone)]
pub struct CsrLayout {
    file: SnapshotBytes,
    header: CsrHeader,
    ranges: [Range<usize>; CSR_SECTION_COUNT],
    dangling_count: u32,
    label: Arc<str>,
}

impl CsrLayout {
    /// Check `file` completely (header, table, all CRCs, gaps) and wrap it.
    pub fn open(file: SnapshotBytes, label: &str) -> Result<Self, CsrError> {
        let head = read_head(&Mem(file.bytes()))?;
        verify_sections(&Mem(file.bytes()), &head, &mut [])?;
        Self::from_verified(file, head, label)
    }

    /// Wrap bytes whose head and CRCs were verified (by `pread`, before mapping).
    pub(crate) fn from_verified(
        file: SnapshotBytes,
        head: CsrHead,
        label: &str,
    ) -> Result<Self, CsrError> {
        if file.bytes().len() as u64 != head.header.file_len {
            return Err(CsrError::corrupt("mapped length differs from file_len"));
        }
        let mut ranges: [Range<usize>; CSR_SECTION_COUNT] = Default::default();
        for (k, r) in head.ranges.iter().enumerate() {
            let start =
                usize::try_from(r.start).map_err(|_| CsrError::corrupt("offset overflows"))?;
            let end = usize::try_from(r.end).map_err(|_| CsrError::corrupt("offset overflows"))?;
            ranges[k] = start..end;
        }
        if crate::sys::big_endian_host() {
            return Err(CsrError::unsupported(
                "big-endian hosts cannot use graph.csr views",
            ));
        }
        Ok(Self {
            file,
            header: head.header,
            ranges,
            dangling_count: head.dangling_count as u32,
            label: Arc::from(label),
        })
    }

    pub fn header(&self) -> &CsrHeader {
        &self.header
    }

    pub fn bytes(&self) -> &SnapshotBytes {
        &self.file
    }

    pub fn file_len(&self) -> u64 {
        self.header.file_len
    }

    pub fn node_count(&self) -> u32 {
        self.header.node_count as u32
    }

    pub fn edge_count(&self) -> u32 {
        self.header.edge_count as u32
    }

    pub fn csr_edge_count(&self) -> u32 {
        self.header.csr_edge_count as u32
    }

    pub fn dangling_count(&self) -> u32 {
        self.dangling_count
    }

    fn damaged(&self, detail: impl std::fmt::Display) -> EhError {
        EhError::unavailable(format!(
            "snapshot {} is damaged: graph.csr: {detail}",
            self.label
        ))
    }

    fn u32s(&self, range: Range<usize>) -> Result<&[u32], EhError> {
        let raw = self
            .file
            .bytes()
            .get(range)
            .ok_or_else(|| self.damaged("section out of bounds"))?;
        bytemuck::try_cast_slice(raw).map_err(|_| self.damaged("section is misaligned"))
    }

    fn section(&self, kind: u32) -> Result<&[u32], EhError> {
        self.u32s(self.ranges[kind as usize - 1].clone())
    }

    /// `2 M` values: `(src_ord, dst_ord)` per edge.
    pub fn endpoints(&self) -> Result<&[u32], EhError> {
        self.section(section::EDGE_ENDPOINTS)
    }

    pub fn out_offsets(&self) -> Result<&[u32], EhError> {
        self.section(section::OUT_OFFSETS)
    }

    pub fn out_edges(&self) -> Result<&[u32], EhError> {
        self.section(section::OUT_EDGES)
    }

    pub fn in_offsets(&self) -> Result<&[u32], EhError> {
        self.section(section::IN_OFFSETS)
    }

    pub fn in_edges(&self) -> Result<&[u32], EhError> {
        self.section(section::IN_EDGES)
    }

    /// `(src_ord, dst_ord)` of edge ordinal `edge`.
    pub fn endpoint(&self, edge: u32) -> Result<(u32, u32), EhError> {
        let all = self.endpoints()?;
        let at = (edge as usize)
            .checked_mul(2)
            .filter(|at| at + 1 < all.len())
            .ok_or_else(|| self.damaged(format!("edge ordinal {edge} out of range")))?;
        Ok((all[at], all[at + 1]))
    }

    fn adjacency<'e>(
        &self,
        offsets: &[u32],
        entries: &'e [u32],
        node: u32,
    ) -> Result<&'e [u32], EhError> {
        let i = node as usize;
        let (lo, hi) = match (
            offsets.get(i),
            i.checked_add(1).and_then(|j| offsets.get(j)),
        ) {
            (Some(lo), Some(hi)) => (*lo as usize, *hi as usize),
            _ => return Err(self.damaged(format!("node ordinal {node} out of range"))),
        };
        if lo > hi || hi > entries.len() {
            return Err(self.damaged(format!("offsets of node ordinal {node} out of range")));
        }
        Ok(&entries[lo..hi])
    }

    /// Edge ordinals of the traversable edges leaving node ordinal `node`.
    pub fn out_edges_of(&self, node: u32) -> Result<&[u32], EhError> {
        self.adjacency(self.out_offsets()?, self.out_edges()?, node)
    }

    /// Edge ordinals of the traversable edges entering node ordinal `node`.
    pub fn in_edges_of(&self, node: u32) -> Result<&[u32], EhError> {
        self.adjacency(self.in_offsets()?, self.in_edges()?, node)
    }

    fn dangling_parts(&self) -> Result<(&[u32], &[u8]), EhError> {
        let r = self.ranges[5].clone();
        let d = self.dangling_count as usize;
        let offs_start = r.start + 16;
        let offs_end = offs_start + 4 * (d + 1);
        let offs = self.u32s(offs_start..offs_end)?;
        let text = self
            .file
            .bytes()
            .get(offs_end..r.end)
            .ok_or_else(|| self.damaged("DANGLING_IDS out of bounds"))?;
        Ok((offs, text))
    }

    /// Dangling id `i` (bounds and UTF-8 checked per access).
    pub fn dangling_id(&self, i: u32) -> Result<&str, EhError> {
        let (offs, text) = self.dangling_parts()?;
        let i = i as usize;
        let (lo, hi) = match (offs.get(i), offs.get(i + 1)) {
            (Some(lo), Some(hi)) if i < self.dangling_count as usize => {
                (*lo as usize, *hi as usize)
            }
            _ => return Err(self.damaged(format!("dangling index {i} out of range"))),
        };
        if lo > hi || hi > text.len() {
            return Err(self.damaged(format!("dangling offsets {lo}..{hi} out of range")));
        }
        std::str::from_utf8(&text[lo..hi])
            .map_err(|_| self.damaged(format!("dangling id {i} is not UTF-8")))
    }

    /// The index of dangling id `probe`: at most `ceil(log2(D + 1))` comparisons. A
    /// probe that fails `validate_id` cannot be stored and returns `None` unsearched.
    pub fn find_dangling(&self, probe: &str) -> Result<Option<u32>, EhError> {
        if validate_id(probe).is_err() {
            return Ok(None);
        }
        let (mut lo, mut hi) = (0u32, self.dangling_count);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.dangling_id(mid)?.as_bytes().cmp(probe.as_bytes()) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Ok(Some(mid)),
            }
        }
        Ok(None)
    }
}

// ---------------------------------------------------------------------------
// Full validation (2.5 items 3-7)

/// Heap bytes [`validate_full`] allocates for `d_bound` dangling ids: the
/// dangling-referenced bitset (5.2 step 5).
pub fn full_scratch_bytes(d_bound: u64) -> u64 {
    d_bound.div_ceil(64).saturating_mul(8)
}

/// The `Full` invariants over the views, each linear in N, M, C, D, S or
/// `O(M log D)`; reads `graph.csr` and the Arrow `id`, `src`, `dst` and `active`
/// columns only.
pub fn validate_full(csr: &CsrLayout, nodes: &ArrowView, edges: &ArrowView) -> Result<(), EhError> {
    let bad = |detail: String| csr.damaged(detail);
    let n = csr.node_count();
    let m = csr.edge_count();
    if nodes.rows() != n as usize || edges.rows() != m as usize {
        return Err(bad(format!(
            "indexes {n} nodes and {m} edges but the Arrow files hold {} and {}",
            nodes.rows(),
            edges.rows()
        )));
    }

    // 3. Ids: strictly ascending by bytes; the write rule on node ids; edge ids
    //    non-empty (UTF-8 is checked by every access).
    let mut prev: Option<&str> = None;
    for i in 0..n {
        let id = nodes.id(i)?;
        validate_id(id).map_err(|_| bad(format!("node ordinal {i} has an invalid id")))?;
        if prev.is_some_and(|p| p.as_bytes() >= id.as_bytes()) {
            return Err(bad(format!(
                "node ids are not strictly ascending at ordinal {i}"
            )));
        }
        prev = Some(id);
    }
    let mut prev: Option<&str> = None;
    for j in 0..m {
        let id = edges.id(j)?;
        if id.is_empty() {
            return Err(bad(format!("edge ordinal {j} has an empty id")));
        }
        if prev.is_some_and(|p| p.as_bytes() >= id.as_bytes()) {
            return Err(bad(format!(
                "edge ids are not strictly ascending at ordinal {j}"
            )));
        }
        prev = Some(id);
    }

    // 7 (structure). Dangling ids: offsets from 0, monotonic, ending at S; UTF-8; the
    //    write rule; strictly ascending.
    let d = csr.dangling_count();
    {
        let (offs, text) = csr.dangling_parts()?;
        if offs.first() != Some(&0) || offs.last().map(|v| *v as usize) != Some(text.len()) {
            return Err(bad("DANGLING_IDS offsets do not span 0..S".into()));
        }
        if offs.windows(2).any(|w| w[0] > w[1]) {
            return Err(bad("DANGLING_IDS offsets decrease".into()));
        }
        let mut prev: Option<&str> = None;
        for i in 0..d {
            let id = csr.dangling_id(i)?;
            validate_id(id).map_err(|_| bad(format!("dangling id {i} is not a valid id")))?;
            if prev.is_some_and(|p| p.as_bytes() >= id.as_bytes()) {
                return Err(bad(format!(
                    "dangling ids are not strictly ascending at {i}"
                )));
            }
            prev = Some(id);
        }
    }

    // 4. Endpoints: a node ordinal whose id equals the Arrow endpoint, or NONE and the
    //    endpoint is a dangling id (binary search; marks the bitset).
    let mut referenced = vec![0u64; (d as usize).div_ceil(64)];
    let endpoints = csr.endpoints()?;
    for j in 0..m {
        for (side, value, text) in [
            ("src", endpoints[2 * j as usize], edges.src(j)?),
            ("dst", endpoints[2 * j as usize + 1], edges.dst(j)?),
        ] {
            validate_id(text)
                .map_err(|_| bad(format!("edge ordinal {j} {side} is not a valid id")))?;
            if value < n {
                if nodes.id(value)?.as_bytes() != text.as_bytes() {
                    return Err(bad(format!(
                        "edge ordinal {j} {side} ordinal {value} disagrees with edges.arrow"
                    )));
                }
            } else if value == CSR_NONE {
                let Some(k) = csr.find_dangling(text)? else {
                    return Err(bad(format!(
                        "edge ordinal {j} {side} is neither a node nor a dangling id"
                    )));
                };
                referenced[k as usize / 64] |= 1 << (k % 64);
            } else {
                return Err(bad(format!(
                    "edge ordinal {j} {side} ordinal {value} is out of range"
                )));
            }
        }
    }

    // 5. Disjointness: one linear merge of the sorted dangling and node ids.
    let (mut i, mut k) = (0u32, 0u32);
    while i < n && k < d {
        match nodes.id(i)?.as_bytes().cmp(csr.dangling_id(k)?.as_bytes()) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => k += 1,
            std::cmp::Ordering::Equal => {
                return Err(bad(format!("dangling id {k} is also a node id")));
            }
        }
    }

    // 7 (use). Every dangling id is referenced by at least one NONE endpoint.
    if let Some(k) = (0..d).find(|k| referenced[*k as usize / 64] & (1 << (k % 64)) == 0) {
        return Err(bad(format!(
            "dangling id {k} is not referenced by any edge"
        )));
    }

    // 6. CSR: both directions.
    let qualifies = |j: u32| -> Result<bool, EhError> {
        let (s, t) = (endpoints[2 * j as usize], endpoints[2 * j as usize + 1]);
        Ok(s < n && t < n && edges.active(j)? && nodes.active(s)? && nodes.active(t)?)
    };
    let mut qualifying = 0u64;
    for j in 0..m {
        if qualifies(j)? {
            qualifying += 1;
        }
    }
    if qualifying != u64::from(csr.csr_edge_count()) {
        return Err(bad(format!(
            "{qualifying} edges are traversable but C = {}",
            csr.csr_edge_count()
        )));
    }
    for (name, offsets, entries, side) in [
        ("OUT", csr.out_offsets()?, csr.out_edges()?, 0usize),
        ("IN", csr.in_offsets()?, csr.in_edges()?, 1usize),
    ] {
        if offsets.len() != n as usize + 1
            || offsets[0] != 0
            || offsets[n as usize] != csr.csr_edge_count()
        {
            return Err(bad(format!("{name}_OFFSETS do not span 0..C")));
        }
        for v in 0..n as usize {
            let (lo, hi) = (offsets[v], offsets[v + 1]);
            if lo > hi || hi as usize > entries.len() {
                return Err(bad(format!("{name}_OFFSETS decrease at node ordinal {v}")));
            }
            let mut prev: Option<u32> = None;
            for &j in &entries[lo as usize..hi as usize] {
                if j >= m {
                    return Err(bad(format!("{name}_EDGES names edge ordinal {j} of {m}")));
                }
                if prev.is_some_and(|p| p >= j) {
                    return Err(bad(format!(
                        "{name}_EDGES are not strictly ascending under node {v}"
                    )));
                }
                prev = Some(j);
                if endpoints[2 * j as usize + side] as usize != v {
                    return Err(bad(format!(
                        "{name}_EDGES lists edge {j} under node {v}, not its endpoint"
                    )));
                }
                if !qualifies(j)? {
                    return Err(bad(format!(
                        "{name}_EDGES lists edge {j}, which is not traversable"
                    )));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ehgraph_core::{Edge, Node};
    use std::collections::BTreeMap;

    pub(crate) fn node(id: &str, active: bool) -> Node {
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

    pub(crate) fn edge(id: &str, src: &str, dst: &str, active: bool) -> Edge {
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

    /// A source that reports `n` nodes and `m` edges but panics on any element read:
    /// a build that reads (or allocates for) an element before checking the counts
    /// fails the test.
    struct Huge {
        n: usize,
        m: usize,
    }

    impl CsrSource for Huge {
        fn node_count(&self) -> usize {
            self.n
        }
        fn edge_count(&self) -> usize {
            self.m
        }
        fn node_id(&self, _: usize) -> &str {
            panic!("read a node of an unrepresentable graph")
        }
        fn node_active(&self, _: usize) -> bool {
            panic!("read a node of an unrepresentable graph")
        }
        fn edge_src(&self, _: usize) -> &str {
            panic!("read an edge of an unrepresentable graph")
        }
        fn edge_dst(&self, _: usize) -> &str {
            panic!("read an edge of an unrepresentable graph")
        }
        fn edge_active(&self, _: usize) -> bool {
            panic!("read an edge of an unrepresentable graph")
        }
    }

    /// P1#3: N and M above `u32::MAX` are refused by [`layout_counts`] before the
    /// builder polls `cancelled`, allocates or reads anything (a `Huge` read panics; a
    /// `vec![0; N]` of 2^32 entries would abort), with the layout-1 message.
    #[cfg(target_pointer_width = "64")]
    #[test]
    fn unrepresentable_counts_are_refused_before_allocating() {
        let over = u32::MAX as usize + 1;
        assert_eq!(
            layout_counts(u32::MAX as usize, u32::MAX as usize).unwrap(),
            (u32::MAX, u32::MAX)
        );
        for (n, m) in [(over, 0), (0, over), (over, over), (usize::MAX, 1)] {
            let err = layout_counts(n, m).unwrap_err();
            assert_eq!(
                err.message, "graph too large for graph.csr layout 1",
                "({n}, {m})"
            );
            let src = Huge { n, m };
            let polled = std::cell::Cell::new(false);
            let err = CsrBuild::from_source_unless(&src, &|| {
                polled.set(true);
                false
            })
            .unwrap_err();
            assert_eq!(
                err.code,
                ehgraph_core::ErrorCode::InvalidArgument,
                "({n}, {m})"
            );
            assert_eq!(
                err.message, "graph too large for graph.csr layout 1",
                "({n}, {m})"
            );
            assert!(!polled.get(), "({n}, {m}): checked before the first poll");
            assert!(CsrBuild::from_source(&src).is_err());
        }
    }

    /// The cancellable build equals the plain one, polls `3 + 2 p(n) + 2 p(m)` times,
    /// and gives up at whichever poll first returns `true`, including inside the
    /// per-edge passes (so a hub node's long list is interruptible).
    #[test]
    fn cancellable_build_polls_periodically_and_stops_at_the_first_true() {
        const N: usize = crate::CANCEL_CHECK_EVERY + 17;
        const M: usize = 2 * crate::CANCEL_CHECK_EVERY + 5;
        let ids: Vec<String> = (0..N).map(|i| format!("n{i:06}")).collect();
        let nodes: Vec<Node> = ids.iter().map(|id| node(id, true)).collect();
        // A hub: every edge leaves node 0; one dangling endpoint.
        let mut edges: Vec<Edge> = (0..M)
            .map(|j| edge(&format!("e{j:06}"), &ids[0], &ids[j % N], j % 3 != 0))
            .collect();
        edges[M - 1].dst = "ghost".into();
        let src = SliceSource {
            nodes: &nodes,
            edges: &edges,
        };
        let plain = CsrBuild::from_source(&src).unwrap();
        let p = |k: usize| k.saturating_sub(1) / crate::CANCEL_CHECK_EVERY;
        let total = 3 + 2 * p(N) + 2 * p(M);
        let calls = std::cell::Cell::new(0usize);
        let built = CsrBuild::from_source_unless(&src, &|| {
            calls.set(calls.get() + 1);
            false
        })
        .unwrap()
        .expect("never cancelled");
        assert_eq!(built, plain);
        assert_eq!(built.dangling, vec!["ghost"]);
        assert_eq!(calls.get(), total);
        assert_eq!(total, 3 + 2 + 4);
        for cancel_at in 1..=total {
            let calls = std::cell::Cell::new(0usize);
            let got = CsrBuild::from_source_unless(&src, &|| {
                calls.set(calls.get() + 1);
                calls.get() >= cancel_at
            })
            .unwrap();
            assert!(got.is_none(), "cancel at poll {cancel_at} of {total}");
            assert_eq!(calls.get(), cancel_at, "stops at the first `true`");
        }
    }

    fn identity() -> CsrIdentity<'static> {
        CsrIdentity {
            graph_version: 42,
            snapshot_id: "snap-42-7",
            namespace: "lab",
            nodes_arrow_len: 1000,
            edges_arrow_len: 2000,
            nodes_arrow_digest: [1; 32],
            edges_arrow_digest: [2; 32],
        }
    }

    /// a -> b (e1), a -> c (e2, inactive), b -> c (e3; b inactive), c -> a (e4),
    /// a -> a (e5), a -> x (e6, dangling), y -> c (e7, dangling).
    fn sample() -> (Vec<Node>, Vec<Edge>) {
        let nodes = vec![node("a", true), node("b", false), node("c", true)];
        let edges = vec![
            edge("e1", "a", "b", true),
            edge("e2", "a", "c", false),
            edge("e3", "b", "c", true),
            edge("e4", "c", "a", true),
            edge("e5", "a", "a", true),
            edge("e6", "a", "x", true),
            edge("e7", "y", "c", true),
        ];
        (nodes, edges)
    }

    #[test]
    fn the_builder_follows_the_csr_rule() {
        let (nodes, edges) = sample();
        let src = SliceSource {
            nodes: &nodes,
            edges: &edges,
        };
        let build = CsrBuild::from_source(&src).unwrap();
        // Only e4 (c -> a) and e5 (a -> a) are active between active nodes.
        assert_eq!(build.out_offsets, vec![0, 1, 1, 2]);
        assert_eq!(build.out_edges, vec![4, 3]);
        assert_eq!(build.in_offsets, vec![0, 2, 2, 2]);
        assert_eq!(build.in_edges, vec![3, 4]);
        assert_eq!(build.dangling, vec!["x", "y"]);
        assert_eq!(&build.endpoints[10..14], &[0, CSR_NONE, CSR_NONE, 2]);
    }

    #[test]
    fn the_writer_places_every_field_exactly() {
        let (nodes, edges) = sample();
        let src = SliceSource {
            nodes: &nodes,
            edges: &edges,
        };
        let bytes = write_csr(&CsrBuild::from_source(&src).unwrap(), &identity()).unwrap();
        assert_eq!(&bytes[0..8], b"EHGRCSR\0");
        assert_eq!(&bytes[12..16], &[4, 3, 2, 1]);
        assert_eq!(rd_u32(&bytes, 16), 512);
        assert_eq!(rd_u64(&bytes, 32), 512);
        assert_eq!(rd_u64(&bytes, 56), 3);
        assert_eq!(rd_u64(&bytes, 64), 7);
        assert_eq!(rd_u64(&bytes, 72), 2);
        assert_eq!(&bytes[168..177], b"snap-42-7");
        assert_eq!(&bytes[232..235], b"lab");
        // Section 1 at 704; each following one at the next 64-byte boundary.
        let head = read_head(&Mem(&bytes)).unwrap();
        assert_eq!(head.ranges[0], 704..704 + 56);
        assert_eq!(head.ranges[1].start, 768);
        assert_eq!(head.ranges[5].end, bytes.len() as u64);
        assert_eq!((head.dangling_count, head.dangling_bytes), (2, 2));
        verify_sections(&Mem(&bytes), &head, &mut []).unwrap();
        // Deterministic.
        let again = write_csr(&CsrBuild::from_source(&src).unwrap(), &identity()).unwrap();
        assert_eq!(bytes, again);
    }

    /// R2-P2-1: every inconsistent hand-made `CsrBuild` is an `invalid` error from
    /// `write_csr`, never a panic or an out-of-bounds write.
    #[test]
    fn write_csr_refuses_inconsistent_builds_without_panicking() {
        let (nodes, edges) = sample();
        let src = SliceSource {
            nodes: &nodes,
            edges: &edges,
        };
        let good = CsrBuild::from_source(&src).unwrap();
        good.check().unwrap();
        let long = "z".repeat(1 << 16);
        type Mutate = fn(&mut CsrBuild<'_>);
        let cases: Vec<(&str, Mutate)> = vec![
            // The review's example: no edges but a long endpoints vector.
            ("edge_count 0, endpoints kept", |b| b.edge_count = 0),
            ("endpoints too long", |b| b.endpoints.extend([0; 1000])),
            ("endpoints too short", |b| {
                b.endpoints.pop();
            }),
            ("node_count larger", |b| b.node_count += 5),
            ("node_count 0", |b| b.node_count = 0),
            ("out_offsets short", |b| {
                b.out_offsets.pop();
            }),
            ("in_offsets long", |b| b.in_offsets.push(2)),
            ("out_edges longer than in_edges", |b| b.out_edges.push(0)),
            ("in_edges longer than out_edges", |b| {
                b.in_edges.extend([0; 100])
            }),
            ("edge_count huge", |b| b.edge_count = u32::MAX),
            ("node_count huge", |b| b.node_count = u32::MAX),
        ];
        for (what, mutate) in cases {
            let mut bad = good.clone();
            mutate(&mut bad);
            let out = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                write_csr(&bad, &identity())
            }));
            let err = out
                .unwrap_or_else(|_| panic!("{what}: write_csr panicked"))
                .unwrap_err();
            assert_eq!(
                err.code,
                ehgraph_core::ErrorCode::InvalidArgument,
                "{what}: {}",
                err.message
            );
        }
        // Values are not the writer's business: a shape-consistent build with broken
        // values serializes (the reader's Full validation refuses it).
        let mut odd = good.clone();
        odd.endpoints[0] = 77;
        odd.in_offsets[2] = 0;
        write_csr(&odd, &identity()).unwrap();
        // Dangling ids whose total length does not fit u32: refused (checked sum)
        // before allocating, not wrapped.
        let mut many = good.clone();
        many.dangling = std::iter::repeat_n(long.as_str(), (1 << 16) + 1).collect();
        let err = write_csr(&many, &identity()).unwrap_err();
        assert!(err.message.contains("too large"), "{}", err.message);
    }

    #[test]
    fn snapshot_ids_follow_the_grammar() {
        assert_eq!(snapshot_id_parts("snap-0-1"), Some((0, 1)));
        assert_eq!(snapshot_id_parts("snap-42-7"), Some((42, 7)));
        for bad in [
            "snap-01-1",
            "snap-1-0",
            "snap-1-01",
            "snap--1",
            "snap-1-",
            "snapx-1-1",
            "snap-1-1-1",
            "snap-+1-1",
        ] {
            assert_eq!(snapshot_id_parts(bad), None, "{bad}");
        }
        assert_eq!(snapshot_id_parts("snap-18446744073709551616-1"), None);
    }
}
