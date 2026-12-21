//! Session-scoped graphs resident in the ehgraph process.
//!
//! A session pins one Arrow + CSR copy until explicit close, idle expiry, or the
//! maximum lifetime. Copies are not shared across sessions. Writes never land here.
//!
//! A [`SessionGraph`] can also sit on a read-only snapshot's files in place
//! ([`SessionGraph::from_snapshot_files`]): a zero-copy base read through borrowed
//! handles ([`NodeRef`], [`EdgeRef`]). This crate never maps anything itself; the
//! bytes come from `ehgraph_store::SnapshotFiles`.

mod graph;
mod handle;
mod registry;

pub use graph::{
    Direction, NeighborQuery, NodeQuery, Page, PathQuery, PathResult, SessionGraph, Subgraph,
    SubgraphQuery,
};
pub use handle::{EdgeRef, NodeRef};
pub use registry::{
    CloseOutcome, EventKind, Limits, OpenOutcome, OpenRequest, RefreshOutcome, SessionEvent,
    SessionInfo, SessionRegistry, SessionState,
};
