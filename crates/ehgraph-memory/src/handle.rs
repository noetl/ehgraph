//! Borrowed handles to the elements of a [`crate::SessionGraph`] (piece 3, 6.1).
//!
//! A handle is either an owned element (a writable view's base, a delta image, a
//! transaction overlay) or a row of a read-only snapshot's Arrow file, read in place.
//! Reading a viewed row never copies the graph: strings are borrowed from the file
//! bytes, bounds-checked and UTF-8-checked per value, and one property is decoded by a
//! targeted streaming visitor that skips every other key (`IgnoredAny`), never by
//! parsing all properties into a map. Bad bytes are a returned
//! `snapshot <id> is damaged: ...` error ([`ehgraph_core::ErrorCode::Unavailable`]),
//! never a panic. On an owned element every accessor is infallible in practice.
//!
//! A handle is `Copy`; it borrows the view it came from, so it cannot outlive it.

use std::collections::BTreeMap;

use ehgraph_core::{Edge, EhError, Node, PropValue};
use ehgraph_store::arrow_view::ArrowView;

/// A node of a view: owned, or row `ord` of a snapshot's `nodes.arrow`.
#[derive(Clone, Copy)]
pub struct NodeRef<'a>(NodeInner<'a>);

#[derive(Clone, Copy)]
enum NodeInner<'a> {
    Owned(&'a Node),
    Viewed { view: &'a ArrowView, ord: u32 },
}

/// An edge of a view: owned, or row `ord` of a snapshot's `edges.arrow`.
#[derive(Clone, Copy)]
pub struct EdgeRef<'a>(EdgeInner<'a>);

#[derive(Clone, Copy)]
enum EdgeInner<'a> {
    Owned(&'a Edge),
    Viewed { view: &'a ArrowView, ord: u32 },
}

impl<'a> From<&'a Node> for NodeRef<'a> {
    fn from(node: &'a Node) -> Self {
        Self::owned(node)
    }
}

impl<'a> From<&'a Edge> for EdgeRef<'a> {
    fn from(edge: &'a Edge) -> Self {
        Self::owned(edge)
    }
}

impl<'a> NodeRef<'a> {
    /// A handle to an owned node (an overlay or delta image).
    pub fn owned(node: &'a Node) -> Self {
        Self(NodeInner::Owned(node))
    }

    pub(crate) fn viewed(view: &'a ArrowView, ord: u32) -> Self {
        Self(NodeInner::Viewed { view, ord })
    }

    /// The owned node behind this handle, if it is one (never for a viewed row).
    pub fn as_owned(&self) -> Option<&'a Node> {
        match self.0 {
            NodeInner::Owned(node) => Some(node),
            NodeInner::Viewed { .. } => None,
        }
    }

    /// Whether this handle reads a snapshot row in place.
    pub fn is_viewed(&self) -> bool {
        matches!(self.0, NodeInner::Viewed { .. })
    }

    pub fn id(&self) -> Result<&'a str, EhError> {
        match self.0 {
            NodeInner::Owned(n) => Ok(&n.id),
            NodeInner::Viewed { view, ord } => view.id(ord),
        }
    }

    /// The node type (its one label).
    pub fn type_name(&self) -> Result<&'a str, EhError> {
        match self.0 {
            NodeInner::Owned(n) => Ok(&n.type_name),
            NodeInner::Viewed { view, ord } => view.type_name(ord),
        }
    }

    pub fn active(&self) -> Result<bool, EhError> {
        match self.0 {
            NodeInner::Owned(n) => Ok(n.active),
            NodeInner::Viewed { view, ord } => view.active(ord),
        }
    }

    pub fn first_seen(&self) -> Result<i64, EhError> {
        match self.0 {
            NodeInner::Owned(n) => Ok(n.first_seen),
            NodeInner::Viewed { view, ord } => view.first_seen(ord),
        }
    }

    pub fn last_seen(&self) -> Result<i64, EhError> {
        match self.0 {
            NodeInner::Owned(n) => Ok(n.last_seen),
            NodeInner::Viewed { view, ord } => view.last_seen(ord),
        }
    }

    pub fn origin(&self) -> Result<Option<&'a str>, EhError> {
        match self.0 {
            NodeInner::Owned(n) => Ok(n.origin.as_deref()),
            NodeInner::Viewed { view, ord } => view.origin(ord),
        }
    }

    pub fn source(&self) -> Result<&'a str, EhError> {
        match self.0 {
            NodeInner::Owned(n) => Ok(&n.source),
            NodeInner::Viewed { view, ord } => view.source(ord),
        }
    }

    pub fn execution_id(&self) -> Result<&'a str, EhError> {
        match self.0 {
            NodeInner::Owned(n) => Ok(&n.execution_id),
            NodeInner::Viewed { view, ord } => view.execution_id(ord),
        }
    }

    pub fn version_created(&self) -> Result<u64, EhError> {
        match self.0 {
            NodeInner::Owned(n) => Ok(n.version_created),
            NodeInner::Viewed { view, ord } => view.version_created(ord),
        }
    }

    pub fn version_updated(&self) -> Result<u64, EhError> {
        match self.0 {
            NodeInner::Owned(n) => Ok(n.version_updated),
            NodeInner::Viewed { view, ord } => view.version_updated(ord),
        }
    }

    /// One property; on a viewed row only `key` is decoded (the other keys are
    /// skipped unparsed).
    pub fn prop(&self, key: &str) -> Result<Option<PropValue>, EhError> {
        match self.0 {
            NodeInner::Owned(n) => Ok(n.props.get(key).cloned()),
            NodeInner::Viewed { view, ord } => view.prop(ord, key),
        }
    }

    /// `f` of one property, borrowed on an owned node (no copy), decoded alone on a
    /// viewed row (as [`NodeRef::prop`]).
    pub fn with_prop<R>(
        &self,
        key: &str,
        f: impl FnOnce(Option<&PropValue>) -> R,
    ) -> Result<R, EhError> {
        match self.0 {
            NodeInner::Owned(n) => Ok(f(n.props.get(key))),
            NodeInner::Viewed { view, ord } => Ok(f(view.prop(ord, key)?.as_ref())),
        }
    }

    /// All properties, as owned values.
    pub fn props(&self) -> Result<BTreeMap<String, PropValue>, EhError> {
        match self.0 {
            NodeInner::Owned(n) => Ok(n.props.clone()),
            NodeInner::Viewed { view, ord } => view.props(ord),
        }
    }

    /// `f` of all properties: borrowed on an owned node, decoded once on a viewed row.
    pub fn with_props<R>(
        &self,
        f: impl FnOnce(&BTreeMap<String, PropValue>) -> R,
    ) -> Result<R, EhError> {
        match self.0 {
            NodeInner::Owned(n) => Ok(f(&n.props)),
            NodeInner::Viewed { view, ord } => Ok(f(&view.props(ord)?)),
        }
    }

    /// Whether the properties equal `other` (no copy on an owned node).
    pub fn props_eq(&self, other: &BTreeMap<String, PropValue>) -> Result<bool, EhError> {
        self.with_props(|props| props == other)
    }

    /// An owned copy of the node.
    pub fn to_node(&self) -> Result<Node, EhError> {
        match self.0 {
            NodeInner::Owned(n) => Ok(n.clone()),
            NodeInner::Viewed { view, ord } => view.node(ord),
        }
    }
}

impl<'a> EdgeRef<'a> {
    /// A handle to an owned edge (an overlay or delta image).
    pub fn owned(edge: &'a Edge) -> Self {
        Self(EdgeInner::Owned(edge))
    }

    pub(crate) fn viewed(view: &'a ArrowView, ord: u32) -> Self {
        Self(EdgeInner::Viewed { view, ord })
    }

    /// The owned edge behind this handle, if it is one (never for a viewed row).
    pub fn as_owned(&self) -> Option<&'a Edge> {
        match self.0 {
            EdgeInner::Owned(edge) => Some(edge),
            EdgeInner::Viewed { .. } => None,
        }
    }

    /// Whether this handle reads a snapshot row in place.
    pub fn is_viewed(&self) -> bool {
        matches!(self.0, EdgeInner::Viewed { .. })
    }

    pub fn id(&self) -> Result<&'a str, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(&e.id),
            EdgeInner::Viewed { view, ord } => view.id(ord),
        }
    }

    pub fn src(&self) -> Result<&'a str, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(&e.src),
            EdgeInner::Viewed { view, ord } => view.src(ord),
        }
    }

    pub fn dst(&self) -> Result<&'a str, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(&e.dst),
            EdgeInner::Viewed { view, ord } => view.dst(ord),
        }
    }

    /// The edge (relationship) type.
    pub fn type_name(&self) -> Result<&'a str, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(&e.type_name),
            EdgeInner::Viewed { view, ord } => view.type_name(ord),
        }
    }

    pub fn active(&self) -> Result<bool, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(e.active),
            EdgeInner::Viewed { view, ord } => view.active(ord),
        }
    }

    pub fn first_seen(&self) -> Result<i64, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(e.first_seen),
            EdgeInner::Viewed { view, ord } => view.first_seen(ord),
        }
    }

    pub fn last_seen(&self) -> Result<i64, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(e.last_seen),
            EdgeInner::Viewed { view, ord } => view.last_seen(ord),
        }
    }

    pub fn origin(&self) -> Result<Option<&'a str>, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(e.origin.as_deref()),
            EdgeInner::Viewed { view, ord } => view.origin(ord),
        }
    }

    pub fn source(&self) -> Result<&'a str, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(&e.source),
            EdgeInner::Viewed { view, ord } => view.source(ord),
        }
    }

    pub fn execution_id(&self) -> Result<&'a str, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(&e.execution_id),
            EdgeInner::Viewed { view, ord } => view.execution_id(ord),
        }
    }

    pub fn version_created(&self) -> Result<u64, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(e.version_created),
            EdgeInner::Viewed { view, ord } => view.version_created(ord),
        }
    }

    pub fn version_updated(&self) -> Result<u64, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(e.version_updated),
            EdgeInner::Viewed { view, ord } => view.version_updated(ord),
        }
    }

    /// One property; on a viewed row only `key` is decoded.
    pub fn prop(&self, key: &str) -> Result<Option<PropValue>, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(e.props.get(key).cloned()),
            EdgeInner::Viewed { view, ord } => view.prop(ord, key),
        }
    }

    /// `f` of one property (see [`NodeRef::with_prop`]).
    pub fn with_prop<R>(
        &self,
        key: &str,
        f: impl FnOnce(Option<&PropValue>) -> R,
    ) -> Result<R, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(f(e.props.get(key))),
            EdgeInner::Viewed { view, ord } => Ok(f(view.prop(ord, key)?.as_ref())),
        }
    }

    /// All properties, as owned values.
    pub fn props(&self) -> Result<BTreeMap<String, PropValue>, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(e.props.clone()),
            EdgeInner::Viewed { view, ord } => view.props(ord),
        }
    }

    /// `f` of all properties (see [`NodeRef::with_props`]).
    pub fn with_props<R>(
        &self,
        f: impl FnOnce(&BTreeMap<String, PropValue>) -> R,
    ) -> Result<R, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(f(&e.props)),
            EdgeInner::Viewed { view, ord } => Ok(f(&view.props(ord)?)),
        }
    }

    /// Whether the properties equal `other` (no copy on an owned edge).
    pub fn props_eq(&self, other: &BTreeMap<String, PropValue>) -> Result<bool, EhError> {
        self.with_props(|props| props == other)
    }

    /// An owned copy of the edge.
    pub fn to_edge(&self) -> Result<Edge, EhError> {
        match self.0 {
            EdgeInner::Owned(e) => Ok(e.clone()),
            EdgeInner::Viewed { view, ord } => view.edge(ord),
        }
    }
}

impl std::fmt::Debug for NodeRef<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            NodeInner::Owned(n) => f.debug_tuple("NodeRef::Owned").field(&n.id).finish(),
            NodeInner::Viewed { ord, .. } => f
                .debug_struct("NodeRef::Viewed")
                .field("ord", &ord)
                .field("id", &self.id().ok())
                .finish(),
        }
    }
}

impl std::fmt::Debug for EdgeRef<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            EdgeInner::Owned(e) => f.debug_tuple("EdgeRef::Owned").field(&e.id).finish(),
            EdgeInner::Viewed { ord, .. } => f
                .debug_struct("EdgeRef::Viewed")
                .field("ord", &ord)
                .field("id", &self.id().ok())
                .finish(),
        }
    }
}

/// What the merged (base + delta) iteration needs of a handle.
pub(crate) trait Element<'a>: Copy {
    type Owned: 'a;
    fn element_id(&self) -> Result<&'a str, EhError>;
    fn of_owned(owned: &'a Self::Owned) -> Self;
}

impl<'a> Element<'a> for NodeRef<'a> {
    type Owned = Node;

    fn element_id(&self) -> Result<&'a str, EhError> {
        self.id()
    }

    fn of_owned(owned: &'a Node) -> Self {
        Self::owned(owned)
    }
}

impl<'a> Element<'a> for EdgeRef<'a> {
    type Owned = Edge;

    fn element_id(&self) -> Result<&'a str, EhError> {
        self.id()
    }

    fn of_owned(owned: &'a Edge) -> Self {
        Self::owned(owned)
    }
}
