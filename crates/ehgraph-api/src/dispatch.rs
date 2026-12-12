use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use ehgraph_backup::{self, NamespaceCheckpoint};
use ehgraph_core::{
    now_ms, EhError, Envelope, ErrorCode, InstanceIdentity, Role, Scope, WriteRequest,
};
use ehgraph_memory::{
    Direction, NeighborQuery, NodeQuery, OpenRequest, PathQuery, SessionGraph, SessionRegistry,
    SubgraphQuery,
};
use ehgraph_store::{DeactivateRequest, Store};
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Clone, Debug)]
pub struct Caller {
    pub principal: String,
    pub read_all: bool,
    pub write_all: bool,
    pub read: BTreeSet<String>,
    pub write: BTreeSet<String>,
}

impl Caller {
    pub fn full(principal: impl Into<String>) -> Self {
        Self {
            principal: principal.into(),
            read_all: true,
            write_all: true,
            read: BTreeSet::new(),
            write: BTreeSet::new(),
        }
    }

    pub fn can_read(&self, namespace: &str) -> bool {
        self.read_all || self.read.contains(namespace)
    }

    pub fn can_write(&self, namespace: &str) -> bool {
        self.write_all || self.write.contains(namespace)
    }
}

#[derive(Clone, Debug)]
pub struct ToolSpec {
    pub name: &'static str,
    pub description: &'static str,
    pub input_schema: Value,
}

/// Query views of each namespace at head, for sessionless reads (C17).
///
/// Building a view is O(namespace), so doing it per call made every sessionless read
/// as slow as a full scan. A view is reused until the head moves; then it is
/// **advanced** by the batches committed since (`Store::changes_since`) into a new
/// immutable view (flat base plus a small copy-on-write delta), instead of being
/// rebuilt (noetl/ehgraph#36). A gap, a change the delta does not patch, or a delta
/// over [`SessionGraph::delta_limit`] rebuilds it (synchronously). Only views up to
/// `per_session_bytes` (base plus delta) are kept, so the cache is bounded like one
/// session per namespace; a larger namespace is still served, just rebuilt per call
/// (open a session for repeated reads of a large graph).
#[derive(Default)]
pub struct HeadViews {
    views: Mutex<HashMap<String, Arc<SessionGraph>>>,
    rebuilds: AtomicU64,
    advances: AtomicU64,
}

impl HeadViews {
    /// Resident bytes of the cached views.
    pub fn bytes(&self) -> u64 {
        self.views
            .lock()
            .map(|views| views.values().map(|v| v.resident_bytes).sum())
            .unwrap_or(0)
    }

    /// Head views built from scratch (O(namespace) each).
    pub fn rebuilds(&self) -> u64 {
        self.rebuilds.load(Ordering::Relaxed)
    }

    /// Head views derived from the cached one by applying later commits.
    pub fn advances(&self) -> u64 {
        self.advances.load(Ordering::Relaxed)
    }

    /// The cached view of `namespace`, if any.
    pub fn cached(&self, namespace: &str) -> Option<Arc<SessionGraph>> {
        self.views.lock().ok()?.get(namespace).cloned()
    }

    /// Offer `view` for the cache. Versions only move forward: a view older than
    /// the cached one changes nothing, whether it fits `max_bytes` or not, so an
    /// older oversized candidate never evicts a newer cached view. A view not
    /// older than the cached one replaces it if it fits, and removes it if it
    /// does not. `true` when this left the namespace with no cached view.
    fn publish(&self, namespace: &str, view: &Arc<SessionGraph>, max_bytes: u64) -> bool {
        let Ok(mut views) = self.views.lock() else {
            return false;
        };
        if views
            .get(namespace)
            .is_some_and(|cached| cached.version > view.version)
        {
            return false;
        }
        if view.resident_bytes <= max_bytes {
            views.insert(namespace.to_string(), view.clone());
            false
        } else {
            views.remove(namespace);
            true
        }
    }
}

pub struct Engine {
    pub store: Arc<Store>,
    pub sessions: Arc<SessionRegistry>,
    pub identity: InstanceIdentity,
    pub backup: Arc<ehgraph_backup::Backup>,
    pub build: String,
    pub global_bytes: u64,
    pub per_session_bytes: u64,
    /// `0` is unlimited.
    pub resident_graph_bytes: u64,
    pub head_views: HeadViews,
    /// Open multi-statement transactions (`graph.tx.*`, Bolt BEGIN, Query API `/tx`).
    pub txs: crate::tx::TxRegistry,
}

impl Engine {
    pub fn call(&self, tool: &str, args: &Value, caller: &Caller, now_ms: i64) -> Envelope {
        match self.dispatch(tool, args, caller, now_ms) {
            Ok(envelope) => envelope,
            Err(err) => Envelope::failure(&self.identity, &err),
        }
    }

    fn dispatch(
        &self,
        tool: &str,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<Envelope, EhError> {
        if args
            .get("graph_session_id")
            .and_then(|v| v.as_str())
            .is_some()
            && matches!(
                tool,
                "graph.upsert" | "graph.deactivate" | "graph.snapshot.create"
            )
        {
            return Err(EhError::new(
                ErrorCode::ReadOnlySession,
                "session graphs are read-only; writes go to the change log without a session id",
            ));
        }
        match tool {
            "graph.upsert" => self.upsert(args, caller),
            "graph.deactivate" => self.deactivate(args, caller),
            "graph.snapshot.create" => self.snapshot_create(args, caller),
            "graph.node" => self.read_node(args, caller, now_ms),
            "graph.edge" => self.read_edge(args, caller, now_ms),
            "graph.query" => self.read_query(args, caller, now_ms),
            "graph.cypher" => self.cypher(args, caller, now_ms),
            "graph.tx.begin" => self.tool_tx_begin(args, caller, now_ms),
            "graph.tx.run" => self.tool_tx_run(args, caller, now_ms),
            "graph.tx.commit" => self.tool_tx_commit(args, caller, now_ms),
            "graph.tx.rollback" => self.tool_tx_rollback(args, caller, now_ms),
            "graph.neighbors" => self.read_neighbors(args, caller, now_ms),
            "graph.subgraph" => self.read_subgraph(args, caller, now_ms),
            "graph.path" => self.read_path(args, caller, now_ms),
            "graph.snapshot.info" => self.snapshot_info(args, caller),
            "graph.session.open" => self.session_open(args, caller, now_ms),
            "graph.session.refresh" => self.session_refresh(args, caller, now_ms),
            "graph.session.close" => self.session_close(args, caller, now_ms),
            "graph.session.info" => self.session_info(args, caller, now_ms),
            "graph.session.list" => self.session_list(args, caller, now_ms),
            "graph.instance.info" => self.instance_info(),
            "graph.backup.status" => self.backup_status(args, caller),
            _ => Err(EhError::invalid(format!("unknown tool {tool}"))),
        }
    }

    fn upsert(&self, args: &Value, caller: &Caller) -> Result<Envelope, EhError> {
        let mut request: WriteRequest = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.upsert: {err}")))?;
        if request.ts_ms == 0 {
            request.ts_ms = now_ms();
        }
        self.require(caller, &request.namespace, true)?;
        let expect = parse_expect(args, "graph.upsert")?;
        let outcome = if expect.is_empty() {
            self.store.upsert(request)?
        } else {
            self.store.transact(
                ehgraph_store::TxRequest {
                    namespace: request.namespace,
                    nodes: request.nodes,
                    edges: request.edges,
                    deactivate: Vec::new(),
                    expect,
                    idempotency_key: request.idempotency_key,
                    source: request.source,
                    execution_id: request.execution_id,
                    ts_ms: request.ts_ms,
                },
                &|_| Ok(()),
            )?
        };
        Ok(self.done(
            outcome.graph_version,
            json!({
                "graph_version": outcome.graph_version,
                "changed": outcome.changed,
                "applied": outcome.applied,
            }),
        ))
    }

    fn deactivate(&self, args: &Value, caller: &Caller) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            #[serde(default)]
            ids: Vec<String>,
            #[serde(default)]
            origin: Option<String>,
            #[serde(default)]
            source: Option<String>,
            #[serde(default)]
            not_seen_since: Option<i64>,
            #[serde(default)]
            idempotency_key: Option<String>,
            execution_id: String,
            #[serde(default)]
            ts_ms: i64,
            #[serde(default)]
            expect: ehgraph_core::Expect,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.deactivate: {err}")))?;
        self.require(caller, &parsed.namespace, true)?;
        let ts_ms = if parsed.ts_ms == 0 {
            now_ms()
        } else {
            parsed.ts_ms
        };
        if !parsed.expect.is_empty() {
            if parsed.ids.is_empty() || parsed.source.is_some() || parsed.not_seen_since.is_some() {
                return Err(EhError::invalid(
                    "graph.deactivate: `expect` needs deactivation by `ids`",
                ));
            }
            let outcome = self.store.transact(
                ehgraph_store::TxRequest {
                    namespace: parsed.namespace,
                    nodes: Vec::new(),
                    edges: Vec::new(),
                    deactivate: parsed.ids,
                    expect: parsed.expect,
                    idempotency_key: parsed.idempotency_key,
                    source: "graph.deactivate".to_string(),
                    execution_id: parsed.execution_id,
                    ts_ms,
                },
                &|_| Ok(()),
            )?;
            return Ok(self.done(
                outcome.graph_version,
                json!({
                    "graph_version": outcome.graph_version,
                    "changed": outcome.changed,
                    "applied": outcome.applied,
                }),
            ));
        }
        let outcome = self.store.deactivate(DeactivateRequest {
            namespace: parsed.namespace,
            ids: parsed.ids,
            origin: parsed.origin,
            source: parsed.source,
            not_seen_since_ms: parsed.not_seen_since,
            idempotency_key: parsed.idempotency_key,
            execution_id: parsed.execution_id,
            ts_ms,
        })?;
        Ok(self.done(
            outcome.graph_version,
            json!({
                "graph_version": outcome.graph_version,
                "changed": outcome.changed,
                "applied": outcome.applied,
            }),
        ))
    }

    fn snapshot_create(&self, args: &Value, caller: &Caller) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            #[serde(default)]
            scope: Option<Scope>,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.snapshot.create: {err}")))?;
        self.require(caller, &parsed.namespace, true)?;
        let info = self
            .store
            .create_snapshot(&parsed.namespace, &parsed.scope.unwrap_or(Scope::Full))?;
        let version = info.graph_version;
        Ok(self.done(version, serde_json::to_value(info)?))
    }

    fn read_node(&self, args: &Value, caller: &Caller, now_ms: i64) -> Result<Envelope, EhError> {
        let located = locate(args)?;
        self.require(caller, &located.namespace, false)?;
        let wanted = located.id.clone().unwrap_or_default();
        if let Some(found) = self.head_lookup(&located, |g| g.nodes.get(&wanted).cloned()) {
            let (version, node) = found?;
            let node =
                node.ok_or_else(|| EhError::not_found(format!("node {wanted} not found")))?;
            return Ok(self.done(version, serde_json::to_value(node)?));
        }
        let (version, node) = self.with_graph(&located, now_ms, |graph| {
            graph
                .node(&located.id.clone().unwrap_or_default())
                .cloned()
                .ok_or_else(|| {
                    EhError::not_found(format!(
                        "node {} not found",
                        located.id.as_deref().unwrap_or("")
                    ))
                })
        })?;
        Ok(self.done(version, serde_json::to_value(node)?))
    }

    fn read_edge(&self, args: &Value, caller: &Caller, now_ms: i64) -> Result<Envelope, EhError> {
        let located = locate(args)?;
        self.require(caller, &located.namespace, false)?;
        let id = located
            .id
            .clone()
            .ok_or_else(|| EhError::invalid("id is required"))?;
        if let Some(found) = self.head_lookup(&located, |g| g.edges.get(&id).cloned()) {
            let (version, edge) = found?;
            let edge = edge.ok_or_else(|| EhError::not_found(format!("edge {id} not found")))?;
            return Ok(self.done(version, serde_json::to_value(edge)?));
        }
        let (version, edge) = self.with_graph(&located, now_ms, |graph| {
            graph
                .edge(&id)
                .cloned()
                .ok_or_else(|| EhError::not_found(format!("edge {id} not found")))
        })?;
        Ok(self.done(version, serde_json::to_value(edge)?))
    }

    fn read_query(&self, args: &Value, caller: &Caller, now_ms: i64) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            #[serde(default)]
            graph_session_id: Option<String>,
            #[serde(default)]
            version: Option<u64>,
            #[serde(rename = "type", default)]
            type_name: Option<String>,
            #[serde(default)]
            origin: Option<String>,
            #[serde(default)]
            props: std::collections::BTreeMap<String, ehgraph_core::PropPredicate>,
            #[serde(default)]
            active: ehgraph_core::ActiveFilter,
            #[serde(default = "default_limit")]
            limit: usize,
            #[serde(default)]
            cursor: Option<String>,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.query: {err}")))?;
        self.require(caller, &parsed.namespace, false)?;
        let located = Located {
            namespace: parsed.namespace,
            graph_session_id: parsed.graph_session_id,
            version: parsed.version,
            id: None,
        };
        let query = NodeQuery {
            type_name: parsed.type_name,
            origin: parsed.origin,
            props: parsed.props,
            active: parsed.active,
            limit: parsed.limit,
            cursor: parsed.cursor,
        };
        let (version, page) = self.with_graph(&located, now_ms, |graph| Ok(graph.query(&query)))?;
        Ok(self.page(
            version,
            json!({"nodes": page.items}),
            page.truncated,
            page.next_cursor,
        ))
    }

    /// openCypher subset (`docs/wiki/Cypher.md`). Reads run on the head view, a
    /// pinned version, or a session. Updating clauses run on a copy-on-write overlay
    /// of the head view; the net change is committed through the same paths as
    /// `graph.upsert` (one version for all upserts) then `graph.deactivate` (one
    /// version for all deletions), so validation, schema checks and the no-op on
    /// identical content apply unchanged.
    fn cypher(&self, args: &Value, caller: &Caller, now_ms: i64) -> Result<Envelope, EhError> {
        let run = self.run_cypher(args, caller, now_ms)?;
        Ok(self.done(
            run.graph_version,
            json!({
                "columns": run.outcome.columns,
                "rows": run.outcome.rows_json(),
                "stats": run.outcome.stats.to_json(),
                "writes": run.writes,
            }),
        ))
    }

    /// `graph.cypher` with typed results, for protocol front ends (Bolt).
    pub fn run_cypher(
        &self,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<CypherRun, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            query: String,
            #[serde(default)]
            params: serde_json::Map<String, Value>,
            #[serde(default)]
            graph_session_id: Option<String>,
            #[serde(default)]
            version: Option<u64>,
            #[serde(default)]
            active: ehgraph_core::ActiveFilter,
            #[serde(default)]
            source: Option<String>,
            #[serde(default)]
            execution_id: Option<String>,
            #[serde(default)]
            idempotency_key: Option<String>,
            #[serde(default)]
            max_rows: Option<usize>,
            #[serde(default)]
            expect: ehgraph_core::Expect,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.cypher: {err}")))?;
        let query = ehgraph_cypher::parse(&parsed.query)?;
        let updating = query.is_updating();
        self.require(caller, &parsed.namespace, updating)?;
        if updating && (parsed.graph_session_id.is_some() || parsed.version.is_some()) {
            return Err(EhError::new(
                ErrorCode::ReadOnlySession,
                "updating Cypher runs against head; drop graph_session_id and version",
            ));
        }
        let params = parsed
            .params
            .iter()
            .map(|(k, v)| (k.clone(), ehgraph_cypher::Val::from_json(v)))
            .collect();
        let write_ts = now_ms;
        let source = parsed.source.unwrap_or_else(|| "cypher".to_string());
        let execution_id = parsed
            .execution_id
            .unwrap_or_else(|| format!("cypher:{write_ts}"));
        let opts = ehgraph_cypher::ExecOptions {
            source: source.clone(),
            execution_id: execution_id.clone(),
            now_ms: write_ts,
            max_hops: default_hops(),
            max_rows: parsed.max_rows.unwrap_or(100_000).clamp(1, 1_000_000),
            visibility: parsed.active,
        };
        let located = Located {
            namespace: parsed.namespace.clone(),
            graph_session_id: parsed.graph_session_id,
            version: parsed.version,
            id: None,
        };
        if !updating {
            if !parsed.expect.is_empty() {
                return Err(EhError::invalid(
                    "graph.cypher: `expect` applies to updating queries only",
                ));
            }
            let (version, outcome) = self.with_graph(&located, now_ms, |graph| {
                ehgraph_cypher::execute(graph, &query, &params, &opts).map_err(EhError::from)
            })?;
            return Ok(CypherRun {
                graph_version: version,
                outcome,
                writes: Vec::new(),
            });
        }
        // Auto-commit write: run against a head snapshot, then commit the net effect
        // atomically (one graph version) on condition that nothing the statement read
        // changed meanwhile. A lost race re-runs the statement on the new head; the
        // caller only ever sees the committed attempt.
        let mut attempt = 0;
        loop {
            attempt += 1;
            let base = self.tx_base(&parsed.namespace)?;
            let mut state = ehgraph_cypher::TxState::default();
            let outcome = ehgraph_cypher::execute_in(&base, &mut state, &query, &params, &opts)
                .map_err(EhError::from)?;
            let commit = crate::tx::Commit {
                namespace: &parsed.namespace,
                base: &base,
                changes: &outcome.changes,
                footprint: &state.footprint,
                expect: &parsed.expect,
                idempotency_key: parsed.idempotency_key.clone(),
                source: &source,
                execution_id: &execution_id,
                ts_ms: write_ts,
            };
            match self.commit_tx(commit) {
                Ok((version, writes)) => {
                    return Ok(CypherRun {
                        graph_version: version,
                        outcome,
                        writes,
                    })
                }
                Err(crate::tx::CommitError::Serialization(_)) if attempt < AUTOCOMMIT_ATTEMPTS => {
                    continue
                }
                Err(err) => return Err(err.into()),
            }
        }
    }

    fn read_neighbors(
        &self,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            node_id: String,
            #[serde(default)]
            graph_session_id: Option<String>,
            #[serde(default)]
            version: Option<u64>,
            #[serde(default)]
            edge_type: Option<String>,
            #[serde(default = "default_direction")]
            direction: String,
            #[serde(default = "default_limit")]
            limit: usize,
            #[serde(default)]
            cursor: Option<String>,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.neighbors: {err}")))?;
        self.require(caller, &parsed.namespace, false)?;
        let direction = parse_direction(&parsed.direction)?;
        let located = Located {
            namespace: parsed.namespace,
            graph_session_id: parsed.graph_session_id,
            version: parsed.version,
            id: None,
        };
        let query = NeighborQuery {
            node_id: parsed.node_id,
            edge_type: parsed.edge_type,
            direction,
            limit: parsed.limit,
            cursor: parsed.cursor,
            active_only: true,
        };
        let (version, page) = self.with_graph(&located, now_ms, |graph| graph.neighbors(&query))?;
        Ok(self.page(
            version,
            json!({"edges": page.items}),
            page.truncated,
            page.next_cursor,
        ))
    }

    fn read_subgraph(
        &self,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            seeds: Vec<String>,
            k: u32,
            #[serde(default)]
            graph_session_id: Option<String>,
            #[serde(default)]
            version: Option<u64>,
            #[serde(default)]
            edge_types: Option<Vec<String>>,
            #[serde(default = "default_max_nodes")]
            max_nodes: usize,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.subgraph: {err}")))?;
        self.require(caller, &parsed.namespace, false)?;
        let located = Located {
            namespace: parsed.namespace,
            graph_session_id: parsed.graph_session_id,
            version: parsed.version,
            id: None,
        };
        let query = SubgraphQuery {
            seeds: parsed.seeds,
            k: parsed.k,
            edge_types: parsed.edge_types,
            max_nodes: parsed.max_nodes,
        };
        let (version, sub) = self.with_graph(&located, now_ms, |graph| graph.subgraph(&query))?;
        let truncated = sub.truncated;
        Ok(self.page(version, serde_json::to_value(sub)?, truncated, None))
    }

    fn read_path(&self, args: &Value, caller: &Caller, now_ms: i64) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            src: String,
            dst: String,
            #[serde(default)]
            graph_session_id: Option<String>,
            #[serde(default)]
            version: Option<u64>,
            #[serde(default)]
            edge_types: Option<Vec<String>>,
            #[serde(default = "default_hops")]
            max_hops: u32,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.path: {err}")))?;
        self.require(caller, &parsed.namespace, false)?;
        let located = Located {
            namespace: parsed.namespace,
            graph_session_id: parsed.graph_session_id,
            version: parsed.version,
            id: None,
        };
        let query = PathQuery {
            src: parsed.src,
            dst: parsed.dst,
            edge_types: parsed.edge_types,
            max_hops: parsed.max_hops,
        };
        let (version, path) = self.with_graph(&located, now_ms, |graph| graph.path(&query))?;
        Ok(self.done(version, serde_json::to_value(path)?))
    }

    fn snapshot_info(&self, args: &Value, caller: &Caller) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            #[serde(default)]
            version: Option<u64>,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.snapshot.info: {err}")))?;
        self.require(caller, &parsed.namespace, false)?;
        let info = self.store.version_info(&parsed.namespace, parsed.version)?;
        let version = info.graph_version;
        Ok(self.done(version, serde_json::to_value(info)?))
    }

    fn session_open(
        &self,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            owner: String,
            #[serde(default)]
            scope: Option<Scope>,
            #[serde(default)]
            version: Option<u64>,
            #[serde(default)]
            idle_timeout_s: Option<u64>,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.session.open: {err}")))?;
        self.require(caller, &parsed.namespace, false)?;
        let scope = parsed.scope.unwrap_or(Scope::Full);
        let namespace = parsed.namespace.clone();
        let version = parsed.version;
        let store = self.store.clone();
        let outcome = self.sessions.open(
            OpenRequest {
                owner: parsed.owner,
                namespace: parsed.namespace,
                scope: scope.clone(),
                requested_version: version,
                idle_timeout: parsed.idle_timeout_s.map(Duration::from_secs),
                now_ms,
            },
            move || load_scope(&store, &namespace, &scope, version),
        )?;
        let version = outcome.snapshot_version;
        Ok(self.done(version, serde_json::to_value(outcome)?))
    }

    fn session_refresh(
        &self,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            graph_session_id: String,
            #[serde(default)]
            to_version: Option<u64>,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.session.refresh: {err}")))?;
        let info = self.sessions.info(&parsed.graph_session_id, now_ms)?;
        self.require(caller, &info.namespace, false)?;
        let store = self.store.clone();
        let namespace = info.namespace.clone();
        let scope: Scope = serde_json::from_str(&info.scope).unwrap_or(Scope::Full);
        let outcome = self
            .sessions
            .refresh(&parsed.graph_session_id, now_ms, move |_current| {
                let version = parsed.to_version;
                load_scope(&store, &namespace, &scope, version)
            })?;
        let version = outcome.snapshot_version;
        Ok(self.done(version, serde_json::to_value(outcome)?))
    }

    fn session_close(
        &self,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<Envelope, EhError> {
        let id = required_session(args)?;
        let info = self.sessions.info(&id, now_ms)?;
        self.require(caller, &info.namespace, false)?;
        let outcome = self.sessions.close(&id, now_ms)?;
        Ok(self.done(info.snapshot_version, serde_json::to_value(outcome)?))
    }

    fn session_info(
        &self,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<Envelope, EhError> {
        let id = required_session(args)?;
        let info = self.sessions.info(&id, now_ms)?;
        self.require(caller, &info.namespace, false)?;
        Ok(self.done(info.snapshot_version, serde_json::to_value(info)?))
    }

    fn session_list(
        &self,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<Envelope, EhError> {
        #[derive(Deserialize, Default)]
        struct Args {
            #[serde(default)]
            namespace: Option<String>,
            #[serde(default)]
            owner: Option<String>,
        }
        let parsed: Args = if args.is_null() {
            Args::default()
        } else {
            serde_json::from_value(args.clone())
                .map_err(|err| EhError::invalid(format!("graph.session.list: {err}")))?
        };
        if let Some(namespace) = &parsed.namespace {
            self.require(caller, namespace, false)?;
        }
        let mut sessions =
            self.sessions
                .list(parsed.namespace.as_deref(), parsed.owner.as_deref(), now_ms)?;
        if !caller.read_all {
            sessions.retain(|session| caller.can_read(&session.namespace));
        }
        Ok(Envelope::success(
            &self.identity,
            None,
            json!({"sessions": sessions}),
        ))
    }

    fn instance_info(&self) -> Result<Envelope, EhError> {
        let namespaces: Vec<_> = self
            .store
            .summaries()?
            .into_iter()
            .map(|summary| {
                json!({
                    "namespace": summary.namespace,
                    "head_version": summary.head_version,
                    "sealed_version": summary.sealed_version,
                    "nodes": summary.nodes,
                    "edges": summary.edges,
                    "graph_bytes": summary.graph_bytes,
                })
            })
            .collect();
        Ok(Envelope::success(
            &self.identity,
            None,
            json!({
                "instance_id": self.identity.instance_id,
                "domain": self.identity.domain,
                "role": self.identity.role.as_str(),
                "build": self.build,
                "features": ["cypher", "transactions", "expect", "serializable_commits"],
                "open_transactions": self.txs.open(),
                "budgets": {
                    "global_bytes": self.global_bytes,
                    "per_session_bytes": self.per_session_bytes,
                    "resident_graph_bytes": self.resident_graph_bytes,
                },
                "namespaces": namespaces,
            }),
        ))
    }

    fn backup_status(&self, args: &Value, caller: &Caller) -> Result<Envelope, EhError> {
        #[derive(Deserialize, Default)]
        struct Args {
            #[serde(default)]
            namespace: Option<String>,
        }
        let parsed: Args = if args.is_null() {
            Args::default()
        } else {
            serde_json::from_value(args.clone())
                .map_err(|err| EhError::invalid(format!("graph.backup.status: {err}")))?
        };
        if let Some(namespace) = &parsed.namespace {
            self.require(caller, namespace, false)?;
        }
        let checkpoint = self.backup.checkpoint()?;
        let now = now_ms();
        let mut rows = Vec::new();
        for summary in self.store.summaries()? {
            if parsed
                .namespace
                .as_ref()
                .is_some_and(|name| name != &summary.namespace)
            {
                continue;
            }
            if !caller.can_read(&summary.namespace) {
                continue;
            }
            let saved: Option<&NamespaceCheckpoint> = checkpoint
                .as_ref()
                .and_then(|item| item.namespaces.get(&summary.namespace));
            let (lag_versions, lag_seconds) = ehgraph_backup::lag(summary.head_version, saved, now);
            rows.push(json!({
                "namespace": summary.namespace,
                "head_version": summary.head_version,
                "backed_up_version": saved.map(|item| item.backed_up_version).unwrap_or(0),
                "lag_versions": lag_versions,
                "lag_seconds": lag_seconds,
                "shipped_at_ms": saved.map(|item| item.shipped_at_ms),
            }));
        }
        Ok(Envelope::success(
            &self.identity,
            None,
            json!({"namespaces": rows}),
        ))
    }

    fn with_graph<T>(
        &self,
        located: &Located,
        now_ms: i64,
        f: impl FnOnce(&SessionGraph) -> Result<T, EhError>,
    ) -> Result<(u64, T), EhError> {
        if let Some(session_id) = &located.graph_session_id {
            let mut slot = None;
            self.sessions.read(session_id, now_ms, |graph| {
                slot = Some(match f(graph) {
                    Ok(value) => Ok((graph.version, value)),
                    Err(err) => Err(err),
                });
            })?;
            return slot
                .unwrap_or_else(|| Err(EhError::unavailable("session read produced no result")));
        }
        let head = self.store.head(&located.namespace)?;
        if located.version.is_none_or(|version| version == head) {
            let view = self.head_view(&located.namespace)?;
            return Ok((view.version, f(&view)?));
        }
        let materialized = self.store.graph_at(&located.namespace, located.version)?;
        let graph = SessionGraph::from_materialized(&materialized)?;
        let version = graph.version;
        Ok((version, f(&graph)?))
    }

    /// The view at head. Reuses the cached view when it is current, advances it by
    /// the commits it missed when it can, and rebuilds otherwise. Every view this
    /// returns is one complete version, and a published view is never changed.
    pub(crate) fn head_view(&self, namespace: &str) -> Result<Arc<SessionGraph>, EhError> {
        if let Some(cached) = self.head_views.cached(namespace) {
            // Head and the batches up to it are read together under the store lock,
            // so the advanced view is exactly that head, whatever commits race us.
            if let Some((_, batches)) = self.store.changes_since(namespace, cached.version)? {
                if batches.is_empty() {
                    return Ok(cached);
                }
                if let Some(view) = cached.advance(&batches, cached.delta_limit()) {
                    self.head_views.advances.fetch_add(1, Ordering::Relaxed);
                    return Ok(self.publish_view(namespace, Arc::new(view)));
                }
            }
        }
        // Keep this namespace's commits from here on, so the view built below can
        // advance; on before the read, so no commit after its version is missed.
        // `publish_view` turns it off again if the view is not cached.
        self.store.track_recent_commits(namespace, true)?;
        // Follow-up: rebuild off the request path and keep serving the overlay.
        let view = Arc::new(SessionGraph::from_materialized(
            &self.store.graph_at(namespace, None)?,
        )?);
        self.head_views.rebuilds.fetch_add(1, Ordering::Relaxed);
        Ok(self.publish_view(namespace, view))
    }

    /// Cache `view` unless a newer one is cached already (versions only move
    /// forward) or it is over `per_session_bytes`. When the namespace is left with
    /// no cached view, the store stops keeping its recent commits (nothing would
    /// advance from them).
    fn publish_view(&self, namespace: &str, view: Arc<SessionGraph>) -> Arc<SessionGraph> {
        if self
            .head_views
            .publish(namespace, &view, self.per_session_bytes)
        {
            // A racing reader may cache a view after this; its next advance then
            // finds no batches and rebuilds, which turns tracking back on.
            let _ = self.store.track_recent_commits(namespace, false);
        }
        view
    }

    /// Point read at head straight from the live graph: no view, no copy.
    fn head_lookup<T>(
        &self,
        located: &Located,
        f: impl FnOnce(&ehgraph_store::MaterializedGraph) -> Option<T>,
    ) -> Option<Result<(u64, Option<T>), EhError>> {
        if located.graph_session_id.is_some() || located.version.is_some() {
            return None;
        }
        Some(
            self.store
                .with_head(&located.namespace, |graph| (graph.version, f(graph))),
        )
    }

    pub(crate) fn require(
        &self,
        caller: &Caller,
        namespace: &str,
        write: bool,
    ) -> Result<(), EhError> {
        let allowed = if write {
            caller.can_write(namespace)
        } else {
            caller.can_read(namespace)
        };
        if allowed {
            Ok(())
        } else {
            Err(EhError::unauthorized(format!(
                "principal {} lacks {} access to namespace {namespace}",
                caller.principal,
                if write { "write" } else { "read" }
            )))
        }
    }

    pub(crate) fn done(&self, version: u64, data: Value) -> Envelope {
        Envelope::success(&self.identity, Some(version), data)
    }

    pub(crate) fn page(
        &self,
        version: u64,
        data: Value,
        truncated: bool,
        cursor: Option<String>,
    ) -> Envelope {
        self.done(version, data).with_page(truncated, cursor)
    }
}

/// How many times an auto-commit Cypher write is run before a serialization
/// conflict is returned to the caller.
const AUTOCOMMIT_ATTEMPTS: u32 = 3;

/// Result of one Cypher statement: the version it read (or wrote), its typed
/// rows, and the write operations it committed.
#[derive(Debug, Clone)]
pub struct CypherRun {
    pub graph_version: u64,
    pub outcome: ehgraph_cypher::Outcome,
    pub writes: Vec<Value>,
}

struct Located {
    namespace: String,
    graph_session_id: Option<String>,
    version: Option<u64>,
    id: Option<String>,
}

fn locate(args: &Value) -> Result<Located, EhError> {
    #[derive(Deserialize)]
    struct Args {
        namespace: String,
        #[serde(default)]
        id: Option<String>,
        #[serde(default)]
        graph_session_id: Option<String>,
        #[serde(default)]
        version: Option<u64>,
    }
    let parsed: Args =
        serde_json::from_value(args.clone()).map_err(|err| EhError::invalid(err.to_string()))?;
    if parsed.id.as_deref().is_none() {
        return Err(EhError::invalid("id is required"));
    }
    Ok(Located {
        namespace: parsed.namespace,
        graph_session_id: parsed.graph_session_id,
        version: parsed.version,
        id: parsed.id,
    })
}

/// The optional `expect` argument of a write tool.
fn parse_expect(args: &Value, tool: &str) -> Result<ehgraph_core::Expect, EhError> {
    match args.get("expect") {
        None | Some(Value::Null) => Ok(Default::default()),
        Some(value) => serde_json::from_value(value.clone())
            .map_err(|err| EhError::invalid(format!("{tool}: expect: {err}"))),
    }
}

fn required_session(args: &Value) -> Result<String, EhError> {
    args.get("graph_session_id")
        .and_then(|value| value.as_str())
        .filter(|id| !id.is_empty())
        .map(str::to_string)
        .ok_or_else(|| EhError::invalid("graph_session_id is required"))
}

fn load_scope(
    store: &Store,
    namespace: &str,
    scope: &Scope,
    version: Option<u64>,
) -> Result<SessionGraph, EhError> {
    let graph = if let Scope::Snapshot { snapshot_id } = scope {
        store.load_snapshot(namespace, snapshot_id)?
    } else {
        store.graph_at(namespace, version)?.apply_scope(scope)?
    };
    SessionGraph::from_materialized(&graph)
}

fn parse_direction(value: &str) -> Result<Direction, EhError> {
    match value {
        "out" => Ok(Direction::Out),
        "in" => Ok(Direction::In),
        "both" => Ok(Direction::Both),
        other => Err(EhError::invalid(format!(
            "direction must be out, in, or both, got {other}"
        ))),
    }
}

fn default_limit() -> usize {
    100
}
fn default_max_nodes() -> usize {
    100
}
pub(crate) fn default_hops() -> u32 {
    16
}
fn default_direction() -> String {
    "out".into()
}

pub fn tool_specs() -> Vec<ToolSpec> {
    let object = |props: &[(&str, &str, bool)]| {
        let mut properties = serde_json::Map::new();
        let mut required = Vec::new();
        for (name, type_name, is_required) in props {
            properties.insert((*name).to_string(), json!({"type": type_name}));
            if *is_required {
                required.push(*name);
            }
        }
        json!({
            "type": "object",
            "properties": properties,
            "required": required,
        })
    };
    vec![
        spec(
            "graph.upsert",
            "Batch upsert nodes and edges.",
            object(&[
                ("namespace", "string", true),
                ("nodes", "array", false),
                ("edges", "array", false),
                ("idempotency_key", "string", false),
                ("source", "string", true),
                ("execution_id", "string", true),
                ("expect", "object", false),
            ]),
        ),
        spec(
            "graph.deactivate",
            "Soft-deactivate elements by id or by source.",
            object(&[
                ("namespace", "string", true),
                ("ids", "array", false),
                ("source", "string", false),
                ("not_seen_since", "integer", false),
                ("execution_id", "string", true),
                ("expect", "object", false),
            ]),
        ),
        spec(
            "graph.snapshot.create",
            "Write an immutable snapshot.",
            object(&[("namespace", "string", true), ("scope", "object", false)]),
        ),
        spec(
            "graph.node",
            "Fetch one node.",
            object(&[
                ("namespace", "string", true),
                ("id", "string", true),
                ("graph_session_id", "string", false),
                ("version", "integer", false),
            ]),
        ),
        spec(
            "graph.edge",
            "Fetch one edge.",
            object(&[
                ("namespace", "string", true),
                ("id", "string", true),
                ("graph_session_id", "string", false),
            ]),
        ),
        spec(
            "graph.query",
            "Filter nodes.",
            object(&[
                ("namespace", "string", true),
                ("type", "string", false),
                ("limit", "integer", false),
                ("graph_session_id", "string", false),
            ]),
        ),
        spec(
            "graph.cypher",
            "Run an openCypher (GQL-aligned) query: MATCH/OPTIONAL MATCH/WHERE/WITH/UNWIND/RETURN, variable-length paths, shortestPath, CREATE/MERGE/SET/REMOVE, DELETE as soft deactivation. Labels are node types; the property `id` is the element id.",
            object(&[
                ("namespace", "string", true),
                ("query", "string", true),
                ("params", "object", false),
                ("active", "string", false),
                ("source", "string", false),
                ("execution_id", "string", false),
                ("idempotency_key", "string", false),
                ("graph_session_id", "string", false),
                ("version", "integer", false),
                ("expect", "object", false),
            ]),
        ),
        spec(
            "graph.tx.begin",
            "Open a multi-statement transaction on a namespace. Statements read the snapshot at begin plus the transaction's own writes; nothing is written until graph.tx.commit. Idle timeout timeout_ms (default 30000).",
            object(&[
                ("namespace", "string", true),
                ("timeout_ms", "integer", false),
                ("source", "string", false),
                ("execution_id", "string", false),
            ]),
        ),
        spec(
            "graph.tx.run",
            "Run one openCypher statement inside a transaction.",
            object(&[
                ("tx_id", "string", true),
                ("query", "string", true),
                ("params", "object", false),
                ("max_rows", "integer", false),
            ]),
        ),
        spec(
            "graph.tx.commit",
            "Commit a transaction atomically as one graph version, only if nothing it read changed since its snapshot (serializable) and every `expect` holds; otherwise VERSION_CONFLICT and nothing is written.",
            object(&[
                ("tx_id", "string", true),
                ("expect", "object", false),
                ("idempotency_key", "string", false),
            ]),
        ),
        spec(
            "graph.tx.rollback",
            "Discard a transaction and everything it wrote.",
            object(&[("tx_id", "string", true)]),
        ),
        spec(
            "graph.neighbors",
            "Edges adjacent to a node.",
            object(&[
                ("namespace", "string", true),
                ("node_id", "string", true),
                ("direction", "string", false),
                ("graph_session_id", "string", false),
            ]),
        ),
        spec(
            "graph.subgraph",
            "Directed k-hop subgraph.",
            object(&[
                ("namespace", "string", true),
                ("seeds", "array", true),
                ("k", "integer", true),
            ]),
        ),
        spec(
            "graph.path",
            "Directed shortest path.",
            object(&[
                ("namespace", "string", true),
                ("src", "string", true),
                ("dst", "string", true),
            ]),
        ),
        spec(
            "graph.snapshot.info",
            "Counts at a version.",
            object(&[("namespace", "string", true), ("version", "integer", false)]),
        ),
        spec(
            "graph.session.open",
            "Load a scope into session memory.",
            object(&[
                ("namespace", "string", true),
                ("owner", "string", true),
                ("scope", "object", false),
            ]),
        ),
        spec(
            "graph.session.refresh",
            "Atomically swap the pinned version.",
            object(&[("graph_session_id", "string", true)]),
        ),
        spec(
            "graph.session.close",
            "End a session.",
            object(&[("graph_session_id", "string", true)]),
        ),
        spec(
            "graph.session.info",
            "Describe one session.",
            object(&[("graph_session_id", "string", true)]),
        ),
        spec(
            "graph.session.list",
            "List sessions.",
            object(&[("namespace", "string", false)]),
        ),
        spec(
            "graph.instance.info",
            "Identity, role, namespaces, budgets.",
            object(&[]),
        ),
        spec(
            "graph.backup.status",
            "Backup lag per namespace.",
            object(&[("namespace", "string", false)]),
        ),
    ]
}

fn spec(name: &'static str, description: &'static str, input_schema: Value) -> ToolSpec {
    ToolSpec {
        name,
        description,
        input_schema,
    }
}

/// Role gate used by the server before it accepts writes. Replicas are refused at startup.
pub fn ensure_primary(role: Role) -> Result<(), EhError> {
    match role {
        Role::Primary => Ok(()),
        Role::Replica | Role::Standby => Err(EhError::new(
            ErrorCode::Unavailable,
            "read replicas and standby are not enabled; Stage 1 needs election and store-side fencing",
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::{Arc, Barrier};

    use ehgraph_core::Node;
    use ehgraph_memory::SessionGraph;
    use ehgraph_store::MaterializedGraph;

    use super::HeadViews;

    /// A view at `version` with `nodes` nodes (more nodes, more bytes).
    fn view(version: u64, nodes: usize) -> Arc<SessionGraph> {
        let nodes = (0..nodes)
            .map(|i| Node {
                id: format!("n{i}"),
                type_name: "T".into(),
                props: BTreeMap::new(),
                origin: None,
                source: "t".into(),
                execution_id: "x".into(),
                first_seen: 1,
                last_seen: 1,
                active: true,
                version_created: 1,
                version_updated: 1,
            })
            .collect();
        Arc::new(
            SessionGraph::from_materialized(&MaterializedGraph::from_elements(
                version,
                nodes,
                vec![],
            ))
            .unwrap(),
        )
    }

    fn cached_version(views: &HeadViews) -> Option<u64> {
        views.cached("lab").map(|v| v.version)
    }

    #[test]
    fn an_older_oversized_view_never_evicts_a_newer_cached_one() {
        let small = view(5, 1);
        let big_old = view(4, 200);
        let max = small.resident_bytes;
        assert!(big_old.resident_bytes > max);
        let views = HeadViews::default();
        assert!(!views.publish("lab", &small, max));
        assert!(!views.publish("lab", &big_old, max), "older: no change");
        assert_eq!(cached_version(&views), Some(5));
        // An older view that fits does not replace the newer one either.
        assert!(!views.publish("lab", &view(3, 1), max));
        assert_eq!(cached_version(&views), Some(5));
        // A newer (or same-version) oversized view does remove it.
        assert!(views.publish("lab", &view(6, 200), max));
        assert_eq!(cached_version(&views), None);
        assert!(!views.publish("lab", &view(7, 1), max));
        assert!(views.publish("lab", &view(7, 200), max));
        assert_eq!(cached_version(&views), None);
    }

    /// Two readers publish at once: a newer view that fits and an older one that
    /// does not. Whatever the interleaving, the newer view stays cached.
    #[test]
    fn concurrent_publication_keeps_the_newest_view() {
        let newer = view(10, 1);
        let older_big = view(9, 200);
        let max = newer.resident_bytes;
        for round in 0..200 {
            let views = Arc::new(HeadViews::default());
            if round % 3 == 0 {
                // A stale view already cached: both candidates race to replace it.
                views.publish("lab", &view(1, 1), max);
            }
            let barrier = Arc::new(Barrier::new(2));
            let handles: Vec<_> = [newer.clone(), older_big.clone()]
                .into_iter()
                .enumerate()
                .map(|(i, candidate)| {
                    let (views, barrier) = (views.clone(), barrier.clone());
                    std::thread::spawn(move || {
                        barrier.wait();
                        if (round + i) % 2 == 0 {
                            std::thread::yield_now();
                        }
                        views.publish("lab", &candidate, max)
                    })
                })
                .collect();
            let uncached: Vec<bool> = handles.into_iter().map(|h| h.join().unwrap()).collect();
            assert_eq!(cached_version(&views), Some(10), "round {round}");
            assert!(!uncached[0], "round {round}: the fitting view is cached");
        }
    }
}
