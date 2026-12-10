"""ehgraph (this repository).

Two adapters share one server:

* ``ehgraph``      the native HTTP tool contract: graph.upsert, graph.node, graph.path,
                   and graph.cypher for 1-hop and k-hop, so the server returns only
                   ids (1-hop) or one count (k-hop), like every other adapter.
                   graph.neighbors / graph.subgraph return whole edge and node objects
                   and have no ids-only or count-only mode; they stay available with
                   cfg {"hop1_via": "tool"} / {"khop_via": "tool"} (or GDBE_EHGRAPH_HOP_VIA=tool)
                   for comparison.
* ``ehgraph-bolt`` the same Cypher text as the other Cypher databases, sent over
                   ehgraph's Bolt 5 listener with the Neo4j driver. Bulk load still
                   uses graph.upsert batches (ehgraph's normal bulk path).

Id scheme: element id ``p<id>``, node type ``Person``, edge type ``KNOWS``.
Default edge ids (``edge:<src>:KNOWS:<dst>:<origin>``). Namespace ``bench``.
"""
from __future__ import annotations

import itertools
import os

import requests

from .base import Adapter, NotSupported, QueryTimeout
from .cypher_bolt import STD_QUERIES, CypherBolt

NS = "bench"
_seq = itertools.count()


class EhgraphHttp:
    """Small client for POST /v1/tools/{tool}."""

    def __init__(self, host, port, timeout):
        self.base = f"http://{host}:{port}"
        self.s = requests.Session()
        self.timeout = timeout

    def tool(self, name, args, timeout=None):
        try:
            r = self.s.post(f"{self.base}/v1/tools/{name}", json=args, timeout=timeout or self.timeout)
        except requests.exceptions.ReadTimeout as e:
            # The abandoned request keeps running on the server; start a new connection.
            self.s.close()
            self.s = requests.Session()
            raise QueryTimeout(str(e)) from e
        try:
            body = r.json()
        except ValueError:
            raise RuntimeError(f"{name}: HTTP {r.status_code}: {r.text[:300]}")
        if not body.get("ok"):
            err = body.get("error", {})
            raise RuntimeError(f"{name}: {err.get('code')}: {err.get('message', '')[:300]}")
        return body

    def upsert(self, nodes, edges, tag):
        return self.tool(
            "graph.upsert",
            {"namespace": NS, "source": "gdbe", "execution_id": f"{tag}-{next(_seq)}", "nodes": nodes, "edges": edges},
            timeout=600,
        )


def _node(r):
    return {"id": f"p{r[0]}", "type": "Person", "props": {"name": r[1], "age": r[2], "city": r[3]}}


def _edge(s, d, since):
    return {"src": f"p{s}", "dst": f"p{d}", "type": "KNOWS", "props": {"since": since}}


class EhgraphUpsertLoad:
    """Mixin: bulk load and counts through the tool contract."""

    def load_nodes(self, rows):
        self.http.upsert([_node(r) for r in rows], [], "load-n")

    def load_edges(self, rows):
        self.http.upsert([], [_edge(*r) for r in rows], "load-e")

    def counts(self):
        d = self.http.tool("graph.snapshot.info", {"namespace": NS})["data"]
        # Tolerate either flat or nested count fields.
        flat = {}
        for k, v in d.items():
            if isinstance(v, dict):
                for k2, v2 in v.items():
                    flat[f"{k}.{k2}"] = v2
            flat[k] = v
        n = next((flat[k] for k in ("active_nodes", "nodes_active", "nodes", "node_count", "counts.nodes") if k in flat and isinstance(flat[k], int)), None)
        e = next((flat[k] for k in ("active_edges", "edges_active", "edges", "edge_count", "counts.edges") if k in flat and isinstance(flat[k], int)), None)
        if n is None or e is None:
            raise RuntimeError(f"unexpected graph.snapshot.info shape: {d}")
        return n, e

    def _version(self):
        try:
            h = self.http.s.get(self.http.base + "/healthz", timeout=5).json()
            info = self.http.tool("graph.instance.info", {})["data"]
            v = info.get("version") or info.get("server_version") or ""
            return f"ehgraph {v}".strip() + f" ({h.get('instance_id')})"
        except Exception as e:
            return f"ehgraph (version unknown: {e})"


class EhgraphAdapter(EhgraphUpsertLoad, Adapter):
    name = "ehgraph"
    protocol = "HTTP JSON tools (POST /v1/tools/{tool})"
    id_scheme = "element id 'p<id>', node type Person, edge type KNOWS, namespace bench"
    queries = {
        "load_nodes": "graph.upsert {nodes: [1000 x Person]}",
        "load_edges": "graph.upsert {edges: [2000 x KNOWS]}",
        "write": "graph.upsert {nodes: [new Person], edges: [new -> existing]} (one commit)",
        "point": "graph.node {id}",
        "hop1": "graph.cypher " + STD_QUERIES["hop1"],
        "khop": "graph.cypher " + STD_QUERIES["khop"] + "  (max_rows 1000000)",
        "sp": "graph.path {src, dst, edge_types: [KNOWS], max_hops: 6}",
    }

    # ehgraph has no server-side query timeout: the client stops waiting, the server
    # finishes the abandoned request.
    timeout_enforcement = "client"

    def __init__(self, cfg):
        super().__init__(cfg)
        via = os.environ.get("GDBE_EHGRAPH_HOP_VIA")  # "tool" or "cypher": A/B comparison only
        self.hop1_via = via or self.cfg.get("hop1_via", "cypher")
        self.khop_via = via or self.cfg.get("khop_via", "cypher")
        if self.hop1_via == "tool":
            self.queries = dict(self.queries, hop1="graph.neighbors {node_id, direction: out, edge_type: KNOWS, limit: 1000} (+cursor pages)")
        if self.khop_via == "tool":
            self.queries = dict(self.queries, khop="graph.subgraph {seeds: [id], k, edge_types: [KNOWS], max_nodes: 10^9} (client counts nodes)")

    def connect(self):
        self.http = EhgraphHttp(self.host, self.cfg["http_port"], self.timeout_s)

    def cypher(self, query, params, timeout=None, max_rows=None):
        args = {"namespace": NS, "query": query, "params": params}
        if max_rows:
            args["max_rows"] = max_rows
        return self.http.tool("graph.cypher", args, timeout=timeout)["data"]["rows"]

    def ping(self):
        try:
            return self.http.s.get(self.http.base + "/healthz", timeout=3).json().get("state") == "serving"
        except Exception:
            return False

    def version(self):
        return self._version()

    def write_one(self, op):
        self.http.upsert([_node((op["id"], op["name"], op["age"], op["city"]))], [_edge(op["id"], op["dst"], op["since"])], "w")

    def point_read(self, i):
        try:
            d = self.http.tool("graph.node", {"namespace": NS, "id": f"p{i}"})["data"]
        except RuntimeError as e:
            if "NOT_FOUND" in str(e):
                return None
            raise
        p = d["props"]
        return {"name": p.get("name"), "age": p.get("age"), "city": p.get("city")}

    def one_hop(self, i):
        if self.hop1_via == "cypher":
            return [int(r[0][1:]) for r in self.cypher(STD_QUERIES["hop1"], {"id": f"p{i}"})]
        out = []
        args = {"namespace": NS, "node_id": f"p{i}", "direction": "out", "edge_type": "KNOWS", "limit": 1000}
        while True:
            body = self.http.tool("graph.neighbors", args)
            out.extend(int(e["dst"][1:]) for e in body["data"]["edges"])
            if body.get("truncated") and body.get("next_cursor"):
                args = dict(args, cursor=body["next_cursor"])
            else:
                return out

    def khop_count(self, i, k):
        if self.khop_via == "cypher":
            rows = self.cypher(STD_QUERIES["khop"] % {"k": k}, {"id": f"p{i}"}, timeout=self.timeout_s, max_rows=1_000_000)
            return int(rows[0][0])
        body = self.http.tool(
            "graph.subgraph",
            {"namespace": NS, "seeds": [f"p{i}"], "k": k, "edge_types": ["KNOWS"], "max_nodes": 1_000_000_000},
            timeout=self.timeout_s,
        )
        if body.get("truncated") or body["data"].get("truncated"):
            raise RuntimeError("graph.subgraph truncated")
        seed = f"p{i}"
        return sum(1 for n in body["data"]["nodes"] if n["id"] != seed)

    def shortest_path(self, a, b, d):
        body = self.http.tool(
            "graph.path",
            {"namespace": NS, "src": f"p{a}", "dst": f"p{b}", "edge_types": ["KNOWS"], "max_hops": d},
            timeout=self.timeout_s,
        )["data"]
        if not body.get("found"):
            return None
        return len(body["edges"])

    def pagerank(self, params):
        raise NotSupported("ehgraph has no built-in PageRank")

    def notes(self):
        n = [f"1-hop via {'graph.cypher (ids only)' if self.hop1_via == 'cypher' else 'graph.neighbors (full edge objects, 1000 per page)'}",
             f"k-hop via {'graph.cypher (one count)' if self.khop_via == 'cypher' else 'graph.subgraph (full node and edge objects; the client counts)'}",
             "no server-side query timeout: a timed-out request keeps running on the server"]
        return n


EH_BOLT_QUERIES = dict(STD_QUERIES)
EH_BOLT_QUERIES["load_nodes"] = "graph.upsert {nodes: [1000 x Person]} (HTTP)"
EH_BOLT_QUERIES["load_edges"] = "graph.upsert {edges: [2000 x KNOWS]} (HTTP)"


class EhgraphBoltAdapter(EhgraphUpsertLoad, CypherBolt):
    name = "ehgraph-bolt"
    protocol = "Cypher over Bolt 5 (neo4j Python driver); bulk load via graph.upsert"
    id_scheme = EhgraphAdapter.id_scheme
    queries = EH_BOLT_QUERIES
    database = NS

    def pid(self, i):
        return f"p{i}"

    def unpid(self, v):
        return int(str(v)[1:])

    def connect(self):
        self.http = EhgraphHttp(self.host, self.cfg["http_port"], self.timeout_s)
        CypherBolt.connect(self)

    def ping(self):
        # The namespace does not exist before the first upsert, so a Cypher probe would
        # fail; check the HTTP health and that the Bolt listener completes a handshake.
        try:
            if self.http.s.get(self.http.base + "/healthz", timeout=3).json().get("state") != "serving":
                return False
            self.driver.verify_connectivity()
            return True
        except Exception:
            return False

    def version(self):
        return self._version() + " / bolt agent: " + CypherBolt.version(self)

    def pagerank(self, params):
        raise NotSupported("ehgraph has no built-in PageRank")

    # Per ehgraph's docs the Bolt listener honours tx_timeout; not verified here.
    timeout_enforcement = "server (Bolt tx_timeout, per ehgraph docs; not verified by this harness)"

    def notes(self):
        return ["Cypher text is identical to Neo4j's; ids are the strings 'p<id>'"]
