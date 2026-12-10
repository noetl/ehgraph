"""JanusGraph 1.x (BerkeleyDB JE backend) via Gremlin Server, script requests with
bindings (gremlinpython driver, GraphBinary)."""
from __future__ import annotations

from gremlin_python.driver import client as gclient
from gremlin_python.driver import serializer

from .base import Adapter, QueryTimeout

import logging

logging.getLogger("gremlinpython").setLevel(logging.CRITICAL)  # errors are recorded, not printed

SCHEMA = """
mgmt = graph.openManagement()
if (mgmt.getVertexLabel('Person') == null) {
  person = mgmt.makeVertexLabel('Person').make()
  mgmt.makeEdgeLabel('KNOWS').multiplicity(org.janusgraph.core.Multiplicity.MULTI).make()
  pid = mgmt.makePropertyKey('pid').dataType(Long.class).cardinality(org.janusgraph.core.Cardinality.SINGLE).make()
  mgmt.makePropertyKey('name').dataType(String.class).cardinality(org.janusgraph.core.Cardinality.SINGLE).make()
  mgmt.makePropertyKey('age').dataType(Integer.class).cardinality(org.janusgraph.core.Cardinality.SINGLE).make()
  mgmt.makePropertyKey('city').dataType(String.class).cardinality(org.janusgraph.core.Cardinality.SINGLE).make()
  mgmt.makePropertyKey('since').dataType(Integer.class).cardinality(org.janusgraph.core.Cardinality.SINGLE).make()
  mgmt.buildIndex('byPid', Vertex.class).addKey(pid).indexOnly(person).unique().buildCompositeIndex()
}
mgmt.commit()
'ok'
"""

LOAD_NODES = """
rows.each { r -> graph.addVertex(T.label, 'Person', 'pid', (long) r[0], 'name', r[1], 'age', (int) r[2], 'city', r[3]) }
graph.tx().commit()
rows.size()
"""

LOAD_EDGES = """
rows.each { r ->
  a = g.V().has('Person', 'pid', (long) r[0]).next()
  b = g.V().has('Person', 'pid', (long) r[1]).next()
  a.addEdge('KNOWS', b, 'since', (int) r[2])
}
graph.tx().commit()
rows.size()
"""

WRITE = """
b = g.V().has('Person', 'pid', (long) dst).next()
a = graph.addVertex(T.label, 'Person', 'pid', (long) vid, 'name', name, 'age', (int) age, 'city', city)
a.addEdge('KNOWS', b, 'since', (int) since)
graph.tx().commit()
1
"""

POINT = "g.V().has('Person', 'pid', (long) vid).project('name', 'age', 'city').by('name').by('age').by('city')"
HOP1 = "g.V().has('Person', 'pid', (long) vid).out('KNOWS').values('pid')"
# dedup() inside repeat() keeps one seen-set across iterations. barrier() makes the
# repeat advance level by level (breadth first), so every vertex is first seen at its
# shortest depth and its children within k hops are expanded; without it, a
# depth-first traversal could drop a vertex reached at depth 3 before it is reached
# again at depth 2 and undercount.
KHOP = ("g.V().has('Person', 'pid', (long) vid).as('s').repeat(out('KNOWS').dedup().barrier()).emit().times(k)"
        ".where(neq('s')).dedup().count()")
# barrier() makes the repeat advance level by level (breadth first), so the first
# path that reaches b is a shortest one.
SP = ("g.V().has('Person', 'pid', (long) a).repeat(out('KNOWS').dedup().barrier()).emit(has('pid', (long) b)).times(d)"
      ".has('pid', (long) b).limit(1).path().count(local)")


# TinkerPop pageRank(alpha) with a fixed number of iterations (PageRank.times); the
# step has no tolerance setting. Out-edges are followed (the step's default).
PAGERANK = ("g.withComputer().V().hasLabel('Person').pageRank(alpha)"
            ".with('~tinkerpop.pageRank.propertyName', 'gdbe_pr').with('~tinkerpop.pageRank.times', iters)"
            ".project('i', 'r').by('pid').by('gdbe_pr')")


class JanusGraphAdapter(Adapter):
    name = "janusgraph"
    protocol = "Gremlin (Groovy script requests with bindings) over WebSocket, GraphBinary"
    id_scheme = "auto vertex ids; property pid (Long) with a unique composite index byPid on label Person"
    timeout_enforcement = "server (Gremlin Server evaluationTimeout)"
    queries = {"load_nodes": LOAD_NODES.strip(), "load_edges": LOAD_EDGES.strip(), "write": WRITE.strip(),
               "point": POINT, "hop1": HOP1, "khop": KHOP, "sp": SP,
               "pagerank": PAGERANK}

    def connect(self):
        self.c = gclient.Client(
            f"ws://{self.host}:{self.cfg['port']}/gremlin",
            "g",
            message_serializer=serializer.GraphBinarySerializersV1(),
            pool_size=1,
        )

    def close(self):
        try:
            self.c.close()
        except Exception:
            pass

    def q(self, script, bindings=None, timeout_ms=None):
        req = {}
        if timeout_ms:
            req["evaluationTimeout"] = int(timeout_ms)
        try:
            return self.c.submit(script, bindings or {}, request_options=req or None).all().result()
        except Exception as e:
            if "timeout" in str(e).lower() or "timed out" in str(e).lower():
                raise QueryTimeout(str(e)) from e
            raise

    def ping(self):
        try:
            return self.q("1+1") == [2]
        except Exception:
            try:
                self.close()
                self.connect()
            except Exception:
                pass
            return False

    def version(self):
        try:
            v = self.q("org.janusgraph.graphdb.configuration.JanusGraphConstants.VERSION + ' / TinkerPop ' + "
                       "org.apache.tinkerpop.gremlin.util.Gremlin.version()")
            return "JanusGraph " + str(v[0])
        except Exception as e:
            return f"unknown ({e})"

    def setup_schema(self):
        self.q(SCHEMA, timeout_ms=120000)

    def load_nodes(self, rows):
        self.q(LOAD_NODES, {"rows": [list(r) for r in rows]}, timeout_ms=600000)

    def load_edges(self, rows):
        self.q(LOAD_EDGES, {"rows": [list(r) for r in rows]}, timeout_ms=600000)

    def counts(self):
        n = self.q("g.V().hasLabel('Person').count()", timeout_ms=600000)[0]
        e = self.q("g.E().hasLabel('KNOWS').count()", timeout_ms=600000)[0]
        return int(n), int(e)

    def write_one(self, op):
        b = dict(op)
        b["vid"] = b.pop("id")  # 'id' is a reserved binding name in Gremlin Server
        self.q(WRITE, b)

    def point_read(self, i):
        r = self.q(POINT, {"vid": i})
        if not r:
            return None
        return dict(r[0])

    def one_hop(self, i):
        return [int(x) for x in self.q(HOP1, {"vid": i})]

    def khop_count(self, i, k):
        return int(self.q(KHOP, {"vid": i, "k": k}, timeout_ms=self.timeout_s * 1000)[0])

    def shortest_path(self, a, b, d):
        r = self.q(SP, {"a": a, "b": b, "d": d}, timeout_ms=self.timeout_s * 1000)
        if not r:
            return None
        return int(r[0]) - 1

    def pagerank(self, params):
        rows = self.q(PAGERANK, {"alpha": float(params["damping"]), "iters": int(params["max_iterations"])},
                      timeout_ms=3600 * 1000)
        return {int(r["i"]): float(r["r"]) for r in rows}

    def pagerank_params(self, params):
        return {"damping": params["damping"], "iterations": params["max_iterations"],
                "tolerance": "n/a (fixed iteration count)"}

    def notes(self):
        return ["PageRank uses TinkerPop's pageRank() step on JanusGraph's FulgoraGraphComputer (OLAP, in-server); "
                "the scores are returned to the client for the correctness check",
                "write: one Gremlin script per op, committed with graph.tx().commit()"]
