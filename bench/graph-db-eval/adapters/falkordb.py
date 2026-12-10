"""FalkorDB over the Redis protocol (falkordb Python client), Cypher dialect."""
from __future__ import annotations

from falkordb import FalkorDB
from redis.exceptions import ResponseError

from .base import Adapter, QueryTimeout
from .cypher_bolt import STD_QUERIES

GRAPH = "bench"
Q = dict(STD_QUERIES)
# FalkorDB allows shortestPath only in WITH/RETURN.
Q["sp"] = ("MATCH (a:Person {id: $a}), (b:Person {id: $b}) "
           "WITH shortestPath((a)-[:KNOWS*1..%(d)d]->(b)) AS p RETURN length(p)")
# algo.pageRank takes only a label and a relationship type; damping, iterations and
# tolerance are FalkorDB's built-in defaults.
Q["pagerank"] = "CALL algo.pageRank('Person', 'KNOWS') YIELD node, score RETURN node.id, score"


class FalkorDBAdapter(Adapter):
    name = "falkordb"
    protocol = "Cypher over RESP (falkordb Python client, GRAPH.QUERY / GRAPH.RO_QUERY)"
    id_scheme = "Person.id integer property, range index + unique constraint"
    queries = Q
    timeout_enforcement = "server (GRAPH.QUERY TIMEOUT)"
    constraint_error = None

    def connect(self):
        self.db = FalkorDB(host=self.host, port=self.cfg["port"], socket_timeout=self.timeout_s + 30)
        self.g = self.db.select_graph(GRAPH)

    def close(self):
        try:
            self.db.connection.close()
        except Exception:
            pass

    def _q(self, text, params=None, ro=False, timeout=None):
        try:
            if ro:
                r = self.g.ro_query(text, params or {}, timeout=int(timeout * 1000) if timeout else None)
            else:
                r = self.g.query(text, params or {}, timeout=int(timeout * 1000) if timeout else None)
        except ResponseError as e:
            if "timed out" in str(e).lower() or "timeout" in str(e).lower():
                raise QueryTimeout(str(e)) from e
            raise
        return r.result_set

    def ping(self):
        try:
            return self.db.connection.ping()
        except Exception:
            return False

    def version(self):
        try:
            mods = self.db.connection.execute_command("MODULE", "LIST")
            for m in mods:
                d = {}
                it = iter(m)
                for k in it:
                    d[k.decode() if isinstance(k, bytes) else k] = next(it)
                name = d.get("name")
                name = name.decode() if isinstance(name, bytes) else name
                if name and name.lower() in ("graph", "falkordb"):
                    v = int(d.get("ver"))
                    return f"FalkorDB {v // 10000}.{(v // 100) % 100}.{v % 100}"
        except Exception as e:
            return f"unknown ({e})"
        return "unknown"

    def setup_schema(self):
        self._q("CREATE INDEX FOR (p:Person) ON (p.id)")
        try:
            self.db.connection.execute_command("GRAPH.CONSTRAINT", "CREATE", GRAPH, "UNIQUE", "NODE", "Person", "PROPERTIES", 1, "id")
        except Exception as e:  # constraint is a bonus; the index is what matters
            self.constraint_error = str(e)

    def load_nodes(self, rows):
        self._q(Q["load_nodes"], {"rows": [{"id": r[0], "name": r[1], "age": r[2], "city": r[3]} for r in rows]})

    def load_edges(self, rows):
        self._q(Q["load_edges"], {"rows": [{"s": r[0], "d": r[1], "since": r[2]} for r in rows]})

    def counts(self):
        n = self._q(Q["count_nodes"], ro=True)[0][0]
        e = self._q(Q["count_edges"], ro=True)[0][0]
        return int(n), int(e)

    def write_one(self, op):
        self._q(Q["write"], dict(op))

    def point_read(self, i):
        rs = self._q(Q["point"], {"id": i}, ro=True)
        if not rs:
            return None
        n, a, c = rs[0]
        return {"name": n, "age": a, "city": c}

    def one_hop(self, i):
        return [int(r[0]) for r in self._q(Q["hop1"], {"id": i}, ro=True)]

    def khop_count(self, i, k):
        return int(self._q(Q["khop"] % {"k": k}, {"id": i}, ro=True, timeout=self.timeout_s)[0][0])

    def shortest_path(self, a, b, d):
        rs = self._q(Q["sp"] % {"d": d}, {"a": a, "b": b}, ro=True, timeout=self.timeout_s)
        if not rs or rs[0][0] is None:
            return None
        return int(rs[0][0])

    def pagerank(self, params):
        # The normal connection's socket timeout is the query timeout + 30 s; PageRank
        # gets its own connection that waits as long as the server-side limit (3600 s).
        db = FalkorDB(host=self.host, port=self.cfg["port"], socket_timeout=3660)
        try:
            rs = db.select_graph(GRAPH).query(Q["pagerank"], timeout=3600 * 1000).result_set
        except ResponseError as e:
            if "timed out" in str(e).lower() or "timeout" in str(e).lower():
                raise QueryTimeout(str(e)) from e
            raise
        finally:
            try:
                db.connection.close()
            except Exception:
                pass
        return {int(i): float(s) for i, s in rs}

    def pagerank_params(self, params):
        return {"note": "algo.pageRank accepts no damping/iteration/tolerance arguments; FalkorDB defaults used"}

    def notes(self):
        return ([f"unique constraint could not be created: {self.constraint_error}"] if self.constraint_error else []) + ["FALKORDB_ARGS overrides the image defaults TIMEOUT 1000 / RESULTSET_SIZE 10000 "
                "(they would cut off the 30 s budget and large results)",
                "PageRank: algo.pageRank (FalkorDB's default parameters)"]
