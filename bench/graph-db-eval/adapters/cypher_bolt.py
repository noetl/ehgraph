"""Shared base for databases reached with the official Neo4j Python driver over Bolt
(Neo4j, Memgraph, ehgraph's Bolt listener). Subclasses override the dialect."""
from __future__ import annotations

from neo4j import GraphDatabase, Query
from neo4j.exceptions import ClientError, ServiceUnavailable, SessionExpired, TransientError

from .base import Adapter, NotSupported, QueryTimeout

STD_QUERIES = {
    "load_nodes": "UNWIND $rows AS r CREATE (:Person {id: r.id, name: r.name, age: r.age, city: r.city})",
    "load_edges": "UNWIND $rows AS r MATCH (a:Person {id: r.s}), (b:Person {id: r.d}) "
    "CREATE (a)-[:KNOWS {since: r.since}]->(b)",
    "write": "MATCH (b:Person {id: $dst}) "
    "CREATE (a:Person {id: $id, name: $name, age: $age, city: $city})-[:KNOWS {since: $since}]->(b)",
    "point": "MATCH (p:Person {id: $id}) RETURN p.name, p.age, p.city",
    "hop1": "MATCH (:Person {id: $id})-[:KNOWS]->(b) RETURN b.id",
    "khop": "MATCH (a:Person {id: $id})-[:KNOWS*1..%(k)d]->(b) WHERE b <> a WITH DISTINCT b RETURN count(b)",
    "sp": "MATCH (a:Person {id: $a}), (b:Person {id: $b}) "
    "MATCH p = shortestPath((a)-[:KNOWS*..%(d)d]->(b)) RETURN length(p)",
    "count_nodes": "MATCH (n:Person) RETURN count(n)",
    "count_edges": "MATCH (:Person)-[r:KNOWS]->() RETURN count(r)",
}


class CypherBolt(Adapter):
    protocol = "Cypher over Bolt (neo4j Python driver)"
    queries = STD_QUERIES
    database = None
    auth = None

    def pid(self, i: int):
        return i

    def unpid(self, v) -> int:
        return int(v)

    def connect(self):
        port = self.cfg["bolt_port"]
        self.driver = GraphDatabase.driver(
            f"bolt://{self.host}:{port}",
            auth=self.auth,
            max_connection_pool_size=4,
            connection_timeout=10,
            max_transaction_retry_time=0,
        )
        self.session = self.driver.session(database=self.database)

    def close(self):
        try:
            self.session.close()
            self.driver.close()
        except Exception:
            pass

    def _reset_session(self):
        try:
            self.session.close()
        except Exception:
            pass
        self.session = self.driver.session(database=self.database)

    def run(self, text: str, params: dict | None = None, timeout: float | None = None):
        q = Query(text, timeout=timeout) if timeout else text
        try:
            return [tuple(r.values()) for r in self.session.run(q, params or {})]
        except (ClientError, TransientError) as e:
            code = getattr(e, "code", "") or ""
            msg = str(e)
            self._reset_session()
            if "Timeout" in code or "TimedOut" in code or "timeout" in msg.lower():
                raise QueryTimeout(msg) from e
            raise
        except (ServiceUnavailable, SessionExpired):
            self._reset_session()
            raise

    def ping(self):
        try:
            self.run("RETURN 1")
            return True
        except Exception:
            return False

    def version(self):
        try:
            return self.driver.get_server_info().agent
        except Exception as e:
            return f"unknown ({e})"

    # load
    def load_nodes(self, rows):
        self.run(
            self.queries["load_nodes"],
            {"rows": [{"id": self.pid(r[0]), "name": r[1], "age": r[2], "city": r[3]} for r in rows]},
        )

    def load_edges(self, rows):
        self.run(
            self.queries["load_edges"],
            {"rows": [{"s": self.pid(r[0]), "d": self.pid(r[1]), "since": r[2]} for r in rows]},
        )

    def counts(self):
        n = self.run(self.queries["count_nodes"])[0][0]
        e = self.run(self.queries["count_edges"])[0][0]
        return int(n), int(e)

    # ops
    def write_one(self, op):
        p = dict(op)
        p["id"] = self.pid(op["id"])
        p["dst"] = self.pid(op["dst"])
        self.run(self.queries["write"], p)

    def point_read(self, i):
        rows = self.run(self.queries["point"], {"id": self.pid(i)})
        if not rows:
            return None
        n, a, c = rows[0]
        return {"name": n, "age": a, "city": c}

    def one_hop(self, i):
        return [self.unpid(r[0]) for r in self.run(self.queries["hop1"], {"id": self.pid(i)})]

    def khop_count(self, i, k):
        rows = self.run(self.queries["khop"] % {"k": k}, {"id": self.pid(i)}, timeout=self.timeout_s)
        return int(rows[0][0])

    def shortest_path(self, a, b, d):
        if not self.queries.get("sp"):
            raise NotSupported("no shortest path")
        rows = self.run(self.queries["sp"] % {"d": d}, {"a": self.pid(a), "b": self.pid(b)}, timeout=self.timeout_s)
        if not rows or rows[0][0] is None:
            return None
        return int(rows[0][0])
