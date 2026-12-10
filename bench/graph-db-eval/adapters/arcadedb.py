"""ArcadeDB over its HTTP/JSON API.

Bulk load and single writes use Cypher (UNWIND batches; ArcadeDB SQL has no batched
MATCH/CREATE). Reads use ArcadeDB SQL, its primary language: point and 1-hop by
the unique index on Person.id, k-hop with TRAVERSE (breadth first, each vertex once),
shortest path with the built-in shortestPath() function.
"""
from __future__ import annotations

import os

import requests

from .base import Adapter, NotSupported, QueryTimeout

DB = "bench"


class ArcadeDBAdapter(Adapter):
    name = "arcadedb"
    protocol = "HTTP JSON (/api/v1/command, /api/v1/query); Cypher for writes, SQL for reads"
    id_scheme = "Person.id LONG property, unique index; edge type KNOWS"
    queries = {
        "load_nodes": "cypher: UNWIND $rows AS r CREATE (:Person {id: r.id, name: r.name, age: r.age, city: r.city})",
        "load_edges": "cypher: UNWIND $rows AS r MATCH (a:Person {id: r.s}), (b:Person {id: r.d}) CREATE (a)-[:KNOWS {since: r.since}]->(b)",
        "write": "cypher: MATCH (b:Person {id: $dst}) CREATE (a:Person {...})-[:KNOWS {since: $since}]->(b)",
        "point": "sql: SELECT name, age, city FROM Person WHERE id = :id",
        "hop1": "sql: SELECT id FROM (SELECT expand(out('KNOWS')) FROM Person WHERE id = :id)",
        "khop": "sql: SELECT count(*) AS c FROM (TRAVERSE out('KNOWS') FROM (SELECT FROM Person WHERE id = :id) MAXDEPTH k STRATEGY BREADTH_FIRST) (minus the start vertex)",
        "sp": "sql: SELECT shortestPath((SELECT FROM Person WHERE id = :a), (SELECT FROM Person WHERE id = :b), 'OUT', 'KNOWS', {'maxDepth': 6})",
    }

    # dbs/arcadedb.sh sets -Darcadedb.command.timeout to the query timeout; whether
    # ArcadeDB applies it to SQL TRAVERSE / shortestPath was not verified here.
    timeout_enforcement = "client (HTTP read timeout); server arcadedb.command.timeout set, not verified"

    def connect(self):
        self.base = f"http://{self.host}:{self.cfg['http_port']}/api/v1"
        self.s = requests.Session()
        self.s.auth = ("root", self.cfg.get("password", os.environ.get("GDBE_ARCADEDB_PASSWORD", "gdbe-bench-pw")))
        self.cypher_lang = self.cfg.get("cypher_language", "opencypher")

    def _post(self, path, body, timeout=None):
        try:
            r = self.s.post(self.base + path, json=body, timeout=timeout or 600)
        except requests.exceptions.ReadTimeout as e:
            auth = self.s.auth
            self.s.close()
            self.s = requests.Session()
            self.s.auth = auth
            raise QueryTimeout(str(e)) from e
        if r.status_code >= 400:
            txt = r.text[:400]
            if "timeout" in txt.lower():
                raise QueryTimeout(txt)
            raise RuntimeError(f"HTTP {r.status_code}: {txt}")
        return r.json()

    def cmd(self, lang, text, params=None, timeout=None):
        return self._post(f"/command/{DB}", {"language": lang, "command": text, "params": params or {}}, timeout)["result"]

    def query(self, lang, text, params=None, timeout=None):
        return self._post(f"/query/{DB}", {"language": lang, "command": text, "params": params or {}}, timeout)["result"]

    def cypher(self, text, params=None):
        try:
            return self.cmd(self.cypher_lang, text, params)
        except RuntimeError as e:
            if self.cypher_lang == "opencypher" and "language" in str(e).lower():
                self.cypher_lang = "cypher"
                return self.cmd(self.cypher_lang, text, params)
            raise

    def ping(self):
        try:
            return self.s.get(f"http://{self.host}:{self.cfg['http_port']}/api/v1/ready", timeout=3).status_code in (200, 204)
        except Exception:
            return False

    def version(self):
        try:
            d = self.s.get(self.base + "/server", timeout=5).json()
            return f"ArcadeDB {d.get('version')}"
        except Exception as e:
            return f"unknown ({e})"

    def setup_schema(self):
        dbs = self.s.get(self.base + "/databases", timeout=10).json().get("result", [])
        if DB not in dbs:
            self._post("/server", {"command": f"create database {DB}"})
        for stmt in (
            "CREATE VERTEX TYPE Person IF NOT EXISTS",
            "CREATE PROPERTY Person.id IF NOT EXISTS LONG",
            "CREATE INDEX IF NOT EXISTS ON Person (id) UNIQUE",
            "CREATE EDGE TYPE KNOWS IF NOT EXISTS",
        ):
            self.cmd("sql", stmt)

    def load_nodes(self, rows):
        self.cypher(
            "UNWIND $rows AS r CREATE (:Person {id: r.id, name: r.name, age: r.age, city: r.city})",
            {"rows": [{"id": r[0], "name": r[1], "age": r[2], "city": r[3]} for r in rows]},
        )

    def load_edges(self, rows):
        self.cypher(
            "UNWIND $rows AS r MATCH (a:Person {id: r.s}), (b:Person {id: r.d}) CREATE (a)-[:KNOWS {since: r.since}]->(b)",
            {"rows": [{"s": r[0], "d": r[1], "since": r[2]} for r in rows]},
        )

    def counts(self):
        n = self.query("sql", "SELECT count(*) AS c FROM Person")[0]["c"]
        e = self.query("sql", "SELECT count(*) AS c FROM KNOWS")[0]["c"]
        return int(n), int(e)

    def write_one(self, op):
        self.cypher(
            "MATCH (b:Person {id: $dst}) CREATE (a:Person {id: $id, name: $name, age: $age, city: $city})-[:KNOWS {since: $since}]->(b)",
            dict(op),
        )

    def point_read(self, i):
        r = self.query("sql", "SELECT name, age, city FROM Person WHERE id = :id", {"id": i})
        if not r:
            return None
        return {"name": r[0].get("name"), "age": r[0].get("age"), "city": r[0].get("city")}

    def one_hop(self, i):
        r = self.query("sql", "SELECT id FROM (SELECT expand(out('KNOWS')) FROM Person WHERE id = :id)", {"id": i})
        return [int(x["id"]) for x in r]

    def khop_count(self, i, k):
        r = self.query(
            "sql",
            f"SELECT count(*) AS c FROM (TRAVERSE out('KNOWS') FROM (SELECT FROM Person WHERE id = :id) "
            f"MAXDEPTH {int(k)} STRATEGY BREADTH_FIRST)",
            {"id": i},
            timeout=self.timeout_s,
        )
        return int(r[0]["c"]) - 1  # TRAVERSE includes the start vertex (depth 0)

    def shortest_path(self, a, b, d):
        r = self.query(
            "sql",
            "SELECT shortestPath((SELECT FROM Person WHERE id = :a), (SELECT FROM Person WHERE id = :b), "
            "'OUT', 'KNOWS', {'maxDepth': %d}) AS p" % d,
            {"a": a, "b": b},
            timeout=self.timeout_s,
        )
        if not r:
            return None
        p = r[0].get("p")
        if not p:
            return None
        return len(p) - 1  # the path lists vertices, start included

    def pagerank(self, params):
        raise NotSupported("ArcadeDB ships no PageRank function")
