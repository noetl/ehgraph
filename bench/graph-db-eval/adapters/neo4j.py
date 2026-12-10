"""Neo4j Community 5.x over Bolt."""
from __future__ import annotations

from .base import NotSupported
from .cypher_bolt import STD_QUERIES, CypherBolt


class Neo4jAdapter(CypherBolt):
    name = "neo4j"
    id_scheme = "Person.id integer property, unique constraint person_id"
    queries = dict(STD_QUERIES)
    database = "neo4j"
    timeout_enforcement = "server (Bolt tx_timeout via Query(timeout))"

    def setup_schema(self):
        self.run("CREATE CONSTRAINT person_id IF NOT EXISTS FOR (p:Person) REQUIRE p.id IS UNIQUE")
        self.run("CALL db.awaitIndexes(300)")

    def version(self):
        try:
            r = self.run("CALL dbms.components() YIELD name, versions, edition RETURN name, versions[0], edition")[0]
            return f"{r[0]} {r[1]} {r[2]}"
        except Exception:
            return super().version()

    def pagerank(self, params):
        raise NotSupported("Neo4j Community ships no graph algorithms (GDS is a separate plugin)")

    def notes(self):
        return ["k-hop uses WITH DISTINCT so the planner can use pruning var-length expand"]
