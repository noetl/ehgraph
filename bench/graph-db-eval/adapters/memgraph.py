"""Memgraph (memgraph-mage image) over Bolt."""
from __future__ import annotations

from .cypher_bolt import STD_QUERIES, CypherBolt

Q = dict(STD_QUERIES)
# Memgraph's idiomatic traversal operators: BFS expansion visits each node once.
Q["khop"] = "MATCH (a:Person {id: $id})-[:KNOWS *BFS 1..%(k)d]->(b) WHERE b <> a WITH DISTINCT b RETURN count(b)"
Q["sp"] = ("MATCH (a:Person {id: $a}), (b:Person {id: $b}) "
           "MATCH p = (a)-[:KNOWS *BFS ..%(d)d]->(b) RETURN size(relationships(p))")
# pagerank.get(max_iterations, damping_factor, stop_epsilon)
Q["pagerank"] = "CALL pagerank.get($max_iterations, $damping, $tolerance) YIELD node, rank RETURN node.id, rank"


class MemgraphAdapter(CypherBolt):
    name = "memgraph"
    id_scheme = "Person.id integer property, label-property index + unique constraint"
    queries = Q
    # dbs/memgraph.sh sets --query-execution-timeout-sec to GDBE_QUERY_TIMEOUT_S; the
    # driver also sends tx_timeout.
    timeout_enforcement = "server (--query-execution-timeout-sec)"

    def setup_schema(self):
        self.run("CREATE INDEX ON :Person(id)")
        self.run("CREATE CONSTRAINT ON (p:Person) ASSERT p.id IS UNIQUE")

    def version(self):
        try:
            return "Memgraph " + str(self.run("SHOW VERSION")[0][0])
        except Exception:
            return super().version()

    def pagerank(self, params):
        return {int(i): float(r) for i, r in self.run(self.queries["pagerank"], {
            "max_iterations": int(params["max_iterations"]), "damping": float(params["damping"]),
            "tolerance": float(params["tolerance"])})}

    def pagerank_params(self, params):
        return dict(params)

    def notes(self):
        return ["k-hop and shortest path use Memgraph's *BFS expansion (its documented idiom)",
                "PageRank: MAGE pagerank.get()"]
