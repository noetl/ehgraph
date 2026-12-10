"""Common adapter interface.

Every adapter maps the benchmark's integer Person ids onto the database's own id
scheme and implements the operations below. All query results are returned in a
normalized form so bench.py can check them against the generator's ground truth:

  point_read(id)          -> {"name": str, "age": int, "city": str} or None
  one_hop(id)             -> list[int] of out-neighbor ids
  khop_count(id, k)       -> int, distinct nodes reachable in 1..k out-hops, excluding id
  shortest_path(a, b, d)  -> int hop count of a shortest directed path (<= d), or None
  pagerank(params)        -> {id: score} for every node (checked against a reference)
  counts()                -> (nodes, edges)

Raise NotSupported for an operation the database does not ship.
"""
from __future__ import annotations

import os


class NotSupported(Exception):
    """The database has no built-in way to do this (recorded as N/A)."""


class QueryTimeout(Exception):
    """The per-query timeout elapsed (recorded as a timeout, not an error)."""


class Adapter:
    name = "base"
    #: Human-readable description of how benchmark ids map to database ids.
    id_scheme = ""
    #: Query language / protocol used, for the report.
    protocol = ""
    #: Exact queries used, for the report (filled by subclasses).
    queries: dict = {}
    #: How the per-query timeout (k-hop, shortest path) is enforced: "server" (the
    #: database cancels the query) or "client" (the client stops waiting; the server
    #: may keep working on the abandoned query). Recorded in every result.
    timeout_enforcement = "server"

    def __init__(self, cfg: dict):
        self.cfg = cfg
        self.host = cfg.get("host", "127.0.0.1")
        self.timeout_s = float(cfg.get("query_timeout_s", 30))

    # lifecycle -----------------------------------------------------------
    def connect(self) -> None:
        raise NotImplementedError

    def close(self) -> None:
        pass

    def ping(self) -> bool:
        """True once the database accepts queries."""
        raise NotImplementedError

    def version(self) -> str:
        return "unknown"

    def setup_schema(self) -> None:
        pass

    # load ------------------------------------------------------------------
    def load_nodes(self, rows: list[tuple]) -> None:
        """rows: (id, name, age, city)"""
        raise NotImplementedError

    def load_edges(self, rows: list[tuple]) -> None:
        """rows: (src, dst, since)"""
        raise NotImplementedError

    def finish_load(self) -> None:
        pass

    def counts(self) -> tuple[int, int]:
        raise NotImplementedError

    # operations -----------------------------------------------------------
    def write_one(self, op: dict) -> None:
        """Create Person op[id] (name, age, city) and KNOWS op[id] -> op[dst]
        {since}, as one transaction/commit."""
        raise NotImplementedError

    def point_read(self, pid: int):
        raise NotImplementedError

    def one_hop(self, pid: int) -> list[int]:
        raise NotImplementedError

    def khop_count(self, pid: int, k: int) -> int:
        raise NotImplementedError

    def shortest_path(self, a: int, b: int, max_depth: int):
        raise NotSupported("shortest path")

    def pagerank(self, params: dict) -> dict:
        """params: {"damping", "max_iterations", "tolerance"}. Returns {id: score}."""
        raise NotSupported("no built-in PageRank")

    def pagerank_params(self, params: dict) -> dict:
        """The PageRank parameters this database actually used (for the record)."""
        return {}

    def notes(self) -> list[str]:
        """Adapter-specific caveats for the report."""
        return []


def env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except ValueError:
        return default
