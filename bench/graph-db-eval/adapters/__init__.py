"""Adapter registry. Imports are lazy so a missing client library only breaks its own adapter."""
from __future__ import annotations

import importlib

REGISTRY = {
    "ehgraph": ("ehgraph", "EhgraphAdapter"),
    "ehgraph-bolt": ("ehgraph", "EhgraphBoltAdapter"),
    "neo4j": ("neo4j", "Neo4jAdapter"),
    "memgraph": ("memgraph", "MemgraphAdapter"),
    "falkordb": ("falkordb", "FalkorDBAdapter"),
    "arcadedb": ("arcadedb", "ArcadeDBAdapter"),
    "nebula": ("nebula", "NebulaAdapter"),
    "janusgraph": ("janusgraph", "JanusGraphAdapter"),
}
# tigergraph and graphdb have no adapter: both are disabled for license reasons and are
# never started (dbs/tigergraph.sh, dbs/graphdb.sh only record a "skipped" result).


def get(name: str):
    mod, cls = REGISTRY[name]
    return getattr(importlib.import_module(f"adapters.{mod}"), cls)
