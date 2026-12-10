# Published results: 2026-12-09

Runs started 2026-12-09 22:13 PST (2026-12-10 06:13 UTC, the timestamps in the JSON) from the working tree committed two minutes later as `dea6aea` (no changes in between); `summary.*` and the charts were generated with `report.py` from `2db005c`. Exported with `export_results.sh` (no `.meta-*` dirs, container logs or credentials). Summary: [`summary.md`](summary.md), [`summary.csv`](summary.csv), charts in [`charts/`](charts/).

## Hosts

| Tag | CPU | Cores (nproc) | RAM | OS / kernel |
|---|---|---|---|---|
| `amd64` | AMD Ryzen 9 9955HX | 32 | 60 GiB | Linux Mint 22.3, 7.0.0-44-generic |
| `arm64` | NVIDIA DGX Spark (Cortex-X925 / A725) | 20 | 121 GiB | Ubuntu 24.04.5 LTS, 7.0.0-1025-nvidia |

Rootless podman 4.9.3 on both. Each database container: `--cpus 8` (a CFS quota, not reserved cores), `--memory 8g`. The Python client runs in a container on the same host.

## Coverage

- Sizes S (10,009 nodes / 99,954 edges) and M (~100k nodes / ~1M edges) for ehgraph, Neo4j Community, Memgraph (MAGE), FalkorDB, ArcadeDB, NebulaGraph, JanusGraph on both hosts.
- `ehgraph-bolt` at size S only (its per-request Bolt latency, noetl/ehgraph#33, makes M impractical); its shortest-path workload is incomplete: 8 of 100 queries were rejected by ehgraph's Cypher limit ("pattern expansion budget exhausted"), no timeouts.
- TigerGraph and GraphDB not run (license; see `dbs/tigergraph.sh`, `dbs/graphdb.sh`).

## Caveats specific to these results

1. **32-client throughput is client-limited for the fastest engines.** With 8 CPUs of quota for the database, about 12 cores remain for the client on `arm64` (20 cores) and about 24 on `amd64` (32 cores). At 32 clients the client used 11-15 cores on `arm64` (ArcadeDB, ehgraph, Memgraph, Neo4j: at or near the free cores) and 14-22 cores on `amd64` (close to the limit for ArcadeDB, ehgraph, Neo4j). So the `@32` figures for those engines measure the client/host as much as the database, and rankings among them at 32 clients are not meaningful. `summary.md` lists the client CPU per run.
2. **Most engines show a ~1 ms single-client latency floor on `arm64`.** ArcadeDB, ehgraph, FalkorDB, Neo4j, NebulaGraph and JanusGraph show ~0.8-3 ms single-client point/1-hop p50 on `arm64` against 0.07-0.5 ms on `amd64`. Memgraph does not (point p50 0.08 ms on `arm64`), so the same host, loopback and client can serve sub-0.1 ms requests; the likely cause is request wake-up behaviour on this host/kernel that most engines hit and Memgraph avoids. This was not investigated further. 32-client throughput is of the same order on both hosts, but differs by engine (e.g. FalkorDB M 53k vs 75k ops/s). Per-op latency on `arm64` is therefore not comparable with `amd64`, and none of this is an ARM-vs-x86 verdict on any database.
3. **Durability defaults differ** (ehgraph and Neo4j sync each commit; Memgraph, FalkorDB, NebulaGraph do not by default), so write latencies are not like-for-like. See the main README, Caveats.
4. **FalkorDB disk shows 0 MB**: no persistence snapshot was written during the run (in-memory engine).
5. **Per-op latency samples are not committed** (~34 MB). Each per-run JSON keeps the percentile summaries; the raw samples are archived outside the repo (`samples-2026-12-09.tgz`, available from the maintainers on request) and can be regenerated with `run.sh`.
