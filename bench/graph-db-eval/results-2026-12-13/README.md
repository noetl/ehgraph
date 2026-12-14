# Published results: rerun 2026-12-13

Fresh rerun of the harness in this directory (unchanged since `results-2026-12-09`) for the graph database evaluation (noetl/ehgraph#32, report revision 6). Exported with `export_results.sh` (no `.meta-*` dirs, container logs or credentials). Per-op samples are not committed, as before. Summary: [`summary.md`](summary.md), [`summary.csv`](summary.csv), charts in [`charts/`](charts/).

## Hosts and timing

| Tag | Host | CPU | Notes |
|---|---|---|---|
| `amd64` | kadyapam-MS-A2 | AMD Ryzen 9 9955HX, 32 threads, 60 GiB | run under `nice -n 10`; 2026-12-13 22:48–23:25 PST |
| `arm64` | spark-734e (NVIDIA DGX Spark) | 20 cores, 121 GiB | 2026-12-13 22:50–23:33 PST |

Same limits as 2026-12-09: each database container `--cpus 8`, `--memory 8g`; rootless podman 4.9.3; Python client container on the same host.

## Versions

- **ehgraph**: `ghcr.io/noetl/ehgraph:e53f879` (main `e53f879`, includes PR #35 Bolt `TCP_NODELAY` fix for #33, #37, #38, #40, #41). Multi-arch index `sha256:33e78283cea10eea26c48a91f8aaa2baea303ed7911f00cc4ff33fa41ce95195` (amd64 child `sha256:b264b98d…`, arm64 child `sha256:ee7f76e3…`). The previous runs used `e709836`.
- Other engines: same pinned images and digests as `results-2026-12-09` (Neo4j 5.26.35 Community, Memgraph 3.9.0, FalkorDB v4.22.6, ArcadeDB 26.12.1, NebulaGraph v3.8.0, JanusGraph 1.2.0).
- TigerGraph and GraphDB not run (license; see `dbs/tigergraph.sh`, `dbs/graphdb.sh`).

## Coverage

- S and M for ehgraph (HTTP), Neo4j, Memgraph, FalkorDB, ArcadeDB, NebulaGraph, JanusGraph on both hosts.
- `ehgraph-bolt` at S and, new this time, at M.
  - S: `partial` / `INCOMPLETE: sp` on both hosts: 8 of 100 shortest-path queries rejected with "pattern expansion budget exhausted" (same as 2026-12-09).
  - M: **failed on both hosts**. The ehgraph container was killed by the memory cgroup OOM killer during the single-write workload (amd64 kernel log 22:54:46 PST: "Memory cgroup out of memory: Killed process … (ehgraph)"; container exit 137; arm64 exit 137 with the same pattern). 590 of 1,000 writes completed on amd64 and 406 on arm64 before the kill; later workloads failed with connection refused. The files `*/ehgraph-bolt-M.json` are kept as the record of the failure; their partial latencies are not results. Not retried with a larger memory limit, to keep limits identical.

## Caveats

The caveats of `results-2026-12-09/README.md` (client-limited 32-client throughput, arm64 latency floor, durability defaults, FalkorDB disk) still apply. Engines whose versions did not change show run-to-run variation between the two dates.
