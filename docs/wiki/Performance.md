# Performance

Targets per tool class (register C17), how they are measured, and the latest numbers. The harness is `crates/ehgraph/benches/perf.rs`:

```bash
cargo bench -p ehgraph --bench perf -- --elements 100000
cargo bench -p ehgraph --bench perf -- --elements 50000 --check --json perf.json   # what CI runs
```

It builds a `noetl-cluster`-shaped graph: services, pods and nodes with 5 properties each, and two edges per node. It goes through the same in-process dispatch that both modes use, and reports wall-clock p50 and p95 over repeated calls. `--check` marks any case whose p95 misses its target with `REGRESSION`. `--strict` also makes the run exit non-zero.

## Targets

Targets are for **10^6 elements in one namespace on one node**, and they apply in both modes. Cases marked *scales* are linear in the graph, so a smaller run is checked against the target scaled to its size.

| Case | Target (p95) | Notes |
|---|---|---|
| `graph.node` / `graph.edge`, sessionless at head | ≤ 5 ms | Read straight from the live graph, with no copy |
| `graph.node` in a session | ≤ 1 ms | |
| `graph.node` via `call_async` (embedded) | ≤ 5 ms | Includes the hop to the host's blocking pool |
| `graph.neighbors` (limit 100), head view warm | ≤ 10 ms | |
| `graph.subgraph` k=2, max 500 nodes | ≤ 50 ms | |
| `graph.neighbors` right after a write | ≤ 2 s (*scales*) | Usually advances the cached head view by the new commit (noetl/ehgraph#36); a full rebuild only after a gap, a node reactivation, or a delta over its limit. Open a session for read-heavy work on a changing graph |
| `graph.upsert`, 10 nodes, warm | ≤ 20 ms | fsync-bound; independent of graph size |
| Bulk load (batches of 1,000 nodes / 2,000 edges) | ≥ 20,000 elements/s | |
| `graph.session.open`, full scope | ≤ 5 s (*scales*) | |
| Open / replay | ≤ 30 s (*scales*) | Compaction (C02) bounds it to a snapshot plus the tail |
| Resident graph | ≤ 2,000 B/element | Cluster shape; see Operations, "Memory" |

**Regression budget:**

- CI runs the harness at 50,000 elements on every push, as the `bench` job.
- The job is **non-gating**: it is `continue-on-error`, and it uploads `perf.json`.
- A case over target prints `REGRESSION` in the job log.
- Make it gating (`--strict`) once runner variance is known.

## Measured

Apple M1 Max (10 cores), APFS. On macOS, fsync is a full device flush, which slows the write cases. Release build, 2026-11-06.

| Case | 100k: before | 100k: after | 300k: after |
|---|---|---|---|
| `graph.node` sessionless | 119 ms | < 0.01 ms | < 0.01 ms |
| `graph.neighbors` | 119 ms | 0.01 ms | 0.01 ms |
| `graph.subgraph` k=2 | 120 ms | 0.03 ms | 0.03 ms |
| `graph.neighbors` right after a write | (119 ms) | | 424 ms |
| `graph.node` via `call_async` | | | 0.03 ms |
| `graph.upsert` 10 nodes | 78 ms | 15 ms\* | 15 ms |
| Bulk load | 26k el/s | 47k el/s | 60k el/s |
| `graph.session.open` full | 153 ms | 184 ms | 519 ms |
| Open / replay | 243 ms | 264 ms | 740 ms |
| Resident | 1,037 B/el | 1,037 B/el | 1,037 B/el |

\* After the derived-cache marker stopped being fsynced. Before that change, the same run gave 25 ms.

The fixes behind the "after" columns (noetl/ehgraph#7):

- **Sessionless reads at head** no longer rebuild a query view of the whole namespace on every call.
  - `graph.node` and `graph.edge` read the live graph directly.
  - The other read tools use a cached head view. It is rebuilt only when the head moves, and kept only up to `per_session_bytes`. Its size is reported as `ehgraph_head_view_bytes`.
  - The view's size counts every allocation it holds: elements with their strings and properties, Arrow batches, id indexes and CSR (noetl/ehgraph#43; earlier builds counted about 15x less). Before a rebuild copies the graph, the size is predicted from the store's per-namespace estimate (`ehgraph_resident_graph_bytes` and the element counts), calibrated to come out low (0.7–1.0x of the built view for the shapes in `ehgraph-memory/tests/view_bytes.rs`, short and long ids; the built view's exact size is still checked before it is cached). A namespace predicted (or, once built, measured) over `per_session_bytes` is **not cached**: each sessionless read (other than `graph.node` / `graph.edge`) and each Cypher write builds a temporary copy for that call (concurrent callers share one), keeps no recent commits, and is counted in `ehgraph_head_view_uncached_total`; a warning is logged at most once a minute per namespace. Raise `[budgets] per_session_bytes` or use point reads for such namespaces.
  - When the head moves, the cached view is **advanced** rather than rebuilt (noetl/ehgraph#36): the new view shares the flat base and adds a small copy-on-write delta of the commits since, read from an in-memory ring of recent commit batches (kept only while the namespace has a cached view; up to 1024 batches / 16 MiB per namespace and 64 MiB across all namespaces, oldest batches dropped first; reported as `ehgraph_recent_commits_bytes`; empty after a restart). Cypher writes run on the advanced view too. A version gap, a node reactivation, or a delta over `clamp(sqrt(2·(nodes+edges)), 256, 8192)` elements falls back to a full, synchronous rebuild. `ehgraph_head_view_rebuilds_total` and `ehgraph_head_view_advances_total` count the two paths; base plus delta count against `per_session_bytes`.
  - **Background compaction** keeps steady writes off that rebuild. When an advance leaves a cached view with a delta of at least `max(limit/2, 128)` elements, a background worker builds a fresh flat base from the cached view itself (`SessionGraph::compacted`). It never touches the store, so it holds the store lock for no time. There is one worker per instance, a queue of 64 jobs, and at most one compaction per namespace; when the queue is full the job is skipped and the next advance retries. A compaction's output coexists with the cached view (and a parked one, if any) while it builds, so it is scheduled only when all of them fit `per_session_bytes` together, the output estimated at the view's size plus 1/8 (the fresh base also holds Arrow copies of the delta's elements); otherwise it is skipped (counted) and the delta grows to its limit, then the view is rebuilt synchronously. Before that rebuild, a cached and parked view that would not fit the budget beside the predicted new view are evicted and freed first, so the rebuild does not hold both copies past `per_session_bytes`. Results are published newest-wins: a result at the cached version replaces the cached view, an older one is caught up by the next read through the commit ring, and the cache never moves backwards. Counters: `ehgraph_head_view_compactions_total`, `ehgraph_head_view_compaction_failures_total`, `ehgraph_head_view_compactions_skipped_total`; gauge `ehgraph_head_view_compactions_pending` (queued or running). An older result is parked only if it fits in `per_session_bytes` together with the cached view, and it counts toward `ehgraph_head_view_bytes` until a read catches it up.
  - **Single-flight rebuilds:** concurrent reads that miss the cache for the same namespace share one synchronous rebuild. Waiters use the leader's result if it is at least the head they saw. If the leader fails, they retry once; if it takes over 30 s, each waiter rebuilds on its own. `ehgraph_head_view_rebuilds_total` still counts only actual rebuilds; `ehgraph_head_view_rebuilds_coalesced_total` counts the callers that were served by another caller's rebuild.
- **`graph.upsert` plans against an overlay** of the batch's own images instead of cloning the namespace. Before this change every write was O(namespace).
- **The derived-cache marker** is no longer fsynced. Nothing reads it back, and it accounted for 2 of the 5 fsyncs per commit.

Extrapolated to 10^6 elements on the same machine: replay about 2.5 s, a full session open about 1.7 s, and a neighbors read right after a write about 1.3 s. All are inside their targets. A run at the full 10^6 should be done on production-like hardware, which is a Linux persistent disk, before setting the targets as SLOs.
