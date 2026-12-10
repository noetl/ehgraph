# Graph database benchmark (`bench/graph-db-eval`)

A reproducible harness that runs identical workloads against several graph
databases, one at a time, on the same host, with the same container limits. Every
answer is checked against ground truth computed by the generator, so a broken
adapter cannot report fast nonsense.

Nothing here changes ehgraph itself. ehgraph runs from its published image.

## Databases and images

| Adapter | Image (pinned tag) | Protocol / language used | Id scheme |
|---|---|---|---|
| `ehgraph` | `ghcr.io/noetl/ehgraph:e709836` (multi-arch, main `e709836`) | HTTP JSON tools: `graph.upsert`, `graph.node`, `graph.path`, and `graph.cypher` for 1-hop (ids) and k-hop (one count) | element id `p<id>`, type `Person`, edge `KNOWS`, namespace `bench` |
| `ehgraph-bolt` | same image | Cypher over Bolt 5 (Neo4j Python driver); bulk load via `graph.upsert` | as above |
| `neo4j` | `docker.io/library/neo4j:5.26.35-community` | Cypher over Bolt | `Person.id` int, unique constraint |
| `memgraph` | `docker.io/memgraph/memgraph-mage:3.9.0` | Cypher over Bolt (`*BFS` expansions) | `Person.id` int, index + unique constraint |
| `falkordb` | `docker.io/falkordb/falkordb:v4.22.6` | Cypher over RESP (`falkordb` client) | `Person.id` int, range index + unique constraint |
| `arcadedb` | `docker.io/arcadedata/arcadedb:26.12.1` | HTTP JSON; Cypher for writes, SQL for reads | `Person.id` LONG, unique index |
| `nebula` | `docker.io/vesoft/nebula-{metad,storaged,graphd}:v3.8.0` | nGQL over Thrift (`nebula3-python`) | VID = id (INT64) |
| `janusgraph` | `docker.io/janusgraph/janusgraph:1.2.0` (BerkeleyDB JE, Gremlin Server) | Gremlin script requests with bindings, GraphBinary | `pid` Long, unique composite index |
| `graphdb` | **disabled** (license, see below) | no adapter | – |
| `tigergraph` | **disabled** (license, see below) | no adapter | – |

The exact queries each adapter sends are stored in every result file
(`adapter.queries`) and are in `adapters/*.py`. The resolved image digests and the
database's own version string are recorded per run (`run.images`, `db_version`).

Not run, and why (owner decision 2026-12-09):

- **GraphDB Free**: its license forbids publishing evaluation results without the
  licensor's written permission. `dbs/graphdb.sh` sets `SKIP_REASON` and has no image, so
  `run.sh graphdb` writes a `skipped` record and starts nothing. There is no adapter and
  no setting that enables it; no results are kept.
- **TigerGraph Community**: its license prohibits running comparative benchmarks. It is
  disabled in the same way (`dbs/tigergraph.sh`, no adapter, no image) and was never started.
- Both are covered by desk research only, outside this harness.
- PageRank is measured only where the database ships it: Memgraph (MAGE
  `pagerank.get()`), FalkorDB (`algo.pageRank`) and JanusGraph (TinkerPop
  `pageRank()` on the built-in FulgoraGraphComputer). Neo4j Community (no GDS),
  ehgraph, ArcadeDB and NebulaGraph (needs Spark `nebula-algorithm`) are `n/a`.
  Every database is asked for damping 0.85, at most 50 iterations, tolerance 1e-6;
  what each API accepts is recorded (`workloads.pagerank.params_used`): Memgraph takes
  all three, TinkerPop takes damping and a fixed iteration count, and `algo.pageRank`
  takes none (FalkorDB's defaults). The wall times therefore measure different amounts
  of work and are not directly comparable.

## Dataset

`gen.py` (stdlib only, seed 42) builds a social graph by preferential attachment:
node *u* attaches to 10 distinct earlier nodes, chosen with probability proportional
to (degree + 1). Each edge gets a random direction, so out-degrees are power-law too.
There are no duplicate (src, dst) pairs and no self loops.

The main graph has a small diameter (at most 5 on XS and S), so random pairs never test
the shortest-path depth cap or "no path". The generator therefore adds a **probe chain**
of 9 Person nodes, `anchor -> c0 -> c1 -> ... -> c8`, hanging off one random node of the
main graph with no edges back (ids right after the main graph's). It is drawn after the
main graph, so the main graph is the same as before.

| Size | Nodes (main + chain) | Edges (main + chain) | Max out-degree |
|---|---:|---:|---:|
| `XS` | 1,000 + 9 | 9,945 + 9 | 83 |
| `S` | 10,000 + 9 | 99,945 + 9 | 240 |
| `M` | 100,000 + 9 | ~1,000,000 + 9 | – |
| custom | `NODES:EDGES_PER_NODE`, e.g. `50000:8`; data and results are named `C50000x8` | | |

`Person {id:int, name:str, age:int, city:str}`, `KNOWS {since:int}`. Output:
`data/<size>/nodes.csv`, `edges.csv`, `meta.json`, and `ops.json.gz`. The last one
holds every sampled operation with its ground truth (BFS in the generator) and a
reference PageRank (for the graph with and without the write workload's nodes), so all databases get exactly the same ids, in the same order.
`meta.json` records the generator version; `run.sh` regenerates a dataset written by an
older `gen.py`.

## Workloads

Each read workload first runs 50 warm-up ops (capped at 2 minutes).

| # | Workload | Ops | Check |
|---|---|---|---|
| 1 | bulk load, batches of 1,000 nodes / 2,000 edges, through the client protocol (no offline import tools) | all | node and edge counts equal the CSV |
| 2 | single write: new Person + one KNOWS to an existing Person, one commit each | 1,000 | counts grow by exactly 1,000 / 1,000; first written node and its edge read back |
| 3 | point read by id | 1,000 | name, age, city equal |
| 4 | 1-hop out-neighbors (ids) | 1,000 | exact id set |
| 5 | 2-hop: count of distinct nodes within 2 out-hops (excluding the start) | 500 | exact count |
| 6 | 3-hop, same, 30 s per-query timeout (timeouts recorded) | 100 | exact count |
| 7 | shortest directed path, unweighted, max depth 6 | 100: 70 random pairs, 10 at distance exactly 6, 10 at distance > 6 and 10 unreachable (probe chain) | exact length, or "no path" (also beyond the cap) |
| 8 | PageRank over the whole graph, where built in | 1 | every node scored; after normalising to sum 1, top-10 overlap with the reference ≥ 8 and L1 error ≤ 0.05 (the reference has two variants, dangling mass spread or dropped; the closer one counts) |
| 9 | concurrency: 1, 8, 32 client processes running 1-hop, 3 s warm-up + 20 s each | – | result size = out-degree, per op |
| 10 | footprint after load: cgroup anon RSS (and `podman stats`, peak, page cache) and the data volume size (`du` inside `podman unshare`) | – | – |

The write workload runs before the reads. New nodes only have outgoing edges to
old nodes, so they are unreachable from the sampled start nodes, and the read
ground truth stays valid.

Each sequential workload has a time budget (`GDBE_WORKLOAD_BUDGET_S`, default 900 s).
If a slow database exhausts it, the result records `aborted` and how many ops ran.

Verdicts and latency statistics:
- A workload passes (`correct.pass`) only if every planned op ran, none errored or timed
  out, and every answer matched the ground truth. `correct.answers_ok` says whether the
  answers that came back were right; `complete` says whether every op ran cleanly. A
  database with any failing, incomplete or aborted workload gets `status: partial`, and
  `incomplete_workloads` / `incorrect_workloads` name them.
- Latency percentiles count each timed-out op at the timeout value (right-censored), so
  a database that times out is never shown faster than one that answered. `ok_only` has
  the statistics of the answered ops alone.
- 3-hop and shortest path run 100 ops each, so their p99 is in effect the maximum.
- `summary.md` shows errors, timeouts and aborts for every workload, and the charts
  (load, read latency, write, concurrency and the host comparison) grey out incomplete or
  incorrect bars. An expected workload that never ran counts as `INCOMPLETE` (`not run`).
  Results do not record the `GDBE_WORKLOADS` filter, so pass it to `report.py`
  (`--workloads [HOST=]LIST`, or `GDBE_WORKLOADS`) to keep deliberately skipped workloads
  out of the verdict. A write workload whose node and edge counts are exact but which had
  errors or timeouts is reported as `INCOMPLETE`, not `FAIL`, and PageRank after it as
  `reference graph unknown` (the graph then matches neither reference).

The concurrency client uses separate processes (`multiprocessing`, spawn), so the
Python GIL does not cap it. Each level reports `client_cpu_cores`, the CPU the
client processes used during the measured window. If that value approaches the
free cores of the host, the client is the bottleneck, not the database. The clients are
closed-loop (each sends its next request when the previous one returns), so latency
under load is understated compared with an open-loop arrival rate (coordinated
omission). The check is the result size (= out-degree) per op.

Censoring at the edge of the concurrency window: only ops that finish inside the measured
window are counted. An op that starts before the window ends and finishes after it is
dropped, so a worker stuck in one long op for the rest of the window adds neither a
latency sample nor an error. The effect is bounded (at most one op per client per level)
but it slightly flatters the p99 of a database with rare very slow 1-hop calls.

## Running

Requirements on the host: **Linux** with cgroup v2, bash ≥ 4, util-linux (`flock`,
`lscpu`), and rootless podman (tested 4.9.3) running natively. `run.sh` refuses to start
elsewhere: on macOS, podman runs every database inside a VM, and those numbers are not
comparable with a bare-metal Linux host. `host.env` records `systemd-detect-virt`, and
the report prints it next to every host comparison. No Python packages are needed on the
host. The client runs in a container built from `Containerfile` (python:3.12.16-slim plus
`requirements.txt`) with `--network host`.

```bash
./run.sh list                         # databases run by 'all'
./run.sh all S                        # every database, size S
./run.sh neo4j,memgraph M --mem 16g --cpus 8
./run.sh ehgraph S --host-tag amd64-ryzen
# report (in the client image; matplotlib is installed there)
podman run --rm -v "$PWD":/bench -w /bench localhost/gdbe-client:<tag> python report.py
```

`run.sh` does the following per database:
1. Builds the client image if missing, and generates the dataset if missing.
2. Pulls the pinned image(s), creates the `gdbe-<db>-data` volume and starts the
   database with `--memory/--memory-swap` and `--cpus`.
3. Waits for health, then runs the `load` phase.
4. Measures the footprint, then runs the `bench` phase.
5. Writes `results/<host>/<db>-<size>.json` (plus `.samples.json.gz` with raw
   latencies in ms), saves the container log in `results/<host>/logs/`, and
   removes the containers, the pod and the volume.

The teardown also runs on error or Ctrl-C (trap). A failing database is recorded
(`status: failed|partial`, `errors[]`), and the next one runs.

Settings (environment):

| Variable | Default | |
|---|---|---|
| `GDBE_MEM` / `--mem` | `8g` | DB container (or pod) memory limit, no swap (`8g`, `8gb`, `8Gi`, `8192m`, bytes) |
| `GDBE_CPUS` / `--cpus` | `8` | DB CPU limit (`--cpus`, CFS quota) |
| `GDBE_BATCH_NODES`, `GDBE_BATCH_EDGES` | 1000, 2000 | load batch sizes |
| `GDBE_QUERY_TIMEOUT_S` | 30 | per-query timeout (k-hop, shortest path), whole seconds; also Memgraph's and ArcadeDB's server-side limit |
| `GDBE_WORKLOAD_BUDGET_S` | 900 | max time per sequential workload |
| `GDBE_WORKLOADS` | `all` | e.g. `point,hop1,conc8` |
| `GDBE_CONC_LEVELS`, `GDBE_CONC_DURATION_S`, `GDBE_CONC_WARMUP_S` | `1,8,32`, 20, 3 | concurrency |
| `GDBE_EHGRAPH_IMAGE` | `ghcr.io/noetl/ehgraph:e709836` | test another ehgraph build |

Safety on shared hosts:
- Every container, pod and volume is named `gdbe-*`, and only those this run created are removed.
- One run at a time per user: `run.sh` holds an `flock` on `$XDG_RUNTIME_DIR/gdbe-<uid>.lock`
  (or `/tmp/...`) for the whole run and exits if another run holds it.
- It also refuses to start while any `gdbe-*` container, pod or volume exists (another
  clone, an older harness without the lock, or a crashed run), and never removes them.
- Host ports are 17000-17999. Databases bind `127.0.0.1` where their configuration allows it.
- Nothing global runs: no `prune`, no kind or kubectl.
- One database runs at a time. Ctrl-C tears the current database down and stops the run.
- The databases run without authentication on 127.0.0.1 with host networking, so any local
  user of the host can reach them during a run. ArcadeDB's throwaway root password is
  redacted from result files.

Check cleanup with `podman ps -a --filter name=gdbe-` and `podman volume ls`.

Listening ports, measured with `ss -ltn` during a run on the amd64 host (2026-12-10):

| Database | Ports |
|---|---|
| ehgraph | `127.0.0.1:17080` (HTTP), `127.0.0.1:17687` (Bolt) |
| JanusGraph | `127.0.0.1:17182` (Gremlin Server) |
| Neo4j | `127.0.0.1:17474` (HTTP), `127.0.0.1:17687` (Bolt); no routing port (routing disabled) |
| others | configured in `dbs/*.sh` (Memgraph 17687/17444, FalkorDB 17379, ArcadeDB 17480, NebulaGraph 17559-17783); not measured in that run |

## Configuration per database (beyond the image defaults)

Only ports and listen addresses, memory sizing and what the benchmark itself needs were changed:

- **ehgraph**:
  - `auth.mode = "disabled"`, Bolt enabled, `backup_interval_s = 0`.
  - `[budgets] global_bytes` = 50% and `per_session_bytes` = 40% of the memory limit. The cached head view behind sessionless reads is bounded by `per_session_bytes`. The 64 MiB default is too small for size M, and reads would rebuild it on every call.
- **Neo4j**: `NEO4J_AUTH=none`; heap 40% and page cache 30% of the limit. Server-side routing is disabled and its listener moved to `127.0.0.1:17688` (Neo4j 5 otherwise binds port 7688).
- **Memgraph**: `--memory-limit` = 90% of the limit (it otherwise sizes itself from host RAM); `--query-execution-timeout-sec` = the per-query timeout (default 600 s); telemetry off.
- **FalkorDB**:
  - The image sets `FALKORDB_ARGS="MAX_QUEUED_QUERIES 25 TIMEOUT 1000 RESULTSET_SIZE 10000"`. That would kill queries after 1 s and cut results at 10,000 rows. It is replaced by `MAX_QUEUED_QUERIES 4096 TIMEOUT_DEFAULT 30000 TIMEOUT_MAX 3600000 RESULTSET_SIZE -1`.
  - `BROWSER=0` (no web UI).
- **ArcadeDB**: root password, HTTP host and port, `arcadedb.command.timeout` = the per-query timeout. Heap is the image default (`MaxRAMPercentage=75`).
- **NebulaGraph**:
  - One pod (metad, storaged, graphd) that shares the memory and CPU limit, with `--memory-swap` equal to the limit (no swap), as for every other database.
  - `heartbeat_interval_secs=2`, so schema changes propagate in seconds at startup.
  - Space with `partition_num=8, replica_factor=1, vid_type=INT64`.
- **JanusGraph**: `JANUS_PROPS_TEMPLATE=berkeleyje`, heap 60% of the limit; Gremlin Server host and port.

## Results files

- `results/<host>/<db>-<size>.json`:
  - every workload summary (n, mean, p50, p95, p99, min, max ms, errors, timeouts, throughput) and its correctness check;
  - dataset metadata, adapter protocol, id scheme and queries;
  - `db_version`; images with digests;
  - host info (CPU model, nproc, memory, kernel, OS, podman), limits and footprints (idle, after load, after bench);
  - client package versions, UTC timestamps, and errors.
- `results/<host>/<db>-<size>.samples.json.gz`: raw latencies (ms) per workload. Concurrency samples are capped at 50,000 per level.
- `results/<host>/.meta-<db>-<size>/` (run.sh metadata, including `adapter_cfg.json` with ArcadeDB's
  throwaway password in clear) and `results/<host>/logs/`: working files, ignored by `report.py`.
  To publish, use `./export_results.sh DEST [RESULTS_DIR]`: it copies the result JSON, samples,
  summaries and charts and leaves out `.meta-*` and logs.
- `results/summary.csv`, `results/summary.md`, `results/charts/*.png`: from `report.py`. There is one chart set per host and size, plus `compare-<size>-amd64-vs-arm64.png` when both hosts have results.

## Caveats

- **Single node, Community/Free editions, default tuning.** Only the settings listed above were changed. Production configurations, clustering and enterprise features are out of scope.
- **Container limits.** Every database gets the same `--memory` and `--cpus`. `--cpus` is a CFS quota, so a database that sizes thread pools from the visible core count (FalkorDB, JVMs) still sees all host cores.
- **Durability differs by default and is not equalized.**
  - ehgraph (documented: a write is acknowledged after the log frame is fsynced) and Neo4j (transaction log flushed on commit) sync every commit.
  - Memgraph (WAL without a per-commit fsync), FalkorDB (Redis RDB snapshots, no AOF) and NebulaGraph (RocksDB WAL without a per-write sync) do not, by default.
  - ArcadeDB and JanusGraph/BerkeleyDB JE were run with their defaults, which were not verified here.
  - Write latency therefore reflects each database's default guarantee, not equal guarantees.
- **The client is Python.** It adds per-call overhead (driver, serialization, HTTP keep-alive or Bolt) to every database. It does so uniformly, but it compresses differences at the sub-millisecond end. The concurrency results report client CPU so a client bottleneck shows.
- **Idiomatic queries differ.** The semantics are fixed (distinct nodes within k out-hops, excluding the start; directed shortest path ≤ 6), and each adapter uses that database's normal way to express them: Cypher `WITH DISTINCT`, Memgraph `*BFS`, nGQL `GO 1 TO k STEPS`, ArcadeDB `TRAVERSE … BREADTH_FIRST`, Gremlin `repeat(out().dedup().barrier())`, and ehgraph `graph.cypher` with the same Cypher text as Neo4j. The correctness check makes sure each one returns the same answer. Every adapter returns only ids (1-hop) or one count (k-hop) from the server; ehgraph's `graph.neighbors` / `graph.subgraph` tools return whole edge and node objects, so they are not used for these workloads (they can be selected with the adapter config `hop1_via` / `khop_via` = `tool`).
- **Per-query timeouts are not enforced the same way.** Neo4j (Bolt `tx_timeout`), Memgraph (`--query-execution-timeout-sec`), FalkorDB (`TIMEOUT`) and JanusGraph (`evaluationTimeout`) cancel the query on the server. ehgraph (no server-side limit), NebulaGraph (no per-query limit in 3.x) and ArcadeDB (server setting applied, enforcement not verified) rely on the client: it stops waiting and opens a new connection or session, but the server may finish the abandoned query, which can slow the ops measured right after it. Each result records `adapter.timeout_enforcement`, and `summary.md` lists it.
- **Memgraph's and ArcadeDB's 30 s server timeouts cap more than the timed queries.** The
  server-side limit (`GDBE_QUERY_TIMEOUT_S`, default 30 s) is global on both:
  Memgraph's `--query-execution-timeout-sec` also applies to every load batch, to
  `counts()` and to PageRank (`pagerank.get()`), and ArcadeDB's `arcadedb.command.timeout`
  also applies to the Cypher load batches sent to `/command`. JanusGraph and FalkorDB
  PageRank, by contrast, get up to 3,600 s. On M or L, a slow PageRank or load batch on
  these two databases can therefore fail with an error because of the harness setting, not
  the database. The failure is recorded (`error`, `INCOMPLETE`), never hidden; check S/M
  runs before publishing, or raise `GDBE_QUERY_TIMEOUT_S` for those databases (which also
  raises their per-query k-hop / shortest-path limit).
- **FalkorDB's data volume can be empty right after load.** Redis writes its RDB snapshot on its default save schedule, so the disk figure after load is whatever has been saved by then (often 0).
- **NebulaGraph writes are two statements in one request.** nGQL has no multi-statement transaction.
- **ehgraph: two observations from the smoke run.** They are properties of the image under test; this harness does not work around them.
  - Over **Bolt**, each query costs about 41 ms at p50, against about 0.3 ms for the same operation through the HTTP tools. The Bolt listener does not set `TCP_NODELAY` and writes each Bolt message separately, so the client's delayed ACK (≈40 ms on Linux) stalls every response that spans more than one write.
  - A **Cypher write** (the `MATCH … CREATE` single-write workload) takes about 240 ms on the S graph, against about 1.6 ms for the same write as `graph.upsert`. The cost grows with graph size, which suggests the head view is rebuilt per Cypher commit.
- Latencies are client-side wall clock and include the network loopback.

## Published results

The 2026-12-09 run (amd64 and arm64 hosts, sizes S and M) is in [`results-2026-12-09/`](results-2026-12-09/), with host details and result-specific caveats (client-limited 32-client figures, the arm64 single-client latency floor, durability defaults, samples not committed) in its README. `export_results.sh` copies samples by default; they were removed from that published set for size.
