# Tenant Graph Container PoC: LadybugDB openCypher + DuckDB OLAP + Polars time-series

A stateless warm-pool tenant container. It starts **unclaimed**, is **claimed by exactly one tenant**
by opening that tenant's immutable snapshot directory, serves real **openCypher** (LadybugDB,
`graph.lbdb` opened `read_only=True`), **OLAP SQL** (DuckDB over lazy Parquet views of
`nodes`/`edges`/`history`) and **Polars time-series** (`history.parquet`), and can **hot-swap**
to a newer snapshot version of the same tenant without dropping requests.

## Files

| File | Purpose |
|---|---|
| `app.py` | FastAPI service (`uvicorn app:app --host 0.0.0.0 --port 8080`) |
| `build_snapshot.py` | Simulated 15-minute out-of-band ingestion worker: Parquet -> `graph.lbdb` + `manifest.json` (v1, v2) |
| `test_e2e.py` | End-to-end HTTP test + benchmark client, **Python 3 stdlib only**, writes `e2e_results.json` |
| `Dockerfile`, `.dockerignore` | Slim Python 3.13 image, non-root uid 10001, read-only-root-FS ready, stdlib health check |
| `docker-compose.yml` | Runs the container with snapshots mounted read-only, read-only root FS, `/tmp` tmpfs, 2 GiB / 2 CPU limits |
| `requirements.txt` | Pinned server dependencies (the test client needs none) |

`snapshots/` (built locally, git-ignored) holds e.g. `tenant-m/{v1,v2}/` built from the Size M dataset
(100,009 nodes / 999,954 edges / 1,200,000 history rows).

## Snapshot layout

```
snapshots/<tenant_id>/v<seq>/
  manifest.json      tenant_id, snapshot_version, seq, counts, per-file bytes + sha256
  graph.lbdb         LadybugDB database built with COPY FROM Parquet
  nodes.parquet      id, label, trust_score, updated_at, version
  edges.parquet      src, dst, rel_type, weight, valid_from, version
  history.parquet    entity_id, ts, trust_score, top_factor_id (60 days, 12-hourly, entity_id 0..9999)
```

`tenant_id` and version names must match `^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`. Versions are published
atomically (built in a hidden staging dir, then renamed) and are immutable. Production publishes new,
monotonically increasing versions; `--force` (local dev regeneration only) replaces one, restoring the old
version if the final rename fails.
Files are written `0644` and directories `0755` so the container's non-root user can read them whatever
UID mapping the runtime uses.

## API

| Method & path | Body / params | Behaviour |
|---|---|---|
| `GET /v1/health` (alias `/v1/status`) | | `status` (`idle`/`claiming`/`claimed`/`draining`), `tenant_id`, `snapshot_version`, `snapshot_seq`, `rss_mib`, `peak_rss_mib` (VmHWM), `open_handles`, `active_snapshot_refs` (current + retired-but-open snapshots), `draining`, `retired_snapshots`, `retired_snapshot_refs`, engine versions. `draining` = released, but in-flight requests still hold a retired snapshot. |
| `POST /v1/claim` | `{"tenant_id", "snapshot_version"}` (default `v1`) or `{"tenant_id", "snapshot_dir"}` | Opens LadybugDB read-only, DuckDB Parquet views, Polars lazy scans; returns `claim_latency_ms`, open breakdown, `counts`. **409** if bound to a different tenant, a claim is in progress, or a released snapshot is still draining (even with `ALLOW_TENANT_REUSE=1`); idempotent 200 for the same tenant. |
| `POST /v1/cypher` | `{"query", "params", "max_rows"}` | Read-only openCypher on LadybugDB; returns `columns`, `rows`, `row_count`, `latency_ms`. Writes, `LOAD FROM`, config `CALL x=y`, multiple statements -> 400. |
| `POST /v1/sql` | `{"query", "params", "max_rows"}` | Read-only DuckDB SQL over `nodes`, `edges`, `history`. Non-SELECT, writes, multiple statements, and any file access -> 400. |
| `GET /v1/history/{entity_id}?days=30` | | Polars lazy scan of the last N days of trust-score history (relative to the snapshot's max ts). |
| `POST /v1/reload` | `{"snapshot_version"}` / `{"snapshot_dir"}` (default `v{seq+1}`) | Opens the new snapshot, swaps the pointer under a lock, closes the old handles once in-flight requests release them. Concurrent reload -> 409. |
| `POST /v1/release` | | Closes tenant state and returns to `idle` (testing/ops), or `draining` until in-flight requests on the released snapshot finish. The process stays bound to its first tenant unless `ALLOW_TENANT_REUSE=1`. |

Any query before a claim -> **409**. Snapshot paths must resolve to exactly
`SNAPSHOT_ROOT/<tenant_id>/<version>` (default `SNAPSHOT_ROOT=./snapshots`, `/snapshots` in the image);
anything else (`..`, absolute paths elsewhere, symlinks out, another tenant's dir) -> **400**. The tenant
dir itself must also resolve to `SNAPSHOT_ROOT/<tenant_id>`, so a symlinked tenant dir cannot escape.
`max_rows` is capped at `MAX_ROWS` (default 10000).

### Isolation and safety notes
* One tenant per container process lifetime: a different tenant gets 409 (also after `release`) and the
  container is meant to be destroyed/recycled after idle TTL rather than reused.
* The manifest's `tenant_id` must equal the claiming tenant.
* LadybugDB is opened `read_only=True` (writes fail inside the engine) plus a keyword guard. The guards
  lex strings/comments per language (Cypher `//`, SQL `--`, SQL `$$` quoting) so comment markers
  or quotes cannot hide keywords.
* DuckDB binds the Parquet views with `allowed_directories` limited to the snapshot directory, then sets
  `enable_external_access = false` and `lock_configuration = true`, so user SQL cannot read other files.
* Reload uses reference counting: requests hold a reference to the snapshot they started on, so a swap never
  closes handles that are still in use; the last request out closes them (outside the global lock).
* The API has no authentication: publish the port on loopback only (the compose file does).

### Runtime environment

| Variable | Default | Purpose |
|---|---|---|
| `SNAPSHOT_ROOT` | `/snapshots` (image) | Root of tenant snapshot dirs (may be read-only) |
| `MAX_ROWS` | `10000` | Max rows per Cypher/SQL response |
| `ALLOW_TENANT_REUSE` | `0` | `1` lets a released process be claimed by another tenant (tests only) |
| `DUCKDB_THREADS`, `DUCKDB_MEMORY_LIMIT` | engine default | DuckDB `threads` / `memory_limit` |
| `DUCKDB_TEMP_DIR` | `$TMPDIR/duckdb` | DuckDB spill dir |
| `POLARS_MAX_THREADS` | all cores | Polars thread pool size |
| `LADYBUG_BUFFER_POOL_MB` | engine default | LadybugDB `buffer_pool_size` (kuzu-compatible kwarg) |

The image sets `HOME=/tmp`, `TMPDIR=/tmp`, `POLARS_TEMP_DIR=/tmp/polars`, `XDG_CACHE_HOME=/tmp/.cache`,
`PYTHONDONTWRITEBYTECODE=1`, `PYTHONUNBUFFERED=1`, so nothing writes outside `/tmp` and the container
runs with `--read-only --tmpfs /tmp`. Spill to `/tmp` counts against the tmpfs size and the memory limit.

## Run locally (no container)

```bash
uv venv --python 3.13 .venv
uv pip install --python .venv/bin/python -r requirements.txt
.venv/bin/python build_snapshot.py --src /path/to/dataset/M --tenant tenant-m --versions 2
SNAPSHOT_ROOT=$PWD/snapshots .venv/bin/uvicorn app:app --host 127.0.0.1 --port 8080
# in another shell (any python3, no packages needed)
python3 test_e2e.py --base-url http://127.0.0.1:8080 --runtime local-uvicorn
```

## Rootless Podman on Linux amd64 (MS-A2 / AMD box)

Build natively on the amd64 host (no cross-compiling from the Mac):

```bash
# --format docker keeps the HEALTHCHECK (the OCI image format drops it)
podman build --format docker -t tenant-graph-poc:0.1.0 .
```

### Build snapshots in a throwaway container

Under rootless Podman, container uid 0 is your host user, so run the builder as `--user 0` to write
into a host directory you own. The resulting files are `0644`/`0755`, readable by uid 10001 in the
serving container. (`z` is the SELinux relabel option; harmless where SELinux is off.)

```bash
mkdir -p snapshots
podman run --rm --user 0 \
  -v /path/to/dataset/M:/data:ro,z -v "$PWD/snapshots:/snapshots:z" \
  tenant-graph-poc:0.1.0 python build_snapshot.py --src /data --out /snapshots --tenant tenant-m
# Docker (rootful): add --user "$(id -u):$(id -g)" instead of --user 0
```

### Serve and test

```bash
podman run -d --name tenant-graph-poc -p 127.0.0.1:18080:8080 \
  --read-only --tmpfs /tmp:rw,size=512m,mode=1777 \
  -v "$PWD/snapshots:/snapshots:ro,z" \
  --cap-drop ALL --security-opt no-new-privileges --memory 2g --cpus 2 \
  -e POLARS_MAX_THREADS=2 -e DUCKDB_THREADS=2 \
  tenant-graph-poc:0.1.0

python3 test_e2e.py --base-url http://127.0.0.1:18080 --runtime podman --out e2e_results.json
podman rm -f tenant-graph-poc
```

`test_e2e.py` refers to snapshots by version (`--v1`, `--v2`) or by paths relative to the server's
`SNAPSHOT_ROOT`; the absolute-path reload tests use the root the server reports in `/v1/health`
(`/snapshots` in the container), never a host path. So it only needs the snapshots to exist under the
container's `/snapshots`. It expects an idle container (fresh, or released by a previous run of the same
tenant: the test ends with `POST /v1/release`); use `--release-first` after an interrupted run. It assumes
`ALLOW_TENANT_REUSE` is unset. Besides the benchmarks it checks 409s (before claim, other tenant, after
release), 400s (path traversal on claim and reload, write/file-access guards), 404 (unknown version),
422s (invalid params), response fields, `max_rows` truncation, and fd/ref counts after reloads.
Server-side RSS is in `rss_mib` (idle / after claim / around reload / after release, plus `peak_vm_hwm`)
of the JSON report, and `GET /v1/health` returns it live. Environment defaults: `BASE_URL` (`--base-url`),
`RESULTS_OUT` (`--out`, default `./e2e_results.json`), `RUNTIME` (`--runtime`). Exit code 0 only if every
check passed.

## Measured results: MS-A2, amd64, rootless Podman (2026-12-18)

Host: MS-A2 (AMD Ryzen 9 9955HX), Linux amd64 (`Linux-7.0.0-44-generic-x86_64-with-glibc2.39`),
rootless Podman, image built natively on the host. Dataset: tenant `tenant-m`, Size M
(100,009 nodes / 999,954 edges / 1,200,000 history rows). Engines: LadybugDB 0.23.1, DuckDB 2.0.1,
Polars 2.2.0. All numbers below are copied from the run's JSON reports (`container_meta_ms_a2.json`,
`snapshot_build.json`, `e2e_results_ms_a2.json`).

### Container image and start-up

| | |
|---|---|
| Image | `localhost/ehgraph-tenant-poc:20261218` (ID `b336d80d1120`), linux/amd64 |
| Run flags | `--memory=2g --cpus=2 --read-only --tmpfs /tmp:rw,size=512m,mode=1777 --cap-drop ALL --security-opt no-new-privileges -v snapshots:/snapshots:ro` |
| Image size | 626,413,870 bytes = 626.4 MB (597.4 MiB) |
| Cold start to `GET /v1/health` 200 OK | 564 ms |
| `test_e2e.py` exit code | 0 |

### Snapshot build (inside a throwaway container)

| Version | LadybugDB build | Total publish | Bundle size |
|---|---|---|---|
| v1 | 841.55 ms | 880.2 ms | 63.344 MB |
| v2 | 802.55 ms | 838.28 ms | 63.344 MB |

Per-file sizes (both versions): `graph.lbdb` 46.993 MB, `edges.parquet` 10.449 MB,
`history.parquet` 4.742 MB, `nodes.parquet` 1.16 MB.

### Claim and zero-downtime reload

| | Total | LadybugDB open | DuckDB views | Polars lazy | Total open (total_open_ms) | HTTP end-to-end |
|---|---|---|---|---|---|---|
| Claim v1 | 25.726 ms | 5.667 ms | 16.105 ms | 3.734 ms | 25.561 ms | 26.552 ms |
| Reload v1 -> v2 | 63.88 ms | 4.866 ms | 56.151 ms | 1.579 ms | 63.024 ms | 64.958 ms |

During the reload, 1307 concurrent requests ran with **0 errors** (707 served by v1, 600 by v2).
2 requests still held v1 at the swap, so its handles were closed once they finished
(`deferred_until_inflight_requests_finished`).

### Memory

| Point | RSS (MiB) |
|---|---|
| Idle (unclaimed) | 95.2 |
| After claim v1 | 165.66 |
| Before reload (under load) | 371.64 |
| After reload to v2 | 295.08 |
| After further reloads | 240.36 |
| After release / final | 240.0 |
| Peak (VmHWM) | 376.39 |

cgroup `memory.peak`: 294,887,424 bytes (281.23 MiB), against the 2 GiB limit.

### Same-host HTTP latency to the container (20 runs each)

| Endpoint / query | HTTP p50 | HTTP p99 | Engine p50 | Engine p99 |
|---|---|---|---|---|
| Cypher 1-hop neighborhood | 0.419 ms | 0.533 ms | 0.069 ms | 0.106 ms |
| Cypher 2-hop distinct | 1.851 ms | 2.568 ms | 1.349 ms | 2.015 ms |
| Cypher depth-6 shortest path (found 19/20) | 0.808 ms | 1.804 ms | 0.417 ms | 1.38 ms |
| Cypher filtered 2-hop aggregation | 2.29 ms | 4.557 ms | 1.708 ms | 3.904 ms |
| DuckDB SQL 30-day top entities by trust | 10.559 ms | 10.975 ms | 9.77 ms | 9.974 ms |
| Polars 30-day trust series (`/v1/history`) | 1.628 ms | 2.0 ms | 1.131 ms | 1.433 ms |

HTTP figures are measured by the client on the same host (one connection per request); engine
figures are the server-reported `latency_ms`.

**Checks: 103 / 103 passed** (no failed checks, no request errors).

## Run with Docker / Podman Compose

```bash
python3 build_snapshot.py --src /path/to/dataset/M      # or the throwaway-container build above
HOST_PORT=18080 docker compose up --build -d            # or: podman compose up --build -d
python3 test_e2e.py --base-url http://127.0.0.1:18080 --runtime docker   # podman compose: --runtime podman
docker compose down                                     # or: podman compose down
```

`SNAPSHOT_HOST_DIR` overrides the host snapshot directory (default `./snapshots`).
