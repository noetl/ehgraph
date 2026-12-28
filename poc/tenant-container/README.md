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
| `s3pull.py` | S3 / object-store snapshot puller (`SNAPSHOT_SOURCE=s3`): SigV4 signer, endpoint policy, manifest-verified download into a private cache, **stdlib only** |
| `upload_snapshot.py` | Uploads a local snapshot version (data files first, `manifest.json` last) and the negative test fixtures, **stdlib only** |
| `test_e2e.py` | End-to-end HTTP test + benchmark client, **Python 3 stdlib only**, writes `e2e_results.json` (`--snapshot-source local\|s3`) |
| `test_s3pull.py` | `unittest` suite for `s3pull.py` (SigV4 test vectors, in-process fake S3), **stdlib only** |
| `Dockerfile`, `.dockerignore` | Slim Python 3.13 image, non-root uid 10001, read-only-root-FS ready, stdlib health check |
| `docker-compose.yml` | Runs the container with snapshots mounted read-only, read-only root FS, `/tmp` tmpfs, 2 GiB / 2 CPU limits |
| `requirements.txt` | Pinned server dependencies (the test client needs none) |
| `router.py` | Warm-pool router in front of a pool of `app.py` containers ([below](#warm-pool-router)) |
| `test_router.py` | Router unit + integration tests (stdlib `unittest`, fake backends, no containers) |
| `test_router_e2e.py` | Router E2E + benchmark client against real containers, **stdlib only** |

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
| `GET /v1/health` (alias `/v1/status`) | | `status` (`idle`/`claiming`/`claimed`/`draining`), `tenant_id`, `snapshot_version`, `snapshot_seq`, `rss_mib`, `peak_rss_mib` (VmHWM), `open_handles`, `active_snapshot_refs` (current + retired-but-open snapshots), `draining`, `retired_snapshots`, `retired_snapshot_refs`, `snapshot_source` (`local`/`s3`), `cache_bytes` (s3 mode: bytes in the snapshot cache, else `null`), engine versions. `draining` = released, but in-flight requests still hold a retired snapshot. |
| `POST /v1/claim` | `{"tenant_id", "snapshot_version"}` (default `v1`) or `{"tenant_id", "snapshot_dir"}`; s3 mode: `{"tenant_id", "snapshot_version", "manifest_sha256"?}` | Opens LadybugDB read-only, DuckDB Parquet views, Polars lazy scans; returns `claim_latency_ms`, open breakdown, `counts` (s3 mode also `snapshot_source` and `fetch`). **409** if bound to a different tenant, a claim is in progress, or a released snapshot is still draining (even with `ALLOW_TENANT_REUSE=1`); idempotent 200 for the same tenant. |
| `POST /v1/cypher` | `{"query", "params", "max_rows"}` | Read-only openCypher on LadybugDB; returns `columns`, `rows`, `row_count`, `latency_ms`. Writes, `LOAD FROM`, config `CALL x=y`, multiple statements -> 400. |
| `POST /v1/sql` | `{"query", "params", "max_rows"}` | Read-only DuckDB SQL over `nodes`, `edges`, `history`. Non-SELECT, writes, multiple statements, and any file access -> 400. |
| `GET /v1/history/{entity_id}?days=30` | | Polars lazy scan of the last N days of trust-score history (relative to the snapshot's max ts). |
| `POST /v1/reload` | `{"snapshot_version"}` / `{"snapshot_dir"}` (default `v{seq+1}`); s3 mode: `{"snapshot_version"?, "manifest_sha256"?}` | Opens the new snapshot, swaps the pointer under a lock, closes the old handles once in-flight requests release them. Concurrent reload -> 409. A failed reload (any 4xx/5xx) leaves the current snapshot serving. |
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
| `SNAPSHOT_SOURCE` | `local` | `local`: open snapshots in place under `SNAPSHOT_ROOT`; `s3`: pull them from an object store first (see below) |
| `SNAPSHOT_CACHE_DIR` | `$TMPDIR/snapcache` | s3 mode: private download cache (wiped at start-up); mount a tmpfs at `/cache` and point this at it. Must be an absolute, dedicated subdirectory: `/`, `/tmp`, `/var`, `/etc`, `/app`, `/home`, `/Users`, the home or temp dir itself, a symlink, or a path under a non-root-owned symlink are refused at start-up |

The image sets `HOME=/tmp`, `TMPDIR=/tmp`, `POLARS_TEMP_DIR=/tmp/polars`, `XDG_CACHE_HOME=/tmp/.cache`,
`PYTHONDONTWRITEBYTECODE=1`, `PYTHONUNBUFFERED=1`, so nothing writes outside `/tmp` and the container
runs with `--read-only --tmpfs /tmp`. Spill to `/tmp` counts against the tmpfs size and the memory limit.

## S3 / object-store snapshot source

With `SNAPSHOT_SOURCE=s3` the container needs no snapshot mount. `POST /v1/claim` and `POST /v1/reload`
download the requested version from an S3-compatible store (AWS S3, MinIO, ...) with path-style addressing,

```
<S3_ENDPOINT>/<S3_BUCKET>/<S3_PREFIX>/<tenant_id>/<version>/{manifest.json, graph.lbdb, nodes.parquet, edges.parquet, history.parquet}
```

verify it, and open it from `SNAPSHOT_CACHE_DIR/<tenant_id>/<version>/` exactly like a local snapshot.
`s3pull.py` is standard-library only (no boto3): a minimal SigV4 signer (checked against the AWS
test vectors) over `http.client`.

| Variable | Default | Purpose |
|---|---|---|
| `S3_ENDPOINT` (alias `S3_ENDPOINT_URL`) | required | `https://host[:port]`, no path/userinfo/query/fragment |
| `S3_BUCKET` | required | Bucket name |
| `S3_PREFIX` | `snapshots` | Key prefix before `<tenant_id>/<version>/` (may be empty) |
| `S3_REGION` | `us-east-1` | SigV4 signing region |
| `S3_CA_FILE` | system CAs | PEM bundle that *replaces* the system CAs (private CA, local MinIO with TLS) |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | required (token optional) | Credentials; each also as `*_FILE` (path to a secret file, preferred) |
| `S3_ALLOW_HTTP` | `0` | `1` allows a plain `http://` endpoint (local tests only) |
| `S3_ALLOW_PRIVATE_ENDPOINT` | `0` | `1` allows an endpoint that resolves to a loopback/private/link-local address (local MinIO) |
| `S3_MAX_MANIFEST_BYTES` / `S3_MAX_FILE_BYTES` / `S3_MAX_BUNDLE_BYTES` | 1 MiB / 2 GiB / 4 GiB | Size limits, checked before anything is downloaded |
| `S3_CONNECT_TIMEOUT` / `S3_READ_TIMEOUT` / `S3_FETCH_DEADLINE` | 5 s / 30 s / 300 s | Per connect, per socket read, whole pull (a hard bound: each read is clamped to the time left and the socket is shut down at the deadline, so a trickling peer cannot stretch it) |
| `S3_RETRIES` | `2` | Retries (short backoff) on connection errors, truncated transfers, HTTP 500/503 only; must be 0..5 (anything else is a 503 config error) |

### How a pull works

1. Tenant id and version are validated, and the tenant binding / 409 locks are enforced, **before** any
   network call. `snapshot_dir` is refused with 400 in s3 mode.
2. **Cache hit** if `<cache>/<tenant>/<version>/` holds `manifest.json`, the four data files and a
   `.verified` marker, all regular files (no symlinks), the marker equals `sha256(manifest.json)` (and
   the requested `manifest_sha256`, if given), and every data file's size **and sha256** match the
   manifest (re-hashed on each hit; a corrupt entry is a miss: re-fetched, or 409 while in use).
3. Otherwise `manifest.json` is fetched (capped at `S3_MAX_MANIFEST_BYTES`), checked against the optional
   `manifest_sha256` pin, and validated strictly: `tenant_id` and `snapshot_version` equal the request,
   integer `seq`, `files` has exactly the keys `graph`/`nodes`/`edges`/`history` with the fixed names
   `graph.lbdb`/`nodes.parquet`/`edges.parquet`/`history.parquet`, non-negative integer `bytes` within the
   limits and lowercase-hex `sha256`; free cache space is checked. Nothing is created under the cache
   dir before this point, and a failed pull removes the tenant dir again if it is empty. Error
   messages never echo the foreign manifest's `tenant_id` (just "manifest tenant_id mismatch").
4. Each file is streamed into a private staging dir `<cache>/<tenant>/.<version>.part-<random>` (0700),
   opened `O_EXCL|O_NOFOLLOW` (0600), with `Content-Length`, byte count and sha256 checked on the fly
   (the transfer is aborted as soon as it exceeds the declared size). Then `manifest.json` and `.verified`
   are written, files are made 0400 and the dir is renamed into place atomically. No archives are
   extracted.
5. On any error the staging dir is removed and the request fails with a typed status: 400 (bad
   request), 404 (no such snapshot), 409 (cached version in use with different content), 413
   (size limit), 422 (manifest invalid / wrong tenant or version / integrity), 502 (upstream:
   redirect, 403, 5xx after retries, TLS), 503 (misconfigured), 504 (timeout / deadline),
   507 (cache full). A failed reload keeps the current snapshot serving.

Claim/reload responses add `snapshot_source` and
`fetch: {cache_hit, bytes, files, fetch_ms, verify_ms, manifest_sha256, object}`; `GET /v1/health`
reports `cache_bytes`. A cached version dir is deleted when the last snapshot using it is closed, i.e.
after a reload or release *and* after the last in-flight request on it finishes (a reload to the
version already being served shares the dir and keeps it). After release, `cache_bytes` returns to 0.
The dir is renamed aside under the state lock before it is deleted; if that rename fails it is never
deleted in place (that could race a new claim of the same version) but retried on the next
release, and wiped at the next start-up. An idempotent `POST /v1/claim` (same tenant, already
claimed) with a `manifest_sha256` that differs from the active snapshot's returns 409.

### Security model

* **Endpoint policy**: https only unless `S3_ALLOW_HTTP=1`. The host is resolved per request and *every*
  address must be public unicast: loopback, RFC 1918/ULA, CGNAT, link-local, multicast, unspecified,
  reserved and the cloud metadata address (`169.254.169.254`, `fd00:ec2::254`) are refused unless
  `S3_ALLOW_PRIVATE_ENDPOINT=1`. The connection goes to the checked address (no second DNS lookup); TLS
  verifies the endpoint hostname (`ssl.create_default_context()`, TLS 1.2+).
* **No redirects, no proxies**: `http.client` is used directly, a 3xx is an error (502), and
  `HTTP_PROXY`/`HTTPS_PROXY` are ignored.
* **Credentials** are only used to sign requests; they, request headers and the endpoint URL never appear
  in logs, error messages or responses. Prefer `AWS_*_FILE` secret files (or a read-only, least-privilege
  key limited to `s3:GetObject` on the snapshot prefix) over plain env vars.
* **Integrity**: every byte served comes from a file whose size and sha256 matched a strictly validated
  manifest for exactly the requested tenant and version; pin `manifest_sha256` to make a claim
  independent of what the bucket says. The cache dir is private (0700) and wiped at start-up.
* **Cache mount**: use a dedicated tmpfs, e.g. `--tmpfs /cache:rw,size=1g,mode=0700,uid=10001,gid=10001`
  with `-e SNAPSHOT_CACHE_DIR=/cache` (size it for the largest bundle plus a reload: two versions can be
  cached at once). It counts against the memory limit, like `/tmp`.

### Local MinIO test flow

Throwaway credentials for a local MinIO only (never reuse real ones):

```bash
# 1. MinIO on loopback (any S3-compatible server works)
podman run -d --name minio -p 127.0.0.1:9000:9000 \
  -e MINIO_ROOT_USER=minio-local -e MINIO_ROOT_PASSWORD=minio-local-secret \
  quay.io/minio/minio server /data

# 2. upload v1, v2 and the negative fixtures (v-corrupt, v-wrongtenant, v-huge)
export S3_ENDPOINT=http://127.0.0.1:9000 S3_ALLOW_HTTP=1 S3_ALLOW_PRIVATE_ENDPOINT=1 \
       S3_BUCKET=tenant-snapshots AWS_ACCESS_KEY_ID=minio-local AWS_SECRET_ACCESS_KEY=minio-local-secret
python3 upload_snapshot.py snapshots/tenant-m/v1 snapshots/tenant-m/v2 --create-bucket --upload-negative-fixtures
#    published versions are immutable: a re-run refuses (nothing is written) if any target version's
#    manifest.json already exists, and every PUT is create-only (If-None-Match: *), so a concurrent
#    publisher's object is refused with 412 rather than replaced (an interrupted earlier upload is
#    refused the same way); add --force only to re-seed a throwaway local bucket

# 3a. serve without a container
SNAPSHOT_SOURCE=s3 SNAPSHOT_CACHE_DIR=/tmp/snapcache .venv/bin/uvicorn app:app --host 127.0.0.1 --port 8080
# 3b. or in the container (host networking so it can reach MinIO on loopback)
podman run -d --name tenant-graph-poc --network host \
  --read-only --tmpfs /tmp:rw,size=512m,mode=1777 \
  --tmpfs /cache:rw,size=1g,mode=0700,uid=10001,gid=10001 \
  -e SNAPSHOT_SOURCE=s3 -e SNAPSHOT_CACHE_DIR=/cache \
  -e S3_ENDPOINT -e S3_ALLOW_HTTP -e S3_ALLOW_PRIVATE_ENDPOINT -e S3_BUCKET \
  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY \
  --cap-drop ALL --security-opt no-new-privileges --memory 2g --cpus 2 \
  tenant-graph-poc:0.1.0

# 4. full e2e suite + S3 checks
python3 test_e2e.py --base-url http://127.0.0.1:8080 --snapshot-source s3 --runtime podman --out e2e_results_s3.json

# unit tests (no network, no MinIO needed)
python3 -m unittest -v test_s3pull
```

In s3 mode `test_e2e.py` runs every local-mode check (the `snapshot_dir` reload forms become
`snapshot_version` reloads, one pinned with `manifest_sha256`) plus: cold claim with `cache_hit=false`,
`snapshot_dir` -> 400, bad/wrong `manifest_sha256` -> 400/422, `v-corrupt` -> 422, `v-wrongtenant` -> 422,
`v-huge` -> 413 and `v999` -> 404 (on claim and/or reload, with the container still serving its valid
snapshot), no staging leftovers in the cache, a same-version reload served from the cache, and
`cache_bytes == 0` after release.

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

## Warm-pool router

`router.py` sits in front of N warm, unclaimed `app.py` containers ("slots"). It assigns a tenant to a
free slot, gives the caller a **lease token** for it, and proxies that tenant's queries only to its own
container, and only for requests that carry the token. It needs FastAPI, Uvicorn and Pydantic from
`requirements.txt` plus the standard library, and it never imports the engines. Run it as **one
process**: the pool state is held in memory, so never use `--workers > 1`.

### Authentication

There are three kinds of token. The router keeps only their SHA-256 digests (it hashes them at
startup and keeps a copy of its config with every plaintext token removed), compares them with
`hmac.compare_digest` on fixed-length digests, and never logs them or puts them in a response or
error message. `create_app(config=...)` builds the router right away, so the app and its lifespan
never hold the caller's config with the plaintext tokens.

Configured claim and admin tokens must be **32 to 512 characters** long, with no whitespace or
control characters. 32 hex characters is 128 bits, which is `openssl rand -hex 16`;
`openssl rand -hex 32` (64 characters) is recommended. A shorter token is a startup error, so a weak
or guessable token cannot be configured by mistake.

* **Claim tokens** (`POST /v1/claim`, `Authorization: Bearer <claim token>`). Claims **fail closed**:
  the router refuses to start unless at least one claim token is configured.
  * `ROUTER_CLAIM_TOKENS` is a JSON object that maps each token to the tenant ids it may claim, or
    `["*"]` for all tenants. Example:
    `{"<acme token>": ["acme"], "<shop token>": ["shop-eu", "shop-us"], "<control-plane token>": ["*"]}`
    (each `<... token>` is a 32+ character secret, for example from `openssl rand -hex 32`).
    Every configured token is compared on every claim (no early exit), so timing does not reveal
    which token matched.
  * `ROUTER_CLAIM_TOKEN` is a single control-plane token for all tenants. It is the same as
    `{"<token>": ["*"]}` and can be combined with `ROUTER_CLAIM_TOKENS`.
  * A missing, malformed or unknown token gets **401** with `WWW-Authenticate: Bearer`, before the
    body is read. A valid token used for a tenant outside its scope gets **403**, and no slot is
    reserved.
  * Dev-only opt-in: `ROUTER_ALLOW_UNAUTHENTICATED_CLAIM=1` allows claims with no token, but only
    when `ROUTER_HOST` is loopback (otherwise the router refuses to start), and each claim must
    come from a loopback client address (otherwise 401). Never use it on a shared host.
* **Lease tokens** (all `/v1/tenants/{t}/...` calls, `Authorization: Bearer <lease_token>`). Each
  claim returns a new `secrets.token_urlsafe(32)` lease token. A claim token is never a lease token,
  and a lease token is never a claim token.
* **Admin token** (`GET /v1/pool`, `Authorization: Bearer $ROUTER_ADMIN_TOKEN`). If
  `ROUTER_ADMIN_TOKEN` is unset, `/v1/pool` is disabled (403).

Lease authentication always runs **before** any validation of the path, query or body. A missing
token, a wrong token, another tenant's token, an unclaimed tenant, and a tenant id that is not a
valid name all get the same **401** with the same body, even when `entity_id`, `days`, `limit` or
the JSON body are also invalid. So an unauthenticated caller can neither probe the validation rules
(no 422/400/413) nor learn whether some other tenant is claimed.

### Transport: TLS for any non-loopback listener

All three token kinds travel in plain `Authorization` / `X-Lease-Token` headers. So the router
**refuses to start** on a non-loopback `ROUTER_HOST` over plaintext HTTP. Loopback means exactly
`127.0.0.1`, `::1` or `localhost` (IP literals are normalized, so `[::1]` also counts). Any other
address is refused, for example `0.0.0.0`, `::`, a LAN IP, a DNS name, other `127.x` addresses or
IPv4-mapped IPv6. A non-loopback listener needs one of these:

* **TLS in the router.** Set `ROUTER_SSL_CERTFILE` and `ROUTER_SSL_KEYFILE`. They must be set
  together; only one of them is a startup error. `python router.py` passes them to uvicorn. Under
  `uvicorn router:app`, pass the same files as `--ssl-certfile` / `--ssl-keyfile`, and set
  `ROUTER_HOST` to your `--host`. The router validates its config, not uvicorn's flags.
* **A TLS-terminating proxy.** Set `ROUTER_BEHIND_TLS_PROXY=1` (or `behind_tls_proxy=True`) when a
  reverse proxy terminates TLS and is the only way to reach the listener. This is your explicit
  promise that no client can reach the plaintext port directly, for example because a firewall or
  network policy blocks it.

```bash
ROUTER_HOST=0.0.0.0 ROUTER_SSL_CERTFILE=/etc/router/tls.crt ROUTER_SSL_KEYFILE=/etc/router/tls.key \
  ROUTER_CLAIM_TOKEN=$(openssl rand -hex 32) ROUTER_BACKENDS=http://127.0.0.1:18081 .venv/bin/python router.py
```

### API

| Method & path | Auth | Behaviour |
|---|---|---|
| `GET /v1/health` (alias `/v1/status`) | none | `status` (`ok` / `busy` / `down`, 503 when every slot is retired), `pool_size`, `free`, slot counts by state. Never includes backend URLs or tenant ids. |
| `GET /v1/pool` | admin token | Per-slot `state`, `generation`, `tenant_id`, `snapshot_version`, `inflight`, `idle_s`, `health_failures`, `request_failures`, `recycles`, redacted `last_error`. The top-level counts/status and the per-slot rows come from one consistent snapshot. **403** if `ROUTER_ADMIN_TOKEN` is unset or the token is wrong. |
| `POST /v1/claim` | claim token for that `tenant_id` | `{"tenant_id", "snapshot_version"}` (default `v1`) -> upstream claim JSON (minus `snapshot_dir`/`pid`) + `lease_token`, `router_latency_ms`, `backend_claim_http_ms`. `snapshot_dir` -> **400**. Names are checked against `app.py`'s `NAME_RE` (full match, so no trailing newline or control characters) before a slot is reserved. No free slot -> **503** + `Retry-After: 1`. Tenant already claimed -> **409** and the lease token is never handed out again, unless the request carries that tenant's lease in `X-Lease-Token` (or as the Bearer token in the unauthenticated dev mode): then an idempotent 200 without a new token, and 409 if the version differs. A backend claim answer that fails verification -> **502** and the slot is quarantined (see below). |
| `POST /v1/tenants/{t}/cypher`, `/sql` | lease token | `{"query", "params", "max_rows"}`, proxied to the tenant's container. **429** + `Retry-After: 1` when the slot already has `ROUTER_MAX_INFLIGHT_PER_SLOT` requests in flight. |
| `GET /v1/tenants/{t}/history/{entity_id}` | lease token | `entity_id` int64, `days` 1..3650 (default 30), `limit` 1..100000 (default 1000), validated after the lease check (422 if invalid). 429 as above. |
| `POST /v1/tenants/{t}/reload` | lease token | `{"snapshot_version"}` only (`snapshot_dir` -> 400). The result is verified like a claim (502 + quarantine on mismatch). A second reload on the same slot while one is running -> **409**. 429 as above. |
| `POST /v1/tenants/{t}/release` | lease token | Drains, releases and recycles the slot. Returns `slot`: `free` / `recycling` / `quarantined`. |

### Slot lifecycle and isolation

```
STARTING -> FREE -> CLAIMING -> BOUND -> DRAINING -> FREE                    (ROUTER_ALLOW_REUSE=1)
                                                  -> RECYCLING -> STARTING   (default: fresh container)
                                                               -> RETIRED    (static backend, no replace)
any -> QUARANTINED -> RECYCLING -> ...   (failed health, query/reload failures, claim/reload mismatch)
```

* **Claim.** A FREE slot is reserved under the lock. Before the claim, the backend must report
  `idle` with `tenant_id=null`, and also `bound_tenant=null` unless reuse is allowed. A backend
  200 is accepted only if **both** of these hold, in every mode (including `ROUTER_ALLOW_REUSE=1`):
  * the claim response is a JSON object with `status="claimed"`, `tenant_id` = the requested
    tenant, `snapshot_version` = the **requested** version, and no `already_claimed`;
  * a follow-up `GET /v1/health` reports `status="claimed"`, and `tenant_id`, `bound_tenant` and
    `snapshot_version` all match the request.

  Anything else, including a malformed body, a non-200 2xx/3xx or a failed health call, means
  502 `backend claim verification failed` and a quarantined slot. The lease token is never minted.
  A backend 4xx (for example an unknown snapshot) returns the slot to FREE only if it re-checks
  idle and unbound. A backend 409, 5xx or timeout quarantines the slot. For a 409 or a failed
  pre-check, the claim is retried on another slot: each slot is tried at most once per claim, so a
  slot that recovers to FREE right away is not picked again ahead of untried free slots. Once every
  free slot has been tried, the claim gets 503 + `Retry-After: 1`.
* **Reload.** The reload response must be a JSON object with `status="claimed"`, the lease's
  `tenant_id`, and a valid `snapshot_version` equal to the requested one (when one was given).
  A follow-up `/v1/health` must then show that tenant claimed and bound at that version. Any
  mismatch means 502, a quarantined slot and a revoked lease. Only one reload per slot runs at a
  time, so the health check cannot be confused by a concurrent reload.
* **Query/reload failures.** Each proxied call (cypher, sql, history, reload) that ends in a backend
  5xx or a transport error (connect/read timeout, reset, oversized response) adds 1 to the slot's
  `request_failures`. Any non-5xx answer resets it to 0, a 4xx included. After
  `ROUTER_MAX_BACKEND_FAILURES` failures in a row (default 3), the slot is quarantined: the lease
  is revoked (401) and the slot is recycled. A failed reload does not wait for that count (see the
  next item). Reaper `/v1/health` probes have their own counter
  (`health_failures`, `ROUTER_UNHEALTHY_THRESHOLD`) and never reset `request_failures`, so a
  backend whose `/v1/health` still answers 200 while its queries fail is quarantined anyway.
* **Reload failures with an unknown outcome.** `app.py` swaps its active snapshot before it sends
  the reload response, so a reload that ends in a backend 5xx or a transport error (timeout,
  dropped connection) may already have switched the backend to the new version. The router then
  cannot know which version the slot serves, so it quarantines the slot on that **first** failure,
  whatever `ROUTER_MAX_BACKEND_FAILURES` is: the lease is revoked (later queries get 401) and the
  slot is recycled. A clean 4xx (404 unknown version, 409, 422) means the backend did not swap: the
  error is passed through and the binding stays valid.
* **Concurrency.** Each slot allows at most `ROUTER_MAX_INFLIGHT_PER_SLOT` (default 8) proxied
  requests at once. Past that, the router answers 429 + `Retry-After: 1` without contacting the
  backend. Blocking backend I/O for tenant traffic runs on a dedicated, bounded thread pool
  (`ROUTER_PROXY_WORKERS`, default 32). `/v1/health`, `/v1/status` and `/v1/pool` are answered on
  the event loop, and claim and release use Starlette's own worker pool, so slow tenant queries
  cannot starve the control plane.
* **Release / idle reaper.** `BOUND -> DRAINING` clears the lease and the tenant mapping, so new
  requests get 401 at once. The router then waits up to `ROUTER_DRAIN_TIMEOUT_S` for in-flight
  requests, calls backend `POST /v1/release`, and polls `/v1/health` until it reports `idle`, not
  draining, with `active_snapshot_refs=0`. If in-flight requests (running or still queued in the
  proxy pool) do not finish within that timeout, the lease stays revoked and the slot goes to
  QUARANTINED, not FREE and not recycled. A slot is **never** made FREE, and its backend is never
  replaced (Podman reuses the same host and port), while any accepted request of an earlier binding
  is pending; the reaper recovers it once its in-flight count is zero. In addition every proxied job
  re-checks under the pool lock, right before its backend call, that the slot is still BOUND at the
  lease's generation, and otherwise answers 401 without contacting any backend. A stale request of
  tenant A can therefore never reach a backend later assigned to tenant B.
* **Idle checks are strict.** A backend counts as idle only if its `/v1/health` has `status="idle"`,
  `tenant_id=null`, `draining` the boolean `false`, `active_snapshot_refs` the integer `0` (no
  `0.0`, `0.5` or booleans) and a `bound_tenant` key (null unless reuse is allowed). Missing fields
  fail closed. `app.py` always sends all of them.
* **Strict JSON.** Backend JSON is parsed strictly: `NaN`, `Infinity`, `-Infinity`, overflowing
  numbers such as `1e999` and absurdly deep nesting are rejected. A claim or reload success must also
  serialize as strict JSON **before** the slot is bound and a lease minted (claim) or the active
  version updated (reload); otherwise 502 and a quarantined slot. The check renders the body the
  way the response will be rendered (`ensure_ascii=False`, UTF-8), so a string with an unpaired
  surrogate such as `"\ud800"` is also rejected before the commit instead of failing afterwards.
* **Recycling.** With the default `ROUTER_ALLOW_REUSE=0`, a released slot is **never** given back
  without a recycle. The Podman driver destroys the used container and starts a fresh, unbound one
  under the same name and port, then verifies it. The static driver retires the slot unless it has
  a replace hook (which must return a loopback backend). A quarantined static backend goes back to
  FREE only if it proves it was never bound.
* **Podman ownership.** Every container the router starts carries the labels
  `ehgraph.router.managed=true`, `ehgraph.router.pool=<ROUTER_PODMAN_NAME_PREFIX>` and
  `ehgraph.router.slot=<i>`. Before it removes anything (at startup, on a recycle or at shutdown),
  the router runs `podman container inspect` and checks all three labels. It then removes the
  container by the 64-hex **ID** that inspect returned, never by name, so a container that later
  takes over the name is not touched. A container with a slot's name but without matching labels,
  or with inspect output it cannot verify, is **never removed**: startup refuses to run, a recycle
  quarantines the slot, and shutdown leaves it in place and logs a warning.
* **Shutdown.** First the router stops accepting lifecycle work: no new background tasks, and no
  recycle may start a `podman rm`/`podman run`. Then it stops the reaper and **waits for the reaper
  thread to exit**. The reaper checks for shutdown before every slot probe, so this wait lasts at
  most one in-flight health probe, not a full pass over the pool. Then it cancels queued tasks,
  **waits** for running recycle tasks and any in-flight driver operation, and only then runs the
  driver's cleanup (`ROUTER_PODMAN_CLEANUP`). Cleanup therefore never races a recycle.
* **Generations.** Every transition bumps a monotonic per-slot `generation`. Background work (health
  probes, drains, recycles) changes a slot only if its generation is unchanged, so a late callback
  cannot act on a slot that has since been reassigned (no ABA). Backend I/O never runs under the pool
  lock.
* **Loopback-only backends.** `app.py` speaks unauthenticated plaintext HTTP and has no server
  identity, so backend URLs must be exactly `http://<127.0.0.1 | ::1 | localhost>:<port>`, with no
  userinfo, path, query or fragment. Any other host (a DNS name, a LAN IP, `0.0.0.0`, other
  `127.x` addresses, IPv4-mapped IPv6) is rejected at startup. `ROUTER_ALLOWED_BACKEND_HOSTS` has
  been removed, and setting it is a startup error. Non-loopback backends would need mTLS and
  per-slot backend authentication, which this PoC does not implement.
* **Proxy hygiene.** The client is stdlib `http.client`: no redirects, proxy env vars ignored,
  connect/read timeouts, and a response size cap. Request bodies are capped at 1 MiB. Only the
  router's own headers reach a backend; client `Authorization`, `Host`, cookies and hop-by-hop
  headers are dropped. 5xx becomes a generic 502.
* **Redaction.** Error messages returned to clients (backend 4xx text, validation errors) and the
  `last_error` stored per slot have these removed: URLs, `host:port` pairs (IPv4, `[IPv6]`,
  `localhost` and DNS names such as `pool-1.internal:8080` or `db:5432`), managed container names
  `<ROUTER_PODMAN_NAME_PREFIX>-<n>`, 64-hex container IDs, absolute paths such as `/snapshots/...`,
  and tracebacks. Plain text such as `LINE 1:5` or `tenant-m/v9` is kept.
* **Names.** `tenant_id`, `snapshot_version`, the Podman name prefix, image, limits and env items
  are all matched with `re.fullmatch` against `\A...\Z` patterns, and control characters are
  rejected explicitly. So `"tenant-a\n"` is invalid (Python's `$` would have accepted it).
* **Reaper thread.** Every `ROUTER_REAPER_INTERVAL_S` it releases BOUND slots that have no in-flight
  requests and have been idle longer than `ROUTER_IDLE_TTL_S`. It probes FREE and BOUND slots and
  quarantines any that fail `ROUTER_UNHEALTHY_THRESHOLD` checks in a row, and it retries quarantined
  slots. The failure count, the threshold check and the quarantine (lease revoked) happen under
  one lock acquisition, as for request failures. So no request can pass the lease check between the
  failure that reaches the threshold and the revocation. A BOUND probe is as strict as claim/reload
  verification: `status="claimed"`, and `tenant_id`, `bound_tenant` and `snapshot_version` all
  equal to the slot's. Probes are skipped while
  a reload runs, and a probe that overlapped a reload is ignored, so a valid reload never causes a
  false quarantine. It stops cleanly on shutdown; shutdown also cancels queued proxy requests and
  waits only a bounded time (connect + read timeout + 1 s) for running ones.

### Router environment

| Variable | Default | Purpose |
|---|---|---|
| `ROUTER_CLAIM_TOKENS` | unset | JSON `{"<token>": ["<tenant_id>", ...] \| ["*"]}`: tenant-scoped claim tokens. Tokens: 32..512 chars (>= 128 bits as hex, e.g. `openssl rand -hex 32`), no whitespace or control characters. |
| `ROUTER_CLAIM_TOKEN` | unset | One control-plane claim token for all tenants (same as `{"<token>": ["*"]}`). 32..512 chars. |
| `ROUTER_ALLOW_UNAUTHENTICATED_CLAIM` | `0` | `1` = dev only: claims without a token, allowed only with a loopback `ROUTER_HOST` and from loopback clients. Without this flag and without any claim token, the router refuses to start. |
| `ROUTER_ADMIN_TOKEN` | unset | Enables `GET /v1/pool`. 32..512 chars, no whitespace or control characters. |
| `ROUTER_DRIVER` | `static` | `static` (prestarted `ROUTER_BACKENDS`) or `podman` (router manages containers) |
| `ROUTER_BACKENDS` | | Comma-separated `http://127.0.0.1:<port>` list (static driver). Loopback only (`127.0.0.1`, `::1`, `localhost`). |
| `ROUTER_ALLOW_REUSE` | `0` | `1` returns a verified-idle backend to FREE after release (backends then need `ALLOW_TENANT_REUSE=1`; tests only) |
| `ROUTER_IDLE_TTL_S` / `ROUTER_REAPER_INTERVAL_S` | `300` / `5` | Idle lease expiry / reaper period |
| `ROUTER_DRAIN_TIMEOUT_S` | `10` | Max wait for in-flight requests and for the backend to report idle after release |
| `ROUTER_MAX_INFLIGHT_PER_SLOT` | `8` | Concurrent proxied requests per slot; more get 429 |
| `ROUTER_PROXY_WORKERS` | `32` | Threads in the dedicated pool for blocking backend proxy I/O |
| `ROUTER_MAX_BACKEND_FAILURES` | `3` | Query/history 5xx or transport failures in a row before the slot is quarantined (a reload 5xx or transport failure quarantines at once) |
| `ROUTER_RECYCLE_WORKERS` | `4` | Threads for slot lifecycle tasks (bring-up, drain, recycle) |
| `ROUTER_CONNECT_TIMEOUT_S` / `ROUTER_READ_TIMEOUT_S` / `ROUTER_HEALTH_TIMEOUT_S` | `2` / `30` / `2` | Backend timeouts |
| `ROUTER_START_TIMEOUT_S` / `ROUTER_HEALTH_POLL_S` | `60` / `0.05` | Max wait for a (re)started backend to report idle / health poll interval |
| `ROUTER_UNHEALTHY_THRESHOLD` / `ROUTER_QUARANTINE_RETRY_S` | `2` / `5` | Failed reaper health probes in a row before quarantine / retry period |
| `ROUTER_MAX_BODY_BYTES` / `ROUTER_MAX_RESPONSE_BYTES` | 1 MiB / 64 MiB | Request / backend response caps |
| `ROUTER_PODMAN_BIN` / `ROUTER_PODMAN_TIMEOUT_S` | `podman` / `120` | Podman binary and per-command timeout |
| `ROUTER_PODMAN_IMAGE`, `ROUTER_PODMAN_SNAPSHOT_DIR` | | Required for the Podman driver (image reference, absolute host snapshot dir mounted read-only) |
| `ROUTER_PODMAN_POOL_SIZE` / `ROUTER_PODMAN_BASE_PORT` / `ROUTER_PODMAN_NAME_PREFIX` | `2` / `18081` / `tenant-pool` | Slot *i* = container `<prefix>-<i>` on `127.0.0.1:<base+i>`; the prefix must fully match `[a-z0-9][a-z0-9_.-]{0,40}` |
| `ROUTER_PODMAN_MEMORY` / `_CPUS` / `_TMPFS_SIZE` / `_PIDS_LIMIT` | `2g` / `2` / `512m` / `512` | Validated container limits, all strictly positive: Podman reads `0` (`0m`, `0g`, `0.0`, ...) as "no limit", so zero is a startup error |
| `ROUTER_PODMAN_ENV` | `POLARS_MAX_THREADS=2,DUCKDB_THREADS=2` | Comma-separated `NAME=value` items (no whitespace or control characters) |
| `ROUTER_PODMAN_EXTRA_ARGS` | | Shell-quoted extra flags, **allowlist only** (see below) |
| `ROUTER_PODMAN_CLEANUP` | `1` | Remove the pool's own (label-verified) containers on shutdown |
| `ROUTER_HOST` / `ROUTER_PORT` | `127.0.0.1` / `8090` | Listen address for `python router.py`. Also set `ROUTER_HOST` to the `--host` you pass when running under `uvicorn`, because the TLS check and the unauthenticated dev mode both check it. A non-loopback host needs TLS (see "Transport"). |
| `ROUTER_SSL_CERTFILE` / `ROUTER_SSL_KEYFILE` | unset | TLS certificate and key, set together. `python router.py` serves HTTPS with them. Required for a non-loopback `ROUTER_HOST` unless `ROUTER_BEHIND_TLS_PROXY=1`. |
| `ROUTER_BEHIND_TLS_PROXY` | `0` | `1` = a TLS-terminating proxy fronts the router and is the only way to reach it. Allows a non-loopback `ROUTER_HOST` without router-side TLS. |
| `ROUTER_ALLOWED_BACKEND_HOSTS` | removed | Setting it is a startup error (loopback-only backends) |

Numeric settings must be finite and at least their minimum (timeouts and intervals > 0, counts and
worker pools >= 1, `ROUTER_DRAIN_TIMEOUT_S` >= 0). `nan`, `inf`, `-inf`, zero or negative counts are
startup errors. `RouterConfig.__post_init__` runs these checks, so they apply to `from_env()`, to a
`RouterConfig(...)` built directly and to `dataclasses.replace()`.

Podman containers run with the same hardening as above (`--read-only`, `--tmpfs /tmp`,
`--cap-drop ALL`, `no-new-privileges`, snapshots `:ro`) and publish on loopback only.
`ROUTER_PODMAN_EXTRA_ARGS` cannot weaken that hardening. It accepts only these resource-limit
flags, as `--flag value` or `--flag=value`, each value checked against a strict pattern:
`--cpus` (a strictly positive decimal: `0` / `0.0` would mean no CPU limit, the same rule as
`ROUTER_PODMAN_CPUS`), `--cpu-shares`, `--memory`, `--memory-reservation`, `--memory-swap` (these four
must be > 0: `0`, `0m`, `0g`, ... would disable the limit; `--memory-swap` also has no `-1`),
`--pids-limit` (>= 1, no unlimited) and `--oom-score-adj` (0..1000). Any other flag is a startup
error, for example `--privileged`, `--cap-add`, `--security-opt`, `-v`/`--volume`, `--mount`,
`--network`, `--user`, `--device`, `--pid`, `--ipc`, `--userns`, `-e`, `-p`, `--tmpfs`,
`--entrypoint`, `--label` or an extra image.

### Run

```bash
# Unit + integration tests (fake backends, no containers or engines needed)
.venv/bin/python -m unittest test_router -v

# Static pool of prestarted containers
for i in 1 2; do
  podman run -d --name tenant-graph-$i -p 127.0.0.1:1808$i:8080 --read-only \
    --tmpfs /tmp:rw,size=512m,mode=1777 -v "$PWD/snapshots:/snapshots:ro,z" \
    --cap-drop ALL --security-opt no-new-privileges --memory 2g --cpus 2 tenant-graph-poc:0.1.0
done
export ROUTER_CLAIM_TOKEN=$(openssl rand -hex 32) ROUTER_ADMIN_TOKEN=$(openssl rand -hex 16)
ROUTER_BACKENDS=http://127.0.0.1:18081,http://127.0.0.1:18082 \
  .venv/bin/uvicorn router:app --host 127.0.0.1 --port 8090

# Tenant-scoped claim tokens instead (each caller may claim only its own tenants)
ROUTER_CLAIM_TOKENS='{"'"$(openssl rand -hex 32)"'": ["tenant-m"], "'"$ROUTER_CLAIM_TOKEN"'": ["*"]}' ...

# Or let the router manage the pool (MS-A2 / AMD box: amd64 image built natively there)
ROUTER_DRIVER=podman ROUTER_PODMAN_IMAGE=tenant-graph-poc:0.1.0 ROUTER_PODMAN_POOL_SIZE=4 \
  ROUTER_PODMAN_SNAPSHOT_DIR=$PWD/snapshots ROUTER_IDLE_TTL_S=5 ROUTER_REAPER_INTERVAL_S=1 \
  ROUTER_PODMAN_EXTRA_ARGS='--memory-swap 2g --oom-score-adj 500' .venv/bin/python router.py

# E2E + benchmark (any python3, no packages); needs >= 2 tenants, each with v1 and v2, and a
# claim token scoped to ["*"] (the exhaustion check claims synthetic e2e-ghost-* tenants).
# ROUTER_ALLOW_REUSE=0 needs ROUTER_DRIVER=podman; the static driver needs ROUTER_ALLOW_REUSE=1 (see below)
python3 test_router_e2e.py --router-url http://127.0.0.1:8090 --tenants tenant-m,tenant-s \
  --claim-token "$ROUTER_CLAIM_TOKEN" --admin-token "$ROUTER_ADMIN_TOKEN" \
  --sentinels @sentinels.json --idle-ttl 5 --reaper-interval 1 --expect-distinct
```

`--sentinels` (or `TENANT_SENTINELS`) gives externally known counts per tenant and version, for
example `{"tenant-m": {"v1": {"nodes": 100009, "edges": 999954, "history_rows": 1200000}}}`, taken
from each snapshot's `manifest.json`. The E2E compares them with live SQL counts, so a router that
bound the wrong tenant or version fails even if it echoes the request back.

`test_router_e2e.py` reports, in `e2e_results_router.json`:

* claim latency p50/p95/p99 as seen by the client;
* the backend's own `claim_latency_ms` and the router overhead (client time minus backend time);
* time from release back to a full pool (the recycle cost);
* auth basics: claims without a token or with a wrong token get 401, and history with no lease and
  invalid parameters gets 401, not 422;
* the requested `snapshot_version` equals the claimed version and the version every query on that
  lease reports, through every phase;
* tenant isolation: cross-tenant leases get 401, and every live count (`nodes`, `edges`, and
  `history_rows` when the manifest or a sentinel has it) is compared directly with that tenant's own
  claim `counts` (with or without `--sentinels`), and with the external sentinels when given;
* concurrent claims: exactly one 200 per tenant, each at the requested version, and 503 +
  `Retry-After` once the pool is exhausted;
* release while a slow query is in flight: the client polls the admin `/v1/pool` view until the
  tenant's slot shows `inflight >= 1` and only then releases (no blind sleep; needs `--admin-token`).
  The release runs in the background while the client keeps polling `/v1/pool` until the same slot
  shows `state` = `draining` with `inflight >= 1`, so the overlap is proven by the router's own
  state, not by client timestamps. The default `--slow-sql` is a data-independent CPU-bound query
  (on the order of a second or more with `DUCKDB_THREADS=2`); keep it below `ROUTER_DRAIN_TIMEOUT_S`.
  The release must drain (`slot` = `recycling`/`free`, not `quarantined`);
* idle-reaper expiry;
* a v1 -> v2 reload under concurrent traffic: zero failed requests, only v1/v2 served, and v2
  sentinels after the swap.

**Driver and reuse mode for the E2E.** With `ROUTER_ALLOW_REUSE=0` (the default) every release
must recycle a container, and only the **Podman driver** can do that. The static driver
**retires** each released backend permanently, so the latency, isolation and concurrency phases
would drain the pool. So:

* to run `test_router_e2e.py` with `ROUTER_ALLOW_REUSE=0`, use `ROUTER_DRIVER=podman`;
* for a full E2E run with the **static driver**, use `ROUTER_ALLOW_REUSE=1`, with backends started
  with `ALLOW_TENANT_REUSE=1` (add `-e ALLOW_TENANT_REUSE=1` to the `podman run` loop above).

The preflight phase checks `driver` and `allow_reuse` in the router's `/v1/health`. For a static
driver with `ROUTER_ALLOW_REUSE=0` it fails one check and stops the run there, instead of failing
later phases one by one.
