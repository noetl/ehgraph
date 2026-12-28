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
