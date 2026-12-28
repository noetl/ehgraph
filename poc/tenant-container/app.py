"""Stateless warm-pool tenant container: LadybugDB openCypher + DuckDB OLAP + Polars time-series.

Lifecycle
---------
* The process starts **unclaimed** (generic warm container, no tenant state).
* POST /v1/claim binds it to exactly one tenant by opening that tenant's immutable
  snapshot directory SNAPSHOT_ROOT/<tenant_id>/<version>/ (manifest.json, graph.lbdb,
  nodes/edges/history.parquet). A claim for a *different* tenant is refused with 409:
  strict single-tenant isolation. The container is recycled (destroyed) after idle TTL
  instead of being reused; even after POST /v1/release the process stays bound to its
  first tenant unless ALLOW_TENANT_REUSE=1.
* POST /v1/reload atomically swaps to a newer snapshot of the *same* tenant. Requests
  hold a reference to the snapshot they started on; the old snapshot's handles are
  closed when the last in-flight request releases it (zero-downtime, no fd leak).
* Retired (reloaded-away or released) snapshots are tracked until closed. While any is
  still open, health reports status "draining" when unclaimed (and counts its refs in
  active_snapshot_refs), and POST /v1/claim returns 409 even with ALLOW_TENANT_REUSE=1.

Snapshot sources
----------------
* SNAPSHOT_SOURCE=local (default): snapshots are read in place from SNAPSHOT_ROOT.
* SNAPSHOT_SOURCE=s3: claim/reload first pull and verify the version from an S3-compatible
  object store (s3pull.py) into SNAPSHOT_CACHE_DIR/<tenant_id>/<version>/, then open it the
  same way. snapshot_dir is refused (400); an optional manifest_sha256 pins the exact
  manifest. Tenant binding and the 409 locks are enforced before any network call. A cached
  version dir is deleted once no open snapshot uses it any more (after its handles and
  in-flight requests are done); the cache dir is wiped at start-up.

Endpoints
---------
GET  /v1/health              status, tenant, snapshot version, RSS (MiB), open handles
GET  /v1/status              alias of /v1/health
POST /v1/claim               {tenant_id, snapshot_version | snapshot_dir, manifest_sha256 (s3)}
POST /v1/cypher              {query, params}  -> LadybugDB read-only openCypher
POST /v1/sql                 {query, params}  -> DuckDB read-only OLAP over Parquet views
GET  /v1/history/{entity_id} ?days=30         -> Polars lazy scan of history.parquet
POST /v1/reload              {snapshot_version | snapshot_dir, manifest_sha256 (s3)}  (default: v{seq+1})
POST /v1/release             close tenant state and return to idle (testing/ops)

Runtime writes go only to TMPDIR (/tmp in the image) and, in s3 mode, SNAPSHOT_CACHE_DIR;
SNAPSHOT_ROOT may be read-only.
"""
from __future__ import annotations

import base64
import datetime as dt
import decimal
import gc
import hashlib
import json
import logging
import math
import os
import re
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

import duckdb
import ladybug
import polars as pl
import psutil
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

import s3pull

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("tenant-graph")

SNAPSHOT_ROOT = Path(os.environ.get("SNAPSHOT_ROOT", Path(__file__).resolve().parent / "snapshots")).resolve()
SNAPSHOT_SOURCE = os.environ.get("SNAPSHOT_SOURCE", "local").strip().lower()
if SNAPSHOT_SOURCE not in ("local", "s3"):
    raise SystemExit("SNAPSHOT_SOURCE must be 'local' or 's3'")
S3_MODE = SNAPSHOT_SOURCE == "s3"
SNAPSHOT_CACHE_DIR = Path(os.environ.get("SNAPSHOT_CACHE_DIR", os.path.join(tempfile.gettempdir(), "snapcache")))
MAX_ROWS = int(os.environ.get("MAX_ROWS", "10000"))
ALLOW_TENANT_REUSE = os.environ.get("ALLOW_TENANT_REUSE", "0") == "1"
# Optional engine tuning (unset = engine defaults). Useful to make RSS comparable across hosts.
DUCKDB_THREADS = os.environ.get("DUCKDB_THREADS")
DUCKDB_MEMORY_LIMIT = os.environ.get("DUCKDB_MEMORY_LIMIT")  # e.g. "512MB"
DUCKDB_TEMP_DIR = os.environ.get("DUCKDB_TEMP_DIR", os.path.join(tempfile.gettempdir(), "duckdb"))
LADYBUG_BUFFER_POOL_MB = os.environ.get("LADYBUG_BUFFER_POOL_MB")
PROC = psutil.Process(os.getpid())

REQUIRED_FILES = ("manifest.json", "graph.lbdb", "nodes.parquet", "edges.parquet", "history.parquet")
# tenant ids and snapshot versions are single path components: no '/', no leading '.'.
NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")

if S3_MODE:
    # The cache only ever holds versions opened by this process: anything left over (a previous
    # run, a crash mid-fetch) is stale and is wiped before the first claim.
    try:
        _removed = s3pull.prepare_cache_dir(SNAPSHOT_CACHE_DIR)
    except ValueError as _e:  # relative, broad (/, /tmp, /app, ...) or symlinked cache dir
        raise SystemExit(f"unsafe SNAPSHOT_CACHE_DIR: {_e}")
    SNAPSHOT_CACHE_DIR = SNAPSHOT_CACHE_DIR.resolve()
    log.info("snapshot source s3: cache dir %s (removed %d stale entries)", SNAPSHOT_CACHE_DIR, _removed)
    try:
        s3pull.S3Config.from_env()
    except s3pull.S3PullError as _e:  # messages never contain credentials or the endpoint URL
        log.warning("S3 snapshot source is misconfigured, claims will fail with 503: %s", _e)

app = FastAPI(title="Tenant Graph Container (LadybugDB + DuckDB + Polars)", version="0.1.0")


# --------------------------------------------------------------------------- utils
def rss_mib() -> float:
    return round(PROC.memory_info().rss / (1024 * 1024), 2)


def peak_rss_mib() -> float | None:
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return round(int(line.split()[1]) / 1024, 2)
    except OSError:
        pass
    return None


def open_handles() -> int | None:
    try:
        return len(os.listdir("/proc/self/fd"))
    except OSError:
        try:
            return PROC.num_fds()
        except Exception:
            return None


def jsonable(v: Any) -> Any:
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        return v if math.isfinite(v) else None  # NaN/Inf are not valid JSON
    if isinstance(v, (dt.datetime, dt.date, dt.time)):
        return v.isoformat()
    if isinstance(v, dt.timedelta):
        return v.total_seconds()
    if isinstance(v, decimal.Decimal):
        return jsonable(float(v))
    if isinstance(v, (bytes, bytearray, memoryview)):
        return base64.b64encode(bytes(v)).decode()
    if isinstance(v, dict):
        return {str(k): jsonable(x) for k, x in v.items()}
    if isinstance(v, (list, tuple, set)):
        return [jsonable(x) for x in v]
    return str(v)


def _sql_str(s: str) -> str:
    return "'" + str(s).replace("'", "''") + "'"


def check_name(kind: str, value: str | None) -> str:
    if value is None or not NAME_RE.match(value):
        raise HTTPException(400, f"invalid {kind}: must match {NAME_RE.pattern}")
    return value


def resolve_snapshot_dir(tenant_id: str, snapshot_dir: str | None, snapshot_version: str | None,
                         root: Path | None = None) -> Path:
    """Resolve and validate <root>/<tenant_id>/<version> (root: SNAPSHOT_ROOT, or
    SNAPSHOT_CACHE_DIR in s3 mode). Any escape -> 400."""
    root = SNAPSHOT_ROOT if root is None else root
    check_name("tenant_id", tenant_id)
    try:
        # The tenant dir itself must resolve to exactly SNAPSHOT_ROOT/<tenant_id>: a symlinked
        # tenant dir pointing outside the root (or at another tenant's dir) is rejected, so a
        # matching <version> under the link target cannot pass the parent check below.
        tenant_root = (root / tenant_id).resolve()
    except (ValueError, OSError) as e:
        raise HTTPException(400, f"invalid tenant path: {e}")
    if tenant_root.parent != root or tenant_root.name != tenant_id:
        raise HTTPException(400, "tenant dir must be SNAPSHOT_ROOT/<tenant_id> (no symlink escape)")
    try:
        if snapshot_dir:
            p = Path(snapshot_dir)
            p = p if p.is_absolute() else root / p
        elif snapshot_version:
            p = tenant_root / check_name("snapshot_version", snapshot_version)
        else:
            raise HTTPException(400, "provide snapshot_version or snapshot_dir")
        p = p.resolve()
    except (ValueError, OSError) as e:  # e.g. embedded NUL byte
        raise HTTPException(400, f"invalid snapshot path: {e}")
    # Must be exactly <root>/<tenant_id>/<version>: no other tenant's dir, no escape via
    # '..' or symlinks (resolve() follows them before the check).
    if p.parent != tenant_root or not NAME_RE.match(p.name):
        raise HTTPException(400, "snapshot path must be SNAPSHOT_ROOT/<tenant_id>/<version>")
    if not p.is_dir():
        raise HTTPException(404, f"snapshot not found: {tenant_id}/{p.name}")
    missing, escaped = [], []
    for f in REQUIRED_FILES:
        fp = p / f
        if not fp.exists():
            missing.append(f)
        elif not fp.resolve().is_relative_to(p):
            escaped.append(f)
    if missing:
        raise HTTPException(400, f"snapshot {tenant_id}/{p.name} is missing {missing}")
    if escaped:
        raise HTTPException(400, f"snapshot {tenant_id}/{p.name} has files outside the snapshot dir: {escaped}")
    return p


# ------------------------------------------------------------------- query guards
# Defense in depth on top of the engines' own read-only modes. The masking is a single
# left-to-right scan, so a comment marker inside a string (or a string quote inside a
# comment) cannot hide a keyword from the guard. Cypher has no '--' comment ('--' is an
# undirected relationship pattern), SQL has no '//' comment. Cypher strings use backslash
# escapes; SQL strings do not (only doubled quotes) but support $tag$...$tag$ quoting. Any
# mismatch with the engine's lexer must err towards *showing* more text to the guard.
_DOLLAR_TAG = re.compile(r"\$([A-Za-z_][A-Za-z0-9_]*)?\$")


def _mask(q: str, line_comments: tuple[str, ...], backslash_escapes: bool, dollar_quotes: bool) -> str:
    out, i, n = [], 0, len(q)
    while i < n:
        c = q[i]
        m = _DOLLAR_TAG.match(q, i) if dollar_quotes and c == "$" else None
        if m:
            j = q.find(m.group(0), m.end())
            i = n if j < 0 else j + len(m.group(0))
            out.append(" '' ")
        elif any(q.startswith(lc, i) for lc in line_comments):
            j = q.find("\n", i)
            i = n if j < 0 else j
            out.append(" ")
        elif q.startswith("/*", i):
            j = q.find("*/", i + 2)
            i = n if j < 0 else j + 2
            out.append(" ")
        elif c in "'\"" or (backslash_escapes and c == "`"):  # backtick identifiers: Cypher only
            j = i + 1
            while j < n:
                if backslash_escapes and q[j] == "\\":
                    j += 2
                    continue
                if q[j] == c:
                    if j + 1 < n and q[j + 1] == c:  # doubled quote escape
                        j += 2
                        continue
                    break
                j += 1
            i = j + 1
            out.append(" '' " if c == "'" else ' "" ')  # keep a placeholder token
        else:
            out.append(c)
            i += 1
    return "".join(out)


_CYPHER_WRITE = re.compile(
    r"\b(CREATE|MERGE|SET|DELETE|DETACH|REMOVE|DROP|ALTER|COPY|INSTALL|LOAD|IMPORT|EXPORT|ATTACH|USE|"
    r"BEGIN|COMMIT|ROLLBACK|CHECKPOINT)\b",
    re.I,
)
_CYPHER_CALL_SET = re.compile(r"\bCALL\s+\w+\s*=", re.I)  # CALL <option>=<value> changes config
_SQL_ALLOWED_START = re.compile(r"^\s*\(?\s*(SELECT|WITH|FROM|EXPLAIN|DESCRIBE|SHOW|SUMMARIZE|VALUES)\b", re.I)
_SQL_FORBIDDEN = re.compile(
    r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|DROP|ALTER|ATTACH|DETACH|COPY|INSTALL|LOAD|EXPORT|IMPORT|"
    r"TRUNCATE|CALL|SET|RESET|PRAGMA|VACUUM|CHECKPOINT|BEGIN|COMMIT|ROLLBACK|USE|PREPARE|EXECUTE|"
    r"DEALLOCATE|FORCE)\b",
    re.I,
)
_PATH_TRAVERSAL = re.compile(r"\.\.[/\\]")


def _single_statement(s: str) -> None:
    if ";" in s.strip().rstrip(";"):
        raise HTTPException(400, "multiple statements are not allowed")


def guard_cypher(q: str) -> None:
    s = _mask(q, ("//",), backslash_escapes=True, dollar_quotes=False)
    if _CYPHER_WRITE.search(s) or _CYPHER_CALL_SET.search(s):
        raise HTTPException(400, "only read-only openCypher is allowed on a read-only tenant snapshot")
    _single_statement(s)


def guard_sql(q: str) -> None:
    s = _mask(q, ("--",), backslash_escapes=False, dollar_quotes=True)
    if not _SQL_ALLOWED_START.match(s):
        raise HTTPException(400, "only read-only SELECT/WITH queries are allowed")
    if _SQL_FORBIDDEN.search(s):
        raise HTTPException(400, "only read-only SQL is allowed")
    if _PATH_TRAVERSAL.search(q):
        raise HTTPException(400, "path traversal is not allowed")
    _single_statement(s)


# ---------------------------------------------------------------- tenant snapshot
class Snapshot:
    """All engine handles for one immutable snapshot version of one tenant."""

    def __init__(self, tenant_id: str, path: Path, cache_key: Path | None = None):
        t0 = time.perf_counter()
        self.tenant_id = tenant_id
        self.path = path
        # s3 mode: the SNAPSHOT_CACHE_DIR version dir this snapshot holds a cache pin on. The pin
        # is dropped (and the dir deleted when it was the last one) by ContainerState.finish_close.
        self.cache_key = cache_key
        raw_manifest = (path / "manifest.json").read_bytes()
        self.manifest_sha256 = hashlib.sha256(raw_manifest).hexdigest()
        self.manifest = json.loads(raw_manifest)
        if self.manifest.get("tenant_id") != tenant_id:
            raise HTTPException(400, "snapshot manifest tenant_id mismatch")  # never echo the foreign id
        self.version = str(self.manifest.get("snapshot_version", path.name))
        self.seq = int(self.manifest.get("seq", 0))
        self.refs = 0  # guarded by STATE.lock
        self.retired = False  # guarded by STATE.lock
        self.closed = False
        self.timings: dict[str, float] = {}
        self.lb_db = self.lb_conn = self.duck = None
        self.nodes_lf = self.edges_lf = self.history_lf = None
        try:
            self._open(path)
        except BaseException:
            self.close()  # never leak partially opened handles
            raise
        self.timings["total_open_ms"] = round((time.perf_counter() - t0) * 1000, 3)
        self.opened_at = dt.datetime.now(dt.timezone.utc).isoformat()

    def _open(self, path: Path) -> None:
        t = time.perf_counter()
        lb_kwargs: dict[str, Any] = {"read_only": True}
        if LADYBUG_BUFFER_POOL_MB:
            lb_kwargs["buffer_pool_size"] = int(LADYBUG_BUFFER_POOL_MB) * 1024 * 1024
        self.lb_db = ladybug.Database(str(path / "graph.lbdb"), **lb_kwargs)
        self.lb_conn = ladybug.Connection(self.lb_db)
        self.lb_lock = threading.Lock()  # serialize use of the Ladybug connection
        self.timings["ladybug_open_ms"] = round((time.perf_counter() - t) * 1000, 3)

        # DuckDB: in-memory catalog with lazy Parquet views (no in-memory copy). The views
        # are bound while file access is allowed for this snapshot directory only; then
        # external access is disabled and the configuration locked, so user SQL cannot open
        # any file outside it. Spill files go to TMPDIR (the root FS may be read-only).
        t = time.perf_counter()
        os.makedirs(DUCKDB_TEMP_DIR, exist_ok=True)
        cfg: dict[str, Any] = {"temp_directory": DUCKDB_TEMP_DIR}
        if DUCKDB_THREADS:
            cfg["threads"] = int(DUCKDB_THREADS)
        if DUCKDB_MEMORY_LIMIT:
            cfg["memory_limit"] = DUCKDB_MEMORY_LIMIT
        self.duck = duckdb.connect(":memory:", config=cfg)
        self.duck_lock = threading.Lock()
        # trailing '/' so the prefix cannot match a sibling dir such as v1 -> v10
        self.duck.execute(f"SET allowed_directories = [{_sql_str(str(path) + os.sep)}]")
        for name in ("nodes", "edges", "history"):
            self.duck.execute(
                f"CREATE VIEW {name} AS SELECT * FROM read_parquet({_sql_str(str(path / (name + '.parquet')))})"
            )
        self.duck.execute("SET enable_external_access = false")
        self.duck.execute("SET lock_configuration = true")
        self.timings["duckdb_views_ms"] = round((time.perf_counter() - t) * 1000, 3)

        # Polars lazy handles (metadata only until collected).
        t = time.perf_counter()
        self.nodes_lf = pl.scan_parquet(path / "nodes.parquet")
        self.edges_lf = pl.scan_parquet(path / "edges.parquet")
        self.history_lf = pl.scan_parquet(path / "history.parquet")
        self.history_max_ts = self.history_lf.select(pl.col("ts").max()).collect().item()
        self.timings["polars_lazy_ms"] = round((time.perf_counter() - t) * 1000, 3)

    def close(self) -> None:
        """Idempotent. Callers must ensure no request still holds a reference."""
        if self.closed:
            return
        self.closed = True
        for obj in (self.lb_conn, self.lb_db, self.duck):
            if obj is None:
                continue
            try:
                obj.close()
            except Exception as e:  # pragma: no cover
                log.warning("close error: %s", e)
        self.lb_conn = self.lb_db = self.duck = None
        self.nodes_lf = self.edges_lf = self.history_lf = None
        gc.collect()


class ContainerState:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.tenant_id: str | None = None  # set while claiming and while claimed
        self.bound_tenant: str | None = None  # first tenant ever claimed (sticky)
        self.claiming = False
        self.snapshot: Snapshot | None = None
        self.claimed_at: str | None = None
        self.reloads = 0
        self.reloading = False
        # Snapshots swapped out (reload) or released but not yet closed: they stay here until
        # their last in-flight request drops the ref and close() has finished.
        self.retired: list[Snapshot] = []
        # s3 mode: SNAPSHOT_CACHE_DIR/<tenant>/<version> -> number of users (a claim/reload in
        # progress, or an open Snapshot). A reload to the version already being served shares the
        # dir, so it is only deleted when the last user is gone.
        # The pins share self.lock (s3pull.CachePins documents the rename-under-lock protocol).
        self.cache = s3pull.CachePins(SNAPSHOT_CACHE_DIR, self.lock, log)
        self.started_at = dt.datetime.now(dt.timezone.utc).isoformat()

    def retire(self, snap: Snapshot) -> bool:
        """Mark snap retired (caller holds the lock). Returns True if the caller must close it
        (then it must call finish_close(snap) outside the lock)."""
        snap.retired = True
        self.retired.append(snap)
        return snap.refs == 0

    def finish_close(self, snap: Snapshot) -> None:
        """Close a retired snapshot (caller must NOT hold the lock), then stop tracking it and,
        in s3 mode, drop its cache pin: the cached files are deleted only after every handle on
        them is closed and no request holds a reference any more."""
        try:
            snap.close()
        finally:
            with self.lock:
                self.retired = [s for s in self.retired if s is not snap]
            if snap.cache_key is not None:
                self.unpin_cache(snap.cache_key)

    def pin_cache(self, key: Path) -> bool:
        """Caller holds the lock. Returns True if this is the only user of key, i.e. a stale or
        non-matching cache entry there may be replaced."""
        return self.cache.pin(key)

    def unpin_cache(self, key: Path) -> None:
        """Drop one pin (caller must NOT hold the lock). The last one moves the cached version aside
        under the lock and deletes it outside; if it cannot be moved it is never deleted in place
        (that would race a new claim/reload of the same version) but retried later."""
        self.cache.unpin(key)

    def draining(self) -> bool:
        """Caller holds the lock. True while any retired snapshot is not yet closed."""
        return bool(self.retired)

    @contextmanager
    def acquire(self) -> Iterator[Snapshot]:
        with self.lock:
            snap = self.snapshot
            if snap is None:
                raise HTTPException(409, "container is idle (unclaimed); call POST /v1/claim first")
            snap.refs += 1
        try:
            yield snap
        finally:
            with self.lock:
                snap.refs -= 1
                must_close = snap.retired and snap.refs == 0
            if must_close:  # exactly one thread observes refs 1 -> 0 on a retired snapshot
                self.finish_close(snap)


STATE = ContainerState()


# ------------------------------------------------------------------------- models
class ClaimRequest(BaseModel):
    tenant_id: str = Field(..., min_length=1, max_length=128)
    snapshot_dir: str | None = None
    snapshot_version: str | None = "v1"
    manifest_sha256: str | None = None  # s3 mode only: pin the exact manifest.json (sha256 hex)


class ReloadRequest(BaseModel):
    snapshot_dir: str | None = None
    snapshot_version: str | None = None
    manifest_sha256: str | None = None  # s3 mode only


class QueryRequest(BaseModel):
    query: str = Field(..., min_length=1, max_length=100_000)
    params: dict[str, Any] | None = None
    max_rows: int | None = Field(None, ge=1)


# ---------------------------------------------------------------------- endpoints
@app.get("/v1/health")
@app.get("/v1/status")
def health() -> dict:
    with STATE.lock:
        snap = STATE.snapshot
        retired_refs = sum(s.refs for s in STATE.retired)
        draining = STATE.draining()
        if snap:
            status = "claimed"  # a reload's old snapshot may still drain: see "draining"
        elif STATE.claiming:
            status = "claiming"
        elif draining:
            status = "draining"  # released, but in-flight requests still hold old handles
        else:
            status = "idle"
        body = {
            "status": status,
            "tenant_id": STATE.tenant_id,
            "bound_tenant": STATE.bound_tenant,
            "snapshot_version": snap.version if snap else None,
            "snapshot_seq": snap.seq if snap else None,
            "snapshot_dir": str(snap.path) if snap else None,
            "claimed_at": STATE.claimed_at,
            "reloads": STATE.reloads,
            # current + retired (not yet closed) snapshots
            "active_snapshot_refs": (snap.refs if snap else 0) + retired_refs,
            "draining": draining,
            "retired_snapshots": len(STATE.retired),
            "retired_snapshot_refs": retired_refs,
        }
    body.update(
        {
            "snapshot_source": SNAPSHOT_SOURCE,
            # bytes of regular files in SNAPSHOT_CACHE_DIR (s3 mode); 0 once released and drained
            "cache_bytes": s3pull.cache_dir_bytes(SNAPSHOT_CACHE_DIR) if S3_MODE else None,
            "rss_mib": rss_mib(),
            "peak_rss_mib": peak_rss_mib(),
            "open_handles": open_handles(),
            "pid": os.getpid(),
            "engines": {
                "ladybug": ladybug.__version__,
                "duckdb": duckdb.__version__,
                "polars": pl.__version__,
            },
            "started_at": STATE.started_at,
        }
    )
    return body


def source_checks(snapshot_dir: str | None, manifest_sha256: str | None) -> str | None:
    """Request validation that depends on SNAPSHOT_SOURCE (no I/O). Returns the normalized pin."""
    if not S3_MODE:
        if manifest_sha256 is not None:
            raise HTTPException(400, "manifest_sha256 is only supported with SNAPSHOT_SOURCE=s3")
        return None
    if snapshot_dir is not None:
        raise HTTPException(400, "snapshot_dir is not supported with SNAPSHOT_SOURCE=s3; use snapshot_version")
    try:
        return s3pull.check_sha256(manifest_sha256)
    except s3pull.S3PullError as e:
        raise HTTPException(e.status, str(e))


def open_from_s3(tenant: str, version: str, manifest_sha256: str | None, cache_key: Path,
                 sole_user: bool) -> tuple[Snapshot, Path, dict]:
    """Pull + verify tenant/version into SNAPSHOT_CACHE_DIR, then open it. The caller holds a
    cache pin on cache_key and drops it if this raises."""
    try:
        res = s3pull.pull_snapshot(s3pull.S3Config.from_env(), SNAPSHOT_CACHE_DIR, tenant, version,
                                   manifest_sha256, allow_replace=sole_user)
    except s3pull.S3PullError as e:  # messages never contain credentials, headers or the endpoint
        log.warning("snapshot fetch failed tenant=%s version=%s: HTTP %d %s", tenant, version, e.status, e)
        raise HTTPException(e.status, f"snapshot fetch failed: {e}")
    path = resolve_snapshot_dir(tenant, None, version, root=SNAPSHOT_CACHE_DIR)
    return Snapshot(tenant, path, cache_key=cache_key), path, res.telemetry


@app.post("/v1/claim")
def claim(req: ClaimRequest) -> dict:
    t0 = time.perf_counter()
    check_name("tenant_id", req.tenant_id)
    manifest_sha = source_checks(req.snapshot_dir, req.manifest_sha256)
    version = check_name("snapshot_version", req.snapshot_version) if S3_MODE else None
    cache_key: Path | None = None
    sole_user = False
    with STATE.lock:
        bound = STATE.tenant_id or (None if ALLOW_TENANT_REUSE else STATE.bound_tenant)
        if bound is not None and bound != req.tenant_id:
            raise HTTPException(
                409,
                f"container is bound to another tenant; refusing tenant {req.tenant_id!r} "
                "(single-tenant isolation: recycle the container instead)",
            )
        if STATE.claiming:
            raise HTTPException(409, "a claim is already in progress; retry")
        if STATE.snapshot is not None:
            snap = STATE.snapshot
            if S3_MODE:  # a manifest_sha256 pin must match what is already being served
                try:
                    s3pull.check_active_manifest_pin(snap.manifest_sha256, manifest_sha)
                except s3pull.S3PullError as e:
                    raise HTTPException(e.status, str(e))
            return {
                "status": "claimed",
                "already_claimed": True,
                "tenant_id": snap.tenant_id,
                "snapshot_version": snap.version,
                "manifest_sha256": snap.manifest_sha256,
                "claim_latency_ms": round((time.perf_counter() - t0) * 1000, 3),
            }
        if STATE.draining():
            # Even with ALLOW_TENANT_REUSE=1: never open a new tenant/snapshot while released
            # handles are still in use by in-flight requests.
            raise HTTPException(
                409,
                f"container is draining {len(STATE.retired)} released snapshot(s) "
                f"({sum(s.refs for s in STATE.retired)} in-flight refs); retry",
            )
        # Reserve the container for this tenant while opening: concurrent claims (any
        # tenant) are refused until this one finishes or fails.
        STATE.tenant_id = req.tenant_id
        STATE.claiming = True
        if S3_MODE:  # only now, after the binding/lock checks, may the network be touched
            cache_key = SNAPSHOT_CACHE_DIR / req.tenant_id / version
            sole_user = STATE.pin_cache(cache_key)
    snap = None
    fetch = None
    try:
        if S3_MODE:
            snap, path, fetch = open_from_s3(req.tenant_id, version, manifest_sha, cache_key, sole_user)
        else:
            path = resolve_snapshot_dir(req.tenant_id, req.snapshot_dir, req.snapshot_version)
            snap = Snapshot(req.tenant_id, path)
    except HTTPException:
        raise
    except Exception as e:
        log.exception("claim failed")
        raise HTTPException(500, f"failed to open snapshot: {type(e).__name__}: {e}")
    finally:
        with STATE.lock:
            STATE.claiming = False
            if snap is None:
                STATE.tenant_id = None
            else:
                STATE.snapshot = snap
                STATE.bound_tenant = req.tenant_id
                STATE.claimed_at = dt.datetime.now(dt.timezone.utc).isoformat()
        if snap is None and cache_key is not None:
            STATE.unpin_cache(cache_key)  # failed claim: drop whatever was fetched
    claim_ms = round((time.perf_counter() - t0) * 1000, 3)
    log.info("claimed tenant=%s version=%s in %.3f ms", req.tenant_id, snap.version, claim_ms)
    body = {
        "status": "claimed",
        "tenant_id": snap.tenant_id,
        "snapshot_version": snap.version,
        "snapshot_dir": str(path),
        "claim_latency_ms": claim_ms,
        "open_breakdown_ms": snap.timings,
        "counts": snap.manifest.get("counts"),
        "rss_mib": rss_mib(),
        "open_handles": open_handles(),
    }
    if S3_MODE:
        body.update({"snapshot_source": SNAPSHOT_SOURCE, "fetch": fetch})
    return body


@app.post("/v1/reload")
def reload(req: ReloadRequest | None = None) -> dict:
    req = req or ReloadRequest()
    t0 = time.perf_counter()
    manifest_sha = source_checks(req.snapshot_dir, req.manifest_sha256)
    if S3_MODE and req.snapshot_version:
        check_name("snapshot_version", req.snapshot_version)
    cache_key: Path | None = None
    sole_user = False
    with STATE.lock:
        cur = STATE.snapshot
        if cur is None:
            raise HTTPException(409, "container is idle (unclaimed); nothing to reload")
        if STATE.reloading:
            raise HTTPException(409, "a reload is already in progress; retry")
        STATE.reloading = True
        tenant = STATE.tenant_id
        if S3_MODE:  # pinned before any network call; a same-version reload shares the cached dir
            version = req.snapshot_version or f"v{cur.seq + 1}"
            cache_key = SNAPSHOT_CACHE_DIR / tenant / version
            sole_user = STATE.pin_cache(cache_key)
    new = None
    close_old = False
    swapped = False
    fetch = None
    try:
        try:
            if S3_MODE:
                new, path, fetch = open_from_s3(tenant, version, manifest_sha, cache_key, sole_user)
            else:
                if req.snapshot_dir or req.snapshot_version:
                    path = resolve_snapshot_dir(tenant, req.snapshot_dir, req.snapshot_version)
                else:
                    path = resolve_snapshot_dir(tenant, None, f"v{cur.seq + 1}")
                new = Snapshot(tenant, path)
        except HTTPException:
            raise
        except Exception as e:
            log.exception("reload failed")
            raise HTTPException(500, f"failed to open new snapshot: {type(e).__name__}: {e}")
        with STATE.lock:
            old = STATE.snapshot
            if old is not cur:  # released (or swapped) while we were opening
                raise HTTPException(409, "snapshot changed concurrently; retry reload")
            STATE.snapshot = new  # atomic pointer swap under the lock
            swapped = True
            STATE.reloads += 1
            old_refs = old.refs
            close_old = STATE.retire(old)
    except BaseException:
        if new is not None and not swapped:
            new.close()
        raise
    finally:
        with STATE.lock:
            STATE.reloading = False
        if not swapped and cache_key is not None:
            STATE.unpin_cache(cache_key)  # failed reload: the new snapshot never took the pin over
    if close_old:
        STATE.finish_close(old)  # outside the lock: closing must not stall other requests
    reload_ms = round((time.perf_counter() - t0) * 1000, 3)
    log.info("reloaded tenant=%s %s -> %s in %.3f ms", tenant, old.version, new.version, reload_ms)
    body = {
        "status": "claimed",
        "tenant_id": tenant,
        "previous_version": old.version,
        "snapshot_version": new.version,
        "reload_latency_ms": reload_ms,
        "open_breakdown_ms": new.timings,
        "old_snapshot_closed": old.closed,
        "old_snapshot_refs_at_swap": old_refs,
        "rss_mib": rss_mib(),
        "open_handles": open_handles(),
    }
    if S3_MODE:
        body.update({"snapshot_source": SNAPSHOT_SOURCE, "fetch": fetch})
    return body


@app.post("/v1/release")
def release() -> dict:
    with STATE.lock:
        if STATE.claiming:
            raise HTTPException(409, "a claim is in progress; retry")
        if STATE.reloading:  # reload opens the replacement outside the lock; never retire mid-reload
            raise HTTPException(409, "a reload is in progress; retry")
        snap = STATE.snapshot
        must_close = False
        if snap is not None:
            STATE.snapshot = None
            STATE.tenant_id = None
            STATE.claimed_at = None
            must_close = STATE.retire(snap)
    if must_close:
        STATE.finish_close(snap)
    if S3_MODE:
        # Every release, idle ones included, retries cached versions that could not be moved aside or
        # deleted earlier. Outside STATE.lock: sweep() takes the (shared, non-reentrant) lock itself.
        STATE.cache.sweep()
    if snap is None:
        with STATE.lock:
            return {
                "status": "draining" if STATE.draining() else "idle",
                "bound_tenant": STATE.bound_tenant,
            }
    with STATE.lock:
        status = "draining" if STATE.draining() else "idle"
    return {
        "status": status,
        "bound_tenant": STATE.bound_tenant,
        "released_snapshot_closed": snap.closed,
        "rss_mib": rss_mib(),
        "open_handles": open_handles(),
    }


def _limit(req: QueryRequest) -> int:
    return min(req.max_rows or MAX_ROWS, MAX_ROWS)


@app.post("/v1/cypher")
def cypher(req: QueryRequest) -> dict:
    guard_cypher(req.query)
    limit = _limit(req)
    with STATE.acquire() as snap:
        t0 = time.perf_counter()
        try:
            with snap.lb_lock:
                res = snap.lb_conn.execute(req.query, req.params or {})
                try:
                    cols = list(res.get_column_names())
                    rows = []
                    truncated = False
                    while res.has_next():
                        if len(rows) >= limit:
                            truncated = True
                            break
                        rows.append(res.get_next())
                finally:
                    try:
                        res.close()
                    except Exception:  # pragma: no cover
                        pass
        except Exception as e:
            raise HTTPException(400, f"cypher error: {e}")
        ms = (time.perf_counter() - t0) * 1000
        version = snap.version
    return {
        "engine": "ladybug",
        "snapshot_version": version,
        "columns": cols,
        "rows": [[jsonable(v) for v in r] for r in rows],
        "row_count": len(rows),
        "truncated": truncated,
        "latency_ms": round(ms, 3),
    }


@app.post("/v1/sql")
def sql(req: QueryRequest) -> dict:
    guard_sql(req.query)
    limit = _limit(req)
    with STATE.acquire() as snap:
        t0 = time.perf_counter()
        try:
            with snap.duck_lock:
                cur = snap.duck.execute(req.query, req.params) if req.params else snap.duck.execute(req.query)
                cols = [d[0] for d in cur.description] if cur.description else []
                rows = cur.fetchmany(limit + 1)
        except Exception as e:
            raise HTTPException(400, f"sql error: {e}")
        ms = (time.perf_counter() - t0) * 1000
        version = snap.version
    truncated = len(rows) > limit
    rows = rows[:limit]
    return {
        "engine": "duckdb",
        "snapshot_version": version,
        "columns": cols,
        "rows": [[jsonable(v) for v in r] for r in rows],
        "row_count": len(rows),
        "truncated": truncated,
        "latency_ms": round(ms, 3),
    }


@app.get("/v1/history/{entity_id}")
def history(
    entity_id: int, days: int = Query(30, ge=1, le=3650), limit: int = Query(1000, ge=1, le=100000)
) -> dict:
    with STATE.acquire() as snap:
        t0 = time.perf_counter()
        end = snap.history_max_ts
        if end is None:  # empty history
            start = None
            df = pl.DataFrame(schema={"ts": pl.Datetime, "trust_score": pl.Float64, "top_factor_id": pl.Int64})
        else:
            start = end - dt.timedelta(days=days)
            df = (
                snap.history_lf.filter(
                    (pl.col("entity_id") == entity_id) & (pl.col("ts") > start) & (pl.col("ts") <= end)
                )
                .sort("ts")
                .select("ts", "trust_score", "top_factor_id")
                .head(limit)
                .collect()
            )
        ms = (time.perf_counter() - t0) * 1000
        version = snap.version
    rows = df.rows()
    scores = df.get_column("trust_score")
    return {
        "engine": "polars",
        "snapshot_version": version,
        "entity_id": entity_id,
        "days": days,
        "window_start": jsonable(start),
        "window_end": jsonable(end),
        "columns": df.columns,
        "rows": [[jsonable(v) for v in r] for r in rows],
        "row_count": len(rows),
        "summary": {
            "min": jsonable(scores.min()) if len(rows) else None,
            "max": jsonable(scores.max()) if len(rows) else None,
            "mean": jsonable(round(scores.mean(), 6)) if len(rows) else None,
            "last": jsonable(scores[-1]) if len(rows) else None,
        },
        "latency_ms": round(ms, 3),
    }


@app.exception_handler(HTTPException)
async def http_exc(_, exc: HTTPException):
    return JSONResponse(status_code=exc.status_code, content={"error": exc.detail})
