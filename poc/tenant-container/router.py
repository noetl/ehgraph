"""Warm-pool router in front of single-tenant `app.py` containers.

The router owns a fixed pool of warm, *unclaimed* tenant containers ("slots"). A client claims a
tenant through the router; the router picks a FREE slot, binds it to that tenant (backend
POST /v1/claim), mints a high-entropy lease token and from then on proxies the tenant's queries
to that one backend, but only for callers that present the lease token. Release (explicit, or the
idle reaper after ROUTER_IDLE_TTL_S) drains in-flight requests, releases the backend and, under the
default ROUTER_ALLOW_REUSE=0, never hands that backend to anybody again: it is recycled (Podman: the
container is destroyed and a fresh unbound one started) or retired (static backends).

Slot state machine
------------------
    STARTING -> FREE -> CLAIMING -> BOUND -> DRAINING -> FREE                 (ROUTER_ALLOW_REUSE=1)
                                                     -> RECYCLING -> STARTING -> FREE   (default)
                                                                  -> RETIRED  (static, no replace)
    any -> QUARANTINED -> RECYCLING -> ...                   (unhealthy / failed / mismatched)
    DRAINING -> QUARANTINED                                  (drain timeout: requests still in flight)

A slot never becomes FREE and its backend is never replaced (Podman reuses the same host:port) while
slot.inflight > 0, i.e. while any accepted proxy job of an earlier binding is queued or running; and
every proxy job re-checks, right before its backend call, that the slot is still BOUND at the lease's
generation. A request of tenant A therefore can never reach a backend later assigned to tenant B.

Every transition bumps the slot's monotonic `generation`; background work captures the generation
it started from and only mutates the slot if it is unchanged (no ABA / stale callbacks). All backend
HTTP I/O happens outside the pool lock.

Endpoints
---------
GET  /v1/health, /v1/status                 router status + slot counts by state (no URLs, no tenants)
GET  /v1/pool                               per-slot summary (Authorization: Bearer ROUTER_ADMIN_TOKEN)
POST /v1/claim                              {tenant_id, snapshot_version} -> upstream claim JSON + lease_token
                                            (Bearer <claim token> scoped to that tenant_id)
POST /v1/tenants/{tenant_id}/cypher         {query, params, max_rows}      (Bearer <lease_token>)
POST /v1/tenants/{tenant_id}/sql            {query, params, max_rows}      (Bearer <lease_token>)
GET  /v1/tenants/{tenant_id}/history/{id}   ?days=30&limit=1000            (Bearer <lease_token>)
POST /v1/tenants/{tenant_id}/reload         {snapshot_version}             (Bearer <lease_token>)
POST /v1/tenants/{tenant_id}/release                                       (Bearer <lease_token>)

Claims require a claim token (ROUTER_CLAIM_TOKENS, tenant-scoped, or ROUTER_CLAIM_TOKEN, all
tenants); the router refuses to start without one unless ROUTER_ALLOW_UNAUTHENTICATED_CLAIM=1 on a
loopback listener. Lease auth always runs before any request validation (uniform 401). Each slot
serves at most ROUTER_MAX_INFLIGHT_PER_SLOT concurrent requests (429 beyond), on a dedicated proxy
thread pool separate from the control-plane endpoints. Query 5xx or transport failures
(ROUTER_MAX_BACKEND_FAILURES in a row), any reload 5xx or transport failure (unknown outcome: the
backend may already have swapped, so the first one counts) and any malformed claim/reload success
quarantine the slot. The router keeps only SHA-256 digests of the admin and claim tokens, which must
be 32..512 characters (>= 128 bits as hex). A non-loopback ROUTER_HOST is refused unless the router
serves TLS (ROUTER_SSL_CERTFILE + ROUTER_SSL_KEYFILE) or ROUTER_BEHIND_TLS_PROXY=1 is set.

Backends speak unauthenticated plaintext HTTP, so they must be loopback (127.0.0.1, ::1, localhost).

Run (single process: the pool state lives in memory, never use --workers > 1):

    ROUTER_CLAIM_TOKENS='{"<control-plane-token>": ["*"]}' \
    ROUTER_BACKENDS=http://127.0.0.1:18081,http://127.0.0.1:18082 \
        uvicorn router:app --host 127.0.0.1 --port 8090

Dependencies: FastAPI, Uvicorn, Pydantic (requirements.txt) + the standard library.
"""
from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import enum
import hashlib
import hmac
import http.client
import ipaddress
import json
import logging
import math
import os
import re
import secrets
import shlex
import subprocess
import threading
import time
import urllib.parse
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Iterator, Mapping, Optional

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from starlette.concurrency import run_in_threadpool
from starlette.exceptions import HTTPException as StarletteHTTPException

log = logging.getLogger("tenant-router")

# Same character rule as app.py's NAME_RE (copied, not imported: importing app.py would pull in the
# engines), but anchored with \A...\Z and always used with fullmatch(): app.py's `$` also accepts a
# trailing newline ("tenant-a\n"), the router never does. test_router.py asserts the bodies match.
NAME_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z")
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "::1", "localhost"})
MAX_TOKEN_LEN = 512
# Configured claim/admin tokens: >= 32 chars, i.e. >= 128 bits when hex-encoded (`openssl rand -hex 16`
# is the minimum, `openssl rand -hex 32` recommended), so they cannot be guessed or brute-forced.
MIN_SECRET_LEN = 32
INT64_MIN, INT64_MAX = -(2**63), 2**63 - 1


# ------------------------------------------------------------------------- config
def _env_bool(env: Mapping[str, str], name: str, default: bool) -> bool:
    v = env.get(name)
    return default if v is None or v.strip() == "" else v.strip().lower() in ("1", "true", "yes", "on")


def _env_num(env: Mapping[str, str], name: str, default: float, cast: Callable = float):
    """Parse a numeric env var (finite). Minimums are enforced by RouterConfig.__post_init__."""
    v = env.get(name)
    if v is None or v.strip() == "":
        return default
    try:
        n = cast(v.strip())
    except ValueError:
        raise ValueError(f"{name} must be a number, got {v!r}") from None
    if isinstance(n, float) and not math.isfinite(n):  # float() accepts "nan"/"inf"
        raise ValueError(f"{name} must be a finite number, got {v!r}")
    return n


# Numeric RouterConfig fields -> (env var, type, minimum). RouterConfig.__post_init__ enforces these for
# every construction path (from_env, direct RouterConfig(...), dataclasses.replace).
_NUMERIC_FIELDS: dict[str, tuple[str, type, float]] = {
    "idle_ttl_s": ("ROUTER_IDLE_TTL_S", float, 0.01),
    "drain_timeout_s": ("ROUTER_DRAIN_TIMEOUT_S", float, 0),
    "reaper_interval_s": ("ROUTER_REAPER_INTERVAL_S", float, 0.01),
    "connect_timeout_s": ("ROUTER_CONNECT_TIMEOUT_S", float, 0.01),
    "read_timeout_s": ("ROUTER_READ_TIMEOUT_S", float, 0.01),
    "health_timeout_s": ("ROUTER_HEALTH_TIMEOUT_S", float, 0.01),
    "start_timeout_s": ("ROUTER_START_TIMEOUT_S", float, 0.01),
    "health_poll_interval_s": ("ROUTER_HEALTH_POLL_S", float, 0.001),
    "unhealthy_threshold": ("ROUTER_UNHEALTHY_THRESHOLD", int, 1),
    "quarantine_retry_s": ("ROUTER_QUARANTINE_RETRY_S", float, 0.01),
    "max_body_bytes": ("ROUTER_MAX_BODY_BYTES", int, 1),
    "max_response_bytes": ("ROUTER_MAX_RESPONSE_BYTES", int, 1),
    "max_backend_failures": ("ROUTER_MAX_BACKEND_FAILURES", int, 1),
    "max_inflight_per_slot": ("ROUTER_MAX_INFLIGHT_PER_SLOT", int, 1),
    "proxy_workers": ("ROUTER_PROXY_WORKERS", int, 1),
    "recycle_workers": ("ROUTER_RECYCLE_WORKERS", int, 1),
    "podman_pool_size": ("ROUTER_PODMAN_POOL_SIZE", int, 1),
    "podman_base_port": ("ROUTER_PODMAN_BASE_PORT", int, 1),
    "podman_timeout_s": ("ROUTER_PODMAN_TIMEOUT_S", float, 1),
}


def _check_number(field_name: str, value: Any) -> None:
    env_name, kind, minimum = _NUMERIC_FIELDS[field_name]
    label = f"{env_name} ({field_name})"
    if isinstance(value, bool) or not isinstance(value, (int, float) if kind is float else int):
        raise ValueError(f"{label} must be {'a number' if kind is float else 'an integer'}, got {value!r}")
    if kind is float:
        try:  # 10**1000 is an int, so isfinite() alone misses it; float() overflows instead
            finite = math.isfinite(float(value))
        except OverflowError:
            finite = False
        if not finite:  # nan defeats every comparison below; repr(10**1000) itself would fail
            shown = repr(value) if isinstance(value, float) else "an oversized integer"
            raise ValueError(f"{label} must be a finite number, got {shown}")
    if value < minimum:
        raise ValueError(f"{label} must be >= {minimum}, got {value!r}")


_BOOL_FIELDS = ("behind_tls_proxy", "allow_reuse", "allow_unauthenticated_claim", "podman_cleanup")


def _check_transport_types(config: Any) -> None:
    """Security switches must be real bools and the TLS paths str | None: a truthy "false" or 1 must
    not unlock a non-loopback plaintext listener (or flip reuse/auth/cleanup behavior)."""
    for name in _BOOL_FIELDS:
        v = getattr(config, name)
        if not isinstance(v, bool):
            raise ValueError(f"{name} must be a bool, got {type(v).__name__}")
    for name in ("ssl_certfile", "ssl_keyfile"):
        v = getattr(config, name)
        if v is not None and not isinstance(v, str):
            raise ValueError(f"{name} must be a string path or None, got {type(v).__name__}")


def _env_list(env: Mapping[str, str], name: str) -> tuple[str, ...]:
    return tuple(x.strip() for x in env.get(name, "").split(",") if x.strip())


def _env_json(env: Mapping[str, str], name: str) -> Any:
    v = env.get(name)
    if v is None or v.strip() == "":
        return None
    try:
        return json.loads(v)
    except ValueError:
        raise ValueError(f"{name} must be valid JSON") from None


@dataclass(frozen=True)
class RouterConfig:
    backends: tuple[str, ...] = ()
    driver: str = "static"  # "static" | "podman"
    allow_reuse: bool = False
    idle_ttl_s: float = 300.0
    drain_timeout_s: float = 10.0
    reaper_interval_s: float = 5.0
    connect_timeout_s: float = 2.0
    read_timeout_s: float = 30.0
    health_timeout_s: float = 2.0
    start_timeout_s: float = 60.0
    health_poll_interval_s: float = 0.05
    unhealthy_threshold: int = 2
    quarantine_retry_s: float = 5.0
    max_body_bytes: int = 1 << 20
    max_response_bytes: int = 64 << 20
    admin_token: Optional[str] = None
    # Claim auth: ROUTER_CLAIM_TOKENS = {"<token>": ["tenant-a", ...] | ["*"]}; ROUTER_CLAIM_TOKEN = one
    # control-plane token allowing "*". With neither, the router refuses to start unless
    # allow_unauthenticated_claim is set AND it listens on loopback (claims then only from loopback).
    claim_tokens: Optional[Mapping[str, Any]] = None
    claim_token: Optional[str] = None
    allow_unauthenticated_claim: bool = False
    listen_host: str = "127.0.0.1"
    # Claim/admin/lease tokens travel in plain Authorization headers, so a non-loopback listen_host is
    # refused unless the router serves TLS itself (ssl_certfile + ssl_keyfile, passed to uvicorn by
    # `python router.py`) or the operator asserts that a TLS-terminating proxy fronts it.
    behind_tls_proxy: bool = False
    ssl_certfile: Optional[str] = None
    ssl_keyfile: Optional[str] = None
    max_backend_failures: int = 3  # consecutive query 5xx/transport failures before quarantine (reload: 1st)
    max_inflight_per_slot: int = 8  # concurrent proxied requests per slot; more -> 429
    proxy_workers: int = 32  # dedicated thread pool for blocking backend proxy I/O
    recycle_workers: int = 4
    # PodmanDriver
    podman_bin: str = "podman"
    podman_image: str = ""
    podman_pool_size: int = 2
    podman_base_port: int = 18081
    podman_snapshot_dir: str = ""
    podman_name_prefix: str = "tenant-pool"
    podman_memory: str = "2g"
    podman_cpus: str = "2"
    podman_tmpfs_size: str = "512m"
    podman_pids_limit: str = "512"
    podman_env: tuple[str, ...] = ("POLARS_MAX_THREADS=2", "DUCKDB_THREADS=2")
    podman_extra_args: tuple[str, ...] = ()  # allowlisted resource-limit flags only (PODMAN_EXTRA_FLAGS)
    podman_cleanup: bool = True
    podman_timeout_s: float = 120.0

    def __post_init__(self) -> None:
        # Single place for numeric validation, so a directly constructed RouterConfig(...) cannot carry
        # NaN/Inf, zero worker counts or non-positive timeouts past the checks from_env() used to do.
        for name in _NUMERIC_FIELDS:
            _check_number(name, getattr(self, name))
        # Security switches must be real bools ("false" is truthy) and TLS paths str | None.
        _check_transport_types(self)

    @classmethod
    def from_env(cls, env: Optional[Mapping[str, str]] = None) -> "RouterConfig":
        e = os.environ if env is None else env
        d = cls()
        if (e.get("ROUTER_ALLOWED_BACKEND_HOSTS") or "").strip():
            raise ValueError("ROUTER_ALLOWED_BACKEND_HOSTS was removed: backends speak unauthenticated plaintext "
                             "HTTP, so only loopback backends (127.0.0.1, ::1, localhost) are supported")
        try:
            extra = tuple(shlex.split(e.get("ROUTER_PODMAN_EXTRA_ARGS", "")))
        except ValueError:
            raise ValueError("ROUTER_PODMAN_EXTRA_ARGS is not a valid shell-quoted argument list") from None
        numbers = {name: _env_num(e, env_name, getattr(d, name), kind)
                   for name, (env_name, kind, _) in _NUMERIC_FIELDS.items()}
        return cls(
            backends=_env_list(e, "ROUTER_BACKENDS"),
            driver=e.get("ROUTER_DRIVER", d.driver).strip().lower() or d.driver,
            allow_reuse=_env_bool(e, "ROUTER_ALLOW_REUSE", d.allow_reuse),
            admin_token=e.get("ROUTER_ADMIN_TOKEN") or None,
            claim_tokens=_env_json(e, "ROUTER_CLAIM_TOKENS"),
            claim_token=e.get("ROUTER_CLAIM_TOKEN") or None,
            allow_unauthenticated_claim=_env_bool(e, "ROUTER_ALLOW_UNAUTHENTICATED_CLAIM", False),
            listen_host=(e.get("ROUTER_HOST") or d.listen_host).strip(),
            behind_tls_proxy=_env_bool(e, "ROUTER_BEHIND_TLS_PROXY", False),
            ssl_certfile=(e.get("ROUTER_SSL_CERTFILE") or "").strip() or None,
            ssl_keyfile=(e.get("ROUTER_SSL_KEYFILE") or "").strip() or None,
            podman_bin=e.get("ROUTER_PODMAN_BIN", d.podman_bin),
            podman_image=e.get("ROUTER_PODMAN_IMAGE", d.podman_image),
            podman_snapshot_dir=e.get("ROUTER_PODMAN_SNAPSHOT_DIR", d.podman_snapshot_dir),
            podman_name_prefix=e.get("ROUTER_PODMAN_NAME_PREFIX", d.podman_name_prefix),
            podman_memory=e.get("ROUTER_PODMAN_MEMORY", d.podman_memory),
            podman_cpus=e.get("ROUTER_PODMAN_CPUS", d.podman_cpus),
            podman_tmpfs_size=e.get("ROUTER_PODMAN_TMPFS_SIZE", d.podman_tmpfs_size),
            podman_pids_limit=e.get("ROUTER_PODMAN_PIDS_LIMIT", d.podman_pids_limit),
            podman_env=_env_list(e, "ROUTER_PODMAN_ENV") if "ROUTER_PODMAN_ENV" in e else d.podman_env,
            podman_extra_args=extra,
            podman_cleanup=_env_bool(e, "ROUTER_PODMAN_CLEANUP", d.podman_cleanup),
            **numbers,
        )


# ------------------------------------------------------------------------ backends
@dataclass(frozen=True)
class Backend:
    """Address of one tenant container. Internal only: never returned to API clients."""

    host: str
    port: int
    name: Optional[str] = None  # Podman container name

    def __str__(self) -> str:  # for logs only
        return self.name or f"{self.host}:{self.port}"


def parse_backend_url(url: str) -> Backend:
    """http://<loopback host>:<port> only. Raises ValueError.

    app.py backends speak unauthenticated plaintext HTTP, so only loopback is accepted. Non-loopback
    backends need mTLS plus per-slot backend auth, which this PoC does not implement.
    """
    if not isinstance(url, str) or not url or any(c.isspace() or ord(c) < 0x20 or ord(c) == 0x7F for c in url):
        raise ValueError("backend URL must be a non-empty string without whitespace/control characters")
    u = urllib.parse.urlsplit(url)
    if u.scheme != "http":
        raise ValueError(f"backend URL must use http:// (got scheme {u.scheme!r})")
    if "@" in u.netloc:
        raise ValueError("backend URL must not contain userinfo")
    if u.path not in ("", "/") or u.query or u.fragment or "?" in url or "#" in url:
        raise ValueError("backend URL must not contain a path, query or fragment")
    host = (u.hostname or "").lower()
    try:
        port = u.port
    except ValueError:
        raise ValueError("backend URL has an invalid port") from None
    if not host:
        raise ValueError("backend URL has no host")
    if port is None or not 1 <= port <= 65535:
        raise ValueError("backend URL must have an explicit port 1..65535")
    if host not in LOOPBACK_HOSTS:
        raise ValueError(f"backend host {host!r} is not loopback (127.0.0.1, ::1, localhost): backends speak "
                         "unauthenticated plaintext HTTP; non-loopback needs mTLS + per-slot backend auth")
    return Backend(host, port)


class BackendError(Exception):
    """Transport-level failure talking to a backend. The message is for logs, never for clients."""


def _reject_constant(name: str) -> Any:
    raise ValueError(f"non-finite JSON number {name!r}")


def _finite_float(text: str) -> float:
    f = float(text)
    if not math.isfinite(f):  # 1e999 parses to inf
        raise ValueError("non-finite JSON number")
    return f


def strict_json_loads(data: Any) -> Any:
    """json.loads that rejects NaN / Infinity / -Infinity and overflowing floats such as 1e999 (Python
    accepts them by default, but they are not JSON, and Starlette renders with allow_nan=False, so they
    would only fail later). Raises ValueError (RecursionError on absurd nesting becomes ValueError)."""
    try:
        return json.loads(data, parse_constant=_reject_constant, parse_float=_finite_float)
    except RecursionError:
        raise ValueError("JSON nested too deeply") from None


def json_safe(obj: Any) -> bool:
    """True if `obj` renders exactly as Starlette's JSONResponse renders it: strict JSON (no
    NaN/Infinity, only JSON types, not too deep) with ensure_ascii=False, encoded as UTF-8. The UTF-8
    step rejects unpaired surrogates such as "\\ud800", which ensure_ascii=True would silently escape."""
    try:
        json.dumps(obj, ensure_ascii=False, allow_nan=False, indent=None, separators=(",", ":")).encode("utf-8")
    except (UnicodeEncodeError, ValueError, TypeError, RecursionError):
        return False
    return True


@dataclass
class BackendResponse:
    status: int
    body: bytes

    def json(self) -> Any:
        """Strictly parsed body, or None if it is not strict JSON (NaN, Infinity, too deep, not UTF-8)."""
        try:
            return strict_json_loads(self.body)
        except (ValueError, UnicodeDecodeError, TypeError, RecursionError):
            return None


class BackendClient:
    """Minimal stdlib HTTP/1.1 client: no redirects, no proxy env vars, bounded timeouts and sizes.

    Only the headers built here are sent: client headers (Authorization, Host, hop-by-hop, cookies)
    are never forwarded to a backend.
    """

    def __init__(self, connect_timeout_s: float, read_timeout_s: float, max_response_bytes: int):
        self.connect_timeout_s = connect_timeout_s
        self.read_timeout_s = read_timeout_s
        self.max_response_bytes = max_response_bytes

    def request(self, backend: Backend, method: str, path: str, payload: Any = None,
                timeout: Optional[float] = None) -> BackendResponse:
        headers = {"Accept": "application/json", "Connection": "close"}
        body = None
        if payload is not None:
            body = json.dumps(payload, separators=(",", ":")).encode()
            headers["Content-Type"] = "application/json"
        elif method == "POST":
            body = b""
        conn = http.client.HTTPConnection(backend.host, backend.port, timeout=self.connect_timeout_s)
        try:
            conn.connect()
            conn.sock.settimeout(timeout if timeout is not None else self.read_timeout_s)
            conn.request(method, path, body=body, headers=headers)
            resp = conn.getresponse()
            data = resp.read(self.max_response_bytes + 1)
            if len(data) > self.max_response_bytes:
                raise BackendError("backend response too large")
            return BackendResponse(resp.status, data)
        except BackendError:
            raise
        except (OSError, http.client.HTTPException, ValueError) as e:
            raise BackendError(f"{method} {path} on {backend}: {type(e).__name__}: {e}") from e
        finally:
            conn.close()


# --------------------------------------------------------------------- redaction
_URL_RE = re.compile(r"\b[a-z][a-z0-9+.-]*://\S+", re.I)
_HOSTPORT_RE = re.compile(r"\b(?:\d{1,3}(?:\.\d{1,3}){3}|localhost)(?::\d+)?\b|\[[0-9a-fA-F:]+\](?::\d+)?")
# DNS name with a port (pool-1.internal:8080, db:5432). The lookahead requires a letter inside the
# name, so plain number pairs such as "LINE 1:5" in engine errors are kept.
_DNS_HOSTPORT_RE = re.compile(
    r"\b(?=[A-Za-z0-9.-]*[A-Za-z])[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
    r"(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)*:\d{1,5}\b")
_PATH_RE = re.compile(r"(?<![\w.<])/[^\s'\",;)\]}]+")
_TRACEBACK_RE = re.compile(r"Traceback \(most recent call last\).*", re.S)
_CONTAINER_ID_RE = re.compile(r"\b[0-9a-f]{64}\b")
_CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")
SENSITIVE_KEYS = frozenset({"snapshot_dir", "pid"})


def has_control(s: str) -> bool:
    """True if `s` contains an ASCII control character (\\n, \\r, \\t, NUL, DEL, ...)."""
    return _CONTROL_RE.search(s) is not None


def container_names_re(prefix: str) -> re.Pattern:
    """Matches managed container names `<prefix>-<n>` as whole names (not inside longer names)."""
    return re.compile(rf"(?<![A-Za-z0-9_.-]){re.escape(prefix)}-[0-9]+(?![A-Za-z0-9_.-])")


def redact(text: Any, limit: int = 500, names_re: Optional[re.Pattern] = None) -> str:
    """Strip URLs, host:port pairs (IPv4, [IPv6], localhost and DNS names), managed container names
    (names_re), 64-hex container IDs, absolute paths (/snapshots/..., /tmp/...) and tracebacks."""
    s = str(text)
    s = _TRACEBACK_RE.sub("<traceback>", s)
    s = _URL_RE.sub("<url>", s)
    s = _HOSTPORT_RE.sub("<host>", s)
    s = _DNS_HOSTPORT_RE.sub("<host>", s)  # also "tenant-pool-0:8080" as a whole
    if names_re is not None:
        s = names_re.sub("<container>", s)
    s = _CONTAINER_ID_RE.sub("<container-id>", s)
    s = _PATH_RE.sub("<path>", s)
    return s if len(s) <= limit else s[: limit - 3] + "..."


def sanitize(obj: Any) -> Any:
    """Drop keys that reveal backend internals (absolute snapshot paths, pids) from upstream JSON."""
    if isinstance(obj, dict):
        return {k: sanitize(v) for k, v in obj.items() if k not in SENSITIVE_KEYS}
    if isinstance(obj, list):
        return [sanitize(v) for v in obj]
    return obj


def upstream_error(resp: BackendResponse, names_re: Optional[re.Pattern] = None) -> str:
    """Redacted, client-safe message for a backend 4xx response."""
    body = resp.json()
    msg: Any = None
    if isinstance(body, dict):
        msg = body.get("error", body.get("detail"))
    if isinstance(msg, list):  # FastAPI 422 detail list: keep loc + msg, never the echoed input
        parts = []
        for item in msg[:10]:
            if isinstance(item, dict):
                loc = ".".join(str(x) for x in item.get("loc", ()) if x != "body")
                parts.append(f"{loc}: {item.get('msg', 'invalid')}" if loc else str(item.get("msg", "invalid")))
        msg = "; ".join(parts) or None
    return redact(msg, names_re=names_re) if msg else f"backend rejected the request (HTTP {resp.status})"


class RouterError(Exception):
    def __init__(self, status: int, message: str, headers: Optional[dict] = None):
        super().__init__(message)
        self.status = status
        self.message = message
        self.headers = headers or {}


def is_name(value: Any) -> bool:
    return isinstance(value, str) and NAME_RE.fullmatch(value) is not None


def check_name(kind: str, value: Any) -> str:
    if not is_name(value):
        raise RouterError(400, f"invalid {kind}: must match {NAME_RE.pattern}")
    return value


def _digest(token: Optional[str]) -> bytes:
    return hashlib.sha256((token or "").encode("utf-8", "surrogatepass")).digest()


def _digest_equals(presented: Optional[str], expected_digest: bytes) -> bool:
    # Compare fixed-length digests so neither the content nor the length leaks through timing.
    return hmac.compare_digest(_digest(presented), expected_digest) and bool(presented)


def is_loopback_host(host: Any) -> bool:
    """True only for 127.0.0.1, ::1 or localhost (also spelled "[::1]" or "0:0:0:0:0:0:0:1": IP
    literals are normalized with ipaddress). Anything else (0.0.0.0, ::, LAN IPs, DNS names, other
    127.x addresses, IPv4-mapped IPv6) is not loopback."""
    if not isinstance(host, str):
        return False
    h = host.strip().lower()
    if h.startswith("[") and h.endswith("]"):
        h = h[1:-1]
    if h == "localhost":
        return True
    try:
        return str(ipaddress.ip_address(h)) in LOOPBACK_HOSTS
    except ValueError:
        return False


def check_listen_transport(config: RouterConfig) -> None:
    """Refuse to expose bearer tokens over plaintext HTTP. Raises ValueError.

    A non-loopback listen_host requires either TLS served by the router itself (ssl_certfile AND
    ssl_keyfile; `python router.py` passes them to uvicorn) or behind_tls_proxy=True
    (ROUTER_BEHIND_TLS_PROXY=1), an explicit operator assertion that a TLS-terminating proxy is the
    only way to reach the listener."""
    _check_transport_types(config)
    if bool(config.ssl_certfile) != bool(config.ssl_keyfile):
        raise ValueError("ROUTER_SSL_CERTFILE and ROUTER_SSL_KEYFILE must be set together")
    if is_loopback_host(config.listen_host) or config.ssl_certfile or config.behind_tls_proxy:
        return
    raise ValueError(f"ROUTER_HOST={config.listen_host!r} is not loopback and the router would accept claim, "
                     "admin and lease tokens over plaintext HTTP: set ROUTER_SSL_CERTFILE + ROUTER_SSL_KEYFILE, "
                     "or ROUTER_BEHIND_TLS_PROXY=1 if a TLS-terminating proxy fronts the router")


def without_secrets(config: RouterConfig) -> RouterConfig:
    """Copy of `config` with every plaintext token removed (admin, claim map, control-plane claim)."""
    return replace(config, admin_token=None, claim_tokens=None, claim_token=None)


ALL_TENANTS = "*"


def claim_scopes(config: RouterConfig) -> list[tuple[bytes, frozenset]]:
    """Validate claim-token config -> [(sha256(token), allowed tenant_ids or {"*"})]. Raises ValueError."""
    raw: dict[str, Any] = {}
    if config.claim_tokens is not None:
        if not isinstance(config.claim_tokens, Mapping):
            raise ValueError('ROUTER_CLAIM_TOKENS must be a JSON object {"<token>": ["<tenant_id>", ...] | ["*"]}')
        raw.update(config.claim_tokens)
    merged: dict[str, set] = {}
    for token, tenants in raw.items():
        if not _valid_secret(token):
            raise ValueError(f"ROUTER_CLAIM_TOKENS keys must be tokens of {MIN_SECRET_LEN}..{MAX_TOKEN_LEN} chars "
                             "without whitespace/control characters (e.g. `openssl rand -hex 32`)")
        if not isinstance(tenants, list) or not tenants:
            raise ValueError("ROUTER_CLAIM_TOKENS values must be non-empty lists of tenant_ids (or [\"*\"])")
        for t in tenants:
            if t != ALL_TENANTS and not is_name(t):
                # never echo the token or the value: config errors end up in logs
                raise ValueError("ROUTER_CLAIM_TOKENS: invalid tenant_id in a token's tenant list")
        merged.setdefault(token, set()).update(tenants)
    if config.claim_token is not None:
        if not _valid_secret(config.claim_token):
            raise ValueError(f"ROUTER_CLAIM_TOKEN must be {MIN_SECRET_LEN}..{MAX_TOKEN_LEN} chars without "
                             "whitespace/control characters (e.g. `openssl rand -hex 32`)")
        merged.setdefault(config.claim_token, set()).add(ALL_TENANTS)
    return [(_digest(tok), frozenset(ts)) for tok, ts in merged.items()]


def _valid_token(token: Any) -> bool:
    """Shape check for a presented token (claim, admin, lease): 1..512 chars, no whitespace/control."""
    return (isinstance(token, str) and 0 < len(token) <= MAX_TOKEN_LEN and not has_control(token)
            and not any(c.isspace() for c in token))


def _valid_secret(token: Any) -> bool:
    """A *configured* claim/admin token: a valid token of at least MIN_SECRET_LEN chars (>= 128 bits
    when hex-encoded), so it cannot be guessed."""
    return _valid_token(token) and len(token) >= MIN_SECRET_LEN


# ------------------------------------------------------------------------ drivers
class DriverError(Exception):
    pass


ReplaceHook = Callable[[int, Backend], Optional[Backend]]


class StaticDriver:
    """Fixed, pre-started backends. Without a replace hook a used backend cannot be recycled, so
    under ROUTER_ALLOW_REUSE=0 a released slot is RETIRED (restart that backend process and the
    router to get it back)."""

    name = "static"
    names_re: Optional[re.Pattern] = None  # no managed container names to redact

    def __init__(self, urls: tuple[str, ...] | list[str], replace_hook: Optional[ReplaceHook] = None):
        if not urls:
            raise ValueError("ROUTER_BACKENDS is empty: give at least one http://127.0.0.1:<port> backend")
        self.backends = [parse_backend_url(u) for u in urls]
        if len({(b.host, b.port) for b in self.backends}) != len(self.backends):
            raise ValueError("ROUTER_BACKENDS contains duplicates")
        self.replace_hook = replace_hook

    def start(self) -> list[Backend]:
        return list(self.backends)

    def replace(self, index: int, old: Backend) -> Optional[Backend]:
        """Return a fresh, unbound backend for slot `index`, or None if this driver cannot."""
        fresh = self.replace_hook(index, old) if self.replace_hook else None
        if fresh is not None and fresh.host not in LOOPBACK_HOSTS:
            raise DriverError("replacement backend is not loopback")
        return fresh

    def shutdown(self, force: bool = False) -> None:
        pass


_ENV_ITEM_RE = re.compile(r"\A[A-Za-z_][A-Za-z0-9_]*=[^\s]*\Z")
_PREFIX_RE = re.compile(r"\A[a-z0-9][a-z0-9_.-]{0,40}\Z")
_IMAGE_RE = re.compile(r"\A[A-Za-z0-9][A-Za-z0-9._/:@-]{0,254}\Z")
# Strictly positive decimal: Podman reads "0" / "0.0" as "no CPU limit", so the lookahead requires at
# least one non-zero digit. Plain digits only, so the value is always finite (no nan/inf/exponents).
_CPUS_RE = re.compile(r"\A(?=[0-9.]*[1-9])[0-9]{1,4}(?:\.[0-9]{1,3})?\Z")
# Sizes must be > 0: Podman reads a zero --memory / --memory-reservation / --memory-swap / tmpfs size
# ("0", "0m", "0g", ...) as "no limit". A leading non-zero digit rules out zero and leading zeros.
_MEM_RE = re.compile(r"\A[1-9][0-9]{0,11}[bkmgBKMG]?\Z")
_TMPFS_SIZE_RE = re.compile(r"\A[1-9][0-9]{0,11}[kmgKMG]?\Z")
_PODMAN_LIMITS = {  # config field -> (env var, fullmatch pattern)
    "podman_memory": ("ROUTER_PODMAN_MEMORY", _MEM_RE),
    "podman_cpus": ("ROUTER_PODMAN_CPUS", _CPUS_RE),
    "podman_tmpfs_size": ("ROUTER_PODMAN_TMPFS_SIZE", _TMPFS_SIZE_RE),
    "podman_pids_limit": ("ROUTER_PODMAN_PIDS_LIMIT", re.compile(r"\A[1-9][0-9]{0,6}\Z")),
}
# ROUTER_PODMAN_EXTRA_ARGS allowlist: resource limits only, each with a strict value pattern. Anything
# else (--privileged, --cap-add, --security-opt, -v/--volume, --mount, --network, --user, --device,
# --pid, --ipc, -e, -p, a second image, ...) is rejected, so the fixed hardening cannot be overridden.
PODMAN_EXTRA_FLAGS: dict[str, re.Pattern] = {
    "--cpus": _CPUS_RE,  # > 0: "--cpus 0" would mean no CPU limit
    "--cpu-shares": re.compile(r"\A[1-9][0-9]{0,5}\Z"),  # no 0 (Podman default/unset)
    "--memory": _MEM_RE,
    "--memory-reservation": _MEM_RE,
    "--memory-swap": _MEM_RE,  # no -1 (unlimited swap)
    "--pids-limit": re.compile(r"\A[1-9][0-9]{0,6}\Z"),  # no -1/0 (unlimited)
    "--oom-score-adj": re.compile(r"\A(?:1000|[1-9][0-9]{0,2}|0)\Z"),  # 0..1000: never protect pool containers
}


def validate_extra_args(args: tuple[str, ...] | list[str]) -> list[str]:
    """Normalize allowlisted `--flag value` / `--flag=value` pairs to argv. Raises ValueError."""
    out: list[str] = []
    it = iter(args)
    for arg in it:
        if not isinstance(arg, str) or has_control(arg):
            raise ValueError("ROUTER_PODMAN_EXTRA_ARGS: arguments must not contain control characters")
        flag, eq, value = arg.partition("=")
        if flag not in PODMAN_EXTRA_FLAGS:
            raise ValueError(f"ROUTER_PODMAN_EXTRA_ARGS: flag {flag[:40]!r} is not allowed (allowed: "
                             f"{', '.join(sorted(PODMAN_EXTRA_FLAGS))})")
        if not eq:
            value = next(it, None)
            if value is None:
                raise ValueError(f"ROUTER_PODMAN_EXTRA_ARGS: {flag} needs a value")
        if not PODMAN_EXTRA_FLAGS[flag].fullmatch(value):
            raise ValueError(f"ROUTER_PODMAN_EXTRA_ARGS: invalid value for {flag} "
                             f"(must match {PODMAN_EXTRA_FLAGS[flag].pattern})")
        out += [flag, value]
    return out


LABEL_MANAGED = "ehgraph.router.managed"
LABEL_POOL = "ehgraph.router.pool"
LABEL_SLOT = "ehgraph.router.slot"
_CONTAINER_ID_FULL_RE = re.compile(r"\A[0-9a-f]{64}\Z")


class ForeignContainerError(DriverError):
    """A container with a slot's name exists but does not carry this router's ownership labels."""


class PodmanDriver:
    """Rootless Podman lifecycle: one container per slot on 127.0.0.1:<base_port + index>.

    replace() destroys the used container (`podman rm -f <id>`) and starts a fresh, unbound one under
    the same name and port. A container is only ever removed after `podman container inspect` shows
    this router's ownership labels (managed=true, same pool prefix, same slot), and it is removed by the
    64-hex ID that inspect returned (not by name), so a container swapped in under the same name after
    the check is never touched. A foreign container with a slot's name raises ForeignContainerError and
    is left alone. Commands are argv lists (no shell); besides the fixed hardening flags only validated
    limits and allowlisted ROUTER_PODMAN_EXTRA_ARGS are passed. Runs only where the image is native.
    """

    name = "podman"

    def __init__(self, config: RouterConfig, runner: Callable[..., subprocess.CompletedProcess] = subprocess.run):
        c = without_secrets(config)  # the driver never needs the tokens, however it is constructed
        if not c.podman_image or not _IMAGE_RE.fullmatch(c.podman_image):
            raise ValueError("ROUTER_PODMAN_IMAGE is required for ROUTER_DRIVER=podman and must be an image reference")
        if not c.podman_snapshot_dir or not os.path.isabs(c.podman_snapshot_dir) or any(
            ch in c.podman_snapshot_dir for ch in ":,\n\r\0"
        ):
            raise ValueError("ROUTER_PODMAN_SNAPSHOT_DIR must be an absolute host path without ':' or ','")
        if not _PREFIX_RE.fullmatch(c.podman_name_prefix):
            raise ValueError("ROUTER_PODMAN_NAME_PREFIX must match " + _PREFIX_RE.pattern)
        if c.podman_base_port + c.podman_pool_size - 1 > 65535:
            raise ValueError("ROUTER_PODMAN_BASE_PORT + ROUTER_PODMAN_POOL_SIZE exceeds 65535")
        for fld, (env_name, pattern) in _PODMAN_LIMITS.items():
            if not pattern.fullmatch(str(getattr(c, fld))):
                raise ValueError(f"{env_name} must match {pattern.pattern}, got {getattr(c, fld)!r}")
        if not c.podman_bin or has_control(c.podman_bin):
            raise ValueError("ROUTER_PODMAN_BIN must be a non-empty path without control characters")
        bad = [x for x in c.podman_env if has_control(x) or not _ENV_ITEM_RE.fullmatch(x)]
        if bad:
            raise ValueError(f"ROUTER_PODMAN_ENV items must be NAME=value without whitespace: {len(bad)} invalid")
        self.extra_args = validate_extra_args(c.podman_extra_args)
        self.config = c
        self.runner = runner
        self.names_re = container_names_re(c.podman_name_prefix)

    def container_name(self, index: int) -> str:
        return f"{self.config.podman_name_prefix}-{index}"

    def port(self, index: int) -> int:
        return self.config.podman_base_port + index

    def _podman(self, *args: str, check: bool = True) -> subprocess.CompletedProcess:
        argv = [self.config.podman_bin, *args]
        try:
            cp = self.runner(argv, capture_output=True, text=True, timeout=self.config.podman_timeout_s, check=False)
        except (OSError, subprocess.SubprocessError) as e:
            raise DriverError(f"podman {args[0]} failed: {type(e).__name__}") from e
        if check and cp.returncode != 0:
            log.warning("podman %s rc=%s: %s", args[0], cp.returncode, (cp.stderr or "").strip()[:500])
            raise DriverError(f"podman {args[0]} failed (rc={cp.returncode})")
        return cp

    def run_args(self, index: int) -> list[str]:
        c = self.config
        args = [
            "run", "-d", "--name", self.container_name(index),
            "--label", f"{LABEL_MANAGED}=true",
            "--label", f"{LABEL_POOL}={c.podman_name_prefix}",
            "--label", f"{LABEL_SLOT}={index}",
            "-p", f"127.0.0.1:{self.port(index)}:8080",
            "--read-only", "--tmpfs", f"/tmp:rw,size={c.podman_tmpfs_size},mode=1777",
            "-v", f"{c.podman_snapshot_dir}:/snapshots:ro,z",
            "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
            "--memory", c.podman_memory, "--cpus", c.podman_cpus, "--pids-limit", c.podman_pids_limit,
            *self.extra_args,
        ]
        for item in c.podman_env:
            args += ["-e", item]
        if c.allow_reuse:
            args += ["-e", "ALLOW_TENANT_REUSE=1"]
        return [*args, c.podman_image]

    def owned_id(self, index: int) -> Optional[str]:
        """ID of slot `index`'s container if it exists and carries our ownership labels, None if absent.

        Raises ForeignContainerError if a container with that name exists without our labels (or the
        inspect output cannot be verified), DriverError if Podman itself fails."""
        name = self.container_name(index)
        cp = self._podman("container", "exists", name, check=False)
        if cp.returncode == 1:
            return None
        if cp.returncode != 0:
            raise DriverError(f"podman container exists failed (rc={cp.returncode})")
        # No --format: Go templates over .Id/.Config.Labels fail on some Podman 4.x builds (4.9.3: "can't
        # evaluate field Id in type interface {}"). Plain inspect returns a 1-element JSON list everywhere.
        cp = self._podman("container", "inspect", name)
        try:
            info = json.loads((cp.stdout or "").strip() or "null")
        except ValueError:
            info = None
        entry = info[0] if isinstance(info, list) and len(info) == 1 and isinstance(info[0], dict) else None
        cid = entry.get("Id") if entry is not None else None
        config = entry.get("Config") if entry is not None else None
        labels = config.get("Labels") if isinstance(config, dict) else None
        if (not isinstance(cid, str) or not _CONTAINER_ID_FULL_RE.fullmatch(cid) or not isinstance(labels, dict)
                or labels.get(LABEL_MANAGED) != "true"
                or labels.get(LABEL_POOL) != self.config.podman_name_prefix
                or labels.get(LABEL_SLOT) != str(index)):
            raise ForeignContainerError(
                f"container {name!r} exists but is not managed by this router pool "
                f"(needs labels {LABEL_MANAGED}=true, {LABEL_POOL}={self.config.podman_name_prefix}, "
                f"{LABEL_SLOT}={index}); refusing to remove it")
        return cid

    def _remove(self, index: int) -> None:
        cid = self.owned_id(index)
        if cid is not None:
            self._podman("rm", "-f", "--ignore", cid)  # by the verified ID, never by name

    def _start(self, index: int) -> Backend:
        self._remove(index)
        self._podman(*self.run_args(index))
        return Backend("127.0.0.1", self.port(index), self.container_name(index))

    def start(self) -> list[Backend]:
        out = []
        i = -1
        try:
            for i in range(self.config.podman_pool_size):
                try:
                    out.append(self._start(i))
                except ForeignContainerError:
                    raise  # never adopt or destroy somebody else's container: refuse to start
                except DriverError as e:  # slot starts unhealthy -> quarantined -> retried by the reaper
                    log.warning("slot %d: initial container start failed: %s", i, e)
                    out.append(Backend("127.0.0.1", self.port(i), self.container_name(i)))
        except BaseException:
            # A failed start must not leak the containers it already ran (regardless of podman_cleanup:
            # nothing else will ever own them), including slot i, which an interrupt may hit after its
            # `podman run`. _remove() re-verifies ownership labels, so a foreign container is never touched.
            self._remove_slots(range(i + 1))
            raise
        return out

    def _remove_slots(self, indices) -> None:
        for i in indices:
            try:
                self._remove(i)
            except DriverError as e:
                log.warning("slot %d: not removed: %s", i, e)

    def replace(self, index: int, old: Backend) -> Optional[Backend]:
        return self._start(index)  # ownership check + rm -f + run (raises DriverError on failure)

    def shutdown(self, force: bool = False) -> None:
        """Remove the pool's containers if podman_cleanup is set; force=True (rollback of a failed
        Router.start()) removes them regardless, since nothing else will ever own them."""
        if not (force or self.config.podman_cleanup):
            return
        self._remove_slots(range(self.config.podman_pool_size))


# ---------------------------------------------------------------------------- pool
class SlotState(str, enum.Enum):
    STARTING = "starting"
    FREE = "free"
    CLAIMING = "claiming"
    BOUND = "bound"
    DRAINING = "draining"
    RECYCLING = "recycling"
    QUARANTINED = "quarantined"
    RETIRED = "retired"


S = SlotState
_LEASED_STATES = (S.CLAIMING, S.BOUND)


@dataclass(eq=False)
class Slot:
    index: int
    backend: Backend
    state: SlotState = S.STARTING
    generation: int = 0
    tenant_id: Optional[str] = None
    snapshot_version: Optional[str] = None
    lease_hash: Optional[bytes] = None
    inflight: int = 0
    last_activity: float = field(default_factory=time.monotonic)
    bound_at: Optional[float] = None
    health_failures: int = 0  # consecutive failed reaper /v1/health probes
    request_failures: int = 0  # consecutive proxied 5xx/transport failures (health probes never reset it)
    reloading: bool = False
    reload_epoch: int = 0  # bumped when a reload starts: health probes that overlap a reload are ignored
    last_error: Optional[str] = None
    recycles: int = 0
    next_retry_at: float = 0.0


@dataclass(frozen=True)
class Lease:
    slot: Slot
    generation: int
    backend: Backend


_RETRY = object()


class Router:
    def __init__(self, config: RouterConfig, driver, client: Optional[BackendClient] = None):
        self._claim_scopes = claim_scopes(config)
        if not self._claim_scopes:
            if not config.allow_unauthenticated_claim:
                raise ValueError("claim authentication is required: set ROUTER_CLAIM_TOKENS (tenant-scoped) or "
                                 "ROUTER_CLAIM_TOKEN (control plane), or ROUTER_ALLOW_UNAUTHENTICATED_CLAIM=1 "
                                 "for a loopback-only dev router")
            if not is_loopback_host(config.listen_host):
                raise ValueError("ROUTER_ALLOW_UNAUTHENTICATED_CLAIM=1 is only allowed when listening on loopback "
                                 f"(ROUTER_HOST={config.listen_host!r})")
        check_listen_transport(config)
        if config.admin_token is not None and not _valid_secret(config.admin_token):
            raise ValueError(f"ROUTER_ADMIN_TOKEN must be {MIN_SECRET_LEN}..{MAX_TOKEN_LEN} chars without "
                             "whitespace/control characters (e.g. `openssl rand -hex 32`)")
        # Keep only SHA-256 digests of all three token types: the retained config is a copy with every
        # plaintext token removed (nothing below reads config.admin_token / claim_tokens / claim_token).
        self._admin_hash: Optional[bytes] = _digest(config.admin_token) if config.admin_token else None
        self.config = without_secrets(config)
        self.driver = driver
        self._names_re: Optional[re.Pattern] = getattr(driver, "names_re", None)
        self.client = client or BackendClient(config.connect_timeout_s, config.read_timeout_s,
                                              config.max_response_bytes)
        self._cond = threading.Condition(threading.Lock())
        self._slots: list[Slot] = []
        self._tenants: dict[str, Slot] = {}
        self._stop = threading.Event()
        self._reaper: Optional[threading.Thread] = None
        self._executor: Optional[concurrent.futures.ThreadPoolExecutor] = None
        # Blocking backend proxy I/O (queries, history, reload) runs here, never on Starlette's shared
        # worker pool, so slow tenant queries cannot starve /v1/health, /v1/pool, /v1/claim, release.
        self.proxy_executor: Optional[concurrent.futures.ThreadPoolExecutor] = None
        self._driver_ops = 0  # driver.replace() calls in progress (guarded by _cond)
        self._proxy_active = 0  # proxy jobs submitted and not yet done (queued or running; guarded by _cond)
        self._started = False
        self._stopped = False
        self._dummy_hash = hashlib.sha256(secrets.token_bytes(32)).digest()

    def redact(self, text: Any, limit: int = 500) -> str:
        return redact(text, limit, self._names_re)

    @property
    def unauthenticated_claims(self) -> bool:
        return not self._claim_scopes

    # ------------------------------------------------------------------ lifecycle
    def start(self, wait: bool = True, reaper: bool = True) -> None:
        if self._started:
            return
        self._started = True
        try:
            self._executor = concurrent.futures.ThreadPoolExecutor(
                max_workers=self.config.recycle_workers, thread_name_prefix="router-slot")
            self.proxy_executor = concurrent.futures.ThreadPoolExecutor(
                max_workers=self.config.proxy_workers, thread_name_prefix="router-proxy")
            backends = self.driver.start()
            with self._cond:
                self._slots = [Slot(i, b) for i, b in enumerate(backends)]
                pending = [(s, s.generation) for s in self._slots]
            futures = [self._executor.submit(self._guarded, self._bring_up, s, g) for s, g in pending]
            if wait:
                concurrent.futures.wait(futures)
            if reaper:
                self._reaper = threading.Thread(target=self._reaper_loop, name="router-reaper", daemon=True)
                self._reaper.start()
        except BaseException:
            self._rollback_start()
            raise
        log.info("router started: driver=%s slots=%d allow_reuse=%s", self.driver.name, len(backends),
                 self.config.allow_reuse)

    def _rollback_start(self) -> None:
        """Undo a failed start(): drain both executors, let the driver remove whatever it started
        (PodmanDriver re-verifies ownership labels), and allow start() to be retried."""
        for ex in (self._executor, self.proxy_executor):
            if ex is not None:
                ex.shutdown(wait=True, cancel_futures=True)
        self._executor = self.proxy_executor = None
        try:
            self.driver.shutdown(force=True)  # unconditional: podman_cleanup=False must not leak a failed start
        except Exception as e:  # keep the original start() error
            log.warning("driver cleanup after failed start: %s", self.redact(e))
        with self._cond:
            self._slots = []
            self._tenants = {}
        self._started = False

    def stop(self) -> None:
        """Shut down in order: (1) stop accepting lifecycle work (_stop: _submit refuses new tasks and
        _recycle refuses to start a driver.replace), (2) stop the reaper, (3) cancel queued and wait
        for *running* lifecycle tasks, (4) wait for any driver.replace still in flight, and only then
        (5) driver.shutdown(), so cleanup never races a recycle's `podman rm`/`podman run`."""
        with self._cond:
            if self._stopped:
                return
            self._stopped = True
            self._stop.set()
            self._cond.notify_all()
        if self._reaper is not None and self._reaper is not threading.current_thread():
            # Wait for the reaper to really exit before driver cleanup. It re-checks _stop before every
            # slot probe, so this waits for at most one in-flight /v1/health probe (bounded by
            # ROUTER_CONNECT_TIMEOUT_S + ROUTER_HEALTH_TIMEOUT_S), never a full pass over the pool.
            self._reaper.join()
        if self._executor is not None:
            self._executor.shutdown(wait=True, cancel_futures=True)
        if self.proxy_executor is not None:
            # Never hang on a stuck backend call: cancel queued proxy jobs (their leases are finished
            # by submit_proxy's done-callback) and wait only a bounded time for running ones.
            self.proxy_executor.shutdown(wait=False, cancel_futures=True)
            proxy_deadline = time.monotonic() + self.config.connect_timeout_s + self.config.read_timeout_s + 1
            with self._cond:
                while self._proxy_active > 0 and time.monotonic() < proxy_deadline:
                    self._cond.wait(0.05)
                if self._proxy_active > 0:
                    log.warning("shutdown: %d proxy request(s) still running", self._proxy_active)
        deadline = time.monotonic() + self.config.podman_timeout_s + 5
        with self._cond:
            while self._driver_ops > 0 and time.monotonic() < deadline:
                self._cond.wait(0.1)
            if self._driver_ops > 0:
                log.warning("shutdown: %d driver operation(s) still running", self._driver_ops)
        try:
            self.driver.shutdown()
        except Exception:
            log.exception("driver shutdown failed")

    @property
    def reaper_alive(self) -> bool:
        return self._reaper is not None and self._reaper.is_alive()

    def _submit(self, fn: Callable, *args) -> None:
        if self._stop.is_set() or self._executor is None:
            return
        try:
            self._executor.submit(self._guarded, fn, *args)
        except RuntimeError:  # executor shut down
            pass

    @staticmethod
    def _guarded(fn: Callable, *args) -> None:
        try:
            fn(*args)
        except Exception:
            log.exception("background slot task %s failed", getattr(fn, "__name__", fn))

    # --------------------------------------------------------------- state helpers
    def _set_state(self, slot: Slot, state: SlotState, error: Optional[str] = None) -> int:
        """Caller holds the lock. Leaving CLAIMING/BOUND drops the lease and the tenant mapping."""
        if state not in _LEASED_STATES:
            if slot.tenant_id is not None and self._tenants.get(slot.tenant_id) is slot:
                del self._tenants[slot.tenant_id]
            slot.lease_hash = None
        if state not in (S.CLAIMING, S.BOUND, S.DRAINING):
            slot.tenant_id = None
            slot.snapshot_version = None
            slot.bound_at = None
        if state in (S.FREE, S.STARTING):
            slot.health_failures = 0
        if error:
            slot.last_error = self.redact(error, 200)
        slot.state = state
        slot.generation += 1
        self._cond.notify_all()
        return slot.generation

    def _cas(self, slot: Slot, gen: int, state: SlotState, expect: tuple = (), error: Optional[str] = None
             ) -> Optional[int]:
        with self._cond:
            if slot.generation != gen or (expect and slot.state not in expect):
                return None
            return self._set_state(slot, state, error)

    def _quarantine(self, slot: Slot, gen: int, reason: str, immediate: bool = True) -> bool:
        """Move slot to QUARANTINED if it is still at `gen`; schedule recovery now or after a delay."""
        with self._cond:
            new_gen = self._quarantine_locked(slot, gen, reason, immediate)
        return self._after_quarantine(slot, new_gen, reason, immediate)

    def _quarantine_locked(self, slot: Slot, gen: int, reason: str, immediate: bool = True) -> Optional[int]:
        """Caller holds the lock. QUARANTINED transition (lease revoked) if still at `gen`; returns the
        new generation or None. The caller must call _after_quarantine() once the lock is released."""
        if slot.generation != gen:
            return None
        new_gen = self._set_state(slot, S.QUARANTINED, reason)
        slot.next_retry_at = time.monotonic() + (0 if immediate else self.config.quarantine_retry_s)
        return new_gen

    def _after_quarantine(self, slot: Slot, new_gen: Optional[int], reason: str, immediate: bool) -> bool:
        """Outside the lock: log and schedule recovery for a transition made by _quarantine_locked()."""
        if new_gen is None:
            return False
        log.warning("slot %d (%s) quarantined: %s", slot.index, slot.backend, reason)
        if immediate:
            self._submit(self._recover, slot, new_gen)
        return True

    def _health(self, backend: Backend) -> Optional[dict]:
        try:
            r = self.client.request(backend, "GET", "/v1/health", timeout=self.config.health_timeout_s)
        except BackendError:
            return None
        body = r.json() if r.status == 200 else None
        return body if isinstance(body, dict) else None

    @staticmethod
    def _is_idle(h: Optional[dict], require_unbound: bool) -> bool:
        """Strict, fail-closed idle check on a backend /v1/health body. Every idle-safety field must be
        present with its exact JSON type (app.py always sends all of them): status == "idle",
        tenant_id null, draining is the boolean false, active_snapshot_refs is the integer 0 (no bool,
        no 0.0 / 0.5), bound_tenant present (null or a string) and null when `require_unbound`."""
        if not isinstance(h, dict) or h.get("status") != "idle":
            return False
        if "tenant_id" not in h or h["tenant_id"] is not None:
            return False
        draining = h.get("draining")
        if type(draining) is not bool or draining:
            return False
        refs = h.get("active_snapshot_refs")
        if type(refs) is not int or refs != 0:
            return False
        if "bound_tenant" not in h:
            return False
        bound = h["bound_tenant"]
        if bound is not None and not isinstance(bound, str):
            return False
        return not require_unbound or bound is None

    def _is_clean(self, h: Optional[dict]) -> bool:
        """Safe to hand to a new tenant: idle, and (unless reuse is allowed) never bound."""
        return self._is_idle(h, require_unbound=not self.config.allow_reuse)

    def _wait_health(self, backend: Backend, pred: Callable[[Optional[dict]], bool], timeout: float
                     ) -> tuple[bool, Optional[dict]]:
        deadline = time.monotonic() + timeout
        while True:
            h = self._health(backend)
            if pred(h):
                return True, h
            if time.monotonic() >= deadline or self._stop.is_set():
                return False, h
            self._stop.wait(self.config.health_poll_interval_s)

    def _wait_inflight_zero(self, slot: Slot, gen: int, timeout: float) -> bool:
        deadline = time.monotonic() + timeout
        with self._cond:
            while slot.inflight > 0 and slot.generation == gen and not self._stop.is_set():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._cond.wait(min(remaining, 0.5))
            return slot.inflight == 0

    def _free(self, slot: Slot, gen: int, expect: tuple) -> Optional[int]:
        """CAS to FREE, but only with zero in-flight requests. slot.inflight counts every accepted proxy
        job of *any* generation (running or still queued), so a slot is never handed to a new tenant
        while a stale job of an older binding could still run. Otherwise the slot is quarantined."""
        with self._cond:
            if slot.generation != gen or slot.state not in expect:
                return None
            pending = slot.inflight
            if pending == 0:
                return self._set_state(slot, S.FREE)
        self._quarantine(slot, gen, f"{pending} in-flight request(s) of an earlier binding still pending",
                         immediate=False)
        return None

    # --------------------------------------------------------- slot lifecycle tasks
    def _bring_up(self, slot: Slot, gen: int) -> None:
        """STARTING -> FREE once the backend reports idle (and unbound unless reuse is allowed)."""

        def settled(h: Optional[dict]) -> bool:
            # Clean, or answering in a state that will not become clean by waiting (bound/claimed).
            return h is not None and (
                self._is_clean(h)
                or h.get("status") == "claimed"
                or (not self.config.allow_reuse and h.get("bound_tenant") is not None)
            )

        _, h = self._wait_health(slot.backend, settled, self.config.start_timeout_s)
        if self._is_clean(h):
            if self._free(slot, gen, (S.STARTING,)) is not None:
                log.info("slot %d (%s) is free", slot.index, slot.backend)
            return
        reason = "backend did not become ready" if h is None else f"backend not clean at start (status={h.get('status')})"
        self._quarantine(slot, gen, reason, immediate=h is not None)

    def _recover(self, slot: Slot, gen: int) -> None:
        """QUARANTINED -> RECYCLING, but only once no accepted request (of any binding) is pending:
        a slot with in-flight work stays QUARANTINED and the reaper retries it later."""
        if not self._wait_inflight_zero(slot, gen, self.config.drain_timeout_s):
            with self._cond:
                if slot.generation == gen and slot.state is S.QUARANTINED:
                    slot.next_retry_at = time.monotonic() + self.config.quarantine_retry_s
            return
        new_gen = self._cas(slot, gen, S.RECYCLING, (S.QUARANTINED,))
        if new_gen is not None:
            self._recycle(slot, new_gen)

    def _recycle(self, slot: Slot, gen: int) -> None:
        """RECYCLING -> STARTING (fresh backend) | FREE (verified clean) | RETIRED | QUARANTINED (retry).

        Never replaces the backend (Podman: a new container at the SAME host:port) or frees the slot
        while slot.inflight > 0: a queued request of the old binding could otherwise reach the next
        tenant's backend. On a drain timeout the slot goes back to QUARANTINED and is retried."""
        drained = self._wait_inflight_zero(slot, gen, self.config.drain_timeout_s)
        with self._cond:
            # Checked under the lock that stop() uses: once shutdown began, no new podman rm/run.
            if self._stop.is_set() or slot.generation != gen:
                return
            pending = slot.inflight
            if drained and pending == 0:
                self._driver_ops += 1
        if not drained or pending:
            self._quarantine(slot, gen, f"recycle deferred: {pending} in-flight request(s) still pending",
                             immediate=False)
            return
        try:
            fresh = self.driver.replace(slot.index, slot.backend)
        except Exception as e:
            log.warning("slot %d: replace failed: %s", slot.index, e)
            self._quarantine(slot, gen, f"replace failed: {e}", immediate=False)
            return
        finally:
            with self._cond:
                self._driver_ops -= 1
                self._cond.notify_all()
        if self._stop.is_set():
            return
        if fresh is not None:
            with self._cond:
                if slot.generation != gen:
                    return
                slot.backend = fresh
                slot.recycles += 1
                new_gen = self._set_state(slot, S.STARTING)
            self._bring_up(slot, new_gen)
            return
        # The driver cannot replace this backend: repair in place only if that is provably safe.
        h = self._health(slot.backend)
        if self.config.allow_reuse and h is not None and not self._is_idle(h, False):
            with contextlib.suppress(BackendError):
                self.client.request(slot.backend, "POST", "/v1/release")
            _, h = self._wait_health(slot.backend, lambda x: self._is_idle(x, False), self.config.drain_timeout_s)
        if self._is_clean(h):
            self._free(slot, gen, (S.RECYCLING,))
        elif not self.config.allow_reuse and h is not None and h.get("bound_tenant") is not None:
            # Used by a tenant and cannot be replaced: never hand it out again.
            if self._cas(slot, gen, S.RETIRED, (S.RECYCLING,), "bound backend cannot be recycled") is not None:
                log.warning("slot %d (%s) retired: backend was bound and the driver cannot replace it",
                            slot.index, slot.backend)
        else:
            self._quarantine(slot, gen, "backend unhealthy", immediate=False)

    def _drain_and_release(self, slot: Slot, gen: int) -> str:
        """DRAINING: wait for in-flight requests, release the backend, verify idle, then free/recycle.

        If in-flight requests do not finish within ROUTER_DRAIN_TIMEOUT_S, the lease stays revoked and
        the slot is QUARANTINED (never FREE, never recycled to the same host:port) until its in-flight
        count reaches zero; the reaper then recovers it."""
        drained = self._wait_inflight_zero(slot, gen, self.config.drain_timeout_s)
        with self._cond:
            if slot.generation != gen:
                return "stale"
            pending = slot.inflight
        if not drained or pending:
            self._quarantine(slot, gen, f"drain timed out with {pending} in-flight request(s)", immediate=False)
            return "quarantined"
        try:
            r = self.client.request(slot.backend, "POST", "/v1/release")
            released = r.status == 200
        except BackendError:
            released = False
        if not released:
            self._quarantine(slot, gen, "backend release failed")
            return "quarantined"
        ok, _ = self._wait_health(slot.backend, lambda h: self._is_idle(h, False), self.config.drain_timeout_s)
        if not ok:
            self._quarantine(slot, gen, "backend did not become idle after release")
            return "quarantined"
        if self.config.allow_reuse:
            if self._free(slot, gen, (S.DRAINING,)) is not None:
                return "free"
            with self._cond:
                return "quarantined" if slot.state is S.QUARANTINED else "stale"
        new_gen = self._cas(slot, gen, S.RECYCLING, (S.DRAINING,))
        if new_gen is None:
            return "stale"
        self._submit(self._recycle, slot, new_gen)
        return "recycling"

    # ---------------------------------------------------------------------- reaper
    def _reaper_loop(self) -> None:
        while not self._stop.wait(self.config.reaper_interval_s):
            try:
                self.reap_once()
            except Exception:
                log.exception("reaper iteration failed")

    def reap_once(self) -> dict:
        """One reaper pass: release idle BOUND slots, probe FREE/BOUND health, retry quarantined."""
        now = time.monotonic()
        idle, probe, retry = [], [], []
        with self._cond:
            if self._stop.is_set():
                return {"reaped": 0, "probed": 0, "quarantined": 0, "retried": 0}
            for s in self._slots:
                if s.state is S.BOUND and s.inflight == 0 and now - s.last_activity > self.config.idle_ttl_s:
                    log.info("slot %d: tenant %s idle for %.1fs, releasing", s.index, s.tenant_id,
                             now - s.last_activity)
                    idle.append((s, self._set_state(s, S.DRAINING)))
                elif s.state is S.FREE or (s.state is S.BOUND and not s.reloading):
                    # BOUND probes are skipped while a reload runs (the version legitimately changes)
                    probe.append((s, s.generation, s.state, s.tenant_id, s.snapshot_version, s.reload_epoch))
                elif s.state is S.QUARANTINED and s.next_retry_at <= now:
                    s.next_retry_at = now + self.config.quarantine_retry_s  # one recovery attempt per interval
                    retry.append((s, s.generation))
        for s, gen in idle:
            self._submit(self._drain_and_release, s, gen)
        for s, gen in retry:
            self._submit(self._recover, s, gen)
        quarantined = probed = 0
        for s, gen, state, tenant, version, epoch in probe:
            if self._stop.is_set():  # shutting down: no further probes, let stop() proceed to cleanup
                break
            probed += 1
            h = self._health(s.backend)
            if state is S.FREE:
                healthy = self._is_clean(h)
            else:
                # Same strictness as claim/reload verification: claimed, tenant_id AND bound_tenant equal
                # the slot's tenant, snapshot_version equal to the slot's version.
                healthy = self._bound_health_problem(h, tenant, version) is None
            reason: Optional[str] = None
            new_gen: Optional[int] = None
            with self._cond:
                if s.generation != gen:  # claimed/released meanwhile: this probe result is stale
                    continue
                if state is S.BOUND and (s.reloading or s.reload_epoch != epoch or s.snapshot_version != version):
                    continue  # a reload overlapped this probe: its result proves nothing either way
                # Count, threshold check and QUARANTINED transition under ONE lock acquisition (as in
                # _request_failed), so no lease can be validated between hitting the threshold and the
                # revocation.
                s.health_failures = 0 if healthy else s.health_failures + 1
                if s.health_failures >= self.config.unhealthy_threshold:
                    reason = f"health check failed ({state.value})"
                    new_gen = self._quarantine_locked(s, gen, reason)
            if reason is not None and self._after_quarantine(s, new_gen, reason, immediate=True):
                quarantined += 1
        return {"reaped": len(idle), "probed": probed, "quarantined": quarantined, "retried": len(retry)}

    # ----------------------------------------------------------------------- auth
    def check_admin(self, token: Optional[str]) -> None:
        if self._admin_hash is None:
            raise RouterError(403, "admin API disabled (ROUTER_ADMIN_TOKEN is unset)")
        if not _digest_equals(token, self._admin_hash):
            raise RouterError(403, "forbidden")

    def claim_scope(self, token: Optional[str]) -> Optional[frozenset]:
        """Tenant scope of a claim token, or raise 401. Every configured token is compared (fixed-length
        SHA-256 digests, hmac.compare_digest, no early exit), so timing reveals neither which token
        matched nor its length. Returns None in the explicit unauthenticated dev mode."""
        if not self._claim_scopes:
            return None  # only reachable with ROUTER_ALLOW_UNAUTHENTICATED_CLAIM=1 on loopback
        presented = _digest(token)
        scope: Optional[frozenset] = None
        for digest, tenants in self._claim_scopes:
            if hmac.compare_digest(presented, digest) and scope is None:
                scope = tenants
        if scope is None or not token:
            raise RouterError(401, "invalid or missing claim token", {"WWW-Authenticate": "Bearer"})
        return scope

    @staticmethod
    def check_claim_scope(scope: Optional[frozenset], tenant_id: str) -> None:
        if scope is not None and ALL_TENANTS not in scope and tenant_id not in scope:
            raise RouterError(403, "claim token is not authorized for this tenant_id")

    def _lease_matches_locked(self, slot: Optional[Slot], presented: bytes, has_token: bool) -> bool:
        expected = slot.lease_hash if slot is not None and slot.state is S.BOUND else None
        # Always run one constant-time compare so "unknown tenant" and "wrong token" look the same.
        ok = hmac.compare_digest(presented, expected if expected is not None else self._dummy_hash)
        return ok and expected is not None and has_token

    def _unauthorized(self) -> RouterError:
        return RouterError(401, "invalid or missing lease token", {"WWW-Authenticate": "Bearer"})

    def _leased_slot_locked(self, tenant_id: Any, token: Optional[str]) -> Slot:
        presented = _digest(token)
        slot = self._tenants.get(tenant_id) if is_name(tenant_id) else None
        if not self._lease_matches_locked(slot, presented, bool(token)):
            raise self._unauthorized()
        return slot

    def authorize(self, tenant_id: str, token: Optional[str]) -> None:
        """Lease check that runs before any request body/path/query validation (uniform 401)."""
        with self._cond:
            self._leased_slot_locked(tenant_id, token)

    def acquire(self, tenant_id: str, token: Optional[str]) -> Lease:
        """Authenticate the lease (401) and take one of the slot's ROUTER_MAX_INFLIGHT_PER_SLOT
        request slots (429 + Retry-After when full). Pair with finish()."""
        with self._cond:
            slot = self._leased_slot_locked(tenant_id, token)
            if slot.inflight >= self.config.max_inflight_per_slot:
                raise RouterError(429, "too many concurrent requests for this tenant; retry", {"Retry-After": "1"})
            slot.inflight += 1
            slot.last_activity = time.monotonic()
            return Lease(slot, slot.generation, slot.backend)

    def finish(self, lease: Lease) -> None:
        with self._cond:
            lease.slot.inflight -= 1
            if lease.slot.generation == lease.generation:
                lease.slot.last_activity = time.monotonic()
            self._cond.notify_all()

    def submit_proxy(self, lease: Lease, fn: Callable, *args) -> concurrent.futures.Future:
        """Run blocking backend I/O for an acquired lease on the dedicated proxy pool. The job owns the
        lease: it is finished when the job really ends, or, if the job is cancelled while still queued
        (client disconnect, shutdown), by the done-callback, so slot.inflight never leaks and always
        counts every accepted job (queued or running). Raises 503 if the pool is not serving."""

        def job():
            try:
                return fn(*args)
            finally:
                self.finish(lease)

        def done(f: concurrent.futures.Future) -> None:
            if f.cancelled():  # never ran: the job's own finally did not finish the lease
                self.finish(lease)
            with self._cond:
                self._proxy_active -= 1
                self._cond.notify_all()

        with self._cond:
            executor = None if self._stop.is_set() else self.proxy_executor
            if executor is not None:
                self._proxy_active += 1
        try:
            if executor is None:
                raise RuntimeError("proxy pool not serving")
            fut = executor.submit(job)
        except RuntimeError:  # not started / shutting down: the job never ran
            if executor is not None:
                with self._cond:
                    self._proxy_active -= 1
                    self._cond.notify_all()
            self.finish(lease)
            raise RouterError(503, "router is not serving; retry", {"Retry-After": "1"}) from None
        fut.add_done_callback(done)
        return fut

    @contextlib.contextmanager
    def lease(self, tenant_id: str, token: Optional[str]) -> Iterator[Lease]:
        lease = self.acquire(tenant_id, token)
        try:
            yield lease
        finally:
            self.finish(lease)

    # ---------------------------------------------------------------------- claim
    def claim(self, tenant_id: str, snapshot_version: str, presented_lease: Optional[str] = None) -> dict:
        t0 = time.perf_counter()
        check_name("tenant_id", tenant_id)
        check_name("snapshot_version", snapshot_version)
        presented = _digest(presented_lease)
        # Slots this call already tried and gave up on (pre-claim not clean, backend 409). Recovery can
        # return such a slot to FREE within milliseconds; it must not be picked again ahead of untried
        # free slots, and each slot is tried at most once per claim call.
        tried: set[int] = set()
        while True:
            with self._cond:
                existing = self._tenants.get(tenant_id)
                if existing is not None:
                    if self._lease_matches_locked(existing, presented, bool(presented_lease)):
                        if existing.snapshot_version != snapshot_version:
                            raise RouterError(409, "tenant is claimed at a different snapshot_version; use reload")
                        existing.last_activity = time.monotonic()
                        return {
                            "status": "claimed",
                            "already_claimed": True,
                            "tenant_id": tenant_id,
                            "snapshot_version": existing.snapshot_version,
                            "router_latency_ms": round((time.perf_counter() - t0) * 1000, 3),
                        }
                    raise RouterError(409, "tenant already claimed")
                slot = next((s for s in self._slots
                             if s.state is S.FREE and s.inflight == 0 and s.index not in tried), None)
                if slot is None:
                    if tried:
                        raise RouterError(503, "no healthy warm container; retry", {"Retry-After": "1"})
                    raise RouterError(503, "no free warm container; retry", {"Retry-After": "1"})
                tried.add(slot.index)
                gen = self._set_state(slot, S.CLAIMING)
                slot.tenant_id = tenant_id
                self._tenants[tenant_id] = slot
            try:
                result = self._claim_on(slot, gen, tenant_id, snapshot_version)
            except RouterError:
                raise
            except BaseException:
                self._quarantine(slot, gen, "unexpected router error during claim")
                raise
            if result is _RETRY:
                continue  # next untried free slot; 503 once none is left
            result["router_latency_ms"] = round((time.perf_counter() - t0) * 1000, 3)
            return result

    @staticmethod
    def _client_json(body: dict) -> Optional[dict]:
        """Sanitized copy of an upstream JSON object if it serializes as strict JSON, else None."""
        try:
            out = sanitize(body)
        except RecursionError:
            return None
        return out if isinstance(out, dict) and json_safe(out) else None

    @staticmethod
    def _claim_body_problem(body: dict, tenant_id: str, version: str) -> Optional[str]:
        """Why a backend 200 claim response is unacceptable, or None. Fail closed on anything odd."""
        if body.get("status") != "claimed":
            return "status is not 'claimed'"
        if body.get("already_claimed"):
            return "backend reports already_claimed for a slot the router verified idle"
        if body.get("tenant_id") != tenant_id:
            return "tenant_id does not match the requested tenant"
        if body.get("snapshot_version") != version:
            return "snapshot_version does not match the requested version"
        return None

    @staticmethod
    def _bound_health_problem(h: Optional[dict], tenant_id: Optional[str], version: Optional[str]
                              ) -> Optional[str]:
        """Why backend /v1/health does not show `tenant_id` claimed and bound at `version`, or None."""
        if not isinstance(h, dict):
            return "health check failed"
        if not is_name(tenant_id) or not is_name(version):
            return "slot has no valid tenant/version to verify"
        if h.get("status") != "claimed":
            return "health status is not 'claimed'"
        if h.get("tenant_id") != tenant_id:
            return "health tenant_id does not match"
        if h.get("bound_tenant") != tenant_id:
            return "health bound_tenant does not match"
        if h.get("snapshot_version") != version:
            return "health snapshot_version does not match"
        return None

    def _claim_on(self, slot: Slot, gen: int, tenant_id: str, version: str):
        backend = slot.backend
        if not self._is_clean(self._health(backend)):
            self._quarantine(slot, gen, "pre-claim health check: backend not idle/unbound")
            return _RETRY
        t = time.perf_counter()
        try:
            r = self.client.request(backend, "POST", "/v1/claim", {"tenant_id": tenant_id, "snapshot_version": version})
        except BackendError as e:
            log.warning("slot %d: claim transport error: %s", slot.index, e)
            self._quarantine(slot, gen, "backend claim failed (transport)")
            raise RouterError(502, "backend claim failed") from None
        backend_ms = round((time.perf_counter() - t) * 1000, 3)
        if r.status == 409:
            # The router verified the backend was idle and unbound, so a conflict is the backend's fault.
            self._quarantine(slot, gen, "backend refused claim with 409")
            return _RETRY
        if 400 <= r.status < 500:  # caller error (unknown snapshot, bad version): keep the slot if clean
            message = upstream_error(r, self._names_re)
            if self._is_clean(self._health(backend)):
                self._free(slot, gen, (S.CLAIMING,))
            else:
                self._quarantine(slot, gen, "backend not clean after rejected claim")
            raise RouterError(r.status, message)
        if r.status != 200:
            self._quarantine(slot, gen, f"backend claim failed (HTTP {r.status})")
            raise RouterError(502, "backend claim failed")
        body = r.json()  # strict: NaN/Infinity/too-deep JSON -> None
        out: Optional[dict] = None
        if not isinstance(body, dict):
            problem: Optional[str] = "claim response is not a strict JSON object"
        else:
            problem = self._claim_body_problem(body, tenant_id, version)
        if problem is None:
            # The response must serialize as strict JSON BEFORE the slot is committed and a lease is
            # minted; otherwise the client would get a 500 for a claim the router already bound.
            out = self._client_json(body)
            if out is None:
                problem = "claim response is not serializable as strict JSON"
        if problem is None:
            # Post-claim verification, in every mode (reuse included): the backend itself must now
            # report this tenant at this version, claimed, and bound to this tenant.
            problem = self._bound_health_problem(self._health(backend), tenant_id, version)
        if problem is not None:
            self._quarantine(slot, gen, f"claim verification failed: {problem}")
            raise RouterError(502, "backend claim verification failed")
        token = secrets.token_urlsafe(32)
        with self._cond:
            if slot.generation != gen or slot.state is not S.CLAIMING:
                raise RouterError(503, "slot changed during claim; retry", {"Retry-After": "1"})
            self._set_state(slot, S.BOUND)
            slot.lease_hash = _digest(token)
            slot.snapshot_version = version
            slot.bound_at = slot.last_activity = time.monotonic()
            slot.health_failures = 0
            slot.request_failures = 0
        log.info("slot %d (%s) bound to tenant %s (%s)", slot.index, backend, tenant_id, slot.snapshot_version)
        out["backend_claim_http_ms"] = backend_ms
        out["lease_token"] = token
        out["lease_idle_ttl_s"] = self.config.idle_ttl_s
        return out

    # --------------------------------------------------------------- tenant calls
    def proxy(self, tenant_id: str, token: Optional[str], method: str, path: str, payload: Any = None
              ) -> tuple[int, bytes]:
        with self.lease(tenant_id, token) as lease:
            r = self.forward(lease, method, path, payload)
        return r.status, r.body

    def _request_failed(self, lease: Lease, reason: str, mutation: Optional[str] = None) -> None:
        """Count one query 5xx/transport failure. ROUTER_MAX_BACKEND_FAILURES in a row quarantine the
        slot (lease revoked, slot recycled) even if /v1/health keeps answering 200: health probes only
        touch health_failures and never reset this counter. A failed `mutation` (reload) has an unknown
        outcome and quarantines the slot immediately, on the first failure.

        The count update and the quarantine transition happen under ONE lock acquisition, so no other
        thread can validate the lease (_check_lease_current) between recording the failure and
        revoking the lease."""
        slot = lease.slot
        reason_q: Optional[str] = None
        with self._cond:
            if slot.generation != lease.generation:
                return
            slot.request_failures += 1
            if mutation is not None:
                reason_q = f"{mutation} failed with unknown outcome ({reason}); backend state is uncertain"
            elif slot.request_failures >= self.config.max_backend_failures:
                reason_q = f"{self.config.max_backend_failures} consecutive backend request failures ({reason})"
            new_gen = self._quarantine_locked(slot, lease.generation, reason_q) if reason_q else None
        if reason_q is not None:
            self._after_quarantine(slot, new_gen, reason_q, immediate=True)

    def _request_ok(self, lease: Lease) -> None:
        with self._cond:
            if lease.slot.generation == lease.generation:
                lease.slot.request_failures = 0

    def _check_lease_current(self, lease: Lease) -> None:
        """Right before a proxied backend call (possibly long after acquire(), e.g. after waiting in the
        proxy queue): the slot must still be BOUND at the lease's exact generation and backend.
        Otherwise the lease was revoked (release, reaper, quarantine) and the request is dropped
        without contacting any backend. Together with "never free/recycle while inflight > 0" this
        guarantees a stale request can never reach a backend assigned to another tenant."""
        with self._cond:
            s = lease.slot
            current = s.generation == lease.generation and s.state is S.BOUND and s.backend == lease.backend
            stopping = self._stop.is_set()
        if stopping:
            raise RouterError(503, "router is shutting down; retry", {"Retry-After": "1"})
        if not current:
            raise self._unauthorized()

    def forward(self, lease: Lease, method: str, path: str, payload: Any = None,
                mutation: Optional[str] = None) -> BackendResponse:
        """One backend call under an acquired lease. 5xx / transport errors count toward quarantine.

        `mutation` names a state-changing call (e.g. "reload") whose 5xx / transport failure has an
        unknown outcome: the backend may have applied it before failing. Such a failure quarantines
        the slot (lease revoked) at once, regardless of ROUTER_MAX_BACKEND_FAILURES, so the router can
        never keep serving a slot whose backend state it no longer knows."""
        self._check_lease_current(lease)
        try:
            r = self.client.request(lease.backend, method, path, payload)
        except BackendError as e:
            log.warning("slot %d: %s", lease.slot.index, e)
            self._request_failed(lease, "transport error", mutation)
            raise RouterError(502, "backend unavailable") from None
        if r.status >= 500:
            self._request_failed(lease, f"HTTP {r.status}", mutation)
            raise RouterError(502, "backend error")
        self._request_ok(lease)  # any non-5xx answer: the backend is serving
        if r.status >= 400:
            raise RouterError(r.status, upstream_error(r, self._names_re))
        return r

    def reload(self, tenant_id: str, token: Optional[str], snapshot_version: Optional[str]) -> dict:
        if snapshot_version is not None:
            check_name("snapshot_version", snapshot_version)
        with self.lease(tenant_id, token) as lease:
            return self.reload_leased(lease, tenant_id, snapshot_version)

    def reload_leased(self, lease: Lease, tenant_id: str, snapshot_version: Optional[str]) -> dict:
        """Reload under an acquired lease; strictly verify the result, quarantine on any mismatch."""
        if snapshot_version is not None:
            check_name("snapshot_version", snapshot_version)
        slot = lease.slot
        with self._cond:
            if slot.generation != lease.generation:
                raise self._unauthorized()
            if slot.reloading:  # one reload per slot, so the post-reload health check is unambiguous
                raise RouterError(409, "a reload is already in progress; retry", {"Retry-After": "1"})
            slot.reloading = True
            slot.reload_epoch += 1
        try:
            payload = {"snapshot_version": snapshot_version} if snapshot_version else {}
            # app.py swaps its active snapshot before it answers, so a 5xx / transport error here may
            # follow a successful swap: forward() quarantines at once (mutation=...). A clean 4xx
            # (404/409/422) means the backend did not swap and leaves the binding intact.
            r = self.forward(lease, "POST", "/v1/reload", payload, mutation="reload")
            body = r.json()  # strict: NaN/Infinity/too-deep JSON -> None
            problem = None
            out: Optional[dict] = None
            if r.status != 200 or not isinstance(body, dict):
                problem = f"unexpected reload response (HTTP {r.status})"
            elif body.get("status") != "claimed":
                problem = "reload status is not 'claimed'"
            elif body.get("tenant_id") != tenant_id:
                problem = "reload tenant_id does not match"
            elif not is_name(body.get("snapshot_version")):
                problem = "reload snapshot_version missing or invalid"
            elif snapshot_version is not None and body.get("snapshot_version") != snapshot_version:
                problem = "reload snapshot_version does not match the requested version"
            if problem is None:
                # Strict-JSON check BEFORE the active version is updated (fail closed, no late 500).
                out = self._client_json(body)
                if out is None:
                    problem = "reload response is not serializable as strict JSON"
            if problem is None:
                problem = self._bound_health_problem(self._health(lease.backend), tenant_id,
                                                     body["snapshot_version"])
            if problem is not None:
                self._quarantine(slot, lease.generation, f"reload verification failed: {problem}")
                raise RouterError(502, "backend reload verification failed")
            with self._cond:
                if slot.generation == lease.generation:
                    slot.snapshot_version = body["snapshot_version"]
            return out
        finally:
            with self._cond:
                slot.reloading = False

    def release(self, tenant_id: str, token: Optional[str]) -> dict:
        with self._cond:
            slot = self._leased_slot_locked(tenant_id, token)
            gen = self._set_state(slot, S.DRAINING)  # lease + mapping cleared: new requests get 401
        outcome = self._drain_and_release(slot, gen)
        return {"status": "released", "tenant_id": tenant_id, "slot": outcome}

    # ----------------------------------------------------------------------- views
    def status(self) -> dict:
        with self._cond:
            return self._status_locked()

    def _status_locked(self) -> dict:
        """Caller holds the lock."""
        counts = {st.value: 0 for st in SlotState}
        for s in self._slots:
            counts[s.state.value] += 1
        total = len(self._slots)
        if counts["free"]:
            status = "ok"
        elif total and counts["retired"] < total:
            status = "busy"
        else:
            status = "down"
        return {
            "status": status,
            "service": "tenant-router",
            "driver": self.driver.name,
            "pool_size": total,
            "free": counts["free"],
            "slots": counts,
            "allow_reuse": self.config.allow_reuse,
            "idle_ttl_s": self.config.idle_ttl_s,
        }

    def pool_view(self) -> dict:
        """Counts, top-level status and per-slot rows from ONE lock acquisition, so they always agree."""
        now = time.monotonic()
        with self._cond:
            summary = self._status_locked()
            slots = [
                {
                    "slot": s.index,
                    "state": s.state.value,
                    "generation": s.generation,
                    "tenant_id": s.tenant_id,
                    "snapshot_version": s.snapshot_version,
                    "inflight": s.inflight,
                    "idle_s": round(now - s.last_activity, 3) if s.state is S.BOUND else None,
                    "bound_s": round(now - s.bound_at, 3) if s.bound_at else None,
                    "health_failures": s.health_failures,
                    "request_failures": s.request_failures,
                    "recycles": s.recycles,
                    "last_error": s.last_error,
                }
                for s in self._slots
            ]
        return {**summary, "pool": slots}

    def slot_states(self) -> list[str]:
        with self._cond:
            return [s.state.value for s in self._slots]


def build_router(config: Optional[RouterConfig] = None, replace_hook: Optional[ReplaceHook] = None) -> Router:
    config = config or RouterConfig.from_env()
    if config.driver == "static":
        driver = StaticDriver(config.backends, replace_hook)
    elif config.driver == "podman":
        driver = PodmanDriver(without_secrets(config))  # the driver never needs the tokens
    else:
        raise ValueError(f"ROUTER_DRIVER must be 'static' or 'podman', got {config.driver!r}")
    return Router(config, driver)


# --------------------------------------------------------------------------- HTTP
class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class ClaimBody(_Strict):
    tenant_id: str = Field(..., min_length=1, max_length=128)
    snapshot_version: str = Field("v1", min_length=1, max_length=128)


class ReloadBody(_Strict):
    snapshot_version: Optional[str] = Field(None, min_length=1, max_length=128)


class QueryBody(_Strict):
    query: str = Field(..., min_length=1, max_length=100_000)
    params: Optional[dict[str, Any]] = None
    max_rows: Optional[int] = Field(None, ge=1)


def _bearer(request: Request) -> Optional[str]:
    h = request.headers.get("authorization")
    if not h:
        return None
    scheme, _, token = h.partition(" ")
    token = token.strip()
    if scheme.lower() != "bearer" or not token or len(token) > MAX_TOKEN_LEN:
        return None
    return token


async def _read_json(request: Request, max_bytes: int) -> Any:
    cl = request.headers.get("content-length")
    if cl is not None:
        try:
            if int(cl) > max_bytes:
                raise RouterError(413, f"request body too large (max {max_bytes} bytes)")
        except ValueError:
            raise RouterError(400, "invalid Content-Length") from None
    buf = bytearray()
    async for chunk in request.stream():
        buf += chunk
        if len(buf) > max_bytes:
            raise RouterError(413, f"request body too large (max {max_bytes} bytes)")
    if not buf.strip():
        return None
    try:
        return strict_json_loads(bytes(buf))  # no NaN/Infinity forwarded to backends either
    except (ValueError, UnicodeDecodeError):
        raise RouterError(400, "request body must be valid JSON") from None


def _parse(model: type[BaseModel], data: Any, allow_empty: bool = False):
    if data is None and allow_empty:
        data = {}
    if not isinstance(data, dict):
        raise RouterError(400, "request body must be a JSON object")
    if "snapshot_dir" in data:
        raise RouterError(400, "snapshot_dir is not accepted by the router; use snapshot_version")
    try:
        return model.model_validate(data)
    except ValidationError as e:
        raise RouterError(422, _format_errors(e.errors())) from None


def _format_errors(errors: list) -> str:
    parts = []
    for err in errors[:10]:
        loc = ".".join(str(x) for x in err.get("loc", ()) if x not in ("body", "query", "path"))
        parts.append(f"{loc}: {err.get('msg', 'invalid')}" if loc else str(err.get("msg", "invalid")))
    return "; ".join(parts) or "invalid request"


def _json(status: int, content: Any, headers: Optional[dict] = None) -> JSONResponse:
    h = {"Cache-Control": "no-store"}
    h.update(headers or {})
    return JSONResponse(status_code=status, content=content, headers=h)


_INT_RE = re.compile(r"\A[+-]?[0-9]{1,20}\Z")


def _int_param(name: str, raw: Optional[str], lo: int, hi: int) -> int:
    """Strict integer path/query parameter, validated *after* lease authentication (422 on error)."""
    if raw is None or not _INT_RE.fullmatch(raw):
        raise RouterError(422, f"{name}: must be an integer")
    n = int(raw)
    if not lo <= n <= hi:
        raise RouterError(422, f"{name}: must be between {lo} and {hi}")
    return n


async def _proxied(r: Router, lease: Lease, fn: Callable, *args) -> Any:
    """Run blocking backend I/O on the router's dedicated proxy pool (Router.submit_proxy). The job owns
    `lease`: it is finished when the backend call really ends (not when a disconnected client cancels
    the await), so drains and the per-slot in-flight bound always see the true number of accepted
    backend calls. The job re-checks the lease right before contacting the backend (forward)."""
    return await asyncio.wrap_future(r.submit_proxy(lease, fn, *args))


def create_app(router: Optional[Router] = None, config: Optional[RouterConfig] = None) -> FastAPI:
    if router is None and config is not None:
        # Build now, not in the lifespan: Router keeps only token digests, and the lifespan closure must
        # never capture the caller's RouterConfig (it holds the plaintext admin/claim tokens).
        router = build_router(config)
    del config  # not referenced below, so no closure cell can keep it alive
    holder: dict[str, Optional[Router]] = {"router": router}

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI):
        r = holder["router"] or build_router()  # module-level app: config from ROUTER_* env at startup
        holder["router"] = r
        app.state.router = r
        await run_in_threadpool(r.start)
        try:
            yield
        finally:
            await run_in_threadpool(r.stop)

    app = FastAPI(title="Tenant warm-pool router", version="0.1.0", lifespan=lifespan,
                  docs_url=None, redoc_url=None, openapi_url=None)

    def R() -> Router:
        r = holder["router"]
        if r is None:
            raise RouterError(503, "router not started")
        return r

    async def router_error(_: Request, exc: RouterError):
        return _json(exc.status, {"error": exc.message}, exc.headers)

    async def validation_error(_: Request, exc: RequestValidationError):
        return _json(422, {"error": _format_errors(exc.errors())})

    async def http_error(_: Request, exc: StarletteHTTPException):
        return _json(exc.status_code, {"error": redact(exc.detail)}, getattr(exc, "headers", None))

    async def unhandled(_: Request, exc: Exception):
        log.exception("unhandled router error")
        return _json(500, {"error": "internal router error"})

    app.add_exception_handler(RouterError, router_error)
    app.add_exception_handler(RequestValidationError, validation_error)
    app.add_exception_handler(StarletteHTTPException, http_error)
    app.add_exception_handler(Exception, unhandled)

    # Control plane: /v1/health, /v1/status and /v1/pool are in-memory and run on the event loop;
    # claim and release run on Starlette's worker pool. Tenant traffic (cypher/sql/history/reload) runs
    # on the router's own bounded proxy pool (_proxied), so it can never starve these endpoints.
    @app.get("/v1/health")
    @app.get("/v1/status")
    async def health():
        body = R().status()
        return _json(503 if body["status"] == "down" else 200, body)

    @app.get("/v1/pool")
    async def pool(request: Request):
        r = R()
        r.check_admin(_bearer(request))
        return _json(200, r.pool_view())

    @app.post("/v1/claim")
    async def claim(request: Request):
        r = R()
        bearer = _bearer(request)
        if r.unauthenticated_claims:  # explicit dev opt-in, router listening on loopback
            client = request.client.host if request.client else None
            if client not in LOOPBACK_HOSTS:
                raise RouterError(401, "invalid or missing claim token", {"WWW-Authenticate": "Bearer"})
            scope = None
        else:
            scope = r.claim_scope(bearer)  # 401 before the body is read
        body = _parse(ClaimBody, await _read_json(request, r.config.max_body_bytes))
        r.check_claim_scope(scope, body.tenant_id)  # 403: valid token, other tenant
        # Idempotent re-claim proof: the tenant's lease in X-Lease-Token (or as the Bearer token in the
        # unauthenticated dev mode, where Authorization carries no claim token).
        lease_token = request.headers.get("x-lease-token") or (bearer if r.unauthenticated_claims else None)
        if lease_token is not None and not _valid_token(lease_token):
            lease_token = None
        result = await run_in_threadpool(r.claim, body.tenant_id, body.snapshot_version, lease_token)
        return _json(200, result)

    def _raw(resp: BackendResponse) -> Response:
        return Response(content=resp.body, status_code=resp.status, media_type="application/json",
                        headers={"Cache-Control": "no-store"})

    async def _query(tenant_id: str, request: Request, backend_path: str):
        r = R()
        token = _bearer(request)
        r.authorize(tenant_id, token)  # 401 before the body is read or validated
        q = _parse(QueryBody, await _read_json(request, r.config.max_body_bytes))
        lease = r.acquire(tenant_id, token)  # re-check + per-slot bound (429)
        resp = await _proxied(r, lease, r.forward, lease, "POST", backend_path, q.model_dump(exclude_none=True))
        return _raw(resp)

    @app.post("/v1/tenants/{tenant_id}/cypher")
    async def cypher(tenant_id: str, request: Request):
        return await _query(tenant_id, request, "/v1/cypher")

    @app.post("/v1/tenants/{tenant_id}/sql")
    async def sql(tenant_id: str, request: Request):
        return await _query(tenant_id, request, "/v1/sql")

    @app.get("/v1/tenants/{tenant_id}/history/{entity_id}")
    async def history(tenant_id: str, entity_id: str, request: Request):
        # Path/query values are plain strings here and validated only AFTER the lease check, so an
        # unauthenticated caller always gets the uniform 401, never a 422 that probes validation.
        r = R()
        token = _bearer(request)
        r.authorize(tenant_id, token)
        eid = _int_param("entity_id", entity_id, INT64_MIN, INT64_MAX)
        days = _int_param("days", request.query_params.get("days", "30"), 1, 3650)
        limit = _int_param("limit", request.query_params.get("limit", "1000"), 1, 100000)
        qs = urllib.parse.urlencode({"days": days, "limit": limit})
        lease = r.acquire(tenant_id, token)
        return _raw(await _proxied(r, lease, r.forward, lease, "GET", f"/v1/history/{eid}?{qs}"))

    @app.post("/v1/tenants/{tenant_id}/reload")
    async def reload(tenant_id: str, request: Request):
        r = R()
        token = _bearer(request)
        r.authorize(tenant_id, token)
        body = _parse(ReloadBody, await _read_json(request, r.config.max_body_bytes), allow_empty=True)
        if body.snapshot_version is not None:
            check_name("snapshot_version", body.snapshot_version)
        lease = r.acquire(tenant_id, token)
        result = await _proxied(r, lease, r.reload_leased, lease, tenant_id, body.snapshot_version)
        return _json(200, result)

    @app.post("/v1/tenants/{tenant_id}/release")
    def release(tenant_id: str, request: Request):
        return _json(200, R().release(tenant_id, _bearer(request)))

    return app


app = create_app()  # router built from ROUTER_* env vars at startup (lifespan)

if __name__ == "__main__":  # pragma: no cover
    import uvicorn

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    # The router itself refuses a non-loopback ROUTER_HOST without TLS (check_listen_transport); the
    # same ROUTER_SSL_CERTFILE / ROUTER_SSL_KEYFILE it validated are handed to uvicorn here.
    uvicorn.run(app, host=(os.environ.get("ROUTER_HOST") or "127.0.0.1").strip(),
                port=int(os.environ.get("ROUTER_PORT", "8090")), workers=1,
                ssl_certfile=(os.environ.get("ROUTER_SSL_CERTFILE") or "").strip() or None,
                ssl_keyfile=(os.environ.get("ROUTER_SSL_KEYFILE") or "").strip() or None)
