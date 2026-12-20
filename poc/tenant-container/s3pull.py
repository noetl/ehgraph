#!/usr/bin/env python3
"""S3 / object-store snapshot puller for the tenant container. Python 3 standard library only.

Pulls one immutable snapshot version, path-style addressed,

    <S3_ENDPOINT>/<S3_BUCKET>/<S3_PREFIX>/<tenant_id>/<version>/{manifest.json, graph.lbdb,
                                                               nodes.parquet, edges.parquet,
                                                               history.parquet}

into a private local cache dir <cache_dir>/<tenant_id>/<version>/ that app.py then opens exactly
like a SNAPSHOT_ROOT snapshot. Manifest-driven: no archive extraction, every file is streamed into
a private staging dir with its size and sha256 checked against manifest.json, then the staging dir
is renamed into place atomically. Any failure removes the staging dir and raises S3PullError, whose
.status is the HTTP status app.py returns:

    400 bad tenant/version/manifest_sha256      404 snapshot (manifest.json) not found
    409 cached version in use with other content 413 manifest/file/bundle over a size limit
    422 manifest invalid / wrong tenant or version / size or sha256 mismatch / pinned sha mismatch
    502 upstream error (redirect, 403, 5xx after retries, TLS, truncated transfer)
    503 misconfigured (env, endpoint policy)       504 timeout / fetch deadline exceeded
    507 not enough local cache space

Security model
--------------
* Endpoint: https only (http needs S3_ALLOW_HTTP=1); no userinfo, query, fragment or path. The host
  is resolved per request and every resolved address must be public (no loopback, private, CGNAT,
  link-local, multicast, unspecified, reserved, or the cloud metadata address) unless
  S3_ALLOW_PRIVATE_ENDPOINT=1. The connection goes to the address that was checked (no second DNS
  lookup, so no DNS rebinding between check and connect); TLS still verifies the endpoint hostname.
* http.client is used directly: redirects are never followed (3xx -> 502), HTTP(S)_PROXY is ignored,
  TLS uses ssl.create_default_context() (S3_CA_FILE replaces the system CA bundle when set).
* Credentials (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, optional AWS_SESSION_TOKEN, or the *_FILE
  variants) are only used to sign requests. They, the endpoint URL and request headers are never put
  in log lines or error messages.

Environment (S3Config.from_env)
-------------------------------
S3_ENDPOINT (alias S3_ENDPOINT_URL), S3_BUCKET, S3_PREFIX (default "snapshots"), S3_REGION
(default "us-east-1"), S3_CA_FILE, S3_ALLOW_HTTP, S3_ALLOW_PRIVATE_ENDPOINT,
S3_MAX_MANIFEST_BYTES (1 MiB), S3_MAX_FILE_BYTES (2 GiB), S3_MAX_BUNDLE_BYTES (4 GiB),
S3_CONNECT_TIMEOUT (5 s), S3_READ_TIMEOUT (30 s), S3_FETCH_DEADLINE (300 s, a hard bound on the
whole pull: every socket read is clamped to the time left and a watchdog shuts the socket down at
the deadline), S3_RETRIES (2, 0..5; anything else is an S3ConfigError).

Cache dir (prepare_cache_dir): must be absolute, a dedicated subdirectory (not /, /tmp, /var, /etc,
/app, /home, /Users, the home or temp dir, ...), not a symlink and not under a non-root-owned
symlink. It is wiped at start-up through directory fds, never following symlinks. A cache hit
re-hashes every data file against manifest.json; a mismatch is a cache miss.
"""
from __future__ import annotations

import concurrent.futures
import datetime as dt
import errno
import hashlib
import hmac
import http.client
import ipaddress
import json
import logging
import os
import re
import secrets
import shutil
import socket
import ssl
import stat
import tempfile
import threading
import time
import urllib.parse
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, Mapping, Union

# Must match app.py NAME_RE: tenant ids and versions are single path components.
NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
BUCKET_RE = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")
REGION_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,31}$")
S3_ERROR_CODE_RE = re.compile(rb"<Code>([A-Za-z0-9.]{1,64})</Code>")

# manifest "files" key -> the only accepted object basename
DATA_FILES = {"graph": "graph.lbdb", "nodes": "nodes.parquet", "edges": "edges.parquet",
              "history": "history.parquet"}
MANIFEST_NAME = "manifest.json"
VERIFIED_NAME = ".verified"  # sha256 of the verified manifest.json; written last, before the rename
CACHE_FILES = (MANIFEST_NAME, *DATA_FILES.values(), VERIFIED_NAME)

EMPTY_SHA256 = hashlib.sha256(b"").hexdigest()
METADATA_IPS = frozenset({ipaddress.ip_address("169.254.169.254"), ipaddress.ip_address("fd00:ec2::254")})
CHUNK = 1 << 20
RETRY_BACKOFF_S = (0.25, 0.75)
MAX_RETRIES = 5
FREE_SPACE_HEADROOM = 16 << 20
# Cached files are read-only; dirs stay 0700 so the owning uid (10001 in the image) can always
# unlink them after release without a chmod dance (safe_rmtree_under copes with 0500 too).
CACHED_FILE_MODE, CACHE_DIR_MODE = 0o400, 0o700


class S3PullError(Exception):
    """Typed puller failure. .status is the HTTP status to return; str(e) is safe to show."""

    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


class S3ConfigError(S3PullError):
    """Invalid S3_* / AWS_* configuration (always HTTP 503)."""

    def __init__(self, message: str):
        super().__init__(503, message)


class S3ObjectExists(S3PullError):
    """A create-only PUT (If-None-Match: *) found the key already written (HTTP 412, or 409
    ConditionalRequestConflict while another conditional write of it is in flight). Always 409."""

    def __init__(self, message: str):
        super().__init__(409, message)


class _Transient(Exception):
    """Retryable failure (connection error, truncated transfer, HTTP 500/503)."""


# ------------------------------------------------------------------------ SigV4
def _hmac(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()


def uri_encode(s: str, safe: str = "-_.~") -> str:
    """RFC 3986 encoding as SigV4 requires (S3 object keys: '/' kept, each segment encoded once)."""
    return urllib.parse.quote(s, safe=safe)


# A query is a mapping or a sequence of (key, value) pairs; only the latter can repeat a key.
Query = Union[Mapping[str, str], Iterable[tuple[str, str]], None]


def canonical_query(query: Query) -> str:
    """SigV4 canonical query string: every key and value is URI-encoded first, then the pairs are
    sorted by (encoded key, encoded value) -- the byte order of the *encoded* form, as AWS
    specifies -- and repeated keys are all kept."""
    if query is None:
        return ""
    pairs = query.items() if isinstance(query, Mapping) else query
    encoded = sorted((uri_encode(str(k)), uri_encode(str(v))) for k, v in pairs)
    return "&".join(f"{k}={v}" for k, v in encoded)


def canonical_request(method: str, canonical_uri: str, query: Query,
                      headers: Mapping[str, str], payload_sha256: str) -> tuple[str, str]:
    """Return (canonical request, signed headers). canonical_uri must already be URI-encoded."""
    q = canonical_query(query)
    norm = sorted((k.strip().lower(), " ".join(str(v).strip().split())) for k, v in headers.items())
    canon_headers = "".join(f"{k}:{v}\n" for k, v in norm)
    signed = ";".join(k for k, _ in norm)
    return "\n".join([method, canonical_uri, q, canon_headers, signed, payload_sha256]), signed


def string_to_sign(amz_date: str, scope: str, canon_req: str) -> str:
    return "\n".join(["AWS4-HMAC-SHA256", amz_date, scope,
                      hashlib.sha256(canon_req.encode()).hexdigest()])


def signing_key(secret_key: str, date: str, region: str, service: str) -> bytes:
    k = _hmac(("AWS4" + secret_key).encode(), date)
    k = _hmac(k, region)
    k = _hmac(k, service)
    return _hmac(k, "aws4_request")


def sign(method: str, canonical_uri: str, query: Query, headers: Mapping[str, str],
         payload_sha256: str, access_key: str, secret_key: str, region: str, service: str,
         amz_date: str) -> str:
    """AWS Signature Version 4 over exactly `headers` (which must include host and x-amz-date).
    Returns the Authorization header value."""
    date = amz_date[:8]
    scope = f"{date}/{region}/{service}/aws4_request"
    canon, signed = canonical_request(method, canonical_uri, query, headers, payload_sha256)
    sig = hmac.new(signing_key(secret_key, date, region, service),
                   string_to_sign(amz_date, scope, canon).encode(), hashlib.sha256).hexdigest()
    return f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed}, Signature={sig}"


# ------------------------------------------------------------------------ config
def _flag(env: Mapping[str, str], name: str) -> bool:
    return env.get(name, "0").strip() == "1"


def _num(env: Mapping[str, str], name: str, default, conv):
    raw = env.get(name, "").strip()
    if not raw:
        return default
    try:
        v = conv(raw)
    except ValueError:
        raise S3PullError(503, f"{name} must be a number") from None
    if not v > 0:
        raise S3PullError(503, f"{name} must be > 0")
    return v


def _secret(env: Mapping[str, str], name: str) -> str | None:
    path = env.get(name + "_FILE", "").strip()
    if path:
        try:
            value = Path(path).read_text().strip()
        except (OSError, UnicodeDecodeError):
            raise S3PullError(503, f"cannot read {name}_FILE") from None
    else:
        value = env.get(name, "").strip()
    return value or None


def parse_endpoint(endpoint: str, allow_http: bool) -> tuple[str, str, int]:
    """Validate an endpoint URL -> (scheme, host, port). Messages never echo the URL (it could
    carry a password in userinfo)."""
    if any(c in endpoint for c in "?#") or any(ord(c) < 33 for c in endpoint):
        raise S3PullError(503, "S3_ENDPOINT must not contain a query, fragment or whitespace")
    try:
        u = urllib.parse.urlsplit(endpoint)
        port = u.port
    except ValueError:
        raise S3PullError(503, "S3_ENDPOINT is not a valid URL") from None
    scheme = u.scheme.lower()
    if scheme not in ("https", "http"):
        raise S3PullError(503, "S3_ENDPOINT must be an https:// URL")
    if scheme == "http" and not allow_http:
        raise S3PullError(503, "S3_ENDPOINT uses plain http; set S3_ALLOW_HTTP=1 to allow it (local tests only)")
    if "@" in u.netloc or u.username is not None or u.password is not None:
        raise S3PullError(503, "S3_ENDPOINT must not contain userinfo (credentials go in AWS_* variables)")
    if u.path not in ("", "/"):
        raise S3PullError(503, "S3_ENDPOINT must be scheme://host[:port] (path-style bucket addressing is added)")
    host = u.hostname
    if not host:
        raise S3PullError(503, "S3_ENDPOINT has no host")
    return scheme, host, port or (443 if scheme == "https" else 80)


def _prefix(raw: str) -> str:
    parts = [p for p in raw.strip().strip("/").split("/") if p]
    for p in parts:
        if not NAME_RE.match(p):
            raise S3PullError(503, f"S3_PREFIX segments must match {NAME_RE.pattern}")
    return "/".join(parts)


@dataclass(frozen=True)
class S3Config:
    scheme: str
    host: str
    port: int
    bucket: str
    prefix: str
    region: str
    access_key: str = field(repr=False)
    secret_key: str = field(repr=False)
    session_token: str | None = field(default=None, repr=False)
    ca_file: str | None = None
    allow_private: bool = False
    max_manifest_bytes: int = 1 << 20
    max_file_bytes: int = 2 << 30
    max_bundle_bytes: int = 4 << 30
    connect_timeout: float = 5.0
    read_timeout: float = 30.0
    fetch_deadline: float = 300.0
    retries: int = 2

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "S3Config":
        env = os.environ if env is None else env
        endpoint = (env.get("S3_ENDPOINT") or env.get("S3_ENDPOINT_URL") or "").strip()
        if not endpoint:
            raise S3PullError(503, "S3_ENDPOINT is not set (SNAPSHOT_SOURCE=s3)")
        scheme, host, port = parse_endpoint(endpoint, _flag(env, "S3_ALLOW_HTTP"))
        bucket = env.get("S3_BUCKET", "").strip()
        if not BUCKET_RE.match(bucket) or ".." in bucket:
            raise S3PullError(503, "S3_BUCKET is not set or is not a valid bucket name")
        region = env.get("S3_REGION", "").strip() or "us-east-1"
        if not REGION_RE.match(region):
            raise S3PullError(503, "S3_REGION is not a valid region name")
        ca_file = env.get("S3_CA_FILE", "").strip() or None
        if ca_file and not os.path.isfile(ca_file):
            raise S3PullError(503, "S3_CA_FILE does not exist")
        access_key = _secret(env, "AWS_ACCESS_KEY_ID")
        secret_key = _secret(env, "AWS_SECRET_ACCESS_KEY")
        if not access_key or not secret_key:
            raise S3PullError(503, "S3 credentials are not configured (AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY "
                                   "or their *_FILE variants)")
        retries_raw = env.get("S3_RETRIES", "").strip()
        try:
            retries = int(retries_raw) if retries_raw else 2
        except ValueError:
            raise S3ConfigError("S3_RETRIES must be an integer") from None
        if not 0 <= retries <= MAX_RETRIES:
            raise S3ConfigError(f"S3_RETRIES must be between 0 and {MAX_RETRIES}")
        return cls(
            scheme=scheme, host=host, port=port, bucket=bucket,
            prefix=_prefix(env.get("S3_PREFIX", "snapshots")), region=region,
            access_key=access_key, secret_key=secret_key,
            session_token=_secret(env, "AWS_SESSION_TOKEN"), ca_file=ca_file,
            allow_private=_flag(env, "S3_ALLOW_PRIVATE_ENDPOINT"),
            max_manifest_bytes=_num(env, "S3_MAX_MANIFEST_BYTES", 1 << 20, int),
            max_file_bytes=_num(env, "S3_MAX_FILE_BYTES", 2 << 30, int),
            max_bundle_bytes=_num(env, "S3_MAX_BUNDLE_BYTES", 4 << 30, int),
            connect_timeout=_num(env, "S3_CONNECT_TIMEOUT", 5.0, float),
            read_timeout=_num(env, "S3_READ_TIMEOUT", 30.0, float),
            fetch_deadline=_num(env, "S3_FETCH_DEADLINE", 300.0, float),
            retries=retries,
        )

    @property
    def host_header(self) -> str:
        h = f"[{self.host}]" if ":" in self.host else self.host
        default = 443 if self.scheme == "https" else 80
        return h if self.port == default else f"{h}:{self.port}"

    def bucket_path(self) -> str:
        return "/" + uri_encode(self.bucket)

    def object_path(self, *parts: str) -> str:
        """Path-style URI for <bucket>/<prefix>/<parts...>, each segment encoded once."""
        segs = [self.bucket, *(self.prefix.split("/") if self.prefix else []), *parts]
        return "/" + "/".join(uri_encode(s) for s in segs)

    def object_uri(self, *parts: str) -> str:
        return "s3://" + "/".join([self.bucket, *([self.prefix] if self.prefix else []), *parts])


# -------------------------------------------------------------------- transport
def ip_blocked(ip: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """True for anything that is not a plain public unicast address."""
    if ip.version == 6 and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return (
        ip in METADATA_IPS or ip.is_loopback or ip.is_private or ip.is_link_local or ip.is_multicast
        or ip.is_unspecified or ip.is_reserved or not ip.is_global
    )


DEADLINE_MSG = "snapshot fetch deadline exceeded (S3_FETCH_DEADLINE)"


def _getaddrinfo_bounded(host: str, port: int, deadline: float | None) -> list:
    """socket.getaddrinfo, but a stalled resolver cannot outlive the fetch deadline: the lookup runs
    in a daemon thread (getaddrinfo has no timeout and cannot be interrupted) and we wait for it at
    most until the deadline -- then 504, leaving the thread to finish or die with the process."""
    if deadline is None:
        return socket.getaddrinfo(host, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP)
    left = deadline - time.monotonic()
    if left <= 0:
        raise S3PullError(504, DEADLINE_MSG)
    fut: concurrent.futures.Future = concurrent.futures.Future()

    def run() -> None:
        try:
            res = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP)
        except BaseException as e:  # handed to the waiting caller
            fut.set_exception(e)
        else:
            fut.set_result(res)

    threading.Thread(target=run, name="s3pull-dns", daemon=True).start()
    try:
        return fut.result(timeout=left)
    except concurrent.futures.TimeoutError:
        raise S3PullError(504, DEADLINE_MSG + " while resolving the S3 endpoint host") from None


def resolve_endpoint(cfg: S3Config, deadline: float | None = None) -> list[tuple[int, Any]]:
    """Resolve the endpoint host (bounded by deadline, if given) and apply the address policy.
    Returns [(family, sockaddr)]."""
    try:
        infos = _getaddrinfo_bounded(cfg.host, cfg.port, deadline)
    except (socket.gaierror, UnicodeError):
        raise S3PullError(502, "cannot resolve the S3 endpoint host") from None
    addrs = []
    for family, _, _, _, sockaddr in infos:
        if family not in (socket.AF_INET, socket.AF_INET6):
            continue
        ip = ipaddress.ip_address(sockaddr[0].split("%", 1)[0])
        if not cfg.allow_private and ip_blocked(ip):
            raise S3PullError(
                503,
                "S3 endpoint resolves to a loopback/private/link-local/metadata address; "
                "set S3_ALLOW_PRIVATE_ENDPOINT=1 to allow it",
            )
        addrs.append((family, sockaddr))
    if not addrs:
        raise S3PullError(502, "cannot resolve the S3 endpoint host")
    return addrs


def _connect_pinned(addrs, connect_timeout: float, read_timeout: float,
                    deadline: float | None = None) -> socket.socket:
    """Connect to the first reachable address. Each attempt's timeout is recomputed against the
    deadline, so N unreachable addresses cannot add up to N x connect_timeout past it."""
    last: OSError | None = None
    for family, sockaddr in addrs:
        timeout = connect_timeout
        if deadline is not None:
            left = deadline - time.monotonic()
            if left <= 0:
                raise S3PullError(504, DEADLINE_MSG)
            timeout = min(connect_timeout, left)
        s = socket.socket(family, socket.SOCK_STREAM)
        try:
            s.settimeout(timeout)
            s.connect(sockaddr)
            s.settimeout(read_timeout)
            return s
        except OSError as e:
            s.close()
            last = e
    raise last or ConnectionError("no usable endpoint address")


class _DeadlineMixin:
    """Overall-deadline watchdog: when the fetch deadline passes, the socket is shut down, so no
    blocking step after connect (sending the request, a trickled status line or header block, a
    body read) can outlive S3_FETCH_DEADLINE; connect and the TLS handshake use timeouts clamped to
    the time left. Body reads additionally clamp the socket timeout per read (_read_into)."""

    # The connected socket, kept here because http.client drops conn.sock (getresponse() calls
    # close() and hands the socket to the response when the server will close the connection).
    data_sock: socket.socket | None = None
    _watchdog: threading.Timer | None = None
    _deadline: float | None = None  # also bounds each connect attempt and the TLS handshake

    def arm_deadline(self, deadline: float) -> None:
        self._deadline = deadline
        # +10 ms: when it fires the deadline has certainly passed, so the failure is a 504
        t = threading.Timer(max(0.0, deadline - time.monotonic()) + 0.01, self._deadline_hit)
        t.daemon = True
        self._watchdog = t
        t.start()

    def _deadline_hit(self) -> None:
        sock = self.data_sock
        if sock is not None:
            try:  # the plain-socket shutdown, also for an SSLSocket: wakes any blocked reader
                socket.socket.shutdown(sock, socket.SHUT_RDWR)
            except OSError:
                pass

    def finish(self) -> None:
        """Cancel the watchdog and close the connection (use instead of close())."""
        if self._watchdog is not None:
            self._watchdog.cancel()
        self.close()
        if self.data_sock is not None:
            self.data_sock.close()
            self.data_sock = None


class _PinnedHTTPConnection(_DeadlineMixin, http.client.HTTPConnection):
    """HTTPConnection to pre-validated addresses (no second DNS lookup, never a proxy)."""

    def __init__(self, host, port, addrs, connect_timeout, read_timeout):
        super().__init__(host, port, timeout=connect_timeout, blocksize=CHUNK)
        self._addrs, self._read_timeout = addrs, read_timeout

    def connect(self):
        self.sock = self.data_sock = _connect_pinned(self._addrs, self.timeout, self._read_timeout,
                                                     self._deadline)


class _PinnedHTTPSConnection(_DeadlineMixin, http.client.HTTPSConnection):
    def __init__(self, host, port, addrs, connect_timeout, read_timeout, ctx):
        super().__init__(host, port, timeout=connect_timeout, context=ctx, blocksize=CHUNK)
        self._addrs, self._read_timeout, self._ctx = addrs, read_timeout, ctx

    def connect(self):
        sock = _connect_pinned(self._addrs, self.timeout, self._read_timeout, self._deadline)
        try:
            # handshake bounded by the connect timeout, re-clamped to the time left after connecting
            sock.settimeout(self.timeout if self._deadline is None
                            else min(self.timeout, _remaining(self._deadline)))
            self.sock = self.data_sock = self._ctx.wrap_socket(sock, server_hostname=self.host)
            self.sock.settimeout(self._read_timeout)
        except BaseException:
            sock.close()
            raise


def _ssl_context(cfg: S3Config) -> ssl.SSLContext:
    try:
        ctx = ssl.create_default_context(cafile=cfg.ca_file)
    except (OSError, ssl.SSLError):
        raise S3PullError(503, "cannot load S3_CA_FILE") from None
    ctx.minimum_version = ssl.TLSVersion.TLSv1_2
    return ctx


def _remaining(deadline: float) -> float:
    left = deadline - time.monotonic()
    if left <= 0:
        raise S3PullError(504, "snapshot fetch deadline exceeded (S3_FETCH_DEADLINE)")
    return left


def _classify(exc: BaseException, deadline: float | None = None) -> BaseException:
    """Map transport exceptions to S3PullError / _Transient. Messages carry the exception type
    (and errno text) only: never request headers or credentials. Any transport failure once the
    deadline has passed (e.g. the watchdog shut the socket down) is a 504, never retried."""
    if isinstance(exc, S3PullError):
        return exc
    if deadline is not None and time.monotonic() >= deadline:
        return S3PullError(504, "snapshot fetch deadline exceeded (S3_FETCH_DEADLINE)")
    if isinstance(exc, _Transient):
        return exc
    if isinstance(exc, (socket.timeout, TimeoutError)):
        return S3PullError(504, "object store request timed out")
    if isinstance(exc, ssl.SSLError):
        return S3PullError(502, f"TLS error talking to the object store ({type(exc).__name__})")
    if isinstance(exc, (ConnectionError, http.client.IncompleteRead, http.client.BadStatusLine)):
        return _Transient(type(exc).__name__)
    if isinstance(exc, (OSError, http.client.HTTPException)):
        return S3PullError(502, f"object store request failed ({type(exc).__name__})")
    return exc


def _signed_headers(cfg: S3Config, method: str, path: str, payload_sha256: str,
                    extra: Mapping[str, str] | None, now: dt.datetime | None = None) -> dict[str, str]:
    amz_date = (now or dt.datetime.now(dt.timezone.utc)).strftime("%Y%m%dT%H%M%SZ")
    headers = {"host": cfg.host_header, "x-amz-date": amz_date, "x-amz-content-sha256": payload_sha256}
    if cfg.session_token:
        headers["x-amz-security-token"] = cfg.session_token
    for k, v in (extra or {}).items():
        headers[k.lower()] = v
    headers["authorization"] = sign(method, path, None, headers, payload_sha256, cfg.access_key,
                                    cfg.secret_key, cfg.region, "s3", amz_date)
    return headers  # an explicit "host" also stops http.client from adding its own Host header


def _open(cfg: S3Config, method: str, path: str, deadline: float, *, body=None,
          payload_sha256: str = EMPTY_SHA256, extra_headers: Mapping[str, str] | None = None):
    """Send one request (no retries, no redirects). Returns (conn, resp); caller closes conn."""
    addrs = resolve_endpoint(cfg, deadline)
    left = _remaining(deadline)  # after the lookup, which may have used some of it
    ct, rt = min(cfg.connect_timeout, left), min(cfg.read_timeout, left)
    if cfg.scheme == "https":
        conn = _PinnedHTTPSConnection(cfg.host, cfg.port, addrs, ct, rt, _ssl_context(cfg))
    else:
        conn = _PinnedHTTPConnection(cfg.host, cfg.port, addrs, ct, rt)
    headers = _signed_headers(cfg, method, path, payload_sha256, extra_headers)
    try:
        conn.arm_deadline(deadline)
        conn.request(method, path, body=body, headers=headers)
        return conn, conn.getresponse()
    except BaseException:
        conn.finish()
        raise


def _read_into(conn, resp, cfg: S3Config, deadline: float, limit: int, sink: Callable[[bytes], None]) -> int:
    """Read the response body in bounded chunks until EOF or more than `limit` bytes were seen
    (then stop: the caller reports the overflow). Before every socket read the remaining fetch
    time is computed (<= 0 -> 504) and the socket timeout clamped to min(S3_READ_TIMEOUT,
    remaining); read1() does at most one underlying read, so a trickling peer cannot stretch a
    single call past the deadline. Returns the number of bytes passed to sink."""
    n = 0
    while n <= limit:
        left = _remaining(deadline)
        if conn.data_sock is not None:
            conn.data_sock.settimeout(min(cfg.read_timeout, left))
        chunk = resp.read1(min(CHUNK, limit + 1 - n))
        if not chunk:
            break
        n += len(chunk)
        sink(chunk)
    return n


def _error_code(resp) -> str:
    try:
        m = S3_ERROR_CODE_RE.search(resp.read(4096))
    except Exception:
        return ""
    return f" {m.group(1).decode()}" if m else ""


def _check_status(resp, what: str, not_found_status: int = 404, ok: tuple[int, ...] = (200,)) -> None:
    st = resp.status
    if st in ok:
        return
    if 300 <= st < 400:
        raise S3PullError(502, f"object store answered {what} with a redirect (HTTP {st}); redirects are never followed")
    code = _error_code(resp)
    if st == 404:
        raise S3PullError(not_found_status, f"{what} not found in the object store (HTTP 404{code})")
    if st in (500, 503):
        raise _Transient(f"HTTP {st}{code}")
    if st in (401, 403):
        raise S3PullError(502, f"object store denied access to {what} (HTTP {st}{code}); check credentials and bucket policy")
    raise S3PullError(502, f"object store returned HTTP {st}{code} for {what}")


def _content_length(resp) -> int | None:
    raw = resp.getheader("Content-Length")
    if raw is None:
        return None
    try:
        n = int(raw)
    except ValueError:
        raise S3PullError(502, "object store sent an invalid Content-Length") from None
    if n < 0:
        raise S3PullError(502, "object store sent an invalid Content-Length")
    return n


def with_retries(cfg: S3Config, deadline: float, fn: Callable[[], Any]) -> Any:
    """Run fn, retrying _Transient failures up to cfg.retries times with short backoff."""
    attempt = 0
    while True:
        try:
            return fn()
        except _Transient as e:
            if attempt >= cfg.retries:
                raise S3PullError(502, f"object store unavailable after {attempt + 1} attempt(s): {e}") from None
            delay = RETRY_BACKOFF_S[min(attempt, len(RETRY_BACKOFF_S) - 1)]
            if time.monotonic() + delay >= deadline:
                raise S3PullError(504, "snapshot fetch deadline exceeded (S3_FETCH_DEADLINE)") from None
            time.sleep(delay)
            attempt += 1


def request(cfg: S3Config, method: str, path: str, deadline: float, *, what: str,
            body_factory: Callable[[], Any] | None = None, payload_sha256: str = EMPTY_SHA256,
            extra_headers: Mapping[str, str] | None = None, ok: tuple[int, ...] = (200,),
            max_body: int = 64 << 10) -> tuple[int, bytes]:
    """Small signed request with retries (used by upload_snapshot.py). body_factory is called per
    attempt so file bodies are re-opened on retry. Returns (status, body prefix)."""

    def once():
        conn = body = None
        try:
            body = body_factory() if body_factory else None
            conn, resp = _open(cfg, method, path, deadline, body=body, payload_sha256=payload_sha256,
                               extra_headers=extra_headers)
            _check_status(resp, what, ok=ok)
            out: list[bytes] = []
            _read_into(conn, resp, cfg, deadline, max_body, out.append)
            return resp.status, b"".join(out)[:max_body]
        except Exception as e:
            raise _classify(e, deadline) from None
        finally:
            if conn is not None:
                conn.finish()
            if hasattr(body, "close"):
                body.close()

    return with_retries(cfg, deadline, once)


def put_object(cfg: S3Config, path: str, deadline: float, *, body_factory: Callable[[], Any],
               payload_sha256: str, content_length: int, content_type: str = "application/octet-stream",
               if_none_match: bool = False, extra_headers: Mapping[str, str] | None = None,
               what: str | None = None) -> int:
    """Signed PUT of one object (used by upload_snapshot.py). if_none_match=True sends the standard
    S3 conditional-create header "If-None-Match: *": the store refuses to replace an existing key
    with HTTP 412 (409 ConditionalRequestConflict if another conditional write of it is in flight),
    raised here as S3ObjectExists. This closes the race left by a HEAD preflight alone (two
    publishers both see "absent", then both write). Note: if an attempt is written but its response
    is lost (5xx/timeout), the automatic retry can see 412 for our own write; that is reported as a
    conflict too (re-check the object, then publish a new version or use --force). Returns the status."""
    what = what or path
    headers = {"content-length": str(content_length), "content-type": content_type}
    headers.update({k.lower(): v for k, v in (extra_headers or {}).items()})
    if if_none_match:
        headers["if-none-match"] = "*"
    ok = (200, 409, 412) if if_none_match else (200,)
    status, body = request(cfg, "PUT", path, deadline, what=what, body_factory=body_factory,
                           payload_sha256=payload_sha256, extra_headers=headers, ok=ok)
    if status == 412 or (status == 409 and b"ConditionalRequestConflict" in body):
        raise S3ObjectExists(
            f"{what} already exists (HTTP {status} on a create-only PUT): another publisher wrote it "
            "concurrently, or an earlier upload of this version was interrupted; snapshot versions are "
            "immutable -- publish a new version (or pass --force, local dev only)")
    if status == 409:
        code = S3_ERROR_CODE_RE.search(body)
        raise S3PullError(502, f"object store returned HTTP 409{' ' + code.group(1).decode() if code else ''} "
                               f"for {what}")
    return status


# --------------------------------------------------------------- local files
def _write_all(fd: int, data: bytes) -> None:
    view = memoryview(data)
    try:
        while view:
            view = view[os.write(fd, view):]
    except OSError as e:
        if e.errno in (errno.ENOSPC, getattr(errno, "EDQUOT", errno.ENOSPC)):
            raise S3PullError(507, "snapshot cache ran out of space") from None
        raise S3PullError(500, f"snapshot cache write failed ({errno.errorcode.get(e.errno, e.errno)})") from None


def _create_excl(path: Path) -> int:
    return os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0), 0o600)


def _write_new_file(path: Path, data: bytes) -> None:
    fd = _create_excl(path)
    try:
        _write_all(fd, data)
        os.fchmod(fd, CACHED_FILE_MODE)
    finally:
        os.close(fd)


def _read_nofollow(path: Path, cap: int) -> bytes:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0))
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError(errno.EINVAL, "not a regular file")
        out = []
        n = 0
        while n <= cap:
            b = os.read(fd, min(CHUNK, cap + 1 - n))
            if not b:
                break
            out.append(b)
            n += len(b)
        return b"".join(out)
    finally:
        os.close(fd)


def cache_dir_bytes(cache_dir: str | os.PathLike) -> int:
    """Total size of regular files under cache_dir (symlinks are neither followed nor counted)."""
    total, stack = 0, [os.fspath(cache_dir)]
    while stack:
        d = stack.pop()
        try:
            with os.scandir(d) as it:
                for e in it:
                    try:
                        if e.is_dir(follow_symlinks=False):
                            stack.append(e.path)
                        elif e.is_file(follow_symlinks=False):
                            total += e.stat(follow_symlinks=False).st_size
                    except OSError:
                        continue
        except OSError:
            continue
    return total


def safe_rmtree_under(root: str | os.PathLike, target: str | os.PathLike) -> bool:
    """Delete target (a dir tree, file or symlink) only if it lies strictly inside root.

    The target's parent is resolved, the target itself is not: a symlink target is unlinked, never
    followed. Read-only (0500) dirs are made writable first so the owner can always remove them.
    Returns False if target did not exist; raises ValueError for anything outside root."""
    root_real = os.path.realpath(root)
    target = os.path.abspath(target)
    name = os.path.basename(target)
    if name in ("", ".", ".."):
        raise ValueError("refusing to delete: invalid target name")
    parent_real = os.path.realpath(os.path.dirname(target))
    if os.path.commonpath([root_real, parent_real]) != root_real:
        raise ValueError("refusing to delete outside the snapshot cache dir")
    pfd = _open_dir_nofollow(parent_real)
    try:
        return _remove_entry_at(pfd, name)
    finally:
        os.close(pfd)


_DIR_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_CLOEXEC", 0)


def _open_dir_nofollow(path, dir_fd: int | None = None) -> int:
    """Open a directory without following a symlink in its last component (ELOOP/ENOTDIR if it
    is one) and check the result really is a directory."""
    fd = os.open(path, _DIR_FLAGS, dir_fd=dir_fd)
    if not stat.S_ISDIR(os.fstat(fd).st_mode):
        os.close(fd)
        raise NotADirectoryError(errno.ENOTDIR, "not a directory")
    return fd


def _remove_entry_at(dir_fd: int, name: str) -> bool:
    """Remove dir_fd/name, recursively, never following a symlink: every entry is lstat'ed
    relative to its parent fd, directories are opened O_NOFOLLOW (and must still be the inode
    that was lstat'ed), symlinks and files are unlinked. Read-only (0500) dirs we own are made
    writable through their fd first. Returns False if name did not exist."""
    try:
        st = os.stat(name, dir_fd=dir_fd, follow_symlinks=False)
    except FileNotFoundError:
        return False
    if not stat.S_ISDIR(st.st_mode):
        os.unlink(name, dir_fd=dir_fd)
        return True
    fd = _open_dir_nofollow(name, dir_fd=dir_fd)
    try:
        fst = os.fstat(fd)
        if (fst.st_dev, fst.st_ino) != (st.st_dev, st.st_ino):
            raise OSError(errno.EAGAIN, "directory changed while it was being removed")
        _wipe_dir_fd(fd)
    finally:
        os.close(fd)
    os.rmdir(name, dir_fd=dir_fd)
    return True


def _wipe_dir_fd(fd: int) -> int:
    """Remove every entry of the open directory fd (see _remove_entry_at). Returns the count."""
    try:
        os.fchmod(fd, CACHE_DIR_MODE)
    except OSError:
        pass  # not ours (e.g. a root-owned 1777 mount point): unlink reports what it cannot do
    with os.scandir(fd) as it:
        names = [e.name for e in it]
    return sum(_remove_entry_at(fd, n) for n in names)


# Never wipe one of these (or the user's home / the temp dir itself): SNAPSHOT_CACHE_DIR must be a
# dedicated subdirectory such as /cache or $TMPDIR/snapcache.
_BROAD_DIRS = frozenset({
    "/", "/tmp", "/var", "/var/tmp", "/var/lib", "/var/cache", "/var/run", "/run", "/etc", "/app",
    "/home", "/Users", "/root", "/usr", "/usr/local", "/bin", "/sbin", "/lib", "/lib64", "/opt",
    "/srv", "/mnt", "/media", "/dev", "/proc", "/sys", "/boot", "/private", "/private/tmp",
    "/private/var", "/private/etc", "/System", "/Library", "/Applications", "/Volumes", "/snapshots",
})


def _broad_dirs() -> set[str]:
    out = set(_BROAD_DIRS)
    for extra in (tempfile.gettempdir(), os.path.expanduser("~"), os.path.dirname(os.path.abspath(__file__))):
        out.add(os.path.normpath(os.path.abspath(extra)))
    return out | {os.path.realpath(d) for d in out}


def _check_cache_dir_path(path: str) -> None:
    """Reject a cache dir that is relative, broad, or reached through an untrusted symlink.

    Every existing component is lstat'ed: the cache dir itself must not be a symlink, and a
    symlinked parent is only accepted when it is owned by root (system links such as macOS
    /var -> private/var or /tmp -> private/tmp); a symlink anyone else could have planted is
    refused."""
    if not os.path.isabs(path):
        raise ValueError("SNAPSHOT_CACHE_DIR must be an absolute path")
    norm = os.path.normpath(path)
    broad = _broad_dirs()
    if norm in broad or os.path.realpath(norm) in broad:
        raise ValueError("SNAPSHOT_CACHE_DIR must be a dedicated subdirectory (it is wiped at start-up), "
                         "not a system, home or temp directory")
    parts = norm.split(os.sep)[1:]
    cur = os.sep
    for i, part in enumerate(parts):
        cur = os.path.join(cur, part)
        try:
            st = os.lstat(cur)
        except FileNotFoundError:
            return  # the rest is created by prepare_cache_dir
        if stat.S_ISLNK(st.st_mode):
            if i == len(parts) - 1:
                raise ValueError("SNAPSHOT_CACHE_DIR must not be a symlink")
            if st.st_uid != 0:
                raise ValueError("SNAPSHOT_CACHE_DIR has a symlinked parent component not owned by root")
        elif not stat.S_ISDIR(st.st_mode):
            raise ValueError("SNAPSHOT_CACHE_DIR (or a parent of it) is not a directory")


def prepare_cache_dir(cache_dir: str | os.PathLike) -> int:
    """Validate cache_dir (_check_cache_dir_path), create it (0700) and wipe anything left in it
    without following symlinks. Returns the number of top-level entries removed. Raises
    ValueError for an unsafe path."""
    path = os.fspath(cache_dir)
    _check_cache_dir_path(path)
    os.makedirs(path, mode=CACHE_DIR_MODE, exist_ok=True)
    _check_cache_dir_path(path)  # re-check: nothing was swapped in while creating it
    fd = _open_dir_nofollow(path)
    try:
        return _wipe_dir_fd(fd)
    finally:
        os.close(fd)


def remove_empty_dir_under(root: str | os.PathLike, target: str | os.PathLike) -> bool:
    """rmdir target if it is an empty directory strictly inside root; False otherwise (never raises
    for a non-empty, missing or replaced dir)."""
    root_real = os.path.realpath(root)
    target = os.path.abspath(target)
    name = os.path.basename(target)
    parent_real = os.path.realpath(os.path.dirname(target))
    if name in ("", ".", "..") or os.path.commonpath([root_real, parent_real]) != root_real:
        return False
    try:
        pfd = _open_dir_nofollow(parent_real)
    except OSError:
        return False
    try:
        if not stat.S_ISDIR(os.stat(name, dir_fd=pfd, follow_symlinks=False).st_mode):
            return False
        os.rmdir(name, dir_fd=pfd)
        return True
    except OSError:
        return False
    finally:
        os.close(pfd)


def _sha256_nofollow(path: Path) -> str:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | getattr(os, "O_CLOEXEC", 0))
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise OSError(errno.EINVAL, "not a regular file")
        h = hashlib.sha256()
        while True:
            b = os.read(fd, CHUNK)
            if not b:
                return h.hexdigest()
            h.update(b)
    finally:
        os.close(fd)


# -------------------------------------------------------------------- manifest
def check_name(kind: str, value: str | None) -> str:
    if not isinstance(value, str) or not NAME_RE.match(value):
        raise S3PullError(400, f"invalid {kind}: must match {NAME_RE.pattern}")
    return value


def check_sha256(value: str | None) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not SHA256_RE.match(value.strip().lower()):
        raise S3PullError(400, "manifest_sha256 must be 64 hex characters")
    return value.strip().lower()


def validate_manifest(raw: bytes, tenant_id: str, version: str, max_file_bytes: int,
                      max_bundle_bytes: int) -> dict:
    """Strict manifest check. Returns the parsed manifest; raises S3PullError 422/413."""
    try:
        m = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError):
        raise S3PullError(422, "manifest.json is not valid UTF-8 JSON") from None
    if not isinstance(m, dict):
        raise S3PullError(422, "manifest.json must be a JSON object")
    # Never echo the foreign manifest's values: they would disclose another tenant's id/layout.
    if m.get("tenant_id") != tenant_id:
        raise S3PullError(422, "manifest tenant_id mismatch")
    if m.get("snapshot_version") != version:
        raise S3PullError(422, "manifest snapshot_version mismatch")
    seq = m.get("seq")
    if type(seq) is not int or seq < 0:
        raise S3PullError(422, "manifest seq must be a non-negative integer")
    files = m.get("files")
    if not isinstance(files, dict) or set(files) != set(DATA_FILES):
        raise S3PullError(422, f"manifest files must have exactly the keys {sorted(DATA_FILES)}")
    total = 0
    for key, name in DATA_FILES.items():
        ent = files[key]
        if not isinstance(ent, dict) or ent.get("name") != name:
            raise S3PullError(422, f"manifest files.{key}.name must be {name!r}")
        n = ent.get("bytes")
        if type(n) is not int or n < 0:
            raise S3PullError(422, f"manifest files.{key}.bytes must be a non-negative integer")
        if n > max_file_bytes:
            raise S3PullError(413, f"{name} is {n} bytes, over S3_MAX_FILE_BYTES={max_file_bytes}")
        sha = ent.get("sha256")
        if not isinstance(sha, str) or not SHA256_RE.match(sha):
            raise S3PullError(422, f"manifest files.{key}.sha256 must be 64 lowercase hex characters")
        total += n
    if total > max_bundle_bytes:
        raise S3PullError(413, f"snapshot bundle is {total} bytes, over S3_MAX_BUNDLE_BYTES={max_bundle_bytes}")
    return m


def cached_snapshot(cfg: S3Config, final: Path, tenant_id: str, version: str,
                    manifest_sha256: str | None) -> dict | None:
    """Return {manifest_sha256, bytes} if final is a complete, verified cache entry (regular files
    only, no symlinks, .verified == sha256(manifest.json), pinned sha matches, and every data file's
    size *and sha256* match the manifest), else None: a corrupt entry is a cache miss."""
    try:
        if not stat.S_ISDIR(os.lstat(final).st_mode):
            return None
        sizes = {}
        for name in CACHE_FILES:
            st = os.lstat(final / name)
            if not stat.S_ISREG(st.st_mode):
                return None
            sizes[name] = st.st_size
        marker = _read_nofollow(final / VERIFIED_NAME, 128).decode("ascii").strip()
        raw = _read_nofollow(final / MANIFEST_NAME, cfg.max_manifest_bytes)
    except (OSError, UnicodeDecodeError):
        return None
    if not SHA256_RE.match(marker) or hashlib.sha256(raw).hexdigest() != marker:
        return None
    if manifest_sha256 and marker != manifest_sha256:
        return None
    try:
        m = validate_manifest(raw, tenant_id, version, cfg.max_file_bytes, cfg.max_bundle_bytes)
    except S3PullError:
        return None
    if any(sizes[name] != m["files"][key]["bytes"] for key, name in DATA_FILES.items()):
        return None
    try:
        for key, name in DATA_FILES.items():
            if not hmac.compare_digest(_sha256_nofollow(final / name), m["files"][key]["sha256"]):
                return None
    except OSError:
        return None
    return {"manifest_sha256": marker, "bytes": sum(sizes[n] for n in DATA_FILES.values()) + len(raw)}


# ------------------------------------------------------------------------ fetch
def _fetch_manifest(cfg: S3Config, tenant_id: str, version: str, deadline: float) -> bytes:
    path = cfg.object_path(tenant_id, version, MANIFEST_NAME)
    cap = cfg.max_manifest_bytes

    def once():
        conn = None
        try:
            conn, resp = _open(cfg, "GET", path, deadline)
            _check_status(resp, f"snapshot {tenant_id}/{version} manifest.json")
            cl = _content_length(resp)
            if cl is not None and cl > cap:
                raise S3PullError(413, f"manifest.json is {cl} bytes, over S3_MAX_MANIFEST_BYTES={cap}")
            parts: list[bytes] = []
            _read_into(conn, resp, cfg, deadline, cap, parts.append)
            data = b"".join(parts)
            if len(data) > cap:
                raise S3PullError(413, f"manifest.json is over S3_MAX_MANIFEST_BYTES={cap}")
            if cl is not None and len(data) != cl:
                raise _Transient(f"manifest.json transfer truncated at {len(data)}/{cl} bytes")
            return data
        except Exception as e:
            raise _classify(e, deadline) from None
        finally:
            if conn is not None:
                conn.finish()

    return with_retries(cfg, deadline, once)


def _download(cfg: S3Config, tenant_id: str, version: str, name: str, dest: Path, expected_bytes: int,
              expected_sha: str, deadline: float, stats: dict) -> None:
    """Stream one object into dest (created O_EXCL|O_NOFOLLOW, 0600 -> 0400), verifying the byte
    count and sha256 on the fly. A partial file is removed before any retry or error."""
    path = cfg.object_path(tenant_id, version, name)

    def once():
        conn = None
        fd = _create_excl(dest)
        ok = False
        try:
            conn, resp = _open(cfg, "GET", path, deadline)
            # manifest.json exists, so a missing data object is an upstream inconsistency
            _check_status(resp, name, not_found_status=502)
            cl = _content_length(resp)
            if cl is not None and cl != expected_bytes:
                raise S3PullError(422, f"{name}: object size {cl} != manifest bytes {expected_bytes}")
            h = hashlib.sha256()
            acc = {"n": 0, "hash_s": 0.0}

            def sink(chunk: bytes) -> None:
                acc["n"] += len(chunk)
                if acc["n"] > expected_bytes:
                    raise S3PullError(422, f"{name}: object is larger than manifest bytes {expected_bytes}")
                t = time.perf_counter()
                h.update(chunk)
                acc["hash_s"] += time.perf_counter() - t
                _write_all(fd, chunk)

            n = _read_into(conn, resp, cfg, deadline, expected_bytes, sink)
            hash_s = acc["hash_s"]
            if n != expected_bytes:
                if cl is not None:
                    raise _Transient(f"{name}: transfer truncated at {n}/{cl} bytes")
                raise S3PullError(422, f"{name}: object size {n} != manifest bytes {expected_bytes}")
            if h.hexdigest() != expected_sha:
                raise S3PullError(422, f"{name}: sha256 does not match the manifest (integrity check failed)")
            os.fchmod(fd, CACHED_FILE_MODE)
            stats["verify_s"] += hash_s
            ok = True
        except Exception as e:
            raise _classify(e, deadline) from None
        finally:
            os.close(fd)
            if conn is not None:
                conn.finish()
            if not ok:
                try:
                    os.unlink(dest)
                except FileNotFoundError:
                    pass

    with_retries(cfg, deadline, once)


@dataclass
class PullResult:
    path: Path
    telemetry: dict


def _telemetry(cache_hit: bool, nbytes: int, fetch_ms: float, verify_ms: float, manifest_sha: str,
               obj: str) -> dict:
    return {"cache_hit": cache_hit, "bytes": nbytes, "files": len(DATA_FILES) + 1,
            "fetch_ms": round(fetch_ms, 3), "verify_ms": round(verify_ms, 3),
            "manifest_sha256": manifest_sha, "object": obj}


def pull_snapshot(cfg: S3Config, cache_dir: str | os.PathLike, tenant_id: str, version: str,
                  manifest_sha256: str | None = None, *, allow_replace: bool = True) -> PullResult:
    """Ensure <cache_dir>/<tenant_id>/<version>/ holds the verified snapshot; return its path and
    fetch telemetry. allow_replace=False: never delete an existing (non-matching) cache entry,
    because another live snapshot may still be serving from it (-> 409)."""
    check_name("tenant_id", tenant_id)
    check_name("snapshot_version", version)
    manifest_sha256 = check_sha256(manifest_sha256)
    t0 = time.monotonic()
    deadline = t0 + cfg.fetch_deadline
    cache_dir = Path(cache_dir)
    tenant_dir = cache_dir / tenant_id
    final = tenant_dir / version
    obj = cfg.object_uri(tenant_id, version, MANIFEST_NAME)
    staging: Path | None = None
    succeeded = False
    try:
        tv = time.perf_counter()
        hit = cached_snapshot(cfg, final, tenant_id, version, manifest_sha256)
        if hit:
            succeeded = True
            return PullResult(final, _telemetry(True, hit["bytes"], 0.0, (time.perf_counter() - tv) * 1000,
                                                hit["manifest_sha256"], obj))
        if os.path.lexists(final):
            if not allow_replace:
                raise S3PullError(409, f"cached snapshot {tenant_id}/{version} is in use and does not match "
                                       "the request; retry after it is released")
            safe_rmtree_under(cache_dir, final)

        # Nothing is created on disk until the manifest has been fetched and validated.
        tf = time.perf_counter()
        raw = _fetch_manifest(cfg, tenant_id, version, deadline)
        tv = time.perf_counter()
        msha = hashlib.sha256(raw).hexdigest()
        if manifest_sha256 and msha != manifest_sha256:
            raise S3PullError(422, "manifest.json sha256 does not match the requested manifest_sha256")
        manifest = validate_manifest(raw, tenant_id, version, cfg.max_file_bytes, cfg.max_bundle_bytes)
        total = sum(manifest["files"][k]["bytes"] for k in DATA_FILES)
        if shutil.disk_usage(cache_dir).free < total + len(raw) + FREE_SPACE_HEADROOM:
            raise S3PullError(507, f"not enough free space in the snapshot cache for {total} bytes")
        stats = {"verify_s": time.perf_counter() - tv}

        staging = _make_staging(tenant_dir, version)
        for key, name in DATA_FILES.items():
            ent = manifest["files"][key]
            _download(cfg, tenant_id, version, name, staging / name, ent["bytes"], ent["sha256"], deadline, stats)
        _write_new_file(staging / MANIFEST_NAME, raw)
        _write_new_file(staging / VERIFIED_NAME, (msha + "\n").encode())
        os.chmod(staging, CACHE_DIR_MODE)
        _remaining(deadline)
        try:
            os.rename(staging, final)
        except OSError:
            # A concurrent pull of the same version won the race: use it if it verifies.
            hit = cached_snapshot(cfg, final, tenant_id, version, msha)
            if not hit:
                raise S3PullError(409, f"concurrent fetch of snapshot {tenant_id}/{version}; retry") from None
            safe_rmtree_under(cache_dir, staging)
        staging = None
        succeeded = True
        fetch_ms = (time.perf_counter() - tf) * 1000 - stats["verify_s"] * 1000
        return PullResult(final, _telemetry(False, total + len(raw), fetch_ms, stats["verify_s"] * 1000, msha, obj))
    except S3PullError:
        raise
    except OSError as e:
        if e.errno in (errno.ENOSPC, getattr(errno, "EDQUOT", errno.ENOSPC)):
            raise S3PullError(507, "snapshot cache ran out of space") from None
        raise S3PullError(500, f"snapshot cache error ({type(e).__name__}: "
                               f"{errno.errorcode.get(e.errno, e.errno)})") from None
    except Exception as e:
        raise S3PullError(500, f"snapshot fetch failed ({type(e).__name__})") from None
    finally:
        if staging is not None:
            try:
                safe_rmtree_under(cache_dir, staging)
            except (OSError, ValueError):
                pass
        if not succeeded:  # a failed pull never leaves an empty tenant dir behind
            remove_empty_dir_under(cache_dir, tenant_dir)


def _make_staging(tenant_dir: Path, version: str) -> Path:
    """Create the tenant dir (0700, a real directory, not a symlink) and a private staging dir in
    it. Retried once if a concurrent cleanup removed the (empty) tenant dir in between."""
    for attempt in range(2):
        try:
            os.mkdir(tenant_dir, CACHE_DIR_MODE)
        except FileExistsError:
            pass
        if not stat.S_ISDIR(os.lstat(tenant_dir).st_mode):
            raise S3PullError(500, "snapshot cache tenant dir is not a directory")
        try:
            return Path(tempfile.mkdtemp(prefix=f".{version}.part-", dir=tenant_dir))  # 0700, random
        except FileNotFoundError:
            if attempt:
                raise
    raise AssertionError("unreachable")


# ------------------------------------------------------------ app-side helpers
def check_active_manifest_pin(active_sha256: str | None, requested_sha256: str | None) -> None:
    """Idempotent claim: a manifest_sha256 pin must match the snapshot that is already active
    (409 otherwise, so a caller never silently gets content other than what it pinned)."""
    requested = check_sha256(requested_sha256)
    if requested is None:
        return
    if not active_sha256 or not hmac.compare_digest(active_sha256.lower(), requested):
        raise S3PullError(409, "already claimed with a different snapshot: manifest_sha256 does not "
                               "match the active snapshot")


class CachePins:
    """Reference counts on cached version dirs <root>/<tenant>/<version> (a claim/reload in progress
    or an open snapshot each hold one pin).

    When the last pin goes, the dir is renamed to a unique trash name *under the lock* -- so a new
    claim/reload of the same version, which pins first, either keeps it alive or starts from an empty
    slot -- and the slow delete of the trash runs outside the lock. If the rename fails for any reason
    other than the dir being gone, the live path is NOT deleted in place (that would race a new
    claim/reload of the same version): the key stays tracked in .stale and the rename is retried on the
    next unpin/sweep while it is unpinned. Likewise a trash dir whose delete fails is kept in
    .trash_pending and its delete retried on the next unpin/sweep; prepare_cache_dir wipes whatever
    is left at the next start.
    The lock may be shared with the caller's state lock; pin() expects it to be held."""

    def __init__(self, root: str | os.PathLike, lock: threading.Lock | None = None,
                 log: logging.Logger | None = None):
        self.root = Path(root)
        self.lock = lock or threading.Lock()
        self.log = log or logging.getLogger("s3pull")
        self.pins: dict[Path, int] = {}
        self.stale: set[Path] = set()
        # Renamed .trash-* dirs whose delete failed: {trash path: key}. Retried on every unpin/sweep
        # (a trash name is unique and never pinned, so deleting it later is always safe).
        self.trash_pending: dict[Path, Path] = {}

    def pin(self, key: Path) -> bool:
        """Caller holds the lock. Returns True if this is the only user of key, i.e. a stale or
        non-matching cache entry there may be replaced."""
        n = self.pins.get(key, 0) + 1
        self.pins[key] = n
        self.stale.discard(key)  # live again: pull_snapshot re-verifies (or replaces) what is there
        return n == 1

    def unpin(self, key: Path) -> None:
        """Drop one pin (caller must NOT hold the lock); the last one deletes the cached version."""
        with self.lock:
            n = self.pins.get(key, 0) - 1
            if n > 0:
                self.pins[key] = n
                return
            self.pins.pop(key, None)
            self.stale.add(key)
            trash = self._trash_stale_locked()
        self._delete(trash)

    def sweep(self) -> None:
        """Retry moving aside unpinned keys whose earlier rename failed, and deleting trash dirs whose
        earlier delete failed (caller must NOT hold the lock)."""
        with self.lock:
            trash = self._trash_stale_locked()
        self._delete(trash)

    def _trash_stale_locked(self) -> list[tuple[Path, Path | None]]:
        # Earlier failed deletes first; they are taken off the queue under the lock so two concurrent
        # sweeps never work on the same trash dir, and _delete puts back whatever fails again.
        out: list[tuple[Path, Path | None]] = [(key, trash) for trash, key in self.trash_pending.items()]
        self.trash_pending.clear()
        for key in list(self.stale):
            if self.pins.get(key):
                self.stale.discard(key)
                continue
            trash = key.with_name(f".{key.name}.trash-{secrets.token_hex(6)}")
            try:
                os.rename(key, trash)
            except FileNotFoundError:
                self.stale.discard(key)  # never fetched (failed pull) or already gone
                out.append((key, None))
                continue
            except OSError as e:
                self.log.warning("snapshot cache: cannot move %s aside (%s); keeping it for a later retry",
                                 key, type(e).__name__)
                continue
            self.stale.discard(key)
            out.append((key, trash))
        return out

    def _delete(self, items: list[tuple[Path, Path | None]]) -> None:
        for key, trash in items:
            if trash is not None:
                try:
                    safe_rmtree_under(self.root, trash)
                except OSError as e:  # e.g. EBUSY/EACCES: keep it queued for the next unpin/sweep
                    self.log.warning("snapshot cache cleanup failed for %s: %s; will retry", key,
                                     type(e).__name__)
                    with self.lock:
                        self.trash_pending[trash] = key
                except ValueError as e:  # outside the cache root: never retried
                    self.log.warning("snapshot cache cleanup failed for %s: %s", key, type(e).__name__)
            remove_empty_dir_under(self.root, key.parent)  # no empty tenant dirs left behind
