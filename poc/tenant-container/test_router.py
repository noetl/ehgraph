#!/usr/bin/env python3
"""Unit + integration tests for router.py (stdlib unittest; needs only requirements.txt).

Fake backends are tiny stdlib HTTP servers that mimic app.py's lifecycle (idle -> claimed ->
release -> idle with a sticky bound_tenant, draining while in-flight requests run, 404 for unknown
snapshots, 409 for another tenant) plus fault injection (5xx, dropped connections, slow queries,
malformed or mismatched claim/reload successes, health failures). The router runs for real under
uvicorn on an ephemeral loopback port. Podman is replaced by an in-memory fake CLI.

    cd poc/tenant-container && python -m unittest test_router -v

Codex Pass 1 findings -> test classes:
  P1-1 claim auth required + tenant-scoped ....... TestClaimAuth
  P1-2 loopback-only backends .................... TestBackendUrlValidation
  P2-1 strict claim/reload success validation .... TestClaimVerification, TestReloadVerification
  P2-2 query/reload failures quarantine .......... TestRequestFailureQuarantine
  P2-3 Podman ownership label before rm .......... TestPodmanDriver, TestPodmanRouter
  P2-4 shutdown vs running recycle ............... TestShutdown
  P2-5 per-slot 429 + isolated proxy pool ........ TestConcurrencyLimits
  P3-1 Podman extra-args allowlist ............... TestPodmanExtraArgs
  P3-2 DNS host:port / container-name redaction .. TestRedaction
  P3-3 trailing newline / control chars .......... TestNameValidation
  P3-4 history auth before validation ............ TestAuthBeforeValidation
  P3-5 requested version == claimed/queried ...... TestClaimVerification (+ test_router_e2e.py)

Codex Pass 2 findings -> test classes:
  P1-1 drain timeout vs stale queued requests .... TestDrainTimeoutRace
  P2-1 strict JSON before commit ................. TestStrictJson, TestClaimVerification, TestReloadVerification
  P2-2 strict ongoing health / _is_idle .......... TestOngoingHealthValidation, TestIsIdleStrict
  P3-1 --cpus / ROUTER_PODMAN_CPUS > 0 ........... TestPodmanExtraArgs, TestPodmanDriver
  P3-2 finite float env settings ................. TestHelpers
  P3-3/P3-4 E2E manifest counts / pool sync ...... test_router_e2e.py

Codex Pass 3 findings -> test classes:
  P2-1 unpaired surrogates before commit ......... TestStrictJson, TestClaimVerification, TestReloadVerification
  P2-2 claim retry skips already-tried slots ..... TestClaim
  P3-1 E2E release overlaps router in-flight ..... test_router_e2e.py
  P3-2 zero Podman memory/tmpfs/shares rejected .. TestPodmanDriver, TestPodmanExtraArgs
  P3-3 consistent /v1/pool snapshot .............. TestStatusAndAdmin

Codex Pass 6 findings -> test classes:
  P2 non-loopback listener needs TLS ............. TestListenTransport
  P2 claim/admin tokens >= 32 chars .............. TestNameValidation.test_short_tokens_rejected
  P3 create_app(config=) keeps no plaintext ...... TestCreateAppSecrets
  P3 numeric validation in __post_init__ ......... TestRouterConfigValidation
  P3 stopping reaper exits before cleanup ........ TestReaperShutdownAndLocking
  P3 static driver vs no-reuse E2E ............... test_router_e2e.py (setup_problem)
  health threshold quarantine is atomic .......... TestReaperShutdownAndLocking

Codex Pass 7 findings -> test classes:
  P2 strict bool / str TLS config types .......... TestRouterConfigValidation
  P3 oversized ints in float fields .............. TestRouterConfigValidation
  P3 failed start rolled back .................... TestStartRollback
"""
from __future__ import annotations

import ast
import contextlib
import dataclasses
import http.client
import json
import logging
import os
import socket
import subprocess
import sys
import threading
import time
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import uvicorn  # noqa: E402

import router  # noqa: E402

if not os.environ.get("ROUTER_TEST_VERBOSE"):
    logging.getLogger("tenant-router").setLevel(logging.CRITICAL)

# Configured claim/admin tokens must be >= router.MIN_SECRET_LEN (32) characters.
CLAIM = "test-claim-token-all-tenants-0123456789"
ADMIN = "test-admin-token-0123456789abcdef0123456789"
TOK_A = "tok-a-" + "a" * 32  # scoped to tenant-a
TOK_BC = "tok-bc-" + "b" * 32  # scoped to tenant-b, tenant-c
TOK_ALL = "tok-all-" + "c" * 32  # all tenants
CTL = "claim-secret-" + "d" * 32  # single control-plane token (ROUTER_CLAIM_TOKEN)
_DEFAULT = object()


# ------------------------------------------------------------------ fake backend
class FakeBackend:
    """In-process stand-in for one app.py container."""

    def __init__(self, allow_reuse: bool = False, versions=("v1", "v2", "v3")):
        self.lock = threading.Lock()
        self.allow_reuse = allow_reuse
        self.versions = set(versions)
        self.tenant_id = None
        self.bound_tenant = None
        self.version = None
        self.inflight = 0
        self.requests: list[tuple[str, str, dict]] = []
        self.claims: list[str] = []
        # fault injection
        self.health_fail = False
        self.claimed_health_patch: dict = {}  # merged into /v1/health while claimed
        self.claim_status = None
        self.claim_report_tenant = None
        self.claim_patch: dict = {}  # merged into a successful claim response
        self.claim_raw = None  # bytes: sent as the 200 claim body (backend still binds)
        self.claim_delay = 0.0
        self.query_delay = 0.0
        self.query_status = None  # force this HTTP status for /v1/cypher and /v1/sql
        self.query_drop = False  # close the connection without a response
        self.reload_status = None
        self.reload_patch: dict = {}
        self.reload_raw = None
        self.reload_noswap = False  # report success but keep serving the old version
        # swap to the new version, THEN fail: "drop" (close without a response), a float (sleep that
        # long before answering, i.e. a router read timeout) or an int HTTP status (e.g. 500)
        self.reload_after_swap = None
        self.release_status = None
        self.sticky_draining = False
        self._closed = False
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), _make_handler(self))
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def port(self) -> int:
        return self.server.server_address[1]

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self.server.shutdown()
            self.server.server_close()

    def paths(self, method: str | None = None) -> list[str]:
        with self.lock:
            return [p for m, p, _ in self.requests if method is None or m == method]

    def health_body(self) -> dict:
        with self.lock:
            if self.tenant_id:
                status = "claimed"
            elif self.inflight or self.sticky_draining:
                status = "draining"
            else:
                status = "idle"
            body = {
                "status": status,
                "tenant_id": self.tenant_id,
                "bound_tenant": self.bound_tenant,
                "snapshot_version": self.version,
                "snapshot_dir": f"/snapshots/{self.tenant_id}/{self.version}" if self.tenant_id else None,
                "active_snapshot_refs": self.inflight,
                "draining": status == "draining",
                "pid": 4242,
            }
            if self.tenant_id:
                body.update(self.claimed_health_patch)
            return body


def _make_handler(fake: FakeBackend):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *args):
            pass

        def _send_raw(self, status: int, data: bytes) -> None:
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(data)
            self.close_connection = True

        def _send(self, status: int, obj: dict) -> None:
            self._send_raw(status, json.dumps(obj).encode())

        def _body(self):
            n = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(n) if n else b""
            return json.loads(raw) if raw else None

        def _record(self) -> None:
            with fake.lock:
                fake.requests.append((self.command, self.path, {k.lower(): v for k, v in self.headers.items()}))

        def do_GET(self):
            self._record()
            url = urllib.parse.urlsplit(self.path)
            if url.path in ("/v1/health", "/v1/status"):
                if fake.health_fail:
                    return self._send(500, {"error": "boom in /snapshots/x/v1"})
                return self._send(200, fake.health_body())
            if url.path.startswith("/v1/history/"):
                qs = urllib.parse.parse_qs(url.query)
                with fake.lock:
                    tenant, version = fake.tenant_id, fake.version
                if tenant is None:
                    return self._send(409, {"error": "container is idle (unclaimed)"})
                return self._send(200, {"engine": "polars", "tenant": tenant, "snapshot_version": version,
                                        "entity_id": int(url.path.rsplit("/", 1)[1]),
                                        "days": int(qs["days"][0]), "limit": int(qs["limit"][0])})
            return self._send(404, {"error": "not found"})

        def do_POST(self):
            self._record()
            body = self._body() or {}
            path = self.path
            if path == "/v1/claim":
                return self._claim(body)
            if path == "/v1/release":
                if fake.release_status:
                    return self._send(fake.release_status, {"error": "release failed at /snapshots/x"})
                with fake.lock:
                    fake.tenant_id = None
                    fake.version = None
                return self._send(200, {"status": "idle", "bound_tenant": fake.bound_tenant})
            if path == "/v1/reload":
                return self._reload(body)
            if path in ("/v1/cypher", "/v1/sql"):
                return self._query(path, body)
            return self._send(404, {"error": "not found"})

        def _reload(self, body: dict):
            if fake.reload_status:
                return self._send(fake.reload_status, {"error": "reload exploded in /snapshots/t/v2"})
            with fake.lock:
                if fake.tenant_id is None:
                    return self._send(409, {"error": "container is idle"})
                version = body.get("snapshot_version") or "v2"
                if version not in fake.versions:
                    return self._send(404, {"error": f"snapshot not found: {fake.tenant_id}/{version}"})
                prev = fake.version
                if not fake.reload_noswap:
                    fake.version = version
                tenant = fake.tenant_id
            after = fake.reload_after_swap
            if after == "drop":
                self.close_connection = True
                return  # swapped, but no response: the router sees a transport error
            if isinstance(after, float):
                time.sleep(after)  # swapped, but the router times out before the answer
            elif isinstance(after, int):
                return self._send(after, {"error": "reload crashed after swap in /snapshots/t/v2"})
            if fake.reload_raw is not None:
                return self._send_raw(200, fake.reload_raw)
            resp = {"status": "claimed", "tenant_id": tenant, "previous_version": prev,
                    "snapshot_version": version, "reload_latency_ms": 1.0, "pid": 4242}
            resp.update(fake.reload_patch)
            return self._send(200, resp)

        def _claim(self, body: dict):
            if fake.claim_delay:
                time.sleep(fake.claim_delay)
            if fake.claim_status:
                return self._send(fake.claim_status,
                                  {"error": "forced failure at /snapshots/secret/v1 via http://10.1.2.3:9000/x"})
            tenant, version = body["tenant_id"], body.get("snapshot_version", "v1")
            with fake.lock:
                bound = fake.tenant_id or (None if fake.allow_reuse else fake.bound_tenant)
                if bound is not None and bound != tenant:
                    return self._send(409, {"error": "container is bound to another tenant"})
                if fake.tenant_id == tenant:
                    return self._send(200, {"status": "claimed", "already_claimed": True, "tenant_id": tenant,
                                            "snapshot_version": fake.version})
                if version not in fake.versions:
                    return self._send(404, {"error": f"snapshot not found: {tenant}/{version} in /snapshots/{tenant}"})
                fake.tenant_id = fake.bound_tenant = tenant
                fake.version = version
                fake.claims.append(tenant)
            if fake.claim_raw is not None:
                return self._send_raw(200, fake.claim_raw)
            resp = {
                "status": "claimed",
                "tenant_id": fake.claim_report_tenant or tenant,
                "snapshot_version": version,
                "snapshot_dir": f"/snapshots/{tenant}/{version}",
                "claim_latency_ms": 1.5,
                "counts": {"nodes": len(tenant)},
                "pid": 4242,
            }
            resp.update(fake.claim_patch)
            return self._send(200, resp)

        def _query(self, path: str, body: dict):
            if fake.query_drop:
                self.close_connection = True
                return  # no response at all: the router sees a transport error
            with fake.lock:
                tenant, version = fake.tenant_id, fake.version
                if tenant is None:
                    return self._send(409, {"error": "container is idle (unclaimed); call POST /v1/claim first"})
                fake.inflight += 1
            try:
                if fake.query_delay:
                    time.sleep(fake.query_delay)
            finally:
                with fake.lock:
                    fake.inflight -= 1
            if fake.query_status:
                return self._send(fake.query_status, {"error": "engine crashed reading /snapshots/t/v1/x.parquet"})
            if body.get("query") == "FAIL":
                return self._send(400, {"error": "sql error: IO Error: cannot open /snapshots/t/v1/nodes.parquet"})
            if body.get("query") == "FAILHOST":
                return self._send(400, {"error": "cannot reach pool-1.internal:8080 or db:5432 from tenant-pool-3"})
            return self._send(200, {"engine": "duckdb" if path == "/v1/sql" else "ladybug", "tenant": tenant,
                                    "snapshot_version": version, "query": body.get("query"),
                                    "params": body.get("params"), "rows": [[1]], "row_count": 1})

    return Handler


# ---------------------------------------------------------------- router harness
class _ThreadedUvicorn(uvicorn.Server):
    def install_signal_handlers(self) -> None:  # older uvicorn
        pass

    @contextlib.contextmanager
    def capture_signals(self):  # newer uvicorn
        yield


FAST = dict(reaper_interval_s=3600.0, drain_timeout_s=2.0, health_poll_interval_s=0.01, connect_timeout_s=1.0,
            read_timeout_s=5.0, health_timeout_s=1.0, start_timeout_s=2.0, quarantine_retry_s=0.05,
            unhealthy_threshold=2, claim_tokens={CLAIM: ["*"]})


def make_config(backends=(), **overrides) -> router.RouterConfig:
    cfg = dict(FAST, backends=tuple(b if isinstance(b, str) else b.url for b in backends))
    cfg.update(overrides)
    return router.RouterConfig(**cfg)


class RouterHarness:
    def __init__(self, backends, replace_hook=None, **overrides):
        self.config = make_config(backends, **overrides)
        if self.config.claim_tokens:
            self.claim_token = CLAIM if CLAIM in self.config.claim_tokens else None
        else:
            self.claim_token = self.config.claim_token
        self.router = router.build_router(self.config, replace_hook=replace_hook)
        app = router.create_app(self.router)
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", 0))
        self.port = sock.getsockname()[1]
        self.server = _ThreadedUvicorn(uvicorn.Config(app, log_level="critical", access_log=False, lifespan="on"))
        self.thread = threading.Thread(target=self.server.run, kwargs={"sockets": [sock]}, daemon=True)
        self.thread.start()
        deadline = time.monotonic() + 15
        while not self.server.started:
            if not self.thread.is_alive() or time.monotonic() > deadline:
                raise RuntimeError("router did not start")
            time.sleep(0.01)

    def call(self, method, path, body=None, token=None, headers=None, raw=None, chunked=False):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=15)
        h = dict(headers or {})
        if token:
            h["Authorization"] = f"Bearer {token}"
        data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        if data is not None:
            h.setdefault("Content-Type", "application/json")
        try:
            if chunked:  # no Content-Length: exercises the streaming body limit
                h["Transfer-Encoding"] = "chunked"
                parts = [data[i:i + 1024] for i in range(0, len(data), 1024)]
                conn.request(method, path, body=iter(parts), headers=h, encode_chunked=True)
            else:
                conn.request(method, path, body=data, headers=h)
            r = conn.getresponse()
            payload = r.read()
            hdrs = {k.lower(): v for k, v in r.getheaders()}
        finally:
            conn.close()
        try:
            j = json.loads(payload)
        except ValueError:
            j = None
        return r.status, j, hdrs

    def claim(self, tenant, version="v1", token=_DEFAULT, **kw):
        if token is _DEFAULT:
            token = self.claim_token
        return self.call("POST", "/v1/claim", {"tenant_id": tenant, "snapshot_version": version}, token=token, **kw)

    def query(self, tenant, token, kind="sql", q="SELECT 1", **kw):
        return self.call("POST", f"/v1/tenants/{tenant}/{kind}", {"query": q}, token=token, **kw)

    def states(self):
        return self.router.slot_states()

    def slot_of(self, tenant):
        with self.router._cond:
            return self.router._tenants.get(tenant)

    def wait_states(self, expected, timeout=5.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if sorted(self.states()) == sorted(expected):
                return
            time.sleep(0.01)
        raise AssertionError(f"slot states {self.states()} != expected {expected}")

    def close(self):
        self.server.should_exit = True
        self.thread.join(15)


def wait_for(pred, timeout=5.0, interval=0.01) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(interval)
    return pred()


class RouterTestCase(unittest.TestCase):
    def backends(self, n=1, **kw):
        bs = [FakeBackend(**kw) for _ in range(n)]
        for b in bs:
            self.addCleanup(b.close)
        return bs

    def harness(self, backends, **kw) -> RouterHarness:
        h = RouterHarness(backends, **kw)
        self.addCleanup(h.close)
        return h

    def assertNoLeak(self, obj, *needles):
        text = json.dumps(obj)
        for n in needles:
            self.assertNotIn(str(n), text)

    def backend_of(self, backends, tenant):
        return next(b for b in backends if tenant in b.claims)


# ------------------------------------------------------------------- unit tests
class TestBackendUrlValidation(unittest.TestCase):
    """P1-2: plaintext backends only over host-local loopback."""

    def test_accepts_loopback_with_port(self):
        self.assertEqual(router.parse_backend_url("http://127.0.0.1:18081"), router.Backend("127.0.0.1", 18081))
        self.assertEqual(router.parse_backend_url("http://localhost:8080/").host, "localhost")
        self.assertEqual(router.parse_backend_url("http://LOCALHOST:8080").host, "localhost")
        self.assertEqual(router.parse_backend_url("http://[::1]:8080").host, "::1")

    def test_rejects_non_loopback_hosts(self):
        for url in ("http://pool-1.internal:8080", "http://10.0.0.5:8080", "http://192.168.1.1:1",
                    "http://example.com:80", "http://[::2]:8080", "http://127.0.0.2:8080", "http://0.0.0.0:8080",
                    "http://localhost.evil.com:8080", "http://[::ffff:127.0.0.1]:8080"):
            with self.subTest(url=url), self.assertRaises(ValueError) as cm:
                router.parse_backend_url(url)
            self.assertIn("loopback", str(cm.exception))

    def test_rejects_malformed(self):
        bad = [
            "", "https://127.0.0.1:8080", "ftp://127.0.0.1:21", "http://127.0.0.1", "http://127.0.0.1:0",
            "http://127.0.0.1:99999", "http://user:pw@127.0.0.1:8080", "http://u@127.0.0.1:8080",
            "http://127.0.0.1:8080/v1", "http://127.0.0.1:8080?x=1", "http://127.0.0.1:8080#f",
            "http://127.0.0.1:8080?", "http://127.0.0.1:80 80", "http://127.0.0.1:8080\n", "http://127.0.0.1:8080\r",
            "127.0.0.1:8080", "http://:8080", "http://127.0.0.1:abc",
        ]
        for url in bad:
            with self.subTest(url=url), self.assertRaises(ValueError):
                router.parse_backend_url(url)

    def test_allowed_backend_hosts_env_is_refused(self):
        with self.assertRaises(ValueError) as cm:
            router.RouterConfig.from_env({"ROUTER_ALLOWED_BACKEND_HOSTS": "pool-1.internal"})
        self.assertIn("loopback", str(cm.exception))
        self.assertFalse(hasattr(router.RouterConfig(), "allowed_backend_hosts"))

    def test_static_driver_validation(self):
        with self.assertRaises(ValueError):
            router.StaticDriver(())
        with self.assertRaises(ValueError):
            router.StaticDriver(("http://127.0.0.1:1", "http://127.0.0.1:1"))
        with self.assertRaises(ValueError):
            router.StaticDriver(("http://192.168.1.1:1",))
        with self.assertRaises(ValueError):
            router.build_router(make_config(("http://pool-1.internal:8080",)))

    def test_replace_hook_cannot_introduce_non_loopback_backend(self):
        drv = router.StaticDriver(("http://127.0.0.1:1",), replace_hook=lambda i, old: router.Backend("10.0.0.9", 80))
        with self.assertRaises(router.DriverError):
            drv.replace(0, drv.backends[0])


class TestNameValidation(unittest.TestCase):
    """P3-3: fullmatch with \\Z; trailing newline and control characters always rejected."""

    def test_name_re_body_matches_app_py(self):
        tree = ast.parse((HERE / "app.py").read_text())
        pattern = None
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "NAME_RE" for t in node.targets):
                pattern = node.value.args[0].value
        self.assertIsNotNone(pattern)
        app_body = pattern.removeprefix("^").removesuffix("$")
        router_body = router.NAME_RE.pattern.removeprefix("\\A").removesuffix("\\Z")
        self.assertEqual(app_body, router_body)
        self.assertTrue(router.NAME_RE.pattern.startswith("\\A") and router.NAME_RE.pattern.endswith("\\Z"))

    def test_trailing_newline_and_control_chars_rejected(self):
        self.assertTrue(router.is_name("tenant-a"))
        self.assertTrue(router.is_name("v1.2_rc-3"))
        for bad in ("tenant-a\n", "tenant-a\r", "tenant-a\r\n", "tenant\na", "tenant-a\x00", "tenant-a\t",
                    "tenant-a\x7f", "\ntenant-a", "", "-a", ".a", "a/b", "a" * 129, None, 5):
            with self.subTest(bad=bad):
                self.assertFalse(router.is_name(bad))
        with self.assertRaises(router.RouterError) as cm:
            router.check_name("tenant_id", "tenant-a\n")
        self.assertEqual(cm.exception.status, 400)

    def test_podman_prefix_and_env_reject_newlines(self):
        base = dict(driver="podman", podman_image="localhost/img:1", podman_snapshot_dir="/srv/snapshots")
        for kw in ({"podman_name_prefix": "tenant-pool\n"}, {"podman_name_prefix": "tenant-pool\r"},
                   {"podman_env": ("A=1\n",)}, {"podman_env": ("A=1\x00",)}, {"podman_image": "img:1\n"},
                   {"podman_memory": "2g\n"}, {"podman_cpus": "2\n"}, {"podman_pids_limit": "512\n"},
                   {"podman_snapshot_dir": "/srv/snapshots\n"}, {"podman_bin": "podman\n"}):
            with self.subTest(kw=kw), self.assertRaises(ValueError):
                router.PodmanDriver(router.RouterConfig(**dict(base, **kw)), runner=FakePodman())

    def test_tokens_with_control_chars_rejected(self):
        long = "x" * 40  # long enough: only the character rules can reject these
        for cfg in ({"claim_tokens": {long + "\n": ["*"]}}, {"claim_token": long + "\n"},
                    {"claim_token": "a b" + long}, {"claim_tokens": {"": ["*"]}}, {"claim_token": ""},
                    {"claim_tokens": {"x" * 600: ["*"]}}):
            with self.subTest(cfg=list(cfg)), self.assertRaises(ValueError):
                router.claim_scopes(router.RouterConfig(**cfg))
        with self.assertRaises(ValueError):
            router.Router(make_config(("http://127.0.0.1:1",), admin_token=long + "\n"),
                          router.StaticDriver(("http://127.0.0.1:1",)))

    def test_short_tokens_rejected(self):
        # Codex pass 6 [P2]: configured claim/admin tokens need >= 32 chars (>= 128 bits as hex).
        self.assertEqual(router.MIN_SECRET_LEN, 32)
        short, ok = "s" * 31, "s" * 32
        for cfg in ({"claim_token": short}, {"claim_tokens": {short: ["*"]}},
                    {"claim_tokens": {ok + "x": ["tenant-a"], short: ["tenant-b"]}}, {"claim_token": "tok"}):
            with self.subTest(cfg=cfg), self.assertRaises(ValueError) as cm:
                router.claim_scopes(router.RouterConfig(**cfg))
            self.assertIn("32", str(cm.exception))
            self.assertNotIn(short, str(cm.exception))  # never echo a token
        for admin in (short, "adm", "x" * 16):
            with self.subTest(admin=admin), self.assertRaises(ValueError) as cm:
                router.Router(make_config(("http://127.0.0.1:1",), admin_token=admin),
                              router.StaticDriver(("http://127.0.0.1:1",)))
            self.assertIn("ROUTER_ADMIN_TOKEN", str(cm.exception))
        # the same rules apply through from_env + build_router
        for env in ({"ROUTER_CLAIM_TOKEN": short}, {"ROUTER_CLAIM_TOKENS": json.dumps({short: ["*"]})},
                    {"ROUTER_CLAIM_TOKEN": ok, "ROUTER_ADMIN_TOKEN": short}):
            with self.subTest(env=list(env)), self.assertRaises(ValueError):
                router.build_router(router.RouterConfig.from_env({"ROUTER_BACKENDS": "http://127.0.0.1:1", **env}))
        # exactly 32 (openssl rand -hex 16) and 64 (openssl rand -hex 32) chars are accepted
        for tok in (ok, "ab" * 32):
            self.assertEqual(len(router.claim_scopes(router.RouterConfig(claim_token=tok))), 1)
            router.Router(make_config(("http://127.0.0.1:1",), admin_token=tok),
                          router.StaticDriver(("http://127.0.0.1:1",)))


class TestRedaction(unittest.TestCase):
    """P3-2: DNS host:port, container names and IDs never reach clients or last_error."""

    def test_redact_basics(self):
        msg = ("IO Error: /snapshots/tenant-m/v1/nodes.parquet via http://127.0.0.1:18081/v1 "
               "at 10.0.0.1:8080 and [::1]:9 and localhost:8080 Traceback (most recent call last):\n  File x")
        out = router.redact(msg)
        for needle in ("/snapshots", "18081", "10.0.0.1", "::1", "localhost:8080", "File x"):
            self.assertNotIn(needle, out)
        self.assertIn("IO Error", out)
        self.assertEqual(router.redact("only read-only SELECT/WITH queries"), "only read-only SELECT/WITH queries")
        self.assertEqual(router.redact("snapshot not found: tenant-m/v9"), "snapshot not found: tenant-m/v9")
        self.assertLessEqual(len(router.redact("x" * 5000)), 500)

    def test_redact_dns_host_port(self):
        for host in ("pool-1.internal:8080", "db:5432", "tenant-graph-1:8080", "a.b.c.example.com:443"):
            with self.subTest(host=host):
                out = router.redact(f"connect to {host} failed")
                self.assertNotIn(host, out)
                self.assertIn("<host>", out)
        # plain number pairs and key: value text survive
        self.assertIn("LINE 1:5", router.redact("Parser Error: syntax error at LINE 1:5"))
        self.assertEqual(router.redact("days: must be an integer"), "days: must be an integer")

    def test_redact_container_names_and_ids(self):
        names = router.container_names_re("tenant-pool")
        cid = "ab" * 32
        out = router.redact(f"container 'tenant-pool-0' (tenant-pool-12, id {cid}) failed; tenant-pool-3:8080",
                            names_re=names)
        for needle in ("tenant-pool-0", "tenant-pool-12", "tenant-pool-3", cid, "8080"):
            self.assertNotIn(needle, out)
        self.assertIn("<container>", out)
        # tenant ids that merely share the prefix's words are kept
        self.assertIn("tenant-pool-0x", router.redact("tenant-pool-0x", names_re=names))
        self.assertIn("tenant-a", router.redact("tenant-a", names_re=names))
        custom = router.container_names_re("acme.pool")
        self.assertNotIn("acme.pool-7", router.redact("acme.pool-7 down", names_re=custom))
        self.assertIn("acmexpool-7", router.redact("acmexpool-7", names_re=custom))  # '.' is literal

    def test_router_last_error_redacts_container_names(self):
        drv = router.PodmanDriver(router.RouterConfig(driver="podman", podman_image="localhost/img:1",
                                                      podman_snapshot_dir="/srv/snapshots"), runner=FakePodman())
        r = router.Router(make_config(("http://127.0.0.1:1",)), drv)
        slot = router.Slot(0, router.Backend("127.0.0.1", 18081, "tenant-pool-0"))
        with r._cond:
            r._set_state(slot, router.SlotState.QUARANTINED,
                         "replace failed: container 'tenant-pool-0' at pool-1.internal:8080 /snapshots/x")
        for needle in ("tenant-pool-0", "pool-1.internal", "8080", "/snapshots"):
            self.assertNotIn(needle, slot.last_error)
        self.assertNotIn("tenant-pool-0", r.redact("tenant-pool-0"))

    def test_upstream_error(self):
        resp = router.BackendResponse(422, json.dumps(
            {"detail": [{"loc": ["query", "days"], "msg": "too big", "input": "SECRET"}]}).encode())
        out = router.upstream_error(resp)
        self.assertIn("days", out)
        self.assertNotIn("SECRET", out)
        self.assertIn("HTTP 418", router.upstream_error(router.BackendResponse(418, b"not json")))
        resp = router.BackendResponse(400, json.dumps({"error": "tenant-pool-1 at db.internal:5432"}).encode())
        out = router.upstream_error(resp, router.container_names_re("tenant-pool"))
        self.assertNotIn("tenant-pool-1", out)
        self.assertNotIn("db.internal", out)


class TestHelpers(unittest.TestCase):
    def test_sanitize(self):
        self.assertEqual(router.sanitize({"a": 1, "snapshot_dir": "/s", "pid": 1, "n": [{"snapshot_dir": 2}]}),
                         {"a": 1, "n": [{}]})

    def test_config_from_env(self):
        c = router.RouterConfig.from_env({
            "ROUTER_BACKENDS": " http://127.0.0.1:1 , http://127.0.0.1:2 ,",
            "ROUTER_ALLOW_REUSE": "1", "ROUTER_IDLE_TTL_S": "2.5", "ROUTER_ADMIN_TOKEN": ADMIN,
            "ROUTER_PODMAN_EXTRA_ARGS": "--pids-limit 256 --memory=1g",
            "ROUTER_PODMAN_ENV": "A=1,B=2",
            "ROUTER_CLAIM_TOKENS": json.dumps({TOK_A: ["tenant-a"], TOK_ALL: ["*"]}),
            "ROUTER_MAX_INFLIGHT_PER_SLOT": "3", "ROUTER_PROXY_WORKERS": "5", "ROUTER_MAX_BACKEND_FAILURES": "4",
        })
        self.assertEqual(c.backends, ("http://127.0.0.1:1", "http://127.0.0.1:2"))
        self.assertTrue(c.allow_reuse)
        self.assertEqual(c.idle_ttl_s, 2.5)
        self.assertEqual(c.admin_token, ADMIN)
        self.assertIsNone(c.claim_token)
        self.assertEqual(c.claim_tokens, {TOK_A: ["tenant-a"], TOK_ALL: ["*"]})
        self.assertEqual(c.podman_extra_args, ("--pids-limit", "256", "--memory=1g"))
        self.assertEqual(c.podman_env, ("A=1", "B=2"))
        self.assertEqual((c.max_inflight_per_slot, c.proxy_workers, c.max_backend_failures), (3, 5, 4))
        self.assertFalse(c.allow_unauthenticated_claim)
        d = router.RouterConfig.from_env({})
        self.assertFalse(d.allow_reuse)
        self.assertEqual(d.max_body_bytes, 1 << 20)
        self.assertIsNone(d.claim_tokens)
        for bad in ({"ROUTER_IDLE_TTL_S": "abc"}, {"ROUTER_DRAIN_TIMEOUT_S": "-1"},
                    {"ROUTER_CLAIM_TOKENS": "{not json"}, {"ROUTER_PODMAN_EXTRA_ARGS": "--memory 'unterminated"},
                    {"ROUTER_MAX_INFLIGHT_PER_SLOT": "0"}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                router.RouterConfig.from_env(bad)
        with self.assertRaises(ValueError):
            router.build_router(router.RouterConfig(driver="k8s"))

    def test_float_env_settings_must_be_finite(self):
        for name in ("ROUTER_IDLE_TTL_S", "ROUTER_DRAIN_TIMEOUT_S", "ROUTER_READ_TIMEOUT_S", "ROUTER_PODMAN_TIMEOUT_S",
                     "ROUTER_QUARANTINE_RETRY_S"):
            for bad in ("nan", "NaN", "inf", "-inf", "Infinity", "-Infinity", "+inf"):
                with self.subTest(name=name, value=bad), self.assertRaises(ValueError) as cm:
                    router.RouterConfig.from_env({name: bad})
                self.assertIn("finite", str(cm.exception))
        self.assertEqual(router.RouterConfig.from_env({"ROUTER_DRAIN_TIMEOUT_S": "0.5"}).drain_timeout_s, 0.5)

    def test_digest_equals(self):
        self.assertTrue(router._digest_equals("abc", router._digest("abc")))
        self.assertFalse(router._digest_equals("abd", router._digest("abc")))
        self.assertFalse(router._digest_equals(None, router._digest("abc")))
        self.assertFalse(router._digest_equals("", router._digest("")))

    def test_router_retains_no_plaintext_tokens(self):
        # Codex pass 4 [P3]: only SHA-256 digests of the admin, claim-map and control-plane tokens.
        admin, scoped, control = ("adm-SECRET-0123456789abcdef012345", "claim-SECRET-acme-42-0123456789abcd",
                                  "ctl-SECRET-plane-77-0123456789abcd")
        cfg = make_config(("http://127.0.0.1:1",), admin_token=admin, claim_tokens={scoped: ["acme"]},
                          claim_token=control)
        r = router.Router(cfg, router.StaticDriver(cfg.backends))
        self.assertIsNone(r.config.admin_token)
        self.assertFalse(r.config.claim_tokens)
        self.assertIsNone(r.config.claim_token)
        dumped = repr(r.config) + repr(dataclasses.asdict(r.config))
        for secret in (admin, scoped, control):
            self.assertNotIn(secret, dumped)
            self.assertNotIn(secret, repr(vars(r)))
        self.assertEqual(r.config.backends, cfg.backends)  # everything else is kept
        # auth still works from the digests alone
        r.check_admin(admin)
        for bad in (None, "", "adm-SECRET"):
            with self.assertRaises(router.RouterError):
                r.check_admin(bad)
        self.assertEqual(r.claim_scope(scoped), frozenset({"acme"}))
        self.assertEqual(r.claim_scope(control), frozenset({"*"}))
        # build_router hands the podman driver a sanitized config too (constructing it runs no podman)
        pr = router.build_router(dataclasses.replace(cfg, driver="podman", backends=(), podman_image="img:1",
                                                     podman_snapshot_dir="/tmp"))
        for secret in (admin, scoped, control):
            self.assertNotIn(secret, repr(vars(pr)) + repr(vars(pr.driver)))


# ---------------------------------------------------------------- fake podman
class FakePodman:
    """In-memory `podman` CLI: container exists / container inspect / rm / run."""

    def __init__(self, fail_on=None):
        self.calls: list[list[str]] = []
        self.containers: dict[str, dict] = {}  # name -> {"id", "labels"}
        self.fail_on = fail_on
        self.inspect_stdout = None
        self.kwargs = None
        self.lock = threading.Lock()

    def add(self, name, labels) -> str:
        cid = os.urandom(32).hex()
        self.containers[name] = {"id": cid, "labels": dict(labels)}
        return cid

    def owned_labels(self, index, prefix="tenant-pool"):
        return {router.LABEL_MANAGED: "true", router.LABEL_POOL: prefix, router.LABEL_SLOT: str(index)}

    def verbs(self):
        return [c[1] if c[1] != "container" else f"container {c[2]}" for c in self.calls]

    def __call__(self, argv, **kwargs):
        with self.lock:
            self.calls.append(list(argv))
            self.kwargs = kwargs
            args = argv[1:]

            def cp(rc=0, out=""):
                return subprocess.CompletedProcess(argv, rc, out, "error text")

            if self.fail_on and args[0] == self.fail_on:
                return cp(1)
            if args[:2] == ["container", "exists"]:
                return cp(0 if args[2] in self.containers else 1)
            if args[:2] == ["container", "inspect"]:
                c = self.containers.get(args[-1])
                if c is None:
                    return cp(125)
                if self.inspect_stdout is not None:
                    return cp(0, self.inspect_stdout)
                return cp(0, json.dumps([{"Id": c["id"], "Name": args[-1], "Config": {"Labels": c["labels"]}}]) + "\n")
            if args[0] == "rm":
                target = args[-1]
                for name, c in list(self.containers.items()):
                    if c["id"] == target or name == target:
                        del self.containers[name]
                return cp()
            if args[0] == "run":
                name = args[args.index("--name") + 1]
                if name in self.containers:
                    return cp(125)
                labels = dict(args[i + 1].split("=", 1) for i, a in enumerate(args) if a == "--label")
                return cp(0, self.add(name, labels) + "\n")
            return cp()


def podman_config(**kw) -> router.RouterConfig:
    base = dict(driver="podman", podman_image="localhost/tenant-graph-poc:0.1.0", podman_pool_size=2,
                podman_base_port=19000, podman_snapshot_dir="/srv/snapshots", claim_tokens={CLAIM: ["*"]})
    base.update(kw)
    return router.RouterConfig(**base)


class TestPodmanDriver(unittest.TestCase):
    """P2-3: containers are removed only after an ownership-label check, by verified ID."""

    def test_run_args_are_hardened_argv_with_ownership_labels(self):
        runner = FakePodman()
        drv = router.PodmanDriver(podman_config(), runner=runner)
        backends = drv.start()
        self.assertEqual([(b.host, b.port, b.name) for b in backends],
                         [("127.0.0.1", 19000, "tenant-pool-0"), ("127.0.0.1", 19001, "tenant-pool-1")])
        self.assertEqual(runner.verbs(), ["container exists", "run", "container exists", "run"])  # nothing to rm
        run = [c for c in runner.calls if c[1] == "run"][0]
        self.assertEqual(run[0], "podman")
        self.assertEqual(run[-1], "localhost/tenant-graph-poc:0.1.0")
        joined = " ".join(run)
        for part in ("-p 127.0.0.1:19000:8080", "--read-only", "--cap-drop ALL", "no-new-privileges",
                     "/srv/snapshots:/snapshots:ro,z", "--memory 2g", "--cpus 2", "--pids-limit 512",
                     f"--label {router.LABEL_MANAGED}=true", f"--label {router.LABEL_POOL}=tenant-pool",
                     f"--label {router.LABEL_SLOT}=0"):
            self.assertIn(part, joined)
        self.assertNotIn("ALLOW_TENANT_REUSE", joined)
        self.assertNotIn("shell", runner.kwargs)
        self.assertEqual(runner.containers["tenant-pool-0"]["labels"], runner.owned_labels(0))

    def test_direct_construction_retains_no_plaintext_tokens(self):
        # Codex pass 5 [P3]: the invariant must not depend on build_router() stripping the secrets.
        pad = "-0123456789abcdef0123456789"
        cfg = podman_config(admin_token="admin-secret-xyz" + pad, claim_token="claim-secret-xyz" + pad,
                            claim_tokens={"map-secret-xyz" + pad: ["*"]})
        drv = router.PodmanDriver(cfg, runner=FakePodman())
        self.assertIsNone(drv.config.admin_token)
        self.assertIsNone(drv.config.claim_token)
        self.assertIsNone(drv.config.claim_tokens)
        self.assertNotIn("secret-xyz", repr(vars(drv)))
        self.assertEqual(cfg.admin_token, "admin-secret-xyz" + pad)  # the caller's config is not mutated

    def test_replace_removes_owned_container_by_id(self):
        runner = FakePodman()
        drv = router.PodmanDriver(podman_config(allow_reuse=True), runner=runner)
        self.assertIn("ALLOW_TENANT_REUSE=1", drv.run_args(0))
        cid = runner.add("tenant-pool-1", runner.owned_labels(1))
        new = drv.replace(1, router.Backend("127.0.0.1", 19001, "tenant-pool-1"))
        self.assertEqual(new, router.Backend("127.0.0.1", 19001, "tenant-pool-1"))
        self.assertEqual(runner.verbs(), ["container exists", "container inspect", "rm", "run"])
        rm = [c for c in runner.calls if c[1] == "rm"][0]
        self.assertEqual(rm, ["podman", "rm", "-f", "--ignore", cid])  # the verified ID, not the name
        self.assertNotEqual(runner.containers["tenant-pool-1"]["id"], cid)

    def test_foreign_containers_are_never_removed(self):
        owned = FakePodman().owned_labels(0)
        cases = {
            "unlabeled": {},
            "managed=false": dict(owned, **{router.LABEL_MANAGED: "false"}),
            "other pool": dict(owned, **{router.LABEL_POOL: "other-pool"}),
            "other slot": dict(owned, **{router.LABEL_SLOT: "1"}),
            "no slot": {k: v for k, v in owned.items() if k != router.LABEL_SLOT},
        }
        for case, labels in cases.items():
            with self.subTest(case=case):
                runner = FakePodman()
                runner.add("tenant-pool-0", labels)
                drv = router.PodmanDriver(podman_config(), runner=runner)
                with self.assertRaises(router.ForeignContainerError):
                    drv.start()  # refuses to adopt or destroy somebody else's container
                with self.assertRaises(router.ForeignContainerError):
                    drv.replace(0, router.Backend("127.0.0.1", 19000, "tenant-pool-0"))
                self.assertNotIn("rm", [c[1] for c in runner.calls])
                self.assertNotIn("run", [c[1] for c in runner.calls])
                self.assertIn("tenant-pool-0", runner.containers)

    def test_inspect_runs_without_format_template(self):
        # Podman 4.9.3 rejects the {{json .Id}} Go template (rc=125); plain inspect JSON works everywhere.
        runner = FakePodman()
        cid = runner.add("tenant-pool-0", runner.owned_labels(0))
        drv = router.PodmanDriver(podman_config(), runner=runner)
        self.assertEqual(drv.owned_id(0), cid)
        inspect = [c for c in runner.calls if c[1:3] == ["container", "inspect"]][0]
        self.assertEqual(inspect, ["podman", "container", "inspect", "tenant-pool-0"])

    def test_unverifiable_inspect_output_is_treated_as_foreign(self):
        owned = FakePodman().owned_labels(0)
        good = {"Id": "ab" * 32, "Config": {"Labels": owned}}
        cases = {
            "garbage": "garbage",
            "null": "null",
            "empty list": "[]",
            "multi-element list": json.dumps([good, good]),
            "non-list dict": json.dumps(good),
            "non-list string": json.dumps("ab" * 32),
            "list of non-dict": json.dumps(["ab" * 32]),
            "non-hex id": json.dumps([dict(good, Id="not-hex")]),
            "missing id": json.dumps([{"Config": {"Labels": owned}}]),
            "missing Config": json.dumps([{"Id": "ab" * 32}]),
            "null Config": json.dumps([{"Id": "ab" * 32, "Config": None}]),
            "missing Labels": json.dumps([{"Id": "ab" * 32, "Config": {}}]),
            "null Labels": json.dumps([{"Id": "ab" * 32, "Config": {"Labels": None}}]),
            "old --format shape": json.dumps({"id": "ab" * 32, "labels": owned}),
        }
        for case, stdout in cases.items():
            with self.subTest(case=case):
                runner = FakePodman()
                runner.add("tenant-pool-0", runner.owned_labels(0))
                runner.inspect_stdout = stdout
                drv = router.PodmanDriver(podman_config(), runner=runner)
                with self.assertRaises(router.ForeignContainerError):
                    drv.replace(0, router.Backend("127.0.0.1", 19000, "tenant-pool-0"))
                self.assertNotIn("rm", [c[1] for c in runner.calls])

    def test_shutdown_removes_only_owned_containers(self):
        runner = FakePodman()
        drv = router.PodmanDriver(podman_config(), runner=runner)
        drv.start()
        del runner.containers["tenant-pool-1"]
        runner.add("tenant-pool-1", {"app": "someone-else"})  # foreign container took the name
        runner.calls.clear()
        drv.shutdown()
        self.assertNotIn("tenant-pool-0", runner.containers)
        self.assertIn("tenant-pool-1", runner.containers)
        self.assertEqual([c[1] for c in runner.calls if c[1] == "rm"], ["rm"])
        runner = FakePodman()
        runner.add("tenant-pool-0", runner.owned_labels(0))
        router.PodmanDriver(podman_config(podman_cleanup=False), runner=runner).shutdown()
        self.assertEqual(runner.calls, [])

    def test_failures(self):
        drv = router.PodmanDriver(podman_config(), runner=FakePodman(fail_on="run"))
        with self.assertRaises(router.DriverError):
            drv.replace(0, router.Backend("127.0.0.1", 19000))
        self.assertEqual(len(drv.start()), 2)  # failed starts still yield (unhealthy) slots
        runner = FakePodman()
        runner.add("tenant-pool-0", runner.owned_labels(0))
        runner.fail_on = "rm"
        with self.assertRaises(router.DriverError):
            router.PodmanDriver(podman_config(), runner=runner).replace(0, router.Backend("127.0.0.1", 19000))
        self.assertNotIn("run", [c[1] for c in runner.calls])

    def test_config_validation(self):
        for kw in ({"podman_image": ""}, {"podman_snapshot_dir": "rel/path"}, {"podman_snapshot_dir": "/a:b"},
                   {"podman_name_prefix": "Bad Name"}, {"podman_env": ("no-equals",)},
                   {"podman_base_port": 65535, "podman_pool_size": 3}, {"podman_memory": "lots"}):
            with self.subTest(kw=kw), self.assertRaises(ValueError):
                router.PodmanDriver(podman_config(**kw), runner=FakePodman())

    def test_podman_cpus_must_be_strictly_positive(self):
        for bad in ("0", "0.0", "00", "0.000", "000.0", "-1", "nan", "inf", "1e3", "", "1.", ".5"):
            with self.subTest(cpus=bad), self.assertRaises(ValueError):
                router.PodmanDriver(podman_config(podman_cpus=bad), runner=FakePodman())
        for ok in ("0.5", "1", "2", "0.001", "10.25", "1000"):
            with self.subTest(cpus=ok):
                drv = router.PodmanDriver(podman_config(podman_cpus=ok), runner=FakePodman())
                self.assertIn(f"--cpus {ok}", " ".join(drv.run_args(0)))
        c = router.RouterConfig.from_env({"ROUTER_PODMAN_CPUS": "0"})
        with self.assertRaises(ValueError):
            router.PodmanDriver(podman_config(podman_cpus=c.podman_cpus), runner=FakePodman())

    def test_podman_memory_and_tmpfs_must_be_non_zero(self):
        """P3-4 (Pass 3): Podman reads a zero memory / tmpfs size as "no limit"."""
        zeros = ("0", "00", "0b", "0k", "0m", "0g", "0M", "0G", "000g", "01g")
        for fld in ("podman_memory", "podman_tmpfs_size"):
            for bad in zeros + ("", "-1", "1t", "1.5g"):
                with self.subTest(field=fld, value=bad), self.assertRaises(ValueError):
                    router.PodmanDriver(podman_config(**{fld: bad}), runner=FakePodman())
        for fld, env in (("podman_memory", "ROUTER_PODMAN_MEMORY"), ("podman_tmpfs_size", "ROUTER_PODMAN_TMPFS_SIZE")):
            c = router.RouterConfig.from_env({env: "0m"})
            with self.subTest(env=env), self.assertRaises(ValueError):
                router.PodmanDriver(podman_config(**{fld: getattr(c, fld)}), runner=FakePodman())
        drv = router.PodmanDriver(podman_config(podman_memory="1", podman_tmpfs_size="64m"), runner=FakePodman())
        joined = " ".join(drv.run_args(0))
        self.assertIn("--memory 1 ", joined)
        self.assertIn("size=64m", joined)


class TestPodmanExtraArgs(unittest.TestCase):
    """P3-1: ROUTER_PODMAN_EXTRA_ARGS is a strict allowlist of resource-limit flags."""

    def test_allowlisted_flags_pass(self):
        args = ("--pids-limit", "256", "--memory=1g", "--memory-swap", "1g", "--cpus=1.5", "--oom-score-adj", "500",
                "--memory-reservation", "512m", "--cpu-shares", "512")
        drv = router.PodmanDriver(podman_config(podman_extra_args=args), runner=FakePodman())
        run = drv.run_args(0)
        self.assertEqual(run[-1], "localhost/tenant-graph-poc:0.1.0")
        joined = " ".join(run)
        for part in ("--pids-limit 256", "--memory 1g", "--memory-swap 1g", "--cpus 1.5", "--oom-score-adj 500",
                     "--memory-reservation 512m", "--cpu-shares 512", "--cap-drop ALL", "no-new-privileges",
                     "--read-only"):
            self.assertIn(part, joined)

    def test_dangerous_or_unknown_flags_rejected(self):
        bad = [
            ("--privileged",), ("--cap-add=SYS_ADMIN",), ("--cap-add", "ALL"), ("--security-opt", "seccomp=unconfined"),
            ("--security-opt=label=disable",), ("-v", "/:/host"), ("--volume=/:/host",), ("--mount", "type=bind,src=/,dst=/h"),
            ("--network", "host"), ("--net=host",), ("--user", "0"), ("-u", "0"), ("--device", "/dev/kvm"),
            ("--pid=host",), ("--ipc=host",), ("--userns=host",), ("-e", "ALLOW_TENANT_REUSE=1"), ("-p", "0.0.0.0:80:8080"),
            ("--read-only=false",), ("--tmpfs", "/x"), ("--entrypoint", "sh"), ("other/image:1",), ("--name", "x"),
            ("--label", f"{router.LABEL_POOL}=x"), ("--pids-limit", "-1"), ("--pids-limit=0",), ("--memory-swap", "-1"),
            ("--oom-score-adj", "-1000"), ("--oom-score-adj", "1001"), ("--cpus", "2;rm -rf /"), ("--memory",),
            ("--memory", "--privileged"), ("--memory", "1g\n"), ("--cpus\n", "1"),
        ]
        for args in bad:
            with self.subTest(args=args), self.assertRaises(ValueError):
                router.PodmanDriver(podman_config(podman_extra_args=args), runner=FakePodman())

    def test_extra_args_cpus_zero_rejected(self):
        for args in (("--cpus", "0"), ("--cpus=0",), ("--cpus", "0.0"), ("--cpus=0.0",), ("--cpus", "00.000"),
                     ("--cpus", "nan"), ("--cpus", "inf")):
            with self.subTest(args=args), self.assertRaises(ValueError):
                router.validate_extra_args(args)
        self.assertEqual(router.validate_extra_args(("--cpus=0.5",)), ["--cpus", "0.5"])
        c = router.RouterConfig.from_env({"ROUTER_PODMAN_EXTRA_ARGS": "--cpus 0.0"})
        with self.assertRaises(ValueError):
            router.PodmanDriver(podman_config(podman_extra_args=c.podman_extra_args), runner=FakePodman())

    def test_extra_args_zero_limits_rejected(self):
        """P3-4 (Pass 3): a zero memory / memory-reservation / memory-swap / cpu-shares disables the limit."""
        for flag in ("--memory", "--memory-reservation", "--memory-swap"):
            for value in ("0", "00", "0b", "0k", "0m", "0g", "0G", "000m", "01g"):
                for args in ((flag, value), (f"{flag}={value}",)):
                    with self.subTest(args=args), self.assertRaises(ValueError):
                        router.validate_extra_args(args)
            self.assertEqual(router.validate_extra_args((f"{flag}=1g",)), [flag, "1g"])
        for value in ("0", "00", "000", "01"):
            with self.subTest(cpu_shares=value), self.assertRaises(ValueError):
                router.validate_extra_args(("--cpu-shares", value))
        self.assertEqual(router.validate_extra_args(("--cpu-shares", "2")), ["--cpu-shares", "2"])
        c = router.RouterConfig.from_env({"ROUTER_PODMAN_EXTRA_ARGS": "--memory-swap 0m"})
        with self.assertRaises(ValueError):
            router.PodmanDriver(podman_config(podman_extra_args=c.podman_extra_args), runner=FakePodman())

    def test_env_parsing_goes_through_allowlist(self):
        c = router.RouterConfig.from_env({"ROUTER_PODMAN_EXTRA_ARGS": "--privileged"})
        with self.assertRaises(ValueError):
            router.PodmanDriver(podman_config(podman_extra_args=c.podman_extra_args), runner=FakePodman())


class TestRouterCore(RouterTestCase):
    """Router object without HTTP front-end."""

    def make(self, n=1, **kw):
        bs = self.backends(n)
        r = router.build_router(make_config(bs, **kw))
        r.start(reaper=False)
        self.addCleanup(r.stop)
        return r, bs

    def test_generation_blocks_stale_mutation(self):
        r, _ = self.make()
        slot = r._slots[0]
        stale = slot.generation
        r.claim("tenant-a", "v1")
        self.assertGreater(slot.generation, stale)
        self.assertFalse(r._quarantine(slot, stale, "stale probe"))
        self.assertIsNone(r._cas(slot, stale, router.SlotState.FREE))
        self.assertEqual(r.slot_states(), ["bound"])

    def test_stale_probe_result_is_ignored(self):
        r, (b,) = self.make(unhealthy_threshold=1)
        slot = r._slots[0]
        gen = slot.generation
        r.claim("tenant-a", "v1")
        with r._cond:
            self.assertNotEqual(slot.generation, gen)
        b.health_fail = True
        self.assertFalse(r._quarantine(slot, gen, "late probe"))
        self.assertEqual(r.slot_states(), ["bound"])

    def test_reaper_thread_stops(self):
        bs = self.backends(1)
        r = router.build_router(make_config(bs, reaper_interval_s=0.05))
        r.start()
        self.assertTrue(r.reaper_alive)
        r.stop()
        self.assertFalse(r.reaper_alive)
        r.stop()  # idempotent

    def test_lease_tokens_are_high_entropy_and_hashed(self):
        r, _ = self.make(2)
        a = r.claim("tenant-a", "v1")["lease_token"]
        b = r.claim("tenant-b", "v1")["lease_token"]
        self.assertNotEqual(a, b)
        self.assertGreaterEqual(len(a), 43)
        for s in r._slots:
            self.assertEqual(len(s.lease_hash), 32)
            self.assertNotIn(s.lease_hash, (a.encode(), b.encode()))


# ------------------------------------------------------------ HTTP integration
class TestStatusAndAdmin(RouterTestCase):
    def test_health_counts_without_leaks(self):
        bs = self.backends(2)
        h = self.harness(bs)
        st, body, _ = h.call("GET", "/v1/health")
        self.assertEqual(st, 200)
        self.assertEqual(body["status"], "ok")
        self.assertEqual(body["slots"]["free"], 2)
        _, claim, _ = h.claim("tenant-secret-xyz")
        for path in ("/v1/health", "/v1/status"):
            st, body, _ = h.call("GET", path)
            self.assertEqual(st, 200)
            self.assertEqual((body["slots"]["bound"], body["slots"]["free"]), (1, 1))
            self.assertNoLeak(body, "tenant-secret-xyz", bs[0].port, bs[1].port, "127.0.0.1", claim["lease_token"],
                              CLAIM)

    def test_pool_requires_admin_token(self):
        bs = self.backends(1)
        h = self.harness(bs)
        self.assertEqual(h.call("GET", "/v1/pool")[0], 403)
        self.assertEqual(h.call("GET", "/v1/pool", token="anything")[0], 403)
        self.assertEqual(h.call("GET", "/v1/pool", token=CLAIM)[0], 403)

    def test_pool_with_admin_token(self):
        bs = self.backends(1)
        h = self.harness(bs, admin_token=ADMIN)
        self.assertEqual(h.call("GET", "/v1/pool")[0], 403)
        self.assertEqual(h.call("GET", "/v1/pool", token="wrong")[0], 403)
        self.assertEqual(h.call("GET", "/v1/pool", headers={"Authorization": f"Basic {ADMIN}"})[0], 403)
        _, claim, _ = h.claim("tenant-a")
        st, body, _ = h.call("GET", "/v1/pool", token=ADMIN)
        self.assertEqual(st, 200)
        self.assertEqual(body["pool"][0]["state"], "bound")
        self.assertEqual(body["pool"][0]["tenant_id"], "tenant-a")
        self.assertEqual(body["pool"][0]["request_failures"], 0)
        self.assertNoLeak(body, bs[0].port, claim["lease_token"])

    def test_pool_view_counts_match_rows_under_concurrent_changes(self):
        """P3-5 (Pass 3): top-level counts/status and the per-slot rows come from one lock
        acquisition, so they agree even while slot states change concurrently."""
        bs = self.backends(3)
        r = router.build_router(make_config(bs))
        r.start(reaper=False)
        self.addCleanup(r.stop)
        stop = threading.Event()

        def flipper():  # toggles states under the router lock, as real transitions do
            i = 0
            while not stop.is_set():
                with r._cond:
                    s = r._slots[i % 3]
                    s.state = router.SlotState.QUARANTINED if s.state is router.SlotState.FREE else router.SlotState.FREE
                i += 1

        t = threading.Thread(target=flipper, daemon=True)
        t.start()
        self.addCleanup(t.join, 5)
        self.addCleanup(stop.set)
        for _ in range(3000):
            view = r.pool_view()
            rows = [p["state"] for p in view["pool"]]
            self.assertEqual(view["slots"], {st.value: rows.count(st.value) for st in router.SlotState})
            self.assertEqual(view["free"], rows.count("free"))
            expected = ("ok" if "free" in rows else
                        "busy" if rows and rows.count("retired") < len(rows) else "down")
            self.assertEqual(view["status"], expected)
            self.assertEqual(view["pool_size"], len(rows))


class TestClaimAuth(RouterTestCase):
    """P1-1: claims fail closed without auth; claim tokens are tenant-scoped."""

    def test_router_refuses_to_start_without_claim_auth(self):
        (b,) = self.backends(1)
        with self.assertRaises(ValueError) as cm:
            router.build_router(make_config([b], claim_tokens=None))
        self.assertIn("ROUTER_CLAIM_TOKENS", str(cm.exception))
        with self.assertRaises(ValueError):
            router.build_router(router.RouterConfig.from_env({"ROUTER_BACKENDS": b.url}))
        # explicit dev opt-in works only on a loopback listener
        router.build_router(make_config([b], claim_tokens=None, allow_unauthenticated_claim=True))
        with self.assertRaises(ValueError):
            router.build_router(make_config([b], claim_tokens=None, allow_unauthenticated_claim=True,
                                            listen_host="0.0.0.0"))
        env = {"ROUTER_BACKENDS": b.url, "ROUTER_ALLOW_UNAUTHENTICATED_CLAIM": "1"}
        router.build_router(router.RouterConfig.from_env(env))

    def test_claim_token_config_validation_never_leaks_tokens(self):
        secret = "tok-secret-1-" + "e" * 32  # long enough: only the tenant list can be wrong
        for tokens in ([["tok"]], "tok", {secret: "tenant-a"}, {secret: []},
                       {secret: ["../etc"]}, {secret: ["tenant-a\n"]}):
            with self.subTest(tokens=tokens), self.assertRaises(ValueError) as cm:
                router.claim_scopes(router.RouterConfig(claim_tokens=tokens))
            self.assertNotIn("tok-secret-1", str(cm.exception))
        scopes = router.claim_scopes(router.RouterConfig(claim_tokens={TOK_A: ["t1", "t2"]}, claim_token=CTL))
        self.assertEqual(sorted(sorted(s) for _, s in scopes), [["*"], ["t1", "t2"]])
        self.assertTrue(all(len(d) == 32 for d, _ in scopes))  # only digests are kept

    def test_tenant_scoped_claim_tokens(self):
        b0, b1, b2 = self.backends(3)
        h = self.harness([b0, b1, b2], claim_tokens={TOK_A: ["tenant-a"], TOK_BC: ["tenant-b", "tenant-c"],
                                                     TOK_ALL: ["*"]})
        # missing / wrong / malformed token -> 401 before the body is read; nothing is allocated
        for token, headers in ((None, None), ("wrong", None), (None, {"Authorization": f"Basic {TOK_A}"}),
                               (TOK_A + "x", None), (TOK_A[:-1], None), ("tok", None)):
            with self.subTest(token=token, headers=headers):
                st, body, hdrs = h.claim("tenant-a", token=token, headers=headers)
                self.assertEqual(st, 401)
                self.assertEqual(hdrs.get("www-authenticate"), "Bearer")
                self.assertNoLeak(body, TOK_A, TOK_BC, TOK_ALL)
        st, body, _ = h.claim("tenant-b", token=TOK_A)  # valid token, other tenant
        self.assertEqual(st, 403)
        self.assertNoLeak(body, TOK_A)
        self.assertEqual(h.claim("tenant-a", token=TOK_BC)[0], 403)
        self.assertEqual(sorted(h.states()), ["free"] * 3)
        self.assertFalse(any("/v1/claim" in b.paths() for b in (b0, b1, b2)))
        st, body, _ = h.claim("tenant-a", token=TOK_A)
        self.assertEqual(st, 200, body)
        self.assertEqual(h.claim("tenant-c", token=TOK_BC)[0], 200)
        self.assertEqual(h.claim("tenant-z", token=TOK_ALL)[0], 200)
        # a claim token is not a lease token
        self.assertEqual(h.query("tenant-a", TOK_A)[0], 401)
        self.assertEqual(h.query("tenant-a", TOK_ALL)[0], 401)

    def test_single_control_plane_claim_token(self):
        bs = self.backends(1)
        h = self.harness(bs, claim_tokens=None, claim_token=CTL)
        st, _, hdrs = h.claim("tenant-a", token=None)
        self.assertEqual(st, 401)
        self.assertEqual(hdrs.get("www-authenticate"), "Bearer")
        self.assertEqual(h.claim("tenant-a", token="wrong")[0], 401)
        st, body, _ = h.claim("tenant-a", token=CTL)
        self.assertEqual(st, 200)
        lease = body["lease_token"]
        self.assertEqual(h.claim("tenant-a", token=CTL)[0], 409)
        st, body, _ = h.claim("tenant-a", token=CTL, headers={"X-Lease-Token": lease})
        self.assertEqual((st, body["already_claimed"]), (200, True))
        self.assertEqual(h.query("tenant-a", CTL)[0], 401)

    def test_unauthenticated_dev_mode_on_loopback(self):
        bs = self.backends(1)
        h = self.harness(bs, claim_tokens=None, allow_unauthenticated_claim=True)
        st, body, _ = h.claim("tenant-a", token=None)
        self.assertEqual(st, 200, body)
        lease = body["lease_token"]
        self.assertEqual(h.claim("tenant-a", token=None)[0], 409)
        st, body, _ = h.claim("tenant-a", token=lease)  # Bearer = lease in this mode only
        self.assertEqual((st, body["already_claimed"]), (200, True))


class TestClaim(RouterTestCase):
    def test_claim_happy_path(self):
        (b,) = self.backends(1)
        h = self.harness([b])
        st, body, hdrs = h.claim("tenant-a", headers={"Cookie": "x=1", "X-Forwarded-For": "1.2.3.4"})
        self.assertEqual(st, 200, body)
        self.assertEqual((body["status"], body["tenant_id"], body["snapshot_version"]), ("claimed", "tenant-a", "v1"))
        self.assertGreaterEqual(len(body["lease_token"]), 43)
        self.assertIn("claim_latency_ms", body)
        self.assertIn("router_latency_ms", body)
        self.assertNotIn("snapshot_dir", body)
        self.assertNotIn("pid", body)
        self.assertEqual(hdrs.get("cache-control"), "no-store")
        self.assertEqual(h.states(), ["bound"])
        claim_req = [r for r in b.requests if r[1] == "/v1/claim"][0]
        for hdr in ("authorization", "cookie", "x-forwarded-for"):
            self.assertNotIn(hdr, claim_req[2])
        self.assertEqual(claim_req[2]["content-type"], "application/json")
        # pre-claim idle check, claim, post-claim verification
        self.assertEqual(b.paths()[-3:], ["/v1/health", "/v1/claim", "/v1/health"])

    def test_claim_validation_happens_before_allocation(self):
        (b,) = self.backends(1)
        h = self.harness([b])
        cases = [
            ({"tenant_id": "../etc", "snapshot_version": "v1"}, 400),
            ({"tenant_id": "a/b", "snapshot_version": "v1"}, 400),
            ({"tenant_id": "tenant-a\n", "snapshot_version": "v1"}, 400),
            ({"tenant_id": "tenant-a", "snapshot_version": "v1\n"}, 400),
            ({"tenant_id": "tenant-a", "snapshot_version": "../../etc"}, 400),
            ({"tenant_id": "tenant-a", "snapshot_dir": "/etc"}, 400),
            ({"tenant_id": "tenant-a", "snapshot_version": "v1", "snapshot_dir": "tenant-a/v1"}, 400),
            ({"tenant_id": "tenant-a", "unexpected": 1}, 422),
            ({"snapshot_version": "v1"}, 422),
            ({"tenant_id": 123}, 422),
            ([1, 2], 400),
        ]
        for payload, status in cases:
            with self.subTest(payload=payload):
                st, body, _ = h.call("POST", "/v1/claim", payload, token=CLAIM)
                self.assertEqual(st, status, body)
                self.assertIn("error", body)
        self.assertEqual(h.call("POST", "/v1/claim", raw=b"{not json", token=CLAIM)[0], 400)
        self.assertEqual(h.call("POST", "/v1/claim", raw=b"", token=CLAIM)[0], 400)
        st, _, _ = h.call("POST", "/v1/claim", raw=b"{}", token=CLAIM, headers={"Content-Length": str((1 << 20) + 1)})
        self.assertEqual(st, 413)
        # without a claim token, even an invalid body is a uniform 401
        self.assertEqual(h.call("POST", "/v1/claim", {"tenant_id": "../etc"})[0], 401)
        self.assertNotIn("/v1/claim", b.paths())
        self.assertEqual(h.states(), ["free"])

    def test_reclaim_requires_lease(self):
        bs = self.backends(2)
        h = self.harness(bs)
        _, a, _ = h.claim("tenant-a")
        _, b, _ = h.claim("tenant-b")
        st, body, _ = h.claim("tenant-a")
        self.assertEqual(st, 409)
        self.assertNotIn("lease_token", body)
        self.assertEqual(h.claim("tenant-a", headers={"X-Lease-Token": b["lease_token"]})[0], 409)
        self.assertEqual(h.claim("tenant-a", headers={"X-Lease-Token": "x" * 43})[0], 409)
        st, body, _ = h.claim("tenant-a", headers={"X-Lease-Token": a["lease_token"]})
        self.assertEqual(st, 200)
        self.assertTrue(body["already_claimed"])
        self.assertEqual(body["snapshot_version"], "v1")
        self.assertNotIn("lease_token", body)
        # with claim auth on, the Bearer header is the claim token, never a lease
        self.assertEqual(h.claim("tenant-a", token=a["lease_token"])[0], 401)
        self.assertEqual(h.claim("tenant-a", "v2", headers={"X-Lease-Token": a["lease_token"]})[0], 409)
        self.assertEqual(sum(len(x.claims) for x in bs), 2)

    def test_exhaustion_returns_503_retry_after(self):
        bs = self.backends(2)
        h = self.harness(bs)
        self.assertEqual(h.claim("t1")[0], 200)
        self.assertEqual(h.claim("t2")[0], 200)
        st, body, hdrs = h.claim("t3")
        self.assertEqual(st, 503)
        self.assertEqual(hdrs.get("retry-after"), "1")
        self.assertEqual(h.call("GET", "/v1/health")[1]["status"], "busy")

    def test_concurrent_distinct_claims(self):
        bs = self.backends(3)
        for b in bs:
            b.claim_delay = 0.05
        h = self.harness(bs)
        results = {}

        def worker(i):
            results[i] = h.claim(f"tenant-{i}")

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        statuses = sorted(r[0] for r in results.values())
        self.assertEqual(statuses, [200] * 3 + [503] * 5)
        tokens = {r[1]["lease_token"] for r in results.values() if r[0] == 200}
        self.assertEqual(len(tokens), 3)
        self.assertEqual(sorted(len(b.claims) for b in bs), [1, 1, 1])
        self.assertEqual(h.states(), ["bound"] * 3)

    def test_concurrent_same_tenant_claims(self):
        bs = self.backends(3)
        for b in bs:
            b.claim_delay = 0.05
        h = self.harness(bs)
        results = []
        lock = threading.Lock()

        def worker():
            r = h.claim("tenant-a")
            with lock:
                results.append(r[0])

        threads = [threading.Thread(target=worker) for _ in range(6)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.assertEqual(sorted(results), [200] + [409] * 5)
        self.assertEqual(sum(len(b.claims) for b in bs), 1)

    def test_backend_404_returns_slot_to_free_and_redacts(self):
        (b,) = self.backends(1)
        h = self.harness([b])
        st, body, _ = h.claim("tenant-a", "v9")
        self.assertEqual(st, 404)
        self.assertNotIn("/snapshots", body["error"])
        self.assertIn("tenant-a/v9", body["error"])
        self.assertEqual(h.states(), ["free"])
        self.assertEqual(h.claim("tenant-a")[0], 200)

    def test_backend_500_quarantines_then_recovers_clean_slot(self):
        (b,) = self.backends(1)
        b.claim_status = 500
        h = self.harness([b])
        st, body, _ = h.claim("tenant-a")
        self.assertEqual(st, 502)
        self.assertNoLeak(body, "/snapshots", "10.1.2.3", b.port, "Traceback")
        b.claim_status = None
        h.wait_states(["free"])  # never bound -> verified clean -> back in the pool
        self.assertEqual(h.claim("tenant-a")[0], 200)

    def test_preclaim_sticky_backend_is_skipped(self):
        b0, b1 = self.backends(2)
        h = self.harness([b0, b1])
        b0.bound_tenant = "intruder"
        st, body, _ = h.claim("tenant-a")
        self.assertEqual(st, 200, body)
        self.assertEqual(b1.claims, ["tenant-a"])
        self.assertNotIn("/v1/claim", b0.paths())
        h.wait_states(["retired", "bound"])

    def test_backend_409_quarantines_and_retries_next_slot(self):
        b0, b1 = self.backends(2)
        b0.claim_status = 409
        h = self.harness([b0, b1])
        st, body, _ = h.claim("tenant-a")
        self.assertEqual(st, 200, body)
        self.assertEqual(b1.claims, ["tenant-a"])
        h.wait_states(["free", "bound"])

    def test_claim_retry_skips_slot_already_tried_in_this_claim(self):
        """P2-2 (Pass 3): slot 0 refuses with 409 but recovers to FREE immediately (it is still idle and
        unbound). The retry must go to untried free slot 1 instead of picking slot 0 again -> 503."""
        b0, b1 = self.backends(2)
        b0.claim_status = 409
        r = router.build_router(make_config([b0, b1]))
        r.start(reaper=False)
        self.addCleanup(r.stop)
        orig = r._quarantine

        def quarantine(slot, gen, reason, immediate=True):
            done = orig(slot, gen, reason, immediate)
            if done and slot.index == 0 and "409" in reason:  # wait until recovery made slot 0 FREE again
                self.assertTrue(wait_for(lambda: r.slot_states()[0] == "free"))
            return done

        r._quarantine = quarantine
        out = r.claim("tenant-a", "v1")
        self.assertEqual((out["status"], out["tenant_id"]), ("claimed", "tenant-a"))
        self.assertEqual(b1.claims, ["tenant-a"])
        self.assertEqual(b0.paths("POST").count("/v1/claim"), 1)  # slot 0 tried exactly once
        self.assertEqual(r.slot_states(), ["free", "bound"])
        # with every slot failing, each is tried once and the claim ends in a 503
        r2 = router.build_router(make_config([b0]))
        r2.start(reaper=False)
        self.addCleanup(r2.stop)
        before = b0.paths("POST").count("/v1/claim")
        with self.assertRaises(router.RouterError) as cm:
            r2.claim("tenant-b", "v1")
        self.assertEqual(cm.exception.status, 503)
        self.assertEqual(b0.paths("POST").count("/v1/claim") - before, 1)

    def test_unhealthy_backend_at_start_is_not_free(self):
        b0, b1 = self.backends(2)
        b0.bound_tenant = "old-tenant"
        h = self.harness([b0, b1])
        h.wait_states(["retired", "free"])
        self.assertEqual(h.claim("tenant-a")[0], 200)
        self.assertEqual(b1.claims, ["tenant-a"])


_OK_CLAIM = b'{"status": "claimed", "tenant_id": "tenant-a", "snapshot_version": "v1", '
_OK_RELOAD = b'{"status": "claimed", "tenant_id": "tenant-a", "snapshot_version": "v2", '


class TestClaimVerification(RouterTestCase):
    """P2-1 (claim) + P3-5: a 200 claim is accepted only if the body and a follow-up /v1/health both
    show the requested tenant at the requested snapshot_version; anything else -> 502 + quarantine."""

    def assertClaimRejected(self, b, h, tenant="tenant-a", version="v1", final=("retired",)):
        st, body, _ = h.claim(tenant, version)
        self.assertEqual(st, 502, body)
        self.assertNotIn("lease_token", body)
        self.assertEqual(body["error"], "backend claim verification failed")
        h.wait_states(list(final))
        return body

    def test_requested_version_is_claimed_and_queried(self):
        (b,) = self.backends(1)
        h = self.harness([b])
        st, body, _ = h.claim("tenant-a", "v2")
        self.assertEqual((st, body["snapshot_version"]), (200, "v2"))
        st, q, _ = h.query("tenant-a", body["lease_token"])
        self.assertEqual((st, q["snapshot_version"], q["tenant"]), (200, "v2", "tenant-a"))
        self.assertEqual(h.slot_of("tenant-a").snapshot_version, "v2")

    def test_malformed_claim_successes_quarantine(self):
        cases = {
            "wrong tenant": {"claim_report_tenant": "tenant-evil"},
            "wrong version": {"claim_patch": {"snapshot_version": "v2"}},
            "missing version": {"claim_patch": {"snapshot_version": None}},
            "status idle": {"claim_patch": {"status": "idle"}},
            "missing status": {"claim_patch": {"status": None}},
            "already_claimed": {"claim_patch": {"already_claimed": True}},
            "not json": {"claim_raw": b"<html>ok</html>"},
            "json list": {"claim_raw": b"[1, 2]"},
            "empty": {"claim_raw": b""},
            # P2-1 (Pass 2): Python's json.loads would accept these; JSONResponse(allow_nan=False) would
            # then fail AFTER the slot was bound and the lease minted.
            "NaN": {"claim_raw": _OK_CLAIM + b'"counts": {"nodes": NaN}}'},
            "Infinity": {"claim_raw": _OK_CLAIM + b'"claim_latency_ms": Infinity}'},
            "-Infinity": {"claim_raw": _OK_CLAIM + b'"claim_latency_ms": -Infinity}'},
            "1e999": {"claim_raw": _OK_CLAIM + b'"claim_latency_ms": 1e999}'},
            "deep nesting": {"claim_raw": _OK_CLAIM + b'"x": ' + b"[" * 100_000 + b"]" * 100_000 + b"}"},
            # P2-1 (Pass 3): parses fine, but JSONResponse (ensure_ascii=False, UTF-8) cannot encode it
            "unpaired surrogate": {"claim_raw": _OK_CLAIM + b'"x": "\\ud800"}'},
            "unpaired low surrogate key": {"claim_raw": _OK_CLAIM + b'"\\udc00": 1}'},
        }
        for case, faults in cases.items():
            with self.subTest(case=case):
                (b,) = self.backends(1)
                for k, v in faults.items():
                    setattr(b, k, v)
                h = self.harness([b])
                self.assertClaimRejected(b, h)  # bound to tenant-a, static driver -> never reused
                self.assertEqual(h.claim("tenant-b")[0], 503)
                h.close()

    def test_non_serializable_claim_is_rejected_before_commit(self):
        """Even if a parsed claim body is not strict-JSON serializable (here: a NaN slipped past the
        parser), the router fails closed with 502 BEFORE binding the slot or minting a lease."""
        (b,) = self.backends(1)
        r = router.build_router(make_config([b]))
        r.start(reaper=False)
        self.addCleanup(r.stop)

        class NaNResponse(router.BackendResponse):
            def json(self):
                d = super().json()
                if isinstance(d, dict):
                    d["claim_latency_ms"] = float("nan")
                return d

        orig = r.client.request

        def request(backend, method, path, *a, **k):
            resp = orig(backend, method, path, *a, **k)
            return NaNResponse(resp.status, resp.body) if path == "/v1/claim" else resp

        r.client.request = request
        with self.assertRaises(router.RouterError) as cm:
            r.claim("tenant-a", "v1")
        self.assertEqual(cm.exception.status, 502)
        slot = r._slots[0]
        self.assertIsNone(slot.lease_hash)
        self.assertNotIn("tenant-a", r._tenants)
        self.assertTrue(wait_for(lambda: r.slot_states() == ["retired"]))

    def test_unpaired_surrogate_claim_is_rejected_before_commit(self):
        """P2-1 (Pass 3): a lone surrogate in a claim success -> 502 + quarantine, no lease minted, no
        tenant mapping, no bound version (instead of a 500 from JSONResponse after the commit)."""
        (b,) = self.backends(1)
        b.claim_raw = _OK_CLAIM + b'"counts": {"label": "\\ud800"}}'
        h = self.harness([b])
        slot = h.router._slots[0]
        st, body, _ = h.claim("tenant-a")
        self.assertEqual(st, 502, body)
        self.assertEqual(body, {"error": "backend claim verification failed"})
        with h.router._cond:
            self.assertIsNone(slot.lease_hash)
            self.assertIsNone(slot.snapshot_version)
            self.assertNotIn("tenant-a", h.router._tenants)
        h.wait_states(["retired"])

    def test_post_claim_health_mismatch_quarantines(self):
        cases = {
            "health version": {"snapshot_version": "v3"},
            "health tenant": {"tenant_id": "tenant-evil"},
            "health bound_tenant": {"bound_tenant": "tenant-evil"},
            "health status": {"status": "claiming"},
        }
        for case, patch in cases.items():
            with self.subTest(case=case):
                (b,) = self.backends(1)
                b.claimed_health_patch = patch
                h = self.harness([b])
                self.assertClaimRejected(b, h)
                h.close()

    def test_post_claim_health_failure_quarantines(self):
        (b,) = self.backends(1)
        h = self.harness([b])
        orig = h.router._health
        calls = []

        def health(backend):
            calls.append(1)
            return orig(backend) if len(calls) == 1 else None  # pre-claim ok, post-claim fails

        h.router._health = health
        st, body, _ = h.claim("tenant-a")
        self.assertEqual(st, 502)
        self.assertNotIn("lease_token", body)

    def test_post_claim_verification_also_in_reuse_mode(self):
        (b,) = self.backends(1, allow_reuse=True)
        b.claimed_health_patch = {"snapshot_version": "v9"}
        h = self.harness([b], allow_reuse=True)
        st, body, _ = h.claim("tenant-a")
        self.assertEqual(st, 502)
        self.assertNotIn("lease_token", body)
        self.assertTrue(wait_for(lambda: "/v1/release" in b.paths("POST")))  # repaired in place, verified
        b.claimed_health_patch = {}
        h.wait_states(["free"])
        st, body, _ = h.claim("tenant-b")
        self.assertEqual((st, body["tenant_id"], body["snapshot_version"]), (200, "tenant-b", "v1"))
        # reuse mode: wrong version in the claim body is rejected too
        (b2,) = self.backends(1, allow_reuse=True)
        b2.claim_patch = {"snapshot_version": "v2"}
        h2 = self.harness([b2], allow_reuse=True)
        self.assertEqual(h2.claim("tenant-a")[0], 502)


class TestTenantEndpoints(RouterTestCase):
    def setUp(self):
        self.b0, self.b1 = self.backends(2)
        self.h = self.harness([self.b0, self.b1])
        self.a = self.h.claim("tenant-a")[1]["lease_token"]
        self.b = self.h.claim("tenant-b")[1]["lease_token"]

    def test_auth_failures_are_uniform(self):
        h = self.h
        bodies = []
        for tenant, token in (("tenant-a", None), ("tenant-a", "wrong"), ("tenant-a", self.b),
                              ("nobody", self.a), ("nobody", None), ("..", self.a), ("tenant-a%0A", self.a),
                              ("tenant-a%0D", self.a), ("tenant-a", CLAIM)):
            with self.subTest(tenant=tenant, token=token and token[:4]):
                st, body, hdrs = h.query(tenant, token)
                self.assertEqual(st, 401)
                self.assertEqual(hdrs.get("www-authenticate"), "Bearer")
                bodies.append(body)
        self.assertEqual(len({json.dumps(b) for b in bodies}), 1)
        self.assertEqual(h.query("tenant-a", None, headers={"Authorization": f"Basic {self.a}"})[0], 401)
        for path in ("/v1/tenants/tenant-a/reload", "/v1/tenants/tenant-a/release"):
            self.assertEqual(h.call("POST", path, {}, token=self.b)[0], 401)
        self.assertEqual(h.call("GET", "/v1/tenants/tenant-a/history/1", token=self.b)[0], 401)
        self.assertEqual(h.states(), ["bound", "bound"])

    def test_queries_reach_only_the_tenants_backend(self):
        h = self.h
        st, body, _ = h.query("tenant-a", self.a, "cypher", "MATCH (n) RETURN n",
                              headers={"Cookie": "c=1", "Connection": "keep-alive, X-Secret", "X-Secret": "1"})
        self.assertEqual(st, 200, body)
        self.assertEqual((body["engine"], body["tenant"]), ("ladybug", "tenant-a"))
        st, body, _ = h.query("tenant-b", self.b, "sql", "SELECT 2")
        self.assertEqual((st, body["tenant"], body["engine"]), (200, "tenant-b", "duckdb"))
        a_backend = self.backend_of((self.b0, self.b1), "tenant-a")
        req = [r for r in a_backend.requests if r[1] == "/v1/cypher"][0]
        for hdr in ("authorization", "cookie", "x-secret"):
            self.assertNotIn(hdr, req[2])
        self.assertEqual(req[2]["host"], f"127.0.0.1:{a_backend.port}")

    def test_query_body_validation(self):
        h = self.h
        st, body, _ = h.call("POST", "/v1/tenants/tenant-a/sql", {"query": "SELECT 1", "params": {"x": 1},
                                                                 "max_rows": 5}, token=self.a)
        self.assertEqual((st, body["params"]), (200, {"x": 1}))
        self.assertEqual(h.call("POST", "/v1/tenants/tenant-a/sql", {"query": ""}, token=self.a)[0], 422)
        self.assertEqual(h.call("POST", "/v1/tenants/tenant-a/sql", {"q": "x"}, token=self.a)[0], 422)
        self.assertEqual(h.call("POST", "/v1/tenants/tenant-a/sql", {"query": "x", "max_rows": 0}, token=self.a)[0], 422)
        self.assertEqual(h.call("POST", "/v1/tenants/tenant-a/sql", raw=b"[", token=self.a)[0], 400)
        self.assertEqual(h.call("POST", "/v1/tenants/tenant-a/sql", raw=b"[1]", token=self.a)[0], 400)

    def test_backend_4xx_is_redacted(self):
        st, body, _ = self.h.query("tenant-a", self.a, q="FAIL")
        self.assertEqual(st, 400)
        self.assertIn("sql error", body["error"])
        self.assertNotIn("/snapshots", body["error"])
        st, body, _ = self.h.query("tenant-a", self.a, q="FAILHOST")  # P3-2 through the HTTP path
        self.assertEqual(st, 400)
        self.assertNoLeak(body, "pool-1.internal", "db:5432", "8080")
        self.assertIn("<host>", body["error"])

    def test_history(self):
        h = self.h
        st, body, _ = h.call("GET", "/v1/tenants/tenant-a/history/42?days=7&limit=5", token=self.a)
        self.assertEqual((st, body["entity_id"], body["days"], body["limit"], body["tenant"]),
                         (200, 42, 7, 5, "tenant-a"))
        backend = self.backend_of((self.b0, self.b1), "tenant-a")
        self.assertIn("/v1/history/42?days=7&limit=5", backend.paths("GET"))
        st, body, _ = h.call("GET", "/v1/tenants/tenant-a/history/-3", token=self.a)
        self.assertEqual((st, body["days"], body["limit"], body["entity_id"]), (200, 30, 1000, -3))
        for q in ("42?days=0", "42?days=4000", "42?limit=0", "42?limit=100001", "abc", "42?days=x", f"{2**64}",
                  f"{2**63}", "42?days=", "4%0A2", "42?days=7%0A"):
            with self.subTest(q=q):
                self.assertEqual(h.call("GET", f"/v1/tenants/tenant-a/history/{q}", token=self.a)[0], 422)

    def test_reload(self):
        h = self.h
        st, body, _ = h.call("POST", "/v1/tenants/tenant-a/reload", {"snapshot_version": "v2"}, token=self.a)
        self.assertEqual((st, body["snapshot_version"], body["tenant_id"]), (200, "v2", "tenant-a"))
        self.assertNotIn("pid", body)
        self.assertEqual(h.query("tenant-a", self.a)[1]["snapshot_version"], "v2")
        self.assertEqual(h.slot_of("tenant-a").snapshot_version, "v2")
        st, body, _ = h.call("POST", "/v1/tenants/tenant-a/reload", {"snapshot_dir": "/snapshots/tenant-b/v1"},
                             token=self.a)
        self.assertEqual(st, 400)
        self.assertEqual(h.call("POST", "/v1/tenants/tenant-a/reload", {"snapshot_version": "../x"},
                                token=self.a)[0], 400)
        self.assertEqual(h.call("POST", "/v1/tenants/tenant-a/reload", {"snapshot_version": "v2\n"},
                                token=self.a)[0], 400)
        self.assertEqual(h.call("POST", "/v1/tenants/tenant-a/reload", {"snapshot_version": "v9"},
                                token=self.a)[0], 404)
        self.assertEqual(h.call("POST", "/v1/tenants/tenant-a/reload", None, token=self.a)[0], 200)
        self.assertEqual(h.states(), ["bound", "bound"])

    def test_backend_down_returns_redacted_502(self):
        backend = self.backend_of((self.b0, self.b1), "tenant-a")
        backend.close()
        st, body, _ = self.h.query("tenant-a", self.a)
        self.assertEqual(st, 502)
        self.assertNoLeak(body, "127.0.0.1", backend.port, "Connection")


class TestAuthBeforeValidation(RouterTestCase):
    """P3-4: lease auth runs before any path/query/body validation -> 401, never 422/400/413."""

    def test_history_returns_401_not_422_without_valid_lease(self):
        b0, b1 = self.backends(2)
        h = self.harness([b0, b1])
        lease_b = h.claim("tenant-b")[1]["lease_token"]
        bad = ("abc", "42?days=0", "42?days=4000", "42?limit=0", "42?days=x", f"{2**64}", "1.5", "42?limit=-1")
        for token in (None, "wrong", lease_b, CLAIM):
            for q in bad:
                with self.subTest(token=token and token[:4], q=q):
                    st, body, hdrs = h.call("GET", f"/v1/tenants/tenant-a/history/{q}", token=token)
                    self.assertEqual(st, 401, body)
                    self.assertEqual(hdrs.get("www-authenticate"), "Bearer")
                    self.assertEqual(body, {"error": "invalid or missing lease token"})
        # an unclaimed tenant id with invalid params is the same 401
        self.assertEqual(h.call("GET", "/v1/tenants/nobody/history/abc?days=0")[0], 401)
        # with the right lease the same requests are 422
        lease_a = h.claim("tenant-a")[1]["lease_token"]
        for q in bad:
            with self.subTest(q=q, valid=True):
                self.assertEqual(h.call("GET", f"/v1/tenants/tenant-a/history/{q}", token=lease_a)[0], 422)

    def test_query_and_reload_return_401_before_body_validation(self):
        bs = self.backends(1)
        h = self.harness(bs, max_body_bytes=2048)
        for path, payload in (("/v1/tenants/tenant-a/sql", {"q": 1}), ("/v1/tenants/tenant-a/cypher", [1]),
                              ("/v1/tenants/tenant-a/reload", {"snapshot_version": "../x"}),
                              ("/v1/tenants/tenant-a/reload", {"snapshot_dir": "/etc"})):
            with self.subTest(path=path, payload=payload):
                self.assertEqual(h.call("POST", path, payload)[0], 401)
        big = json.dumps({"query": "x" * 8000}).encode()
        self.assertEqual(h.call("POST", "/v1/tenants/tenant-a/sql", raw=big)[0], 401)
        self.assertEqual(h.call("POST", "/v1/tenants/tenant-a/sql", raw=b"{bad")[0], 401)


class TestReloadVerification(RouterTestCase):
    """P2-1 (reload): body and post-reload /v1/health must show the tenant at the requested version."""

    def setUp(self):
        (self.b,) = self.backends(1)
        self.h = self.harness([self.b])
        self.lease = self.h.claim("tenant-a")[1]["lease_token"]

    def reload(self, body=None):
        return self.h.call("POST", "/v1/tenants/tenant-a/reload", body if body is not None else {"snapshot_version": "v2"},
                           token=self.lease)

    def assertReloadRejected(self, body=None):
        st, resp, _ = self.reload(body)
        self.assertEqual(st, 502, resp)
        self.assertEqual(resp, {"error": "backend reload verification failed"})
        self.assertEqual(self.h.query("tenant-a", self.lease)[0], 401)  # lease revoked
        self.h.wait_states(["retired"])  # bound backend, static driver: never reused

    def test_wrong_version_in_reload_body(self):
        self.b.reload_patch = {"snapshot_version": "v3"}
        self.assertReloadRejected()

    def test_wrong_tenant_in_reload_body(self):
        self.b.reload_patch = {"tenant_id": "tenant-evil"}
        self.assertReloadRejected()

    def test_reload_status_not_claimed(self):
        self.b.reload_patch = {"status": "idle"}
        self.assertReloadRejected()

    def test_missing_or_invalid_version(self):
        self.b.reload_patch = {"snapshot_version": "../v2"}
        self.assertReloadRejected({})  # even without a requested version, it must be a valid name

    def test_malformed_reload_body(self):
        self.b.reload_raw = b"not json"
        self.assertReloadRejected()

    def test_json_list_reload_body(self):
        self.b.reload_raw = b"[]"
        self.assertReloadRejected()

    def test_non_strict_json_reload_bodies(self):
        """P2-1 (Pass 2): NaN / Infinity / -Infinity / 1e999 / deep nesting in a reload success -> 502 +
        quarantine; the active version is never updated and no late 500 is produced."""
        cases = {
            "NaN": _OK_RELOAD + b'"reload_latency_ms": NaN}',
            "Infinity": _OK_RELOAD + b'"reload_latency_ms": Infinity}',
            "-Infinity": _OK_RELOAD + b'"reload_latency_ms": -Infinity}',
            "1e999": _OK_RELOAD + b'"reload_latency_ms": 1e999}',
            "deep nesting": _OK_RELOAD + b'"x": ' + b"[" * 100_000 + b"]" * 100_000 + b"}",
            # P2-1 (Pass 3): valid JSON text, but not encodable by JSONResponse (ensure_ascii=False)
            "unpaired surrogate": _OK_RELOAD + b'"x": "\\ud800"}',
            "unpaired low surrogate key": _OK_RELOAD + b'"\\udc00": 1}',
        }
        for case, raw in cases.items():
            with self.subTest(case=case):
                (b,) = self.backends(1)
                h = self.harness([b])
                lease = h.claim("tenant-a")[1]["lease_token"]
                slot = h.slot_of("tenant-a")
                b.reload_raw = raw
                st, resp, _ = h.call("POST", "/v1/tenants/tenant-a/reload", {"snapshot_version": "v2"}, token=lease)
                self.assertEqual(st, 502, resp)
                self.assertEqual(resp, {"error": "backend reload verification failed"})
                self.assertNotEqual(slot.snapshot_version, "v2")
                self.assertEqual(h.query("tenant-a", lease)[0], 401)
                h.wait_states(["retired"])
                h.close()

    def test_non_serializable_reload_is_rejected_before_version_update(self):
        slot = self.h.slot_of("tenant-a")
        r = self.h.router

        class NaNResponse(router.BackendResponse):
            def json(self):
                d = super().json()
                if isinstance(d, dict):
                    d["reload_latency_ms"] = float("inf")
                return d

        orig = r.client.request

        def request(backend, method, path, *a, **k):
            resp = orig(backend, method, path, *a, **k)
            return NaNResponse(resp.status, resp.body) if path == "/v1/reload" else resp

        r.client.request = request
        st, resp, _ = self.reload()
        self.assertEqual(st, 502, resp)
        self.assertEqual(slot.snapshot_version, None)  # quarantined: never set to v2
        self.assertEqual(self.h.query("tenant-a", self.lease)[0], 401)

    def test_post_reload_health_still_old_version(self):
        self.b.reload_noswap = True  # reports v2 but keeps serving v1
        self.assertReloadRejected()

    def test_post_reload_health_wrong_tenant(self):
        self.b.claimed_health_patch = {"bound_tenant": "tenant-evil"}
        self.assertReloadRejected()

    def test_valid_reload_with_default_version(self):
        st, body, _ = self.reload({})
        self.assertEqual((st, body["snapshot_version"]), (200, "v2"))
        self.assertEqual(self.h.slot_of("tenant-a").snapshot_version, "v2")

    def test_concurrent_reload_on_same_slot_is_409(self):
        slot = self.h.slot_of("tenant-a")
        with self.h.router._cond:
            slot.reloading = True
        try:
            st, body, hdrs = self.reload()
            self.assertEqual(st, 409)
            self.assertEqual(hdrs.get("retry-after"), "1")
        finally:
            with self.h.router._cond:
                slot.reloading = False
        self.assertEqual(self.reload()[0], 200)


class TestRequestFailureQuarantine(RouterTestCase):
    """P2-2: consecutive query 5xx or transport failures quarantine the slot even while /v1/health
    keeps returning a matching 200; health probes never reset the failure counter. A reload 5xx
    quarantines on the first failure (unknown outcome, see TestReloadUnknownOutcome)."""

    def setUp(self):
        (self.b,) = self.backends(1)
        self.h = self.harness([self.b], max_backend_failures=3)
        self.lease = self.h.claim("tenant-a")[1]["lease_token"]
        self.slot = self.h.slot_of("tenant-a")
        self.reasons = []
        orig = self.h.router._quarantine_locked  # every quarantine path goes through it

        def recording(slot, gen, reason, immediate=True):
            self.reasons.append(reason)
            return orig(slot, gen, reason, immediate)

        self.h.router._quarantine_locked = recording

    def test_query_5xx_quarantines_despite_healthy_health(self):
        h = self.h
        self.b.query_status = 500
        for i in range(2):
            st, body, _ = h.query("tenant-a", self.lease)
            self.assertEqual((st, body), (502, {"error": "backend error"}))
            self.assertEqual(h.router.reap_once()["quarantined"], 0)  # /v1/health is 200 and matches
            self.assertEqual(self.slot.request_failures, i + 1)  # ...and did not reset the counter
            self.assertEqual(self.slot.health_failures, 0)
        self.assertEqual(h.states(), ["bound"])
        self.assertEqual(h.query("tenant-a", self.lease)[0], 502)  # third consecutive failure
        self.assertEqual(h.query("tenant-a", self.lease)[0], 401)
        h.wait_states(["retired"])
        self.assertEqual(len(self.reasons), 1)
        self.assertIn("3 consecutive backend request failures (HTTP 500)", self.reasons[0])

    def test_success_resets_consecutive_failures(self):
        h = self.h
        for status in (500, 500, None, 503, 500):
            self.b.query_status = status
            h.query("tenant-a", self.lease)
        self.assertEqual(h.states(), ["bound"])
        self.assertEqual(self.slot.request_failures, 2)
        self.b.query_status = None
        self.assertEqual(h.query("tenant-a", self.lease, q="FAIL")[0], 400)  # 4xx: backend is serving
        self.assertEqual(self.slot.request_failures, 0)

    def test_transport_failures_quarantine(self):
        self.b.query_drop = True
        for _ in range(3):
            st, body, _ = self.h.query("tenant-a", self.lease)
            self.assertEqual((st, body), (502, {"error": "backend unavailable"}))
        self.assertEqual(self.h.query("tenant-a", self.lease)[0], 401)
        self.h.wait_states(["retired"])

    def test_reload_5xx_quarantines_on_first_failure(self):
        # Codex pass 4 [P2]: a reload 5xx is an unknown-outcome mutation; no prior failures needed.
        self.assertEqual(self.slot.request_failures, 0)
        self.b.reload_status = 500
        st, body, _ = self.h.call("POST", "/v1/tenants/tenant-a/reload", {"snapshot_version": "v2"}, token=self.lease)
        self.assertEqual((st, body), (502, {"error": "backend error"}))
        self.assertNoLeak(body, "/snapshots")
        self.assertEqual(self.h.query("tenant-a", self.lease)[0], 401)
        self.h.wait_states(["retired"])
        self.assertEqual(len(self.reasons), 1)
        self.assertIn("reload failed with unknown outcome (HTTP 500)", self.reasons[0])

    def test_reload_clean_4xx_keeps_binding(self):
        # 404 (unknown version): the backend did not swap, so the binding stays valid.
        st, _, _ = self.h.call("POST", "/v1/tenants/tenant-a/reload", {"snapshot_version": "v9"}, token=self.lease)
        self.assertEqual(st, 404)
        self.assertEqual(self.h.states(), ["bound"])
        self.assertEqual(self.reasons, [])
        st, body, _ = self.h.query("tenant-a", self.lease)
        self.assertEqual((st, body["snapshot_version"]), (200, "v1"))

    def test_failure_and_quarantine_are_atomic(self):
        # Codex pass 5 [P2]: recording the quarantining failure and revoking the lease must happen in
        # ONE critical section. At the end of every critical section on router._cond (i.e. whatever
        # another thread could observe once the lock is released) check that the lease never still
        # validates (BOUND at the lease's generation, as _check_lease_current requires) once the
        # quarantining failure has been recorded.
        r, slot = self.h.router, self.slot
        violations = []
        watch = {}

        class CheckingCondition(threading.Condition):
            def __exit__(self, *exc):
                w = watch.get("lease")
                if (w is not None and slot.generation == w.generation and slot.state is router.SlotState.BOUND
                        and slot.request_failures >= watch["threshold"]):
                    violations.append((slot.request_failures, slot.generation))
                return super().__exit__(*exc)

        orig_cls = r._cond.__class__
        r._cond.__class__ = CheckingCondition  # same object, so threads already waiting on it keep working
        self.addCleanup(setattr, r._cond, "__class__", orig_cls)

        with r.lease("tenant-a", self.lease) as lease:
            watch.update(lease=lease, threshold=3)
            for _ in range(3):  # third consecutive query failure quarantines
                r._request_failed(lease, "HTTP 500")
            self.assertEqual(violations, [])
            with self.assertRaises(router.RouterError) as cm:
                r._check_lease_current(lease)
            self.assertEqual(cm.exception.status, 401)
        self.assertEqual(len(self.reasons), 1)
        self.h.wait_states(["retired"])
        watch.clear()
        r._cond.__class__ = orig_cls  # stop checking this router before slot is rebound below

        # A reload (mutation) failure quarantines on the first failure: same invariant, threshold 1.
        (b2,) = self.backends(1)
        h2 = self.harness([b2], max_backend_failures=3)
        token2 = h2.claim("tenant-b")[1]["lease_token"]
        r, slot = h2.router, h2.slot_of("tenant-b")
        r._cond.__class__ = CheckingCondition
        self.addCleanup(setattr, r._cond, "__class__", orig_cls)
        with r.lease("tenant-b", token2) as lease:
            watch.update(lease=lease, threshold=1)
            r._request_failed(lease, "HTTP 500", mutation="reload")
            self.assertEqual(violations, [])
            with self.assertRaises(router.RouterError):
                r._check_lease_current(lease)
        h2.wait_states(["retired"])

    def test_history_failures_count_too(self):
        orig = self.h.router.client.request

        def flaky(backend, method, path, *a, **k):
            if path.startswith("/v1/history/"):
                return router.BackendResponse(500, b'{"error":"x"}')
            return orig(backend, method, path, *a, **k)

        self.h.router.client.request = flaky
        for _ in range(3):
            self.assertEqual(self.h.call("GET", "/v1/tenants/tenant-a/history/1", token=self.lease)[0], 502)
        self.h.wait_states(["retired"])


class TestReloadUnknownOutcome(RouterTestCase):
    """Codex pass 4 [P2]: app.py swaps its snapshot before answering, so a reload that fails with a
    transport error or 5xx may already have swapped. Even with ROUTER_MAX_BACKEND_FAILURES=3 the
    slot must be quarantined and the lease revoked on that first failure, so later queries get 401
    instead of silently being served from a version the router does not know about."""

    def check(self, after, expect_error, reason, **overrides):
        (b,) = self.backends(1)
        h = self.harness([b], max_backend_failures=3, **overrides)
        lease = h.claim("tenant-a")[1]["lease_token"]
        slot = h.slot_of("tenant-a")
        reasons = []
        orig = h.router._quarantine_locked  # every quarantine path goes through it

        def recording(s, gen, why, immediate=True):
            reasons.append(why)
            return orig(s, gen, why, immediate)

        h.router._quarantine_locked = recording
        b.reload_after_swap = after
        st, body, _ = h.call("POST", "/v1/tenants/tenant-a/reload", {"snapshot_version": "v2"}, token=lease)
        self.assertEqual((st, body), (502, {"error": expect_error}))
        self.assertNoLeak(body, "/snapshots")
        self.assertEqual(b.version, "v2")  # the backend really did swap
        self.assertEqual(len(reasons), 1, reasons)  # quarantined on the very first failure
        self.assertIn(f"reload failed with unknown outcome ({reason})", reasons[0])
        self.assertIsNone(slot.lease_hash)  # lease revoked
        self.assertIsNone(h.slot_of("tenant-a"))  # tenant mapping dropped
        b.reload_after_swap = None
        for _ in range(3):  # no later success can "heal" the stale binding
            self.assertEqual(h.query("tenant-a", lease)[0], 401)
        h.wait_states(["retired"])
        # the backend never saw those queries: only claim + reload (+ health) reached it
        self.assertNotIn("/v1/cypher", b.paths("POST"))

    def test_swap_then_connection_dropped(self):
        self.check("drop", "backend unavailable", "transport error")

    def test_swap_then_timeout(self):
        self.check(1.0, "backend unavailable", "transport error", read_timeout_s=0.3)

    def test_swap_then_500(self):
        self.check(500, "backend error", "HTTP 500")

    def test_swap_then_503(self):
        self.check(503, "backend error", "HTTP 503")


class TestConcurrencyLimits(RouterTestCase):
    """P2-5: per-slot in-flight bound (429) and a dedicated proxy pool for blocking backend I/O."""

    def test_per_slot_limit_returns_429(self):
        b0, b1 = self.backends(2)
        h = self.harness([b0, b1], max_inflight_per_slot=2)
        la = h.claim("tenant-a")[1]["lease_token"]
        lb = h.claim("tenant-b")[1]["lease_token"]
        self.backend_of((b0, b1), "tenant-a").query_delay = 0.8
        slot = h.slot_of("tenant-a")
        results = []
        threads = [threading.Thread(target=lambda: results.append(h.query("tenant-a", la)[0])) for _ in range(2)]
        for t in threads:
            t.start()
        self.assertTrue(wait_for(lambda: slot.inflight == 2))
        st, body, hdrs = h.query("tenant-a", la)
        self.assertEqual(st, 429)
        self.assertEqual(hdrs.get("retry-after"), "1")
        self.assertIn("error", body)
        self.assertEqual(h.call("GET", "/v1/tenants/tenant-a/history/1", token=la)[0], 429)
        self.assertEqual(h.call("POST", "/v1/tenants/tenant-a/reload", {}, token=la)[0], 429)
        self.assertEqual(h.query("tenant-a", "wrong")[0], 401)  # auth still comes first
        self.assertEqual(h.query("tenant-b", lb)[0], 200)  # other slots are unaffected
        for t in threads:
            t.join()
        self.assertEqual(results, [200, 200])
        self.assertEqual(slot.inflight, 0)
        self.assertEqual(h.query("tenant-a", la)[0], 200)
        self.assertEqual(slot.request_failures, 0)  # 429 is not a backend failure

    def test_slow_queries_do_not_starve_control_plane(self):
        bs = self.backends(3)
        h = self.harness(bs, proxy_workers=2, max_inflight_per_slot=8, admin_token=ADMIN)
        la = h.claim("tenant-a")[1]["lease_token"]
        lb = h.claim("tenant-b")[1]["lease_token"]
        self.backend_of(bs, "tenant-a").query_delay = 1.0
        names, lock = [], threading.Lock()
        orig = h.router.client.request

        def recording(backend, method, path, *a, **k):
            if path in ("/v1/sql", "/v1/cypher"):
                with lock:
                    names.append(threading.current_thread().name)
            return orig(backend, method, path, *a, **k)

        h.router.client.request = recording
        slot = h.slot_of("tenant-a")
        results = []
        threads = [threading.Thread(target=lambda: results.append(h.query("tenant-a", la)[0])) for _ in range(6)]
        for t in threads:
            t.start()
        self.assertTrue(wait_for(lambda: slot.inflight == 6))  # 2 running, 4 queued on the proxy pool
        for name, call in (("health", lambda: h.call("GET", "/v1/health")),
                           ("pool", lambda: h.call("GET", "/v1/pool", token=ADMIN)),
                           ("claim", lambda: h.claim("tenant-c")),
                           ("release", lambda: h.call("POST", "/v1/tenants/tenant-b/release", token=lb))):
            t0 = time.monotonic()
            st, body, _ = call()
            elapsed = time.monotonic() - t0
            with self.subTest(endpoint=name):
                self.assertEqual(st, 200, body)
                self.assertLess(elapsed, 0.75, f"{name} took {elapsed:.3f}s while the proxy pool was saturated")
        for t in threads:
            t.join()
        self.assertEqual(results, [200] * 6)
        self.assertEqual(len(names), 6)
        self.assertTrue(all(n.startswith("router-proxy") for n in names), names)


class TestBodyLimits(RouterTestCase):
    """Small configured limit so oversized bodies fit in socket buffers (no reset races)."""

    def test_body_limit_declared_and_streamed(self):
        (b,) = self.backends(1)
        h = self.harness([b], max_body_bytes=2048)
        big_claim = json.dumps({"tenant_id": "tenant-a", "snapshot_version": "v1", "pad": "x" * 8000}).encode()
        self.assertEqual(h.call("POST", "/v1/claim", raw=big_claim, token=CLAIM)[0], 413)
        self.assertEqual(h.call("POST", "/v1/claim", raw=big_claim, token=CLAIM, chunked=True)[0], 413)
        self.assertEqual(h.states(), ["free"])
        lease = h.claim("tenant-a")[1]["lease_token"]
        big_query = json.dumps({"query": "x" * 8000}).encode()
        for chunked in (False, True):
            with self.subTest(chunked=chunked):
                st, _, _ = h.call("POST", "/v1/tenants/tenant-a/sql", raw=big_query, token=lease, chunked=chunked)
                self.assertEqual(st, 413)
        self.assertNotIn("/v1/sql", b.paths())
        small = json.dumps({"query": "SELECT 1"}).encode()
        self.assertEqual(h.call("POST", "/v1/tenants/tenant-a/sql", raw=small, token=lease, chunked=True)[0], 200)


class TestRelease(RouterTestCase):
    def test_release_default_retires_static_backend(self):
        (b,) = self.backends(1)
        h = self.harness([b])
        lease = h.claim("tenant-a")[1]["lease_token"]
        st, body, _ = h.call("POST", "/v1/tenants/tenant-a/release", token=lease)
        self.assertEqual((st, body["status"], body["slot"]), (200, "released", "recycling"))
        self.assertIn("/v1/release", b.paths("POST"))
        h.wait_states(["retired"])
        self.assertEqual(h.query("tenant-a", lease)[0], 401)
        self.assertEqual(h.call("POST", "/v1/tenants/tenant-a/release", token=lease)[0], 401)
        self.assertEqual(h.claim("tenant-b")[0], 503)
        self.assertEqual(b.claims, ["tenant-a"])

    def test_release_with_replace_hook_recycles_to_fresh_backend(self):
        (b0,) = self.backends(1)
        (spare,) = self.backends(1)
        h = self.harness([b0], replace_hook=lambda i, old: router.parse_backend_url(spare.url))
        lease = h.claim("tenant-a")[1]["lease_token"]
        self.assertEqual(h.call("POST", "/v1/tenants/tenant-a/release", token=lease)[0], 200)
        h.wait_states(["free"])
        st, body, _ = h.claim("tenant-b")
        self.assertEqual(st, 200, body)
        self.assertEqual((b0.claims, spare.claims), (["tenant-a"], ["tenant-b"]))
        self.assertEqual(h.router._slots[0].recycles, 1)

    def test_release_with_reuse_returns_slot_to_free(self):
        (b,) = self.backends(1, allow_reuse=True)
        h = self.harness([b], allow_reuse=True)
        lease = h.claim("tenant-a")[1]["lease_token"]
        st, body, _ = h.call("POST", "/v1/tenants/tenant-a/release", token=lease)
        self.assertEqual((st, body["slot"]), (200, "free"))
        self.assertEqual(h.states(), ["free"])
        self.assertEqual(h.claim("tenant-b")[0], 200)
        self.assertEqual(b.claims, ["tenant-a", "tenant-b"])
        self.assertEqual(h.query("tenant-a", lease)[0], 401)

    def test_release_waits_for_inflight_query(self):
        (b,) = self.backends(1)
        b.query_delay = 0.6
        h = self.harness([b])
        lease = h.claim("tenant-a")[1]["lease_token"]
        result = {}
        t = threading.Thread(target=lambda: result.setdefault("q", h.query("tenant-a", lease)))
        t.start()
        time.sleep(0.15)
        t0 = time.monotonic()
        st, body, _ = h.call("POST", "/v1/tenants/tenant-a/release", token=lease)
        elapsed = time.monotonic() - t0
        t.join()
        self.assertEqual(st, 200)
        self.assertEqual(result["q"][0], 200)
        self.assertEqual(result["q"][1]["tenant"], "tenant-a")
        self.assertGreater(elapsed, 0.25)
        posts = b.paths("POST")
        self.assertLess(posts.index("/v1/sql"), posts.index("/v1/release"))
        self.assertEqual(h.query("tenant-a", lease)[0], 401)

    def test_new_requests_blocked_while_draining(self):
        (b,) = self.backends(1)
        b.query_delay = 0.5
        h = self.harness([b])
        lease = h.claim("tenant-a")[1]["lease_token"]
        t = threading.Thread(target=lambda: h.query("tenant-a", lease))
        t.start()
        time.sleep(0.1)
        rel = threading.Thread(target=lambda: h.call("POST", "/v1/tenants/tenant-a/release", token=lease))
        rel.start()
        time.sleep(0.1)
        self.assertEqual(h.states(), ["draining"])
        self.assertEqual(h.query("tenant-a", lease)[0], 401)
        t.join()
        rel.join()

    def test_backend_release_failure_quarantines(self):
        (b,) = self.backends(1)
        h = self.harness([b])
        lease = h.claim("tenant-a")[1]["lease_token"]
        b.release_status = 500
        st, body, _ = h.call("POST", "/v1/tenants/tenant-a/release", token=lease)
        self.assertEqual((st, body["slot"]), (200, "quarantined"))
        h.wait_states(["retired"])

    def test_backend_stuck_draining_quarantines(self):
        (b,) = self.backends(1)
        h = self.harness([b], drain_timeout_s=0.3)
        lease = h.claim("tenant-a")[1]["lease_token"]
        b.sticky_draining = True
        st, body, _ = h.call("POST", "/v1/tenants/tenant-a/release", token=lease)
        self.assertEqual((st, body["slot"]), (200, "quarantined"))
        h.wait_states(["retired"])


class RecordingDriver(router.StaticDriver):
    def __init__(self, urls, events, replace_hook=None):
        super().__init__(urls, replace_hook)
        self.events = events

    def shutdown(self, force: bool = False) -> None:
        self.events.append("shutdown")


class TestShutdown(RouterTestCase):
    """P2-4: shutdown stops new lifecycle work, waits for running recycles, then driver.shutdown()."""

    def test_shutdown_waits_for_running_recycle(self):
        (b,) = self.backends(1)
        (spare,) = self.backends(1)
        events, entered, proceed = [], threading.Event(), threading.Event()

        def hook(index, old):
            events.append("replace-start")
            entered.set()
            proceed.wait(5)
            events.append("replace-end")
            return router.parse_backend_url(spare.url)

        cfg = make_config([b])
        r = router.Router(cfg, RecordingDriver(cfg.backends, events, hook))
        r.start(reaper=False)
        token = r.claim("tenant-a", "v1")["lease_token"]
        self.assertEqual(r.release("tenant-a", token)["slot"], "recycling")
        self.assertTrue(entered.wait(5))
        stopper = threading.Thread(target=r.stop)
        stopper.start()
        time.sleep(0.3)
        self.assertTrue(r._stop.is_set())
        self.assertNotIn("shutdown", events)  # blocked behind the running replace
        self.assertTrue(stopper.is_alive())
        proceed.set()
        stopper.join(10)
        self.assertFalse(stopper.is_alive())
        self.assertEqual(events, ["replace-start", "replace-end", "shutdown"])
        self.assertNotIn("/v1/health", spare.paths())  # no bring-up after shutdown began

    def test_no_driver_work_after_shutdown_begins(self):
        (b,) = self.backends(1)
        events, calls = [], []
        cfg = make_config([b])
        r = router.Router(cfg, RecordingDriver(cfg.backends, events, lambda i, old: calls.append(i)))
        r.start(reaper=False)
        r.claim("tenant-a", "v1")
        slot = r._slots[0]
        with r._cond:
            gen = r._set_state(slot, router.SlotState.RECYCLING)
        r._stop.set()  # shutdown has begun
        r._recycle(slot, gen)
        self.assertEqual(calls, [])
        submitted = []
        r._submit(lambda: submitted.append(1))
        r.stop()
        self.assertEqual(submitted, [])
        self.assertEqual(calls, [])
        self.assertEqual(events, ["shutdown"])

    def test_http_shutdown_with_pending_recycle_is_clean(self):
        (b,) = self.backends(1)
        (spare,) = self.backends(1)
        events, entered = [], threading.Event()

        def hook(index, old):
            entered.set()
            time.sleep(0.4)
            events.append("replace-end")
            return router.parse_backend_url(spare.url)

        h = self.harness([b], replace_hook=hook)
        h.router.driver = RecordingDriver(h.config.backends, events, hook)
        lease = h.claim("tenant-a")[1]["lease_token"]
        self.assertEqual(h.call("POST", "/v1/tenants/tenant-a/release", token=lease)[0], 200)
        self.assertTrue(entered.wait(5))
        h.close()
        self.assertEqual(events, ["replace-end", "shutdown"])


class TestPodmanRouter(RouterTestCase):
    """P2-3 + P3-2 at router level: a foreign container blocks the recycle (slot quarantined, nothing
    removed) and the stored last_error does not reveal the container name."""

    def test_foreign_container_on_recycle_quarantines_without_rm(self):
        runner = FakePodman()
        drv = router.PodmanDriver(podman_config(podman_pool_size=1), runner=runner)
        r = router.Router(podman_config(podman_pool_size=1), drv)
        slot = router.Slot(0, router.Backend("127.0.0.1", 19000, "tenant-pool-0"), state=router.SlotState.RECYCLING)
        r._slots = [slot]
        runner.add("tenant-pool-0", {"owner": "someone-else"})
        r._recycle(slot, slot.generation)
        self.assertEqual(slot.state, router.SlotState.QUARANTINED)
        self.assertIn("replace failed", slot.last_error)
        self.assertNotIn("tenant-pool-0", slot.last_error)
        self.assertNotIn("rm", [c[1] for c in runner.calls])
        self.assertIn("tenant-pool-0", runner.containers)


class TestReaper(RouterTestCase):
    def test_idle_slot_is_reaped(self):
        (b,) = self.backends(1)
        h = self.harness([b], idle_ttl_s=0.2)
        lease = h.claim("tenant-a")[1]["lease_token"]
        self.assertEqual(h.router.reap_once()["reaped"], 0)
        time.sleep(0.3)
        self.assertEqual(h.router.reap_once()["reaped"], 1)
        self.assertEqual(h.query("tenant-a", lease)[0], 401)
        h.wait_states(["retired"])
        self.assertIn("/v1/release", b.paths("POST"))

    def test_activity_and_inflight_prevent_reaping(self):
        (b,) = self.backends(1)
        b.query_delay = 0.5
        h = self.harness([b], idle_ttl_s=0.2)
        lease = h.claim("tenant-a")[1]["lease_token"]
        t = threading.Thread(target=lambda: h.query("tenant-a", lease))
        t.start()
        time.sleep(0.35)
        self.assertEqual(h.router.reap_once()["reaped"], 0)
        t.join()
        self.assertEqual(h.router.reap_once()["reaped"], 0)
        self.assertEqual(h.states(), ["bound"])
        time.sleep(0.3)
        self.assertEqual(h.router.reap_once()["reaped"], 1)

    def test_background_reaper_runs(self):
        (b,) = self.backends(1)
        h = self.harness([b], idle_ttl_s=0.1, reaper_interval_s=0.05)
        lease = h.claim("tenant-a")[1]["lease_token"]
        h.wait_states(["retired"], timeout=5)
        self.assertEqual(h.query("tenant-a", lease)[0], 401)

    def test_unhealthy_free_slot_quarantined_then_recovered(self):
        (b,) = self.backends(1)
        h = self.harness([b])
        b.health_fail = True
        self.assertEqual(h.router.reap_once()["quarantined"], 0)
        self.assertEqual(h.router.reap_once()["quarantined"], 1)
        h.wait_states(["quarantined"])
        self.assertEqual(h.claim("tenant-a")[0], 503)
        b.health_fail = False
        deadline = time.monotonic() + 5
        while h.states() != ["free"] and time.monotonic() < deadline:
            time.sleep(0.06)
            h.router.reap_once()
        self.assertEqual(h.states(), ["free"])
        self.assertEqual(h.claim("tenant-a")[0], 200)

    def test_bound_slot_whose_backend_lost_state_is_quarantined(self):
        (b,) = self.backends(1)
        h = self.harness([b])
        lease = h.claim("tenant-a")[1]["lease_token"]
        with b.lock:
            b.tenant_id = None
        h.router.reap_once()
        h.router.reap_once()
        self.assertEqual(h.query("tenant-a", lease)[0], 401)
        h.wait_states(["retired"])


# ----------------------------------------------------------- Codex Pass 2 findings
class TestStrictJson(unittest.TestCase):
    """P2-1: backend JSON is parsed strictly; serializability is checked with allow_nan=False."""

    def test_strict_loads_rejects_non_finite_and_deep(self):
        for raw in (b'{"a": NaN}', b'{"a": Infinity}', b'{"a": -Infinity}', b"[1e999]", b"[-1e999]",
                    b"[" * 100_000 + b"]" * 100_000):
            with self.subTest(raw=raw[:30]):
                with self.assertRaises(ValueError):
                    router.strict_json_loads(raw)
                self.assertIsNone(router.BackendResponse(200, raw).json())
        self.assertEqual(router.strict_json_loads(b'{"a": [1, 2.5, -3e2, null, true]}'),
                         {"a": [1, 2.5, -300.0, None, True]})
        self.assertIsNone(router.BackendResponse(200, b"\xff\xfe").json())

    def test_json_safe(self):
        self.assertTrue(router.json_safe({"a": [1, 2.5, "x", None]}))
        for bad in ({"a": float("nan")}, {"a": float("inf")}, [float("-inf")], {"a": object()}):
            with self.subTest(bad=repr(bad)):
                self.assertFalse(router.json_safe(bad))
        deep: list = []
        cur = deep
        for _ in range(100_000):
            nxt: list = []
            cur.append(nxt)
            cur = nxt
        self.assertFalse(router.json_safe(deep))
        self.assertIsNone(router.Router._client_json({"a": float("nan")}))
        self.assertEqual(router.Router._client_json({"a": 1, "pid": 2}), {"a": 1})

    def test_json_safe_matches_starlette_render(self):
        """P2-1 (Pass 3): JSONResponse renders ensure_ascii=False + UTF-8, so an unpaired surrogate
        (which ensure_ascii=True would escape) must be rejected; valid non-ASCII must pass."""
        from starlette.responses import JSONResponse
        for bad in ({"a": "\ud800"}, {"a": ["x\udfff"]}, {"\udc00": 1}):
            with self.subTest(bad=repr(bad)):
                self.assertFalse(router.json_safe(bad))
                self.assertIsNone(router.Router._client_json(bad))
                with self.assertRaises(UnicodeEncodeError):
                    JSONResponse(bad)
        ok = {"a": "héllo ✓ 😀", "b": router.strict_json_loads(b'"\\ud83d\\ude00"')}  # paired: fine
        self.assertTrue(router.json_safe(ok))
        JSONResponse(ok)  # renders


IDLE = {"status": "idle", "tenant_id": None, "bound_tenant": None, "active_snapshot_refs": 0, "draining": False}


class TestIsIdleStrict(unittest.TestCase):
    """P2-2 (b): _is_idle fails closed on missing fields and on wrongly typed values."""

    def test_valid_idle(self):
        self.assertTrue(router.Router._is_idle(dict(IDLE), True))
        self.assertTrue(router.Router._is_idle(dict(IDLE, bound_tenant="tenant-a"), False))  # reuse mode
        self.assertFalse(router.Router._is_idle(dict(IDLE, bound_tenant="tenant-a"), True))

    def test_missing_fields_fail_closed(self):
        for key in IDLE:
            for require_unbound in (True, False):
                with self.subTest(missing=key, require_unbound=require_unbound):
                    h = dict(IDLE)
                    del h[key]
                    self.assertFalse(router.Router._is_idle(h, require_unbound))
        self.assertFalse(router.Router._is_idle(None, False))
        self.assertFalse(router.Router._is_idle({}, False))
        self.assertFalse(router.Router._is_idle([], False))

    def test_wrong_types_fail_closed(self):
        bad = {
            "active_snapshot_refs": [0.0, 0.5, False, True, "0", None, 1, -1, [0]],
            "draining": [0, None, "false", "", 1, True, [False]],
            "status": ["IDLE", "draining", "claimed", None, ""],
            "tenant_id": ["tenant-a", "", 0, False],
            "bound_tenant": [5, ["tenant-a"], {"t": 1}],
        }
        for key, values in bad.items():
            for v in values:
                with self.subTest(key=key, value=v):
                    self.assertFalse(router.Router._is_idle(dict(IDLE, **{key: v}), False))
                    self.assertFalse(router.Router._is_idle(dict(IDLE, **{key: v}), True))

    def test_app_py_health_sends_every_idle_field(self):
        """app.py's /v1/health must include every field _is_idle requires (else no slot is ever FREE)."""
        tree = ast.parse((HERE / "app.py").read_text())
        fn = next(n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name == "health")
        keys = {k.value for d in ast.walk(fn) if isinstance(d, ast.Dict) for k in d.keys
                if isinstance(k, ast.Constant)}
        self.assertLessEqual(set(IDLE), keys)

    def test_fake_backend_idle_health_is_strictly_idle(self):
        b = FakeBackend()
        try:
            self.assertTrue(router.Router._is_idle(b.health_body(), True))
        finally:
            b.close()


class TestOngoingHealthValidation(RouterTestCase):
    """P2-2 (a): reaper probes of BOUND slots are as strict as claim/reload verification, and never
    misfire on a slot whose reload is in progress or overlapped the probe."""

    def make(self, **kw):
        (b,) = self.backends(1)
        r = router.build_router(make_config([b], **kw))
        r.start(reaper=False)
        self.addCleanup(r.stop)
        token = r.claim("tenant-a", "v1")["lease_token"]
        return r, b, token

    def test_bound_drift_is_detected(self):
        cases = {
            "snapshot_version drift": {"snapshot_version": "v3"},
            "snapshot_version missing": {"snapshot_version": None},
            "bound_tenant drift": {"bound_tenant": "tenant-evil"},
            "bound_tenant missing": {"bound_tenant": None},
            "tenant_id drift": {"tenant_id": "tenant-evil"},
            "status drift": {"status": "claiming"},
        }
        for case, patch in cases.items():
            with self.subTest(case=case):
                r, b, token = self.make()
                self.assertEqual(r.reap_once()["quarantined"], 0)  # healthy before the drift
                b.claimed_health_patch = patch
                r.reap_once()
                self.assertEqual(r.reap_once()["quarantined"], 1)
                with self.assertRaises(router.RouterError) as cm:
                    r.acquire("tenant-a", token)
                self.assertEqual(cm.exception.status, 401)
                # retired (provably used) or kept quarantined (inconsistent backend): never FREE again
                self.assertTrue(wait_for(lambda: r.slot_states()[0] in ("retired", "quarantined")))
                time.sleep(0.1)
                self.assertIn(r.slot_states()[0], ("retired", "quarantined"))
                r.stop()

    def test_probe_skipped_while_reload_in_progress(self):
        r, b, token = self.make(unhealthy_threshold=1)
        slot = r._slots[0]
        with r._cond:
            slot.reloading = True
        b.claimed_health_patch = {"snapshot_version": "v2"}  # backend already swapped, router not yet
        for _ in range(3):
            res = r.reap_once()
            self.assertEqual((res["probed"], res["quarantined"]), (0, 0))
        self.assertEqual(r.slot_states(), ["bound"])
        self.assertEqual(slot.health_failures, 0)
        with r._cond:
            slot.reloading = False
        b.claimed_health_patch = {}

    def test_probe_overlapping_a_valid_reload_is_ignored(self):
        r, b, token = self.make(unhealthy_threshold=1)
        slot = r._slots[0]
        orig = r._health
        state = {"reloaded": False}

        def health(backend):
            if not state["reloaded"]:  # the reaper probe is in flight; a valid reload completes meanwhile
                state["reloaded"] = True
                self.assertEqual(r.reload("tenant-a", token, "v2")["snapshot_version"], "v2")
            return orig(backend)  # now reports v2, while the probe captured v1

        r._health = health
        self.assertEqual(r.reap_once()["quarantined"], 0)
        self.assertTrue(state["reloaded"])
        self.assertEqual((r.slot_states(), slot.health_failures, slot.snapshot_version), (["bound"], 0, "v2"))
        r._health = orig
        self.assertEqual(r.reap_once()["quarantined"], 0)  # next probe verifies v2 and passes
        self.assertEqual(r.slot_states(), ["bound"])

    def test_valid_reload_then_probes_pass(self):
        (b,) = self.backends(1)
        h = self.harness([b], unhealthy_threshold=1)
        lease = h.claim("tenant-a")[1]["lease_token"]
        st, body, _ = h.call("POST", "/v1/tenants/tenant-a/reload", {"snapshot_version": "v3"}, token=lease)
        self.assertEqual((st, body["snapshot_version"]), (200, "v3"))
        for _ in range(3):
            self.assertEqual(h.router.reap_once()["quarantined"], 0)
        self.assertEqual(h.states(), ["bound"])

    def test_free_slot_with_missing_idle_fields_is_quarantined(self):
        (b,) = self.backends(1)
        h = self.harness([b], unhealthy_threshold=1)
        orig = b.health_body

        def no_refs():
            body = orig()
            body.pop("active_snapshot_refs", None)
            return body

        b.health_body = no_refs
        self.assertEqual(h.router.reap_once()["quarantined"], 1)
        self.assertEqual(h.claim("tenant-a")[0], 503)


class TestDrainTimeoutRace(RouterTestCase):
    """P1-1 (Pass 2): a drain that times out must never let a stale (queued or slow) request of tenant A
    reach the backend after the slot is reassigned to tenant B, nor be recycled to the same address."""

    def make(self, b, **kw):
        r = router.build_router(make_config([b], drain_timeout_s=0.2, quarantine_retry_s=0.01, **kw))
        r.start(reaper=False)
        self.addCleanup(r.stop)
        return r

    def recover(self, r, expected="free", timeout=5.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if r.slot_states() == [expected]:
                return
            r.reap_once()
            time.sleep(0.02)
        self.fail(f"slot did not become {expected}: {r.slot_states()}")

    def sql_paths(self, b):
        return [p for p in b.paths("POST") if p == "/v1/sql"]

    def test_reuse_queued_stale_request_never_reaches_next_tenant(self):
        (b,) = self.backends(1, allow_reuse=True)
        r = self.make(b, allow_reuse=True)
        tok_a = r.claim("tenant-a", "v1")["lease_token"]
        stale = r.acquire("tenant-a", tok_a)  # accepted proxy job, still queued (not yet run)
        # release: drain times out (0.2 s) with the queued job pending
        self.assertEqual(r.release("tenant-a", tok_a)["slot"], "quarantined")
        self.assertEqual(r.slot_states(), ["quarantined"])
        # reassignment to tenant B is impossible while the stale job is pending, retries included
        for _ in range(3):
            with self.assertRaises(router.RouterError) as cm:
                r.claim("tenant-b", "v1")
            self.assertEqual(cm.exception.status, 503)
            r.reap_once()
            time.sleep(0.25)  # a recovery attempt waits drain_timeout_s, then gives up
            self.assertIn(r.slot_states(), (["quarantined"], ["recycling"]))
        # the queued job finally runs: it re-checks the lease and never contacts the backend
        fut = r.submit_proxy(stale, r.forward, stale, "POST", "/v1/sql", {"query": "SELECT 1"})
        with self.assertRaises(router.RouterError) as cm:
            fut.result(5)
        self.assertEqual(cm.exception.status, 401)
        self.assertEqual(self.sql_paths(b), [])
        self.assertTrue(wait_for(lambda: r._slots[0].inflight == 0))
        # only now can the slot be recovered and handed to tenant B
        self.recover(r)
        tok_b = r.claim("tenant-b", "v1")["lease_token"]
        self.assertEqual(b.claims, ["tenant-a", "tenant-b"])
        # the stale lease stays dead and never receives tenant B's data
        with self.assertRaises(router.RouterError) as cm:
            r.forward(stale, "POST", "/v1/sql", {"query": "SELECT 1"})
        self.assertEqual(cm.exception.status, 401)
        self.assertEqual(self.sql_paths(b), [])
        st, body = r.proxy("tenant-b", tok_b, "POST", "/v1/sql", {"query": "SELECT 1"})
        self.assertEqual((st, json.loads(body)["tenant"]), (200, "tenant-b"))
        self.assertEqual(len(self.sql_paths(b)), 1)

    def test_stale_lease_from_old_generation_is_dropped_before_backend_call(self):
        """Second line of defence: even a lease whose in-flight accounting is gone (simulated) cannot
        reach the backend once the slot has been rebound to another tenant."""
        (b,) = self.backends(1, allow_reuse=True)
        r = self.make(b, allow_reuse=True)
        tok_a = r.claim("tenant-a", "v1")["lease_token"]
        slot = r._slots[0]
        stale = router.Lease(slot, slot.generation, slot.backend)  # captured, never counted
        self.assertEqual(r.release("tenant-a", tok_a)["slot"], "free")
        r.claim("tenant-b", "v1")
        with self.assertRaises(router.RouterError) as cm:
            r.forward(stale, "POST", "/v1/sql", {"query": "SELECT 1"})
        self.assertEqual(cm.exception.status, 401)
        self.assertEqual(self.sql_paths(b), [])

    def test_no_recycle_to_same_address_while_stale_request_pending(self):
        """Podman-like replace (fresh container at the SAME host:port): never while inflight > 0."""
        (b,) = self.backends(1)
        calls = []

        def same_address(index, old):  # simulate podman rm + run: a fresh, unbound backend, same port
            calls.append(index)
            with b.lock:
                b.tenant_id = b.bound_tenant = b.version = None
            return router.parse_backend_url(b.url)

        r = router.build_router(make_config([b], drain_timeout_s=0.2, quarantine_retry_s=0.01),
                                replace_hook=same_address)
        r.start(reaper=False)
        self.addCleanup(r.stop)
        tok_a = r.claim("tenant-a", "v1")["lease_token"]
        stale = r.acquire("tenant-a", tok_a)
        self.assertEqual(r.release("tenant-a", tok_a)["slot"], "quarantined")
        for _ in range(3):
            r.reap_once()
            time.sleep(0.25)
            self.assertEqual(calls, [])  # no replace while the stale job is pending
            with self.assertRaises(router.RouterError):
                r.claim("tenant-b", "v1")
        fut = r.submit_proxy(stale, r.forward, stale, "POST", "/v1/sql", {"query": "SELECT 1"})
        with self.assertRaises(router.RouterError) as cm:
            fut.result(5)
        self.assertEqual(cm.exception.status, 401)
        self.recover(r)
        self.assertEqual(calls, [0])
        tok_b = r.claim("tenant-b", "v1")["lease_token"]
        with self.assertRaises(router.RouterError):
            r.forward(stale, "POST", "/v1/sql", {"query": "SELECT 1"})
        self.assertEqual(self.sql_paths(b), [])
        st, body = r.proxy("tenant-b", tok_b, "POST", "/v1/sql", {"query": "SELECT 1"})
        self.assertEqual(json.loads(body)["tenant"], "tenant-b")

    def test_http_slow_and_queued_requests_with_short_drain_timeout(self):
        """End to end over HTTP: a slow query occupies the only proxy worker, a second query of tenant A
        is queued behind it, release times out draining, tenant B tries to claim the slot."""
        (b,) = self.backends(1, allow_reuse=True)
        b.query_delay = 0.8
        h = self.harness([b], allow_reuse=True, proxy_workers=1, drain_timeout_s=0.2)
        lease_a = h.claim("tenant-a")[1]["lease_token"]
        slot = h.router._slots[0]
        results = {}
        t1 = threading.Thread(target=lambda: results.setdefault("slow", h.query("tenant-a", lease_a)))
        t1.start()
        self.assertTrue(wait_for(lambda: b.inflight == 1))  # the slow query is at the backend
        t2 = threading.Thread(target=lambda: results.setdefault("queued", h.query("tenant-a", lease_a)))
        t2.start()
        self.assertTrue(wait_for(lambda: slot.inflight == 2))  # the second one is queued in the router
        st, body, _ = h.call("POST", "/v1/tenants/tenant-a/release", token=lease_a)
        self.assertEqual((st, body["slot"]), (200, "quarantined"))
        st, body, _ = h.claim("tenant-b")
        self.assertEqual(st, 503, body)  # slot is not reassignable while A's requests are pending
        t1.join(10)
        t2.join(10)
        self.assertEqual(results["slow"][0], 200)
        self.assertEqual(results["slow"][1]["tenant"], "tenant-a")  # A's own data, A's own binding
        self.assertEqual(results["queued"][0], 401, results["queued"])  # dropped: never sent anywhere
        self.assertEqual(len([p for p in b.paths("POST") if p == "/v1/sql"]), 1)
        self.assertTrue(wait_for(lambda: slot.inflight == 0))
        b.query_delay = 0
        self.recover(h.router)
        st, body, _ = h.claim("tenant-b")
        self.assertEqual(st, 200, body)
        st, q, _ = h.query("tenant-b", body["lease_token"])
        self.assertEqual((st, q["tenant"]), (200, "tenant-b"))
        self.assertEqual(h.query("tenant-a", lease_a)[0], 401)

    def test_shutdown_does_not_hang_on_stuck_proxy_worker(self):
        (b,) = self.backends(1)
        r = router.build_router(make_config([b], proxy_workers=1, connect_timeout_s=0.1, read_timeout_s=0.3))
        r.start(reaper=False)
        self.addCleanup(r.stop)
        token = r.claim("tenant-a", "v1")["lease_token"]
        entered, unblock = threading.Event(), threading.Event()
        self.addCleanup(unblock.set)
        orig = r.client.request

        def request(backend, method, path, *a, **k):
            if path == "/v1/sql":
                entered.set()
                unblock.wait(30)  # a stuck backend call (ignores the configured timeouts)
            return orig(backend, method, path, *a, **k)

        r.client.request = request
        lease1 = r.acquire("tenant-a", token)
        stuck = r.submit_proxy(lease1, r.forward, lease1, "POST", "/v1/sql", {"query": "SELECT 1"})
        self.assertTrue(entered.wait(5))
        lease2 = r.acquire("tenant-a", token)
        queued = r.submit_proxy(lease2, r.forward, lease2, "POST", "/v1/sql", {"query": "SELECT 2"})
        self.assertEqual(r._slots[0].inflight, 2)
        t0 = time.monotonic()
        stopper = threading.Thread(target=r.stop, daemon=True)
        stopper.start()
        stopper.join(10)
        self.assertFalse(stopper.is_alive(), "stop() hung on a stuck proxy worker")
        self.assertLess(time.monotonic() - t0, 5)
        self.assertTrue(queued.cancelled())
        self.assertEqual(r._slots[0].inflight, 1)  # the cancelled job's lease was finished
        with self.assertRaises(router.RouterError) as cm:  # no new proxy work after shutdown
            r.submit_proxy(r.acquire("tenant-a", token), r.forward, None)
        self.assertEqual(cm.exception.status, 503)
        unblock.set()
        with contextlib.suppress(router.RouterError):
            stuck.result(5)
        self.assertTrue(wait_for(lambda: r._slots[0].inflight == 0))


# ----------------------------------------------------------- Codex Pass 6 findings
def _reachable(root, limit=500_000) -> list:
    """Objects reachable from `root` (closure cells included; modules, classes and function globals
    skipped), to prove that no plaintext token survives anywhere behind an app."""
    import gc
    import types

    seen, out, stack = set(), [], [root]
    while stack and len(seen) < limit:
        o = stack.pop()
        if id(o) in seen or isinstance(o, (types.ModuleType, type)):
            continue
        seen.add(id(o))
        out.append(o)
        if isinstance(o, types.FunctionType):
            refs = [o.__defaults__, o.__kwdefaults__, o.__dict__]
            for cell in o.__closure__ or ():
                with contextlib.suppress(ValueError):  # empty cell
                    refs.append(cell.cell_contents)
        else:
            refs = list(gc.get_referents(o))
            with contextlib.suppress(Exception):
                d = object.__getattribute__(o, "__dict__")
                if isinstance(d, dict):
                    refs.append(d)
        stack.extend(r for r in refs if r is not None)
    return out


class TestListenTransport(unittest.TestCase):
    """Pass 6 [P2]: no non-loopback listener without TLS (router or explicit TLS proxy)."""

    URL = ("http://127.0.0.1:1",)

    def build(self, **kw):
        cfg = make_config(self.URL, **kw)
        return router.Router(cfg, router.StaticDriver(cfg.backends))

    def test_is_loopback_host(self):
        for host in ("127.0.0.1", "::1", "[::1]", "localhost", "LOCALHOST", " localhost ", "0:0:0:0:0:0:0:1"):
            with self.subTest(host=host):
                self.assertTrue(router.is_loopback_host(host))
        for host in ("0.0.0.0", "::", "[::]", "10.0.0.5", "192.168.1.2", "127.0.0.2", "::ffff:127.0.0.1",
                     "example.com", "localhost.example.com", "", None, 127):
            with self.subTest(host=host):
                self.assertFalse(router.is_loopback_host(host))

    def test_non_loopback_without_tls_is_refused(self):
        for host in ("0.0.0.0", "::", "10.0.0.5", "router.internal", "127.0.0.2"):
            with self.subTest(host=host), self.assertRaises(ValueError) as cm:
                self.build(listen_host=host, admin_token=ADMIN)
            msg = str(cm.exception)
            self.assertIn("plaintext", msg)
            self.assertIn("ROUTER_BEHIND_TLS_PROXY", msg)
            self.assertIn("ROUTER_SSL_CERTFILE", msg)
            for secret in (CLAIM, ADMIN):
                self.assertNotIn(secret, msg)

    def test_loopback_tls_or_proxy_opt_in_is_allowed(self):
        for host in ("127.0.0.1", "::1", "localhost"):
            self.build(listen_host=host)
        self.build(listen_host="0.0.0.0", behind_tls_proxy=True)
        self.build(listen_host="0.0.0.0", ssl_certfile="/etc/router/cert.pem", ssl_keyfile="/etc/router/key.pem")

    def test_tls_cert_and_key_must_be_set_together(self):
        for kw in ({"ssl_certfile": "/c.pem"}, {"ssl_keyfile": "/k.pem"}):
            for host in ("0.0.0.0", "127.0.0.1"):
                with self.subTest(kw=kw, host=host), self.assertRaises(ValueError) as cm:
                    self.build(listen_host=host, **kw)
                self.assertIn("together", str(cm.exception))
        with self.assertRaises(ValueError):  # a lone cert file is not TLS
            self.build(listen_host="0.0.0.0", ssl_certfile="/c.pem")

    def test_from_env(self):
        base = {"ROUTER_BACKENDS": self.URL[0], "ROUTER_CLAIM_TOKEN": CLAIM, "ROUTER_HOST": "0.0.0.0"}
        with self.assertRaises(ValueError):
            router.build_router(router.RouterConfig.from_env(base))
        c = router.RouterConfig.from_env({**base, "ROUTER_BEHIND_TLS_PROXY": "1"})
        self.assertTrue(c.behind_tls_proxy)
        router.build_router(c)
        c = router.RouterConfig.from_env({**base, "ROUTER_SSL_CERTFILE": " /c.pem ", "ROUTER_SSL_KEYFILE": "/k.pem"})
        self.assertEqual((c.ssl_certfile, c.ssl_keyfile), ("/c.pem", "/k.pem"))
        router.build_router(c)
        d = router.RouterConfig.from_env({})
        self.assertEqual((d.listen_host, d.behind_tls_proxy, d.ssl_certfile, d.ssl_keyfile),
                         ("127.0.0.1", False, None, None))
        router.build_router(router.RouterConfig.from_env({**base, "ROUTER_HOST": "127.0.0.1"}))


class TestRouterConfigValidation(unittest.TestCase):
    """Pass 6 [P3]: numeric validation lives in RouterConfig.__post_init__, not only in from_env."""

    def test_direct_construction_rejects_invalid_numbers(self):
        nan, inf = float("nan"), float("inf")
        cases = {
            "idle_ttl_s": (nan, inf, -inf, 0, -1, "5", None, True),
            "drain_timeout_s": (nan, inf, -0.1),
            "reaper_interval_s": (nan, 0, 0.0, -inf),
            "connect_timeout_s": (nan, 0, -1),
            "read_timeout_s": (inf, 0),
            "health_timeout_s": (nan, 0),
            "start_timeout_s": (nan, 0),
            "health_poll_interval_s": (nan, 0),
            "quarantine_retry_s": (nan, 0),
            "podman_timeout_s": (nan, 0.5),
            "unhealthy_threshold": (0, -1, 1.5, nan, True, "2"),
            "max_body_bytes": (0, -1, 1.0),
            "max_response_bytes": (0, inf),
            "max_backend_failures": (0, nan),
            "max_inflight_per_slot": (0, -3),
            "proxy_workers": (0, 2.5),
            "recycle_workers": (0, False),
            "podman_pool_size": (0,),
            "podman_base_port": (0, -1),
        }
        self.assertEqual(set(cases), set(router._NUMERIC_FIELDS))  # every numeric field is covered
        for name, values in cases.items():
            for v in values:
                with self.subTest(field=name, value=v), self.assertRaises(ValueError) as cm:
                    router.RouterConfig(**{name: v})
                self.assertIn(name, str(cm.exception))
        with self.assertRaises(ValueError) as cm:
            router.RouterConfig(read_timeout_s=nan)
        self.assertIn("finite", str(cm.exception))
        with self.assertRaises(ValueError):  # dataclasses.replace re-runs __post_init__
            dataclasses.replace(router.RouterConfig(), proxy_workers=0)
        with self.assertRaises(ValueError):  # and so does the harness path
            make_config((), connect_timeout_s=nan)

    def test_valid_values_accepted(self):
        router.RouterConfig()  # defaults
        c = router.RouterConfig(idle_ttl_s=5, drain_timeout_s=0, health_poll_interval_s=0.001,
                                unhealthy_threshold=1, podman_timeout_s=1, max_body_bytes=1)
        self.assertEqual((c.idle_ttl_s, c.drain_timeout_s, c.unhealthy_threshold), (5, 0, 1))
        self.assertEqual(router.RouterConfig.from_env({"ROUTER_DRAIN_TIMEOUT_S": "0"}).drain_timeout_s, 0.0)
        with self.assertRaises(ValueError) as cm:  # from_env errors still name the env var
            router.RouterConfig.from_env({"ROUTER_PROXY_WORKERS": "0"})
        self.assertIn("ROUTER_PROXY_WORKERS", str(cm.exception))

    def test_oversized_integers_in_float_fields_rejected(self):
        # Pass 7 [P3]: 10**1000 is an int, so isfinite() never saw it; float() overflows instead.
        for name, (_, kind, _) in router._NUMERIC_FIELDS.items():
            if kind is float:
                with self.subTest(field=name), self.assertRaises(ValueError) as cm:
                    router.RouterConfig(**{name: 10 ** 1000})
                self.assertIn("finite", str(cm.exception))
                self.assertIn(name, str(cm.exception))
        self.assertEqual(router.RouterConfig(drain_timeout_s=10 ** 6).drain_timeout_s, 10 ** 6)  # big but finite

    def test_bool_fields_must_be_real_bools(self):
        # Pass 7 [P2]: behind_tls_proxy="false" is truthy and used to unlock a plaintext 0.0.0.0 listener.
        for name in ("behind_tls_proxy", "allow_reuse", "allow_unauthenticated_claim", "podman_cleanup"):
            for v in ("false", "true", "0", 1, 0, None, 1.0, object()):
                with self.subTest(field=name, value=v), self.assertRaises(ValueError) as cm:
                    router.RouterConfig(**{name: v})
                self.assertIn(name, str(cm.exception))
        with self.assertRaises(ValueError):
            make_config(("http://127.0.0.1:1",), listen_host="0.0.0.0", behind_tls_proxy="false")
        for v in (True, False):
            router.RouterConfig(behind_tls_proxy=v, allow_reuse=v, allow_unauthenticated_claim=v, podman_cleanup=v)

    def test_tls_paths_must_be_strings(self):
        for name in ("ssl_certfile", "ssl_keyfile"):
            for v in (1, True, b"/c.pem", object(), ["/c.pem"]):
                with self.subTest(field=name, value=v), self.assertRaises(ValueError) as cm:
                    router.RouterConfig(**{name: v})
                self.assertIn(name, str(cm.exception))
        with self.assertRaises(ValueError):  # truthy non-strings never count as "TLS configured"
            make_config(("http://127.0.0.1:1",), listen_host="0.0.0.0", ssl_certfile=1, ssl_keyfile=True)
        router.RouterConfig(ssl_certfile="/c.pem", ssl_keyfile="/k.pem")
        router.RouterConfig(ssl_certfile=None, ssl_keyfile=None)

    def test_transport_check_rejects_bypassed_construction(self):
        # check_listen_transport re-validates types even if a config skipped __post_init__.
        cfg = router.RouterConfig(listen_host="0.0.0.0", behind_tls_proxy=True)
        object.__setattr__(cfg, "behind_tls_proxy", "false")
        with self.assertRaises(ValueError):
            router.check_listen_transport(cfg)
        cfg = router.RouterConfig(listen_host="0.0.0.0", ssl_certfile="/c.pem", ssl_keyfile="/k.pem")
        object.__setattr__(cfg, "ssl_certfile", 1)
        with self.assertRaises(ValueError):
            router.check_listen_transport(cfg)

    def test_transport_check_rejects_every_mutated_bool_field(self):
        # Pass 8 [P2]: all four switches are re-validated, not only behind_tls_proxy.
        for name in ("behind_tls_proxy", "allow_reuse", "allow_unauthenticated_claim", "podman_cleanup"):
            for v in ("false", 1, None):
                with self.subTest(field=name, value=v):
                    cfg = router.RouterConfig(listen_host="0.0.0.0", behind_tls_proxy=True)
                    router.check_listen_transport(cfg)  # valid before the mutation
                    object.__setattr__(cfg, name, v)
                    with self.assertRaises(ValueError) as cm:
                        router.check_listen_transport(cfg)
                    self.assertIn(name, str(cm.exception))


class TestStartRollback(unittest.TestCase):
    """Pass 7 [P3]: a failed Router.start() / PodmanDriver.start() leaks no containers or executors."""

    def test_partial_podman_start_removes_started_containers(self):
        for cleanup in (True, False):  # a failed start cleans up even with podman_cleanup=False
            with self.subTest(podman_cleanup=cleanup):
                runner = FakePodman()
                foreign = runner.add("tenant-pool-2", {"app": "someone-else"})
                drv = router.PodmanDriver(podman_config(podman_pool_size=3, podman_cleanup=cleanup), runner=runner)
                with self.assertRaises(router.ForeignContainerError):
                    drv.start()
                self.assertEqual(list(runner.containers), ["tenant-pool-2"])  # slots 0 and 1 removed
                self.assertEqual(runner.containers["tenant-pool-2"]["id"], foreign)  # foreign one untouched
                self.assertEqual(len([c for c in runner.calls if c[1] == "run"]), 2)
                self.assertEqual(len([c for c in runner.calls if c[1] == "rm"]), 2)

    def test_interrupted_podman_start_removes_current_slot(self):
        # Pass 8 [P3]: a BaseException in _start(i) after `podman run` for slot i must not leak slot i.
        runner = FakePodman()
        drv = router.PodmanDriver(podman_config(podman_pool_size=3, podman_cleanup=False), runner=runner)
        real_start = drv._start

        def interrupted(i):
            b = real_start(i)  # container i now exists
            if i == 1:
                raise KeyboardInterrupt
            return b

        drv._start = interrupted
        with self.assertRaises(KeyboardInterrupt):
            drv.start()
        self.assertEqual(runner.containers, {})  # slots 0 and 1 both removed
        self.assertEqual(len([c for c in runner.calls if c[1] == "run"]), 2)
        self.assertEqual(len([c for c in runner.calls if c[1] == "rm"]), 2)

    def test_router_start_failure_after_podman_start_cleans_up_without_podman_cleanup(self):
        # Pass 8 [P3]: rollback uses driver.shutdown(force=True), so podman_cleanup=False cannot leak.
        from unittest import mock
        runner = FakePodman()
        cfg = podman_config(podman_pool_size=2, podman_cleanup=False)
        r = router.Router(cfg, router.PodmanDriver(cfg, runner=runner))
        with mock.patch.object(router, "Slot", side_effect=RuntimeError("slot")), self.assertRaises(RuntimeError):
            r.start(wait=False, reaper=False)
        self.assertEqual(len([c for c in runner.calls if c[1] == "run"]), 2)
        self.assertEqual(runner.containers, {})
        self.assertFalse(r._started)
        # A normal shutdown still honors podman_cleanup=False.
        runner.add("tenant-pool-0", runner.owned_labels(0))
        r.driver.shutdown()
        self.assertEqual(list(runner.containers), ["tenant-pool-0"])

    def test_router_start_rolls_back_on_driver_failure(self):
        runner = FakePodman()
        runner.add("tenant-pool-1", {"app": "someone-else"})
        r = router.Router(podman_config(), router.PodmanDriver(podman_config(), runner=runner))
        with self.assertRaises(router.ForeignContainerError):
            r.start(reaper=False)
        self.assertEqual(list(runner.containers), ["tenant-pool-1"])
        self.assertFalse(r._started)
        self.assertIsNone(r._executor)
        self.assertIsNone(r.proxy_executor)
        self.assertEqual(r._slots, [])
        self.assertIsNone(r._reaper)

    def test_router_start_shuts_down_executors_and_can_retry(self):
        cfg = make_config(("http://127.0.0.1:1",))
        seen, events = [], []

        class FlakyDriver(RecordingDriver):
            fail = True

            def start(self_inner):
                seen.append((r._executor, r.proxy_executor))
                if self_inner.fail:
                    self_inner.fail = False
                    raise RuntimeError("boom")
                return super().start()

        r = router.Router(cfg, FlakyDriver(cfg.backends, events))
        with self.assertRaises(RuntimeError):
            r.start(wait=False, reaper=False)
        for ex in seen[0]:
            self.assertTrue(ex._shutdown)  # both executors were shut down, not leaked
        self.assertEqual(events, ["shutdown"])
        self.assertFalse(r._started)
        r.start(wait=False, reaper=False)  # retry works after rollback
        self.addCleanup(r.stop)
        self.assertTrue(r._started)
        self.assertEqual(len(r._slots), 1)
        self.assertIsNot(r._executor, seen[0][0])

    def test_failure_after_driver_start_calls_driver_shutdown(self):
        from unittest import mock
        cfg = make_config(("http://127.0.0.1:1",))
        events: list = []
        r = router.Router(cfg, RecordingDriver(cfg.backends, events))
        with mock.patch.object(router, "Slot", side_effect=RuntimeError("slot")), self.assertRaises(RuntimeError):
            r.start(wait=False, reaper=False)
        self.assertEqual(events, ["shutdown"])
        self.assertFalse(r._started)
        self.assertIsNone(r._executor)


class TestCreateAppSecrets(RouterTestCase):
    """Pass 6 [P3]: create_app(config=...) keeps no plaintext token reachable from the app/lifespan."""

    def test_create_app_with_config_retains_no_plaintext_tokens(self):
        import asyncio
        import types

        (b,) = self.backends(1)
        admin, control, scoped = ("adm-PASS6-" + "a" * 30, "ctl-PASS6-" + "b" * 30, "map-PASS6-" + "c" * 30)
        cfg = make_config([b], admin_token=admin, claim_token=control, claim_tokens={scoped: ["acme"]})
        app = router.create_app(config=cfg)
        objs = _reachable(app)
        lifespans = [o for o in objs if isinstance(o, types.FunctionType) and o.__name__ == "lifespan"]
        self.assertTrue(lifespans, "lifespan closure not found")
        for fn in lifespans:
            self.assertNotIn("config", fn.__code__.co_freevars)
        self.assertFalse(any(o is cfg for o in objs), "the caller's RouterConfig is reachable from the app")
        leaked = [o for o in objs if isinstance(o, str) and any(s in o for s in (admin, control, scoped))]
        self.assertEqual(leaked, [])
        routers = [o for o in objs if isinstance(o, router.Router)]
        self.assertEqual(len(routers), 1)
        r = routers[0]
        r.check_admin(admin)  # auth still works from the digests
        self.assertEqual(r.claim_scope(scoped), frozenset({"acme"}))

        async def run_lifespan():
            async with app.router.lifespan_context(app):
                self.assertIs(app.state.router, r)
                self.assertEqual(r.slot_states(), ["free"])

        asyncio.run(run_lifespan())

    def test_create_app_with_invalid_config_fails_at_creation(self):
        with self.assertRaises(ValueError):
            router.create_app(config=make_config(("http://127.0.0.1:1",), admin_token="short"))


class TestE2ESetupCheck(unittest.TestCase):
    """Pass 6 [P3]: the E2E refuses a static driver with ROUTER_ALLOW_REUSE=0 (backends retire)."""

    def test_setup_problem(self):
        import test_router_e2e

        problem = test_router_e2e.setup_problem({"driver": "static", "allow_reuse": False})
        self.assertIsNotNone(problem)
        self.assertIn("ROUTER_DRIVER=podman", problem)
        self.assertIn("ROUTER_ALLOW_REUSE=1", problem)
        self.assertIsNotNone(test_router_e2e.setup_problem({"driver": "static"}))
        self.assertIsNone(test_router_e2e.setup_problem({"driver": "static", "allow_reuse": True}))
        self.assertIsNone(test_router_e2e.setup_problem({"driver": "podman", "allow_reuse": False}))
        self.assertIsNone(test_router_e2e.setup_problem({"driver": "podman", "allow_reuse": True}))


class TestReaperShutdownAndLocking(RouterTestCase):
    """Pass 6 [P3]: a stopping reaper exits promptly, stop() waits for it before driver cleanup, and the
    health-failure threshold quarantines under the same lock acquisition as the count."""

    def test_reap_once_stops_probing_when_shutdown_begins(self):
        bs = self.backends(3)
        r = router.build_router(make_config(bs))
        r.start(reaper=False)
        self.addCleanup(r.stop)
        probed, orig = [], r._health

        def health(backend):
            probed.append(backend)
            r._stop.set()  # shutdown begins while the first probe runs
            return orig(backend)

        r._health = health
        res = r.reap_once()
        self.assertEqual(len(probed), 1)
        self.assertEqual((res["probed"], res["quarantined"]), (1, 0))
        self.assertEqual(r.reap_once(), {"reaped": 0, "probed": 0, "quarantined": 0, "retried": 0})
        self.assertEqual(len(probed), 1)

    def test_stop_waits_for_reaper_before_driver_cleanup(self):
        bs = self.backends(3)
        events = []
        cfg = make_config(bs, reaper_interval_s=0.05)
        r = router.Router(cfg, RecordingDriver(cfg.backends, events))
        active, entered, proceed = threading.Event(), threading.Event(), threading.Event()
        self.addCleanup(proceed.set)
        probes, orig = [], r._health

        def health(backend):
            if not active.is_set():  # bring-up probes during start()
                return orig(backend)
            probes.append(backend)
            if len(probes) == 1:
                entered.set()
                proceed.wait(5)  # a slow reaper probe
            events.append("probe-end")
            return orig(backend)

        r._health = health
        r.start()
        active.set()
        self.assertTrue(entered.wait(5))
        stopper = threading.Thread(target=r.stop)
        stopper.start()
        time.sleep(0.3)
        self.assertTrue(stopper.is_alive(), "stop() did not wait for the running reaper")
        self.assertNotIn("shutdown", events)
        proceed.set()
        stopper.join(10)
        self.assertFalse(stopper.is_alive())
        self.assertFalse(r.reaper_alive)
        self.assertEqual(len(probes), 1)  # the other two slots were never probed after stop began
        self.assertEqual(events, ["probe-end", "shutdown"])

    def test_health_threshold_quarantines_under_the_same_lock(self):
        (b,) = self.backends(1)
        r = router.build_router(make_config([b], unhealthy_threshold=1))
        r.start(reaper=False)
        self.addCleanup(r.stop)
        token = r.claim("tenant-a", "v1")["lease_token"]
        b.health_fail = True
        seen, test_thread = [], threading.current_thread()
        orig_locked, orig_quarantine = r._quarantine_locked, r._quarantine

        def spy_locked(slot, gen, reason, immediate=True):
            held = not r._cond.acquire(blocking=False)
            if not held:
                r._cond.release()
            seen.append((held, slot.health_failures, slot.state))
            return orig_locked(slot, gen, reason, immediate)

        def no_second_acquisition(*a, **kw):
            if threading.current_thread() is test_thread:  # the reaper pass itself
                raise AssertionError("health quarantine must not re-acquire the lock via _quarantine()")
            return orig_quarantine(*a, **kw)  # background recovery may use it

        r._quarantine_locked = spy_locked
        r._quarantine = no_second_acquisition
        res = r.reap_once()
        self.assertEqual(res["quarantined"], 1)
        self.assertEqual(seen[0], (True, 1, router.SlotState.BOUND))  # counted and revoked atomically
        with self.assertRaises(router.RouterError) as cm:  # lease revoked as soon as reap_once returns
            r.authorize("tenant-a", token)
        self.assertEqual(cm.exception.status, 401)


if __name__ == "__main__":
    unittest.main(verbosity=2)
