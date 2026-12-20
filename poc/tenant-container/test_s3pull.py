#!/usr/bin/env python3
"""Unit tests for s3pull.py. Python 3 standard library only (unittest + an in-process fake S3).

    python3 -m unittest poc/tenant-container/test_s3pull.py      # from the repo root
    python3 -m unittest -v test_s3pull                           # from poc/tenant-container
"""
from __future__ import annotations

import hashlib
import http.server
import json
import os
import shutil
import socketserver
import stat
import sys
import tempfile
import threading
import time
import unittest
from collections import namedtuple
from pathlib import Path
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import s3pull  # noqa: E402

ACCESS_KEY = "AKIDFAKEFORTESTS"
SECRET_KEY = "fake-secret-for-unit-tests-only-0123456789"  # not a real credential
TENANT, VERSION, BUCKET, PREFIX = "tenant-t", "v1", "snaps", "snapshots"


# ------------------------------------------------------------------- fake S3
class FakeS3:
    """Path-style object store: objects[path] = bytes. Per-path behaviours simulate failures."""

    def __init__(self):
        self.objects: dict[str, bytes] = {}
        self.behaviors: dict[str, dict] = {}
        self.requests: list[tuple[str, str]] = []
        self.put_headers: list[tuple[str, str | None]] = []  # (path, If-None-Match) per PUT
        self.bad_signatures = 0
        self.lock = threading.Lock()


def make_handler(store: FakeS3):
    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.0"  # one request per connection; allows close-delimited bodies

        def log_message(self, *args):  # keep test output clean
            pass

        def _signature_ok(self) -> bool:
            auth = self.headers.get("Authorization", "")
            try:
                cred = auth.split("Credential=")[1].split(",")[0]
                signed = auth.split("SignedHeaders=")[1].split(",")[0].split(";")
            except IndexError:
                return False
            key, date, region, service, _ = cred.split("/")
            hdrs = {h: self.headers.get(h, "") for h in signed}
            expected = s3pull.sign(self.command, self.path, None, hdrs, self.headers.get("x-amz-content-sha256", ""),
                                   ACCESS_KEY, SECRET_KEY, region, service, self.headers.get("x-amz-date", ""))
            return key == ACCESS_KEY and service == "s3" and auth == expected and "host" in signed

        def _send(self, status, body=b"", headers=None, length=True):
            self.send_response(status)
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            if length:
                self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def _trickle(self, pieces, gap=0.03):
            try:
                for p in pieces:
                    self.wfile.write(p)
                    self.wfile.flush()
                    time.sleep(gap)
            except OSError:  # the client gave up (deadline): stop quietly
                pass
            self.close_connection = True

        def do_GET(self):
            with store.lock:
                store.requests.append((self.command, self.path))
                beh = store.behaviors.get(self.path, {})
                if beh.get("fail_times", 0) > 0:
                    beh["fail_times"] -= 1
                    fail = beh.get("fail_status", 503)
                else:
                    fail = None
            if not self._signature_ok():
                store.bad_signatures += 1
                return self._send(403, b"<Error><Code>SignatureDoesNotMatch</Code></Error>")
            if fail:
                return self._send(fail, b"<Error><Code>SlowDown</Code></Error>")
            if beh.get("delay"):
                time.sleep(beh["delay"])
            if beh.get("trickle_headers"):  # slow-loris status line + endless header lines
                return self._trickle([b"HTTP/1.0 200 OK\r\n"] + [b"X-Pad: a\r\n"] * 400)
            if beh.get("trickle"):  # correct headers, then the body one byte at a time
                body = store.objects[self.path]
                head = f"HTTP/1.0 200 OK\r\nContent-Length: {len(body)}\r\n\r\n".encode()
                return self._trickle([head] + [body[i:i + 1] for i in range(len(body))])
            if beh.get("status"):
                return self._send(beh["status"], b"<Error><Code>AccessDenied</Code></Error>",
                                  {"Location": "http://169.254.169.254/latest/meta-data/"})
            if self.path not in store.objects:
                return self._send(404, b"<Error><Code>NoSuchKey</Code></Error>")
            body = store.objects[self.path]
            if "content_length" in beh:
                return self._send(200, body, {"Content-Length": str(beh["content_length"])}, length=False)
            self._send(200, body, length=not beh.get("no_length"))

        do_HEAD = do_GET

        def do_PUT(self):  # used by upload_snapshot.py tests
            body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
            with store.lock:
                store.requests.append((self.command, self.path))
            if not self._signature_ok() or hashlib.sha256(body).hexdigest() != self.headers.get("x-amz-content-sha256"):
                store.bad_signatures += 1
                return self._send(403, b"<Error><Code>SignatureDoesNotMatch</Code></Error>")
            with store.lock:  # check-and-write under one lock, like a real store's conditional create
                store.put_headers.append((self.path, self.headers.get("If-None-Match")))
                if self.headers.get("If-None-Match") == "*" and self.path in store.objects:
                    created = False
                else:
                    store.objects[self.path] = body
                    created = True
            if not created:
                return self._send(412, b"<Error><Code>PreconditionFailed</Code></Error>")
            if store.behaviors.get(self.path, {}).get("put_conflict"):  # concurrent conditional write
                return self._send(409, b"<Error><Code>ConditionalRequestConflict</Code></Error>")
            self._send(200)

    return Handler


class ThreadingServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True


def manifest_for(files: dict[str, bytes], tenant=TENANT, version=VERSION, **overrides) -> dict:
    m = {
        "tenant_id": tenant,
        "snapshot_version": version,
        "seq": 1,
        "counts": {"nodes": 3},
        "files": {
            key: {"name": name, "bytes": len(files[name]), "sha256": hashlib.sha256(files[name]).hexdigest()}
            for key, name in s3pull.DATA_FILES.items()
        },
    }
    m.update(overrides)
    return m


class Base(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.store = FakeS3()
        cls.server = ThreadingServer(("127.0.0.1", 0), make_handler(cls.store))
        cls.port = cls.server.server_address[1]
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        self.store.objects.clear()
        self.store.behaviors.clear()
        self.store.requests.clear()
        self.store.put_headers.clear()
        self.store.bad_signatures = 0
        self.tmp = Path(tempfile.mkdtemp(prefix="s3pull-test-"))
        self.cache = self.tmp / "cache"
        self.cache.mkdir()
        self.env = {
            "S3_ENDPOINT": f"http://127.0.0.1:{self.port}",
            "S3_ALLOW_HTTP": "1",
            "S3_ALLOW_PRIVATE_ENDPOINT": "1",
            "S3_BUCKET": BUCKET,
            "S3_PREFIX": PREFIX,
            "AWS_ACCESS_KEY_ID": ACCESS_KEY,
            "AWS_SECRET_ACCESS_KEY": SECRET_KEY,
            "S3_READ_TIMEOUT": "2",
            "S3_CONNECT_TIMEOUT": "2",
        }
        patcher = mock.patch.object(s3pull, "RETRY_BACKOFF_S", (0.01, 0.01))
        patcher.start()
        self.addCleanup(patcher.stop)
        self.files = {
            "graph.lbdb": os.urandom(3000),
            "nodes.parquet": os.urandom(1500),
            "edges.parquet": os.urandom(2500),
            "history.parquet": os.urandom(700),
        }

    def tearDown(self):
        for dirpath, dirnames, _ in os.walk(self.tmp):
            for d in dirnames:
                p = os.path.join(dirpath, d)
                if not os.path.islink(p):
                    os.chmod(p, 0o700)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def path(self, name, tenant=TENANT, version=VERSION):
        return f"/{BUCKET}/{PREFIX}/{tenant}/{version}/{name}"

    def publish(self, tenant=TENANT, version=VERSION, files=None, manifest=None, raw_manifest=None) -> bytes:
        files = files or self.files
        for name, data in files.items():
            self.store.objects[self.path(name, tenant, version)] = data
        raw = raw_manifest if raw_manifest is not None else json.dumps(
            manifest if manifest is not None else manifest_for(files, tenant, version)).encode()
        self.store.objects[self.path("manifest.json", tenant, version)] = raw
        return raw

    def cfg(self, **env):
        return s3pull.S3Config.from_env({**self.env, **env})

    def pull(self, cfg=None, tenant=TENANT, version=VERSION, sha=None, **kw):
        return s3pull.pull_snapshot(cfg or self.cfg(), self.cache, tenant, version, sha, **kw)

    def assertPullError(self, status, fn, *args, **kw) -> s3pull.S3PullError:
        with self.assertRaises(s3pull.S3PullError) as cm:
            fn(*args, **kw)
        self.assertEqual(cm.exception.status, status, str(cm.exception))
        self.assertNotIn(SECRET_KEY, str(cm.exception))
        self.assertNotIn(ACCESS_KEY, str(cm.exception))
        return cm.exception

    def assertNoStaging(self):
        tdir = self.cache / TENANT
        leftovers = [p.name for p in tdir.iterdir() if ".part-" in p.name] if tdir.exists() else []
        self.assertEqual(leftovers, [], "staging dir left behind")


# ----------------------------------------------------------------- SigV4
class SigV4Tests(unittest.TestCase):
    def test_aws_test_suite_get_vanilla(self):
        """AWS SigV4 test suite vector 'get-vanilla'."""
        headers = {"Host": "example.amazonaws.com", "X-Amz-Date": "20150830T123600Z"}
        canon, signed = s3pull.canonical_request("GET", "/", None, headers, s3pull.EMPTY_SHA256)
        self.assertEqual(canon, "GET\n/\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\n"
                                "host;x-amz-date\n" + s3pull.EMPTY_SHA256)
        self.assertEqual(signed, "host;x-amz-date")
        self.assertEqual(hashlib.sha256(canon.encode()).hexdigest(),
                         "bb579772317eb040ac9ed261061d46c1f17a8133879d6129b6e1c25292927e63")
        auth = s3pull.sign("GET", "/", None, headers, s3pull.EMPTY_SHA256, "AKIDEXAMPLE",
                           "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", "us-east-1", "service", "20150830T123600Z")
        self.assertEqual(auth, "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, "
                               "SignedHeaders=host;x-amz-date, "
                               "Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31")

    def test_aws_s3_get_object_example(self):
        """S3 'GET Object' example from the AWS SigV4 header-auth documentation."""
        headers = {"Host": "examplebucket.s3.amazonaws.com", "Range": "bytes=0-9",
                   "x-amz-content-sha256": s3pull.EMPTY_SHA256, "x-amz-date": "20130524T000000Z"}
        canon, _ = s3pull.canonical_request("GET", "/test.txt", None, headers, s3pull.EMPTY_SHA256)
        self.assertEqual(hashlib.sha256(canon.encode()).hexdigest(),
                         "7344ae5b7ee6c3e7e6b0fe0640412a37625d1fbfff95c48bbb2dc43964946972")
        auth = s3pull.sign("GET", "/test.txt", None, headers, s3pull.EMPTY_SHA256, "AKIAIOSFODNN7EXAMPLE",
                           "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "us-east-1", "s3", "20130524T000000Z")
        self.assertTrue(auth.endswith(
            "SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, "
            "Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"), auth)

    def test_query_and_path_encoding(self):
        canon, _ = s3pull.canonical_request("GET", "/", {"b": "x y", "a": "1"},
                                            {"host": "h", "x-amz-date": "20200101T000000Z"}, s3pull.EMPTY_SHA256)
        self.assertEqual(canon.split("\n")[2], "a=1&b=x%20y")
        self.assertEqual(s3pull.canonical_query(None), "")
        self.assertEqual(s3pull.canonical_query({}), "")
        cfg = s3pull.S3Config(scheme="https", host="s3.example.test", port=443, bucket="b", prefix="p/q",
                              region="us-east-1", access_key=ACCESS_KEY, secret_key=SECRET_KEY)
        self.assertEqual(cfg.object_path("t", "v1", "graph.lbdb"), "/b/p/q/t/v1/graph.lbdb")
        self.assertEqual(cfg.host_header, "s3.example.test")
        self.assertNotIn(SECRET_KEY, repr(cfg))  # credentials are excluded from repr
        self.assertNotIn(ACCESS_KEY, repr(cfg))

    def test_query_sorted_by_encoded_form(self):
        """[P3] keys/values are URI-encoded BEFORE sorting: '{' (0x7B) sorts after 'z' raw, but its
        encoding '%7B' sorts before it; likewise a non-ASCII value vs an ASCII one."""
        self.assertEqual(s3pull.canonical_query({"z": "1", "{": "2"}), "%7B=2&z=1")
        self.assertEqual(s3pull.canonical_query([("k", "z"), ("k", "é")]), "k=%C3%A9&k=z")
        self.assertEqual(s3pull.canonical_query({"a b": "c/d", "a-b": "~"}), "a%20b=c%2Fd&a-b=~")

    def test_query_duplicate_keys_preserved(self):
        """[P3] a sequence of pairs keeps every repeated key, ordered by encoded value (AWS test
        suite 'get-vanilla-query-order-value': Param1=value2&Param1=value1)."""
        q = [("Param1", "value2"), ("Param1", "value1")]
        self.assertEqual(s3pull.canonical_query(q), "Param1=value1&Param1=value2")
        self.assertEqual(s3pull.canonical_query([("k", "2"), ("a", "x"), ("k", "1"), ("k", "1")]),
                         "a=x&k=1&k=1&k=2")
        headers = {"host": "example.amazonaws.com", "x-amz-date": "20150830T123600Z"}
        canon, _ = s3pull.canonical_request("GET", "/", q, headers, s3pull.EMPTY_SHA256)
        self.assertEqual(canon.split("\n")[2], "Param1=value1&Param1=value2")
        # same pairs in another order sign identically
        a = s3pull.sign("GET", "/", q, headers, s3pull.EMPTY_SHA256, "AK", "SK", "us-east-1", "s3",
                        "20150830T123600Z")
        b = s3pull.sign("GET", "/", list(reversed(q)), headers, s3pull.EMPTY_SHA256, "AK", "SK",
                        "us-east-1", "s3", "20150830T123600Z")
        self.assertEqual(a, b)


# --------------------------------------------------------- endpoint / config
class ConfigTests(unittest.TestCase):
    base = {"S3_BUCKET": BUCKET, "AWS_ACCESS_KEY_ID": ACCESS_KEY, "AWS_SECRET_ACCESS_KEY": SECRET_KEY}

    def cfg_error(self, **env) -> s3pull.S3PullError:
        with self.assertRaises(s3pull.S3PullError) as cm:
            s3pull.S3Config.from_env({**self.base, **env})
        self.assertEqual(cm.exception.status, 503, str(cm.exception))
        self.assertNotIn(SECRET_KEY, str(cm.exception))
        return cm.exception

    def test_http_requires_allow(self):
        self.cfg_error(S3_ENDPOINT="http://s3.example.test")
        cfg = s3pull.S3Config.from_env({**self.base, "S3_ENDPOINT": "http://s3.example.test", "S3_ALLOW_HTTP": "1"})
        self.assertEqual((cfg.scheme, cfg.port), ("http", 80))

    def test_rejects_userinfo_query_fragment_path_scheme(self):
        e = self.cfg_error(S3_ENDPOINT="https://user:hunter2@s3.example.test")
        self.assertNotIn("hunter2", str(e))
        self.cfg_error(S3_ENDPOINT="https://s3.example.test/?x=1")
        self.cfg_error(S3_ENDPOINT="https://s3.example.test#frag")
        self.cfg_error(S3_ENDPOINT="https://s3.example.test/bucket")
        self.cfg_error(S3_ENDPOINT="ftp://s3.example.test")
        self.cfg_error(S3_ENDPOINT="https://s3.example.test:notaport")
        self.cfg_error(S3_ENDPOINT="")

    def test_endpoint_url_alias_defaults_and_secret_files(self):
        with tempfile.NamedTemporaryFile("w", delete=False) as f:
            f.write(SECRET_KEY + "\n")
        self.addCleanup(os.unlink, f.name)
        env = {"S3_BUCKET": BUCKET, "AWS_ACCESS_KEY_ID": ACCESS_KEY, "AWS_SECRET_ACCESS_KEY_FILE": f.name,
               "S3_ENDPOINT_URL": "https://s3.example.test:9443/"}
        cfg = s3pull.S3Config.from_env(env)
        self.assertEqual((cfg.host, cfg.port, cfg.prefix, cfg.region), ("s3.example.test", 9443, "snapshots", "us-east-1"))
        self.assertEqual(cfg.secret_key, SECRET_KEY)
        self.assertEqual(cfg.host_header, "s3.example.test:9443")

    def test_missing_credentials_bucket_and_bad_values(self):
        with self.assertRaises(s3pull.S3PullError) as cm:
            s3pull.S3Config.from_env({"S3_ENDPOINT": "https://s3.example.test", "S3_BUCKET": BUCKET})
        self.assertEqual(cm.exception.status, 503)
        self.cfg_error(S3_ENDPOINT="https://s3.example.test", S3_BUCKET="Bad_Bucket")
        self.cfg_error(S3_ENDPOINT="https://s3.example.test", S3_PREFIX="a/../b")
        self.cfg_error(S3_ENDPOINT="https://s3.example.test", S3_MAX_FILE_BYTES="lots")
        self.cfg_error(S3_ENDPOINT="https://s3.example.test", S3_CA_FILE="/nonexistent/ca.pem")

    def test_private_and_metadata_endpoints_refused(self):
        for host in ("127.0.0.1", "10.1.2.3", "192.168.0.10", "169.254.169.254", "[::1]", "0.0.0.0", "100.64.0.1"):
            cfg = s3pull.S3Config.from_env({**self.base, "S3_ENDPOINT": f"https://{host}:9000"})
            with self.assertRaises(s3pull.S3PullError) as cm:
                s3pull.resolve_endpoint(cfg)
            self.assertEqual(cm.exception.status, 503, host)
        cfg = s3pull.S3Config.from_env({**self.base, "S3_ENDPOINT": "https://127.0.0.1:9000",
                                        "S3_ALLOW_PRIVATE_ENDPOINT": "1"})
        self.assertTrue(s3pull.resolve_endpoint(cfg))
        self.assertFalse(s3pull.ip_blocked(s3pull.ipaddress.ip_address("8.8.8.8")))
        self.assertTrue(s3pull.ip_blocked(s3pull.ipaddress.ip_address("::ffff:169.254.169.254")))


# ------------------------------------------------------------------- pulls
class PullTests(Base):
    def test_cold_pull_then_cache_hit(self):
        raw = self.publish()
        res = self.pull()
        final = self.cache / TENANT / VERSION
        self.assertEqual(res.path, final)
        t = res.telemetry
        self.assertFalse(t["cache_hit"])
        self.assertEqual(t["bytes"], sum(map(len, self.files.values())) + len(raw))
        self.assertEqual(t["files"], 5)
        self.assertEqual(t["manifest_sha256"], hashlib.sha256(raw).hexdigest())
        self.assertEqual(t["object"], f"s3://{BUCKET}/{PREFIX}/{TENANT}/{VERSION}/manifest.json")
        for name, data in self.files.items():
            self.assertEqual((final / name).read_bytes(), data)
            self.assertEqual(stat.S_IMODE(os.lstat(final / name).st_mode), 0o400)
        self.assertEqual((final / "manifest.json").read_bytes(), raw)
        self.assertEqual((final / ".verified").read_text().strip(), t["manifest_sha256"])
        self.assertEqual(stat.S_IMODE(os.lstat(final).st_mode), 0o700)
        self.assertEqual(self.store.bad_signatures, 0)
        self.assertNoStaging()

        n = len(self.store.requests)
        hit = self.pull()
        self.assertTrue(hit.telemetry["cache_hit"])
        self.assertEqual(hit.telemetry["manifest_sha256"], t["manifest_sha256"])
        self.assertEqual(len(self.store.requests), n, "a cache hit must not touch the network")
        hit = self.pull(sha=t["manifest_sha256"].upper())
        self.assertTrue(hit.telemetry["cache_hit"])

    def test_pinned_manifest_sha(self):
        raw = self.publish()
        self.assertPullError(422, self.pull, sha="0" * 64)
        self.assertFalse((self.cache / TENANT / VERSION).exists())
        self.assertNoStaging()
        res = self.pull(sha=hashlib.sha256(raw).hexdigest())
        self.assertFalse(res.telemetry["cache_hit"])
        self.assertPullError(400, self.pull, sha="not-a-sha")

    def test_cache_entry_with_other_manifest_is_refetched_or_409(self):
        self.publish()
        self.pull()
        # a pinned sha that differs from the cached manifest: not a hit
        self.assertPullError(409, self.pull, sha="1" * 64, allow_replace=False)
        self.assertTrue((self.cache / TENANT / VERSION / "graph.lbdb").exists())
        self.assertPullError(422, self.pull, sha="1" * 64, allow_replace=True)

    def test_corrupt_sha256(self):
        m = manifest_for(self.files)
        m["files"]["nodes"]["sha256"] = "f" * 64
        self.publish(manifest=m)
        e = self.assertPullError(422, self.pull)
        self.assertIn("nodes.parquet", str(e))
        self.assertFalse((self.cache / TENANT / VERSION).exists())
        self.assertNoStaging()

    def test_corrupt_bytes_same_size(self):
        self.publish()
        bad = bytearray(self.files["edges.parquet"])
        bad[0] ^= 0xFF
        self.store.objects[self.path("edges.parquet")] = bytes(bad)
        self.assertPullError(422, self.pull)
        self.assertNoStaging()

    def test_content_length_mismatch(self):
        m = manifest_for(self.files)
        m["files"]["history"]["bytes"] -= 1  # the object is 1 byte longer than declared
        self.publish(manifest=m)
        e = self.assertPullError(422, self.pull)
        self.assertIn("history.parquet", str(e))
        self.assertNoStaging()

    def test_oversize_body_without_content_length_is_aborted(self):
        m = manifest_for(self.files)
        m["files"]["graph"]["bytes"] = 100
        self.publish(manifest=m)
        self.store.behaviors[self.path("graph.lbdb")] = {"no_length": True}
        e = self.assertPullError(422, self.pull)
        self.assertIn("larger than manifest", str(e))
        self.assertNoStaging()

    def test_short_body_without_content_length(self):
        m = manifest_for(self.files)
        m["files"]["graph"]["bytes"] += 10
        self.publish(manifest=m)
        self.store.behaviors[self.path("graph.lbdb")] = {"no_length": True}
        self.assertPullError(422, self.pull)

    def test_truncated_transfer_is_retried_then_502(self):
        self.publish()
        n = len(self.files["nodes.parquet"])
        self.store.behaviors[self.path("nodes.parquet")] = {"content_length": n}
        self.store.objects[self.path("nodes.parquet")] = self.files["nodes.parquet"][: n - 10]
        self.assertPullError(502, self.pull)
        gets = [p for _, p in self.store.requests if p.endswith("nodes.parquet")]
        self.assertEqual(len(gets), 3)  # 1 + S3_RETRIES (2)
        self.assertNoStaging()

    def test_size_limits(self):
        self.publish()
        self.assertPullError(413, self.pull, self.cfg(S3_MAX_BUNDLE_BYTES=str(sum(map(len, self.files.values())) - 1)))
        self.assertPullError(413, self.pull, self.cfg(S3_MAX_FILE_BYTES="2999"))
        self.assertPullError(413, self.pull, self.cfg(S3_MAX_MANIFEST_BYTES="64"))
        self.store.behaviors[self.path("manifest.json")] = {"no_length": True}
        self.assertPullError(413, self.pull, self.cfg(S3_MAX_MANIFEST_BYTES="64"))
        # data files are never requested when the manifest is over a limit
        self.assertFalse(any(p.endswith(".lbdb") for _, p in self.store.requests))
        self.assertNoStaging()

    def test_not_enough_space(self):
        self.publish()
        usage = namedtuple("usage", "total used free")(10 << 30, 10 << 30, 1024)
        with mock.patch.object(s3pull.shutil, "disk_usage", return_value=usage):
            self.assertPullError(507, self.pull)
        self.assertNoStaging()

    def test_wrong_tenant_and_version_in_manifest(self):
        self.publish(manifest=manifest_for(self.files, tenant="tenant-other"))
        e = self.assertPullError(422, self.pull)
        self.assertIn("tenant_id", str(e))
        self.publish(manifest=manifest_for(self.files, version="v2"))
        e = self.assertPullError(422, self.pull)
        self.assertIn("snapshot_version", str(e))
        self.assertFalse((self.cache / TENANT / VERSION).exists())

    def test_strict_manifest_shape(self):
        bad = []
        m = manifest_for(self.files)
        m["files"]["extra"] = m["files"]["nodes"]
        bad.append(m)
        m = manifest_for(self.files)
        del m["files"]["history"]
        bad.append(m)
        m = manifest_for(self.files)
        m["files"]["graph"]["name"] = "../../etc/passwd"
        bad.append(m)
        m = manifest_for(self.files)
        m["files"]["edges"]["bytes"] = -1
        bad.append(m)
        m = manifest_for(self.files)
        m["files"]["edges"]["bytes"] = True
        bad.append(m)
        m = manifest_for(self.files)
        m["files"]["edges"]["sha256"] = "A" * 64
        bad.append(m)
        bad.append(manifest_for(self.files, seq="1"))
        bad.append([1, 2])
        for m in bad:
            self.publish(manifest=m)
            self.assertPullError(422, self.pull)
        self.publish(raw_manifest=b"{not json")
        self.assertPullError(422, self.pull)
        self.assertNoStaging()

    def test_missing_snapshot_404_and_missing_data_object_502(self):
        self.assertPullError(404, self.pull, version="v999")
        self.publish()
        del self.store.objects[self.path("edges.parquet")]
        self.assertPullError(502, self.pull)
        self.assertNoStaging()

    def test_redirect_refused(self):
        self.publish()
        self.store.behaviors[self.path("manifest.json")] = {"status": 302}
        e = self.assertPullError(502, self.pull)
        self.assertIn("redirect", str(e))
        self.store.behaviors.clear()
        self.store.behaviors[self.path("graph.lbdb")] = {"status": 307}
        self.assertPullError(502, self.pull)
        self.assertFalse(any("meta-data" in p for _, p in self.store.requests))
        self.assertNoStaging()

    def test_access_denied_does_not_leak_credentials(self):
        self.publish()
        cfg = s3pull.S3Config.from_env({**self.env, "AWS_SECRET_ACCESS_KEY": "wrong-" + SECRET_KEY,
                                        "AWS_SESSION_TOKEN": "fake-session-token-xyz"})
        e = self.assertPullError(502, self.pull, cfg)
        self.assertIn("403", str(e))
        self.assertNotIn("fake-session-token-xyz", str(e))
        self.assertNotIn("Signature=", str(e))

    def test_transient_503_is_retried(self):
        self.publish()
        self.store.behaviors[self.path("manifest.json")] = {"fail_times": 2, "fail_status": 503}
        self.store.behaviors[self.path("graph.lbdb")] = {"fail_times": 1, "fail_status": 500}
        res = self.pull()
        self.assertFalse(res.telemetry["cache_hit"])
        self.store.behaviors[self.path("manifest.json")] = {"fail_times": 5, "fail_status": 503}
        s3pull.safe_rmtree_under(self.cache, res.path)
        self.assertPullError(502, self.pull)

    def test_read_timeout_504(self):
        self.publish()
        self.store.behaviors[self.path("manifest.json")] = {"delay": 1.0}
        self.assertPullError(504, self.pull, self.cfg(S3_READ_TIMEOUT="0.2"))

    def test_connection_refused_502(self):
        cfg = self.cfg(S3_ENDPOINT="http://127.0.0.1:1")
        self.assertPullError(502, self.pull, cfg)

    def test_private_endpoint_refused_without_allow(self):
        self.publish()
        env = dict(self.env)
        del env["S3_ALLOW_PRIVATE_ENDPOINT"]
        self.assertPullError(503, self.pull, s3pull.S3Config.from_env(env))
        self.assertEqual(self.store.requests, [])

    def test_invalid_names_400(self):
        for tenant, version in (("../x", "v1"), ("a/b", "v1"), (TENANT, ".."), (TENANT, "v1/../v2"), (TENANT, "")):
            self.assertPullError(400, self.pull, tenant=tenant, version=version)
        self.assertEqual(self.store.requests, [])


# -------------------------------------------------------------- cache safety
class CacheTests(Base):
    def test_symlinked_file_in_cache_is_not_a_hit(self):
        self.publish()
        res = self.pull()
        outside = self.tmp / "outside.bin"
        outside.write_bytes(self.files["graph.lbdb"])
        g = res.path / "graph.lbdb"
        os.unlink(g)
        os.symlink(outside, g)
        self.assertPullError(409, self.pull, allow_replace=False)
        res2 = self.pull()  # allow_replace: the tampered entry is removed and re-fetched
        self.assertFalse(res2.telemetry["cache_hit"])
        self.assertFalse(os.path.islink(res2.path / "graph.lbdb"))
        self.assertTrue(outside.exists(), "symlink target outside the cache must not be touched")

    def test_symlinked_version_dir_is_replaced_not_followed(self):
        self.publish()
        elsewhere = self.tmp / "elsewhere"
        elsewhere.mkdir()
        (elsewhere / "keep.txt").write_text("keep")
        (self.cache / TENANT).mkdir()
        os.symlink(elsewhere, self.cache / TENANT / VERSION)
        res = self.pull()
        self.assertFalse(res.telemetry["cache_hit"])
        self.assertFalse(os.path.islink(res.path))
        self.assertEqual((elsewhere / "keep.txt").read_text(), "keep")

    def test_incomplete_entry_without_marker_is_refetched(self):
        self.publish()
        res = self.pull()
        os.chmod(res.path, 0o700)
        os.unlink(res.path / ".verified")
        res2 = self.pull()
        self.assertFalse(res2.telemetry["cache_hit"])

    def test_cleanup_after_release(self):
        self.publish()
        res = self.pull()
        self.assertGreater(s3pull.cache_dir_bytes(self.cache), 0)
        os.chmod(res.path, 0o500)  # a read-only snapshot dir must still be removable by its owner
        self.assertTrue(s3pull.safe_rmtree_under(self.cache, res.path))
        self.assertFalse(res.path.exists())
        self.assertEqual(s3pull.cache_dir_bytes(self.cache), 0)
        self.assertFalse(s3pull.safe_rmtree_under(self.cache, res.path))  # already gone

    def test_safe_rmtree_refuses_outside_root(self):
        victim = self.tmp / "victim"
        victim.mkdir()
        for target in (victim, self.cache, self.cache / "..", self.cache / ".." / "victim"):
            with self.assertRaises(ValueError):
                s3pull.safe_rmtree_under(self.cache, target)
        self.assertTrue(victim.exists())
        os.symlink(victim, self.cache / "link")
        self.assertTrue(s3pull.safe_rmtree_under(self.cache, self.cache / "link"))
        self.assertTrue(victim.exists())
        with self.assertRaises(ValueError):  # through a symlinked parent
            os.symlink(self.tmp, self.cache / "up")
            s3pull.safe_rmtree_under(self.cache, self.cache / "up" / "victim")
        self.assertTrue(victim.exists())

    def test_prepare_cache_dir_wipes_stale_entries(self):
        (self.cache / "stale" / "v1").mkdir(parents=True)
        (self.cache / "stale" / "v1" / "graph.lbdb").write_bytes(b"x" * 10)
        os.chmod(self.cache / "stale" / "v1", 0o500)
        (self.cache / ".v2.part-abc").mkdir()
        self.assertEqual(s3pull.prepare_cache_dir(self.cache), 2)
        self.assertEqual(list(self.cache.iterdir()), [])
        self.assertEqual(s3pull.cache_dir_bytes(self.cache), 0)
        self.assertEqual(s3pull.cache_dir_bytes(self.tmp / "missing"), 0)


# ------------------------------------------------- Codex review fixes (P1-P3)
class CacheDirValidationTests(Base):
    """[P1] prepare_cache_dir: no symlinks, no broad dirs, wipe never follows symlinks."""

    def test_rejects_symlinked_cache_dir(self):
        real = self.tmp / "real"
        real.mkdir()
        (real / "precious.txt").write_text("keep")
        link = self.tmp / "link"
        os.symlink(real, link)
        with self.assertRaises(ValueError):
            s3pull.prepare_cache_dir(link)
        self.assertEqual((real / "precious.txt").read_text(), "keep")

    @unittest.skipIf(os.geteuid() == 0, "root-owned symlinks are trusted by design")
    def test_rejects_cache_dir_under_user_owned_symlinked_parent(self):
        real = self.tmp / "real"
        (real / "cache").mkdir(parents=True)
        (real / "cache" / "precious.txt").write_text("keep")
        os.symlink(real, self.tmp / "parentlink")
        with self.assertRaises(ValueError):
            s3pull.prepare_cache_dir(self.tmp / "parentlink" / "cache")
        self.assertEqual((real / "cache" / "precious.txt").read_text(), "keep")

    def test_rejects_broad_and_relative_paths(self):
        broad = ["/", "/tmp", "/tmp/", "/var", "/etc", "/app", "/home", "/Users", "/usr", "/root",
                 "/var/tmp", "//tmp", "/tmp/../etc", tempfile.gettempdir(), os.path.expanduser("~"),
                 os.path.dirname(os.path.abspath(s3pull.__file__))]
        with mock.patch.object(s3pull, "_wipe_dir_fd", side_effect=AssertionError("must not wipe")), \
                mock.patch.object(s3pull.os, "makedirs", side_effect=AssertionError("must not create")):
            for p in broad:
                with self.assertRaises(ValueError, msg=p):
                    s3pull.prepare_cache_dir(p)
            with self.assertRaises(ValueError):
                s3pull.prepare_cache_dir("relative/cache")

    def test_dedicated_subdir_is_accepted_and_created_0700(self):
        p = self.tmp / "fresh" / "snapcache"
        self.assertEqual(s3pull.prepare_cache_dir(p), 0)
        self.assertTrue(p.is_dir())
        self.assertEqual(stat.S_IMODE(os.lstat(p).st_mode), 0o700)

    def test_wipe_does_not_follow_symlinks(self):
        outside = self.tmp / "outside"
        (outside / "sub").mkdir(parents=True)
        (outside / "keep.txt").write_text("keep")
        (outside / "sub" / "keep2.txt").write_text("keep")
        os.symlink(outside, self.cache / "dirlink")             # top-level symlink to a dir
        os.symlink(outside / "keep.txt", self.cache / "filelink")  # top-level symlink to a file
        nested = self.cache / "t" / "v1"
        nested.mkdir(parents=True)
        os.symlink(outside, nested / "inner")                   # symlink deep inside the tree
        os.symlink(outside / "sub", self.cache / "t" / "sublink")
        os.chmod(nested, 0o500)
        self.assertEqual(s3pull.prepare_cache_dir(self.cache), 3)
        self.assertEqual(list(self.cache.iterdir()), [])
        self.assertEqual((outside / "keep.txt").read_text(), "keep")
        self.assertEqual((outside / "sub" / "keep2.txt").read_text(), "keep")

    def test_remove_refuses_dir_swapped_for_another_inode(self):
        d = self.cache / "victim"
        d.mkdir()
        (d / "f").write_text("x")
        real_stat = os.stat

        def fake_stat(path, *a, **kw):  # lstat sees a different inode than the dir that gets opened
            st = real_stat(path, *a, **kw)
            if path == "victim":
                return os.stat_result((st.st_mode, st.st_ino + 1) + tuple(st)[2:])
            return st

        fd = s3pull._open_dir_nofollow(self.cache)
        try:
            with mock.patch.object(s3pull.os, "stat", side_effect=fake_stat):
                with self.assertRaises(OSError):
                    s3pull._remove_entry_at(fd, "victim")
        finally:
            os.close(fd)
        self.assertTrue((d / "f").exists())


class TenantDirTests(Base):
    """[P2] the tenant dir is only created after the manifest validates; failures leave none."""

    def assertNoTenantDir(self):
        self.assertFalse(os.path.lexists(self.cache / TENANT), "empty tenant dir left behind")

    def test_failed_claims_leave_no_tenant_dir(self):
        self.assertPullError(404, self.pull)  # no such snapshot
        self.assertNoTenantDir()
        self.publish(manifest=manifest_for(self.files, tenant="tenant-other"))
        self.assertPullError(422, self.pull)  # wrong tenant
        self.assertNoTenantDir()
        raw = self.publish()
        self.assertPullError(422, self.pull, sha="0" * 64)  # pin mismatch
        self.assertNoTenantDir()
        self.assertPullError(413, self.pull, self.cfg(S3_MAX_FILE_BYTES="10"))
        self.assertNoTenantDir()
        usage = namedtuple("usage", "total used free")(10 << 30, 10 << 30, 1024)
        with mock.patch.object(s3pull.shutil, "disk_usage", return_value=usage):
            self.assertPullError(507, self.pull)
        self.assertNoTenantDir()
        self.store.behaviors[self.path("history.parquet")] = {"status": 403}
        self.assertPullError(502, self.pull)  # fails after the staging dir was created
        self.assertNoTenantDir()
        self.store.behaviors.clear()
        self.assertEqual(self.pull(sha=hashlib.sha256(raw).hexdigest()).path, self.cache / TENANT / VERSION)

    def test_manifest_fetched_before_tenant_dir_exists(self):
        self.publish()
        seen = []
        real = s3pull._fetch_manifest

        def spy(*a, **kw):
            seen.append(os.path.lexists(self.cache / TENANT))
            return real(*a, **kw)

        with mock.patch.object(s3pull, "_fetch_manifest", side_effect=spy):
            self.pull()
        self.assertEqual(seen, [False])

    def test_preexisting_empty_tenant_dir_removed_on_failure_but_not_a_busy_one(self):
        (self.cache / TENANT).mkdir()
        self.assertPullError(404, self.pull)
        self.assertNoTenantDir()
        self.publish(version="v2")
        self.pull(version="v2")
        self.assertPullError(404, self.pull)  # v1 missing; v2 still cached -> tenant dir stays
        self.assertTrue((self.cache / TENANT / "v2" / "graph.lbdb").exists())


class DeadlineTests(Base):
    """[P2] S3_FETCH_DEADLINE bounds the whole pull, even against a trickling peer."""

    def test_trickled_body_hits_the_deadline(self):
        self.publish()
        self.store.behaviors[self.path("graph.lbdb")] = {"trickle": True}
        t0 = time.monotonic()
        e = self.assertPullError(504, self.pull, self.cfg(S3_FETCH_DEADLINE="0.6", S3_READ_TIMEOUT="5"))
        self.assertLess(time.monotonic() - t0, 2.5, "trickle held the pull past S3_FETCH_DEADLINE")
        self.assertIn("deadline", str(e))
        self.assertNoStaging()
        self.assertFalse(os.path.lexists(self.cache / TENANT))

    def test_trickled_headers_hit_the_deadline(self):
        self.publish()
        self.store.behaviors[self.path("manifest.json")] = {"trickle_headers": True}
        t0 = time.monotonic()
        self.assertPullError(504, self.pull, self.cfg(S3_FETCH_DEADLINE="0.6", S3_READ_TIMEOUT="5"))
        self.assertLess(time.monotonic() - t0, 2.5, "slow headers held the pull past S3_FETCH_DEADLINE")
        self.assertEqual(len([p for _, p in self.store.requests if p.endswith("manifest.json")]), 1,
                         "a deadline hit must not be retried")

    def test_socket_timeout_is_clamped_to_remaining_time(self):
        raw = b"x" * 10
        calls = []

        class Sock:
            def settimeout(self, t):
                calls.append(t)

        class Conn:
            data_sock = Sock()

        class Resp:
            def __init__(self):
                self.buf = [raw[:5], raw[5:], b""]

            def read1(self, n):
                return self.buf.pop(0)

        cfg = self.cfg(S3_READ_TIMEOUT="30")
        out = []
        n = s3pull._read_into(Conn(), Resp(), cfg, time.monotonic() + 1.0, 100, out.append)
        self.assertEqual((n, b"".join(out)), (10, raw))
        self.assertTrue(calls and all(0 < t <= 1.0 for t in calls), calls)
        with self.assertRaises(s3pull.S3PullError) as cm:  # no time left: 504 before any read
            s3pull._read_into(Conn(), Resp(), cfg, time.monotonic() - 0.01, 100, out.append)
        self.assertEqual(cm.exception.status, 504)

    def test_watchdog_cancelled_after_normal_pull(self):
        self.publish()
        self.pull(self.cfg(S3_FETCH_DEADLINE="60"))
        time.sleep(0.05)
        timers = [t for t in threading.enumerate() if isinstance(t, threading.Timer)]
        self.assertEqual(timers, [], "watchdog timers left running after the pull")

    def stalled_resolver(self):
        """Patch getaddrinfo with one that blocks until the test ends (a hung DNS server)."""
        release = threading.Event()
        self.addCleanup(release.set)
        calls = []

        def stall(*a, **kw):
            calls.append(threading.current_thread().name)
            release.wait(10)
            raise s3pull.socket.gaierror("released")

        patcher = mock.patch.object(s3pull.socket, "getaddrinfo", side_effect=stall)
        patcher.start()
        self.addCleanup(patcher.stop)
        return calls

    def test_stalled_dns_cannot_exceed_the_deadline(self):
        """[P2] getaddrinfo runs in a daemon thread and is waited on only until the deadline."""
        calls = self.stalled_resolver()
        t0 = time.monotonic()
        with self.assertRaises(s3pull.S3PullError) as cm:
            s3pull.resolve_endpoint(self.cfg(), time.monotonic() + 0.3)
        self.assertEqual(cm.exception.status, 504)
        self.assertIn("deadline", str(cm.exception))
        self.assertLess(time.monotonic() - t0, 1.5, "a stalled resolver held the lookup past the deadline")
        self.assertEqual(calls, ["s3pull-dns"], "lookup must run in the daemon worker thread")
        self.assertTrue(all(t.daemon for t in threading.enumerate() if t.name == "s3pull-dns"))

    def test_stalled_dns_bounds_a_whole_pull(self):
        self.publish()
        self.stalled_resolver()
        t0 = time.monotonic()
        self.assertPullError(504, self.pull, self.cfg(S3_FETCH_DEADLINE="0.4"))
        self.assertLess(time.monotonic() - t0, 2.0)
        self.assertEqual(self.store.requests, [])
        self.assertNoStaging()

    def test_resolver_errors_still_map_to_502_and_no_time_left_is_504(self):
        with mock.patch.object(s3pull.socket, "getaddrinfo", side_effect=s3pull.socket.gaierror("nx")):
            with self.assertRaises(s3pull.S3PullError) as cm:
                s3pull.resolve_endpoint(self.cfg(), time.monotonic() + 5)
        self.assertEqual(cm.exception.status, 502)
        with mock.patch.object(s3pull.socket, "getaddrinfo", side_effect=AssertionError("resolved")):
            with self.assertRaises(s3pull.S3PullError) as cm:
                s3pull.resolve_endpoint(self.cfg(), time.monotonic() - 0.01)
        self.assertEqual(cm.exception.status, 504)
        self.assertTrue(s3pull.resolve_endpoint(self.cfg(), time.monotonic() + 5))  # normal path

    def test_multi_address_connect_is_deadline_aware(self):
        """[P2] each attempt's timeout is min(connect_timeout, time left), and once the deadline has
        passed no further address is tried: 504, not N x connect_timeout."""
        timeouts, attempts = [], []

        class SlowSock:
            def __init__(self, family, kind):
                pass

            def settimeout(self, t):
                timeouts.append(t)

            def connect(self, addr):
                attempts.append(addr)
                time.sleep(0.15)  # every address is a black hole that eventually fails
                raise ConnectionRefusedError(61, "refused")

            def close(self):
                pass

        addrs = [(s3pull.socket.AF_INET, (f"203.0.113.{i}", 443)) for i in range(1, 11)]
        t0 = time.monotonic()
        deadline = t0 + 0.4
        with mock.patch.object(s3pull.socket, "socket", SlowSock):
            with self.assertRaises(s3pull.S3PullError) as cm:
                s3pull._connect_pinned(addrs, 30.0, 30.0, deadline)
        self.assertEqual(cm.exception.status, 504)
        self.assertLess(time.monotonic() - t0, 1.0)
        self.assertLess(len(attempts), len(addrs), "kept trying addresses after the deadline")
        self.assertTrue(timeouts and all(0 < t <= 0.4 for t in timeouts), timeouts)
        self.assertEqual(timeouts, sorted(timeouts, reverse=True), "timeout not recomputed per attempt")
        # nothing left at all: 504 before any socket is created
        attempts.clear()
        with mock.patch.object(s3pull.socket, "socket", SlowSock):
            with self.assertRaises(s3pull.S3PullError) as cm:
                s3pull._connect_pinned(addrs, 30.0, 30.0, time.monotonic() - 0.01)
        self.assertEqual((cm.exception.status, attempts), (504, []))
        # without a deadline the old behaviour is kept (last error re-raised after every address)
        timeouts.clear()
        with mock.patch.object(s3pull.socket, "socket", SlowSock), mock.patch.object(s3pull.time, "sleep"):
            with self.assertRaises(ConnectionRefusedError):
                s3pull._connect_pinned(addrs[:2], 3.0, 30.0)
        self.assertEqual(timeouts, [3.0, 3.0])

    def test_pinned_connections_pass_the_armed_deadline_to_connect(self):
        deadline = time.monotonic() + 30
        for conn in (s3pull._PinnedHTTPConnection("h", 80, [], 1.0, 1.0),
                     s3pull._PinnedHTTPSConnection("h", 443, [], 1.0, 1.0, s3pull.ssl.create_default_context())):
            self.addCleanup(conn.finish)
            conn.arm_deadline(deadline)
            with mock.patch.object(s3pull, "_connect_pinned", side_effect=OSError("unreachable")) as cp:
                with self.assertRaises(OSError):
                    conn.connect()
            self.assertEqual(cp.call_args.args[3], deadline, type(conn).__name__)


class CacheHitIntegrityTests(Base):
    """[P2] a cache hit re-verifies every data file's sha256."""

    def test_same_size_corruption_is_a_miss_and_refetched(self):
        self.publish()
        res = self.pull()
        for name in s3pull.DATA_FILES.values():
            p = res.path / name
            data = bytearray(p.read_bytes())
            data[len(data) // 2] ^= 0x01  # same size, different content
            os.chmod(p, 0o600)
            p.write_bytes(bytes(data))
            os.chmod(p, 0o400)
            self.assertIsNone(s3pull.cached_snapshot(self.cfg(), res.path, TENANT, VERSION, None), name)
            self.assertPullError(409, self.pull, allow_replace=False)  # in use: never replaced
            n = len(self.store.requests)
            again = self.pull()
            self.assertFalse(again.telemetry["cache_hit"], name)
            self.assertGreater(len(self.store.requests), n)
            self.assertEqual((again.path / name).read_bytes(), self.files[name])
            self.assertTrue(self.pull().telemetry["cache_hit"])


class ManifestPinOnIdempotentClaimTests(unittest.TestCase):
    """[P2] app.py idempotent claim: manifest_sha256 must match the active snapshot."""

    def test_check_active_manifest_pin(self):
        active = hashlib.sha256(b"manifest").hexdigest()
        s3pull.check_active_manifest_pin(active, None)  # no pin: always fine
        s3pull.check_active_manifest_pin(active, active)
        s3pull.check_active_manifest_pin(active, active.upper())
        for other in ("0" * 64, hashlib.sha256(b"other").hexdigest()):
            with self.assertRaises(s3pull.S3PullError) as cm:
                s3pull.check_active_manifest_pin(active, other)
            self.assertEqual(cm.exception.status, 409)
        with self.assertRaises(s3pull.S3PullError) as cm:
            s3pull.check_active_manifest_pin(None, active)  # unknown active sha never matches a pin
        self.assertEqual(cm.exception.status, 409)
        with self.assertRaises(s3pull.S3PullError) as cm:
            s3pull.check_active_manifest_pin(active, "nope")
        self.assertEqual(cm.exception.status, 400)

    def test_app_wires_the_check_into_idempotent_claim(self):
        src = (Path(__file__).resolve().parent / "app.py").read_text()
        claim = src[src.index("def claim("):src.index("def reload(")]
        idem = claim[claim.index("if STATE.snapshot is not None:"):claim.index('"already_claimed": True')]
        self.assertIn("check_active_manifest_pin(snap.manifest_sha256, manifest_sha)", idem)


class CachePinsTests(Base):
    """[P2] cache cleanup never deletes the live key path outside the lock."""

    def make_entry(self, version=VERSION) -> Path:
        key = self.cache / TENANT / version
        key.mkdir(parents=True)
        (key / "graph.lbdb").write_bytes(b"g")
        os.chmod(key / "graph.lbdb", 0o400)
        return key

    def test_last_unpin_moves_aside_deletes_and_drops_empty_tenant_dir(self):
        pins = s3pull.CachePins(self.cache)
        key = self.make_entry()
        with pins.lock:
            self.assertTrue(pins.pin(key))
            self.assertFalse(pins.pin(key))
        pins.unpin(key)
        self.assertTrue(key.exists())  # still one user
        pins.unpin(key)
        self.assertFalse(os.path.lexists(key))
        self.assertFalse(os.path.lexists(self.cache / TENANT))
        self.assertEqual(list(self.cache.iterdir()), [])

    def test_unpin_of_never_fetched_key_is_quiet(self):
        pins = s3pull.CachePins(self.cache)
        key = self.cache / TENANT / VERSION
        with pins.lock:
            pins.pin(key)
        pins.unpin(key)
        self.assertEqual(pins.stale, set())

    def test_rename_failure_never_deletes_live_path(self):
        pins = s3pull.CachePins(self.cache)
        key = self.make_entry()
        with pins.lock:
            pins.pin(key)
        with mock.patch.object(s3pull.os, "rename", side_effect=PermissionError(13, "denied")), \
                mock.patch.object(s3pull, "safe_rmtree_under", side_effect=AssertionError("deleted in place")):
            pins.unpin(key)
        self.assertTrue((key / "graph.lbdb").exists(), "live path deleted after a failed rename")
        self.assertIn(key, pins.stale)
        # a new claim of the same version pins it again: the retry must leave it alone
        with pins.lock:
            self.assertTrue(pins.pin(key))
        self.assertNotIn(key, pins.stale)
        pins.sweep()
        self.assertTrue((key / "graph.lbdb").exists())
        # released again with renames working: cleaned up
        pins.unpin(key)
        self.assertFalse(os.path.lexists(key))

    def test_sweep_retries_stale_keys(self):
        pins = s3pull.CachePins(self.cache)
        key = self.make_entry()
        with pins.lock:
            pins.pin(key)
        with mock.patch.object(s3pull.os, "rename", side_effect=OSError(16, "busy")):
            pins.unpin(key)
        self.assertTrue(key.exists())
        pins.sweep()
        self.assertFalse(os.path.lexists(key))
        self.assertEqual(pins.stale, set())

    def trash_dirs(self) -> list[Path]:
        tdir = self.cache / TENANT
        return [p for p in tdir.iterdir() if ".trash-" in p.name] if tdir.exists() else []

    def test_failed_trash_delete_is_kept_and_retried_by_sweep(self):
        """[P2] a .trash-* dir whose delete fails stays queued; later sweeps retry until it is gone."""
        pins = s3pull.CachePins(self.cache)
        key = self.make_entry()
        with pins.lock:
            pins.pin(key)
        with mock.patch.object(s3pull, "safe_rmtree_under", side_effect=OSError(16, "busy")):
            pins.unpin(key)
        self.assertFalse(os.path.lexists(key), "live key must be moved aside even if the delete fails")
        [trash] = self.trash_dirs()
        self.assertEqual(pins.trash_pending, {trash: key})
        # still failing: kept queued, not dropped
        with mock.patch.object(s3pull, "safe_rmtree_under", side_effect=PermissionError(13, "denied")) as rm:
            pins.sweep()
        rm.assert_called_once()
        self.assertEqual(pins.trash_pending, {trash: key})
        self.assertTrue(trash.exists())
        # works now: deleted, dequeued, empty tenant dir removed
        pins.sweep()
        self.assertEqual(pins.trash_pending, {})
        self.assertFalse(os.path.lexists(trash))
        self.assertFalse(os.path.lexists(self.cache / TENANT))
        # a further sweep has nothing to do
        with mock.patch.object(s3pull, "safe_rmtree_under", side_effect=AssertionError("nothing queued")):
            pins.sweep()

    def test_failed_trash_delete_retried_by_a_later_unpin(self):
        pins = s3pull.CachePins(self.cache)
        k1, k2 = self.make_entry("v1"), self.make_entry("v2")
        with pins.lock:
            pins.pin(k1)
            pins.pin(k2)
        with mock.patch.object(s3pull, "safe_rmtree_under", side_effect=OSError(16, "busy")):
            pins.unpin(k1)
        self.assertEqual(len(pins.trash_pending), 1)
        pins.unpin(k2)  # the next unpin also retries the queued trash
        self.assertEqual(pins.trash_pending, {})
        self.assertEqual(self.trash_dirs(), [])
        self.assertFalse(os.path.lexists(self.cache / TENANT))

    def test_trash_outside_root_is_not_requeued(self):
        pins = s3pull.CachePins(self.cache)
        key = self.make_entry()
        with pins.lock:
            pins.pin(key)
        with mock.patch.object(s3pull, "safe_rmtree_under", side_effect=ValueError("outside")):
            pins.unpin(key)
        self.assertEqual(pins.trash_pending, {})

    def test_app_uses_cache_pins_without_in_place_fallback(self):
        src = (Path(__file__).resolve().parent / "app.py").read_text()
        self.assertIn("s3pull.CachePins(SNAPSHOT_CACHE_DIR, self.lock", src)
        self.assertNotIn("trash = key", src)
        self.assertNotIn("deleting in place", src)


class WrongTenantMessageTests(Base):
    """[P2] the foreign manifest's tenant_id is never echoed."""

    def test_foreign_tenant_id_not_in_error(self):
        foreign = "tenant-secret-neighbour-42"
        self.publish(manifest=manifest_for(self.files, tenant=foreign))
        e = self.assertPullError(422, self.pull)
        self.assertEqual(str(e), "manifest tenant_id mismatch")
        self.assertNotIn(foreign, str(e))
        self.assertNotIn(foreign, e.message)
        with self.assertRaises(s3pull.S3PullError) as cm:
            s3pull.validate_manifest(json.dumps(manifest_for(self.files, tenant=foreign)).encode(),
                                     TENANT, VERSION, 1 << 30, 1 << 30)
        self.assertNotIn(foreign, str(cm.exception))

    def test_foreign_version_not_in_error(self):
        self.publish(manifest=manifest_for(self.files, version="v-hidden-77"))
        e = self.assertPullError(422, self.pull)
        self.assertNotIn("v-hidden-77", str(e))


class RetriesConfigTests(unittest.TestCase):
    """[P3] S3_RETRIES outside 0..5 is a config error, not silently clamped."""

    base = {"S3_ENDPOINT": "https://s3.example.test", "S3_BUCKET": BUCKET,
            "AWS_ACCESS_KEY_ID": ACCESS_KEY, "AWS_SECRET_ACCESS_KEY": SECRET_KEY}

    def test_out_of_range_rejected(self):
        for bad in ("-1", "6", "100", "two", "1.5"):
            with self.assertRaises(s3pull.S3ConfigError, msg=bad) as cm:
                s3pull.S3Config.from_env({**self.base, "S3_RETRIES": bad})
            self.assertEqual(cm.exception.status, 503)
            self.assertIsInstance(cm.exception, s3pull.S3PullError)

    def test_in_range_accepted(self):
        for ok in ("0", "1", "5"):
            self.assertEqual(s3pull.S3Config.from_env({**self.base, "S3_RETRIES": ok}).retries, int(ok))
        self.assertEqual(s3pull.S3Config.from_env(self.base).retries, 2)


class UploadBase(Base):
    """A local snapshot version dir plus helpers to run upload_snapshot.py against the fake S3."""

    def setUp(self):
        super().setUp()
        import upload_snapshot
        self.up = upload_snapshot
        self.src = self.tmp / "snapshots" / TENANT / VERSION
        self.src.mkdir(parents=True)
        for name, data in self.files.items():
            (self.src / name).write_bytes(data)
        (self.src / "manifest.json").write_text(json.dumps(manifest_for(self.files)))

    def puts(self) -> list[str]:
        return [p for m, p in self.store.requests if m == "PUT"]

    def run_main(self, *argv: str) -> None:
        env = {**os.environ, **self.env}
        with mock.patch.object(sys, "argv", ["upload_snapshot.py", str(self.src), *argv]), \
                mock.patch.dict(os.environ, env, clear=True), \
                mock.patch.object(sys, "stdout", new=open(os.devnull, "w")) as out, \
                mock.patch.object(sys, "stderr", new=open(os.devnull, "w")) as err:
            try:
                self.up.main()
            finally:
                out.close()
                err.close()


class UploadImmutabilityTests(UploadBase):
    """[P2] upload_snapshot.py refuses to overwrite a published version unless --force."""

    def test_version_exists_heads_the_manifest(self):
        deadline = time.monotonic() + 10
        self.assertFalse(self.up.version_exists(self.cfg(), TENANT, VERSION, deadline))
        self.publish()
        self.assertTrue(self.up.version_exists(self.cfg(), TENANT, VERSION, deadline))
        self.assertEqual(self.store.requests[-1], ("HEAD", self.path("manifest.json")))
        self.assertEqual(self.store.bad_signatures, 0)

    def test_check_immutable_refuses_existing_unless_forced(self):
        deadline = time.monotonic() + 10
        self.publish()
        targets = [(TENANT, VERSION), (TENANT, "v2")]
        with self.assertRaises(SystemExit) as cm:
            self.up.check_immutable(self.cfg(), targets, deadline, force=False)
        self.assertIn("immutable", str(cm.exception.code))
        self.assertIn("--force", str(cm.exception.code))
        self.assertIn(f"{TENANT}/{VERSION}/manifest.json", str(cm.exception.code))
        with mock.patch.object(sys, "stderr", new=open(os.devnull, "w")) as err:
            self.assertEqual(self.up.check_immutable(self.cfg(), targets, deadline, force=True),
                             [(TENANT, VERSION)])
        err.close()
        self.assertEqual(self.up.check_immutable(self.cfg(), [(TENANT, "v2")], deadline, force=False), [])
        self.assertEqual(self.puts(), [], "the check must never write")
        with self.assertRaises(SystemExit):  # the same version twice in one run
            self.up.check_immutable(self.cfg(), [(TENANT, "v2"), (TENANT, "v2")], deadline, force=True)

    def test_main_refuses_rerun_before_any_put_and_force_overwrites(self):
        self.run_main()
        self.assertEqual(self.store.objects[self.path("manifest.json")],
                         (self.src / "manifest.json").read_bytes())
        self.assertEqual(self.puts()[-1], self.path("manifest.json"), "manifest must be written last")
        n_puts = len(self.puts())
        with self.assertRaises(SystemExit) as cm:
            self.run_main()
        self.assertIn("immutable", str(cm.exception.code))
        self.assertEqual(len(self.puts()), n_puts, "a refused upload must not write any object")
        self.run_main("--force")
        self.assertEqual(len(self.puts()), 2 * n_puts)
        self.assertEqual(self.store.bad_signatures, 0)

    def test_main_checks_fixture_versions_too(self):
        self.publish(version=self.up.FIXTURE_HUGE)
        with self.assertRaises(SystemExit) as cm:
            self.run_main("--upload-negative-fixtures")
        self.assertIn(self.up.FIXTURE_HUGE, str(cm.exception.code))
        self.assertEqual(self.puts(), [])


class ConditionalPutTests(UploadBase):
    """[P2] without --force every PUT is create-only (If-None-Match: *); 412 = immutability conflict."""

    def put(self, path, data, **kw):
        return s3pull.put_object(self.cfg(), path, time.monotonic() + 10, body_factory=lambda: data,
                                 payload_sha256=hashlib.sha256(data).hexdigest(), content_length=len(data), **kw)

    def test_put_object_if_none_match_creates_then_412(self):
        p = self.path("graph.lbdb")
        self.assertEqual(self.put(p, b"first", if_none_match=True), 200)
        with self.assertRaises(s3pull.S3ObjectExists) as cm:
            self.put(p, b"second", if_none_match=True)
        self.assertEqual(cm.exception.status, 409)
        self.assertIsInstance(cm.exception, s3pull.S3PullError)
        self.assertIn("HTTP 412", str(cm.exception))
        self.assertIn("immutable", str(cm.exception))
        self.assertEqual(self.store.objects[p], b"first", "a refused PUT must not replace the object")
        self.assertEqual(self.store.put_headers, [(p, "*"), (p, "*")])
        self.assertEqual(self.store.bad_signatures, 0, "If-None-Match must be signed correctly")

    def test_put_object_without_flag_overwrites_and_sends_no_header(self):
        p = self.path("graph.lbdb")
        self.put(p, b"first")
        self.put(p, b"second", extra_headers={"X-Amz-Meta-Test": "1"})
        self.assertEqual(self.store.objects[p], b"second")
        self.assertEqual(self.store.put_headers, [(p, None), (p, None)])
        self.assertEqual(self.store.bad_signatures, 0)

    def test_put_object_conditional_request_conflict_is_a_conflict(self):
        p = self.path("graph.lbdb")
        self.store.behaviors[p] = {"put_conflict": True}
        with self.assertRaises(s3pull.S3ObjectExists):
            self.put(p, b"x", if_none_match=True)
        with self.assertRaises(s3pull.S3PullError) as cm:  # unconditional PUT: a plain store error
            self.put(p, b"x")
        self.assertNotIsInstance(cm.exception, s3pull.S3ObjectExists)
        self.assertEqual(cm.exception.status, 502)

    def test_every_put_is_create_only_unless_forced(self):
        self.run_main("--upload-negative-fixtures")
        self.assertTrue(self.store.put_headers)
        self.assertEqual({h for _, h in self.store.put_headers}, {"*"})
        self.store.objects.clear()
        self.store.put_headers.clear()
        self.run_main("--force", "--upload-negative-fixtures")
        self.assertTrue(self.store.put_headers)
        self.assertEqual({h for _, h in self.store.put_headers}, {None})
        self.assertEqual(self.store.bad_signatures, 0)

    def test_concurrent_publisher_after_preflight_is_refused_with_412(self):
        """Another publisher writes the version after our HEAD check passed: our first PUT gets 412,
        nothing of theirs is replaced, and our manifest is never written."""
        theirs = {name: b"theirs-" + name.encode() for name in self.files}
        real_check = self.up.check_immutable

        def check_then_race(*a, **kw):
            out = real_check(*a, **kw)  # preflight: nothing published yet
            self.publish(files=theirs)  # ...then the other publisher wins the race
            return out

        with mock.patch.object(self.up, "check_immutable", side_effect=check_then_race):
            with self.assertRaises(SystemExit) as cm:
                self.run_main()
        msg = str(cm.exception.code)
        self.assertIn("HTTP 409", msg)
        self.assertIn("HTTP 412", msg)
        self.assertIn("already exists", msg)
        their_manifest = json.dumps(manifest_for(theirs)).encode()
        for name, data in theirs.items():
            self.assertEqual(self.store.objects[self.path(name)], data)
        self.assertEqual(self.store.objects[self.path("manifest.json")], their_manifest)
        self.assertEqual(len(self.puts()), 1, "stops at the first refused PUT")
        self.assertNotIn(self.path("manifest.json"), self.puts())

    def test_interrupted_earlier_upload_needs_force(self):
        self.store.objects[self.path("graph.lbdb")] = b"partial"  # data file, no manifest
        with self.assertRaises(SystemExit) as cm:
            self.run_main()  # the HEAD preflight passes (no manifest); the conditional PUT does not
        self.assertIn("already exists", str(cm.exception.code))
        self.run_main("--force")
        self.assertEqual(self.store.objects[self.path("graph.lbdb")], self.files["graph.lbdb"])


class ReleaseSweepTests(unittest.TestCase):
    """[P2] POST /v1/release sweeps the snapshot cache in S3 mode on every call, idle ones included,
    and never while holding STATE.lock (sweep() takes the shared, non-reentrant lock itself)."""

    def load_release(self, snapshot, s3_mode=True, reloading=False):
        src = (Path(__file__).resolve().parent / "app.py").read_text()
        fn = src[src.index("def release("):src.index("\n\n\ndef ", src.index("def release("))]
        lock = threading.Lock()
        sweeps = []

        class Cache:
            def sweep(self):
                self_test.assertTrue(lock.acquire(blocking=False), "sweep() called with STATE.lock held")
                lock.release()
                sweeps.append(1)

        self_test = self
        state = mock.Mock(lock=lock, claiming=False, reloading=reloading, snapshot=snapshot,
                          bound_tenant="tenant-t", cache=Cache())
        state.draining.return_value = False
        state.retire.return_value = False
        ns = {"STATE": state, "S3_MODE": s3_mode, "HTTPException": Exception,
              "rss_mib": lambda: 1.0, "open_handles": lambda: 0}
        exec(fn, ns)
        return ns["release"], sweeps

    def test_idle_release_sweeps(self):
        release, sweeps = self.load_release(snapshot=None)
        self.assertEqual(release(), {"status": "idle", "bound_tenant": "tenant-t"})
        self.assertEqual(sweeps, [1], "an idle release must still retry pending cache/trash deletions")
        self.assertEqual(release()["status"], "idle")
        self.assertEqual(sweeps, [1, 1], "every follow-up release retries")

    def test_bound_release_sweeps(self):
        release, sweeps = self.load_release(snapshot=mock.Mock(closed=True))
        body = release()
        self.assertEqual(body["status"], "idle")
        self.assertTrue(body["released_snapshot_closed"])
        self.assertEqual(sweeps, [1])

    def test_no_sweep_outside_s3_mode(self):
        release, sweeps = self.load_release(snapshot=None, s3_mode=False)
        self.assertEqual(release()["status"], "idle")
        self.assertEqual(sweeps, [])

    def test_release_refused_while_reloading(self):
        """[P2] a release during an active reload is refused (409) and leaves the snapshot alone, so
        reload's out-of-lock open can never race a retire/close or let another claim begin."""
        snap = mock.Mock(closed=False)
        release, sweeps = self.load_release(snapshot=snap, reloading=True)
        state = release.__globals__["STATE"]
        with self.assertRaises(Exception) as cm:
            release()
        self.assertEqual(cm.exception.args, (409, "a reload is in progress; retry"))
        self.assertIs(state.snapshot, snap, "snapshot must not be cleared mid-reload")
        state.retire.assert_not_called()
        self.assertEqual(sweeps, [], "a refused release must not sweep")


if __name__ == "__main__":
    unittest.main()
