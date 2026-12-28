#!/usr/bin/env python3
"""End-to-end HTTP test and benchmark client for the tenant graph container.

Python 3.9+ standard library only (urllib): runs on a bare host python3, no httpx/numpy.
It talks to an already-running server (Podman/Docker container or local uvicorn) purely
over HTTP and refers to snapshots by version (v1, v2), so it never touches the server's
filesystem: snapshots only need to exist under the server's SNAPSHOT_ROOT (/snapshots in
the container). Writes a JSON report (--out) and exits non-zero if any check fails.

    python3 test_e2e.py --base-url http://127.0.0.1:18080 --tenant tenant-m --runtime podman
    BASE_URL=http://127.0.0.1:18080 RESULTS_OUT=results/e2e_podman.json python3 test_e2e.py

Absolute snapshot paths used by the reload tests are derived from the server-reported
snapshot_dir (/v1/health), never from the host filesystem.

The server must be idle (fresh container) at start; pass --release-first to reuse one
that this tenant already claimed. The run ends with POST /v1/release, so the container
is left idle (still bound to --tenant) and the test can be re-run against it.
Assumes ALLOW_TENANT_REUSE is unset (a released container still refuses other tenants).

--snapshot-source s3 targets a server running with SNAPSHOT_SOURCE=s3 whose bucket holds
v1, v2 and the negative fixtures (upload_snapshot.py --upload-negative-fixtures). It runs
every local-mode check (snapshot_dir forms are replaced by their snapshot_version
equivalents, since s3 mode refuses snapshot_dir) plus: cold claim (cache_hit=false), a
same-version reload served from the shared cache, snapshot_dir -> 400, manifest_sha256
pinning, v-corrupt -> 422, v-wrongtenant -> 422, v-huge -> 413, v999 -> 404 while the
container keeps serving its valid snapshot, and cache_bytes == 0 after release.
"""
import argparse
import http.client
import json
import math
import os
import platform
import posixpath
import random
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

Q_1HOP = "MATCH (a:Node {id: $u})-[r:EDGE]->(b:Node) RETURN b.id, b.label, b.trust_score"
Q_2HOP = "MATCH (a:Node {id: $u})-[:EDGE]->()-[:EDGE]->(b:Node) RETURN DISTINCT b.id"
Q_D6_SP = "MATCH (a:Node {id: $s})-[r:EDGE* SHORTEST 1..6]->(b:Node {id: $t}) RETURN length(r) AS d"
Q_AGG = (
    "MATCH (a:Node {id: $u})-[r1:EDGE]->(m:Node)-[r2:EDGE]->(b:Node) "
    "WHERE r1.rel_type IN ['DEPENDS_ON','ACCESSES','AFFECTS'] AND r2.weight > 0.3 AND b.trust_score < 0.5 "
    "RETURN b.label, count(DISTINCT b.id) AS cnt, avg(b.trust_score) AS avg_trust"
)
SQL_30D_TOP = (
    "WITH h AS (SELECT entity_id, avg(trust_score) AS avg_trust, min(trust_score) AS min_trust, "
    "max(trust_score) AS max_trust, count(*) AS n FROM history "
    "WHERE ts > (SELECT max(ts) FROM history) - INTERVAL 30 DAY GROUP BY entity_id) "
    "SELECT h.entity_id, n.label, h.avg_trust, h.min_trust, h.max_trust, h.n "
    "FROM h JOIN nodes n ON n.id = h.entity_id ORDER BY h.avg_trust DESC, h.entity_id LIMIT 20"
)

# Requests that must be refused with HTTP 400 (security / isolation guards).
CLAIM_TRAVERSAL = {
    "tenant_id_dotdot": {"tenant_id": "../etc", "snapshot_version": "v1"},
    "tenant_id_slash": {"tenant_id": "a/b", "snapshot_version": "v1"},
    "version_dotdot": {"tenant_id": "{tenant}", "snapshot_version": "../../etc"},
    "snapshot_dir_absolute_outside": {"tenant_id": "{tenant}", "snapshot_dir": "/etc"},
    "snapshot_dir_dotdot": {"tenant_id": "{tenant}", "snapshot_dir": "{tenant}/../../etc"},
    "snapshot_dir_other_tenant": {"tenant_id": "{tenant}", "snapshot_dir": "{other}/v1"},
    "snapshot_dir_nested_other_tenant": {"tenant_id": "{tenant}", "snapshot_dir": "{tenant}/v1/../../{other}/v1"},
    "snapshot_dir_tenant_root": {"tenant_id": "{tenant}", "snapshot_dir": "{tenant}"},
    "no_snapshot_given": {"tenant_id": "{tenant}", "snapshot_version": None},
}
# Reload requests that must be refused with 400 while claimed ({root} = server SNAPSHOT_ROOT).
RELOAD_TRAVERSAL = {
    "version_dotdot": {"snapshot_version": "../v1"},
    "version_other_tenant": {"snapshot_version": "../{other}/v1"},
    "snapshot_dir_dotdot": {"snapshot_dir": "../{other}/v1"},
    "snapshot_dir_other_tenant": {"snapshot_dir": "{other}/v1"},
    "snapshot_dir_nested_other_tenant": {"snapshot_dir": "{tenant}/v1/../../{other}/v1"},
    "snapshot_dir_absolute_outside": {"snapshot_dir": "/etc"},
    "snapshot_dir_absolute_other_tenant": {"snapshot_dir": "{root}/{other}/v1"},
    "snapshot_dir_absolute_root": {"snapshot_dir": "{root}"},
}
HEALTH_KEYS = {"status", "tenant_id", "bound_tenant", "snapshot_version", "snapshot_seq", "snapshot_dir",
               "reloads", "active_snapshot_refs", "rss_mib", "peak_rss_mib", "open_handles", "engines"}
HISTORY_KEYS = {"engine", "snapshot_version", "entity_id", "days", "window_start", "window_end",
                "columns", "rows", "row_count", "summary", "latency_ms"}
QUERY_KEYS = {"engine", "snapshot_version", "columns", "rows", "row_count", "truncated", "latency_ms"}
CYPHER_REJECT = {
    "create": "CREATE (n:Node {id: -1})",
    "set": "MATCH (n:Node) WHERE n.id = 0 SET n.label = 'x'",
    "load_from_file": "LOAD FROM '/etc/passwd' RETURN *",
    "dashdash_hides_load": "MATCH (a:Node)--(b:Node) WITH 1 AS x LOAD FROM '/etc/passwd' RETURN *",
    "multi_statement": "MATCH (n:Node) RETURN count(n); MATCH (n:Node) DETACH DELETE n",
}
SQL_REJECT = {
    "read_parquet_etc_passwd": "SELECT * FROM read_parquet('/etc/passwd')",
    "read_csv_etc_passwd": "SELECT * FROM read_csv('/etc/passwd')",
    "replacement_scan_etc_passwd": "SELECT * FROM '/etc/passwd'",
    "read_text_traversal": "SELECT * FROM read_text('/snapshots/x/v1/../../../etc/passwd')",
    "drop": "DROP VIEW nodes",
    "create_table": "CREATE TABLE t AS SELECT 1",
    "copy_to": "COPY (SELECT 1) TO '/tmp/x.csv'",
    "attach": "ATTACH '/tmp/x.db'",
    "multi_statement": "SELECT 1; DROP VIEW nodes",
    "string_hides_statement": "SELECT 'a\\'; DROP VIEW nodes; --'",
    "dollar_quote_hides_statement": "SELECT $$'$$; DROP VIEW nodes; --'",
    "set_config": "SET enable_external_access = true",
}


def percentile(sorted_a, q):
    """Linear interpolation, same as numpy.percentile's default."""
    if not sorted_a:
        return float("nan")
    k = (len(sorted_a) - 1) * q / 100.0
    lo, hi = math.floor(k), math.ceil(k)
    return sorted_a[lo] + (sorted_a[hi] - sorted_a[lo]) * (k - lo)


def pct(samples):
    a = sorted(float(x) for x in samples)
    return {
        "count": len(a),
        "p50_ms": round(percentile(a, 50), 3),
        "p95_ms": round(percentile(a, 95), 3),
        "p99_ms": round(percentile(a, 99), 3),
        "mean_ms": round(sum(a) / len(a), 3),
        "min_ms": round(a[0], 3),
        "max_ms": round(a[-1], 3),
    }


class Client:
    """Minimal JSON-over-HTTP client (stdlib). One connection per request: no pooling."""

    def __init__(self, base, timeout=60.0):
        self.base = base.rstrip("/")
        self.timeout = timeout
        self.errors = []

    def call(self, method, path, json_body=None, params=None):
        url = self.base + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        data, headers = None, {"Accept": "application/json"}
        if json_body is not None:
            data = json.dumps(json_body).encode()
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, method=method, headers=headers)
        t0 = time.perf_counter()
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                status, raw = r.status, r.read()
        except urllib.error.HTTPError as e:
            status, raw = e.code, e.read()
            e.close()
        except (urllib.error.URLError, OSError, http.client.HTTPException) as e:  # transport errors -> status 0
            return 0, {"error": f"{type(e).__name__}: {e}"}, (time.perf_counter() - t0) * 1000
        wall = (time.perf_counter() - t0) * 1000
        try:
            body = json.loads(raw)
        except ValueError:
            body = {"raw": raw.decode(errors="replace")}
        return status, body, wall

    def post(self, path, body=None):
        return self.call("POST", path, json_body=body if body is not None else {})

    def health(self):
        st, body, _ = self.call("GET", "/v1/health")
        if st != 200:
            raise RuntimeError(f"/v1/health -> HTTP {st}: {body}")
        return body


def wait_ready(c, seconds):
    deadline = time.monotonic() + seconds
    while True:
        st, body, _ = c.call("GET", "/v1/health")
        if st == 200:
            return body
        if time.monotonic() >= deadline:
            raise SystemExit(f"server at {c.base} not ready after {seconds}s: HTTP {st} {body}")
        time.sleep(0.5)


def bench(c, name, fn, runs, warmup=3):
    for i in range(warmup):
        st, body, _ = fn(i)
        if st != 200:
            c.errors.append(f"{name} warmup: HTTP {st} {body}")
    wall, server, rows = [], [], []
    for i in range(warmup, warmup + runs):
        st, body, w = fn(i)
        if st != 200:
            c.errors.append(f"{name} run {i}: HTTP {st} {body}")
            continue
        wall.append(w)
        server.append(body["latency_ms"])
        rows.append(body.get("row_count"))
    res = {
        "http_e2e": pct(wall) if wall else None,
        "server_engine": pct(server) if server else None,
        "rows_per_response": {"min": min(rows), "max": max(rows)} if rows else None,
        "ok_runs": len(wall),
    }
    if wall:
        h, s = res["http_e2e"], res["server_engine"]
        print(
            f"  {name:<28} HTTP p50 {h['p50_ms']:>8.3f} ms  p99 {h['p99_ms']:>8.3f} ms | "
            f"engine p50 {s['p50_ms']:>8.3f} ms  p99 {s['p99_ms']:>8.3f} ms | rows {res['rows_per_response']}",
            flush=True,
        )
    return res


def fill(body, fmt):
    """Substitute {tenant}/{other}/{root} placeholders in string fields of a request body."""
    return {f: v.format(**fmt) if isinstance(v, str) else v for f, v in body.items()}


def expect(c, checks, name, method, path, expected, body=None, params=None):
    """Single request; records checks[name] = (status == expected). Returns (status, body)."""
    st, resp, _ = c.call(method, path, json_body=body, params=params)
    checks[name] = st == expected
    if st != expected:
        print(f"  FAIL {name}: expected {expected}, got {st} {str(resp)[:300]}")
    return st, resp


def expect_status(c, checks, out, prefix, method, path, bodies, expected):
    results = {}
    for name, body in bodies.items():
        st, resp, _ = c.call(method, path, json_body=body)
        ok = st == expected
        checks[f"{prefix}_{name}_{expected}"] = ok
        results[name] = {"http_status": st, "error": resp.get("error") if isinstance(resp, dict) else resp}
        if not ok:
            print(f"  FAIL {prefix} {name}: expected {expected}, got {st} {resp}")
    out[prefix] = results


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--base-url", default=os.environ.get("BASE_URL", "http://127.0.0.1:8080"),
                    help="server URL (default: $BASE_URL or http://127.0.0.1:8080)")
    ap.add_argument("--tenant", default="tenant-m")
    ap.add_argument("--other-tenant", default="tenant-other")
    ap.add_argument("--v1", default="v1", help="snapshot version to claim")
    ap.add_argument("--v2", default="v2", help="snapshot version to reload to")
    ap.add_argument("--runs", type=int, default=20)
    ap.add_argument("--runtime", default=os.environ.get("RUNTIME", "local-uvicorn"),
                    help="label only: podman, docker, local-uvicorn (default: $RUNTIME or local-uvicorn)")
    ap.add_argument("--out", default=os.environ.get("RESULTS_OUT", "e2e_results.json"),
                    help="JSON results path (default: $RESULTS_OUT or ./e2e_results.json)")
    ap.add_argument("--wait", type=float, default=60.0, help="seconds to wait for /v1/health")
    ap.add_argument("--timeout", type=float, default=60.0, help="per-request timeout in seconds")
    ap.add_argument("--release-first", action="store_true", help="POST /v1/release before starting")
    ap.add_argument("--seed", type=int, default=12345)
    ap.add_argument("--snapshot-source", choices=("local", "s3"), default=os.environ.get("SNAPSHOT_SOURCE", "local"),
                    help="the server's SNAPSHOT_SOURCE (default: $SNAPSHOT_SOURCE or local)")
    ap.add_argument("--corrupt-version", default="v-corrupt", help="s3: fixture with a corrupted data file")
    ap.add_argument("--wrongtenant-version", default="v-wrongtenant", help="s3: fixture whose manifest names another tenant")
    ap.add_argument("--huge-version", default="v-huge", help="s3: fixture declaring an oversize file")
    a = ap.parse_args()
    if a.runs < 1:
        ap.error("--runs must be >= 1")
    if a.tenant == a.other_tenant:
        ap.error("--tenant and --other-tenant must differ")

    c = Client(a.base_url, timeout=a.timeout)
    checks = {}
    out = {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "runtime": a.runtime,
        "base_url": a.base_url,
        "tenant": a.tenant,
        "snapshot_source": a.snapshot_source,
        "client_host": {"python": platform.python_version(), "platform": platform.platform()},
        "runs_per_benchmark": a.runs,
    }
    try:
        run(a, c, out, checks)
    except SystemExit as e:  # wait_ready timeout
        out["fatal_error"] = str(e.code)
        print(f"fatal: {e.code}", file=sys.stderr)
    except Exception as e:  # keep partial results instead of losing the whole run
        out["fatal_error"] = f"{type(e).__name__}: {e}"
        out["traceback"] = traceback.format_exc()
        traceback.print_exc()
    finish(a, c, out, checks)


def run(a, c, out, checks):
    fmt = {"tenant": a.tenant, "other": a.other_tenant}
    s3 = a.snapshot_source == "s3"

    wait_ready(c, a.wait)
    if a.release_first:
        out["release_first"] = c.post("/v1/release")[1]

    # 1. idle health
    h0 = c.health()
    out["health_idle"] = h0
    checks["health_has_expected_fields"] = HEALTH_KEYS <= set(h0)
    checks["idle_status"] = h0["status"] == "idle" and h0["tenant_id"] is None
    print(f"idle: rss {h0['rss_mib']} MiB, open handles {h0['open_handles']}, engines {h0['engines']}")
    if not checks["idle_status"]:
        print(f"  WARNING: server is not idle ({h0['status']}, tenant {h0['tenant_id']}); use a fresh container "
              "or --release-first")
    if h0.get("bound_tenant") not in (None, a.tenant):
        print(f"  WARNING: container is bound to tenant {h0['bound_tenant']!r}; claims for {a.tenant!r} will get 409")
    st, hs, _ = c.call("GET", "/v1/status")
    checks["status_alias_200"] = st == 200 and hs.get("status") == h0["status"]
    if s3:
        checks["s3_health_reports_source"] = h0.get("snapshot_source") == "s3"
        checks["s3_cache_empty_when_idle"] = h0.get("cache_bytes") == 0
        if not checks["s3_health_reports_source"]:
            print(f"  WARNING: server reports snapshot_source={h0.get('snapshot_source')!r}, expected 's3'")

    # queries / reload before claim must be refused
    expect(c, checks, "query_before_claim_refused_409", "POST", "/v1/cypher", 409,
           {"query": "MATCH (n:Node) RETURN count(n)"})
    expect(c, checks, "sql_before_claim_refused_409", "POST", "/v1/sql", 409, {"query": "SELECT 1"})
    expect(c, checks, "history_before_claim_refused_409", "GET", "/v1/history/0", 409)
    expect(c, checks, "reload_before_claim_refused_409", "POST", "/v1/reload", 409, {})

    # path traversal on claim -> 400, unknown version -> 404 (container must stay idle afterwards)
    expect_status(
        c, checks, out, "claim_traversal", "POST", "/v1/claim",
        {k: fill(b, fmt) for k, b in CLAIM_TRAVERSAL.items()}, 400,
    )
    expect(c, checks, "claim_missing_version_404", "POST", "/v1/claim", 404,
           {"tenant_id": a.tenant, "snapshot_version": "v999"})
    expect(c, checks, "claim_empty_tenant_422", "POST", "/v1/claim", 422, {"tenant_id": "", "snapshot_version": "v1"})
    hb = c.health()
    checks["idle_after_rejected_claims"] = hb["status"] == "idle" and hb["tenant_id"] is None
    if s3:
        # s3 mode refuses snapshot_dir; fixtures that fail verification leave the container idle
        # and the cache empty (the staging dir is removed on every error).
        expect(c, checks, "s3_claim_snapshot_dir_400", "POST", "/v1/claim", 400,
               {"tenant_id": a.tenant, "snapshot_dir": f"{a.tenant}/{a.v1}"})
        expect(c, checks, "s3_claim_corrupt_422", "POST", "/v1/claim", 422,
               {"tenant_id": a.tenant, "snapshot_version": a.corrupt_version})
        expect(c, checks, "s3_claim_wrong_tenant_manifest_422", "POST", "/v1/claim", 422,
               {"tenant_id": a.tenant, "snapshot_version": a.wrongtenant_version})
        expect(c, checks, "s3_claim_bad_manifest_sha_400", "POST", "/v1/claim", 400,
               {"tenant_id": a.tenant, "snapshot_version": a.v1, "manifest_sha256": "not-a-sha"})
        hb = c.health()
        checks["s3_idle_and_cache_empty_after_rejected_claims"] = (
            hb["status"] == "idle" and hb["tenant_id"] is None and hb.get("cache_bytes") == 0
        )

    # 2. claim v1
    st, cl, wall = c.post("/v1/claim", {"tenant_id": a.tenant, "snapshot_version": a.v1})
    if st != 200:
        print(f"claim failed: HTTP {st} {cl}")
    checks["claim_v1_200"] = st == 200 and cl.get("snapshot_version") == a.v1
    cl["http_e2e_ms"] = round(wall, 3)
    out["claim"] = cl
    out["dataset"] = cl.get("counts")
    h1 = c.health()
    out["health_after_claim"] = h1
    print(
        f"claim {a.tenant} {a.v1}: server {cl.get('claim_latency_ms')} ms (HTTP {wall:.3f} ms), "
        f"breakdown {cl.get('open_breakdown_ms')}, rss {h1['rss_mib']} MiB"
    )
    if not checks["claim_v1_200"]:
        return
    checks["claim_reports_latency_breakdown_counts"] = (
        isinstance(cl.get("claim_latency_ms"), (int, float)) and isinstance(cl.get("open_breakdown_ms"), dict)
        and isinstance(cl.get("counts"), dict)
    )
    checks["health_claimed_v1"] = (
        h1["status"] == "claimed" and h1["tenant_id"] == a.tenant and h1["bound_tenant"] == a.tenant
        and h1["snapshot_version"] == a.v1 and h1["active_snapshot_refs"] == 0
    )
    v1_manifest_sha = None
    if s3:
        f = cl.get("fetch") or {}
        v1_manifest_sha = f.get("manifest_sha256")
        checks["s3_cold_claim_cache_miss"] = (
            cl.get("snapshot_source") == "s3" and f.get("cache_hit") is False and (f.get("bytes") or 0) > 0
            and f.get("files") == 5 and isinstance(v1_manifest_sha, str) and len(v1_manifest_sha) == 64
        )
        checks["s3_cache_holds_claimed_snapshot"] = (h1.get("cache_bytes") or 0) >= (f.get("bytes") or 0) > 0
        print(f"s3 fetch: {f}")
    # The server's SNAPSHOT_ROOT as the server sees it (e.g. /snapshots inside the container);
    # the server is Linux, so use POSIX path rules whatever the client OS is.
    fmt["root"] = posixpath.dirname(posixpath.dirname(h1["snapshot_dir"]))
    out["server_snapshot_root"] = fmt["root"]
    counts = out["dataset"] or {}

    # 3. isolation: different tenant -> 409
    st, body, _ = c.post("/v1/claim", {"tenant_id": a.other_tenant, "snapshot_version": a.v1})
    checks["different_tenant_claim_409"] = st == 409
    out["isolation_check"] = {"http_status": st, "body": body}
    st, body, _ = c.post("/v1/claim", {"tenant_id": a.tenant, "snapshot_version": a.v1})
    checks["same_tenant_reclaim_idempotent_200"] = st == 200 and body.get("already_claimed") is True
    if s3 and v1_manifest_sha:
        # an idempotent claim must honour a manifest_sha256 pin: same sha -> 200, other sha -> 409
        st, body, _ = c.post("/v1/claim", {"tenant_id": a.tenant, "snapshot_version": a.v1,
                                           "manifest_sha256": v1_manifest_sha})
        checks["s3_idempotent_claim_matching_sha_200"] = st == 200 and body.get("already_claimed") is True
        st, _, _ = c.post("/v1/claim", {"tenant_id": a.tenant, "snapshot_version": a.v1,
                                        "manifest_sha256": "0" * 64})
        checks["s3_idempotent_claim_other_sha_409"] = st == 409
    expect(c, checks, "claimed_bad_tenant_id_400", "POST", "/v1/claim", 400, {"tenant_id": "../" + a.tenant})
    print(f"isolation: claim by {a.other_tenant} -> HTTP {out['isolation_check']['http_status']}")

    # read-only / file-access guards -> 400
    expect_status(c, checks, out, "cypher_reject", "POST", "/v1/cypher",
                  {k: {"query": q} for k, q in CYPHER_REJECT.items()}, 400)
    expect_status(c, checks, out, "sql_reject", "POST", "/v1/sql",
                  {k: {"query": q} for k, q in SQL_REJECT.items()}, 400)
    st, body, _ = c.post("/v1/sql", {"query": "SELECT count(*) AS n FROM nodes"})
    checks["sql_views_intact_after_rejects"] = st == 200 and body.get("row_count") == 1
    print(f"guards: {sum(v for k, v in checks.items() if k.startswith(('claim_traversal', 'cypher_reject', 'sql_reject')))}"
          f"/{len(CLAIM_TRAVERSAL) + len(CYPHER_REJECT) + len(SQL_REJECT)} rejected as expected")
    # keywords inside string literals must not trip the guards (no false positives)
    expect(c, checks, "cypher_keyword_in_string_allowed_200", "POST", "/v1/cypher", 200,
           {"query": "RETURN 'CREATE DELETE' AS s"})
    expect(c, checks, "sql_keyword_in_string_allowed_200", "POST", "/v1/sql", 200,
           {"query": "SELECT 'DROP TABLE nodes' AS s"})
    expect(c, checks, "cypher_syntax_error_400", "POST", "/v1/cypher", 400, {"query": "MATCH (n:Node RETURN n"})
    expect(c, checks, "sql_syntax_error_400", "POST", "/v1/sql", 400, {"query": "SELECT FROM WHERE"})
    expect(c, checks, "empty_query_422", "POST", "/v1/sql", 422, {"query": ""})

    # functional checks: response shapes, counts vs manifest, params, max_rows, history
    st, body = expect(c, checks, "cypher_node_count_200", "POST", "/v1/cypher", 200,
                      {"query": "MATCH (n:Node) RETURN count(n) AS n"})
    if st == 200:
        checks["cypher_response_shape"] = QUERY_KEYS <= set(body) and body["engine"] == "ladybug" \
            and body["snapshot_version"] == a.v1
        if "nodes" in counts:
            checks["cypher_node_count_matches_manifest"] = body["rows"] == [[counts["nodes"]]]
    st, body = expect(c, checks, "sql_node_count_200", "POST", "/v1/sql", 200,
                      {"query": "SELECT count(*) AS n FROM nodes"})
    if st == 200:
        checks["sql_response_shape"] = QUERY_KEYS <= set(body) and body["engine"] == "duckdb" \
            and body["columns"] == ["n"]
        if "nodes" in counts:
            checks["sql_node_count_matches_manifest"] = body["rows"] == [[counts["nodes"]]]
    if "history_rows" in counts:
        st, body = expect(c, checks, "sql_history_count_200", "POST", "/v1/sql", 200,
                          {"query": "SELECT count(*) FROM history"})
        checks["sql_history_count_matches_manifest"] = st == 200 and body["rows"] == [[counts["history_rows"]]]
    st, body = expect(c, checks, "sql_named_params_200", "POST", "/v1/sql", 200,
                      {"query": "SELECT count(*) FROM nodes WHERE id < $n", "params": {"n": 10}})
    checks["sql_named_params_result"] = st == 200 and body["rows"] == [[10]]
    st, body = expect(c, checks, "sql_max_rows_200", "POST", "/v1/sql", 200,
                      {"query": "SELECT id FROM nodes ORDER BY id", "max_rows": 5})
    checks["sql_max_rows_truncates"] = st == 200 and body["row_count"] == 5 and body["truncated"] is True
    st, body = expect(c, checks, "cypher_max_rows_200", "POST", "/v1/cypher", 200,
                      {"query": "MATCH (n:Node) RETURN n.id ORDER BY n.id", "max_rows": 5})
    checks["cypher_max_rows_truncates"] = st == 200 and body["row_count"] == 5 and body["truncated"] is True
    expect(c, checks, "max_rows_zero_422", "POST", "/v1/sql", 422, {"query": "SELECT 1", "max_rows": 0})

    st, body = expect(c, checks, "history_200", "GET", "/v1/history/0", 200, params={"days": 30})
    if st == 200:
        checks["history_response_shape"] = (
            HISTORY_KEYS <= set(body) and body["engine"] == "polars" and body["days"] == 30
            and body["columns"] == ["ts", "trust_score", "top_factor_id"]
            and set(body["summary"]) == {"min", "max", "mean", "last"}
        )
        checks["history_has_rows"] = body["row_count"] > 0
        out["history_sample"] = {k_: v for k_, v in body.items() if k_ != "rows"}
    st, body = expect(c, checks, "history_unknown_entity_200", "GET", "/v1/history/-1", 200)
    checks["history_unknown_entity_empty"] = st == 200 and body["row_count"] == 0 and body["summary"]["min"] is None
    expect(c, checks, "history_days_zero_422", "GET", "/v1/history/0", 422, params={"days": 0})
    expect(c, checks, "history_days_too_large_422", "GET", "/v1/history/0", 422, params={"days": 3651})
    expect(c, checks, "history_non_int_entity_422", "GET", "/v1/history/abc", 422)
    expect(c, checks, "history_encoded_path_traversal_404", "GET", "/v1/history/..%2F..%2Fetc%2Fpasswd", 404)
    checks["still_v1_after_guard_and_functional_checks"] = c.health()["snapshot_version"] == a.v1

    # 4. openCypher benchmarks
    rng = random.Random(a.seed)
    n_nodes = int((out["dataset"] or {}).get("nodes") or 1)
    k = a.runs + 3 + 5
    us = [rng.randrange(n_nodes) for _ in range(k)]
    ss = [rng.randrange(n_nodes) for _ in range(k)]
    ts = [rng.randrange(n_nodes) for _ in range(k)]

    def cy(q, params):
        return lambda i: c.post("/v1/cypher", {"query": q, "params": params(i)})

    print("openCypher over HTTP (POST /v1/cypher):")
    cypher = {
        "1hop_neighborhood": bench(c, "1-hop neighborhood", cy(Q_1HOP, lambda i: {"u": us[i]}), a.runs),
        "2hop_distinct": bench(c, "2-hop distinct", cy(Q_2HOP, lambda i: {"u": us[i]}), a.runs),
        "depth6_shortest_path": bench(
            c, "depth-6 shortest path", cy(Q_D6_SP, lambda i: {"s": ss[i], "t": ts[i]}), a.runs
        ),
        "filtered_2hop_aggregation": bench(c, "filtered 2-hop + aggregation", cy(Q_AGG, lambda i: {"u": us[i]}), a.runs),
    }
    found = 0
    for i in range(3, 3 + a.runs):
        st, body, _ = c.post("/v1/cypher", {"query": Q_D6_SP, "params": {"s": ss[i], "t": ts[i]}})
        found += 1 if st == 200 and body.get("row_count") else 0
    cypher["depth6_shortest_path"]["found_rate"] = f"{found}/{a.runs}"
    cypher["queries"] = {"1hop": Q_1HOP, "2hop": Q_2HOP, "depth6_shortest_path": Q_D6_SP, "filtered_2hop_agg": Q_AGG}
    out["cypher"] = cypher

    # 5. OLAP SQL
    print("OLAP SQL over HTTP (POST /v1/sql):")
    out["sql"] = {
        "duckdb_30d_top_entities_by_trust": bench(
            c, "DuckDB 30d top-20 trust", lambda i: c.post("/v1/sql", {"query": SQL_30D_TOP}), a.runs
        ),
        "query": SQL_30D_TOP,
    }
    st, body, _ = c.post("/v1/sql", {"query": SQL_30D_TOP})
    out["sql"]["sample_top3"] = body.get("rows", [])[:3]

    # 6. Polars history
    print("Polars time-series over HTTP (GET /v1/history/{id}?days=30):")
    ents = [rng.randrange(min(n_nodes, 10000)) for _ in range(k)]
    out["history"] = {
        "polars_30d_trust_series": bench(
            c, "Polars 30d history", lambda i: c.call("GET", f"/v1/history/{ents[i]}", params={"days": 30}), a.runs
        )
    }

    # 7. reload v1 -> v2 under concurrent read load (zero-downtime check)
    stop = threading.Event()
    conc = {"requests": 0, "errors": 0, "versions": {}, "error_samples": []}
    lock = threading.Lock()

    def worker(kind):
        wc = Client(a.base_url, timeout=a.timeout)
        j = 0
        while not stop.is_set():
            if kind == 0:
                st_, body_, _ = wc.post("/v1/cypher", {"query": Q_1HOP, "params": {"u": us[j % k]}})
            elif kind == 1:
                st_, body_, _ = wc.post("/v1/sql", {"query": SQL_30D_TOP})
            else:
                st_, body_, _ = wc.call("GET", f"/v1/history/{ents[j % k]}", params={"days": 30})
            ok = st_ == 200
            with lock:
                conc["requests"] += 1
                if ok:
                    ver = body_.get("snapshot_version")
                    conc["versions"][ver] = conc["versions"].get(ver, 0) + 1
                else:
                    conc["errors"] += 1
                    if len(conc["error_samples"]) < 5:
                        conc["error_samples"].append({"http_status": st_, "body": body_})
            j += 1

    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(3)]
    for t in threads:
        t.start()
    time.sleep(0.5)
    before = c.health()
    st, rl, wall = c.post("/v1/reload", {"snapshot_version": a.v2})
    time.sleep(0.5)
    stop.set()
    for t in threads:
        t.join()
    after = c.health()
    rl["http_e2e_ms"] = round(wall, 3)
    # The old snapshot is closed at the swap, or deferred until in-flight requests release it.
    # Afterwards the fd count must be back to the single-snapshot level seen after claim.
    closed_now = rl.get("old_snapshot_closed") is True
    fds_after, fds_claim = after.get("open_handles"), h1.get("open_handles")
    fds_ok = fds_after is None or fds_claim is None or fds_after <= fds_claim
    deferred_ok = not closed_now and (rl.get("old_snapshot_refs_at_swap") or 0) > 0 and fds_ok
    out["reload"] = {
        "response": rl,
        "http_status": st,
        "health_before": before,
        "health_after": after,
        "concurrent_load": conc,
        "old_snapshot_close": "immediate" if closed_now
        else ("deferred_until_inflight_requests_finished" if deferred_ok else "NOT CLOSED"),
    }
    checks["reload_v2_200"] = st == 200 and rl.get("snapshot_version") == a.v2
    checks["health_reports_v2"] = after["snapshot_version"] == a.v2 and after["tenant_id"] == a.tenant
    checks["reload_zero_errors_under_load"] = conc["errors"] == 0 and conc["requests"] > 0
    checks["old_snapshot_closed_after_reload"] = (closed_now or deferred_ok) and after["active_snapshot_refs"] == 0
    if s3:
        checks["s3_reload_v2_cache_miss"] = (rl.get("fetch") or {}).get("cache_hit") is False
    print(
        f"reload {a.v1} -> {a.v2}: HTTP {st}, server {rl.get('reload_latency_ms')} ms (HTTP {wall:.3f} ms); "
        f"concurrent requests {conc['requests']}, errors {conc['errors']}, versions served {conc['versions']}; "
        f"health snapshot_version={after['snapshot_version']}, handles {before['open_handles']} -> {after['open_handles']}"
    )

    # post-reload sanity queries on v2
    st, body, _ = c.post("/v1/cypher", {"query": "MATCH (n:Node) RETURN count(n) AS n"})
    checks["cypher_after_reload_v2"] = st == 200 and body.get("snapshot_version") == a.v2
    out["post_reload_node_count"] = body

    # different tenant still refused after reload
    st, body, _ = c.post("/v1/claim", {"tenant_id": a.other_tenant, "snapshot_version": a.v1})
    checks["different_tenant_claim_409_after_reload"] = st == 409

    out["rss_mib"] = {
        "idle": h0["rss_mib"],
        "after_claim_v1": h1["rss_mib"],
        "before_reload": before["rss_mib"],
        "after_reload_v2": after["rss_mib"],
    }

    # 8. reload validation while claimed: traversal -> 400, unknown version -> 404, state unchanged
    expect_status(c, checks, out, "reload_traversal", "POST", "/v1/reload",
                  {k_: fill(b, fmt) for k_, b in RELOAD_TRAVERSAL.items()}, 400)
    expect(c, checks, "reload_missing_version_404", "POST", "/v1/reload", 404, {"snapshot_version": "v999"})
    hr = c.health()
    checks["rejected_reloads_keep_v2"] = hr["snapshot_version"] == a.v2 and hr["reloads"] == after["reloads"]

    if s3:
        # negative fixtures and request errors while claimed: refused, v2 keeps serving
        neg = {
            "snapshot_dir": ({"snapshot_dir": f"{a.tenant}/{a.v1}"}, 400),
            "bad_manifest_sha_format": ({"snapshot_version": a.v1, "manifest_sha256": "xyz"}, 400),
            "wrong_manifest_sha": ({"snapshot_version": a.v1, "manifest_sha256": "0" * 64}, 422),
            "corrupt": ({"snapshot_version": a.corrupt_version}, 422),
            "wrong_tenant_manifest": ({"snapshot_version": a.wrongtenant_version}, 422),
            "huge": ({"snapshot_version": a.huge_version}, 413),
            "missing": ({"snapshot_version": "v999"}, 404),
        }
        results = {}
        for name, (body, exp) in neg.items():
            st, resp = expect(c, checks, f"s3_reload_{name}_{exp}", "POST", "/v1/reload", exp, body)
            results[name] = {"http_status": st, "error": resp.get("error") if isinstance(resp, dict) else resp}
        out["s3_negative_reloads"] = results
        st, body, _ = c.post("/v1/cypher", {"query": "MATCH (n:Node) RETURN count(n) AS n"})
        hn = c.health()
        checks["s3_keeps_serving_after_negative_fixtures"] = (
            st == 200 and body.get("snapshot_version") == a.v2 and hn["snapshot_version"] == a.v2
            and hn["reloads"] == after["reloads"]
        )
        # only the served version is cached (+ its 65-byte .verified marker): no staging leftovers
        v2_bytes = (rl.get("fetch") or {}).get("bytes") or 0
        checks["s3_no_leftover_cache_after_negative_fixtures"] = (
            v2_bytes > 0 and v2_bytes <= (hn.get("cache_bytes") or 0) <= v2_bytes + 4096
        )
        statuses = {k: v["http_status"] for k, v in results.items()}
        print(f"s3 negative reloads: {statuses}, cache_bytes {hn.get('cache_bytes')}")

    # explicit forms: absolute path as the server sees it, path relative to SNAPSHOT_ROOT
    # (s3 mode: pinned snapshot_version instead, then a same-version reload from the cache)
    if s3:
        st, body = expect(c, checks, "s3_reload_pinned_v1_200", "POST", "/v1/reload", 200,
                          {"snapshot_version": a.v1, "manifest_sha256": v1_manifest_sha})
        checks["s3_reload_pinned_v1_serves_v1"] = (
            st == 200 and body.get("snapshot_version") == a.v1
            and (body.get("fetch") or {}).get("manifest_sha256") == v1_manifest_sha
        )
    else:
        st, body = expect(c, checks, "reload_abs_server_path_200", "POST", "/v1/reload", 200,
                          {"snapshot_dir": posixpath.join(fmt["root"], a.tenant, a.v1)})
        checks["reload_abs_server_path_serves_v1"] = st == 200 and body.get("snapshot_version") == a.v1
    if a.v1 == "v1" and a.v2 == "v2":  # empty body -> v{seq+1}
        st, body = expect(c, checks, "reload_default_next_seq_200", "POST", "/v1/reload", 200, {})
        checks["reload_default_next_seq_serves_v2"] = st == 200 and body.get("snapshot_version") == "v2"
    if s3:
        # same version again: shares the cached dir; closing the old snapshot must not delete it
        cur_v = c.health()["snapshot_version"]
        st, body = expect(c, checks, "s3_reload_same_version_200", "POST", "/v1/reload", 200,
                          {"snapshot_version": cur_v})
        checks["s3_same_version_reload_cache_hit"] = (
            st == 200 and body.get("snapshot_version") == cur_v and (body.get("fetch") or {}).get("cache_hit") is True
        )
        st, body, _ = c.post("/v1/sql", {"query": "SELECT count(*) AS n FROM nodes"})
        hs = c.health()
        checks["s3_serves_after_same_version_reload"] = (
            st == 200 and body.get("row_count") == 1 and (hs.get("cache_bytes") or 0) > 0
        )
    else:
        st, body = expect(c, checks, "reload_relative_dir_200", "POST", "/v1/reload", 200,
                          {"snapshot_dir": f"{a.tenant}/{a.v2}"})
        checks["reload_relative_dir_serves_v2"] = st == 200 and body.get("snapshot_version") == a.v2
    hr = c.health()
    fds_now = hr.get("open_handles")
    checks["handles_stable_after_reloads"] = fds_now is None or fds_claim is None or fds_now <= fds_claim
    out["rss_mib"]["after_reloads"] = hr["rss_mib"]

    # 9. release -> idle, but the process stays bound to this tenant (ALLOW_TENANT_REUSE unset)
    st, body = expect(c, checks, "release_200", "POST", "/v1/release", 200)
    checks["release_closes_snapshot"] = (
        st == 200 and body.get("status") == "idle" and body.get("released_snapshot_closed") is True
        and body.get("bound_tenant") == a.tenant
    )
    expect(c, checks, "cypher_after_release_409", "POST", "/v1/cypher", 409, {"query": "RETURN 1"})
    expect(c, checks, "reload_after_release_409", "POST", "/v1/reload", 409, {})
    expect(c, checks, "different_tenant_claim_after_release_409", "POST", "/v1/claim", 409,
           {"tenant_id": a.other_tenant, "snapshot_version": a.v1})
    st, body = expect(c, checks, "release_when_idle_200", "POST", "/v1/release", 200)
    he = c.health()
    out["health_after_release"] = he
    out["rss_mib"]["after_release"] = he["rss_mib"]
    checks["idle_and_bound_after_release"] = (
        he["status"] == "idle" and he["tenant_id"] is None and he["bound_tenant"] == a.tenant
        and he["active_snapshot_refs"] == 0
    )
    if s3:
        checks["s3_cache_empty_after_release"] = he.get("cache_bytes") == 0
    print(f"release: status {he['status']}, bound_tenant {he['bound_tenant']}, rss {he['rss_mib']} MiB, "
          f"handles {he['open_handles']}")


def finish(a, c, out, checks):
    try:
        hf = c.health()
    except Exception as e:
        hf = {"error": f"{type(e).__name__}: {e}"}
    out["health_final"] = hf
    out.setdefault("rss_mib", {})
    out["rss_mib"]["final"] = hf.get("rss_mib")
    out["rss_mib"]["peak_vm_hwm"] = hf.get("peak_rss_mib")
    out["checks"] = checks
    out["failed_checks"] = sorted(k for k, v in checks.items() if not v)
    out["request_errors"] = c.errors
    out["checks_passed"] = sum(1 for v in checks.values() if v)
    out["checks_total"] = len(checks)
    out["all_checks_passed"] = bool(checks) and all(checks.values()) and not c.errors \
        and "fatal_error" not in out
    out_path = Path(a.out)
    if out_path.parent != Path("."):
        out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(out, indent=2, default=str))
    print("checks:", json.dumps(checks))
    if out["failed_checks"]:
        print("FAILED:", ", ".join(out["failed_checks"]))
    print(f"RSS MiB: {out['rss_mib']}")
    print(f"saved {out_path}; all_checks_passed={out['all_checks_passed']}")
    sys.exit(0 if out["all_checks_passed"] else 1)


if __name__ == "__main__":
    main()
