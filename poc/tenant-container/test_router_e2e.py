#!/usr/bin/env python3
"""End-to-end test + benchmark client for router.py in front of real app.py containers.

Python 3.9+ standard library only. Talks to an already-running router over HTTP (the router owns
the warm pool: ROUTER_DRIVER=podman on the MS-A2, or static prestarted containers). Writes a JSON
report and exits non-zero if any check fails.

    ROUTER_CLAIM_TOKEN=<token scoped to "*"> python3 test_router_e2e.py \
        --router-url http://127.0.0.1:8090 --tenants tenant-m,tenant-s \
        --sentinels @sentinels.json --admin-token "$ROUTER_ADMIN_TOKEN" \
        --idle-ttl 5 --reaper-interval 1 --out e2e_results_router.json

Phases (skip any with --skip a,b):
  preflight     router health, pool size, security basics (unauthenticated claim 401,
                snapshot_dir/traversal 400, /v1/pool 403)
  latency       claim -> release loop: client claim p50/p95/p99, backend claim_latency_ms, router
                overhead (client - backend), recycle time back to a full pool
  isolation     two tenants with distinct datasets claimed at once; cross-tenant tokens -> 401;
                every live count (nodes, edges, history_rows when known) matches that tenant's own
                claim["counts"] directly (with or without sentinels), and the external sentinels
  concurrency   concurrent claims of distinct tenants + same-tenant duplicates (exactly one 200),
                then claims against the exhausted pool -> 503 + Retry-After
  inflight      release while a slow SQL query is in flight (needs --admin-token: waits until /v1/pool
                shows inflight >= 1 for the slot, no blind sleep), then releases in the background and
                polls /v1/pool until the slot shows state=draining with inflight >= 1 (router-side
                proof of overlap): query completes, release drains, then the lease is dead
  reload        reload v1 -> v2 under concurrent Cypher/SQL traffic: zero failed requests, only the
                two expected versions served, v2 sentinels afterwards
  reaper        (only with --idle-ttl > 0) an idle lease expires after ROUTER_IDLE_TTL_S

Version checks: every successful claim must report the requested snapshot_version, and every query
response on that lease must report the same version (the reload-version after a reload).
--sentinels gives externally known per-tenant, per-version counts (from each snapshot's
manifest.json, recorded independently of the router), e.g.

    {"tenant-m": {"v1": {"nodes": 100009, "edges": 999954, "history_rows": 1200000},
                  "v2": {"nodes": 100009, "edges": 999954, "history_rows": 1200000}},
     "tenant-s": {"v1": {"nodes": 1000, "edges": 9000}}}

so a router that bound the wrong tenant or the wrong version fails even if it echoes the request.
Use different datasets (or different sizes for v1 / v2) to make the sentinels discriminating.

Needs >= 2 tenants with snapshots under the containers' /snapshots, each with --version (and
--reload-version for the reload phase). The claim token must be allowed for every tenant used,
including the synthetic e2e-ghost-* tenants of the exhaustion check (so: scope ["*"]).

Driver / reuse: with ROUTER_ALLOW_REUSE=0 (default) every release recycles a container, which only
the Podman driver can do; the static driver retires each released backend permanently. So a
no-reuse run requires ROUTER_DRIVER=podman, and the static driver requires ROUTER_ALLOW_REUSE=1
(backends started with ALLOW_TENANT_REUSE=1). Preflight checks this and aborts otherwise.
"""
from __future__ import annotations

import argparse
import http.client
import json
import math
import os
import platform
import random
import sys
import threading
import time
import urllib.parse
from datetime import datetime, timezone

Q_1HOP = "MATCH (a:Node {id: $u})-[r:EDGE]->(b:Node) RETURN b.id, b.label, b.trust_score"
SQL_COUNT_NODES = "SELECT count(*) AS n FROM nodes"
SQL_COUNT_EDGES = "SELECT count(*) AS n FROM edges"
SQL_COUNT_HISTORY = "SELECT count(*) AS n FROM history"
SENTINEL_SQL = {"nodes": SQL_COUNT_NODES, "edges": SQL_COUNT_EDGES, "history_rows": SQL_COUNT_HISTORY}
# Data-independent CPU-bound query (~6e8 row pairs): runs for on the order of a second or more on
# DUCKDB_THREADS=2, whatever the tenant's dataset size, so the in-flight phase can reliably observe
# the slot "draining" with inflight >= 1 while release waits. Keep it well under
# ROUTER_DRAIN_TIMEOUT_S; override with --slow-sql if the host is much faster or slower.
SLOW_SQL = (
    "SELECT count(*) AS n FROM range(25000) a(i), range(25000) b(j) "
    "WHERE (a.i * 31 + b.j) % 97 = 0"
)


def percentile(sorted_a, q):
    if not sorted_a:
        return float("nan")
    k = (len(sorted_a) - 1) * q / 100.0
    lo, hi = math.floor(k), math.ceil(k)
    return sorted_a[lo] + (sorted_a[hi] - sorted_a[lo]) * (k - lo)


def pct(samples):
    a = sorted(float(x) for x in samples if x is not None)
    if not a:
        return {"count": 0}
    return {
        "count": len(a),
        "p50_ms": round(percentile(a, 50), 3),
        "p95_ms": round(percentile(a, 95), 3),
        "p99_ms": round(percentile(a, 99), 3),
        "min_ms": round(a[0], 3),
        "max_ms": round(a[-1], 3),
        "mean_ms": round(sum(a) / len(a), 3),
    }


class Client:
    def __init__(self, base_url: str, claim_token: str | None, timeout: float = 120.0):
        u = urllib.parse.urlsplit(base_url)
        if u.scheme != "http" or not u.hostname:
            raise SystemExit("--router-url must be http://host:port")
        self.host, self.port = u.hostname, u.port or 80
        self.claim_token = claim_token
        self.timeout = timeout

    def req(self, method, path, body=None, token=None, headers=None):
        h = {"Accept": "application/json"}
        h.update(headers or {})
        if token:
            h["Authorization"] = f"Bearer {token}"
        data = None if body is None else json.dumps(body).encode()
        if data is not None:
            h["Content-Type"] = "application/json"
        conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        t0 = time.perf_counter()
        try:
            conn.request(method, path, body=data, headers=h)
            r = conn.getresponse()
            raw = r.read()
            ms = (time.perf_counter() - t0) * 1000
            hdrs = {k.lower(): v for k, v in r.getheaders()}
            status = r.status
        except (OSError, http.client.HTTPException) as e:
            return 0, {"error": f"{type(e).__name__}: {e}"}, {}, (time.perf_counter() - t0) * 1000
        finally:
            conn.close()
        try:
            j = json.loads(raw)
        except ValueError:
            j = {"raw": raw[:200].decode(errors="replace")}
        return status, j, hdrs, ms

    def claim(self, tenant, version, lease=None):
        headers = {"X-Lease-Token": lease} if lease else None
        return self.req("POST", "/v1/claim", {"tenant_id": tenant, "snapshot_version": version},
                        token=self.claim_token, headers=headers)

    def release(self, tenant, lease):
        return self.req("POST", f"/v1/tenants/{tenant}/release", token=lease)

    def sql(self, tenant, lease, query, params=None):
        body = {"query": query}
        if params:
            body["params"] = params
        return self.req("POST", f"/v1/tenants/{tenant}/sql", body, token=lease)

    def cypher(self, tenant, lease, query, params=None):
        return self.req("POST", f"/v1/tenants/{tenant}/cypher", {"query": query, "params": params or {}}, token=lease)

    def health(self):
        return self.req("GET", "/v1/health")


class Run:
    def __init__(self, args):
        self.args = args
        self.c = Client(args.router_url, args.claim_token)
        self.checks: list[dict] = []
        self.report: dict = {
            "started_at": datetime.now(timezone.utc).isoformat(),
            "router_url": args.router_url,
            "tenants": args.tenants,
            "sentinels": args.sentinels,
            "host": {"platform": platform.platform(), "machine": platform.machine(), "python": platform.python_version()},
            "phases": {},
        }
        self.pool_size = 0
        self.abort: str | None = None  # set by preflight when the router setup cannot run the full E2E

    # ------------------------------------------------------------------ helpers
    def check(self, name, ok, detail=None):
        self.checks.append({"name": name, "ok": bool(ok), "detail": detail})
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f"  ({detail})" if detail is not None and not ok else ""))
        return ok

    def free(self):
        st, body, _, _ = self.c.health()
        return body.get("free", 0) if st in (200, 503) else 0

    def wait_free(self, n, timeout=None):
        timeout = timeout or self.args.recycle_timeout
        t0 = time.monotonic()
        while time.monotonic() - t0 < timeout:
            if self.free() >= n:
                return (time.monotonic() - t0) * 1000
            time.sleep(0.05)
        return None

    def wait_pool_slot(self, pred, timeout, give_up=None, interval=0.005):
        """Poll the admin /v1/pool view until a slot row satisfies `pred`. Returns that row, or None on
        timeout or once `give_up()` is true (checked before each poll, after a final poll)."""
        t0 = time.monotonic()
        while time.monotonic() - t0 < timeout:
            stop = give_up is not None and give_up()
            st, body, _, _ = self.c.req("GET", "/v1/pool", token=self.args.admin_token)
            if st == 200:
                for s in body.get("pool") or []:
                    if pred(s):
                        return s
            if stop:
                return None
            time.sleep(interval)
        return None

    def claim_ok(self, tenant, version=None):
        version = version or self.args.version
        st, body, _, ms = self.c.claim(tenant, version)
        if st != 200:
            raise RuntimeError(f"claim {tenant} failed: HTTP {st} {body}")
        self.check(f"{tenant}: claimed snapshot_version == requested {version}",
                   body.get("snapshot_version") == version and body.get("tenant_id") == tenant,
                   {k: body.get(k) for k in ("tenant_id", "snapshot_version")})
        return body["lease_token"], body, ms

    def sentinel(self, tenant, version):
        return (self.args.sentinels.get(tenant) or {}).get(version) or {}

    def verify_served(self, tenant, version, lease, claim=None, label=""):
        """The lease serves `tenant` at `version`: every query reports that version, and the live counts
        match the external sentinels and, independently of any sentinel, the claim's own manifest
        counts. Returns the live counts.

        nodes and edges are always queried; history_rows is queried whenever a sentinel or the claim's
        manifest has it. Every live count that is available is compared directly with claim["counts"]
        (when a claim is given), so the manifest-isolation check holds even without --sentinels."""
        exp = self.sentinel(tenant, version)
        counts = (claim.get("counts") or {}) if claim is not None else {}
        keys = [k for k in ("nodes", "edges", "history_rows")
                if k in ("nodes", "edges") or k in exp or k in counts]
        got = {}
        for key in keys:
            st, body, _, _ = self.c.sql(tenant, lease, SENTINEL_SQL[key])
            ok = st == 200
            rows = body.get("rows") if ok else None
            got[key] = rows[0][0] if isinstance(rows, list) and rows and isinstance(rows[0], list) and rows[0] else None
            self.check(f"{tenant}{label}: {key} query served snapshot_version {version}",
                       ok and body.get("snapshot_version") == version, (st, body.get("snapshot_version")))
            if key in exp:
                self.check(f"{tenant}@{version}{label}: {key} == sentinel {exp[key]}", got[key] == exp[key], got[key])
            if claim is not None and key in counts:
                self.check(f"{tenant}@{version}{label}: live {key} == claim counts.{key}",
                           got[key] is not None and got[key] == counts[key], (got[key], counts[key]))
        if claim is not None:
            self.check(f"{tenant}@{version}{label}: claim reports manifest counts",
                       isinstance(claim.get("counts"), dict) and bool(claim.get("counts")), claim.get("counts"))
            for key, want in exp.items():
                if key in counts:
                    self.check(f"{tenant}@{version}{label}: claim counts.{key} == sentinel", counts[key] == want,
                               counts[key])
        return got

    # ------------------------------------------------------------------- phases
    def preflight(self):
        st, body, _, _ = self.c.health()
        self.check("router health 200", st == 200, body)
        self.pool_size = body.get("pool_size", 0)
        self.report["router"] = {k: body.get(k) for k in ("driver", "pool_size", "free", "slots", "allow_reuse",
                                                           "idle_ttl_s")}
        problem = setup_problem(body)
        self.check("router setup can run the full E2E (static driver needs ROUTER_ALLOW_REUSE=1)",
                   problem is None, problem)
        if problem is not None:
            self.abort = problem
            return
        text = json.dumps(body)
        self.check("health has no backend URLs", "127.0.0.1" not in text and "http://" not in text)
        t = self.args.tenants[0]
        st, _, _, _ = self.c.req("POST", "/v1/claim", {"tenant_id": t, "snapshot_version": self.args.version})
        self.check("claim without a claim token -> 401", st == 401, st)
        st, _, _, _ = self.c.req("POST", "/v1/claim", {"tenant_id": t, "snapshot_version": self.args.version},
                                 token="not-a-valid-claim-token")
        self.check("claim with a wrong claim token -> 401", st == 401, st)
        st, _, _, _ = self.c.req("GET", "/v1/tenants/nobody/history/abc?days=0")
        self.check("history without a lease + invalid params -> 401 (auth before validation)", st == 401, st)
        st, _, _, _ = self.c.req("POST", "/v1/claim", {"tenant_id": t, "snapshot_dir": f"{t}/v1"},
                                 token=self.c.claim_token)
        self.check("claim with snapshot_dir -> 400", st == 400, st)
        st, _, _, _ = self.c.req("POST", "/v1/claim", {"tenant_id": "../etc", "snapshot_version": "v1"},
                                 token=self.c.claim_token)
        self.check("claim with traversal tenant_id -> 400", st == 400, st)
        st, _, _, _ = self.c.req("GET", "/v1/pool")
        self.check("/v1/pool without admin token -> 403", st == 403, st)
        if self.args.admin_token:
            st, body, _, _ = self.c.req("GET", "/v1/pool", token=self.args.admin_token)
            self.check("/v1/pool with admin token -> 200", st == 200, st)
            self.report["pool_at_start"] = body.get("pool")
        self.check("pool has a free slot", self.free() >= 1, self.report["router"])

    def latency(self):
        a = self.args
        client_ms, backend_ms, router_ms, http_ms, recycle_ms, errors = [], [], [], [], [], []
        for i in range(a.claims):
            tenant = a.tenants[i % len(a.tenants)]
            if self.wait_free(1) is None:
                errors.append(f"iteration {i}: no free slot within {a.recycle_timeout}s")
                break
            st, body, _, ms = self.c.claim(tenant, a.version)
            if st != 200:
                errors.append(f"iteration {i}: claim HTTP {st} {body}")
                continue
            client_ms.append(ms)
            backend_ms.append(body.get("claim_latency_ms"))
            router_ms.append(body.get("router_latency_ms"))
            http_ms.append(body.get("backend_claim_http_ms"))
            if body.get("snapshot_version") != a.version or body.get("tenant_id") != tenant:
                errors.append(f"iteration {i}: claimed {body.get('tenant_id')}@{body.get('snapshot_version')}, "
                              f"requested {tenant}@{a.version}")
            st, q, _, _ = self.c.cypher(tenant, body["lease_token"], Q_1HOP, {"u": random.randrange(10000)})
            if st != 200:
                errors.append(f"iteration {i}: query HTTP {st}")
            elif q.get("snapshot_version") != a.version:
                errors.append(f"iteration {i}: query served version {q.get('snapshot_version')}, expected {a.version}")
            t0 = time.monotonic()
            st, rel, _, _ = self.c.release(tenant, body["lease_token"])
            if st != 200:
                errors.append(f"iteration {i}: release HTTP {st} {rel}")
            waited = self.wait_free(self.pool_size)
            if waited is not None:
                recycle_ms.append((time.monotonic() - t0) * 1000)
        overhead = [c - b for c, b in zip(client_ms, backend_ms) if b is not None]
        internal = [r - b for r, b in zip(router_ms, backend_ms) if r is not None and b is not None]
        result = {
            "iterations": a.claims,
            "client_claim": pct(client_ms),
            "backend_claim_latency": pct(backend_ms),
            "router_claim_latency": pct(router_ms),
            "backend_claim_http": pct(http_ms),
            "router_overhead_client_minus_backend": pct(overhead),
            "router_overhead_internal": pct(internal),
            "release_to_full_pool": pct(recycle_ms),
            "errors": errors[:20],
        }
        self.report["phases"]["latency"] = result
        print(f"  claim p50/p95/p99 = {result['client_claim'].get('p50_ms')}/{result['client_claim'].get('p95_ms')}"
              f"/{result['client_claim'].get('p99_ms')} ms; overhead p50 = "
              f"{result['router_overhead_client_minus_backend'].get('p50_ms')} ms")
        self.check("latency loop without errors", not errors, errors[:3])
        self.check("all latency claims succeeded", len(client_ms) == a.claims, len(client_ms))

    def isolation(self):
        a = self.args
        if len(a.tenants) < 2:
            return self.check("isolation needs >= 2 tenants", False, a.tenants)
        if self.wait_free(2) is None:
            return self.check("isolation needs 2 free slots", False, self.free())
        ta, tb = a.tenants[0], a.tenants[1]
        la, ca, _ = self.claim_ok(ta)
        lb, cb, _ = self.claim_ok(tb)
        try:
            res = {}
            for t, lease, claim in ((ta, la, ca), (tb, lb, cb)):
                got = self.verify_served(t, a.version, lease, claim)
                ok = got.get("nodes") is not None and got.get("edges") is not None
                self.check(f"{t}: own queries 200", ok, got)
                # verify_served already compared every live count with this claim's manifest counts
                res[t] = {**got, "claim_counts": claim.get("counts"), "sentinel": self.sentinel(t, a.version) or None}
            self.report["phases"]["isolation"] = res
            for t, wrong in ((ta, lb), (tb, la)):
                st, _, _, _ = self.c.sql(t, wrong, SQL_COUNT_NODES)
                self.check(f"{t}: other tenant's lease -> 401", st == 401, st)
                st, _, _, _ = self.c.release(t, wrong)
                self.check(f"{t}: release with other tenant's lease -> 401", st == 401, st)
            st, body, _, _ = self.c.claim(ta, a.version)
            self.check("re-claim of a bound tenant without its lease -> 409", st == 409 and "lease_token" not in body, st)
            st, body, _, _ = self.c.claim(ta, a.version, lease=la)
            self.check("re-claim with its own lease -> idempotent 200 at the same version",
                       st == 200 and body.get("already_claimed") and body.get("snapshot_version") == a.version,
                       (st, body))
            if a.expect_distinct:
                self.check("tenants serve distinct datasets", (res[ta]["nodes"], res[ta]["edges"]) !=
                           (res[tb]["nodes"], res[tb]["edges"]), res)
            text = json.dumps(self.c.health()[1])
            self.check("health does not leak tenant ids", ta not in text and tb not in text)
        finally:
            self.c.release(ta, la)
            self.c.release(tb, lb)
        self.wait_free(self.pool_size)

    def concurrency(self):
        a = self.args
        free = self.wait_free(self.pool_size) is not None and self.free()
        k = min(free or 0, len(a.tenants))
        if k < 1:
            return self.check("concurrency needs free slots", False, free)
        results: list[tuple] = []
        lock = threading.Lock()

        def claim(t):
            st, body, hdrs, ms = self.c.claim(t, a.version)
            with lock:
                results.append((t, st, body, hdrs, ms))

        jobs = list(a.tenants[:k]) + [a.tenants[0]] * a.duplicates
        threads = [threading.Thread(target=claim, args=(t,)) for t in jobs]
        t0 = time.perf_counter()
        for th in threads:
            th.start()
        for th in threads:
            th.join()
        wall_ms = (time.perf_counter() - t0) * 1000
        leases = {}
        for t, st, body, _, _ in results:
            if st == 200 and "lease_token" in body:
                leases.setdefault(t, []).append(body["lease_token"])
        try:
            self.check("each distinct tenant claimed exactly once", all(len(leases.get(t, [])) == 1
                                                                        for t in a.tenants[:k]),
                       {t: len(v) for t, v in leases.items()})
            dup_status = sorted(st for t, st, *_ in results if t == a.tenants[0])
            self.check("same-tenant concurrent claims: one 200, rest 409",
                       dup_status == [200] + [409] * a.duplicates, dup_status)
            wrong = [(t, body.get("tenant_id"), body.get("snapshot_version")) for t, st, body, _, _ in results
                     if st == 200 and (body.get("tenant_id") != t or body.get("snapshot_version") != a.version)]
            self.check("concurrent claims report the requested tenant and snapshot_version", not wrong, wrong)
            exhausted = k == free
            info = {"wall_ms": round(wall_ms, 3), "claims": len(jobs), "free_before": free, "distinct": k,
                    "statuses": sorted(st for _, st, *_ in results),
                    "claim_ms": pct([ms for _, st, _, _, ms in results if st == 200])}
            if exhausted:
                ghosts: list[tuple] = []

                def ghost(i):
                    st, _, hdrs, _ = self.c.claim(f"e2e-ghost-{i}", a.version)
                    with lock:
                        ghosts.append((st, hdrs.get("retry-after")))

                gthreads = [threading.Thread(target=ghost, args=(i,)) for i in range(4)]
                for th in gthreads:
                    th.start()
                for th in gthreads:
                    th.join()
                info["exhausted_statuses"] = ghosts
                self.check("exhausted pool -> 503 + Retry-After: 1", all(g == (503, "1") for g in ghosts), ghosts)
            else:
                info["exhausted_statuses"] = "skipped: fewer tenants than free slots"
                print(f"  (503 exhaustion skipped: {free} free slots, {len(a.tenants)} tenants)")
            self.report["phases"]["concurrency"] = info
        finally:
            for t, ls in leases.items():
                for lease in ls:
                    self.c.release(t, lease)
        self.wait_free(self.pool_size)

    def inflight(self):
        a = self.args
        if self.wait_free(1) is None:
            return self.check("inflight needs a free slot", False)
        if not a.admin_token:
            # The phase synchronizes on the router's own in-flight counter (GET /v1/pool), not a sleep.
            return self.check("inflight needs --admin-token (synchronizes via /v1/pool)", False)
        t = a.tenants[0]
        lease, _, _ = self.claim_ok(t)
        out = {}

        def slow():
            out["start"] = time.monotonic()
            out["query"] = self.c.sql(t, lease, a.slow_sql)
            out["end"] = time.monotonic()

        th = threading.Thread(target=slow)
        th.start()
        bound = self.wait_pool_slot(lambda s: s.get("tenant_id") == t and s.get("state") == "bound"
                                    and (s.get("inflight") or 0) >= 1, timeout=a.inflight_sync_timeout)
        self.check("router reports the slow query in flight (/v1/pool inflight >= 1) before release",
                   bound is not None, bound)
        rel = {}

        def release():
            rel["start"] = time.monotonic()
            rel["resp"] = self.c.release(t, lease)
            rel["end"] = time.monotonic()

        rth = threading.Thread(target=release)
        rth.start()
        # Router-side proof of overlap: while the release call is still pending, the same slot (later
        # generation) must show state "draining" with the query still counted in flight.
        draining = None
        if bound is not None:
            draining = self.wait_pool_slot(
                lambda s: s.get("slot") == bound["slot"] and s.get("state") == "draining"
                and (s.get("inflight") or 0) >= 1 and (s.get("generation") or 0) > bound["generation"],
                timeout=a.inflight_sync_timeout, give_up=lambda: not rth.is_alive())
        rth.join()
        th.join()
        st, body, _, rel_ms = rel["resp"]
        rel_start, rel_end = rel["start"], rel["end"]
        qst, qbody, _, qms = out["query"]
        self.report["phases"]["inflight"] = {"query_status": qst, "query_ms": round(qms, 3),
                                             "query_engine_ms": qbody.get("latency_ms"),
                                             "inflight_seen": bound and bound.get("inflight"),
                                             "draining_seen": draining and {k: draining.get(k) for k in
                                                                            ("state", "inflight", "generation")},
                                             "release_status": st, "release_ms": round(rel_ms, 3),
                                             "release_slot": body.get("slot")}
        self.check("router showed the slot draining with the query in flight (/v1/pool state=draining, "
                   "inflight >= 1) while release was pending", draining is not None,
                   ("never observed; use a slower --slow-sql", {"query_ms": round(qms, 3),
                                                                 "release_ms": round(rel_ms, 3)}))
        self.check("in-flight query completed with 200", qst == 200, (qst, qbody))
        self.check("release during in-flight query -> 200", st == 200, (st, body))
        self.check("release drained instead of timing out (slot not quarantined)",
                   body.get("slot") in ("free", "recycling"),
                   (body.get("slot"), "raise ROUTER_DRAIN_TIMEOUT_S above the slow query time"))
        # Release was sent while the query was in flight, so it can only finish after the query did.
        self.check("release waited for the in-flight query",
                   bound is not None and rel_start < out["end"] and rel_end - out["start"] >= 0.9 * (out["end"] - out["start"]),
                   {"release_ms": round(rel_ms, 3), "query_ms": round(qms, 3)})
        st, _, _, _ = self.c.sql(t, lease, SQL_COUNT_NODES)
        self.check("lease dead after release -> 401", st == 401, st)
        self.wait_free(self.pool_size)

    def reload(self):
        a = self.args
        if self.wait_free(1) is None:
            return self.check("reload needs a free slot", False)
        t = a.tenants[0]
        lease, _, _ = self.claim_ok(t, a.version)
        stop = threading.Event()
        stats = {"ok": 0, "errors": 0, "versions": {}, "error_samples": []}
        lock = threading.Lock()

        def traffic(i):
            rnd = random.Random(i)
            while not stop.is_set():
                if rnd.random() < 0.5:
                    st, body, _, _ = self.c.cypher(t, lease, Q_1HOP, {"u": rnd.randrange(10000)})
                else:
                    st, body, _, _ = self.c.sql(t, lease, SQL_COUNT_NODES)
                with lock:
                    if st == 200:
                        stats["ok"] += 1
                        v = body.get("snapshot_version")
                        stats["versions"][v] = stats["versions"].get(v, 0) + 1
                    else:
                        stats["errors"] += 1
                        if len(stats["error_samples"]) < 5:
                            stats["error_samples"].append((st, body))

        threads = [threading.Thread(target=traffic, args=(i,)) for i in range(a.reload_concurrency)]
        for th in threads:
            th.start()
        time.sleep(0.5)
        st, body, _, ms = self.c.req("POST", f"/v1/tenants/{t}/reload", {"snapshot_version": a.reload_version},
                                     token=lease)
        time.sleep(0.5)
        stop.set()
        for th in threads:
            th.join()
        try:
            if st == 200:  # after the swap the lease serves exactly the reload version
                self.verify_served(t, a.reload_version, lease, label=" after reload")
        finally:
            self.c.release(t, lease)
        self.report["phases"]["reload"] = {"reload_status": st, "reload_client_ms": round(ms, 3),
                                           "reload_latency_ms": body.get("reload_latency_ms"),
                                           "snapshot_version": body.get("snapshot_version"), **stats}
        self.check("reload under traffic -> 200 at the requested version",
                   st == 200 and body.get("snapshot_version") == a.reload_version
                   and body.get("tenant_id") == t, (st, body))
        self.check("zero failed requests during reload", stats["errors"] == 0, stats["error_samples"])
        self.check("traffic served by both versions", len(stats["versions"]) >= 2, stats["versions"])
        self.check("traffic served only the requested versions",
                   set(stats["versions"]) <= {a.version, a.reload_version}, stats["versions"])
        self.wait_free(self.pool_size)

    def reaper(self):
        a = self.args
        if a.idle_ttl <= 0:
            print("  (skipped: pass --idle-ttl matching the router's ROUTER_IDLE_TTL_S)")
            return
        if self.wait_free(1) is None:
            return self.check("reaper needs a free slot", False)
        t = a.tenants[0]
        lease, _, _ = self.claim_ok(t)
        t0 = time.monotonic()
        limit = a.idle_ttl + a.reaper_interval + 10
        expired_after = None
        # Probe without touching the lease: re-claiming with the lease would refresh activity.
        while time.monotonic() - t0 < limit:
            time.sleep(0.25)
            st, body, _, _ = self.c.claim(t, a.version)
            if st == 200:  # the old lease is gone and we just claimed afresh
                expired_after = time.monotonic() - t0
                self.c.release(t, body["lease_token"])
                break
        self.report["phases"]["reaper"] = {"idle_ttl_s": a.idle_ttl, "expired_after_s":
                                           round(expired_after, 3) if expired_after else None}
        self.check("idle lease reaped within TTL + reaper interval",
                   expired_after is not None and expired_after <= a.idle_ttl + a.reaper_interval + 5, expired_after)
        self.check("idle lease not reaped before TTL", expired_after is None or expired_after >= a.idle_ttl * 0.9,
                   expired_after)
        st, _, _, _ = self.c.sql(t, lease, SQL_COUNT_NODES)
        self.check("reaped lease -> 401", st == 401, st)
        self.wait_free(self.pool_size)

    def run(self):
        phases = ["preflight", "latency", "isolation", "concurrency", "inflight", "reload", "reaper"]
        skip = set(self.args.skip)
        for p in phases:
            if p in skip:
                continue
            print(f"== {p}")
            try:
                getattr(self, p)()
            except Exception as e:  # keep going: one broken phase must not hide the others
                self.check(f"{p} phase raised", False, f"{type(e).__name__}: {e}")
            if self.abort:
                print(f"!! aborting: {self.abort}")
                break
        if self.args.admin_token:
            self.report["pool_at_end"] = self.c.req("GET", "/v1/pool", token=self.args.admin_token)[1].get("pool")
        failed = [c for c in self.checks if not c["ok"]]
        self.report.update({"finished_at": datetime.now(timezone.utc).isoformat(), "checks": self.checks,
                            "passed": len(self.checks) - len(failed), "failed": len(failed)})
        with open(self.args.out, "w") as f:
            json.dump(self.report, f, indent=2, default=str)
        print(f"\nChecks: {len(self.checks) - len(failed)} / {len(self.checks)} passed -> {self.args.out}")
        return 0 if not failed else 1


def setup_problem(health: dict) -> str | None:
    """Why this router setup cannot run the full E2E, or None. With ROUTER_ALLOW_REUSE=0 a static
    backend is RETIRED permanently on its first release (the static driver cannot recycle it), so the
    latency/isolation/concurrency phases would drain the pool; only the Podman driver recycles."""
    if health.get("driver") == "static" and health.get("allow_reuse") is not True:
        return ("static driver with ROUTER_ALLOW_REUSE=0: every released backend is retired permanently, "
                "so the full E2E run cannot complete; use ROUTER_DRIVER=podman for a no-reuse run, or "
                "ROUTER_ALLOW_REUSE=1 (backends with ALLOW_TENANT_REUSE=1) for the static driver")
    return None


def load_sentinels(value: str) -> dict:
    """Parse --sentinels: inline JSON or @path. Validates the {tenant: {version: {key: int}}} shape."""
    if not value:
        return {}
    try:
        if value.startswith("@"):
            with open(value[1:]) as f:
                data = json.load(f)
        else:
            data = json.loads(value)
    except (OSError, ValueError) as e:
        raise argparse.ArgumentTypeError(f"invalid --sentinels: {e}") from None
    ok = isinstance(data, dict) and all(
        isinstance(vs, dict) and all(
            isinstance(c, dict) and all(k in SENTINEL_SQL and isinstance(n, int) for k, n in c.items())
            for c in vs.values())
        for vs in data.values())
    if not ok:
        raise argparse.ArgumentTypeError(
            '--sentinels must look like {"tenant": {"v1": {"nodes": 1, "edges": 2, "history_rows": 3}}}')
    return data


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--router-url", default=os.environ.get("ROUTER_URL", "http://127.0.0.1:8090"))
    p.add_argument("--tenants", default=os.environ.get("TENANTS", "tenant-m,tenant-s"),
                   type=lambda s: [x.strip() for x in s.split(",") if x.strip()])
    p.add_argument("--version", default="v1")
    p.add_argument("--reload-version", default="v2")
    p.add_argument("--admin-token", default=os.environ.get("ROUTER_ADMIN_TOKEN"))
    p.add_argument("--claim-token", default=os.environ.get("ROUTER_CLAIM_TOKEN"),
                   help="claim token allowed for all tenants used (scope [\"*\"]); env ROUTER_CLAIM_TOKEN")
    p.add_argument("--sentinels", default=os.environ.get("TENANT_SENTINELS", ""), type=load_sentinels,
                   help='externally known counts: JSON {"<tenant>": {"<version>": {"nodes": N, "edges": M, '
                        '"history_rows": H}}} or @file; env TENANT_SENTINELS')
    p.add_argument("--claims", type=int, default=20, help="claim/release iterations for the latency phase")
    p.add_argument("--duplicates", type=int, default=3, help="extra same-tenant claims in the concurrency phase")
    p.add_argument("--recycle-timeout", type=float, default=120.0)
    p.add_argument("--reload-concurrency", type=int, default=4)
    p.add_argument("--slow-sql", default=SLOW_SQL)
    p.add_argument("--inflight-sync-timeout", type=float, default=10.0,
                   help="max wait for /v1/pool to show the slow query in flight before releasing")
    p.add_argument("--idle-ttl", type=float, default=0.0, help="router ROUTER_IDLE_TTL_S (0 = skip reaper phase)")
    p.add_argument("--reaper-interval", type=float, default=5.0, help="router ROUTER_REAPER_INTERVAL_S")
    p.add_argument("--expect-distinct", action="store_true", help="fail if the first two tenants' datasets match")
    p.add_argument("--skip", default="", type=lambda s: [x.strip() for x in s.split(",") if x.strip()])
    p.add_argument("--out", default=os.environ.get("RESULTS_OUT", "e2e_results_router.json"))
    sys.exit(Run(p.parse_args()).run())


if __name__ == "__main__":
    main()
