#!/usr/bin/env python3
"""Benchmark client. Runs inside the client container (see Containerfile, run.sh).

Phases (run.sh calls them in order so it can measure the container between them):
  wait      poll until the database answers (or --timeout)
  load      schema + batched bulk load + count check            -> results JSON
  bench     write, point, 1/2/3-hop, shortest path, PageRank, concurrency
  finalize  merge run.sh metadata (images, digests, limits, host, footprint, errors)

Every operation's answer is checked against the generator's ground truth
(data/<size>/ops.json.gz). A workload passes its correctness check only if no
successful answer differs from the truth.
"""
from __future__ import annotations

import argparse
import csv
import gzip
import json
import math
import multiprocessing as mp
import os
import platform
import queue
import random
import sys
import time
import traceback
from array import array

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

import adapters  # noqa: E402
from adapters.base import NotSupported, QueryTimeout  # noqa: E402

SCHEMA_VERSION = 2


def utc():
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())


def log(*a):
    print(f"[{time.strftime('%H:%M:%S')}]", *a, file=sys.stderr, flush=True)


def pct(sorted_vals, p):
    if not sorted_vals:
        return None
    k = (len(sorted_vals) - 1) * p / 100.0
    lo, hi = math.floor(k), math.ceil(k)
    if lo == hi:
        return sorted_vals[int(k)]
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (k - lo)


def summarize(lat_s):
    """lat_s: latencies in seconds. Returns ms statistics."""
    v = sorted(x * 1000.0 for x in lat_s)
    if not v:
        return {"n": 0}
    return {
        "n": len(v),
        "mean_ms": sum(v) / len(v),
        "p50_ms": pct(v, 50),
        "p95_ms": pct(v, 95),
        "p99_ms": pct(v, 99),
        "min_ms": v[0],
        "max_ms": v[-1],
    }


class Paths:
    def __init__(self, a):
        self.data = os.path.join(a.data_dir, a.size)
        self.outdir = os.path.join(a.results_dir, a.host_tag)
        os.makedirs(self.outdir, exist_ok=True)
        self.result = os.path.join(self.outdir, f"{a.db}-{a.size}.json")
        self.samples = os.path.join(self.outdir, f"{a.db}-{a.size}.samples.json.gz")


def load_json(p, default=None):
    try:
        with open(p) as f:
            return json.load(f)
    except FileNotFoundError:
        return default


def save_json(p, obj):
    tmp = p + ".tmp"
    with open(tmp, "w") as f:
        json.dump(obj, f, indent=2, default=str)
    os.replace(tmp, p)


def load_samples(p):
    try:
        with gzip.open(p, "rt") as f:
            return json.load(f)
    except FileNotFoundError:
        return {}


def save_samples(p, s):
    with gzip.open(p, "wt") as f:
        json.dump(s, f)


def make_adapter(a):
    cfg = json.loads(a.cfg) if a.cfg else {}
    cfg.setdefault("query_timeout_s", a.query_timeout)
    cls = adapters.get(a.db)
    return cls(cfg), cfg


def base_result(a, ad):
    meta = load_json(os.path.join(HERE, "data", a.size, "meta.json")) or load_json(os.path.join(a.data_dir, a.size, "meta.json"))
    return {
        "schema": SCHEMA_VERSION,
        "db": a.db,
        "size": a.size,
        "host_tag": a.host_tag,
        "dataset": meta,
        "adapter": {
            "name": ad.name,
            "protocol": ad.protocol,
            "id_scheme": ad.id_scheme,
            "queries": ad.queries,
            "timeout_enforcement": ad.timeout_enforcement,
        },
        "config": {
            "batch_nodes": a.batch_nodes,
            "batch_edges": a.batch_edges,
            "query_timeout_s": a.query_timeout,
            "workload_budget_s": a.budget,
            "warmup_ops": 50,
            "conc_levels": a.conc_levels,
            "conc_duration_s": a.conc_duration,
            "conc_warmup_s": a.conc_warmup,
            "adapter_cfg": redact(json.loads(a.cfg) if a.cfg else {}),
        },
        "client": client_info(),
        "timestamps": {},
        "workloads": {},
        "errors": [],
    }


def redact(cfg):
    """Drop credentials from the adapter config before it goes into a result file."""
    return {k: ("<redacted>" if any(x in k.lower() for x in ("password", "secret", "token")) else v)
            for k, v in cfg.items()}


def client_info():
    info = {"python": platform.python_version(), "client_cpus": os.cpu_count(), "packages": {}}
    try:
        from importlib.metadata import distributions

        for d in distributions():
            n = d.metadata["Name"]
            if n and n.lower() in ("neo4j", "falkordb", "redis", "nebula3-python", "gremlinpython", "requests", "aiohttp"):
                info["packages"][n] = d.version
    except Exception:
        pass
    return info


# --------------------------------------------------------------------------- phases


def phase_wait(a):
    ad, _ = make_adapter(a)
    deadline = time.time() + a.timeout
    last = None
    while time.time() < deadline:
        try:
            if not hasattr(ad, "_connected"):
                ad.connect()
                ad._connected = True
            if ad.ping():
                log(f"{a.db} is up: {ad.version()}")
                return 0
        except NotSupported as e:
            log(f"{a.db}: not supported: {e}")
            return 3
        except Exception as e:
            last = e
            if hasattr(ad, "_connected"):
                del ad._connected
        time.sleep(2)
    log(f"{a.db} did not become ready in {a.timeout}s: {last}")
    return 2


def read_csv(path):
    with open(path, newline="") as f:
        r = csv.reader(f)
        next(r)
        for row in r:
            yield row


def phase_load(a):
    P = Paths(a)
    ad, _ = make_adapter(a)
    res = base_result(a, ad)
    samples = {}
    ad.connect()
    res["db_version"] = ad.version()
    res["timestamps"]["load_start_utc"] = utc()
    w = {}
    try:
        t = time.perf_counter()
        ad.setup_schema()
        w["schema_s"] = time.perf_counter() - t
        nodes = [(int(r[0]), r[1], int(r[2]), r[3]) for r in read_csv(os.path.join(P.data, "nodes.csv"))]
        edges = [(int(r[0]), int(r[1]), int(r[2])) for r in read_csv(os.path.join(P.data, "edges.csv"))]
        log(f"load {len(nodes)} nodes / {len(edges)} edges into {a.db}")
        nb, eb = [], []
        t0 = time.perf_counter()
        for i in range(0, len(nodes), a.batch_nodes):
            s = time.perf_counter()
            ad.load_nodes(nodes[i : i + a.batch_nodes])
            nb.append(time.perf_counter() - s)
        t1 = time.perf_counter()
        for i in range(0, len(edges), a.batch_edges):
            s = time.perf_counter()
            ad.load_edges(edges[i : i + a.batch_edges])
            eb.append(time.perf_counter() - s)
            if len(eb) % 100 == 0:
                log(f"  edges {i + a.batch_edges}/{len(edges)}")
        ad.finish_load()
        t2 = time.perf_counter()
        w.update(
            {
                "nodes": len(nodes),
                "edges": len(edges),
                "nodes_wall_s": t1 - t0,
                "edges_wall_s": t2 - t1,
                "wall_s": t2 - t0,
                "nodes_per_s": len(nodes) / (t1 - t0),
                "edges_per_s": len(edges) / (t2 - t1),
                "elements_per_s": (len(nodes) + len(edges)) / (t2 - t0),
                "node_batch": summarize(nb),
                "edge_batch": summarize(eb),
            }
        )
        samples["load_node_batches"] = [x * 1000 for x in nb]
        samples["load_edge_batches"] = [x * 1000 for x in eb]
        n, e = ad.counts()
        w["count_after_load"] = {"nodes": n, "edges": e}
        w["correct"] = {"pass": n == len(nodes) and e == len(edges), "expected": [len(nodes), len(edges)], "got": [n, e]}
        log(f"loaded in {t2 - t0:.1f}s ({w['elements_per_s']:.0f} el/s); counts {n}/{e} correct={w['correct']['pass']}")
    except Exception as e:
        w["error"] = f"{type(e).__name__}: {e}"
        res["errors"].append({"phase": "load", "error": w["error"], "trace": traceback.format_exc()[-2000:]})
        log("LOAD FAILED:", w["error"])
    res["workloads"]["load"] = w
    res["adapter"]["notes"] = ad.notes()
    res["timestamps"]["load_end_utc"] = utc()
    ad.close()
    save_json(P.result, res)
    save_samples(P.samples, samples)
    return 0 if "error" not in w else 1


def run_seq(name, fn, ops, warm, check, budget_s, log_every=0, qtimeout=None):
    """Run ops sequentially. fn(op) -> result; check(op, result) -> (ok, detail).

    Latency statistics count every timed-out op at the timeout value (right-censored),
    so a database that times out is never reported faster than one that answered.
    `ok_only` holds the statistics of the ops that answered in time. The workload's
    verdict (`correct.pass`) requires every planned op to have run, answered without
    error or timeout, and matched the ground truth.
    """
    w0 = time.perf_counter()
    for op in warm:
        if time.perf_counter() - w0 > min(120.0, budget_s / 4):
            break  # warmup is capped so a slow database still gets measured
        try:
            fn(op)
        except NotSupported:
            raise
        except Exception:
            pass
    lat, errs, timeouts, mism, examples = [], [], 0, 0, []
    censored = []  # latency charged to timed-out ops (s)
    started = time.perf_counter()
    done = 0
    aborted = None
    for op in ops:
        if time.perf_counter() - started > budget_s:
            aborted = f"workload budget {budget_s}s exhausted after {done} ops"
            break
        t = time.perf_counter()
        try:
            r = fn(op)
        except QueryTimeout as e:
            timeouts += 1
            done += 1
            censored.append(max(qtimeout or 0.0, time.perf_counter() - t))
            if len(examples) < 5:
                examples.append({"op": op if len(str(op)) < 300 else str(op)[:300], "timeout": str(e)[:200]})
            continue
        except NotSupported:
            raise
        except Exception as e:
            errs.append(f"{type(e).__name__}: {str(e)[:300]}")
            done += 1
            continue
        dt = time.perf_counter() - t
        done += 1
        if qtimeout and dt > qtimeout:
            # Over the per-query timeout although the database did not stop it.
            timeouts += 1
            censored.append(qtimeout)
            continue
        lat.append(dt)
        ok, detail = check(op, r)
        if not ok:
            mism += 1
            if len(examples) < 5:
                examples.append({"op": {k: v for k, v in op.items() if k != "out"}, "got": detail})
        if log_every and done % log_every == 0:
            log(f"  {name}: {done}/{len(ops)}")
    wall = time.perf_counter() - started
    s = summarize(lat + censored)
    complete = not errs and timeouts == 0 and not aborted and len(lat) == len(ops)
    s.update(
        {
            "latency_basis": "all completed ops; timeouts counted at the timeout value" if censored else "all completed ops",
            "ok_only": summarize(lat),
            "ops_planned": len(ops),
            "ops_run": done,
            "ok": len(lat),
            "errors": len(errs),
            "error_examples": sorted(set(errs))[:5],
            "timeouts": timeouts,
            "wall_s": wall,
            "throughput_ops_s": len(lat) / wall if wall > 0 else None,
            "complete": complete,
            "correct": {"checked": len(lat), "mismatches": mism, "answers_ok": mism == 0 and len(lat) > 0,
                        "pass": mism == 0 and complete, "examples": examples},
        }
    )
    if aborted:
        s["aborted"] = aborted
    return s, [x * 1000 for x in lat + censored]


def conc_worker(db, cfg, ids, wid, ready_q, go, start_at, warm, dur, out_q):
    try:
        ad = adapters.get(db)(cfg)
        ad.connect()
        ad.one_hop(ids[0]["id"])
    except Exception as e:
        ready_q.put(("err", wid, f"{type(e).__name__}: {e}"))
        return
    ready_q.put(("ok", wid, None))
    go.wait()
    t_start = start_at.value
    while time.time() < t_start:
        time.sleep(0.001)
    end_warm = t_start + warm
    end = end_warm + dur
    lat = array("d")
    errors = mism = 0
    err_ex = None
    i = (wid * 7919) % len(ids)
    cpu0 = None
    while True:
        now = time.time()
        if now >= end:
            break
        if cpu0 is None and now >= end_warm:
            cpu0 = time.process_time()
        op = ids[i]
        i = (i + 1) % len(ids)
        t = time.perf_counter()
        try:
            r = ad.one_hop(op["id"])
        except Exception as e:
            errors += 1
            err_ex = err_ex or f"{type(e).__name__}: {str(e)[:200]}"
            time.sleep(min(0.5, 0.01 * errors))  # back off instead of spinning
            continue
        dt = time.perf_counter() - t
        if now >= end_warm and time.time() <= end:
            lat.append(dt)
            if len(r) != op["deg"]:
                mism += 1
    cpu = time.process_time() - (cpu0 if cpu0 is not None else time.process_time())
    ad.close()
    out_q.put({"wid": wid, "lat": lat.tobytes(), "errors": errors, "mism": mism, "cpu_s": cpu, "err": err_ex})


def run_concurrency(a, cfg, conc_ids, level):
    ctx = mp.get_context("spawn")
    ready_q, out_q = ctx.Queue(), ctx.Queue()
    go = ctx.Event()
    start_at = ctx.Value("d", 0.0)
    procs = [
        ctx.Process(
            target=conc_worker,
            args=(a.db, cfg, conc_ids, w, ready_q, go, start_at, a.conc_warmup, a.conc_duration, out_q),
            daemon=True,
        )
        for w in range(level)
    ]
    for p in procs:
        p.start()
    try:
        errs = []
        for _ in range(level):
            try:
                st, wid, e = ready_q.get(timeout=180)
            except queue.Empty:
                raise RuntimeError("a concurrency worker did not report ready within 180 s (died?)")
            if st != "ok":
                errs.append(e)
        if errs:
            raise RuntimeError(f"{len(errs)} workers failed to start: {errs[0]}")
        start_at.value = time.time() + 0.5
        go.set()
        try:
            results = [out_q.get(timeout=a.conc_warmup + a.conc_duration + 600) for _ in range(level)]
        except queue.Empty:
            raise RuntimeError("a concurrency worker did not report results (died?)")
        for p in procs:
            p.join(timeout=30)
    finally:
        # Never leave workers blocked in go.wait() holding connections.
        go.set()
        for p in procs:
            if p.is_alive():
                p.kill()
    lat = array("d")
    for r in results:
        x = array("d")
        x.frombytes(r["lat"])
        lat.extend(x)
    s = summarize(lat)
    total_cpu = sum(r["cpu_s"] for r in results)
    s.update(
        {
            "clients": level,
            "duration_s": a.conc_duration,
            "ops": len(lat),
            "ops_per_s": len(lat) / a.conc_duration,
            "errors": sum(r["errors"] for r in results),
            "error_example": next((r["err"] for r in results if r["err"]), None),
            "client_cpu_s": total_cpu,
            "client_cpu_cores": total_cpu / a.conc_duration,
            "client_host_cpus": os.cpu_count(),
            "complete": sum(r["errors"] for r in results) == 0 and len(lat) > 0,
            "correct": {
                "checked": len(lat),
                "mismatches": sum(r["mism"] for r in results),
                "answers_ok": sum(r["mism"] for r in results) == 0 and len(lat) > 0,
                "pass": sum(r["mism"] for r in results) == 0 and len(lat) > 0
                and sum(r["errors"] for r in results) == 0,
            },
        }
    )
    rnd = random.Random(0)
    sample = list(lat) if len(lat) <= 50000 else rnd.sample(list(lat), 50000)
    return s, [x * 1000 for x in sample]


# PageRank parameters requested from every database that ships PageRank. Each adapter
# records what its API actually accepted (adapter.pagerank_params).
PR_PARAMS = {"damping": 0.85, "max_iterations": 50, "tolerance": 1e-6}
PR_TOP_K = 10
PR_MIN_TOP_OVERLAP = 8      # of the reference top 10
PR_MAX_L1 = 0.05            # sum |p - p_ref| after normalising both to sum 1 (of 2.0 max)


def check_pagerank(scores, truth, n_nodes):
    """scores: {id: score}. Compared, after normalising to sum 1, with the generator's
    reference PageRank; the closer of its two dangling-node variants is used."""
    c = {"pass": False, "scored_nodes": len(scores)}
    if not truth or "graphs" not in truth:
        c["error"] = "dataset has no reference PageRank (regenerate with this gen.py)"
        return c
    # The graph after the write workload, or without it if that workload was not run.
    gname = next((k for k, v in truth["graphs"].items() if v["nodes"] == len(scores)), "after_writes")
    graph = truth["graphs"][gname]
    c.update({"reference_graph": gname, "expected_nodes": graph["nodes"]})
    tot = sum(v for v in scores.values() if v is not None) or 0.0
    if tot <= 0:
        c["error"] = "no positive scores returned"
        return c
    norm = {k: v / tot for k, v in scores.items() if v is not None}
    top_got = set(sorted(norm, key=lambda i: -norm[i])[:PR_TOP_K])
    best = None
    for name, ref in graph["variants"].items():
        l1 = sum(abs(norm.get(i, 0.0) - ref[i]) for i in range(len(ref)))
        top_ref = set(sorted(range(len(ref)), key=lambda i: -ref[i])[:PR_TOP_K])
        cand = {"variant": name, "l1_error": l1, "top_overlap": len(top_ref & top_got)}
        if best is None or l1 < best["l1_error"]:
            best = cand
    c.update(best)
    c.update({"top_k": PR_TOP_K, "thresholds": {"min_top_overlap": PR_MIN_TOP_OVERLAP, "max_l1": PR_MAX_L1},
              "reference_damping": truth.get("damping")})
    c["pass"] = (len(scores) == graph["nodes"] and best["top_overlap"] >= PR_MIN_TOP_OVERLAP
                 and best["l1_error"] <= PR_MAX_L1)
    return c


def phase_bench(a):
    P = Paths(a)
    res = load_json(P.result)
    ad, cfg = make_adapter(a)
    if res is None:
        res = base_result(a, ad)
    samples = load_samples(P.samples)
    with gzip.open(os.path.join(P.data, "ops.json.gz"), "rt") as f:
        ops = json.load(f)
    meta = res.get("dataset") or {}
    W = res.setdefault("workloads", {})
    want = set(a.workloads.split(",")) if a.workloads != "all" else None
    res["timestamps"]["bench_start_utc"] = utc()
    ad.connect()
    rnd = random.Random(7)
    warm_ids = ops["warmup_ids"]

    def record(key, fn):
        if want is not None and key not in want:
            return
        log(f"workload {key}")
        t0 = utc()
        try:
            s, smp = fn()
            s["started_utc"] = t0
            W[key] = s
            if smp is not None:
                samples[key] = smp
            c = s.get("correct", {})
            log(f"  {key}: p50={s.get('p50_ms')} p99={s.get('p99_ms')} ok={s.get('ok', s.get('ops'))} "
                f"err={s.get('errors')} to={s.get('timeouts')} correct={c.get('pass')}")
        except NotSupported as e:
            W[key] = {"status": "n/a", "reason": str(e)}
            log(f"  {key}: N/A ({e})")
        except Exception as e:
            W[key] = {"status": "error", "error": f"{type(e).__name__}: {e}"}
            res["errors"].append({"phase": key, "error": W[key]["error"], "trace": traceback.format_exc()[-2000:]})
            log(f"  {key}: ERROR {e}")
        save_json(P.result, res)
        save_samples(P.samples, samples)

    # 2. single writes
    def w_write():
        before = None
        try:
            before = ad.counts()
        except Exception as e:
            before_err = f"{type(e).__name__}: {e}"
        s, smp = run_seq("write", lambda op: ad.write_one(op), ops["write"], [], lambda op, r: (True, None), a.budget)
        c = {"checked": s["ok"], "pass": False}
        try:
            if before is None:
                c["error"] = f"counts before the write workload failed: {before_err}"
            else:
                after = ad.counts()
                exp = (before[0] + s["ok"], before[1] + s["ok"])
                c.update({"counts_before": before, "counts_after": after, "expected_after": exp,
                          "mismatches": 0 if tuple(after) == exp else 1})
                # spot check one written node
                op = ops["write"][0]
                got = ad.point_read(op["id"])
                nb = ad.one_hop(op["id"])
                c["spot_check"] = {"node": got, "out": nb}
                spot = bool(got) and got.get("name") == op["name"] and nb == [op["dst"]]
                # Errored or timed-out writes may or may not have committed: only a run in
                # which every write succeeded can pass.
                c["pass"] = tuple(after) == exp and spot and s["complete"]
        except Exception as e:
            c["error"] = f"{type(e).__name__}: {e}"
        s["correct"] = c
        return s, smp

    record("write", w_write)

    # 3. point read
    warm_point = [{"id": i} for i in warm_ids]

    def chk_point(op, r):
        if r is None:
            return False, None
        try:
            age_ok = int(r.get("age")) == op["age"]
        except (TypeError, ValueError):
            age_ok = False
        ok = r.get("name") == op["name"] and age_ok and r.get("city") == op["city"]
        return ok, r

    record("point", lambda: run_seq("point", lambda op: ad.point_read(op["id"]), ops["point"], warm_point, chk_point, a.budget))

    # 4. 1-hop
    def chk_hop1(op, r):
        ok = sorted(r) == op["out"]
        return ok, None if ok else {"n": len(r), "expected_n": len(op["out"])}

    record("hop1", lambda: run_seq("hop1", lambda op: ad.one_hop(op["id"]), ops["hop1"], warm_point, chk_hop1, a.budget))

    # 5/6. k-hop
    def chk_count(op, r):
        return r == op["count"], r

    record("hop2", lambda: run_seq("hop2", lambda op: ad.khop_count(op["id"], 2), ops["hop2"], warm_point, chk_count, a.budget, qtimeout=a.query_timeout))
    record("hop3", lambda: run_seq("hop3", lambda op: ad.khop_count(op["id"], 3), ops["hop3"], warm_point, chk_count, a.budget, log_every=25, qtimeout=a.query_timeout))

    # 7. shortest path
    d = ops["sp_max_depth"]
    n_nodes = meta.get("nodes") or 0
    warm_sp = [{"a": warm_ids[i], "b": warm_ids[-1 - i]} for i in range(len(warm_ids)) if warm_ids[i] != warm_ids[-1 - i]]

    def chk_sp(op, r):
        return r == op["len"], r

    record("sp", lambda: run_seq("sp", lambda op: ad.shortest_path(op["a"], op["b"], d), ops["sp"], warm_sp, chk_sp, a.budget, log_every=25, qtimeout=a.query_timeout))

    # 8. PageRank
    def w_pr():
        truth = ops.get("pagerank")
        t = time.perf_counter()
        scores = ad.pagerank(PR_PARAMS)
        dt = time.perf_counter() - t
        out = {"wall_s": dt, "scored_nodes": len(scores), "params_requested": PR_PARAMS,
               "params_used": ad.pagerank_params(PR_PARAMS)}
        out["correct"] = check_pagerank(scores, truth, meta.get("nodes"))
        return out, None

    record("pagerank", w_pr)

    # 9. concurrency
    ad.close()
    conc = ops["conc"]
    for lvl in [int(x) for x in a.conc_levels.split(",") if x]:
        record(f"conc{lvl}", lambda lvl=lvl: run_concurrency(a, cfg, conc, lvl))

    res["timestamps"]["bench_end_utc"] = utc()
    save_json(P.result, res)
    save_samples(P.samples, samples)
    return 0


def _int(x):
    try:
        return int(x)
    except (TypeError, ValueError):
        return None


def parse_meta(d):
    """Read the metadata directory run.sh writes (plain text, no host Python needed)."""
    m = {"errors": []}
    if not d or not os.path.isdir(d):
        return m

    def rd(name):
        try:
            with open(os.path.join(d, name)) as f:
                return f.read()
        except FileNotFoundError:
            return None

    host = {}
    for line in (rd("host.env") or "").splitlines():
        if "=" in line:
            k, v = line.split("=", 1)
            host[k] = v
    m["host"] = host
    imgs = []
    for line in (rd("images.tsv") or "").splitlines():
        parts = line.split("\t")
        if len(parts) >= 2:
            imgs.append({"image": parts[0], "digest": parts[1], "id": parts[2] if len(parts) > 2 else None})
    m["images"] = imgs
    v = rd("db_version.txt")
    if v:
        m["db_version_cmd"] = v.strip()[-500:]
    m["errors"] = [x for x in (rd("errors.txt") or "").splitlines() if x.strip()]
    sk = rd("skip.txt")
    if sk:
        m["skipped"] = sk.strip()
    st = rd("start.log")
    if st:
        m["start_log_tail"] = st[-1500:]
    fp = {}
    for name in sorted(os.listdir(d)):
        if not (name.startswith("footprint-") and name.endswith(".tsv")):
            continue
        label = name[len("footprint-"):-4]
        e = {"containers": [], "volume_bytes": None}
        for line in (rd(name) or "").splitlines():
            parts = line.split("\t")
            if parts[0] == "container":
                parts += [""] * 7
                e["containers"].append({
                    "name": parts[1], "podman_mem_usage": parts[2], "anon_bytes": _int(parts[3]),
                    "file_bytes": _int(parts[4]), "peak_bytes": _int(parts[5]), "current_bytes": _int(parts[6]),
                })
            elif parts[0] == "volume":
                e["volume_bytes"] = _int(parts[2]) if len(parts) > 2 else None
        e["rss_bytes"] = sum(c["anon_bytes"] or 0 for c in e["containers"]) or None
        e["mem_current_bytes"] = sum(c["current_bytes"] or 0 for c in e["containers"]) or None
        e["mem_peak_bytes"] = sum(c["peak_bytes"] or 0 for c in e["containers"]) or None
        fp[label] = e
    m["footprint"] = fp
    return m


def phase_finalize(a):
    P = Paths(a)
    res = load_json(P.result)
    meta = parse_meta(a.meta)
    if res is None:
        res = {"schema": SCHEMA_VERSION, "db": a.db, "size": a.size, "host_tag": a.host_tag,
               "workloads": {}, "errors": [], "timestamps": {}}
        if not meta.get("skipped"):
            try:
                ad, _ = make_adapter(a)
                res = base_result(a, ad)
            except Exception as e:  # adapter import failed: still write a record
                res["errors"].append({"phase": "adapter", "error": str(e)})
    res["run"] = meta
    if meta.get("db_version_cmd") and meta["db_version_cmd"] not in str(res.get("db_version", "")):
        res["db_version"] = f"{res.get('db_version', '')} [{meta['db_version_cmd']}]".strip()
    for e in meta.get("errors", []):
        res["errors"].append({"phase": "run.sh", "error": e})
    W = res.get("workloads", {})
    if "after_load" in meta.get("footprint", {}):
        f = meta["footprint"]["after_load"]
        W["footprint"] = {"rss_bytes": f["rss_bytes"], "mem_current_bytes": f["mem_current_bytes"],
                          "volume_bytes": f["volume_bytes"], "mem_peak_bytes": f["mem_peak_bytes"]}
    bad = [k for k, v in W.items() if isinstance(v, dict) and (v.get("status") == "error" or "error" in v)]
    wrong = [k for k, v in W.items() if isinstance(v, dict) and isinstance(v.get("correct"), dict)
             and v["correct"].get("answers_ok", v["correct"].get("pass")) is False]
    incomplete = [k for k, v in W.items() if isinstance(v, dict) and v.get("complete") is False]
    if meta.get("skipped"):
        res["status"] = "skipped"
        res["skip_reason"] = meta["skipped"]
    elif not W or "load" not in W or "error" in W.get("load", {}):
        res["status"] = "failed"
    elif bad or wrong or incomplete or res["errors"]:
        res["status"] = "partial"
    else:
        res["status"] = "ok"
    res["failed_workloads"] = bad
    res["incorrect_workloads"] = wrong
    res["incomplete_workloads"] = incomplete
    res.setdefault("timestamps", {})["finalized_utc"] = utc()
    save_json(P.result, res)
    log(f"{a.db}-{a.size}: status={res['status']} errors={len(res['errors'])} incorrect={wrong} "
        f"incomplete={incomplete} -> {P.result}")
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--phase", required=True, choices=["wait", "load", "bench", "finalize"])
    ap.add_argument("--db", required=True)
    ap.add_argument("--size", default="S")
    ap.add_argument("--host-tag", default=platform.machine())
    ap.add_argument("--cfg", default="{}", help="adapter config JSON (ports etc.)")
    ap.add_argument("--data-dir", default=os.path.join(HERE, "data"))
    ap.add_argument("--results-dir", default=os.path.join(HERE, "results"))
    ap.add_argument("--batch-nodes", type=int, default=int(os.environ.get("GDBE_BATCH_NODES", 1000)))
    ap.add_argument("--batch-edges", type=int, default=int(os.environ.get("GDBE_BATCH_EDGES", 2000)))
    ap.add_argument("--query-timeout", type=float, default=float(os.environ.get("GDBE_QUERY_TIMEOUT_S", 30)))
    ap.add_argument("--budget", type=float, default=float(os.environ.get("GDBE_WORKLOAD_BUDGET_S", 900)),
                    help="max seconds per sequential workload; the rest is recorded as not run")
    ap.add_argument("--workloads", default=os.environ.get("GDBE_WORKLOADS", "all"))
    ap.add_argument("--conc-levels", default=os.environ.get("GDBE_CONC_LEVELS", "1,8,32"))
    ap.add_argument("--conc-duration", type=float, default=float(os.environ.get("GDBE_CONC_DURATION_S", 20)))
    ap.add_argument("--conc-warmup", type=float, default=float(os.environ.get("GDBE_CONC_WARMUP_S", 3)))
    ap.add_argument("--timeout", type=float, default=300, help="wait phase timeout")
    ap.add_argument("--meta", help="run.sh metadata directory (finalize)")
    a = ap.parse_args()
    fn = {"wait": phase_wait, "load": phase_load, "bench": phase_bench, "finalize": phase_finalize}[a.phase]
    try:
        sys.exit(fn(a))
    except KeyboardInterrupt:
        # run.sh treats exit status 130 as Ctrl-C (bash skips its own INT trap when the
        # child handled SIGINT itself).
        log("interrupted")
        sys.exit(130)


if __name__ == "__main__":
    main()
