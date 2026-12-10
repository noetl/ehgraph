#!/usr/bin/env python3
"""Aggregate results/<host>/<db>-<size>.json into:

  results/summary.csv
  results/summary.md
  results/charts/<host>-<size>-{load,read_latency,write_latency,concurrency,footprint}.png
  results/charts/compare-<size>-<hostA>-vs-<hostB>.png   (when two hosts have results)

results/<host>/.meta-* (run.sh metadata), logs/ and charts/ are ignored.

Run inside the client image (matplotlib is installed there):
  podman run --rm -v "$PWD":/bench -w /bench localhost/gdbe-client:<tag> python report.py
Runs that used GDBE_WORKLOADS: pass the same filter (--workloads LIST or --workloads HOST=LIST),
or the workloads they skipped are reported as INCOMPLETE (not run).
"""
from __future__ import annotations

import argparse
import csv
import glob
import json
import os
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))

# Reference palette (validated categorical slots 1-2), text inks, sequential blue ramp.
BLUE, ORANGE = "#257de0", "#f47230"
INK, INK2, GRID = "#191919", "#666666", "#e6e6e6"
SEQ3 = ["#a9cdf4", "#5b9fea", "#1a5bb0"]  # light -> dark: 1, 8, 32 clients

READS = [("point", "Point read"), ("hop1", "1-hop"), ("hop2", "2-hop count"), ("hop3", "3-hop count"), ("sp", "Shortest path")]
SEQ_WORKLOADS = ("write",) + tuple(k for k, _ in READS)
GREY = "#b3b3b3"  # bars of incomplete or incorrect workloads
# host-comparison metric -> the row() flag that qualifies it
COMPARE_FLAG = {"load_elements_per_s": "load_flag", "hop1_p50_ms": "hop1_flag",
                "hop3_p50_ms": "hop3_flag", "conc32_ops_s": "conc32_flag"}


def g(d, *path, default=None):
    for p in path:
        if not isinstance(d, dict) or p not in d:
            return default
        d = d[p]
    return d


def load_results(root):
    """results/<host>/<db>-<size>.json only. run.sh's results/<host>/.meta-* directories
    (adapter config, start logs), logs/ and charts/ are never read."""
    out = []
    for p in sorted(glob.glob(os.path.join(root, "*", "*.json"))):
        rel = os.path.relpath(p, root).split(os.sep)
        if any(part.startswith(".") for part in rel) or rel[0] in ("charts", "logs"):
            continue
        if p.endswith(".tmp"):
            continue
        try:
            r = json.load(open(p))
        except Exception:
            continue
        if "db" in r and "workloads" in r:
            out.append(r)
    return out


def write_answers_ok(v, c):
    """The write check in bench.py has no answers_ok and its pass requires complete, so a
    write run with one timeout would read WRONG although the counts are exact. Judge the
    answers alone here: exact counts plus a plausible spot check = answers ok (the timeouts
    then make it INCOMPLETE). None = the check itself could not run."""
    if "answers_ok" in c:
        return c["answers_ok"]
    if c.get("pass"):
        return True
    if c.get("mismatches") is None:
        return None
    if c["mismatches"] != 0:
        return False
    if v.get("complete") is False:
        sc = c.get("spot_check") or {}
        return bool(sc.get("node")) and isinstance(sc.get("out"), list) and len(sc["out"]) == 1
    return False  # complete, counts exact, pass false: the spot check failed


def wrong_answers(v, key=None):
    c = v.get("correct") if isinstance(v, dict) else None
    if not isinstance(c, dict):
        return False
    if key == "write":
        return write_answers_ok(v, c) is False
    return c.get("answers_ok", c.get("pass")) is False


def pagerank_ref_unknown(W):
    """check_pagerank picks its reference graph by node count. If some writes did not
    commit, the graph matches neither reference, so a PageRank FAIL says nothing."""
    pr, wr = W.get("pagerank"), W.get("write")
    c = pr.get("correct") if isinstance(pr, dict) else None
    if not isinstance(c, dict) or c.get("pass") or not isinstance(wr, dict):
        return False
    return (wr.get("complete") is False or wr.get("status") == "error") and \
        c.get("scored_nodes") is not None and c.get("scored_nodes") != c.get("expected_nodes")


SEQ_EXPECTED = ("write", "point", "hop1", "hop2", "hop3", "sp", "pagerank")


def expected_workloads(r, filters):
    """Workloads a run should contain: load, the sequential set, PageRank and one entry per
    concurrency level, restricted by GDBE_WORKLOADS (results do not record it: taken from
    config.workloads if present, else from report.py --workloads)."""
    lv = [f"conc{c}" for c in str(g(r, "config", "conc_levels", default="1,8,32")).split(",") if c.strip()]
    filt = g(r, "config", "workloads") or filters.get(r.get("host_tag")) or filters.get(None) or "all"
    want = None if filt == "all" else set(filt.split(","))
    return ["load"] + [k for k in list(SEQ_EXPECTED) + lv if want is None or k in want]


def classify(r, filters):
    """{workload: (wrong: bool, incomplete detail: str)} including expected workloads that
    never ran ('not run')."""
    W = r.get("workloads", {})
    out = {}
    for k, v in W.items():
        if k == "footprint":
            continue
        wrong = wrong_answers(v, k)
        det = incomplete_detail(v)
        if k == "pagerank" and wrong and pagerank_ref_unknown(W):
            wrong, det = False, ", ".join(x for x in (det, "reference graph unknown: writes incomplete") if x)
        c = v.get("correct") if isinstance(v, dict) else None
        if k == "write" and isinstance(c, dict) and write_answers_ok(v, c) is None and not c.get("pass"):
            det = ", ".join(x for x in (det, "check failed") if x)
        if k == "load" and isinstance(v, dict) and "error" in v:
            det = det or "error"
        out[k] = (wrong, det)
    if r.get("status") not in ("skipped", "failed"):
        for k in expected_workloads(r, filters):
            if k not in W:
                out[k] = (False, "not run")
    return out


def flag_of(cls, k):
    wrong, det = cls.get(k, (False, ""))
    return "WRONG" if wrong else det


def incomplete_detail(v):
    """'' if the workload ran every op without error/timeout, else e.g. 'err 3, to 12, aborted'."""
    if not isinstance(v, dict) or v.get("status") == "n/a":
        return ""
    if v.get("status") == "error":
        return "error"
    parts = []
    if v.get("errors"):
        parts.append(f"err {v['errors']}")
    if v.get("timeouts"):
        parts.append(f"to {v['timeouts']}")
    if v.get("aborted"):
        parts.append(f"aborted after {v.get('ops_run')}/{v.get('ops_planned')}")
    if not parts and v.get("complete") is False:
        parts.append("incomplete")
    return ", ".join(parts)


def correctness(r, cls):
    """Verdict over every expected workload: answers wrong beats incomplete beats pass."""
    if r.get("status") in ("skipped", "failed"):
        return "–"
    wrong = [k for k, (w, _) in cls.items() if w]
    inc = [k for k, (_, d) in cls.items() if d]
    if wrong:
        return "FAIL: " + ",".join(wrong) + (f" (incomplete: {','.join(inc)})" if inc else "")
    if inc:
        return "INCOMPLETE: " + ",".join(inc)
    return "pass"


def row(r, filters):
    W = r.get("workloads", {})
    cls = classify(r, filters)
    fp = W.get("footprint", {})
    imgs = g(r, "run", "images", default=[]) or []
    x = {
        "host": r.get("host_tag"),
        "db": r["db"],
        "size": r.get("size"),
        "status": r.get("status"),
        "version": (r.get("db_version") or "")[:120],
        "image": ";".join(i["image"] for i in imgs if i.get("id") != "client"),
        "digest": ";".join((i.get("digest") or "") for i in imgs if i.get("id") != "client"),
        "load_elements_per_s": g(W, "load", "elements_per_s"),
        "load_nodes_per_s": g(W, "load", "nodes_per_s"),
        "load_edges_per_s": g(W, "load", "edges_per_s"),
        "load_wall_s": g(W, "load", "wall_s"),
        "load_flag": flag_of(cls, "load"),
    }
    for k in SEQ_WORKLOADS:
        for s in ("p50_ms", "p95_ms", "p99_ms", "mean_ms"):
            x[f"{k}_{s}"] = g(W, k, s)
        x[f"{k}_n"] = g(W, k, "n")
        x[f"{k}_errors"] = g(W, k, "errors")
        x[f"{k}_timeouts"] = g(W, k, "timeouts")
        x[f"{k}_aborted"] = g(W, k, "aborted")
        x[f"{k}_flag"] = flag_of(cls, k)
        if g(W, k, "status") == "n/a":
            x[f"{k}_p50_ms"] = "n/a"
    pr = W.get("pagerank", {})
    x["pagerank_s"] = "n/a" if pr.get("status") == "n/a" else pr.get("wall_s")
    x["pagerank_flag"] = flag_of(cls, "pagerank")
    x["conc_levels"] = [int(v) for v in str(g(r, "config", "conc_levels", default="1,8,32")).split(",") if v]
    x["conc_duration_s"] = g(r, "config", "conc_duration_s")
    x["conc_warmup_s"] = g(r, "config", "conc_warmup_s")
    x["timeout_enforcement"] = g(r, "adapter", "timeout_enforcement")
    x["virtualization"] = g(r, "run", "host", "virtualization")
    for c in x["conc_levels"]:
        x[f"conc{c}_flag"] = flag_of(cls, f"conc{c}")
    for c in sorted(set(x["conc_levels"]) | {1, 8, 32}):
        x[f"conc{c}_ops_s"] = g(W, f"conc{c}", "ops_per_s")
        x[f"conc{c}_p50_ms"] = g(W, f"conc{c}", "p50_ms")
        x[f"conc{c}_p99_ms"] = g(W, f"conc{c}", "p99_ms")
        x[f"conc{c}_client_cpu_cores"] = g(W, f"conc{c}", "client_cpu_cores")
    x["rss_after_load_mb"] = fp["rss_bytes"] / 2**20 if fp.get("rss_bytes") is not None else None
    x["volume_after_load_mb"] = fp["volume_bytes"] / 2**20 if fp.get("volume_bytes") is not None else None
    x["correctness"] = correctness(r, cls)
    x["incomplete"] = "; ".join(f"{k}: {d}" for k, (_, d) in cls.items() if d)
    x["errors"] = len(r.get("errors", []))
    return x


def fmt(v, nd=2):
    if v is None or v == "":
        return "–"
    if isinstance(v, str):
        return v
    if isinstance(v, float):
        if abs(v) >= 1000:
            return f"{v:,.0f}"
        if abs(v) >= 100:
            return f"{v:.0f}"
        if abs(v) >= 10:
            return f"{v:.1f}"
        if 0 < abs(v) < 0.1:
            return f"{v:.2g}"
        return f"{v:.{nd}f}"
    return f"{v:,}" if isinstance(v, int) else str(v)


def write_md(rows, results, path):
    by = defaultdict(list)
    for x in rows:
        by[(x["host"], x["size"])].append(x)
    L = ["# Graph database benchmark summary", "",
         "Generated by `report.py` from `results/<host>/*.json`. Latencies in ms (client-side, "
         "including the Python driver). `n/a` = the database has no built-in way; `–` = not run or failed. "
         "See README.md for method and caveats.", "",
         "- **Verdict**: `pass` only if every workload ran every op with no error, timeout or budget abort and every "
         "answer matched the ground truth. `FAIL` = wrong answers; `INCOMPLETE` = errors, timeouts, aborts or an "
         "expected workload that never ran (`not run`). A write workload with exact node/edge counts but some "
         "errors or timeouts is `INCOMPLETE`, not `FAIL`; PageRank after such writes is `reference graph unknown`.",
         "- Latency percentiles count timed-out ops at the timeout value (they are right-censored, never dropped). "
         "`[err n, to n, aborted]` after a cell marks an incomplete workload; `WRONG` marks wrong answers.",
         "- 3-hop and shortest path run 100 ops each, so their p99 is in effect the maximum.", ""]
    for (host, size), xs in sorted(by.items()):
        xs.sort(key=lambda x: x["db"])
        levels = sorted({c for x in xs for c in x.get("conc_levels", [])}) or [1, 8, 32]
        L += [f"## {host}, size {size}", ""]
        L += ["| DB | status | verdict | load el/s | write p50/p99 | point p50/p99 | 1-hop p50/p99 | 2-hop p50/p99 | 3-hop p50/p99 | SP p50/p99 | PageRank s | 1-hop ops/s @" + "/".join(map(str, levels)) + " | RSS MB | disk MB |",
              "|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
        for x in xs:
            def pp(k):
                if x.get(f"{k}_p50_ms") == "n/a":
                    return "n/a"
                f = x.get(f"{k}_flag")
                return f"{fmt(x.get(f'{k}_p50_ms'))} / {fmt(x.get(f'{k}_p99_ms'))}" + (f" [{f}]" if f else "")
            conc = " / ".join(fmt(x.get(f"conc{c}_ops_s")) + (f" [{x.get(f'conc{c}_flag')}]" if x.get(f"conc{c}_flag") else "")
                              for c in levels)
            prs = fmt(x["pagerank_s"]) + (f" [{x['pagerank_flag']}]" if x.get("pagerank_flag") else "")
            L.append(f"| {x['db']} | {x['status']} | {x['correctness']} | {fmt(x['load_elements_per_s'])}{f" [{x['load_flag']}]" if x.get('load_flag') else ""} | {pp('write')} | {pp('point')} | "
                     f"{pp('hop1')} | {pp('hop2')} | {pp('hop3')} | {pp('sp')} | {prs} | {conc} | "
                     f"{fmt(x['rss_after_load_mb'])} | {fmt(x['volume_after_load_mb'])} |")
        L.append("")
        L += ["Per-query timeout enforcement (k-hop, shortest path). `client` means the server keeps working on an "
              "abandoned query, which can slow the ops measured after it:", ""]
        for x in xs:
            L.append(f"- {x['db']}: {x.get('timeout_enforcement') or '?'}")
        L += ["", "PageRank: databases differ in their stopping rules (see `workloads.pagerank.params_used`), so "
              "PageRank wall time is not directly comparable. Scores are checked against the generator's reference "
              "(top-10 overlap and L1 error).", "",
              "Write latency reflects each database's default durability, which differs (README, Caveats).", ""]
        L.append("")
        top = max(levels)
        L += [f"Client CPU during the {top}-client run (cores busy in the client; if this approaches the "
              "client host's free cores, the client, not the database, is the limit):", ""]
        L.append(", ".join(f"{x['db']} {fmt(x.get(f'conc{top}_client_cpu_cores'))}" for x in xs))
        L += ["", "Versions and images:", ""]
        for x in xs:
            L.append(f"- **{x['db']}**: {x['version'] or '?'} — `{x['image']}` `{x['digest'][:80]}`")
        errs = [(r["db"], e) for r in results if r.get("host_tag") == host and r.get("size") == size for e in r.get("errors", [])]
        if errs:
            L += ["", "Errors recorded:", ""]
            for db, e in errs[:40]:
                L.append(f"- {db} [{e.get('phase')}]: {str(e.get('error'))[:300]}")
        skipped = [r for r in results if r.get("host_tag") == host and r.get("size") == size and r.get("status") == "skipped"]
        for r in skipped:
            L.append(f"- {r['db']} skipped: {r.get('skip_reason')}")
        L.append("")
    hosts = sorted({x["host"] for x in rows})
    if len(hosts) >= 2:
        L += [f"## Host comparison ({' vs '.join(hosts)})", "",
              "Virtualization per host (from `systemd-detect-virt`): " + ", ".join(
                  f"{h}: {next((x.get('virtualization') for x in rows if x['host'] == h and x.get('virtualization')), '?')}"
                  for h in hosts) + ". Numbers from a VM are not comparable with bare metal.", ""]
        sizes = sorted({x["size"] for x in rows})
        for size in sizes:
            idx = {(x["host"], x["db"]): x for x in rows if x["size"] == size}
            dbs = sorted({x["db"] for x in rows if x["size"] == size})
            L += [f"### size {size}", "", "`[WRONG]` / `[err n, to n, …]` / `[not run]` mark a value from a workload "
                  "that gave wrong answers or did not complete; do not compare it.", "", "| DB | metric | " + " | ".join(hosts) + " |", "|---|---|" + "---:|" * len(hosts)]
            for db in dbs:
                for m, lab in (("load_elements_per_s", "load el/s"), ("hop1_p50_ms", "1-hop p50 ms"),
                               ("hop3_p50_ms", "3-hop p50 ms"), ("conc32_ops_s", "1-hop ops/s @32")):
                    cells = []
                    for h in hosts:
                        x = idx.get((h, db)) or {}
                        f = x.get(COMPARE_FLAG[m])
                        cells.append(fmt(x.get(m)) + (f" [{f}]" if f else ""))
                    L.append(f"| {db} | {lab} | " + " | ".join(cells) + " |")
            L.append("")
    with open(path, "w") as f:
        f.write("\n".join(L) + "\n")


# ------------------------------------------------------------------ charts


def charts(rows, outdir):
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update({
        "font.size": 9, "axes.edgecolor": INK2, "axes.labelcolor": INK, "xtick.color": INK2, "ytick.color": INK,
        "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": GRID,
        "axes.axisbelow": True, "axes.titlesize": 10, "axes.titleweight": "bold", "text.color": INK,
    })
    os.makedirs(outdir, exist_ok=True)

    def num(v):
        return v if isinstance(v, (int, float)) else None

    from matplotlib.ticker import FuncFormatter, LogLocator, NullFormatter
    from matplotlib.transforms import blended_transform_factory

    def tidy_log(ax, vals):
        pos = [v for v in vals if v and v > 0]
        if not pos:
            return
        ax.set_xscale("log")
        ax.set_xlim(min(pos) / 2, max(pos) * 4)
        import math
        decades = math.log10(max(pos) * 8 / min(pos))
        subs = (1.0, 2.0, 5.0) if decades <= 2.5 else (1.0,)
        ax.xaxis.set_major_locator(LogLocator(base=10, subs=subs, numticks=12))
        ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}"))
        ax.xaxis.set_minor_formatter(NullFormatter())

    def hbar(ax, names, vals, title, unit, log=False, color=BLUE, extra=(), flags=None):
        """flags[i]: '' or a short reason (incomplete/wrong); flagged bars are grey and labelled."""
        y = list(range(len(names)))
        v = [num(x) or 0 for x in vals]
        flags = flags or [""] * len(names)
        ax.barh(y, v, color=[GREY if f else color for f in flags], height=0.6)
        ax.set_yticks(y, names)
        ax.invert_yaxis()
        ax.grid(axis="y", visible=False)
        if log:
            tidy_log(ax, v + [e for e in extra if e])
        ax.set_title(title, loc="left")
        ax.set_xlabel(unit)
        tr = blended_transform_factory(ax.transAxes, ax.transData)
        for i, (raw, x) in enumerate(zip(vals, v)):
            if raw == "n/a" or num(raw) is None:
                ax.text(0.01, i, "n/a" if raw == "n/a" else "not run / failed", va="center", fontsize=8, color=INK2, transform=tr)
            else:
                lab = " " + fmt(float(raw)) + (f"  [{flags[i]}]" if flags[i] else "")
                ax.text(x, i, lab, va="center", fontsize=8, color="#b3261e" if flags[i] else INK2)

    by = defaultdict(list)
    for x in rows:
        if x["status"] not in ("skipped",):
            by[(x["host"], x["size"])].append(x)
    made = []
    for (host, size), xs in sorted(by.items()):
        xs.sort(key=lambda x: x["db"])
        names = [x["db"] for x in xs]
        base = os.path.join(outdir, f"{host}-{size}")
        h = 0.35 * len(names) + 1.2

        fig, axs = plt.subplots(1, 3, figsize=(13, h + 0.6), sharey=True)
        lf = [x.get("load_flag") or "" for x in xs]
        hbar(axs[0], names, [x["load_elements_per_s"] for x in xs], "Bulk load, elements/s", "elements/s (higher is better)", flags=lf)
        hbar(axs[1], names, [x["load_nodes_per_s"] for x in xs], "Nodes/s", "nodes/s", flags=lf)
        hbar(axs[2], names, [x["load_edges_per_s"] for x in xs], "Edges/s", "edges/s", flags=lf)
        fig.suptitle(f"Online bulk load through each client protocol — {host}, size {size}\n"
                     "grey bar = load error or wrong node/edge counts after load (not a valid load rate)",
                     x=0.01, ha="left", fontsize=10)
        fig.tight_layout(rect=(0, 0, 1, 0.84))
        fig.savefig(base + "-load.png", dpi=130)
        plt.close(fig)

        fig, axs = plt.subplots(1, len(READS), figsize=(3.4 * len(READS), h + 0.6), sharey=True)
        for ax, (k, lab) in zip(axs, READS):
            p50 = [x.get(f"{k}_p50_ms") for x in xs]
            p99 = [x.get(f"{k}_p99_ms") for x in xs]
            hbar(ax, names, p50, lab, "ms, log scale", log=True, extra=[num(v) for v in p99],
                 flags=[x.get(f"{k}_flag") or "" for x in xs])
            for i, v in enumerate(p99):
                if num(v):
                    ax.plot([v], [i], marker="|", markersize=12, color=INK, mew=2)
        fig.suptitle(f"Read latency (ms, lower is better): bar = p50, tick = p99 — {host}, size {size}\n"
                     "grey bar = incomplete (errors / timeouts, counted at the timeout) or wrong answers; "
                     "3-hop and shortest path: 100 ops, p99 ≈ max", x=0.01, ha="left", fontsize=10)
        fig.tight_layout(rect=(0, 0, 1, 0.84))
        fig.savefig(base + "-read_latency.png", dpi=130)
        plt.close(fig)

        fig, ax = plt.subplots(figsize=(8, h + 0.6))
        hbar(ax, names, [x.get("write_p50_ms") for x in xs], "", "ms, log scale (lower is better)", log=True,
             extra=[num(x.get("write_p99_ms")) for x in xs], flags=[x.get("write_flag") or "" for x in xs])
        for i, x in enumerate(xs):
            for key, mk in (("write_p95_ms", "|"), ("write_p99_ms", "|")):
                if num(x.get(key)):
                    ax.plot([x[key]], [i], marker=mk, markersize=12 if key.endswith("99_ms") else 8, color=INK, mew=2)
        fig.suptitle(f"Single write, 1 node + 1 edge per commit — {host}, size {size}\nbar = p50, short tick = p95, long tick = p99\n"
                     "durability differs by default (fsync per commit or not; see README, Caveats): not equal guarantees",
                     x=0.01, ha="left", fontsize=9)
        fig.tight_layout(rect=(0, 0, 1, 0.80))
        fig.savefig(base + "-write_latency.png", dpi=130)
        plt.close(fig)

        levels = sorted({c for x in xs for c in x.get("conc_levels", [])}) or [1, 8, 32]
        ramp = SEQ3 if len(levels) == 3 else [SEQ3[min(2, round(j * 2 / max(1, len(levels) - 1)))] for j in range(len(levels))]
        fig, axs = plt.subplots(1, 2, figsize=(12, 0.5 * len(names) + 1.6), sharey=True)
        y = list(range(len(names)))
        bh = 0.8 / len(levels)
        for j, c in enumerate(levels):
            yy = [v + (j - (len(levels) - 1) / 2) * bh for v in y]
            cols = [GREY if x.get(f"conc{c}_flag") else ramp[j] for x in xs]
            axs[0].barh(yy, [num(x.get(f"conc{c}_ops_s")) or 0 for x in xs], height=bh * 0.92, color=cols, label=f"{c} clients")
            axs[1].barh(yy, [num(x.get(f"conc{c}_p99_ms")) or 0 for x in xs], height=bh * 0.92, color=cols, label=f"{c} clients")
        axs[0].set_yticks(y, names)
        axs[0].invert_yaxis()
        for ax in axs:
            ax.grid(axis="y", visible=False)
        axs[0].set_title("1-hop throughput, ops/s (higher is better)", loc="left")
        axs[1].set_title("1-hop p99 latency, ms, log (lower is better)", loc="left")
        tidy_log(axs[1], [num(x.get(f"conc{c}_p99_ms")) for x in xs for c in levels])
        fig.legend(*axs[0].get_legend_handles_labels(), frameon=False, loc="upper right", ncol=len(levels))
        dur = next((x.get("conc_duration_s") for x in xs if x.get("conc_duration_s")), None)
        warm = next((x.get("conc_warmup_s") for x in xs if x.get("conc_warmup_s") is not None), None)
        fig.suptitle(f"Concurrency scaling (closed loop), {fmt(dur)} s per level after {fmt(warm)} s warmup — {host}, size {size}\n"
                     "grey = client errors or wrong answers", x=0.01, ha="left", fontsize=10)
        fig.tight_layout(rect=(0, 0, 1, 0.86))
        fig.savefig(base + "-concurrency.png", dpi=130)
        plt.close(fig)

        fig, axs = plt.subplots(1, 2, figsize=(10, h + 0.6), sharey=True)
        hbar(axs[0], names, [x.get("rss_after_load_mb") for x in xs], "Memory after load (cgroup anon RSS)", "MiB")
        hbar(axs[1], names, [x.get("volume_after_load_mb") for x in xs], "Data volume after load", "MiB")
        fig.suptitle(f"Footprint after bulk load — {host}, size {size}", x=0.01, ha="left", fontsize=11)
        fig.tight_layout(rect=(0, 0, 1, 0.88))
        fig.savefig(base + "-footprint.png", dpi=130)
        plt.close(fig)
        made.append(base)

    hosts = sorted({x["host"] for x in rows})
    for size in sorted({x["size"] for x in rows}):
        present = [h for h in hosts if any(x["host"] == h and x["size"] == size for x in rows)]
        if len(present) < 2:
            continue
        ha, hb = present[0], present[1]
        idx = {(x["host"], x["db"]): x for x in rows if x["size"] == size}
        dbs = sorted({x["db"] for x in rows if x["size"] == size})
        metrics = [("load_elements_per_s", "Load elements/s (higher better)", False),
                   ("hop1_p50_ms", "1-hop p50 ms (lower better)", True),
                   ("hop3_p50_ms", "3-hop p50 ms (lower better)", True),
                   ("conc32_ops_s", "1-hop ops/s @32 clients (higher better)", False)]
        fig, axs = plt.subplots(1, len(metrics), figsize=(4 * len(metrics), 0.45 * len(dbs) + 1.6), sharey=True)
        y = list(range(len(dbs)))
        for ax, (m, lab, log) in zip(axs, metrics):
            for j, (h, col) in enumerate(((ha, BLUE), (hb, ORANGE))):
                xs_h = [idx.get((h, d)) or {} for d in dbs]
                vals = [num(x.get(m)) or 0 for x in xs_h]
                fl = [x.get(COMPARE_FLAG[m]) or "" for x in xs_h]
                yy = [v + (j - 0.5) * 0.4 for v in y]
                ax.barh(yy, vals, height=0.38, label=h, color=[GREY if f else col for f in fl],
                        edgecolor=[col if f else "none" for f in fl])
                for yi, v, f in zip(yy, vals, fl):
                    if f:
                        ax.text(v, yi, " WRONG" if f == "WRONG" else " inc.", va="center", fontsize=7, color="#b3261e")
            ax.set_title(lab, loc="left")
            ax.grid(axis="y", visible=False)
            if log:
                tidy_log(ax, [num((idx.get((h, d)) or {}).get(m)) for h in (ha, hb) for d in dbs])
        axs[0].set_yticks(y, dbs)
        axs[0].invert_yaxis()
        fig.legend(*axs[0].get_legend_handles_labels(), frameon=False, loc="upper right", ncol=2)
        virt = {h: next((x.get("virtualization") for x in rows if x["host"] == h and x.get("virtualization")), "?") for h in (ha, hb)}
        fig.suptitle(f"{ha} ({virt[ha]}) vs {hb} ({virt[hb]}), size {size}; a VM host is not comparable with bare metal\n"
                     "grey bar (outlined in the host colour) = wrong answers (WRONG) or incomplete / not run (inc.): do not compare",
                     x=0.01, ha="left", fontsize=10)
        fig.tight_layout(rect=(0, 0, 1, 0.86))
        fig.savefig(os.path.join(outdir, f"compare-{size}-{ha}-vs-{hb}.png"), dpi=130)
        plt.close(fig)
    return made


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--results", default=os.path.join(HERE, "results"))
    ap.add_argument("--no-charts", action="store_true")
    ap.add_argument("--workloads", action="append", default=[], metavar="[HOST=]LIST",
                    help="the GDBE_WORKLOADS filter a run used (results do not record it), so the workloads it "
                         "left out are not reported as 'not run'. Repeatable; HOST= limits it to one host tag. "
                         "Default: $GDBE_WORKLOADS or all")
    a = ap.parse_args()
    filters = {None: os.environ.get("GDBE_WORKLOADS", "all")}
    for spec in a.workloads:
        h, _, lst = spec.rpartition("=")
        filters[h or None] = lst
    results = load_results(a.results)
    rows = [row(r, filters) for r in results]
    if not rows:
        print("no results found")
        return
    keys = sorted({k for x in rows for k in x}, key=lambda k: list(rows[0].keys()).index(k) if k in rows[0] else 10**6)
    rows_csv = [{k: (",".join(map(str, v)) if isinstance(v, list) else v) for k, v in x.items()} for x in rows]
    with open(os.path.join(a.results, "summary.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys, restval="")
        w.writeheader()
        w.writerows(rows_csv)
    write_md(rows, results, os.path.join(a.results, "summary.md"))
    if not a.no_charts:
        charts(rows, os.path.join(a.results, "charts"))
    print(f"{len(rows)} results -> {a.results}/summary.csv, summary.md, charts/")


if __name__ == "__main__":
    main()
