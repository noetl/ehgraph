#!/usr/bin/env python3
"""Deterministic social-graph generator and workload planner.

Writes, under data/<size>/:
  nodes.csv   id,name,age,city
  edges.csv   src,dst,since
  ops.json.gz the sampled operations for every workload plus their ground truth
              (computed here with plain BFS), so every database gets identical work
              and every answer can be checked.
  meta.json   sizes, seed, generator parameters, degree statistics.

Graph model: preferential attachment. Node u (in id order)
attaches to `m` distinct earlier nodes chosen with probability proportional to
(degree + 1). Each edge gets a random direction (50/50) so that out-degree is
also power-law distributed and out-hop traversals reach hubs. No duplicate
(src, dst) pairs and no self loops are produced.

Stdlib only, so it also runs on a host Python without a venv.
"""
from __future__ import annotations

import argparse
import csv
import gzip
import json
import os
import random
import sys
import time
from collections import deque

SIZES = {
    "XS": (1_000, 10),
    "S": (10_000, 10),
    "M": (100_000, 10),
    "L": (1_000_000, 10),
}
CITIES = [f"city-{i:02d}" for i in range(50)]

# Operation counts (the spec of the benchmark).
N_WARMUP = 50
N_WRITE = 1000
N_POINT = 1000
N_HOP1 = 1000
N_HOP2 = 500
N_HOP3 = 100
N_SP = 100
SP_MAX_DEPTH = 6
N_CONC_IDS = 10_000
# The preferential-attachment graph has a small diameter (<= 5 on XS/S), so random pairs
# never exercise the depth cap or "no path". The generator therefore appends a probe
# chain of SP_CHAIN Person nodes: anchor -> c0 -> c1 -> ... -> c8, where the anchor is a
# random node of the main graph and the chain has no edges back. Shortest-path pairs then
# include N_SP_STRATUM pairs each at distance exactly SP_MAX_DEPTH, at distance
# > SP_MAX_DEPTH (expected: no path within the cap) and unreachable (from a chain node).
SP_CHAIN = 9
N_SP_STRATUM = 10
PR_DAMPING = 0.85
# Bump when ops.json.gz gains or changes ground truth; run.sh regenerates older datasets.
GEN_VERSION = 3


def generate(n: int, m: int, seed: int):
    rng = random.Random(seed)
    edges: list[tuple[int, int]] = []
    pool: list[int] = []  # node repeated once per incident edge (degree-proportional)
    core = m + 1
    # Seed core: a small directed ring + chords so early nodes have degree.
    for u in range(core):
        for v in range(u + 1, core):
            if rng.random() < 0.5:
                edges.append((u, v))
            else:
                edges.append((v, u))
            pool.append(u)
            pool.append(v)
    for u in range(core, n):
        targets: set[int] = set()
        while len(targets) < m:
            # Mix: degree-proportional pick (from pool) or uniform (the "+1").
            if rng.random() < len(pool) / (len(pool) + u):
                v = pool[rng.randrange(len(pool))]
            else:
                v = rng.randrange(u)
            targets.add(v)
        for v in sorted(targets):
            if rng.random() < 0.5:
                edges.append((u, v))
            else:
                edges.append((v, u))
            pool.append(u)
            pool.append(v)
    persons = []
    for i in range(n):
        persons.append((i, f"person-{i}", rng.randint(18, 80), CITIES[rng.randrange(len(CITIES))]))
    since = [rng.randint(2000, 2025) for _ in edges]
    # Probe chain (see SP_CHAIN), drawn after the main graph so the main graph is
    # identical to earlier generator versions.
    anchor = rng.randrange(n)
    chain = list(range(n, n + SP_CHAIN))
    for c in chain:
        persons.append((c, f"person-{c}", rng.randint(18, 80), CITIES[rng.randrange(len(CITIES))]))
    chain_edges = [(anchor, chain[0])] + [(chain[i], chain[i + 1]) for i in range(len(chain) - 1)]
    edges.extend(chain_edges)
    since.extend(rng.randint(2000, 2025) for _ in chain_edges)
    return persons, edges, since, {"anchor": anchor, "chain": chain}


def bfs_reach(adj, start: int, depth: int) -> int:
    """Distinct nodes reachable in 1..depth out-hops, excluding start."""
    seen = {start}
    frontier = [start]
    for _ in range(depth):
        nxt = []
        for u in frontier:
            for v in adj[u]:
                if v not in seen:
                    seen.add(v)
                    nxt.append(v)
        frontier = nxt
        if not frontier:
            break
    return len(seen) - 1


def bfs_dist(adj, a: int, b: int, max_depth: int):
    if a == b:
        return 0
    seen = {a}
    frontier = [a]
    for d in range(1, max_depth + 1):
        nxt = []
        for u in frontier:
            for v in adj[u]:
                if v == b:
                    return d
                if v not in seen:
                    seen.add(v)
                    nxt.append(v)
        frontier = nxt
        if not frontier:
            return None
    return None


def pagerank(n: int, edges, damping: float, dangling: str, tol: float = 1e-10, max_iter: int = 500):
    """Reference PageRank, normalised to sum 1. dangling = "uniform" (the mass of nodes
    without out-edges is spread over all nodes) or "dropped" (that mass is lost each
    iteration; the result is renormalised). Implementations differ on this, so the
    check accepts the closer of the two."""
    outdeg = [0] * n
    for s, _ in edges:
        outdeg[s] += 1
    pr = [1.0 / n] * n
    for _ in range(max_iter):
        dmass = sum(pr[i] for i in range(n) if outdeg[i] == 0) if dangling == "uniform" else 0.0
        base = (1.0 - damping) / n + damping * dmass / n
        nxt = [base] * n
        share = [damping * pr[i] / outdeg[i] if outdeg[i] else 0.0 for i in range(n)]
        for s, d in edges:
            nxt[d] += share[s]
        tot = sum(nxt)
        nxt = [x / tot for x in nxt]
        delta = sum(abs(a - b) for a, b in zip(nxt, pr))
        pr = nxt
        if delta < tol:
            break
    return [float(f"{x:.9g}") for x in pr]


def plan_sp(adj, n: int, probe, rng):
    """Random pairs of the main graph plus probe-chain strata: distance == SP_MAX_DEPTH,
    distance > SP_MAX_DEPTH (expected None) and unreachable (expected None)."""
    anchor, chain = probe["anchor"], probe["chain"]
    strata = {"depth_cap": [], "beyond_cap": [], "unreachable": []}
    for _ in range(2000):
        if all(len(v) >= N_SP_STRATUM for v in strata.values()):
            break
        a = rng.randrange(n)
        d = bfs_dist(adj, a, anchor, n)  # the only way into the chain is anchor -> c0
        if d is None:
            continue
        # dist(a, chain[j]) = d + j + 1
        j_cap = SP_MAX_DEPTH - d - 1
        if 0 <= j_cap < len(chain) and len(strata["depth_cap"]) < N_SP_STRATUM:
            strata["depth_cap"].append({"a": a, "b": chain[j_cap], "len": SP_MAX_DEPTH, "kind": "depth_cap"})
        beyond = [j for j in range(len(chain)) if d + j + 1 > SP_MAX_DEPTH]
        if beyond and len(strata["beyond_cap"]) < N_SP_STRATUM:
            j = beyond[rng.randrange(len(beyond))]
            strata["beyond_cap"].append({"a": a, "b": chain[j], "len": None, "kind": "beyond_cap",
                                         "true_dist": d + j + 1})
        if len(strata["unreachable"]) < N_SP_STRATUM:
            strata["unreachable"].append({"a": chain[rng.randrange(len(chain))], "b": a, "len": None,
                                          "kind": "unreachable"})
    for x in strata["depth_cap"] + strata["beyond_cap"]:
        assert bfs_dist(adj, x["a"], x["b"], SP_MAX_DEPTH) == x["len"], x
    sp = [x for v in strata.values() for x in v]
    while len(sp) < N_SP:
        a, b = rng.randrange(n), rng.randrange(n)
        if a != b:
            sp.append({"a": a, "b": b, "len": bfs_dist(adj, a, b, SP_MAX_DEPTH), "kind": "random"})
    rng.shuffle(sp)
    return sp, {k: len(v) for k, v in strata.items()}


def plan_ops(persons, edges, n: int, seed: int, probe):
    """n: nodes of the main graph (sampled ids come from it); persons also holds the
    probe chain."""
    rng = random.Random(seed + 1)
    adj: list[list[int]] = [[] for _ in range(len(persons))]
    for s, d in edges:
        adj[s].append(d)

    def ids(k):
        return [rng.randrange(n) for _ in range(k)]

    ops = {}
    ops["warmup_ids"] = ids(N_WARMUP)
    pids = ids(N_POINT)
    ops["point"] = [{"id": i, "name": persons[i][1], "age": persons[i][2], "city": persons[i][3]} for i in pids]
    ops["hop1"] = [{"id": i, "out": sorted(adj[i])} for i in ids(N_HOP1)]
    t = time.time()
    ops["hop2"] = [{"id": i, "count": bfs_reach(adj, i, 2)} for i in ids(N_HOP2)]
    ops["hop3"] = [{"id": i, "count": bfs_reach(adj, i, 3)} for i in ids(N_HOP3)]
    print(f"  k-hop truth {time.time() - t:.1f}s", file=sys.stderr)
    t = time.time()
    sp, sp_strata = plan_sp(adj, n, probe, rng)
    print(f"  shortest-path pairs {time.time() - t:.1f}s strata {sp_strata}", file=sys.stderr)
    ops["sp"] = sp
    ops["sp_max_depth"] = SP_MAX_DEPTH
    # Write workload: new persons after the last id, each with one KNOWS edge to an existing person.
    n_all = len(persons)
    ops["write"] = [
        {
            "id": n_all + k,
            "name": f"person-{n_all + k}",
            "age": rng.randint(18, 80),
            "city": CITIES[rng.randrange(len(CITIES))],
            "dst": rng.randrange(n),
            "since": rng.randint(2000, 2025),
        }
        for k in range(N_WRITE)
    ]
    conc = ids(N_CONC_IDS)
    ops["conc"] = [{"id": i, "deg": len(adj[i])} for i in conc]
    # Reference PageRank for the graph as it is when the PageRank workload runs: the
    # loaded graph plus the write workload's nodes and edges, or the loaded graph alone
    # when the write workload was not run (GDBE_WORKLOADS). bench.py picks by node count.
    t = time.time()
    graphs = {
        "after_writes": (n_all + len(ops["write"]), list(edges) + [(w["id"], w["dst"]) for w in ops["write"]]),
        "loaded_only": (n_all, edges),
    }
    ops["pagerank"] = {
        "damping": PR_DAMPING,
        "note": "normalised to sum 1; converged (L1 change < 1e-10)",
        "graphs": {
            name: {"nodes": gn, "variants": {
                "dangling_uniform": pagerank(gn, ge, PR_DAMPING, "uniform"),
                "dangling_dropped": pagerank(gn, ge, PR_DAMPING, "dropped"),
            }}
            for name, (gn, ge) in graphs.items()
        },
    }
    print(f"  reference PageRank {time.time() - t:.1f}s", file=sys.stderr)
    outdeg = sorted((len(adj[i]) for i in range(n)), reverse=True)
    stats = {
        "max_out_degree": outdeg[0],
        "median_out_degree": outdeg[len(outdeg) // 2],
        "zero_out_degree": sum(1 for x in outdeg if x == 0),
        "sp_found": sum(1 for x in sp if x["len"] is not None),
        "sp_len_hist": {str(k): sum(1 for x in sp if x["len"] == k) for k in sorted({x["len"] for x in sp}, key=lambda v: (v is None, v or 0))},
        "sp_strata": sp_strata,
        "hop3_mean_count": sum(x["count"] for x in ops["hop3"]) / len(ops["hop3"]),
    }
    return ops, stats


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("size", help="S, M, XS, L, NODES:EDGES_PER_NODE (e.g. 50000:8) or its directory name C50000x8")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "data"))
    ap.add_argument("--force", action="store_true")
    a = ap.parse_args()
    if a.size.upper() in SIZES:
        name = a.size.upper()
        n, m = SIZES[name]
    else:
        spec = a.size[1:].replace("x", ":") if a.size.upper().startswith("C") else a.size
        n, m = (int(x) for x in spec.split(":"))
        name = f"C{n}x{m}"
    out = os.path.join(a.out, name)
    if os.path.exists(os.path.join(out, "meta.json")) and not a.force:
        meta = json.load(open(os.path.join(out, "meta.json")))
        if meta.get("seed") == a.seed and meta.get("main_nodes") == n and meta.get("gen_version") == GEN_VERSION:
            print(f"dataset {name} exists at {out}", file=sys.stderr)
            return
    os.makedirs(out, exist_ok=True)
    t0 = time.time()
    persons, edges, since, probe = generate(n, m, a.seed)
    print(f"generated {len(persons)} nodes, {len(edges)} edges in {time.time() - t0:.1f}s", file=sys.stderr)
    with open(os.path.join(out, "nodes.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["id", "name", "age", "city"])
        w.writerows(persons)
    with open(os.path.join(out, "edges.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["src", "dst", "since"])
        for (s, d), y in zip(edges, since):
            w.writerow((s, d, y))
    ops, stats = plan_ops(persons, edges, n, a.seed, probe)
    with gzip.open(os.path.join(out, "ops.json.gz"), "wt") as f:
        json.dump(ops, f)
    meta = {
        "size": name,
        "nodes": len(persons),
        "edges": len(edges),
        "main_nodes": n,
        "main_edges": len(edges) - (len(probe["chain"])),
        "probe_chain": {"anchor": probe["anchor"], "first": probe["chain"][0], "last": probe["chain"][-1],
                        "note": "anchor -> first -> ... -> last; used for shortest-path depth-cap and no-path pairs"},
        "edges_per_new_node": m,
        "seed": a.seed,
        "gen_version": GEN_VERSION,
        "model": "preferential attachment, (degree+1)-proportional, random edge direction, no duplicates",
        "stats": stats,
        "generated_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    with open(os.path.join(out, "meta.json"), "w") as f:
        json.dump(meta, f, indent=2)
    print(json.dumps(meta, indent=2))


if __name__ == "__main__":
    main()
