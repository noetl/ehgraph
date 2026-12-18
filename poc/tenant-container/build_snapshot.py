#!/usr/bin/env python3
"""Out-of-band 15-minute ingestion worker (simulated).

Takes an existing tenant dataset directory containing nodes/edges/history Parquet files
(e.g. the Size M benchmark data: 100k nodes / 1M edges / 60-day history) and publishes
versioned, immutable snapshot directories that a warm-pool tenant container can claim:

    <out>/<tenant_id>/v1/{manifest.json, graph.lbdb, nodes.parquet, edges.parquet, history.parquet}
    <out>/<tenant_id>/v2/...   (copy used to test zero-downtime reload)

graph.lbdb is built with LadybugDB CREATE ... TABLE + COPY FROM Parquet, then CHECKPOINT
and closed, so the serving container can open it read_only=True.

Each version is built in a hidden staging directory next to the target and renamed into
place, so a reader never sees a half-written version. Published versions are immutable:
an existing version is only replaced with --force (never do that while it is being served).
All published files are 0644 and directories 0755 so a non-root container user can read
them under rootless Podman / Docker UID mapping.

Runs on the host or in a throwaway container from the same image, e.g. rootless Podman:

    podman run --rm --user 0 -v "$SRC:/data:ro,z" -v "$PWD/snapshots:/snapshots:z" \
        tenant-graph-poc:0.1.0 python build_snapshot.py --src /data --out /snapshots --tenant tenant-m
"""
import argparse
import hashlib
import json
import os
import re
import shutil
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import ladybug
import polars as pl

NODE_DDL = (
    "CREATE NODE TABLE Node(id INT64 PRIMARY KEY, label STRING, trust_score FLOAT, "
    "updated_at INT64, version INT32);"
)
REL_DDL = (
    "CREATE REL TABLE EDGE(FROM Node TO Node, rel_type STRING, weight FLOAT, "
    "valid_from INT64, version INT32);"
)
# Must match app.py NAME_RE: a single path component.
NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
FILE_MODE, DIR_MODE = 0o644, 0o755


def pick(src: Path, stem: str) -> Path:
    for name in (f"{stem}.parquet", f"{stem}.zstd.parquet", f"{stem}.snappy.parquet"):
        if (src / name).is_file():
            return src / name
    raise FileNotFoundError(f"no parquet for '{stem}' in {src}")


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def size_bytes(p: Path) -> int:
    if p.is_dir():
        return sum(f.stat().st_size for f in p.rglob("*") if f.is_file())
    return p.stat().st_size


def make_world_readable(root: Path) -> None:
    os.chmod(root, DIR_MODE)
    for dirpath, dirnames, filenames in os.walk(root):
        for d in dirnames:
            os.chmod(os.path.join(dirpath, d), DIR_MODE)
        for f in filenames:
            os.chmod(os.path.join(dirpath, f), FILE_MODE)


def _cypher_str(p: Path) -> str:
    return "'" + str(p).replace("\\", "\\\\").replace("'", "\\'") + "'"


def build_lbdb(db_path: Path, nodes: Path, edges: Path) -> dict:
    for p in (db_path, Path(str(db_path) + ".wal")):
        if p.exists():
            shutil.rmtree(p) if p.is_dir() else p.unlink()
    t0 = time.perf_counter()
    db = ladybug.Database(str(db_path))
    conn = ladybug.Connection(db)
    try:
        conn.execute(NODE_DDL)
        conn.execute(REL_DDL)
        conn.execute(f"COPY Node FROM {_cypher_str(nodes)};")
        conn.execute(f"COPY EDGE FROM {_cypher_str(edges)};")
        conn.execute("CHECKPOINT;")
        n_nodes = conn.execute("MATCH (n:Node) RETURN count(n)").get_all()[0][0]
        n_edges = conn.execute("MATCH ()-[r:EDGE]->() RETURN count(r)").get_all()[0][0]
    finally:
        conn.close()
        db.close()
    wal = Path(str(db_path) + ".wal")
    if wal.exists():
        wal.unlink()
    return {
        "build_ms": round((time.perf_counter() - t0) * 1000, 2),
        "lbdb_nodes": n_nodes,
        "lbdb_edges": n_edges,
    }


def write_manifest(vdir: Path, tenant: str, version: str, seq: int, files: dict, counts: dict,
                   build_info: dict, source: Path) -> dict:
    manifest = {
        "tenant_id": tenant,
        "snapshot_version": version,
        "seq": seq,
        "built_at": datetime.now(timezone.utc).isoformat(),
        "source_dir": str(source),
        "format": {
            "graph": "ladybug .lbdb (open read_only=True)",
            "parquet": "copied from source",
            "ladybug_version": ladybug.__version__,
        },
        "counts": counts,
        "build": build_info,
        "files": {
            key: {"name": p.name, "bytes": size_bytes(p), "sha256": sha256(p)}
            for key, p in files.items()
        },
    }
    (vdir / "manifest.json").write_text(json.dumps(manifest, indent=2))
    return manifest


def publish(staging: Path, vdir: Path, force: bool) -> None:
    """Rename the finished staging dir to vdir (atomic on the same filesystem)."""
    make_world_readable(staging)
    if vdir.exists():
        if not force:
            raise FileExistsError(f"{vdir} already exists (snapshots are immutable; use --force)")
        trash = vdir.with_name(f".{vdir.name}.old-{os.getpid()}")
        vdir.rename(trash)
        try:
            staging.rename(vdir)
        except BaseException:
            trash.rename(vdir)  # roll back: put the previously published version back
            raise
        shutil.rmtree(trash, ignore_errors=True)
    else:
        staging.rename(vdir)


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--src", default=os.environ.get("SNAPSHOT_SRC", "/data"),
                    help="dataset dir with nodes/edges/history parquet (default: $SNAPSHOT_SRC or /data)")
    ap.add_argument("--out", default=os.environ.get("SNAPSHOT_ROOT", str(Path(__file__).resolve().parent / "snapshots")),
                    help="snapshot root (default: $SNAPSHOT_ROOT or ./snapshots)")
    ap.add_argument("--tenant", default="tenant-m")
    ap.add_argument("--versions", type=int, default=2, help="number of snapshot versions to publish")
    ap.add_argument("--first-seq", type=int, default=1, help="seq of the first version (v<seq>)")
    ap.add_argument("--force", action="store_true",
                    help="replace versions that already exist (local dev regeneration only; production "
                         "publishes new, monotonically increasing versions and never rewrites one)")
    args = ap.parse_args()

    if not NAME_RE.match(args.tenant):
        ap.error(f"--tenant must match {NAME_RE.pattern}")
    os.umask(0o022)

    src = Path(args.src).resolve()
    nodes_src, edges_src, hist_src = pick(src, "nodes"), pick(src, "edges"), pick(src, "history")
    out_root = Path(args.out).resolve()
    tenant_dir = out_root / args.tenant
    tenant_dir.mkdir(parents=True, exist_ok=True)
    for d in (out_root, tenant_dir):
        try:
            os.chmod(d, DIR_MODE)
        except PermissionError:  # e.g. out root owned by someone else: only needs to be traversable
            pass
    report = {"tenant_id": args.tenant, "source": str(src), "versions": {}}

    for seq in range(args.first_seq, args.first_seq + args.versions):
        version = f"v{seq}"
        vdir = tenant_dir / version
        if vdir.exists() and not args.force:
            sys.exit(f"error: {vdir} already exists (snapshots are immutable; use --force)")
        staging = tenant_dir / f".{version}.staging-{os.getpid()}"
        if staging.exists():
            shutil.rmtree(staging)
        staging.mkdir()
        t0 = time.perf_counter()
        try:
            files = {
                "nodes": staging / "nodes.parquet",
                "edges": staging / "edges.parquet",
                "history": staging / "history.parquet",
            }
            for s, d in ((nodes_src, files["nodes"]), (edges_src, files["edges"]), (hist_src, files["history"])):
                shutil.copyfile(s, d)  # content only: do not inherit restrictive source modes
            files["graph"] = staging / "graph.lbdb"
            info = build_lbdb(files["graph"], files["nodes"], files["edges"])
            counts = {
                "nodes": pl.scan_parquet(files["nodes"]).select(pl.len()).collect().item(),
                "edges": pl.scan_parquet(files["edges"]).select(pl.len()).collect().item(),
                "history_rows": pl.scan_parquet(files["history"]).select(pl.len()).collect().item(),
            }
            manifest = write_manifest(staging, args.tenant, version, seq, files, counts, info, src)
            publish(staging, vdir, args.force)
        except BaseException:
            shutil.rmtree(staging, ignore_errors=True)
            raise
        total_ms = round((time.perf_counter() - t0) * 1000, 2)
        sizes = {k: round(v["bytes"] / 1e6, 3) for k, v in manifest["files"].items()}
        report["versions"][version] = {
            "dir": str(vdir),
            "lbdb_build_ms": info["build_ms"],
            "total_publish_ms": total_ms,
            "lbdb_nodes": info["lbdb_nodes"],
            "lbdb_edges": info["lbdb_edges"],
            "counts": counts,
            "size_mb": sizes,
            "total_mb": round(sum(sizes.values()), 3),
        }
        print(
            f"[{args.tenant} {version}] lbdb build {info['build_ms']} ms, publish {total_ms} ms, "
            f"nodes={info['lbdb_nodes']} edges={info['lbdb_edges']} sizes(MB)={sizes}",
            file=sys.stderr,
        )

    report_path = tenant_dir / "build_report.json"
    report_path.write_text(json.dumps(report, indent=2))
    os.chmod(report_path, FILE_MODE)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
