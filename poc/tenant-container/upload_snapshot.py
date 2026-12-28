#!/usr/bin/env python3
"""Upload a local snapshot version dir to S3 / an S3-compatible store. Python 3 stdlib only.

Publishes snapshots/<tenant_id>/<version>/ (as written by build_snapshot.py) to

    <S3_ENDPOINT>/<S3_BUCKET>/<S3_PREFIX>/<tenant_id>/<version>/<file>

data files first and manifest.json last, so a reader never finds a manifest whose files are not
there yet. Every local file is checked against manifest.json (bytes + sha256) before the upload.
Published versions are immutable, as with build_snapshot.py: before writing anything, every target
version (fixtures included) is HEAD-checked for an existing manifest.json, and the run is refused
if one exists unless --force is passed (local dev only; never overwrite a version being served).
Without --force every object PUT is also create-only ("If-None-Match: *"), so a key another
publisher writes between that check and our PUT is refused (HTTP 412 -> immutability conflict)
instead of replaced. A version whose earlier upload was interrupted (data files but no manifest)
is refused the same way: publish it under a new version, or re-run with --force.
Uses the same environment and SigV4 signer as the container's puller (s3pull.py): S3_ENDPOINT,
S3_BUCKET, S3_PREFIX, S3_REGION, S3_CA_FILE, S3_ALLOW_HTTP, S3_ALLOW_PRIVATE_ENDPOINT and
AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_SESSION_TOKEN (or *_FILE).

    S3_ENDPOINT=http://127.0.0.1:9000 S3_ALLOW_HTTP=1 S3_ALLOW_PRIVATE_ENDPOINT=1 \\
    S3_BUCKET=tenant-snapshots AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=... \\
    python3 upload_snapshot.py snapshots/tenant-m/v1 snapshots/tenant-m/v2 \\
        --create-bucket --upload-negative-fixtures

--upload-negative-fixtures (with the first source dir) also publishes, for test_e2e.py
--snapshot-source s3:
    v-corrupt       all files, but nodes.parquet has one flipped byte (sha256 mismatch -> 422)
    v-wrongtenant   manifest.json only, tenant_id = --wrong-tenant (-> 422)
    v-huge          manifest.json only, graph.lbdb declared as 1 TiB (over S3_MAX_FILE_BYTES -> 413)
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from pathlib import Path

import s3pull

FIXTURE_CORRUPT, FIXTURE_WRONG_TENANT, FIXTURE_HUGE = "v-corrupt", "v-wrongtenant", "v-huge"
MAX_IN_MEMORY_CORRUPT = 256 << 20


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def put_bytes(cfg: s3pull.S3Config, path: str, data: bytes, deadline: float, content_type: str,
              create_only: bool = True) -> None:
    """create_only (the default; off only with --force) sends If-None-Match: *, so a key another
    publisher wrote after the preflight HEAD is refused (412 -> s3pull.S3ObjectExists), not replaced."""
    s3pull.put_object(cfg, path, deadline, body_factory=lambda: data,
                      payload_sha256=hashlib.sha256(data).hexdigest(), content_length=len(data),
                      content_type=content_type, if_none_match=create_only)


def put_file(cfg: s3pull.S3Config, path: str, src: Path, sha: str, deadline: float,
             create_only: bool = True) -> None:
    s3pull.put_object(cfg, path, deadline, body_factory=lambda: open(src, "rb"), payload_sha256=sha,
                      content_length=src.stat().st_size, if_none_match=create_only)


def create_bucket(cfg: s3pull.S3Config, deadline: float) -> str:
    body = b""
    if cfg.region != "us-east-1":
        body = (
            '<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
            f"<LocationConstraint>{cfg.region}</LocationConstraint></CreateBucketConfiguration>"
        ).encode()
    status, resp = s3pull.request(
        cfg, "PUT", cfg.bucket_path(), deadline, what=f"bucket {cfg.bucket}", body_factory=lambda: body,
        payload_sha256=hashlib.sha256(body).hexdigest(),
        extra_headers={"content-length": str(len(body))}, ok=(200, 409),
    )
    if status == 409:
        if b"BucketAlreadyOwnedByYou" not in resp:
            raise s3pull.S3PullError(409, f"bucket {cfg.bucket} exists and is owned by someone else")
        return "exists"
    return "created"


def load_manifest(src: Path, verify: bool) -> tuple[bytes, dict]:
    raw = (src / s3pull.MANIFEST_NAME).read_bytes()
    m = json.loads(raw)
    tenant, version = m.get("tenant_id"), m.get("snapshot_version")
    s3pull.check_name("tenant_id", tenant)
    s3pull.check_name("snapshot_version", version)
    # Same strict checks the puller applies (no size limits here: the server enforces its own).
    s3pull.validate_manifest(raw, tenant, version, max_file_bytes=1 << 62, max_bundle_bytes=1 << 62)
    if src.name != version:
        print(f"warning: {src} holds snapshot_version {version!r}; uploading as {version}", file=sys.stderr)
    if verify:
        for key, name in s3pull.DATA_FILES.items():
            ent, p = m["files"][key], src / name
            if p.stat().st_size != ent["bytes"] or sha256_file(p) != ent["sha256"]:
                sys.exit(f"error: {p} does not match manifest.json (bytes/sha256); rebuild the snapshot")
    return raw, m


def version_exists(cfg: s3pull.S3Config, tenant: str, version: str, deadline: float) -> bool:
    """HEAD <prefix>/<tenant>/<version>/manifest.json: a published version always has one (it is
    written last)."""
    path = cfg.object_path(tenant, version, s3pull.MANIFEST_NAME)
    status, _ = s3pull.request(cfg, "HEAD", path, deadline, what=path, ok=(200, 404))
    return status == 200


def check_immutable(cfg: s3pull.S3Config, targets: list[tuple[str, str]], deadline: float,
                    force: bool) -> list[tuple[str, str]]:
    """Published versions are immutable (build_snapshot.py's contract, and the puller caches by
    version): refuse to write any (tenant, version) whose manifest.json already exists unless force.
    Every target is checked before the first PUT, so a refusal uploads nothing. Returns the
    existing targets (overwritten only with force)."""
    dupes = sorted({t for t in targets if targets.count(t) > 1})
    if dupes:
        raise SystemExit(f"error: the same version is given more than once: "
                         f"{', '.join(f'{t}/{v}' for t, v in dupes)}")
    existing = [(t, v) for t, v in targets if version_exists(cfg, t, v, deadline)]
    if existing and not force:
        raise SystemExit(
            "error: already published (snapshot versions are immutable; publish a new version, or "
            "pass --force to overwrite -- never while it is being served): "
            + ", ".join(cfg.object_uri(t, v, s3pull.MANIFEST_NAME) for t, v in existing))
    for t, v in existing:
        print(f"warning: --force: overwriting {cfg.object_uri(t, v)}/", file=sys.stderr)
    return existing


def upload_version(cfg: s3pull.S3Config, src: Path, raw: bytes, m: dict, version: str, deadline: float,
                   corrupt: str | None = None, create_only: bool = True) -> dict:
    tenant = m["tenant_id"]
    t0 = time.perf_counter()
    total = 0
    for key, name in s3pull.DATA_FILES.items():
        ent, p = m["files"][key], src / name
        obj = cfg.object_path(tenant, version, name)
        if name == corrupt and ent["bytes"] > 0:
            if ent["bytes"] <= MAX_IN_MEMORY_CORRUPT:
                data = bytearray(p.read_bytes())
                data[len(data) // 2] ^= 0xFF  # same size, different bytes
                put_bytes(cfg, obj, bytes(data), deadline, "application/octet-stream", create_only)
            else:  # too big to rewrite in memory: upload a 1-byte object, size check fails instead
                put_bytes(cfg, obj, b"\0", deadline, "application/octet-stream", create_only)
        else:
            put_file(cfg, obj, p, ent["sha256"], deadline, create_only)
        total += ent["bytes"]
        print(f"  put {cfg.object_uri(tenant, version, name)} ({ent['bytes']} bytes)", file=sys.stderr)
    put_bytes(cfg, cfg.object_path(tenant, version, s3pull.MANIFEST_NAME), raw, deadline, "application/json",
              create_only)
    print(f"  put {cfg.object_uri(tenant, version, s3pull.MANIFEST_NAME)} (last)", file=sys.stderr)
    return {"tenant_id": tenant, "snapshot_version": version, "bytes": total + len(raw),
            "manifest_sha256": hashlib.sha256(raw).hexdigest(),
            "object": cfg.object_uri(tenant, version, s3pull.MANIFEST_NAME),
            "upload_ms": round((time.perf_counter() - t0) * 1000, 2)}


def fixture_manifest(m: dict, version: str, **changes) -> bytes:
    f = json.loads(json.dumps(m))
    f["snapshot_version"] = version
    f["test_fixture"] = True
    for k, v in changes.items():
        if k == "graph_bytes":
            f["files"]["graph"]["bytes"] = v
        else:
            f[k] = v
    return json.dumps(f, indent=2).encode()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("src", nargs="+", type=Path, help="snapshot version dir(s), e.g. snapshots/tenant-m/v1")
    ap.add_argument("--create-bucket", action="store_true", help="PUT the bucket first (409 owned-by-you is fine)")
    ap.add_argument("--upload-negative-fixtures", action="store_true",
                    help=f"also publish {FIXTURE_CORRUPT}, {FIXTURE_WRONG_TENANT}, {FIXTURE_HUGE} from the first src")
    ap.add_argument("--wrong-tenant", default="tenant-other", help="tenant_id written into the v-wrongtenant manifest")
    ap.add_argument("--skip-verify", action="store_true", help="do not re-hash local files before uploading")
    ap.add_argument("--deadline", type=float, default=3600.0, help="overall upload deadline in seconds")
    ap.add_argument("--force", action="store_true",
                    help="overwrite versions that are already published (local dev only: published "
                         "versions are immutable; never overwrite one that is being served)")
    args = ap.parse_args()

    try:
        cfg = s3pull.S3Config.from_env()
        deadline = time.monotonic() + args.deadline
        report: dict = {"bucket": cfg.bucket, "prefix": cfg.prefix, "versions": [], "fixtures": []}
        sources = [(src, *load_manifest(src, verify=not args.skip_verify)) for src in args.src]
        targets = [(m["tenant_id"], m["snapshot_version"]) for _, _, m in sources]
        if args.upload_negative_fixtures:
            _, _, m = sources[0]
            s3pull.check_name("--wrong-tenant", args.wrong_tenant)
            if args.wrong_tenant == m["tenant_id"]:
                sys.exit("error: --wrong-tenant must differ from the snapshot's tenant_id")
            targets += [(m["tenant_id"], v) for v in (FIXTURE_CORRUPT, FIXTURE_WRONG_TENANT, FIXTURE_HUGE)]
        if args.create_bucket:
            report["bucket_status"] = create_bucket(cfg, deadline)
            print(f"bucket {cfg.bucket}: {report['bucket_status']}", file=sys.stderr)
        check_immutable(cfg, targets, deadline, args.force)  # before any object is written
        # ...and every PUT is create-only (If-None-Match: *) unless --force, so an object another
        # publisher writes after this preflight is refused with 412 instead of silently replaced.
        create_only = not args.force
        for src, raw, m in sources:
            print(f"uploading {src} -> {cfg.object_uri(m['tenant_id'], m['snapshot_version'])}/", file=sys.stderr)
            report["versions"].append(upload_version(cfg, src, raw, m, m["snapshot_version"], deadline,
                                                     create_only=create_only))
        if args.upload_negative_fixtures:
            src, raw, m = sources[0]
            print(f"uploading negative fixtures for {m['tenant_id']}", file=sys.stderr)
            report["fixtures"].append(upload_version(
                cfg, src, fixture_manifest(m, FIXTURE_CORRUPT), m, FIXTURE_CORRUPT, deadline,
                corrupt="nodes.parquet", create_only=create_only))
            for version, man in (
                (FIXTURE_WRONG_TENANT, fixture_manifest(m, FIXTURE_WRONG_TENANT, tenant_id=args.wrong_tenant)),
                (FIXTURE_HUGE, fixture_manifest(m, FIXTURE_HUGE, graph_bytes=1 << 40)),
            ):
                put_bytes(cfg, cfg.object_path(m["tenant_id"], version, s3pull.MANIFEST_NAME), man, deadline,
                          "application/json", create_only)
                print(f"  put {cfg.object_uri(m['tenant_id'], version, s3pull.MANIFEST_NAME)}", file=sys.stderr)
                report["fixtures"].append({"snapshot_version": version, "manifest_only": True})
    except s3pull.S3PullError as e:  # never contains credentials or the endpoint URL
        sys.exit(f"error: HTTP {e.status}: {e}")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
