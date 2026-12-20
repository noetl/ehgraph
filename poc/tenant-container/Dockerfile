# Stateless warm-pool tenant container: LadybugDB (openCypher) + DuckDB (OLAP) + Polars (time-series).
#
# Build natively on the target arch (no cross-compiling; amd64 on the AMD box / MS-A2):
#   podman build --format docker -t tenant-graph-poc:0.1.0 .    # --format docker keeps HEALTHCHECK
#   docker build -t tenant-graph-poc:0.1.0 .
#
# Run (rootless Podman or Docker), read-only root FS, snapshots read-only:
#   podman run -d --name tenant-graph-poc -p 127.0.0.1:18080:8080 \
#     --read-only --tmpfs /tmp:rw,size=512m,mode=1777 \
#     -v "$PWD/snapshots:/snapshots:ro,z" --cap-drop ALL --security-opt no-new-privileges \
#     tenant-graph-poc:0.1.0
#
# S3 snapshot source (README, "S3 / object-store snapshot source"): no snapshot mount, a private
# tmpfs cache instead, e.g.
#   -e SNAPSHOT_SOURCE=s3 -e SNAPSHOT_CACHE_DIR=/cache \
#   --tmpfs /cache:rw,size=1g,mode=0700,uid=10001,gid=10001 \
#   -e S3_ENDPOINT=https://... -e S3_BUCKET=... --env-file <file with AWS_* credentials>
#
# The same image builds snapshots (see README, "Build snapshots in a throwaway container").
FROM docker.io/library/python:3.13-slim

# Nothing may write outside /tmp at runtime (works with --read-only --tmpfs /tmp):
# no .pyc files, HOME/TMPDIR and engine spill/temp dirs all under /tmp.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    HOME=/tmp \
    TMPDIR=/tmp \
    POLARS_TEMP_DIR=/tmp/polars \
    DUCKDB_TEMP_DIR=/tmp/duckdb \
    XDG_CACHE_HOME=/tmp/.cache \
    SNAPSHOT_ROOT=/snapshots \
    MALLOC_ARENA_MAX=2

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Code is root-owned and read-only for the runtime user; bytecode is precompiled at build
# time (PYTHONDONTWRITEBYTECODE only stops writing it at runtime).
COPY app.py build_snapshot.py s3pull.py upload_snapshot.py ./
RUN python -m compileall -q /app \
    && groupadd --system --gid 10001 tenant \
    && useradd --system --uid 10001 --gid 10001 --no-create-home --home-dir /tmp \
       --shell /usr/sbin/nologin tenant \
    && mkdir -p /snapshots \
    && chmod 0755 /snapshots

USER 10001:10001

EXPOSE 8080

# stdlib only (no curl/wget in the image); urlopen raises on non-2xx -> exit 1.
HEALTHCHECK --interval=10s --timeout=3s --start-period=20s --retries=3 \
  CMD ["python", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/v1/health', timeout=2)"]

CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8080", "--workers", "1", "--no-server-header"]
