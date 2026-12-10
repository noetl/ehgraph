# FalkorDB (Redis module). Sourced by run.sh.
FALKORDB_IMAGE="docker.io/falkordb/falkordb:v4.22.6"
IMAGES=("$FALKORDB_IMAGE")
CONTAINERS=(gdbe-falkordb)
ADAPTER_CFG='{"port": 17379}'
HEALTH_TIMEOUT=120

db_start() {
  # The image sets FALKORDB_ARGS="MAX_QUEUED_QUERIES 25 TIMEOUT 1000 RESULTSET_SIZE 10000",
  # which would kill queries after 1 s and truncate results at 10,000 rows. Replaced with
  # a 30 s default timeout (the benchmark's per-query budget), an unlimited result set and
  # a larger queue. BROWSER=0: do not start the bundled web UI (it binds 0.0.0.0:3000).
  podman run -d --name gdbe-falkordb --network host \
    --memory "$MEM" --memory-swap "$MEM" --cpus "$CPUS" \
    -v "$VOL":/var/lib/falkordb/data \
    -e BROWSER=0 \
    -e REDIS_ARGS="--port 17379 --bind 127.0.0.1" \
    -e FALKORDB_ARGS="MAX_QUEUED_QUERIES 4096 TIMEOUT_DEFAULT 30000 TIMEOUT_MAX 3600000 RESULTSET_SIZE -1" \
    "$FALKORDB_IMAGE"
}
