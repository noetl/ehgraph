# ArcadeDB server (JVM image). Sourced by run.sh.
ARCADEDB_IMAGE="docker.io/arcadedata/arcadedb:26.12.1"
IMAGES=("$ARCADEDB_IMAGE")
CONTAINERS=(gdbe-arcadedb)
ADAPTER_CFG='{"http_port": 17480, "password": "gdbe-bench-pw"}'
HEALTH_TIMEOUT=180

db_start() {
  # Heap: the image default -XX:MaxRAMPercentage=75 (of the container limit), unchanged.
  # arcadedb.command.timeout: server-side command timeout = the per-query timeout (ms).
  podman run -d --name gdbe-arcadedb --network host \
    --memory "$MEM" --memory-swap "$MEM" --cpus "$CPUS" \
    -v "$VOL":/home/arcadedb/databases \
    -e JAVA_OPTS="-Darcadedb.server.rootPassword=gdbe-bench-pw -Darcadedb.server.httpIncomingHost=127.0.0.1 -Darcadedb.server.httpIncomingPort=17480 -Darcadedb.command.timeout=$(( QUERY_TIMEOUT_S * 1000 ))" \
    "$ARCADEDB_IMAGE"
}
