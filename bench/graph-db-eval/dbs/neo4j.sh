# Neo4j Community 5.x (latest 5.26 LTS patch). Sourced by run.sh.
NEO4J_IMAGE="docker.io/library/neo4j:5.26.35-community"
IMAGES=("$NEO4J_IMAGE")
CONTAINERS=(gdbe-neo4j)
ADAPTER_CFG='{"bolt_port": 17687}'
HEALTH_TIMEOUT=300

db_start() {
  # Memory: heap 40% and page cache 30% of the container limit (Neo4j's own
  # guidance is to size both explicitly in containers); everything else default.
  # Routing is off and its listener moved into the 17xxx range: by default Neo4j 5 binds
  # the server-side routing port 7688.
  podman run -d --name gdbe-neo4j --network host \
    --memory "$MEM" --memory-swap "$MEM" --cpus "$CPUS" \
    -v "$VOL":/data \
    -e NEO4J_AUTH=none \
    -e NEO4J_server_default__listen__address=127.0.0.1 \
    -e NEO4J_server_bolt_listen__address=127.0.0.1:17687 \
    -e NEO4J_server_http_listen__address=127.0.0.1:17474 \
    -e NEO4J_dbms_routing_enabled=false \
    -e NEO4J_server_routing_listen__address=127.0.0.1:17688 \
    -e NEO4J_server_memory_heap_initial__size="$(frac_mib 40)m" \
    -e NEO4J_server_memory_heap_max__size="$(frac_mib 40)m" \
    -e NEO4J_server_memory_pagecache_size="$(frac_mib 30)m" \
    "$NEO4J_IMAGE"
}
