# JanusGraph 1.x, BerkeleyDB JE backend (embedded), Gremlin Server. Sourced by run.sh.
JANUS_IMAGE="docker.io/janusgraph/janusgraph:1.2.0"
IMAGES=("$JANUS_IMAGE")
CONTAINERS=(gdbe-janusgraph)
ADAPTER_CFG='{"port": 17182}'
HEALTH_TIMEOUT=300

db_start() {
  # Heap 60% of the limit (BerkeleyDB JE cache is a percentage of heap, default 65%).
  podman run -d --name gdbe-janusgraph --network host \
    --memory "$MEM" --memory-swap "$MEM" --cpus "$CPUS" \
    -v "$VOL":/var/lib/janusgraph \
    -e JANUS_PROPS_TEMPLATE=berkeleyje \
    -e gremlinserver.host=127.0.0.1 \
    -e gremlinserver.port=17182 \
    -e JAVA_OPTIONS="-Xms$(frac_mib 60)m -Xmx$(frac_mib 60)m" \
    "$JANUS_IMAGE"
}
