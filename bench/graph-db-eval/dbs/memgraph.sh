# Memgraph with MAGE (PageRank and other algorithms). Sourced by run.sh.
# --query-execution-timeout-sec: the per-query timeout is enforced by the server (the
# default, 600 s, would let one runaway query use most of a workload's budget).
MEMGRAPH_IMAGE="docker.io/memgraph/memgraph-mage:3.9.0"
IMAGES=("$MEMGRAPH_IMAGE")
CONTAINERS=(gdbe-memgraph)
ADAPTER_CFG='{"bolt_port": 17687}'
HEALTH_TIMEOUT=180

db_start() {
  # --memory-limit: Memgraph otherwise sizes itself from host RAM, not the cgroup.
  podman run -d --name gdbe-memgraph --network host \
    --memory "$MEM" --memory-swap "$MEM" --cpus "$CPUS" \
    -v "$VOL":/var/lib/memgraph \
    "$MEMGRAPH_IMAGE" \
    --bolt-address=127.0.0.1 --bolt-port=17687 \
    --monitoring-address=127.0.0.1 --monitoring-port=17444 \
    --memory-limit="$(frac_mib 90)" \
    --query-execution-timeout-sec="$QUERY_TIMEOUT_S" \
    --telemetry-enabled=false --log-level=WARNING --also-log-to-stderr=true
}
