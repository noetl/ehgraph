# NebulaGraph 3.8: metad + storaged + graphd in one pod (shared CPU/memory limit). Sourced by run.sh.
NEBULA_VER="v3.8.0"
IMAGES=("docker.io/vesoft/nebula-metad:$NEBULA_VER" "docker.io/vesoft/nebula-storaged:$NEBULA_VER" "docker.io/vesoft/nebula-graphd:$NEBULA_VER")
POD=gdbe-nebula
CONTAINERS=(gdbe-nebula-metad gdbe-nebula-storaged gdbe-nebula-graphd)
ADAPTER_CFG='{"graph_port": 17669, "storage_port": 17779, "storage_host": "127.0.0.1"}'
HEALTH_TIMEOUT=300

db_version() { podman run --rm --entrypoint /usr/local/nebula/bin/nebula-graphd "${IMAGES[2]}" --version 2>&1 | head -3; }

db_start() {
  # Ports (all 127.0.0.1): metad 17559 (+raft 17560), storaged 17779 (admin 17778, raft 17780),
  # graphd 17669; HTTP status ports 17561/17783/17671.
  # heartbeat_interval_secs=2 (default 10) only shortens schema propagation at startup.
  local common="--meta_server_addrs=127.0.0.1:17559 --local_ip=127.0.0.1 --ws_ip=127.0.0.1 --heartbeat_interval_secs=2 --logtostderr=true --redirect_stdout=false --stderrthreshold=0 --minloglevel=1"
  podman pod create --name "$POD" --network host --memory "$MEM" --memory-swap "$MEM" --cpus "$CPUS" || return 1
  podman run -d --pod "$POD" --name gdbe-nebula-metad -v "$VOL":/data \
    "${IMAGES[0]}" $common --port=17559 --ws_http_port=17561 --data_path=/data/meta || return 1
  podman run -d --pod "$POD" --name gdbe-nebula-storaged -v "$VOL":/data \
    "${IMAGES[1]}" $common --port=17779 --ws_http_port=17783 --data_path=/data/storage || return 1
  podman run -d --pod "$POD" --name gdbe-nebula-graphd \
    "${IMAGES[2]}" $common --port=17669 --ws_http_port=17671
}
