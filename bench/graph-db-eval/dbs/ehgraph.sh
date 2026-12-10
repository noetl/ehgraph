# ehgraph (this repository), standalone server. Sourced by run.sh.
# Image: the published multi-arch build of main e709836 (tags: e709836, latest).
EHGRAPH_IMAGE="${GDBE_EHGRAPH_IMAGE:-ghcr.io/noetl/ehgraph:e709836}"
IMAGES=("$EHGRAPH_IMAGE")
EH_NAME="${EH_NAME:-gdbe-ehgraph}"
CONTAINERS=("$EH_NAME")
ADAPTER_CFG='{"http_port": 17080, "bolt_port": 17687}'
HEALTH_TIMEOUT=120

db_version() { podman run --rm --entrypoint ehgraph "$EHGRAPH_IMAGE" --version; }

db_start() {
  # Session/head-view budgets scale with the container limit: the cached head view
  # that sessionless reads use is bounded by per_session_bytes (default 64 MiB,
  # too small for the M graph, which would rebuild the view on every read).
  cat > "$META/ehgraph.toml" <<TOML
instance_id = "ehgraph-gdbe"
domain = "gdbe"
data_dir = "/var/lib/ehgraph/data"
backup_prefix = "/var/lib/ehgraph/backups"
listen = "127.0.0.1:17080"
role = "primary"
backup_interval_s = 0

[budgets]
global_bytes = $(frac_bytes 50)
per_session_bytes = $(frac_bytes 40)

[auth]
mode = "disabled"

[bolt]
listen = "127.0.0.1:17687"
default_namespace = "bench"
TOML
  chmod 644 "$META/ehgraph.toml"
  podman run -d --name "$EH_NAME" --network host \
    --memory "$MEM" --memory-swap "$MEM" --cpus "$CPUS" \
    -v "$VOL":/var/lib/ehgraph \
    -v "$META/ehgraph.toml":/etc/ehgraph/config.toml:ro \
    "$EHGRAPH_IMAGE"
}
