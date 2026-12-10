#!/usr/bin/env bash
# Graph database benchmark driver.
#
#   ./run.sh <db|all|list> <size> [--host-tag NAME] [--mem 8g] [--cpus 8] [--health-timeout S]
#
# For each database: build the client image if missing, pull the pinned DB image(s),
# start the DB (one at a time) with memory/CPU limits on a gdbe-<db>-data volume,
# wait for health, load, record the footprint, run the workloads, tear down.
# A failing database is recorded in its results JSON and the next one runs.
#
# Safety: only containers/pods/volumes named gdbe-* are created or removed, only
# host ports 17000-17999 are used (DBs bind 127.0.0.1 where they allow it), nothing
# global (no prune, no kind/kubectl). A per-user lock file (flock) prevents two runs
# from overlapping, and a run refuses to start while any gdbe-* container, pod or
# volume exists (it never removes what it did not create).
#
# Requires a Linux host: bash >= 4, cgroup v2, util-linux (flock, lscpu), rootless podman.
set -uo pipefail

if [[ "$(uname -s)" != "Linux" ]]; then
  echo "run.sh needs a Linux host (cgroup v2, podman without a VM); this is $(uname -s)" >&2; exit 2
fi
if (( BASH_VERSINFO[0] < 4 )); then echo "run.sh needs bash >= 4" >&2; exit 2; fi
[[ -f /sys/fs/cgroup/cgroup.controllers ]] || { echo "run.sh needs cgroup v2" >&2; exit 2; }
command -v flock >/dev/null || { echo "run.sh needs flock (util-linux)" >&2; exit 2; }

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"

# tigergraph and graphdb are disabled for license reasons (see dbs/tigergraph.sh, dbs/graphdb.sh).
ALL_DBS="ehgraph ehgraph-bolt neo4j memgraph falkordb arcadedb nebula janusgraph"

usage() {
  sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'
  echo
  echo "databases: $ALL_DBS (tigergraph, graphdb: disabled, license)"
  echo "sizes: XS S M L, or NODES:EDGES_PER_NODE (e.g. 50000:8; data and results use the name C50000x8)"
  echo "env: GDBE_MEM GDBE_CPUS GDBE_BATCH_NODES GDBE_BATCH_EDGES GDBE_QUERY_TIMEOUT_S GDBE_WORKLOAD_BUDGET_S"
  echo "     GDBE_WORKLOADS GDBE_CONC_LEVELS GDBE_CONC_DURATION_S GDBE_CONC_WARMUP_S"
  exit "${1:-1}"
}

[[ $# -ge 1 ]] || usage
DB_ARG="$1"; shift
[[ "$DB_ARG" == "list" ]] && { echo "$ALL_DBS"; exit 0; }
[[ $# -ge 1 ]] || usage
SIZE="$1"; shift
SIZE_UP="$(echo "$SIZE" | tr '[:lower:]' '[:upper:]')"
GEN_SPEC="$SIZE"
if [[ "$SIZE_UP" =~ ^(XS|S|M|L)$ ]]; then
  SIZE="$SIZE_UP"; GEN_SPEC="$SIZE"
elif [[ "$SIZE" =~ ^([0-9]+):([0-9]+)$ ]]; then
  # One name everywhere (data/, results, bench.py): C<nodes>x<edges per node>.
  SIZE="C${BASH_REMATCH[1]}x${BASH_REMATCH[2]}"; GEN_SPEC="$SIZE"
elif [[ "$SIZE_UP" =~ ^C([0-9]+)X([0-9]+)$ ]]; then
  SIZE="C${BASH_REMATCH[1]}x${BASH_REMATCH[2]}"; GEN_SPEC="$SIZE"
else
  echo "unknown size $SIZE"; usage
fi

case "$(uname -m)" in x86_64) HOST_TAG=amd64 ;; aarch64|arm64) HOST_TAG=arm64 ;; *) HOST_TAG="$(uname -m)" ;; esac
MEM="${GDBE_MEM:-8g}"
CPUS="${GDBE_CPUS:-8}"
HEALTH_TIMEOUT_OVERRIDE=""
while [[ $# -gt 0 ]]; do
  case "$1" in
    --host-tag) HOST_TAG="$2"; shift 2 ;;
    --mem) MEM="$2"; shift 2 ;;
    --cpus) CPUS="$2"; shift 2 ;;
    --health-timeout) HEALTH_TIMEOUT_OVERRIDE="$2"; shift 2 ;;
    -h|--help) usage 0 ;;
    *) echo "unknown option $1"; usage ;;
  esac
done

QUERY_TIMEOUT_S="${GDBE_QUERY_TIMEOUT_S:-30}"
[[ "$QUERY_TIMEOUT_S" =~ ^[0-9]+$ ]] || { echo "GDBE_QUERY_TIMEOUT_S must be whole seconds"; exit 2; }

# One run at a time per user (rootless podman names are per user). Held until exit.
LOCK_FILE="${XDG_RUNTIME_DIR:-/tmp}/gdbe-$(id -u).lock"
exec 9>"$LOCK_FILE"
if ! flock -n 9; then
  echo "another graph-db-eval run holds $LOCK_FILE; refusing to start" >&2; exit 3
fi
# podman must not inherit the lock fd: conmon or the rootless pause process would keep
# the lock after this script exits.
podman() { command podman "$@" 9>&-; }
# Anything named gdbe-* belongs to another run (another clone, an older harness without
# the lock, or a crashed run): refuse instead of removing it.
existing="$( { podman ps -a --format '{{.Names}}'; podman pod ps --format '{{.Name}}'; podman volume ls --format '{{.Name}}'; } 2>/dev/null | grep '^gdbe-' | grep -v '^gdbe-client$' || true)"
if [[ -n "$existing" ]]; then
  echo "gdbe-* containers/pods/volumes already exist (another run, or leftovers of a crashed one):" >&2
  echo "$existing" | sed 's/^/  /' >&2
  echo "refusing to start. If they are leftovers, check and remove them by hand." >&2
  exit 3
fi

RESULTS="$HERE/results/$HOST_TAG"
LOGS="$RESULTS/logs"
mkdir -p "$RESULTS" "$LOGS" "$HERE/data"

CLIENT_HASH="$(cat Containerfile requirements.txt | sha256sum | cut -c1-12)"
CLIENT_IMAGE="localhost/gdbe-client:$CLIENT_HASH"

log() { echo "[$(date -u +%H:%M:%S)] $*" >&2; }

# Memory limit in MiB (accepts 8g, 8gb, 8gi, 8192m, 8192mb, 8192mi, or bytes).
mem_mib() {
  local v="${MEM,,}"
  v="${v%b}"; v="${v%i}"
  case "$v" in
    *[!0-9gm]*|"") echo "bad memory size: $MEM" >&2; exit 2 ;;
    *g) echo $(( ${v%g} * 1024 )) ;;
    *m) echo "${v%m}" ;;
    *) echo $(( v / 1048576 )) ;;
  esac
}
# frac PERCENT -> MiB of the memory limit
frac_mib() { echo $(( $(mem_mib) * $1 / 100 )); }
frac_bytes() { echo $(( $(mem_mib) * $1 / 100 * 1048576 )); }
mem_mib >/dev/null || exit 2  # validate --mem / GDBE_MEM once, up front

ensure_client() {
  if ! podman image exists "$CLIENT_IMAGE"; then
    log "building client image $CLIENT_IMAGE"
    podman build -q -t "$CLIENT_IMAGE" -f Containerfile . >/dev/null || { log "client image build failed"; exit 1; }
  fi
}

# Run the client container (host network, bench dir mounted at /bench).
# Exit status 130 means Ctrl-C: bench.py catches SIGINT and exits normally, and bash
# then skips its INT trap, so the interrupt is handled here explicitly.
INTERRUPTING=0
client() {
  local name="gdbe-client-${CUR_DB:-x}" rc
  podman rm -f -t 5 "$name" >/dev/null 2>&1 || true
  podman run --rm --name "$name" --network host --env 'GDBE_*' \
    -v "$HERE":/bench -w /bench "$CLIENT_IMAGE" "$@"
  rc=$?
  if [[ $rc -eq 130 && $INTERRUPTING -eq 0 ]]; then on_interrupt; fi
  return $rc
}

on_interrupt() {
  INTERRUPTING=1
  if [[ -n "$CUR_DB" ]]; then record_error "interrupted"; finalize; cleanup; fi
  exit 130
}

ensure_dataset() {
  local want; want="$(sed -n 's/^GEN_VERSION = //p' gen.py)"
  if ! grep -q "\"gen_version\": $want\b" "data/$SIZE/meta.json" 2>/dev/null; then
    log "generating dataset $SIZE (generator version $want)"
    client python /bench/gen.py "$GEN_SPEC" --out /bench/data --force || { log "dataset generation failed"; exit 1; }
  fi
}

# ---------------------------------------------------------------- per-run state
CUR_DB=""
META=""
CONTAINERS=()
POD=""
VOL=""

record_error() { echo "$*" >> "$META/errors.txt"; log "ERROR: $*"; }

cleanup() {
  local c
  [[ -z "$CUR_DB" ]] && return 0
  for c in "${CONTAINERS[@]}"; do
    [[ "$c" == gdbe-* ]] || continue
    podman logs --tail 300 "$c" > "$LOGS/$c-$SIZE.log" 2>&1 || true
    podman rm -f -t 10 "$c" >/dev/null 2>&1 || true
  done
  podman rm -f -t 5 "gdbe-client-$CUR_DB" >/dev/null 2>&1 || true
  if [[ -n "$POD" && "$POD" == gdbe-* ]]; then podman pod rm -f "$POD" >/dev/null 2>&1 || true; fi
  if [[ -n "$VOL" && "$VOL" == gdbe-* ]]; then podman volume rm -f "$VOL" >/dev/null 2>&1 || true; fi
}

host_info() {
  {
    echo "date_utc=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
    echo "hostname_hash=$(hostname | sha256sum | cut -c1-8)"
    echo "arch=$(uname -m)"
    echo "kernel=$(uname -r)"
    echo "os=$(. /etc/os-release 2>/dev/null; echo "${PRETTY_NAME:-unknown}")"
    echo "cpu_model=$(lscpu | sed -n 's/^Model name:[[:space:]]*//p' | head -1)"
    echo "nproc=$(nproc)"
    echo "mem_total_bytes=$(free -b | awk '/^Mem:/{print $2}')"
    echo "podman=$(podman --version | awk '{print $3}')"
    local virt; virt="$(systemd-detect-virt 2>/dev/null | head -1)"
    echo "virtualization=${virt:-unknown}"
    echo "query_timeout_s=$QUERY_TIMEOUT_S"
    echo "db_mem_limit=$MEM"
    echo "db_cpus=$CPUS"
    echo "client_image=$CLIENT_IMAGE"
  } > "$META/host.env"
  lscpu > "$META/lscpu.txt" 2>/dev/null || true
}

record_images() {
  local img
  : > "$META/images.tsv"
  for img in "${IMAGES[@]}"; do
    local digest id
    digest="$(podman image inspect --format '{{.Digest}}' "$img" 2>/dev/null)"
    id="$(podman image inspect --format '{{.Id}}' "$img" 2>/dev/null)"
    printf '%s\t%s\t%s\n' "$img" "$digest" "$id" >> "$META/images.tsv"
  done
  printf '%s\t%s\t%s\n' "$CLIENT_IMAGE" "$(podman image inspect --format '{{.Digest}}' "$CLIENT_IMAGE")" client >> "$META/images.tsv"
}

# footprint LABEL: memory of every DB container + data volume size.
footprint() {
  local label="$1" c out="$META/footprint-$1.tsv"
  : > "$out"
  for c in "${CONTAINERS[@]}"; do
    podman container exists "$c" || continue
    local stats cg anon file peak cur
    stats="$(podman stats --no-stream --format json "$c" 2>/dev/null | tr -d "\n " | sed -n "s/.*\"mem_usage\":\"\([^\"]*\)\".*/\1/p")"
    cg="/sys/fs/cgroup$(podman inspect -f '{{.State.CgroupPath}}' "$c" 2>/dev/null)"
    anon="$(awk '$1=="anon"{print $2}' "$cg/memory.stat" 2>/dev/null)"
    file="$(awk '$1=="file"{print $2}' "$cg/memory.stat" 2>/dev/null)"
    peak="$(cat "$cg/memory.peak" 2>/dev/null)"
    cur="$(cat "$cg/memory.current" 2>/dev/null)"
    printf 'container\t%s\t%s\t%s\t%s\t%s\t%s\n' "$c" "${stats:-}" "${anon:-}" "${file:-}" "${peak:-}" "${cur:-}" >> "$out"
  done
  if [[ -n "$VOL" ]]; then
    local mp size
    mp="$(podman volume inspect -f '{{.Mountpoint}}' "$VOL" 2>/dev/null)"
    size="$(podman unshare du -sb "$mp" 2>/dev/null | awk '{print $1}')"
    printf 'volume\t%s\t%s\n' "$VOL" "${size:-}" >> "$out"
  fi
}

finalize() {
  client python /bench/bench.py --phase finalize --db "$CUR_DB" --size "$SIZE" --host-tag "$HOST_TAG" \
    --meta "/bench/${META#"$HERE"/}" || log "finalize failed"
}

run_one() {
  CUR_DB="$1"
  local dbfile="$HERE/dbs/$CUR_DB.sh"
  [[ -f "$dbfile" ]] || { log "unknown db $CUR_DB"; return 1; }
  CONTAINERS=(); POD=""; VOL="gdbe-${CUR_DB}-data"; IMAGES=(); ADAPTER_CFG='{}'; HEALTH_TIMEOUT=300; SKIP_REASON=""
  unset -f db_start db_version 2>/dev/null || true
  # shellcheck source=/dev/null
  source "$dbfile"
  [[ -n "$HEALTH_TIMEOUT_OVERRIDE" ]] && HEALTH_TIMEOUT="$HEALTH_TIMEOUT_OVERRIDE"
  META="$RESULTS/.meta-$CUR_DB-$SIZE"
  rm -rf "$META"; mkdir -p "$META"
  printf '%s\n' "$ADAPTER_CFG" > "$META/adapter_cfg.json"
  host_info
  trap 'cleanup' EXIT
  trap 'on_interrupt' INT TERM
  log "=== $CUR_DB size=$SIZE host=$HOST_TAG mem=$MEM cpus=$CPUS"
  rm -f "$RESULTS/$CUR_DB-$SIZE.json" "$RESULTS/$CUR_DB-$SIZE.samples.json.gz"

  if [[ -n "$SKIP_REASON" ]]; then
    record_error "skipped: $SKIP_REASON"
    echo "$SKIP_REASON" > "$META/skip.txt"
    finalize; cleanup; CUR_DB=""; return 0
  fi

  # Never remove what this run did not create: a name collision means another run.
  local c
  for c in "${CONTAINERS[@]}" ${POD:+"$POD"}; do
    if podman container exists "$c" 2>/dev/null || podman pod exists "$c" 2>/dev/null; then
      record_error "$c already exists (not created by this run); not touching it"
      finalize; CONTAINERS=(); POD=""; VOL=""; CUR_DB=""; return 1
    fi
  done
  if podman volume exists "$VOL" 2>/dev/null; then
    record_error "volume $VOL already exists (not created by this run); not touching it"
    finalize; CONTAINERS=(); POD=""; VOL=""; CUR_DB=""; return 1
  fi

  local img
  for img in "${IMAGES[@]}"; do
    if ! podman image exists "$img"; then
      log "pulling $img"
      podman pull -q "$img" >/dev/null || { record_error "pull failed: $img"; finalize; cleanup; CUR_DB=""; return 1; }
    fi
  done
  record_images
  if declare -F db_version >/dev/null; then db_version > "$META/db_version.txt" 2>&1 || true; fi

  podman volume create "$VOL" >/dev/null || { record_error "volume create failed"; finalize; cleanup; CUR_DB=""; return 1; }
  local t0; t0=$(date +%s)
  if ! db_start > "$META/start.log" 2>&1; then
    record_error "start failed: $(tail -c 600 "$META/start.log" | tr '\n' ' ')"
    finalize; cleanup; CUR_DB=""; return 1
  fi
  if ! client python /bench/bench.py --phase wait --db "$CUR_DB" --size "$SIZE" --host-tag "$HOST_TAG" \
        --cfg "$ADAPTER_CFG" --timeout "$HEALTH_TIMEOUT"; then
    record_error "not healthy within ${HEALTH_TIMEOUT}s"
    finalize; cleanup; CUR_DB=""; return 1
  fi
  echo "startup_s=$(( $(date +%s) - t0 ))" >> "$META/host.env"
  footprint idle

  if ! client python /bench/bench.py --phase load --db "$CUR_DB" --size "$SIZE" --host-tag "$HOST_TAG" --cfg "$ADAPTER_CFG"; then
    record_error "load phase failed (see results errors)"
    footprint after_load
    finalize; cleanup; CUR_DB=""; return 1
  fi
  sleep 5   # let background flushes settle before measuring
  footprint after_load

  client python /bench/bench.py --phase bench --db "$CUR_DB" --size "$SIZE" --host-tag "$HOST_TAG" --cfg "$ADAPTER_CFG" \
    || record_error "bench phase exited non-zero"
  for c in "${CONTAINERS[@]}"; do
    podman container exists "$c" && [[ "$(podman inspect -f '{{.State.Running}}' "$c")" == "true" ]] \
      || record_error "container $c is not running at the end (crash or OOM: $(podman inspect -f '{{.State.OOMKilled}} exit={{.State.ExitCode}}' "$c" 2>/dev/null))"
  done
  footprint after_bench
  finalize
  cleanup
  trap - EXIT INT TERM
  CUR_DB=""
  return 0
}

ensure_client
ensure_dataset

if [[ "$DB_ARG" == "all" ]]; then DBS="$ALL_DBS"; else DBS="${DB_ARG//,/ }"; fi
rc=0
# Ctrl-C: the per-database subshell tears its database down and exits 130; the parent
# then stops instead of moving on to the next database.
trap 'INTERRUPTED=1' INT TERM
INTERRUPTED=0
for db in $DBS; do
  # Subshell: per-DB traps and state; a failure never stops the loop.
  ( run_one "$db" )
  st=$?
  if [[ $st -eq 130 || $INTERRUPTED -eq 1 ]]; then log "interrupted; stopping"; exit 130; fi
  [[ $st -eq 0 ]] || { rc=1; log "$db failed; continuing"; }
done
log "done. results in $RESULTS  (python3 report.py, or: podman run --rm -v \$PWD:/bench -w /bench $CLIENT_IMAGE python report.py)"
exit $rc
