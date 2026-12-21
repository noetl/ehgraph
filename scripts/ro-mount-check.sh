#!/usr/bin/env bash
# Read-only mount verification gate for native read-only snapshots (STORE_FORMAT 3),
# piece 3 section 8 ("Tests and benchmarks").
#
#   1. prepare: a writable store (W) with a full v3 snapshot <id> copied to an
#      immutable bundle (B, then chmod -R a-w); the same rows listed in W's manifest
#      as a v2 snapshot <id2> (W/namespaces/prod/snapshots/<id2>: no graph.csr, a v2
#      meta.json, a manifest entry without a csr block); a standalone v2 copy
#      (W/v2_snap/<id>); and reference answers.
#   2-3. Mapped case (required): the bundle is bind-mounted read-only in a private
#      user+mount namespace and opened with ImmutableDir + open_dir_mapped under
#      strace. Requires: exit 0, Mapped{verity:false}, PoC answers equal to an owned
#      rebuild, no write-capable open, no mutating syscall and no non-read-only ioctl
#      on the bundle (paths and fd-resolved paths; the traced set is listed under
#      "strace" below), and byte-identical `find -printf` metadata of B.
#   4. Fallback case (required): W is mounted read-only while a live writer on the
#      host commits to it (sealing off). Three signal files make the overlap proven,
#      not timed: the writer commits, signals that it started, and keeps committing
#      until the reader signals; the reader then opens the v3 snapshot <id> (Heap,
#      or Mapped{verity:true}) with the safe open_in_data_dir, waits until head.json
#      shows a writer commit made after that open, then opens the manifest-listed v2
#      snapshot <id2> (ArrowRebuild(V2Snapshot)), requires the head version to have
#      advanced across both opens, signals with both held open, and waits until the
#      writer has committed another batch (head advanced again) before it runs its
#      queries. Answers must be equal
#      across v3, v2 and an owned rebuild (and the standalone open_v2_snapshot_dir
#      copy); no write syscall and no non-read-only ioctl on W. W's metadata must be
#      byte-identical except for exactly what those commits change: head.json, the
#      active change-log part, the derived cache marker, and the namespace and
#      derived directory entries (head.json and cache.json are replaced by rename).
#      manifest.json, instance.json, LOCK, schemas, sealed parts, active.meta.json,
#      every snapshot directory and v2_snap are compared; manifest.json and every file
#      of both listed snapshots and of v2_snap/<id> must also be byte-identical in
#      content (sha256).
#   5. Verity case: exercised only when the fsverity CLI and the filesystem support
#      it. Safe open_dir (Integrity::Verity, no ImmutableDir) must give
#      Mapped{verity:true}, equal answers, and a refused write open of graph.csr.
#
# Linux only. Needs util-linux `unshare` with unprivileged user namespaces and a
# working `strace` (required: the gate fails without it); `fsverity` is optional.
#
# Usage:
#   cargo build --release -p ehgraph --example ro_mount_verify
#   scripts/ro-mount-check.sh [--bin <path-to-ro_mount_verify>] [--work-root <dir>]
#
# --work-root picks where the temp dirs go (default: $TMPDIR or /tmp). Use a
# directory on ext4/f2fs with the verity feature to exercise step 5.

set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$REPO_ROOT/target/release/examples/ro_mount_verify"
WORK_ROOT="${TMPDIR:-/tmp}"
APPEND_COUNT=200
APPEND_PAUSE_MS=10

log() { printf '[ro-mount-check] %s\n' "$*" >&2; }
die() {
  log "FAIL: $*"
  exit 1
}

usage() {
  sed -n '2,/^$/s/^# \{0,1\}//p' "${BASH_SOURCE[0]}"
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --bin)
      BIN="${2:?--bin needs a path}"
      shift 2
      ;;
    --work-root)
      WORK_ROOT="${2:?--work-root needs a directory}"
      shift 2
      ;;
    -h | --help)
      usage
      exit 0
      ;;
    *)
      log "unknown argument: $1"
      usage >&2
      exit 2
      ;;
  esac
done

[[ "$(uname -s)" == "Linux" ]] || die "Linux only (needs unshare, bind mounts and /proc/self/mountinfo)"
[[ -x "$BIN" ]] || die "$BIN is missing; build it: cargo build --release -p ehgraph --example ro_mount_verify"
BIN="$(readlink -f "$BIN")"
command -v unshare >/dev/null 2>&1 || die "unshare (util-linux) is required"
unshare -rm true 2>/dev/null || die "unprivileged user namespaces are unavailable (unshare -rm failed)"

# --- strace (required) -------------------------------------------------------
command -v strace >/dev/null 2>&1 || die "strace is required (the write-syscall check is part of the gate)"

# Every open and every path- or fd-based mutating call:
#   opens:      open openat openat2 open_by_handle_at (fail on a write-capable flag)
#   namespace:  creat unlink unlinkat rename renameat renameat2 mkdir mkdirat rmdir
#               link linkat symlink symlinkat mknod mknodat
#   attributes: chmod fchmod fchmodat fchmodat2 chown fchown lchown fchownat
#               utime utimes futimesat utimensat
#   xattrs:     setxattr lsetxattr fsetxattr removexattr lremovexattr fremovexattr
#   contents:   truncate ftruncate fallocate copy_file_range (its output fd)
#   ioctls:     ioctl (only the read-only requests in IOCTL_READ_ONLY may target a
#               file under the bundle or data dir; any other one fails the gate)
# REQUIRED exist on x86_64 and aarch64 alike and must be traceable here. OPTIONAL are
# legacy or new calls some architectures or kernels lack (aarch64 has no open, creat,
# unlink, rename, renameat, mkdir, rmdir, link, symlink, mknod, chmod, chown, lchown,
# utime, utimes, futimesat; fchmodat2 is Linux 6.6+): they are passed as `?name`, so
# strace traces each one wherever it exists and does not fail where it does not.
REQUIRED="openat unlinkat mkdirat linkat symlinkat mknodat truncate ftruncate fallocate \
fchmod fchmodat fchown fchownat utimensat setxattr lsetxattr fsetxattr removexattr \
lremovexattr fremovexattr copy_file_range ioctl"
OPTIONAL="open openat2 open_by_handle_at creat unlink rename renameat renameat2 mkdir rmdir \
link symlink mknod chmod fchmodat2 chown lchown utime utimes futimesat"
SYSCALLS=""
for sc in $REQUIRED; do
  strace -f -qq -o /dev/null -e trace="$sc" true 2>/dev/null ||
    die "strace cannot trace $sc on this host"
  SYSCALLS="${SYSCALLS:+$SYSCALLS,}$sc"
done
OPTIONAL_TRACED=""
OPTIONAL_ABSENT=""
for sc in $OPTIONAL; do
  if strace -f -qq -o /dev/null -e trace="$sc" true 2>/dev/null; then
    OPTIONAL_TRACED="${OPTIONAL_TRACED:+$OPTIONAL_TRACED,}$sc"
  else
    OPTIONAL_ABSENT="${OPTIONAL_ABSENT:+$OPTIONAL_ABSENT,}$sc"
  fi
done
[[ ",$OPTIONAL_TRACED," == *",renameat,"* || ",$OPTIONAL_TRACED," == *",renameat2,"* ]] ||
  die "strace can trace neither renameat nor renameat2 on this host"
for sc in $OPTIONAL; do
  SYSCALLS="$SYSCALLS,?$sc"
done
if ! strace -f -qq -o /dev/null -e trace="$SYSCALLS" true 2>/dev/null; then
  # An strace without `?name` support: pass the optional calls it knows by name
  # (the same set it would trace with `?`).
  SYSCALLS="${SYSCALLS%%,\?*}${OPTIONAL_TRACED:+,$OPTIONAL_TRACED}"
  strace -f -qq -o /dev/null -e trace="$SYSCALLS" true 2>/dev/null ||
    die "strace rejects the syscall filter $SYSCALLS"
fi
unshare -rm strace -f -y -qq -o /dev/null -e trace="$SYSCALLS" true 2>/dev/null ||
  die "strace does not work inside an unprivileged user namespace"
log "strace -f -y: tracing $SYSCALLS"
log "optional calls traced on this host: ${OPTIONAL_TRACED:-none}; absent here: ${OPTIONAL_ABSENT:-none}"

# Every open flag that can modify a file, and every mutating syscall (as named in
# strace output, which prefixes each line with the pid under -f). copy_file_range is
# checked apart: only its output fd (third argument) mutates.
WRITE_FLAGS='O_WRONLY|O_RDWR|O_CREAT|O_TRUNC|O_APPEND'
OPEN_RE='(^|[[:space:]])(open|openat|openat2|open_by_handle_at)\('
MUTATE_RE='(^|[[:space:]])(creat|unlink|unlinkat|rename|renameat|renameat2|mkdir|mkdirat|rmdir|link|linkat|symlink|symlinkat|mknod|mknodat|chmod|fchmod|fchmodat|fchmodat2|chown|fchown|lchown|fchownat|utime|utimes|futimesat|utimensat|setxattr|lsetxattr|fsetxattr|removexattr|lremovexattr|fremovexattr|truncate|ftruncate|fallocate)\('
COPY_RE='(^|[[:space:]])copy_file_range\('
IOCTL_RE='(^|[[:space:]])ioctl\('
# The only ioctl requests allowed on an fd under the bundle or data dir: read-only
# queries (fs-verity measurement and metadata reads, inode flag and fsxattr reads),
# as strace names them, as raw hex, and in strace's _IOC() form for builds that lack
# the name. Separated by ';'. Everything else, e.g. FS_IOC_ENABLE_VERITY
# (0x40806685), FS_IOC_SETFLAGS (0x40086602) or FS_IOC_FSSETXATTR (0x401c5820), fails.
IOCTL_READ_ONLY="FS_IOC_MEASURE_VERITY;0xc0046686;_IOC(_IOC_READ|_IOC_WRITE, 0x66, 0x86, 0x4)\
;FS_IOC_READ_VERITY_METADATA;0xc0286687;_IOC(_IOC_READ|_IOC_WRITE, 0x66, 0x87, 0x28)\
;FS_IOC_GETFLAGS;0x80086601;_IOC(_IOC_READ, 0x66, 0x1, 0x8)\
;FS_IOC32_GETFLAGS;0x80046601;_IOC(_IOC_READ, 0x66, 0x1, 0x4)\
;FS_IOC_FSGETXATTR;0x801c581f;_IOC(_IOC_READ, 0x58, 0x1f, 0x1c)"

ROOT="$(mktemp -d "$WORK_ROOT/ro-mount-check.XXXXXX")"
W="$ROOT/data"           # writable store (live writer target)
B="$ROOT/bundle"         # immutable v3 bundle (chmod -R a-w)
MNT_B="$ROOT/mnt-bundle" # read-only view of B
MNT_W="$ROOT/mnt-data"   # read-only view of W
SYNC="$ROOT/sync"        # writable reader/writer handshake files, outside W
LOGS="$ROOT/logs"
WRITER_PID=""

cleanup() {
  local status=$?
  if [[ -n "$WRITER_PID" ]] && kill -0 "$WRITER_PID" 2>/dev/null; then
    kill "$WRITER_PID" 2>/dev/null || true
    wait "$WRITER_PID" 2>/dev/null || true
  fi
  if [[ $status -ne 0 && -d "$LOGS" ]]; then
    log "logs of the failed run:"
    for f in "$LOGS"/*; do
      [[ -f "$f" ]] || continue
      log "--- $(basename "$f") (last 40 lines)"
      tail -n 40 "$f" >&2 || true
    done
  fi
  chmod -R u+w "$ROOT" 2>/dev/null || true
  rm -rf "$ROOT"
}
trap cleanup EXIT

mkdir -p "$W" "$B" "$MNT_B" "$MNT_W" "$SYNC" "$LOGS"

# run_ro <src> <mountpoint> <trace-file> <command...>
# Runs <command> in a private user+mount namespace where <src> is bind-mounted
# read-only at <mountpoint>, under strace -f -y (fds decoded to paths).
run_ro() {
  local src="$1" mnt="$2" trace="$3"
  shift 3
  # shellcheck disable=SC2016 # expanded by the inner shell
  unshare -rm -- /bin/sh -c '
    set -e
    src="$1"; mnt="$2"; shift 2
    mount --bind "$src" "$mnt"
    mount -o remount,ro,bind "$mnt"
    # Fail closed unless the kernel reports the mount read-only.
    opts="$(awk -v m="$mnt" '"'"'$5 == m { o = $6 } END { print o }'"'"' /proc/self/mountinfo)"
    case ",$opts," in
      *,ro,*) ;;
      *) echo "mount $mnt is not read-only (options: $opts)" >&2; exit 97 ;;
    esac
    exec "$@"
  ' sh "$src" "$mnt" strace -f -y -qq -o "$trace" -e trace="$SYSCALLS" "$@"
}

# check_trace <trace-file> <label> <path>...
# Fails on any write-capable open (OPEN_RE + WRITE_FLAGS), any mutating syscall
# (MUTATE_RE) whose path argument or fd-resolved path (strace -y) lies under one of
# <path>..., any copy_file_range whose output fd lies under one, and any ioctl on an
# fd under one whose request is not in IOCTL_READ_ONLY; requires at least one open
# under the first <path> (the trace is complete).
check_trace() {
  local trace="$1" label="$2" first="$3" path hits bad opens ioctls
  shift 2
  [[ -s "$trace" ]] || die "$label: empty strace output ($trace)"
  for path in "$@"; do
    hits="$(grep -F -- "$path" "$trace" || true)"
    [[ -n "$hits" ]] || continue
    bad="$(grep -E -- "$OPEN_RE" <<<"$hits" | grep -E -- "$WRITE_FLAGS" || true)"
    [[ -z "$bad" ]] || die "$label: write-capable open under $path:"$'\n'"$bad"
    bad="$(grep -E -- "$MUTATE_RE" <<<"$hits" || true)"
    [[ -z "$bad" ]] || die "$label: mutating syscall under $path:"$'\n'"$bad"
    # copy_file_range(fd_in, off_in, fd_out, off_out, len, flags): the third argument.
    bad="$(grep -E -- "$COPY_RE" <<<"$hits" | awk -v p="<$path" '{
      s = substr($0, index($0, "copy_file_range(") + 16)
      if (split(s, a, ", ") >= 3 && index(a[3], p) > 0) print
    }' || true)"
    [[ -z "$bad" ]] || die "$label: copy_file_range into $path:"$'\n'"$bad"
    # ioctl(fd, request, ...): with -y the fd prints as N</path>; an ioctl whose fd
    # (first argument) lies under <path> must use a read-only request. A "A or B"
    # request (strace names every alias of one number) passes if any alias is
    # read-only. An ioctl naming <path> that cannot be parsed fails closed.
    bad="$(grep -E -- "$IOCTL_RE" <<<"$hits" | awk -v allow="$IOCTL_READ_ONLY" -v p="<$path" '
      BEGIN { n = split(allow, a, ";"); for (i = 1; i <= n; i++) ok[a[i]] = 1 }
      {
        s = substr($0, index($0, "ioctl(") + 6)
        i = index(s, ">, ")
        if (i == 0) { print; next }
        if (index(substr(s, 1, i), p) == 0) next
        s = substr(s, i + 3)
        if (substr(s, 1, 5) == "_IOC(") {
          req = substr(s, 1, index(s, ")"))
          if (!(req in ok)) print
          next
        }
        req = s
        sub(/ <unfinished.*$/, "", req)
        sub(/[,)].*$/, "", req)
        m = split(req, alt, " or ")
        good = 0
        for (j = 1; j <= m; j++) if (alt[j] in ok) good = 1
        if (!good) print
      }' || true)"
    [[ -z "$bad" ]] || die "$label: non-read-only ioctl on a file under $path:"$'\n'"$bad"
  done
  opens="$(grep -F -- "$first" "$trace" | grep -cE -- "$OPEN_RE" || true)"
  [[ "${opens:-0}" -gt 0 ]] || die "$label: strace saw no open under $first (is the trace complete?)"
  ioctls="$(grep -F -- "$first" "$trace" | grep -cE -- "$IOCTL_RE" || true)"
  log "$label: $opens read-only opens under $first; no write-capable open, no mutating call, no copy_file_range output; ${ioctls:-0} ioctls under $first, all read-only"
}

# tree_meta <dir>: path (relative), mode, size, mtime, inode, link count of every entry.
tree_meta() {
  (cd "$1" && find . -printf '%p %m %s %T@ %i %n\n') | LC_ALL=C sort
}

# listed_content: sha256 of manifest.json and of every file of both listed snapshots
# (v3 <id>, v2 <id2>) and of the standalone v2 copy, relative to W. The live writer
# must leave all of them byte-identical in content.
listed_content() {
  (cd "$W" && find namespaces/prod/manifest.json "namespaces/prod/snapshots/$SNAP_ID" \
    "namespaces/prod/snapshots/$V2_ID" "v2_snap/$SNAP_ID" -type f -exec sha256sum {} +) |
    LC_ALL=C sort -k2
}

# Exactly the entries of W (relative to W) the live writer's commits change, sealing
# being off for it (ro_mount_verify append): each commit appends to
# changelog/active.part, replaces head.json and derived/cache.json by rename (so the
# namespace and derived directory entries change too). Nothing else: LOCK is only
# flock()ed, instance.json is only read when present, schemas are only read, and
# without a seal manifest.json, active.meta.json, the changelog directory and the
# sealed parts stay as they are. Everything outside this list must be byte-identical.
WRITER_FILES_RE='^\./namespaces/prod(/head\.json|/changelog/active\.part|/derived|/derived/cache\.json)? '
# Entries that must survive the filter (it must not be broader than the writer's own
# files): `prepare` writes every one of them.
STABLE_REQUIRED="./LOCK ./instance.json ./namespaces ./namespaces/prod/manifest.json \
./namespaces/prod/changelog ./namespaces/prod/changelog/active.meta.json \
./namespaces/prod/snapshots"
# Entries the writer must have changed (proof that it committed into W).
WRITER_CHANGED="./namespaces/prod/head.json ./namespaces/prod/changelog/active.part"

# --- step 1: prepare ---------------------------------------------------------
log "step 1: prepare (store in $W, bundle in $B)"
"$BIN" prepare --data-dir "$W" --bundle-dir "$B" >"$LOGS/prepare.json" ||
  die "prepare failed"
SNAP_ID="$(tr -d '[:space:]' <"$W/snapshot_id")"
V2_ID="$(tr -d '[:space:]' <"$W/v2_snapshot_id")"
NS_DIR="$W/namespaces/prod"
[[ -n "$SNAP_ID" && -d "$B/$SNAP_ID" ]] || die "prepare did not produce $B/<snapshot id>"
[[ -d "$W/v2_snap/$SNAP_ID" ]] || die "prepare did not produce $W/v2_snap/$SNAP_ID"
[[ -d "$NS_DIR/snapshots/$SNAP_ID" ]] || die "prepare did not produce the store snapshot"
# The manifest-listed v2 snapshot: its own id, the v2 file set (no graph.csr), and
# listed in manifest.json.
[[ -n "$V2_ID" && "$V2_ID" != "$SNAP_ID" ]] || die "prepare did not record a distinct v2 snapshot id"
for f in nodes.arrow edges.arrow meta.json; do
  [[ -f "$NS_DIR/snapshots/$V2_ID/$f" ]] || die "the listed v2 snapshot has no $f"
done
[[ ! -e "$NS_DIR/snapshots/$V2_ID/graph.csr" ]] || die "the listed v2 snapshot holds a graph.csr"
grep -qF -- "\"$V2_ID\"" "$NS_DIR/manifest.json" || die "manifest.json does not list $V2_ID"
log "snapshot $SNAP_ID (v3), $V2_ID (v2, manifest-listed)"
chmod -R a-w "$B"
tree_meta "$B" >"$LOGS/bundle.before"

# --- steps 2-3: mapped case (required) ----------------------------------------
log "steps 2-3: mapped case (ImmutableDir + open_dir_mapped on a read-only bind mount)"
run_ro "$B" "$MNT_B" "$LOGS/mapped.strace" \
  "$BIN" verify-mapped --bundle "$MNT_B/$SNAP_ID" --expected "$W/expected.json" \
  >"$LOGS/verify-mapped.json" || die "verify-mapped failed"
# The bundle is reached through the mount; its host path is checked too.
check_trace "$LOGS/mapped.strace" "mapped case" "$MNT_B" "$B/"
tree_meta "$B" >"$LOGS/bundle.after"
cmp -s "$LOGS/bundle.before" "$LOGS/bundle.after" ||
  die "bundle metadata changed:"$'\n'"$(diff "$LOGS/bundle.before" "$LOGS/bundle.after" || true)"
log "mapped case: PASS (Mapped{verity:false}, answers equal, bundle metadata byte-identical)"

# --- step 4: fallback case with a live writer (required) ----------------------
log "step 4: fallback case (open_in_data_dir of v3 $SNAP_ID and listed v2 $V2_ID on a read-only mount, live writer on the host)"
WRITER_STARTED="$SYNC/writer-started"
READER_OPEN="$SYNC/reader-open"
WRITER_TICK="$SYNC/writer-tick"
tree_meta "$W" >"$LOGS/data.before"
listed_content >"$LOGS/listed.before"
"$BIN" append --data-dir "$W" --count "$APPEND_COUNT" --pause-ms "$APPEND_PAUSE_MS" \
  --started-file "$WRITER_STARTED" --wait-for-file "$READER_OPEN" --tick-file "$WRITER_TICK" \
  >"$LOGS/append.json" 2>"$LOGS/append.err" &
WRITER_PID=$!
READER_STATUS=0
run_ro "$W" "$MNT_W" "$LOGS/fallback.strace" \
  "$BIN" verify-fallback --data-dir "$MNT_W" --snapshot-id "$SNAP_ID" --v2-snapshot-id "$V2_ID" \
  --v2-dir "$MNT_W/v2_snap/$SNAP_ID" --expected "$MNT_W/expected.json" \
  --writer-started-file "$WRITER_STARTED" --reader-open-file "$READER_OPEN" \
  --writer-tick-file "$WRITER_TICK" \
  >"$LOGS/verify-fallback.json" || READER_STATUS=$?
# A failed reader may never signal; cleanup stops the writer (still committing).
[[ $READER_STATUS -eq 0 ]] || die "verify-fallback failed (exit $READER_STATUS)"
WRITER_STATUS=0
wait "$WRITER_PID" || WRITER_STATUS=$?
WRITER_PID=""
[[ $WRITER_STATUS -eq 0 ]] || die "the live writer failed (exit $WRITER_STATUS)"
[[ -f "$WRITER_STARTED" ]] || die "the writer never signalled its first commit ($WRITER_STARTED)"
[[ -f "$READER_OPEN" ]] || die "the reader never signalled its open snapshots ($READER_OPEN)"
[[ -f "$WRITER_TICK" ]] || die "the writer never signalled a committed write ($WRITER_TICK)"
# The reader proved (not timed) a writer commit between its v3 and v2 opens, and a
# head advance across the whole open interval; it exits non-zero otherwise, and these
# fields are the record of it.
for proof in commit_between_opens commit_during_opens; do
  grep -Eq "\"$proof\": true" "$LOGS/verify-fallback.json" ||
    die "fallback case: verify-fallback did not record $proof = true"
done
check_trace "$LOGS/fallback.strace" "fallback case" "$MNT_W" "$W/"
# Both listed snapshots were opened in the traced reader.
for id in "$SNAP_ID" "$V2_ID"; do
  grep -F -- "$MNT_W/namespaces/prod/snapshots/$id/" "$LOGS/fallback.strace" | grep -qE -- "$OPEN_RE" ||
    die "fallback case: strace saw no open under snapshots/$id"
done
tree_meta "$W" >"$LOGS/data.after"
listed_content >"$LOGS/listed.after"
for f in "namespaces/prod/snapshots/$V2_ID/nodes.arrow" "namespaces/prod/snapshots/$V2_ID/edges.arrow" \
  "namespaces/prod/snapshots/$V2_ID/meta.json" "namespaces/prod/snapshots/$SNAP_ID/graph.csr" \
  namespaces/prod/manifest.json; do
  awk -v f="$f" '$2 == f { found = 1 } END { exit !found }' "$LOGS/listed.before" ||
    die "the content comparison does not cover $f"
done
cmp -s "$LOGS/listed.before" "$LOGS/listed.after" ||
  die "manifest.json or a listed snapshot's files changed in content:"$'\n'"$(diff "$LOGS/listed.before" "$LOGS/listed.after" || true)"
grep -vE -- "$WRITER_FILES_RE" "$LOGS/data.before" >"$LOGS/data.before.stable" || true
grep -vE -- "$WRITER_FILES_RE" "$LOGS/data.after" >"$LOGS/data.after.stable" || true
# meta_line <file> <entry>: the tree_meta line of exactly <entry> (first field).
meta_line() { awk -v e="$2" '$1 == e' "$1"; }
for entry in $STABLE_REQUIRED "./namespaces/prod/snapshots/$SNAP_ID" \
  "./namespaces/prod/snapshots/$V2_ID" "./namespaces/prod/snapshots/$V2_ID/meta.json" \
  "./v2_snap/$SNAP_ID"; do
  [[ -n "$(meta_line "$LOGS/data.before.stable" "$entry")" ]] ||
    die "the W metadata comparison does not cover $entry (missing, or the filter is too broad)"
done
cmp -s "$LOGS/data.before.stable" "$LOGS/data.after.stable" ||
  die "W changed outside the live writer's own files:"$'\n'"$(diff "$LOGS/data.before.stable" "$LOGS/data.after.stable" || true)"
for entry in $WRITER_CHANGED; do
  before_line="$(meta_line "$LOGS/data.before" "$entry")"
  after_line="$(meta_line "$LOGS/data.after" "$entry")"
  [[ -n "$before_line" && -n "$after_line" && "$before_line" != "$after_line" ]] ||
    die "$entry did not change: the live writer did not commit into W"
done
log "fallback case: PASS (v3 and listed v2 opened while the writer committed, held while it committed again; appended: $(tr -d '\n ' <"$LOGS/append.json"))"

# --- step 5: verity case (optional) -------------------------------------------
VERITY_RESULT="Verity case: V not exercised (fsverity CLI or filesystem verity feature unavailable on this host)"
if command -v fsverity >/dev/null 2>&1; then
  V="$ROOT/verity"
  MNT_V="$ROOT/mnt-verity"
  mkdir -p "$V/$SNAP_ID" "$MNT_V"
  cp "$B/$SNAP_ID"/* "$V/$SNAP_ID"/
  chmod -R u+w "$V"
  if fsverity enable "$V/$SNAP_ID/nodes.arrow" 2>"$LOGS/fsverity.err"; then
    fsverity enable "$V/$SNAP_ID/edges.arrow"
    fsverity enable "$V/$SNAP_ID/graph.csr"
    chmod -R a-w "$V"
    tree_meta "$V" >"$LOGS/verity.before"
    log "step 5: verity case (safe open_dir, Integrity::Verity, read-only bind mount)"
    run_ro "$V" "$MNT_V" "$LOGS/verity.strace" \
      "$BIN" verify-verity --bundle "$MNT_V/$SNAP_ID" --expected "$W/expected.json" \
      >"$LOGS/verify-verity.json" || die "verify-verity failed"
    # verify-verity deliberately attempts one write open of graph.csr (it must fail);
    # that call is checked by the binary itself, so it is excluded from the trace check.
    grep -vF -- "$MNT_V/$SNAP_ID/graph.csr\", O_WRONLY" "$LOGS/verity.strace" \
      >"$LOGS/verity.strace.filtered" || true
    check_trace "$LOGS/verity.strace.filtered" "verity case" "$MNT_V" "$V/"
    tree_meta "$V" >"$LOGS/verity.after"
    cmp -s "$LOGS/verity.before" "$LOGS/verity.after" ||
      die "verity bundle metadata changed:"$'\n'"$(diff "$LOGS/verity.before" "$LOGS/verity.after" || true)"
    VERITY_RESULT="Verity case: PASS (safe open_dir, Mapped{verity:true}, write open of graph.csr refused)"
  else
    log "fsverity enable failed: $(tr '\n' ' ' <"$LOGS/fsverity.err")"
  fi
fi
log "$VERITY_RESULT"

# --- summary -------------------------------------------------------------------
cat <<EOF
ro-mount-check: PASS
  snapshot:       $SNAP_ID
  mapped case:    PASS (read-only bind mount, ImmutableDir, Mapped{verity:false}, metadata byte-identical)
  fallback case:  PASS (read-only data dir, open_in_data_dir of v3 $SNAP_ID (Heap/verity) AND manifest-listed
                  v2 $V2_ID (ArrowRebuild(V2Snapshot)), with a live-writer commit proven between the two
                  opens (head advanced across them) and another while both were held;
                  v3 == v2 == owned rebuild == standalone v2 rebuild;
                  manifest.json and every file of both listed snapshots and v2_snap byte-identical (sha256);
                  W metadata byte-identical except head.json, changelog/active.part, derived/cache.json
                  and the namespace/derived directory entries the writer's commits change)
  write syscalls: none under the bundle or data dir (strace -f -y, paths and fd-resolved paths):
                  no write-capable open (O_WRONLY|O_RDWR|O_CREAT|O_TRUNC|O_APPEND), no namespace,
                  attribute, xattr or content mutation, no copy_file_range output, and no ioctl but
                  read-only ones (FS_IOC_MEASURE_VERITY, FS_IOC_READ_VERITY_METADATA, FS_IOC_GETFLAGS,
                  FS_IOC_FSGETXATTR; any other, e.g. FS_IOC_ENABLE_VERITY/SETFLAGS/FSSETXATTR, fails)
  traced:         $SYSCALLS
                  (?name: traced wherever this kernel/arch has it; absent here: ${OPTIONAL_ABSENT:-none})
  $VERITY_RESULT
EOF
