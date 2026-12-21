//! Helper of `scripts/ro-mount-check.sh`, the read-only mount verification gate of
//! native read-only snapshots (`STORE_FORMAT 3`).
//!
//! ```text
//! ro_mount_verify prepare         --data-dir <W> --bundle-dir <B>
//! ro_mount_verify append          --data-dir <W> --count <K> [--pause-ms <P>]
//!                                 [--started-file <S> --wait-for-file <F> --tick-file <T>]
//! ro_mount_verify verify-mapped   [--bundle <B/id>] [--expected <W/expected.json>]
//! ro_mount_verify verify-verity   --bundle <V/id> [--expected <W/expected.json>]
//! ro_mount_verify verify-fallback --data-dir <D> [--snapshot-id <id>] [--v2-snapshot-id <id2>]
//!                                 [--v2-dir <W/v2_snap/id>] [--expected <W/expected.json>]
//!                                 [--writer-started-file <S> --reader-open-file <F>
//!                                  --writer-tick-file <T>]
//! ```
//!
//! `prepare` writes a store in `<W>`, takes a full v3 snapshot `<id>`, copies it to
//! `<B>/<id>` (the bundle), and lists the same rows in the v2 shape as a second
//! snapshot of the store, `<id2>` (same graph version, next sequence number): its
//! directory `<W>/namespaces/prod/snapshots/<id2>` has no `graph.csr` and a v2
//! `meta.json`, and `manifest.json` lists it (no `csr` block), so `open_in_data_dir`
//! resolves and binds it through the manifest like any other snapshot of the data
//! directory. It also writes a standalone v2 copy to `<W>/v2_snap/<id>` (for
//! `open_v2_snapshot_dir`), and records the reference answers of the PoC query mix
//! (from an owned Arrow rebuild) in `<W>/expected.json`, the ids in
//! `<W>/snapshot_id` and `<W>/v2_snapshot_id`.
//!
//! The verify commands open read-only, run the PoC mix (point lookup, 1-hop, 2-hop
//! distinct, shortestPath, filtered 2-hop aggregation, property aggregation) and
//! require exact equality with an owned Arrow rebuild of the same snapshot, made from
//! a private copy in the system temp directory (never inside the snapshot directory).
//! Every failure exits non-zero.
//!
//! `verify-mapped` is the only command that uses `ImmutableDir` (its caller, the
//! script, guarantees the bundle is immutable). `verify-verity` uses the safe
//! `ReadOnlySnapshot::open_dir` with `Integrity::Verity` and requires
//! `Mapped{verity:true}`: fs-verity makes the files immutable, so no `unsafe` is needed.
//!
//! Live-writer overlap (`verify-fallback` + `append`), three signal files:
//!
//! 1. the writer commits once, creates `--started-file`, and keeps committing, one
//!    upsert at a time, until the reader's open file appears;
//! 2. the reader waits for the started file, opens the v3 snapshot with
//!    `open_in_data_dir`, then waits until `head.json` shows a commit made after that
//!    open finished (the writer is still in its loop: it cannot leave it before step
//!    3), and only then opens the manifest-listed v2 snapshot; it requires the head
//!    version after the v2 open to be above the one before the v3 open, and only then
//!    creates `--reader-open-file`, holding both open;
//! 3. the writer, seeing it, commits another batch, creates `--writer-tick-file`, and
//!    commits the rest; the reader waits for the tick, requires the head version to
//!    have advanced again, and only then runs any query.
//!
//! So the writer was committing before both opens began, provably committed at least
//! once between the start of the first open and the end of the second (whatever the
//! scheduler does: the reader waits for that commit instead of hoping for it), and
//! committed again while both snapshots were held open. Every wait is bounded
//! (`--started-timeout-ms`, `--tick-timeout-ms`), so a stalled writer fails the gate.

#[allow(dead_code)]
#[path = "support/args.rs"]
mod args;
#[allow(dead_code)]
#[path = "support/fixture.rs"]
mod fixture;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::{Duration, Instant};

use ehgraph::{
    CsrPolicy, ImmutableDir, Integrity, OpenKind, ReadOnlySnapshot, RebuildReason,
    SnapshotSelector, VerifyLevel,
};
use ehgraph_store::Store;
use serde_json::{json, Map, Value};

use args::Args;
use fixture::{Layout, NS};

const USAGE: &str = "\
usage: ro_mount_verify <command> [options]

commands:
  prepare         --data-dir <W> --bundle-dir <B> [--nodes <N>] [--edges <M>]
  append          --data-dir <W> --count <K> [--pause-ms <P>]
                  [--started-file <S> --wait-for-file <F> --tick-file <T>]
                  [--wait-timeout-ms <MS>]
  verify-mapped   [--bundle <BUNDLE>] [--expected <FILE>]
                  (default bundle: $EHGRAPH_TEST_RO_BUNDLE)
  verify-verity   --bundle <BUNDLE> [--expected <FILE>]
  verify-fallback --data-dir <D> [--snapshot-id <ID>] [--v2-snapshot-id <ID2>]
                  [--v2-dir <V2>] [--expected <FILE>]
                  [--writer-started-file <S> --reader-open-file <F> --writer-tick-file <T>]
                  [--started-timeout-ms <MS>] [--tick-timeout-ms <MS>]
                  (default ids: <D>/snapshot_id and <D>/v2_snapshot_id)";

/// Small enough to prepare in seconds, large enough for every query to return rows.
const PREPARE_NODES: usize = 2_000;
const PREPARE_EDGES: usize = 12_000;
const PREPARE_SEED: u64 = 7;
const BUNDLE_ENV: &str = "EHGRAPH_TEST_RO_BUNDLE";
/// How long the writer waits for the reader to open (the reader starts under strace).
const WRITER_WAIT_MS: u64 = 120_000;
/// How long the reader, holding its snapshots open, waits for the writer's tick.
const READER_TICK_WAIT_MS: u64 = 15_000;
/// How long the reader waits for the writer's first commit (the writer starts on the
/// host, in parallel with the reader's namespace and strace setup).
const READER_STARTED_WAIT_MS: u64 = 60_000;

/// Whether `path` exists (any error but `NotFound` fails).
fn file_exists(path: &Path) -> Result<bool, String> {
    match fs::metadata(path) {
        Ok(_) => Ok(true),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(format!("stat {}: {err}", path.display())),
    }
}

/// Polls until `path` exists, or fails after `timeout`.
fn wait_for_file(path: &Path, timeout: Duration, what: &str) -> Result<Duration, String> {
    let start = Instant::now();
    loop {
        if file_exists(path)? {
            return Ok(start.elapsed());
        }
        if start.elapsed() >= timeout {
            return Err(format!(
                "timed out after {} ms waiting for {what} ({})",
                timeout.as_millis(),
                path.display()
            ));
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Creates the signal file `path` (fails if it already exists: a stale signal would
/// prove nothing).
fn signal_file(path: &Path, body: &str) -> Result<(), String> {
    use std::io::Write;
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|e| format!("create signal file {}: {e}", path.display()))?;
    file.write_all(body.as_bytes())
        .and_then(|()| file.sync_all())
        .map_err(|e| format!("write signal file {}: {e}", path.display()))
}

/// All three of the sync-file options `names`, or none.
type SyncFiles = (PathBuf, PathBuf, PathBuf);

fn sync_files(args: &Args, names: [&str; 3]) -> Result<Option<SyncFiles>, String> {
    let [a, b, c] = names;
    match (args.opt_path(a), args.opt_path(b), args.opt_path(c)) {
        (Some(x), Some(y), Some(z)) => Ok(Some((x, y, z))),
        (None, None, None) => Ok(None),
        _ => Err(format!("--{a}, --{b} and --{c} must be given together")),
    }
}

/// The next snapshot id after `id` at the same graph version (`snap-<v>-<n+1>`).
fn next_snapshot_id(id: &str) -> Result<String, String> {
    let (version, seq) = ehgraph_store::csr::snapshot_id_parts(id)
        .ok_or_else(|| format!("{id:?} is not a snapshot id"))?;
    Ok(format!("snap-{version}-{}", seq + 1))
}

/// An id option, or the first line of `<data_dir>/<file>` (written by `prepare`).
fn id_arg(args: &Args, name: &str, data_dir: &Path, file: &str) -> Result<String, String> {
    if let Some(id) = args.get(name) {
        return Ok(id.to_string());
    }
    let path = data_dir.join(file);
    let text = fs::read_to_string(&path)
        .map_err(|e| format!("--{name} not given and {} unreadable: {e}", path.display()))?;
    let id = text.trim();
    if id.is_empty() {
        return Err(format!("{} is empty", path.display()));
    }
    Ok(id.to_string())
}

/// The `graph_version` of the live namespace's `head.json` (read-only; the writer
/// replaces it by rename, so a read sees one whole version).
fn head_graph_version(data_dir: &Path) -> Result<u64, String> {
    let path = data_dir.join("namespaces").join(NS).join("head.json");
    fixture::read_json(&path)?["graph_version"]
        .as_u64()
        .ok_or_else(|| format!("{} has no graph_version", path.display()))
}

/// Polls `head.json` until its `graph_version` is above `floor` (a commit the writer
/// made after `floor` was read; every commit rewrites `head.json` before its upsert
/// returns), or fails after `timeout`. Returns the version seen and the time waited.
fn wait_for_head_above(
    data_dir: &Path,
    floor: u64,
    timeout: Duration,
) -> Result<(u64, Duration), String> {
    let start = Instant::now();
    loop {
        let version = head_graph_version(data_dir)?;
        if version > floor {
            return Ok((version, start.elapsed()));
        }
        if start.elapsed() >= timeout {
            return Err(format!(
                "timed out after {} ms waiting for a live-writer commit between the v3 and \
                 v2 opens (head graph_version stayed at {version}, not above {floor})",
                timeout.as_millis()
            ));
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let rest = argv.get(1..).unwrap_or(&[]);
    let result = match argv.first().map(String::as_str) {
        Some("prepare") => cmd_prepare(rest),
        Some("append") => cmd_append(rest),
        Some("verify-mapped") => cmd_verify_mapped(rest),
        Some("verify-verity") => cmd_verify_verity(rest),
        Some("verify-fallback") => cmd_verify_fallback(rest),
        Some("-h" | "--help" | "help") => {
            println!("{USAGE}");
            Ok(())
        }
        Some(other) => Err(format!("unknown command {other:?}\n\n{USAGE}")),
        None => Err(format!("no command given\n\n{USAGE}")),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("ro_mount_verify: FAIL: {err}");
            ExitCode::FAILURE
        }
    }
}

fn print_json(value: &Value) -> Result<(), String> {
    println!(
        "{}",
        serde_json::to_string_pretty(value).map_err(|e| e.to_string())?
    );
    Ok(())
}

/// The default read-only options: `Integrity::Auto` (V if every file has fs-verity,
/// else H), `VerifyLevel::Full`, `CsrPolicy::Strict`.
fn default_options() -> ehgraph::ReadOnlyOptions {
    fixture::options(Integrity::Auto, VerifyLevel::Full, CsrPolicy::Strict)
}

/// The PoC answers of an owned Arrow rebuild of `snapshot_dir`, built from a private
/// copy in the system temp directory (the snapshot directory is only read).
fn owned_rebuild_answers(snapshot_dir: &Path) -> Result<(Map<String, Value>, Value), String> {
    let scratch = tempfile::Builder::new()
        .prefix("ro-mount-verify-")
        .tempdir()
        .map_err(|e| format!("create a temp dir: {e}"))?;
    let copy = fixture::copy_snapshot(snapshot_dir, scratch.path())?;
    fixture::make_csr_refused(&copy)?;
    let owned = fixture::open_arrow_rebuild(&copy, &default_options())?;
    let layout = layout_of(&owned)?;
    let answers = fixture::answers(&owned, &layout);
    let info = json!({
        "kind": fixture::kind_label(&owned.info().kind),
        "snapshot_id": owned.info().snapshot_id,
        "graph_version": owned.info().graph_version,
    });
    Ok((answers, info))
}

fn layout_of(snap: &ReadOnlySnapshot) -> Result<Layout, String> {
    Layout::new(snap.info().nodes)
}

/// The `answers` of an `expected.json` written by `prepare`, after checking it
/// describes `snapshot_id`.
fn expected_answers(path: &Path, snapshot_id: &str) -> Result<Map<String, Value>, String> {
    let expected = fixture::read_json(path)?;
    if expected["snapshot_id"].as_str() != Some(snapshot_id) {
        return Err(format!(
            "{} describes snapshot {}, not {snapshot_id}",
            path.display(),
            expected["snapshot_id"]
        ));
    }
    expected["answers"]
        .as_object()
        .cloned()
        .ok_or_else(|| format!("{} has no answers object", path.display()))
}

fn require_kind(what: &str, got: &OpenKind, ok: bool, want: &str) -> Result<(), String> {
    if ok {
        Ok(())
    } else {
        Err(format!(
            "{what}: open kind {}, expected {want}",
            fixture::kind_label(got)
        ))
    }
}

// ---------------------------------------------------------------------------
// prepare / append

fn cmd_prepare(raw: &[String]) -> Result<(), String> {
    let args = Args::parse(raw, &[], &["data-dir", "bundle-dir", "nodes", "edges"])?;
    let data_dir = args.path("data-dir")?;
    let bundle_root = args.path("bundle-dir")?;
    let nodes = args.positive("nodes", PREPARE_NODES)?;
    let edges = args.positive("edges", PREPARE_EDGES)?;
    for dir in [&data_dir, &bundle_root] {
        fs::create_dir_all(dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
    }

    let store = Store::open(fixture::store_config(&data_dir))
        .map_err(|e| format!("open store {}: {e}", data_dir.display()))?;
    let generated = fixture::generate_into(&store, nodes, edges, PREPARE_SEED)?;
    let (info, snap_dir) = fixture::snapshot_full(&store)?;
    // Release the data-directory lock: `append` reopens it as the live writer.
    drop(store);

    let bundle = fixture::copy_snapshot(&snap_dir, &bundle_root)?;
    let v2 = fixture::copy_snapshot(&snap_dir, &data_dir.join("v2_snap"))?;
    fixture::make_v2(&v2)?;
    // The same rows as a v2 snapshot listed in the data directory's manifest (the
    // store is closed): `verify-fallback` opens it with `open_in_data_dir`.
    let v2_id = next_snapshot_id(&info.snapshot_id)?;
    let v2_listed = fixture::list_v2_snapshot(&data_dir, &snap_dir, &v2_id)?;

    // Reference answers: an owned Arrow rebuild. The mapped bundle must agree before
    // it is ever mounted read-only.
    let (want, owned) = owned_rebuild_answers(&snap_dir)?;
    // SAFETY: `bundle` is the private copy this command just wrote; nothing writes it
    // while this snapshot is open (the script makes it read-only right after).
    let immutable = unsafe { ImmutableDir::assert(&bundle) };
    let mapped =
        ReadOnlySnapshot::open_dir_mapped(immutable, &fixture::expect(), &default_options())
            .map_err(|e| format!("mapped open of {}: {e}", bundle.display()))?;
    let layout = layout_of(&mapped)?;
    fixture::compare_answers(
        "prepare: mapped bundle vs owned rebuild",
        &fixture::answers(&mapped, &layout),
        &want,
    )?;
    drop(mapped);

    // The listed v2 snapshot resolves through the manifest, rebuilds from its Arrow
    // files and agrees too; the v3 snapshot is still the newest full one.
    let o = default_options();
    let by_id = SnapshotSelector::Id(v2_id.clone());
    let listed = ReadOnlySnapshot::open_in_data_dir(&data_dir, NS, by_id, &o)
        .map_err(|e| format!("open_in_data_dir({}, {v2_id}): {e}", data_dir.display()))?;
    require_v2_rebuild("prepare: listed v2 snapshot", &listed.info().kind)?;
    fixture::compare_answers(
        "prepare: listed v2 snapshot vs owned rebuild",
        &fixture::answers(&listed, &layout),
        &want,
    )?;
    drop(listed);
    let latest =
        ReadOnlySnapshot::open_in_data_dir(&data_dir, NS, SnapshotSelector::LatestFull, &o)
            .map_err(|e| format!("open_in_data_dir({}, latest): {e}", data_dir.display()))?;
    if latest.info().snapshot_id != info.snapshot_id {
        return Err(format!(
            "prepare: the latest full snapshot is {}, expected {}",
            latest.info().snapshot_id,
            info.snapshot_id
        ));
    }
    drop(latest);

    let queries: Map<String, Value> = fixture::all_queries(&layout)
        .into_iter()
        .map(|q| (q.name.to_string(), Value::from(q.cypher)))
        .collect();
    let expected = json!({
        "snapshot_id": info.snapshot_id,
        "v2_snapshot_id": v2_id,
        "namespace": NS,
        "graph_version": info.graph_version,
        "nodes": info.nodes,
        "edges": info.edges,
        "reference": owned,
        "queries": queries,
        "answers": want,
    });
    let expected_path = data_dir.join("expected.json");
    fixture::write_json(&expected_path, &expected)?;
    let id_path = data_dir.join("snapshot_id");
    fs::write(&id_path, format!("{}\n", info.snapshot_id))
        .map_err(|e| format!("write {}: {e}", id_path.display()))?;
    let v2_id_path = data_dir.join("v2_snapshot_id");
    fs::write(&v2_id_path, format!("{v2_id}\n"))
        .map_err(|e| format!("write {}: {e}", v2_id_path.display()))?;

    print_json(&json!({
        "snapshot_id": info.snapshot_id,
        "v2_snapshot_id": v2_id,
        "namespace": NS,
        "graph_version": info.graph_version,
        "nodes": info.nodes,
        "edges": info.edges,
        "edge_inputs": generated.edge_inputs,
        "data_dir": data_dir,
        "store_snapshot_dir": snap_dir,
        "bundle": bundle,
        "v2_listed_dir": v2_listed,
        "v2_dir": v2,
        "expected": expected_path,
    }))
}

fn require_v2_rebuild(what: &str, kind: &OpenKind) -> Result<(), String> {
    let want = OpenKind::ArrowRebuild {
        reason: RebuildReason::V2Snapshot,
    };
    require_kind(what, kind, *kind == want, "ArrowRebuild(V2Snapshot)")
}

fn cmd_append(raw: &[String]) -> Result<(), String> {
    let args = Args::parse(
        raw,
        &[],
        &[
            "data-dir",
            "count",
            "pause-ms",
            "started-file",
            "wait-for-file",
            "tick-file",
            "wait-timeout-ms",
        ],
    )?;
    let data_dir = args.path("data-dir")?;
    let count = args.positive("count", 200)?;
    let pause = Duration::from_millis(args.number("pause-ms", 5)?);
    let sync = sync_files(&args, ["started-file", "wait-for-file", "tick-file"])?;
    let wait = Duration::from_millis(args.number("wait-timeout-ms", WRITER_WAIT_MS)?);
    // The store (and its writer lock) is open before the reader starts: a live writer.
    // Sealing is off for this writer, so every commit touches only the active change-log
    // part (`changelog/active.part`), `head.json` and the derived marker
    // (`derived/cache.json`), and their directories' entries: scripts/ro-mount-check.sh
    // compares every other file of the data directory byte for byte, `manifest.json`,
    // `instance.json`, `LOCK` and the sealed parts included.
    let mut cfg = fixture::store_config(&data_dir);
    cfg.seal_max_records = u64::MAX;
    cfg.seal_max_bytes = u64::MAX;
    cfg.seal_max_age = Duration::from_secs(365 * 24 * 60 * 60);
    let store = Store::open(cfg).map_err(|e| format!("open store {}: {e}", data_dir.display()))?;
    let Some((started, reader_open, tick)) = sync else {
        let version = fixture::append_into(&store, 0, count, pause)?;
        return print_json(&json!({"appended": count, "graph_version": version}));
    };

    // Phase A: commit once, tell the reader the writer is live, and keep committing,
    // one upsert at a time, until the reader holds both snapshots open: every open of
    // the reader runs while this loop commits.
    let loop_start = Instant::now();
    let started_version = fixture::append_into(&store, 0, 1, pause)?;
    signal_file(&started, &format!("graph_version {started_version}\n"))?;
    let mut next = 1;
    let mut version = started_version;
    while !file_exists(&reader_open)? {
        if loop_start.elapsed() >= wait {
            return Err(format!(
                "timed out after {} ms waiting for the reader's open signal ({})",
                wait.as_millis(),
                reader_open.display()
            ));
        }
        version = fixture::append_into(&store, next, 1, pause)?;
        next += 1;
    }
    let committing_until_open = loop_start.elapsed();
    let before_open_signal = next;
    let version_at_open_signal = version;

    // Phase B: commit a batch while the reader holds both snapshots open, then tell
    // the reader. Phase C: the rest.
    let first = count.div_ceil(2);
    let tick_version = fixture::append_into(&store, next, first, pause)?;
    next += first;
    signal_file(&tick, &format!("graph_version {tick_version}\n"))?;
    let version = if count > first {
        fixture::append_into(&store, next, count - first, pause)?
    } else {
        tick_version
    };
    next += count - first;
    print_json(&json!({
        "appended": next,
        "appended_before_reader_open_signal": before_open_signal,
        "appended_after_reader_open_signal": count,
        "appended_before_tick_after_open_signal": first,
        "graph_version_at_started": started_version,
        "graph_version_at_reader_open_signal": version_at_open_signal,
        "graph_version_at_tick": tick_version,
        "graph_version": version,
        "committing_until_reader_open_ms": committing_until_open.as_millis() as u64,
        "started_file": started,
        "reader_open_file": reader_open,
        "tick_file": tick,
    }))
}

// ---------------------------------------------------------------------------
// verify-mapped

fn cmd_verify_mapped(raw: &[String]) -> Result<(), String> {
    let args = Args::parse(raw, &[], &["bundle", "expected"])?;
    let bundle = match args.opt_path("bundle") {
        Some(path) => path,
        None => std::env::var_os(BUNDLE_ENV)
            .map(PathBuf::from)
            .ok_or_else(|| format!("--bundle or ${BUNDLE_ENV} is required"))?,
    };
    let o = default_options();

    // SAFETY: scripts/ro-mount-check.sh hands this process a bundle that no process
    // writes while it runs: `prepare` wrote it, the script then ran `chmod -R a-w` on
    // it, and this process sees it only through a read-only bind mount
    // (`mount -o remount,ro,bind`) in a private mount namespace; the script itself
    // does not touch it until this process exits. (The read-only mount and the mode
    // bits are not what makes this sound: they only make an accidental write by this
    // process fail. Soundness is the script's promise that nothing else writes it.)
    let immutable = unsafe { ImmutableDir::assert(&bundle) };
    let snap = ReadOnlySnapshot::open_dir_mapped(immutable, &fixture::expect(), &o)
        .map_err(|e| format!("open_dir_mapped of {}: {e}", bundle.display()))?;
    let want_kind = OpenKind::Mapped { verity: false };
    require_kind(
        "verify-mapped",
        &snap.info().kind,
        snap.info().kind == want_kind,
        &fixture::kind_label(&want_kind),
    )?;
    let layout = layout_of(&snap)?;
    let got = fixture::answers(&snap, &layout);

    // `VerifyLevel::Rebuild`: `graph.csr` equals an owned rebuild of the Arrow files,
    // byte for byte (same contract, same read-only bundle).
    let mut rebuild_check = o.clone();
    rebuild_check.verify = VerifyLevel::Rebuild;
    // SAFETY: as above; the same bundle, still not written by anyone.
    let immutable = unsafe { ImmutableDir::assert(&bundle) };
    ReadOnlySnapshot::open_dir_mapped(immutable, &fixture::expect(), &rebuild_check)
        .map_err(|e| format!("VerifyLevel::Rebuild open of {}: {e}", bundle.display()))?;

    let (want, owned) = owned_rebuild_answers(&bundle)?;
    fixture::compare_answers("verify-mapped: mapped vs owned rebuild", &got, &want)?;
    let snapshot_id = snap.info().snapshot_id.clone();
    if let Some(path) = args.opt_path("expected") {
        let expected = expected_answers(&path, &snapshot_id)?;
        fixture::compare_answers("verify-mapped: mapped vs expected.json", &got, &expected)?;
    }

    print_json(&json!({
        "result": "PASS",
        "check": "verify-mapped",
        "bundle": bundle,
        "snapshot_id": snapshot_id,
        "open_kind": fixture::kind_label(&snap.info().kind),
        "mapped_bytes": snap.info().mapped_bytes,
        "resident_bytes": snap.info().resident_bytes,
        "csr_equals_arrow_rebuild": true,
        "owned_rebuild": owned,
        "queries_compared": got.len(),
        "expected_json_compared": args.get("expected").is_some(),
    }))
}

// ---------------------------------------------------------------------------
// verify-verity

fn cmd_verify_verity(raw: &[String]) -> Result<(), String> {
    let args = Args::parse(raw, &[], &["bundle", "expected"])?;
    let bundle = args.path("bundle")?;
    // Safe bundle-mode open (no `ImmutableDir`): `Integrity::Verity` requires
    // fs-verity on every file, and fs-verity files are immutable, which is what lets
    // the library map them without the caller's promise.
    let o = fixture::options(Integrity::Verity, VerifyLevel::Full, CsrPolicy::Strict);
    let snap = ReadOnlySnapshot::open_dir(&bundle, &fixture::expect(), &o)
        .map_err(|e| format!("open_dir (Integrity::Verity) of {}: {e}", bundle.display()))?;
    let want_kind = OpenKind::Mapped { verity: true };
    require_kind(
        "verify-verity",
        &snap.info().kind,
        snap.info().kind == want_kind,
        &fixture::kind_label(&want_kind),
    )?;
    let layout = layout_of(&snap)?;
    let got = fixture::answers(&snap, &layout);
    let (want, owned) = owned_rebuild_answers(&bundle)?;
    fixture::compare_answers("verify-verity: verity vs owned rebuild", &got, &want)?;
    let snapshot_id = snap.info().snapshot_id.clone();
    if let Some(path) = args.opt_path("expected") {
        let expected = expected_answers(&path, &snapshot_id)?;
        fixture::compare_answers("verify-verity: verity vs expected.json", &got, &expected)?;
    }

    // Read-only enforcement: opening a verity file for writing must fail (fs-verity
    // refuses write opens; the read-only mount and mode bits refuse them too).
    let csr_path = bundle.join("graph.csr");
    let write_refused = match fs::OpenOptions::new().write(true).open(&csr_path) {
        Ok(_) => {
            return Err(format!(
                "verify-verity: {} opened for writing; a verity bundle must refuse it",
                csr_path.display()
            ));
        }
        Err(err) => format!("{err} ({:?})", err.kind()),
    };

    print_json(&json!({
        "result": "PASS",
        "check": "verify-verity",
        "api": "ReadOnlySnapshot::open_dir (safe, Integrity::Verity, VerifyLevel::Full)",
        "bundle": bundle,
        "snapshot_id": snapshot_id,
        "open_kind": fixture::kind_label(&snap.info().kind),
        "mapped_bytes": snap.info().mapped_bytes,
        "resident_bytes": snap.info().resident_bytes,
        "owned_rebuild": owned,
        "queries_compared": got.len(),
        "expected_json_compared": args.get("expected").is_some(),
        "csr_write_open_refused": write_refused,
    }))
}

// ---------------------------------------------------------------------------
// verify-fallback

fn cmd_verify_fallback(raw: &[String]) -> Result<(), String> {
    let args = Args::parse(
        raw,
        &[],
        &[
            "data-dir",
            "snapshot-id",
            "v2-snapshot-id",
            "v2-dir",
            "expected",
            "writer-started-file",
            "reader-open-file",
            "writer-tick-file",
            "started-timeout-ms",
            "tick-timeout-ms",
        ],
    )?;
    let data_dir = args.path("data-dir")?;
    let snapshot_id = id_arg(&args, "snapshot-id", &data_dir, "snapshot_id")?;
    let v2_id = id_arg(&args, "v2-snapshot-id", &data_dir, "v2_snapshot_id")?;
    if v2_id == snapshot_id {
        return Err(format!(
            "the v2 snapshot id equals the v3 one ({snapshot_id})"
        ));
    }
    let v2_dir = args.opt_path("v2-dir");
    let sync = sync_files(
        &args,
        [
            "writer-started-file",
            "reader-open-file",
            "writer-tick-file",
        ],
    )?;
    let started_wait =
        Duration::from_millis(args.number("started-timeout-ms", READER_STARTED_WAIT_MS)?);
    let tick_wait = Duration::from_millis(args.number("tick-timeout-ms", READER_TICK_WAIT_MS)?);
    let o = default_options();

    // The writer is live and committing: its loop runs until this reader signals that
    // both snapshots are open.
    let waited_for_start = match &sync {
        Some((started, _, _)) => Some(wait_for_file(started, started_wait, "the writer's start")?),
        None => None,
    };
    let head_before_opens = head_graph_version(&data_dir)?;

    // Safe data-dir mode, no `ImmutableDir`: lock-free, zero-write, next to the live
    // writer. Without fs-verity the files are read once into the heap. Both snapshots
    // are resolved and bound through `manifest.json`.
    let open = |id: &str| {
        ReadOnlySnapshot::open_in_data_dir(&data_dir, NS, SnapshotSelector::Id(id.into()), &o)
            .map_err(|e| format!("open_in_data_dir({}, {id}): {e}", data_dir.display()))
    };
    let snap = open(&snapshot_id)?;
    let kind = &snap.info().kind;
    require_kind(
        "verify-fallback (data dir, v3)",
        kind,
        matches!(kind, OpenKind::Heap | OpenKind::Mapped { verity: true }),
        "Heap or Mapped{verity:true}",
    )?;
    let head_after_v3_open = head_graph_version(&data_dir)?;
    // Deterministic overlap, not a timing hope: with a live writer, the v2 open does
    // not start until the writer has committed at least once AFTER the v3 open
    // finished (head.json advanced past what it was then). The writer cannot stop in
    // between: it keeps committing until this reader creates its open file, which
    // happens only after both opens. So a commit provably falls inside the interval
    // from the start of the first open to the end of the second, however the
    // scheduler runs the two processes. Bounded by --tick-timeout-ms (the writer
    // commits every --pause-ms), so a stuck writer fails the gate instead of hanging.
    let between_opens = match &sync {
        Some(_) => Some(wait_for_head_above(
            &data_dir,
            head_after_v3_open,
            tick_wait,
        )?),
        None => None,
    };
    // The manifest-listed v2 snapshot: no `graph.csr`, owned Arrow rebuild.
    let v2 = open(&v2_id)?;
    require_v2_rebuild("verify-fallback (data dir, v2)", &v2.info().kind)?;
    if v2.info().snapshot_id != v2_id {
        return Err(format!(
            "verify-fallback: the listed v2 open reports snapshot {}, expected {v2_id}",
            v2.info().snapshot_id
        ));
    }
    let head_after_opens = head_graph_version(&data_dir)?;
    if sync.is_some() && head_after_opens <= head_before_opens {
        return Err(format!(
            "verify-fallback: the live writer committed nothing while the snapshots were \
             being opened (head graph_version {head_before_opens} before the v3 open, \
             {head_after_opens} after the v2 open)"
        ));
    }

    // Live-writer overlap: signal the writer while both snapshots are held open, and
    // do not go on until it has committed another write.
    let overlap = match &sync {
        Some((started, reader_open, tick)) => {
            signal_file(reader_open, &format!("open {snapshot_id} {v2_id}\n"))?;
            let waited = wait_for_file(tick, tick_wait, "the writer's tick")?;
            // The writer's tick commit came after the open signal: head must have
            // advanced again while both snapshots were held.
            let head_after_tick = head_graph_version(&data_dir)?;
            if head_after_tick <= head_after_opens {
                return Err(format!(
                    "verify-fallback: no commit while both snapshots were held open (head \
                     graph_version {head_after_opens} after the opens, {head_after_tick} \
                     after the writer's tick)"
                ));
            }
            let (between_version, between_waited) = between_opens
                .ok_or("internal: no between-opens commit recorded with a live writer")?;
            json!({
                "writer_started_file": started,
                "reader_open_file": reader_open,
                "writer_tick_file": tick,
                "waited_for_writer_start_ms": waited_for_start.map(|d| d.as_millis() as u64),
                "waited_for_commit_between_opens_ms": between_waited.as_millis() as u64,
                "waited_for_tick_ms": waited.as_millis() as u64,
                "head_graph_version_before_opens": head_before_opens,
                "head_graph_version_after_v3_open": head_after_v3_open,
                "head_graph_version_seen_before_v2_open": between_version,
                "head_graph_version_after_opens": head_after_opens,
                "head_graph_version_after_tick": head_after_tick,
                "writer_committing_before_opens": true,
                "commit_between_opens": true,
                "commit_during_opens": head_after_opens > head_before_opens,
                "writer_committed_while_open": ["v3", "v2"],
            })
        }
        None => Value::Null,
    };
    // The live writer only appends to the change log: the newest full snapshot is
    // still the prepared v3 one.
    let latest =
        ReadOnlySnapshot::open_in_data_dir(&data_dir, NS, SnapshotSelector::LatestFull, &o)
            .map_err(|e| format!("open_in_data_dir({}, latest): {e}", data_dir.display()))?;
    if latest.info().snapshot_id != snapshot_id {
        return Err(format!(
            "the latest full snapshot is {}, expected {snapshot_id}",
            latest.info().snapshot_id
        ));
    }
    drop(latest);
    let layout = layout_of(&snap)?;
    let got = fixture::answers(&snap, &layout);
    let v2_got = fixture::answers(&v2, &layout);

    // Extra: the standalone v2 copy through `open_v2_snapshot_dir`.
    let standalone = match &v2_dir {
        Some(dir) => {
            let snap = fixture::open_v2(dir, &o)?;
            require_v2_rebuild("verify-fallback (standalone v2)", &snap.info().kind)?;
            Some((fixture::answers(&snap, &layout), snap.info().kind.clone()))
        }
        None => None,
    };

    let (want, owned) = owned_rebuild_answers(&fixture::snapshot_dir_in(&data_dir, &snapshot_id))?;
    // v3 and v2 below are the two `open_in_data_dir` opens.
    fixture::compare_answers("verify-fallback: v3 vs owned rebuild", &got, &want)?;
    fixture::compare_answers("verify-fallback: v2 vs owned rebuild", &v2_got, &want)?;
    fixture::compare_answers("verify-fallback: v2 vs v3", &v2_got, &got)?;
    if let Some((answers, _)) = &standalone {
        fixture::compare_answers(
            "verify-fallback: standalone v2 vs owned rebuild",
            answers,
            &want,
        )?;
    }
    if let Some(path) = args.opt_path("expected") {
        let expected = expected_answers(&path, &snapshot_id)?;
        fixture::compare_answers("verify-fallback: v3 vs expected.json", &got, &expected)?;
        fixture::compare_answers("verify-fallback: v2 vs expected.json", &v2_got, &expected)?;
    }

    print_json(&json!({
        "result": "PASS",
        "check": "verify-fallback",
        "api": "ReadOnlySnapshot::open_in_data_dir (safe, SnapshotSelector::Id) for v3 and v2",
        "data_dir": data_dir,
        "snapshot_id": snapshot_id,
        "open_kind": fixture::kind_label(&snap.info().kind),
        "v2_snapshot_id": v2_id,
        "v2_open_kind": fixture::kind_label(&v2.info().kind),
        "standalone_v2_dir": v2_dir,
        "standalone_v2_open_kind": standalone.as_ref().map(|(_, k)| fixture::kind_label(k)),
        "live_writer_overlap": overlap,
        "owned_rebuild": owned,
        "queries_compared": got.len(),
        "answers_equal": "data dir v3 == data dir v2 == owned rebuild",
        "expected_json_compared": args.get("expected").is_some(),
    }))
}
