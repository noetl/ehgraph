//! Phase 3 benchmark of native read-only snapshots (`STORE_FORMAT 3`): open latency and
//! its per-phase breakdown, first-query (1-hop) and section 8 query-mix latency, RSS,
//! the legacy owned-memory factor, snapshot creation cost, and hot reload, for every
//! open path below, each against today's Arrow loader (A). Not run in CI.
//!
//! # Modes
//!
//! | mode | directory | what one open is |
//! |---|---|---|
//! | `h-heap` | `--snapshot-dir` | `ReadOnlySnapshot::open_dir`, `Integrity::Hash`, `VerifyLevel::Full`, `CsrPolicy::Strict` (heap image of the v3 files) |
//! | `h-map` | `--snapshot-dir` | `ImmutableDir::assert` + `ReadOnlySnapshot::open_dir_mapped`, `Integrity::Hash`, `VerifyLevel::Full` (opt-in, see below) |
//! | `arrow-rebuild` | `--snapshot-dir` | **(A), today's direct Arrow snapshot loader**, exactly what `Store::load_snapshot` + `SessionGraph::from_materialized` do today: `fs::read` + `ehgraph_store::ipc_to_nodes` of `nodes.arrow`, the same for `edges.arrow`, `MaterializedGraph::from_elements`, `SessionGraph::from_materialized`. No digest verification, no `meta.json` decoding, no `graph.csr`, no `ReadOnlyBudget`: the acceptance denominator |
//! | `v3-arrow-fallback` | `--fallback-dir` | `ReadOnlySnapshot::open_dir` with `CsrPolicy::FallbackToArrow` on a copy whose `graph.csr` is refused: the v3 read-only open's own Arrow fallback (`meta.json` binding, Arrow digest verification, fixed-schema decoding, budget accounting, owned rebuild). Not a baseline |
//! | `v2-rebuild` | `--v2-dir` | `ReadOnlySnapshot::open_v2_snapshot_dir` on the v2-shaped copy (legacy owned rebuild) |
//! | `h-verity-structural` | `--snapshot-dir` | `ReadOnlySnapshot::open_dir`, `Integrity::Verity`, `VerifyLevel::Full` (every structural invariant checked; fs-verity files only) |
//! | `h-verity-trusted` | `--snapshot-dir` | `ReadOnlySnapshot::open_dir`, `Integrity::Verity`, `VerifyLevel::Structural` with trusted digests supplied (`ExpectedSnapshot::digests`; fs-verity files only) |
//!
//! `run` reports every mode's open and claim p50 over the `arrow-rebuild` (A) p50 of the
//! same cache state (`acceptance`); `v3-arrow-fallback` is never the denominator.
//!
//! Every measurement runs in a fresh process (`sample`, `reload-once`), so allocator
//! state, page faults and RSS of one sample never leak into the next; `run` and
//! `reload` spawn them and aggregate p50/p95/max.
//!
//! Per sample, in this order: the open (`open_ms`, split into the open's phases by
//! `ehgraph_store::open_timing`: `open_phases_ms`); the 1-hop query as the very first
//! statement (`first_query_ms`; `claim_ms` = open + first query); the section 8 query
//! mix, exactly 1-hop, 2-hop distinct, shortestPath and filtered 2-hop aggregation
//! (`query_mix_ms`, then the `after_mix` RSS reading); and last the property
//! aggregation (`prop_agg_ms`). The point lookup is only used to check answers.
//!
//! ```text
//! # 1. Fixture (Size M default: 100 009 nodes, exactly 999 954 edges; Size S for smoke):
//! cargo run --release -p ehgraph --example csr_open_bench -- \
//!     generate --out-dir /tmp/csr-bench --nodes 10000 --edges 100000
//! # 2. Samples (prints a Markdown table and a JSON summary):
//! cargo run --release -p ehgraph --example csr_open_bench -- \
//!     run --snapshot-dir /tmp/csr-bench/v3/<a> --fallback-dir /tmp/csr-bench/v3-csr-refused/<a> \
//!         --v2-dir /tmp/csr-bench/v2/<a> --samples 20 --cold --warm
//! # 3. Hot reload between two distinct snapshots, one subprocess per iteration:
//! cargo run --release -p ehgraph --example csr_open_bench -- \
//!     reload --mode h-heap --dir-a /tmp/csr-bench/v3/<a> --dir-b /tmp/csr-bench/v3-b/<b> --iters 20
//! ```
//!
//! `generate` prints the exact `run` and `reload` command lines for its fixture.
//!
//! Layout written by `generate --out-dir <D>`. `<D>` (and `--legacy-v2-dir <D2>`, if
//! given) must not exist or be an empty directory (not a symlink), and the two must not
//! overlap: `generate` never deletes, overwrites or follows a symlink into anything it
//! did not create itself in this run. Every subdirectory below is created fresh
//! (`mkdir`, failing on any existing entry) and every copied file exclusively
//! (`O_CREAT | O_EXCL`).
//!
//! - `<D>/store`: the writable store the snapshots were taken in (data-dir mode);
//! - `<D>/v3/<a>`: a private copy of v3 snapshot A (h-heap, h-map, arrow-rebuild,
//!   h-verity-*);
//! - `<D>/v3-csr-refused/<a>`: snapshot A with `graph.csr` refused, so
//!   `CsrPolicy::FallbackToArrow` rebuilds it from its Arrow files (v3-arrow-fallback);
//! - `<D2 or D/v2>/<a>`: the same rows in the v2 shape (v2-rebuild);
//! - `<D>/v3-b/<b>`: a private copy of v3 snapshot B, taken after a small delta
//!   (10 nodes / 20 edges) on top of A: the target of the hot reload;
//! - `<D>/arrow-baseline/sample-<i>`: per creation sample, the "without CSR + digests"
//!   creation baseline of the snapshot-overhead measurement, laid out like a namespace
//!   directory: a v2-style `snapshots/<id>` (`nodes.arrow`, `edges.arrow`,
//!   `meta.json`), `manifest.json` and `head.json`, published exactly as
//!   `Store::create_snapshot` publishes its files. Each sample gets its own fresh
//!   directory (nothing is removed between samples).
//!
//! Snapshot creation is timed `--create-samples` times (default 5) for both the full v3
//! snapshot and the Arrow-only baseline, interleaved, and reported as p50/p95/max with
//! the p50 ratio. Snapshot A is the last v3 sample; the store keeps every sample's
//! directory (retention is raised to cover them), so no timed `create_snapshot` ever
//! deletes a retired one. `--create-samples 1` gives a single quick sample.
//!
//! Cache preparation (per sample, before the open timer starts; the expected identity,
//! for `h-verity-trusted` the authenticated digests read from `meta.json` and for
//! `arrow-rebuild` the snapshot id and graph version today's loader takes from the
//! store's in-memory manifest, is loaded before it, so the timed open calls only the
//! open path itself and a cold open does not find `meta.json` warmed by that read):
//!
//! - `--cold`: `fdatasync` (errors are fatal), then `posix_fadvise(POSIX_FADV_DONTNEED)`
//!   on each snapshot file (Linux, no root). `POSIX_FADV_DONTNEED` is advisory: the
//!   kernel may keep pages that are mapped or busy. Reported as
//!   `fadvise_dontneed_applied`; elsewhere it is reported as not applied.
//! - `--warm`: a full sequential read of every snapshot file (`nodes.arrow`,
//!   `edges.arrow`, `graph.csr` if present, `meta.json`).
//!
//! # `h-map` is opt-in (`--allow-unsafe-immutable-dir`)
//!
//! `h-map` opens with `ImmutableDir::assert` + `ReadOnlySnapshot::open_dir_mapped`.
//! SAFETY precondition, which the caller (not this tool) guarantees: the snapshot
//! directory is read-only and immutable for the lifetime of the process: no
//! concurrent writer, truncation, hole punch, rename-over or replacement of any of its
//! files. A violation is undefined behaviour (a mapped page can change or vanish under
//! a live reference), not an error. This tool cannot check that, so `h-map` is never
//! in the default mode set and `sample`, `run`, `reload` and `reload-once` refuse it
//! unless `--allow-unsafe-immutable-dir` is given. The directories `generate` writes
//! are private copies nothing else writes, so its printed `*_h_map` commands carry
//! the flag.

#[allow(dead_code)]
#[path = "support/args.rs"]
mod args;
#[allow(dead_code)]
#[path = "support/fixture.rs"]
mod fixture;

use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::path::Path;
use std::process::{Command, ExitCode};
use std::sync::{Arc, RwLock};
use std::time::Instant;

use ehgraph::{
    Caller, CsrPolicy, ExpectedSnapshot, ImmutableDir, Integrity, OpenKind, ReadOnlyBudget,
    ReadOnlyOptions, ReadOnlySnapshot, RebuildReason, VerifyLevel,
};
use ehgraph_core::{Edge, Node, Scope};
use ehgraph_memory::SessionGraph;
use ehgraph_store::open_timing::{self, OpenPhase, OpenPhaseTimings};
use ehgraph_store::{MaterializedGraph, SnapshotMeta, Store};
use serde_json::{json, Map, Value};

use args::Args;
use fixture::{Layout, Queryable};

const USAGE: &str = "\
usage: csr_open_bench <command> [options]

commands:
  generate    --out-dir <DIR> [--nodes <N>] [--edges <M>] [--seed <S>] [--legacy-v2-dir <DIR2>]
              [--create-samples <N>]
              (--out-dir and --legacy-v2-dir must not exist or be empty directories, and
               must not overlap; nothing is ever deleted or overwritten)
  validate    --snapshot-dir <DIR> [--fallback-dir <DIR>] [--v2-dir <DIR>]
              [--allow-unsafe-immutable-dir]
  sample      --mode <MODE> --snapshot-dir <DIR> [--cold | --warm] [--out-json]
              [--allow-unsafe-immutable-dir]
  run         --snapshot-dir <DIR> [--fallback-dir <DIR>] [--v2-dir <DIR>] [--samples <N>]
              [--modes <MODE,...>] [--cold] [--warm] [--allow-unsafe-immutable-dir]
              (fails if every requested mode is skipped for a missing directory)
  reload      --mode <MODE> --dir-a <DIR_A> --dir-b <DIR_B> [--iters <N>] [--cold | --warm]
              [--allow-unsafe-immutable-dir]
  reload-once (internal: one isolated reload iteration; same options as reload, no --iters)

modes (directory each runs on):
  h-heap               --snapshot-dir  open_dir, Integrity::Hash, VerifyLevel::Full (heap image)
  h-map                --snapshot-dir  ImmutableDir + open_dir_mapped, Integrity::Hash,
                                       VerifyLevel::Full (needs --allow-unsafe-immutable-dir)
  arrow-rebuild        --snapshot-dir  (A) today's direct Arrow loader: fs::read + ipc_to_nodes /
                                       ipc_to_edges + MaterializedGraph::from_elements +
                                       SessionGraph::from_materialized; the acceptance baseline
  v3-arrow-fallback    --fallback-dir  open_dir + CsrPolicy::FallbackToArrow on a refused
                                       graph.csr (v3 digests, fixed schema, budget); not a baseline
  v2-rebuild           --v2-dir        open_v2_snapshot_dir (legacy owned rebuild)
  h-verity-structural  --snapshot-dir  open_dir, Integrity::Verity, VerifyLevel::Full
  h-verity-trusted     --snapshot-dir  open_dir, Integrity::Verity, VerifyLevel::Structural with
                                       trusted digests (both verity modes: fs-verity files only)
default --modes: h-heap,arrow-rebuild,v3-arrow-fallback,v2-rebuild; default --samples 20,
--iters 20, --create-samples 5 (snapshot creation p50/p95/max; 1 for a single quick sample)

--allow-unsafe-immutable-dir
  Required for mode h-map (ImmutableDir::assert + ReadOnlySnapshot::open_dir_mapped).
  SAFETY precondition you guarantee by passing it: the snapshot directory is read-only
  and immutable for the whole life of the process (no concurrent writer, truncation,
  hole punch, rename-over or replacement of its files). A violation is undefined
  behaviour, not an error; this tool cannot check it.";

/// Size M (the PoC's target graph).
const DEFAULT_NODES: usize = 100_009;
const DEFAULT_EDGES: usize = 999_954;
const DEFAULT_SEED: u64 = 0x5EED_CAFE;
const DEFAULT_SAMPLES: usize = 20;
const DEFAULT_ITERS: usize = 20;
/// Snapshot creation samples per kind (v3 Full, Arrow-only baseline).
const DEFAULT_CREATE_SAMPLES: usize = 5;
/// Safe modes only: `h-map` needs `--allow-unsafe-immutable-dir`.
const DEFAULT_MODES: &str = "h-heap,arrow-rebuild,v3-arrow-fallback,v2-rebuild";
/// The delta between reload snapshots A and B.
const DELTA_NODES: usize = 10;
const DELTA_EDGES: usize = 20;
const UNSAFE_FLAG: &str = "allow-unsafe-immutable-dir";
const SNAPSHOT_FILES: [&str; 4] = ["nodes.arrow", "edges.arrow", "graph.csr", "meta.json"];
const RSS_FIELDS: [&str; 4] = ["vm_rss_kib", "rss_anon_kib", "rss_file_kib", "vm_hwm_kib"];
const SAMPLE_PHASES: [&str; 5] = [
    "idle",
    "after_open",
    "after_first_query",
    "after_mix",
    "after_prop_agg",
];
const SAMPLE_DERIVED: [&str; 4] = [
    "open_rss_delta_kib",
    "open_rss_anon_delta_kib",
    "open_rss_file_delta_kib",
    "prop_agg_anon_delta_kib",
];
/// Owned memory after the open over the snapshot's Arrow bytes (`nodes.arrow` +
/// `edges.arrow`), per sample.
const SAMPLE_FACTORS: [&str; 2] = ["rss_anon_over_arrow", "budget_owned_over_arrow"];
const RELOAD_PHASES: [&str; 3] = ["before_open_b", "coexisting", "after_drain"];
/// The phase split of today's direct Arrow loader (`arrow-rebuild`, [`open_direct_arrow`]).
const DIRECT_PHASES: [&str; 5] = ["read", "decode", "materialize", "session_graph", "total"];

fn main() -> ExitCode {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let rest = argv.get(1..).unwrap_or(&[]);
    let result = match argv.first().map(String::as_str) {
        Some("generate") => cmd_generate(rest),
        Some("validate") => cmd_validate(rest),
        Some("sample") => cmd_sample(rest),
        Some("reload") => cmd_reload(rest),
        Some("reload-once") => cmd_reload_once(rest),
        Some("run") => cmd_run(rest),
        Some("-h" | "--help" | "help") => {
            println!("{USAGE}");
            Ok(())
        }
        Some(other) => Err(format!("unknown command {other:?}")),
        None => Err("no command given".to_string()),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("csr_open_bench: {err}\n\n{USAGE}");
            ExitCode::FAILURE
        }
    }
}

// ---------------------------------------------------------------------------
// Open modes

/// Proof that `ImmutableDir::assert` may be called on the directories of this run:
/// either the operator passed `--allow-unsafe-immutable-dir` (and so took on the
/// SAFETY precondition in the module docs), or the directory is a private copy this
/// process just wrote (`generate`).
#[derive(Debug, Clone, Copy)]
struct ImmutableOptIn {
    _private: (),
}

/// `Some` when `--allow-unsafe-immutable-dir` was given; an error when `modes` has
/// `h-map` without it.
fn immutable_opt_in(args: &Args, modes: &[Mode]) -> Result<Option<ImmutableOptIn>, String> {
    if args.has(UNSAFE_FLAG) {
        Ok(Some(ImmutableOptIn { _private: () }))
    } else if modes.contains(&Mode::HMap) {
        Err(format!(
            "mode h-map maps the snapshot files with ImmutableDir::assert, which is only \
             sound if the snapshot directory is read-only and immutable (no concurrent \
             writer, truncation or replacement of its files) for the whole life of this \
             process; this tool cannot check that. Pass --{UNSAFE_FLAG} to state that \
             precondition holds, or use the safe modes ({DEFAULT_MODES})"
        ))
    } else {
        Ok(None)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// `ImmutableDir` + `open_dir_mapped`, `Integrity::Hash`, `VerifyLevel::Full`.
    /// Opt-in only (`--allow-unsafe-immutable-dir`).
    HMap,
    /// `open_dir` (heap image), `Integrity::Hash`, `VerifyLevel::Full`.
    HHeap,
    /// (A), today's direct Arrow snapshot loader ([`open_direct_arrow`]) over the v3
    /// copy's Arrow files: the acceptance baseline (denominator).
    ArrowRebuild,
    /// `open_dir` + `CsrPolicy::FallbackToArrow` on a refused-`graph.csr` copy: the v3
    /// read-only open's own owned Arrow rebuild of the same rows (meta binding, Arrow
    /// digests, fixed-schema decoding, budget accounting). Never the baseline.
    V3ArrowFallback,
    /// `open_v2_snapshot_dir` on the v2-shaped copy.
    V2Rebuild,
    /// `open_dir`, `Integrity::Verity`, `VerifyLevel::Full`: every structural invariant
    /// checked (fs-verity files only).
    HVerityStructural,
    /// `open_dir`, `Integrity::Verity`, `VerifyLevel::Structural` with trusted digests
    /// supplied in `ExpectedSnapshot::digests` (fs-verity files only).
    HVerityTrusted,
}

impl Mode {
    const ALL: [Mode; 7] = [
        Mode::HMap,
        Mode::HHeap,
        Mode::ArrowRebuild,
        Mode::V3ArrowFallback,
        Mode::V2Rebuild,
        Mode::HVerityStructural,
        Mode::HVerityTrusted,
    ];

    fn name(self) -> &'static str {
        match self {
            Mode::HMap => "h-map",
            Mode::HHeap => "h-heap",
            Mode::ArrowRebuild => "arrow-rebuild",
            Mode::V3ArrowFallback => "v3-arrow-fallback",
            Mode::V2Rebuild => "v2-rebuild",
            Mode::HVerityStructural => "h-verity-structural",
            Mode::HVerityTrusted => "h-verity-trusted",
        }
    }

    /// The call `open_ms` times end to end.
    fn api(self) -> &'static str {
        match self {
            Mode::HMap => "ImmutableDir::assert + ReadOnlySnapshot::open_dir_mapped",
            Mode::HHeap
            | Mode::V3ArrowFallback
            | Mode::HVerityStructural
            | Mode::HVerityTrusted => "ReadOnlySnapshot::open_dir",
            Mode::ArrowRebuild => {
                "today's direct Arrow loader: fs::read + ehgraph_store::ipc_to_nodes / \
                 ipc_to_edges + MaterializedGraph::from_elements + \
                 SessionGraph::from_materialized"
            }
            Mode::V2Rebuild => "ReadOnlySnapshot::open_v2_snapshot_dir",
        }
    }

    /// The `run` / `validate` option naming the directory this mode opens.
    fn dir_option(self) -> &'static str {
        match self {
            Mode::V3ArrowFallback => "fallback-dir",
            Mode::V2Rebuild => "v2-dir",
            _ => "snapshot-dir",
        }
    }

    /// Whether the open reserves against a `ReadOnlyBudget` (today's loader does not).
    fn uses_budget(self) -> bool {
        self != Mode::ArrowRebuild
    }

    fn parse(text: &str) -> Result<Self, String> {
        Self::ALL
            .into_iter()
            .find(|m| m.name() == text)
            .ok_or_else(|| format!("unknown mode {text:?}"))
    }

    fn parse_list(text: &str) -> Result<Vec<Self>, String> {
        let modes = text
            .split(',')
            .map(|m| Mode::parse(m.trim()))
            .collect::<Result<Vec<_>, _>>()?;
        for (i, m) in modes.iter().enumerate() {
            if modes[..i].contains(m) {
                return Err(format!("mode {} listed more than once", m.name()));
            }
        }
        Ok(modes)
    }

    /// The read-only options of a `ReadOnlySnapshot` mode (`arrow-rebuild` uses none).
    fn options(self, budget: Arc<ReadOnlyBudget>) -> ReadOnlyOptions {
        let mut o = ReadOnlyOptions::new(budget);
        let (integrity, verify, csr) = match self {
            // `ArrowRebuild` never reaches a `ReadOnlySnapshot` open.
            Mode::HMap | Mode::HHeap | Mode::ArrowRebuild => {
                (Integrity::Hash, VerifyLevel::Full, CsrPolicy::Strict)
            }
            Mode::V3ArrowFallback => (
                Integrity::Hash,
                VerifyLevel::Full,
                CsrPolicy::FallbackToArrow,
            ),
            Mode::V2Rebuild => (Integrity::Auto, VerifyLevel::Full, CsrPolicy::Strict),
            Mode::HVerityStructural => (Integrity::Verity, VerifyLevel::Full, CsrPolicy::Strict),
            Mode::HVerityTrusted => (
                Integrity::Verity,
                VerifyLevel::Structural,
                CsrPolicy::Strict,
            ),
        };
        o.integrity = integrity;
        o.verify = verify;
        o.csr = csr;
        o
    }

    /// What this mode's open of `dir` is checked against. `h-verity-trusted` needs
    /// authenticated digests: they are read here from the fixture's own `meta.json`
    /// (a benchmark of a fixture this tool generated; production takes them from an
    /// authenticated source). `arrow-rebuild` needs the snapshot id and graph version
    /// today's loader has from the store's in-memory manifest ([`DirectMeta`]).
    /// Callers load this BEFORE any cache preparation and outside every timed region,
    /// so neither `open_ms` nor `open_phases_ms` pays for this extra `meta.json` read,
    /// and the read does not warm `meta.json` for a cold open.
    fn expected(self, dir: &Path) -> Result<Expected, String> {
        Ok(match self {
            Mode::HVerityTrusted => Expected::Snapshot(ExpectedSnapshot {
                digests: Some(fixture::digests_from_meta(dir)?),
                ..fixture::expect()
            }),
            Mode::ArrowRebuild => Expected::Direct(DirectMeta::read(dir)?),
            _ => Expected::Snapshot(fixture::expect()),
        })
    }

    /// One call of the open path named by [`Mode::api`] (and nothing else that touches
    /// the snapshot files), against `expect` from [`Mode::expected`] (`v2-rebuild`
    /// binds the namespace with `LegacyBinding` instead; `arrow-rebuild` is today's
    /// direct loader and uses no budget).
    fn open(
        self,
        dir: &Path,
        expect: &Expected,
        budget: Arc<ReadOnlyBudget>,
        opt_in: Option<ImmutableOptIn>,
    ) -> Result<Opened, String> {
        let expect = match (self, expect) {
            (Mode::ArrowRebuild, Expected::Direct(meta)) => {
                return open_direct_arrow(dir, meta).map(Opened::Direct);
            }
            (Mode::ArrowRebuild, Expected::Snapshot(_)) | (_, Expected::Direct(_)) => {
                return Err(format!(
                    "{}: expected identity of the wrong kind (internal error)",
                    self.name()
                ));
            }
            (_, Expected::Snapshot(expect)) => expect,
        };
        let o = self.options(budget);
        let what = |e: ehgraph::EhError| format!("{} open of {}: {e}", self.name(), dir.display());
        let snap = match self {
            Mode::ArrowRebuild => unreachable!("handled above"),
            Mode::HMap => {
                if opt_in.is_none() {
                    return Err(format!("mode h-map requires --{UNSAFE_FLAG} (see --help)"));
                }
                // SAFETY: an `ImmutableOptIn` exists only when the operator passed
                // `--allow-unsafe-immutable-dir`, stating that `dir` is read-only and
                // immutable (no writer, truncation, hole punch or replacement of its
                // files) for the life of this process, or when `dir` is a private copy
                // `generate` itself just wrote and nothing else knows about. That is
                // the `ImmutableDir` contract; a read-only mount alone is not enough.
                let immutable = unsafe { ImmutableDir::assert(dir) };
                ReadOnlySnapshot::open_dir_mapped(immutable, expect, &o)
            }
            Mode::HHeap
            | Mode::V3ArrowFallback
            | Mode::HVerityStructural
            | Mode::HVerityTrusted => ReadOnlySnapshot::open_dir(dir, expect, &o),
            Mode::V2Rebuild => {
                return fixture::open_v2(dir, &o)
                    .and_then(|s| self.checked(s))
                    .map(Opened::Snapshot);
            }
        };
        self.checked(snap.map_err(what)?).map(Opened::Snapshot)
    }

    /// The snapshot if its open kind is the one this mode measures.
    fn checked(self, snap: ReadOnlySnapshot) -> Result<ReadOnlySnapshot, String> {
        let kind = &snap.info().kind;
        let ok = match self {
            Mode::HMap => *kind == OpenKind::Mapped { verity: false },
            Mode::HHeap => *kind == OpenKind::Heap,
            // Today's loader builds no `ReadOnlySnapshot`.
            Mode::ArrowRebuild => false,
            Mode::V3ArrowFallback => matches!(
                kind,
                OpenKind::ArrowRebuild {
                    reason: RebuildReason::CsrRefused(_)
                }
            ),
            Mode::V2Rebuild => {
                *kind
                    == OpenKind::ArrowRebuild {
                        reason: RebuildReason::V2Snapshot,
                    }
            }
            Mode::HVerityStructural | Mode::HVerityTrusted => {
                *kind == OpenKind::Mapped { verity: true }
            }
        };
        if ok {
            Ok(snap)
        } else {
            Err(format!(
                "{}: unexpected open kind {}",
                self.name(),
                fixture::kind_label(kind)
            ))
        }
    }
}

/// What a mode's open is checked against, loaded before any cache preparation or timer
/// ([`Mode::expected`]).
enum Expected {
    /// A `ReadOnlySnapshot` open's expected identity.
    Snapshot(ExpectedSnapshot),
    /// Today's direct loader's identity.
    Direct(DirectMeta),
}

/// What today's loader knows before it reads a file: `Store::load_snapshot` takes the
/// snapshot id and graph version from the store's in-memory manifest, so its timed load
/// reads only the two Arrow files. Here both come from the copy's `meta.json`, read
/// outside every timer.
#[derive(Debug, Clone)]
struct DirectMeta {
    snapshot_id: String,
    graph_version: u64,
}

impl DirectMeta {
    fn read(dir: &Path) -> Result<Self, String> {
        let path = dir.join("meta.json");
        let meta = fixture::read_json(&path)?;
        let snapshot_id = meta["snapshot_id"]
            .as_str()
            .ok_or_else(|| format!("{} has no snapshot_id", path.display()))?
            .to_string();
        let graph_version = meta["graph_version"]
            .as_u64()
            .ok_or_else(|| format!("{} has no graph_version", path.display()))?;
        Ok(Self {
            snapshot_id,
            graph_version,
        })
    }
}

/// The open kind label of `arrow-rebuild` (today's loader has no `OpenKind`).
const DIRECT_KIND: &str = "DirectArrowLoad";

/// The graph today's direct Arrow loader built, with that load's own phase split.
struct DirectArrow {
    graph: SessionGraph,
    snapshot_id: String,
    /// `read`, `decode`, `materialize`, `session_graph` and `total`, in ms.
    phases: Value,
}

/// (A): today's direct Arrow snapshot loader, step for step. `Store::load_snapshot`
/// (`load_snapshot_graph`): `ipc_to_nodes(&fs::read(nodes.arrow)?)`, then the same for
/// `edges.arrow` (each file's bytes are freed right after its decode, as there), then
/// `MaterializedGraph::from_elements`; followed by `SessionGraph::from_materialized`,
/// as the engine's snapshot-scope load (`load_scope`) does, after which the
/// materialized graph is dropped. No `meta.json` decoding, digest verification,
/// `graph.csr`, fixed-schema check or `ReadOnlyBudget` accounting: none of those are on
/// today's path.
fn open_direct_arrow(dir: &Path, meta: &DirectMeta) -> Result<DirectArrow, String> {
    let read = |name: &str| {
        let path = dir.join(name);
        fs::read(&path).map_err(|e| format!("arrow-rebuild: read {}: {e}", path.display()))
    };
    let t = Instant::now();
    let node_bytes = read("nodes.arrow")?;
    let mut read_ms = ms(t);
    let t = Instant::now();
    let nodes = ehgraph_store::ipc_to_nodes(&node_bytes)
        .map_err(|e| format!("arrow-rebuild: decode nodes.arrow: {e}"))?;
    drop(node_bytes);
    let mut decode_ms = ms(t);
    let t = Instant::now();
    let edge_bytes = read("edges.arrow")?;
    read_ms += ms(t);
    let t = Instant::now();
    let edges = ehgraph_store::ipc_to_edges(&edge_bytes)
        .map_err(|e| format!("arrow-rebuild: decode edges.arrow: {e}"))?;
    drop(edge_bytes);
    decode_ms += ms(t);
    let t = Instant::now();
    let materialized = MaterializedGraph::from_elements(meta.graph_version, nodes, edges);
    let materialize_ms = ms(t);
    let t = Instant::now();
    let graph = SessionGraph::from_materialized(&materialized)
        .map_err(|e| format!("arrow-rebuild: SessionGraph::from_materialized: {e}"))?;
    drop(materialized);
    let session_graph_ms = ms(t);
    let total = read_ms + decode_ms + materialize_ms + session_graph_ms;
    Ok(DirectArrow {
        graph,
        snapshot_id: meta.snapshot_id.clone(),
        phases: json!({
            "read": round3(read_ms),
            "decode": round3(decode_ms),
            "materialize": round3(materialize_ms),
            "session_graph": round3(session_graph_ms),
            "total": round3(total),
        }),
    })
}

/// The result of one open: a `ReadOnlySnapshot`, or the graph today's loader built.
enum Opened {
    Snapshot(ReadOnlySnapshot),
    Direct(DirectArrow),
}

impl Opened {
    fn query(&self) -> &dyn Queryable {
        match self {
            Opened::Snapshot(snap) => snap,
            Opened::Direct(direct) => &direct.graph,
        }
    }

    fn nodes(&self) -> usize {
        match self {
            Opened::Snapshot(snap) => snap.info().nodes,
            Opened::Direct(direct) => direct.graph.node_count(),
        }
    }

    fn edges(&self) -> usize {
        match self {
            Opened::Snapshot(snap) => snap.info().edges,
            Opened::Direct(direct) => direct.graph.edge_count(),
        }
    }

    fn snapshot_id(&self) -> &str {
        match self {
            Opened::Snapshot(snap) => &snap.info().snapshot_id,
            Opened::Direct(direct) => &direct.snapshot_id,
        }
    }

    fn kind_label(&self) -> String {
        match self {
            Opened::Snapshot(snap) => fixture::kind_label(&snap.info().kind),
            Opened::Direct(_) => DIRECT_KIND.to_string(),
        }
    }

    fn mapped_bytes(&self) -> u64 {
        match self {
            Opened::Snapshot(snap) => snap.info().mapped_bytes,
            Opened::Direct(direct) => direct.graph.mapped_bytes(),
        }
    }

    fn resident_bytes(&self) -> u64 {
        match self {
            Opened::Snapshot(snap) => snap.info().resident_bytes,
            Opened::Direct(direct) => direct.graph.resident_bytes,
        }
    }

    /// Today's loader's own phase split (`None` for a `ReadOnlySnapshot` open, whose
    /// phases come from `open_timing`).
    fn direct_phases(&self) -> Option<&Value> {
        match self {
            Opened::Snapshot(_) => None,
            Opened::Direct(direct) => Some(&direct.phases),
        }
    }
}

// ---------------------------------------------------------------------------
// Memory, budget and page cache

/// Resident set figures in KiB (`None` where the platform has no such figure).
#[derive(Debug, Clone, Copy, Default)]
struct Rss {
    vm_rss_kib: Option<u64>,
    rss_anon_kib: Option<u64>,
    rss_file_kib: Option<u64>,
    vm_hwm_kib: Option<u64>,
}

impl Rss {
    fn to_json(self) -> Value {
        json!({
            "vm_rss_kib": self.vm_rss_kib,
            "rss_anon_kib": self.rss_anon_kib,
            "rss_file_kib": self.rss_file_kib,
            "vm_hwm_kib": self.vm_hwm_kib,
        })
    }
}

/// `later - earlier` in KiB, when both are known.
fn delta_kib(later: Option<u64>, earlier: Option<u64>) -> Option<i64> {
    Some(later? as i64 - earlier? as i64)
}

/// `/proc/self/status`: VmRSS, RssAnon, RssFile, VmHWM.
#[cfg(target_os = "linux")]
fn rss_now() -> Rss {
    let mut rss = Rss::default();
    let Ok(status) = fs::read_to_string("/proc/self/status") else {
        return rss;
    };
    for line in status.lines() {
        let Some((key, rest)) = line.split_once(':') else {
            continue;
        };
        let value = rest
            .split_whitespace()
            .next()
            .and_then(|v| v.parse::<u64>().ok());
        match key {
            "VmRSS" => rss.vm_rss_kib = value,
            "RssAnon" => rss.rss_anon_kib = value,
            "RssFile" => rss.rss_file_kib = value,
            "VmHWM" => rss.vm_hwm_kib = value,
            _ => {}
        }
    }
    rss
}

/// Current resident size from `proc_pidinfo(PROC_PIDTASKINFO)`, peak from
/// `getrusage(RUSAGE_SELF)` (`ru_maxrss` is in bytes on macOS). macOS has no
/// anonymous/file split.
#[cfg(target_os = "macos")]
fn rss_now() -> Rss {
    let size = std::mem::size_of::<libc::proc_taskinfo>() as libc::c_int;
    // SAFETY: `proc_taskinfo` is a plain C struct; all-zero is a valid value.
    let mut info: libc::proc_taskinfo = unsafe { std::mem::zeroed() };
    // SAFETY: the buffer is a writable `proc_taskinfo` of exactly `size` bytes and the
    // pid is this process's own.
    let got = unsafe {
        libc::proc_pidinfo(
            std::process::id() as libc::c_int,
            libc::PROC_PIDTASKINFO,
            0,
            (&mut info as *mut libc::proc_taskinfo).cast::<libc::c_void>(),
            size,
        )
    };
    // SAFETY: `rusage` is a plain C struct; all-zero is a valid value.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    // SAFETY: `usage` is a valid, writable `rusage`.
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    Rss {
        vm_rss_kib: (got == size).then_some(info.pti_resident_size / 1024),
        rss_anon_kib: None,
        rss_file_kib: None,
        vm_hwm_kib: (rc == 0).then_some(usage.ru_maxrss as u64 / 1024),
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn rss_now() -> Rss {
    Rss::default()
}

/// The budget's reservations. `ReadOnlyBudget` has no single "reserved bytes"
/// accessor; `reserved_bytes` is `mapped_in_use() + owned_in_use()`.
fn budget_json(budget: &ReadOnlyBudget) -> Value {
    let mapped = budget.mapped_in_use();
    let owned = budget.owned_in_use();
    json!({
        "mapped": mapped,
        "owned": owned,
        "reserved_bytes": mapped.saturating_add(owned),
    })
}

/// RSS and budget reservations at one point of a reload.
fn reload_phase(budget: &ReadOnlyBudget) -> Value {
    json!({"rss": rss_now().to_json(), "budget": budget_json(budget)})
}

/// Drops the page cache of the snapshot's files only (no root): `Ok(true)` when
/// `posix_fadvise(POSIX_FADV_DONTNEED)` was applied to every present file, `Ok(false)`
/// on platforms without it. `POSIX_FADV_DONTNEED` is advisory: the kernel may keep
/// pages that are mapped, dirty or otherwise busy.
#[cfg(target_os = "linux")]
fn drop_page_cache(dir: &Path) -> Result<bool, String> {
    use std::os::unix::io::AsRawFd;
    for name in SNAPSHOT_FILES {
        let path = dir.join(name);
        let file = match fs::File::open(&path) {
            Ok(file) => file,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(format!("open {}: {err}", path.display())),
        };
        // Dirty pages are not dropped; flush any left from `generate` first (fdatasync
        // works on a read-only fd and writes no data of ours). A failure means the
        // cold state cannot be trusted: fail the sample.
        if let Err(err) = file.sync_data() {
            return Err(format!("fdatasync {}: {err}", path.display()));
        }
        // SAFETY: `file` is open for the duration of the call; `posix_fadvise` only
        // reads its integer arguments.
        let rc = unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        if rc != 0 {
            return Err(format!(
                "posix_fadvise(DONTNEED) on {}: {}",
                path.display(),
                std::io::Error::from_raw_os_error(rc)
            ));
        }
    }
    Ok(true)
}

#[cfg(not(target_os = "linux"))]
fn drop_page_cache(dir: &Path) -> Result<bool, String> {
    let _ = dir;
    Ok(false)
}

/// Reads every present snapshot file sequentially to the end (into a small reusable
/// buffer, so RSS is not inflated): the warm page-cache state. Returns the files read
/// and their total bytes.
fn warm_read(dir: &Path) -> Result<(Vec<&'static str>, u64), String> {
    let mut buf = vec![0u8; 1 << 20];
    let mut read = Vec::new();
    let mut total = 0u64;
    for name in SNAPSHOT_FILES {
        let path = dir.join(name);
        let mut file = match fs::File::open(&path) {
            Ok(file) => file,
            // `graph.csr` is absent from a v2 directory.
            Err(err) if err.kind() == std::io::ErrorKind::NotFound && name == "graph.csr" => {
                continue;
            }
            Err(err) => return Err(format!("open {}: {err}", path.display())),
        };
        loop {
            let n = file
                .read(&mut buf)
                .map_err(|e| format!("read {}: {e}", path.display()))?;
            if n == 0 {
                break;
            }
            total += n as u64;
        }
        read.push(name);
    }
    Ok((read, total))
}

/// The page-cache state a sample is prepared in before its open timer starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Cache {
    /// `fdatasync` + `posix_fadvise(DONTNEED)` on the snapshot files.
    Cold,
    /// A full sequential read of every snapshot file.
    Warm,
    /// No preparation.
    AsIs,
}

impl Cache {
    fn from_args(args: &Args) -> Result<Self, String> {
        match (args.has("cold"), args.has("warm")) {
            (true, true) => Err("--cold and --warm are exclusive here".into()),
            (true, false) => Ok(Cache::Cold),
            (false, true) => Ok(Cache::Warm),
            (false, false) => Ok(Cache::AsIs),
        }
    }

    fn flag(self) -> Option<&'static str> {
        match self {
            Cache::Cold => Some("--cold"),
            Cache::Warm => Some("--warm"),
            Cache::AsIs => None,
        }
    }

    /// Prepares `dir` and describes what was done.
    fn prepare(self, dir: &Path) -> Result<Value, String> {
        Ok(match self {
            Cache::Cold => {
                let applied = drop_page_cache(dir)?;
                json!({
                    "state": "cold",
                    "fadvise_dontneed_applied": applied,
                    "note": "POSIX_FADV_DONTNEED is advisory: the kernel may keep pages that \
                             are mapped or busy; not applied outside Linux",
                })
            }
            Cache::Warm => {
                let (files, bytes) = warm_read(dir)?;
                json!({
                    "state": "warm",
                    "sequential_read_files": files,
                    "sequential_read_bytes": bytes,
                })
            }
            Cache::AsIs => json!({"state": "as-is"}),
        })
    }
}

// ---------------------------------------------------------------------------
// Statistics

fn ms(since: Instant) -> f64 {
    since.elapsed().as_secs_f64() * 1e3
}

/// Nearest-rank percentile of sorted values.
fn percentile(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = ((p * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len());
    Some(sorted[rank - 1])
}

fn sorted(values: &[f64]) -> Vec<f64> {
    let mut v: Vec<f64> = values.iter().copied().filter(|x| x.is_finite()).collect();
    v.sort_by(f64::total_cmp);
    v
}

fn round3(x: f64) -> f64 {
    (x * 1000.0).round() / 1000.0
}

/// p50/p95/max (nearest rank) of latencies, rounded to 3 decimals.
fn latency_stats(values: &[f64]) -> Value {
    let v = sorted(values);
    let get = |p: f64| percentile(&v, p).map(round3);
    json!({"n": v.len(), "p50": get(0.50), "p95": get(0.95), "max": v.last().copied().map(round3)})
}

/// p50/p95/max (nearest rank) of memory figures (KiB or bytes, unrounded).
fn memory_stats(values: &[f64]) -> Value {
    let v = sorted(values);
    json!({
        "n": v.len(),
        "p50": percentile(&v, 0.50),
        "p95": percentile(&v, 0.95),
        "max": v.last().copied(),
    })
}

fn at<'v>(value: &'v Value, path: &[&str]) -> &'v Value {
    path.iter().fold(value, |v, key| &v[*key])
}

/// The p50 RssAnon growth across the open of one `run` result row.
fn anon_growth_p50(row: &Value) -> Option<f64> {
    at(row, &["derived_kib", "open_rss_anon_delta_kib", "p50"]).as_f64()
}

fn collect(samples: &[Value], path: &[&str]) -> Vec<f64> {
    samples
        .iter()
        .filter_map(|s| at(s, path).as_f64())
        .collect()
}

fn fmt_ms(v: &Value) -> String {
    v.as_f64()
        .map(|x| format!("{x:.2}"))
        .unwrap_or_else(|| "-".into())
}

fn fmt_mib(v: &Value) -> String {
    v.as_f64()
        .map(|kib| format!("{:.1}", kib / 1024.0))
        .unwrap_or_else(|| "-".into())
}

fn fmt_ratio(v: &Value) -> String {
    v.as_f64()
        .map(|x| format!("{x:.2}"))
        .unwrap_or_else(|| "-".into())
}

/// p50/p95/max (nearest rank) of ratios, rounded to 3 decimals.
fn ratio_stats(values: &[f64]) -> Value {
    latency_stats(values)
}

/// `numerator / denominator`, rounded to 3 decimals (`null` when either is unknown or
/// the denominator is not positive).
fn ratio(numerator: Option<f64>, denominator: Option<f64>) -> Value {
    match (numerator, denominator) {
        (Some(n), Some(d)) if d > 0.0 => json!(round3(n / d)),
        _ => Value::Null,
    }
}

/// Every open phase in milliseconds (3 decimals) plus their sum.
fn phases_json(phases: &OpenPhaseTimings) -> Value {
    let mut out = Map::new();
    for (phase, took) in phases.iter() {
        out.insert(phase.name().into(), json!(round3(took.as_secs_f64() * 1e3)));
    }
    let total = round3(phases.total().as_secs_f64() * 1e3);
    out.insert("total".into(), json!(total));
    Value::Object(out)
}

/// What each timed figure covers (every open goes through the public
/// `ReadOnlySnapshot` API; its phases are split by `ehgraph_store::open_timing`).
fn measurement_notes() -> Value {
    json!({
        "open_ms": "measured end to end around one call of the open path named in `api` \
                    and nothing else. For the ReadOnlySnapshot modes (open_dir / \
                    open_dir_mapped / open_v2_snapshot_dir): file opens, integrity (digests \
                    or fs-verity), VerifyLevel checks, CSR map or read or Arrow rebuild, \
                    budget reservation, session graph. For arrow-rebuild, (A) today's \
                    direct Arrow loader: fs::read + ipc_to_nodes of nodes.arrow, the same \
                    for edges.arrow, MaterializedGraph::from_elements, \
                    SessionGraph::from_materialized (no digests, no meta.json, no budget). \
                    Before the timer, in this order: the expected identity (for \
                    h-verity-trusted, the authenticated digests read from meta.json; for \
                    arrow-rebuild, the snapshot id and graph version), then cache \
                    preparation",
        "baseline": "acceptance ratios divide by arrow-rebuild (A), today's direct Arrow \
                     loader, in the same cache state; v3-arrow-fallback (the v3 open's \
                     CsrPolicy::FallbackToArrow path, with digest verification, \
                     fixed-schema decoding and budget accounting) is reported as its own \
                     mode and never used as the denominator",
        "direct_arrow_phases_ms": "arrow-rebuild only, its own split: read (both fs::read), \
                                   decode (both ipc_to_*, bytes freed), materialize \
                                   (MaterializedGraph::from_elements), session_graph \
                                   (SessionGraph::from_materialized + drop of the \
                                   materialized graph); open_phases_ms is null for it",
        "open_phases_ms": "the same open split by ehgraph_store::open_timing::capture into \
                           the open's own phases, which sum to `total` (~ open_ms): \
                           identity (argument checks, directory identity), meta (meta.json \
                           decode and binding), header (file opens, graph.csr header and \
                           section-table CRCs, Arrow trailers, budget reservation), read \
                           (heap images), digest (fs-verity digests of the actual bytes \
                           and their comparisons), crc (graph.csr per-section CRC-32), \
                           arrow_structure (Arrow structure parse), page_verify (mapped: \
                           Full-column pread before mapping), map_bind (map or adopt, \
                           header/row-count binding, CSR view), invariants (VerifyLevel::Full \
                           graph invariants), rebuild_compare (VerifyLevel::Rebuild only), \
                           rebuild (owned Arrow rebuild: v2, or refused graph.csr), \
                           after_files (session graph and handle)",
        "first_query_ms": "public ReadOnlySnapshot::cypher_as of `one_hop` (arrow-rebuild: \
                           the same parse, authorization and ehgraph_cypher::execute on \
                           its SessionGraph), the very first statement after the open \
                           (parse, plan, execute, rows built)",
        "claim_ms": "open_ms + first_query_ms (open to first 1-hop answer)",
        "query_mix_ms": "sum of public cypher_as of the section 8 query mix, exactly \
                         one_hop, two_hop_distinct, shortest_path_6, filtered_two_hop_agg \
                         (in that order, after the first query; per query in \
                         query_mix_queries); nothing else runs before the after_mix RSS \
                         reading. The point lookup is used only for answer checks",
        "prop_agg_ms": "public cypher_as of the property aggregation, after the mix",
        "owned_factors": "owned memory after the open over the snapshot's Arrow bytes \
                          (nodes.arrow + edges.arrow): rss_anon_over_arrow = RssAnon \
                          growth across the open (Linux), budget_owned_over_arrow = \
                          ReadOnlyBudget::owned_in_use() after the open (null for \
                          arrow-rebuild, which uses no budget)",
        "legacy_owned_factor": "the owned_factors of the v2-rebuild (legacy owned) open, \
                                p50 per cache state, beside the soft-admission heuristic \
                                ReadOnlyBudget::legacy_admission_factor() it is checked \
                                against, and the v2-rebuild/h-heap RssAnon growth ratio",
        "rss": "VmRSS/RssAnon/RssFile/VmHWM from /proc/self/status (Linux); macOS has \
                VmRSS and peak only",
    })
}

// ---------------------------------------------------------------------------
// Queries

/// Runs one statement, timed (execution and result construction; rows discarded). A
/// `ReadOnlySnapshot` runs it through its public `cypher_as`; today's loader's graph
/// through the same parse, authorization and executor ([`fixture::Queryable`]).
fn timed_query(snap: &dyn Queryable, cypher: &str) -> Result<(f64, usize), String> {
    let caller = Caller::full("csr-open-bench");
    let t = Instant::now();
    let (_, outcome) = snap
        .run_cypher(&caller, cypher)
        .map_err(|e| format!("query failed: {cypher}: {e}"))?;
    let elapsed = ms(t);
    Ok((elapsed, outcome.rows.len()))
}

fn layout_of(snap: &Opened) -> Result<Layout, String> {
    layout_for(snap.nodes())
}

fn layout_for(nodes: usize) -> Result<Layout, String> {
    Layout::new(nodes).map_err(|e| {
        format!("{e}: this snapshot was not written by `csr_open_bench generate` ({nodes} nodes)")
    })
}

// ---------------------------------------------------------------------------
// generate / validate

fn file_len(dir: &Path, name: &str) -> u64 {
    fs::metadata(dir.join(name)).map(|m| m.len()).unwrap_or(0)
}

/// Makes `dir` (the value of `--<flag>`) a root this run owns, before anything is
/// written: created (with its missing parents) if nothing exists at that path, else it
/// must be a real directory (not a symlink) with no entries. Nothing that exists is
/// ever deleted, overwritten or followed into.
fn claim_empty_dir(dir: &Path, flag: &str) -> Result<(), String> {
    match fs::symlink_metadata(dir) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            if let Some(parent) = dir.parent().filter(|p| !p.as_os_str().is_empty()) {
                fs::create_dir_all(parent)
                    .map_err(|e| format!("--{flag}: create {}: {e}", parent.display()))?;
            }
            // `mkdir` fails (EEXIST) if anything appeared at `dir` meanwhile.
            fs::create_dir(dir).map_err(|e| format!("--{flag}: create {}: {e}", dir.display()))
        }
        Err(err) => Err(format!("--{flag}: stat {}: {err}", dir.display())),
        Ok(meta) if meta.file_type().is_symlink() => Err(format!(
            "--{flag} {} is a symlink: pass a new or empty real directory",
            dir.display()
        )),
        Ok(meta) if !meta.is_dir() => Err(format!(
            "--{flag} {} exists and is not a directory: pass a new or empty directory",
            dir.display()
        )),
        Ok(_) => {
            let mut entries =
                fs::read_dir(dir).map_err(|e| format!("--{flag}: read {}: {e}", dir.display()))?;
            match entries.next() {
                None => Ok(()),
                Some(entry) => Err(format!(
                    "--{flag} {} is not empty (has {:?}): pass a new or empty directory; \
                     generate never deletes or overwrites existing files",
                    dir.display(),
                    entry.map(|e| e.file_name()).unwrap_or_default()
                )),
            }
        }
    }
}

/// Creates exactly `dir` (its parent must exist), failing on any existing entry at
/// that path (directory, file or symlink, which `mkdir` never follows).
fn fresh_dir(dir: &Path) -> Result<(), String> {
    fs::create_dir(dir).map_err(|e| {
        format!(
            "create {} (it must not exist yet; nothing is overwritten): {e}",
            dir.display()
        )
    })
}

/// Writes `bytes` to a new file `path` (`O_CREAT | O_EXCL`: fails on any existing
/// entry, a dangling symlink included, never follows one).
fn write_new(path: &Path, bytes: &[u8]) -> Result<(), String> {
    use std::io::Write;
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|e| format!("create {} (create_new): {e}", path.display()))?;
    file.write_all(bytes)
        .and_then(|()| file.sync_all())
        .map_err(|e| format!("write {}: {e}", path.display()))
}

/// Fails if `a` and `b` are the same directory or one lies inside the other, both
/// lexically (absolute paths) and after resolving symlinks (when both exist).
fn require_disjoint(a: &Path, a_flag: &str, b: &Path, b_flag: &str) -> Result<(), String> {
    let overlap = |x: &Path, y: &Path| x.starts_with(y) || y.starts_with(x);
    let abs = |p: &Path| std::path::absolute(p).map_err(|e| format!("{}: {e}", p.display()));
    let (abs_a, abs_b) = (abs(a)?, abs(b)?);
    let resolved = match (fs::canonicalize(a), fs::canonicalize(b)) {
        (Ok(x), Ok(y)) => overlap(&x, &y),
        _ => false,
    };
    if overlap(&abs_a, &abs_b) || resolved {
        return Err(format!(
            "--{a_flag} {} and --{b_flag} {} overlap: pass two separate directories",
            a.display(),
            b.display()
        ));
    }
    Ok(())
}

/// The "without CSR + digests" baseline of snapshot creation: an equivalent v2-style
/// snapshot publication of the same head graph, timed exactly like
/// `Store::create_snapshot(Full)` (the `v3_full` figure) and structured like it, minus
/// only the `graph.csr` build, its write-time validation and write, and the
/// fs-verity digests. Inside the timed window: copy the graph at head out of the
/// store (`create_snapshot` copies it under the store lock: `apply_scope(Full)`),
/// encode `nodes.arrow` + `edges.arrow` (Arrow IPC), serialize a v2 `meta.json` (the
/// eight entry fields; no `format`, `namespace` or `csr`), and publish, each file with
/// the store's atomic write (temp file, fsync, rename, fsync of its directory, which
/// is created on the first write): `snapshots/<id>/nodes.arrow`, `edges.arrow`,
/// `meta.json`; then `manifest.json` (the store's manifest plus this entry, `version`
/// bumped) and `head.json` (its `manifest_version` updated), as `create_snapshot`
/// does after the snapshot files.
///
/// `baseline_root` is a directory this run created; each sample stands in for the
/// namespace directory with its own fresh `baseline_root/sample-<i>` (nothing is
/// removed between samples, nothing pre-existing is touched). Before the timer: that
/// directory and its empty `snapshots` are created (`mkdir`, failing on any existing
/// entry; so every sample creates its snapshot directory and files, as a snapshot
/// write does), and the store's current `manifest.json` and `head.json` are read
/// (`create_snapshot` works on its in-memory copies) and written into it exclusively
/// (so the timed renames replace an existing file, as in the store). Returns
/// `(ms, Arrow bytes written)`.
fn arrow_only_baseline(
    store: &Store,
    baseline_root: &Path,
    sample: usize,
) -> Result<(f64, u64), String> {
    let root = baseline_root.join(format!("sample-{}", sample + 1));
    fresh_dir(&root)?;
    let snapshots = root.join("snapshots");
    fresh_dir(&snapshots)?;
    let ns_dir = store.data_dir().join("namespaces").join(fixture::NS);
    let mut manifest = fixture::read_json(&ns_dir.join("manifest.json"))?;
    let mut head = fixture::read_json(&ns_dir.join("head.json"))?;
    for name in ["manifest.json", "head.json"] {
        let bytes = fs::read(ns_dir.join(name))
            .map_err(|e| format!("read {}: {e}", ns_dir.join(name).display()))?;
        write_new(&root.join(name), &bytes)?;
    }
    let version = manifest["version"]
        .as_u64()
        .ok_or("the store's manifest.json has no version")?;

    let t = Instant::now();
    let graph = store
        .graph_at(fixture::NS, None)
        .map_err(|e| format!("graph_at: {e}"))?;
    let snapshot_id = format!("snap-{}-{}", graph.version, sample + 1);
    let nodes: Vec<Node> = graph.node_list();
    let edges: Vec<Edge> = graph.edge_list();
    let node_bytes = ehgraph_store::nodes_to_batch(&nodes)
        .and_then(|b| ehgraph_store::batches_to_ipc(&b))
        .map_err(|e| format!("encode nodes: {e}"))?;
    let edge_bytes = ehgraph_store::edges_to_batch(&edges)
        .and_then(|b| ehgraph_store::batches_to_ipc(&b))
        .map_err(|e| format!("encode edges: {e}"))?;
    drop((nodes, edges));
    let created_at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64);
    // A v2 `meta.json` is exactly the manifest entry's fields (no `csr` block).
    let entry = SnapshotMeta {
        snapshot_id,
        graph_version: graph.version,
        scope: Scope::Full,
        nodes: graph.nodes.len() as u64,
        edges: graph.edges.len() as u64,
        bytes: (node_bytes.len() + edge_bytes.len()) as u64,
        created_at_ms,
        full: true,
        csr: None,
    };
    drop(graph);
    let meta_json = serde_json::to_vec_pretty(&entry).map_err(|e| e.to_string())?;
    let dir = snapshots.join(&entry.snapshot_id);
    fixture::atomic_write(&dir.join("nodes.arrow"), &node_bytes)?;
    fixture::atomic_write(&dir.join("edges.arrow"), &edge_bytes)?;
    fixture::atomic_write(&dir.join("meta.json"), &meta_json)?;
    manifest["snapshots"]
        .as_array_mut()
        .ok_or("the store's manifest.json has no snapshots list")?
        .push(serde_json::to_value(&entry).map_err(|e| e.to_string())?);
    manifest["version"] = json!(version + 1);
    let manifest_json = serde_json::to_vec_pretty(&manifest).map_err(|e| e.to_string())?;
    fixture::atomic_write(&root.join("manifest.json"), &manifest_json)?;
    head["manifest_version"] = json!(version + 1);
    let head_json = serde_json::to_vec_pretty(&head).map_err(|e| e.to_string())?;
    fixture::atomic_write(&root.join("head.json"), &head_json)?;
    let elapsed = ms(t);
    Ok((elapsed, entry.bytes))
}

fn cmd_generate(raw: &[String]) -> Result<(), String> {
    let args = Args::parse(
        raw,
        &[],
        &[
            "out-dir",
            "nodes",
            "edges",
            "seed",
            "legacy-v2-dir",
            "create-samples",
        ],
    )?;
    let out = args.path("out-dir")?;
    let nodes = args.positive("nodes", DEFAULT_NODES)?;
    let edges = args.positive("edges", DEFAULT_EDGES)?;
    let seed = args.number("seed", DEFAULT_SEED)?;
    let create_samples = args.positive("create-samples", DEFAULT_CREATE_SAMPLES)?;
    let legacy_v2 = args.opt_path("legacy-v2-dir");
    Layout::new(nodes)?;

    // Ownership before any write: --out-dir (and --legacy-v2-dir) must be new or empty
    // real directories, and separate. From here on every directory is created fresh
    // inside them and every file exclusively; nothing pre-existing is ever removed.
    if let Some(v2) = &legacy_v2 {
        require_disjoint(&out, "out-dir", v2, "legacy-v2-dir")?;
    }
    claim_empty_dir(&out, "out-dir")?;
    let v2_root = match legacy_v2 {
        Some(v2) => {
            claim_empty_dir(&v2, "legacy-v2-dir")?;
            require_disjoint(&out, "out-dir", &v2, "legacy-v2-dir")?;
            v2
        }
        None => {
            let v2 = out.join("v2");
            fresh_dir(&v2)?;
            v2
        }
    };

    let store_dir = out.join("store");
    fresh_dir(&store_dir)?;
    let mut cfg = fixture::store_config(&store_dir);
    // Every creation sample and snapshot B stay listed: retention never deletes a
    // retired snapshot directory inside a timed `create_snapshot`.
    cfg.snapshot_keep = cfg.snapshot_keep.max(create_samples + 1);
    let store = Store::open(cfg).map_err(|e| format!("open store {}: {e}", store_dir.display()))?;

    eprintln!("generating exactly {nodes} nodes / {edges} edges (seed {seed}) ...");
    let t = Instant::now();
    let generated = fixture::generate_into(&store, nodes, edges, seed)?;
    let generate_ms = ms(t);

    eprintln!(
        "timing snapshot creation: {create_samples} samples each of v3 Full and the \
         Arrow-only baseline, interleaved ..."
    );
    let baseline_dir = out.join("arrow-baseline");
    fresh_dir(&baseline_dir)?;
    let mut arrow_only = Vec::with_capacity(create_samples);
    let mut v3_full_ms = Vec::with_capacity(create_samples);
    let mut created = None;
    for i in 0..create_samples {
        // Alternate which runs first, so neither always meets the warmer cache.
        let baseline_first = i % 2 == 0;
        if baseline_first {
            arrow_only.push(arrow_only_baseline(&store, &baseline_dir, i)?);
        }
        let t = Instant::now();
        let snapshot = fixture::snapshot_full(&store)?;
        v3_full_ms.push(ms(t));
        created = Some(snapshot);
        if !baseline_first {
            arrow_only.push(arrow_only_baseline(&store, &baseline_dir, i)?);
        }
    }
    let arrow_only_ms: Vec<f64> = arrow_only.iter().map(|(t, _)| *t).collect();
    let arrow_only_bytes = arrow_only.last().map_or(0, |(_, bytes)| *bytes);
    // Snapshot A is the last (newest) creation sample.
    let (info, snap_dir) = created.ok_or("no snapshot was created")?;
    if info.edges != edges as u64 || info.nodes != nodes as u64 {
        return Err(format!(
            "snapshot A holds {} nodes / {} edges, requested exactly {nodes} / {edges}",
            info.nodes, info.edges
        ));
    }

    // Fresh roots inside the claimed --out-dir (the v2 root was claimed or made above);
    // `copy_snapshot` creates `<root>/<id>` and every file in it exclusively.
    let (v3_root, fallback_root) = (out.join("v3"), out.join("v3-csr-refused"));
    fresh_dir(&v3_root)?;
    fresh_dir(&fallback_root)?;
    let v3 = fixture::copy_snapshot(&snap_dir, &v3_root)?;
    let fallback = fixture::copy_snapshot(&snap_dir, &fallback_root)?;
    fixture::make_csr_refused(&fallback)?;
    let v2 = fixture::copy_snapshot(&snap_dir, &v2_root)?;
    fixture::make_v2(&v2)?;

    eprintln!("adding a {DELTA_NODES}-node / {DELTA_EDGES}-edge delta, creating snapshot B ...");
    fixture::append_delta(&store, DELTA_NODES, DELTA_EDGES)?;
    let t = Instant::now();
    let (info_b, snap_dir_b) = fixture::snapshot_full(&store)?;
    let snapshot_b_ms = ms(t);
    if info_b.snapshot_id == info.snapshot_id {
        return Err(format!(
            "snapshot B has the same id as A ({})",
            info.snapshot_id
        ));
    }
    if info_b.nodes != info.nodes + DELTA_NODES as u64
        || info_b.edges != info.edges + DELTA_EDGES as u64
    {
        return Err(format!(
            "snapshot B holds {} nodes / {} edges, expected A + {DELTA_NODES} / + {DELTA_EDGES}",
            info_b.nodes, info_b.edges
        ));
    }
    let v3_b_root = out.join("v3-b");
    fresh_dir(&v3_b_root)?;
    let v3_b = fixture::copy_snapshot(&snap_dir_b, &v3_b_root)?;
    drop(store);

    let nodes_bytes = file_len(&v3, "nodes.arrow");
    let edges_bytes = file_len(&v3, "edges.arrow");
    let csr_bytes = file_len(&v3, "graph.csr");
    let meta_bytes = file_len(&v3, "meta.json");
    let arrow = nodes_bytes + edges_bytes;
    let csr_ratio = if arrow > 0 {
        round3(csr_bytes as f64 / arrow as f64)
    } else {
        0.0
    };
    let p50 = |values: &[f64]| percentile(&sorted(values), 0.50);
    let overhead_p50_ratio = ratio(p50(&v3_full_ms), p50(&arrow_only_ms));
    let samples_ms = |values: &[f64]| values.iter().map(|v| round3(*v)).collect::<Vec<_>>();

    eprintln!("validating the fixture (VerifyLevel::Rebuild + differential query mix) ...");
    // The v3 copies are private copies this process just wrote; nothing else knows
    // their paths, so the h-map comparison may run here without the operator flag.
    let private_copy = Some(ImmutableOptIn { _private: () });
    let validation = validate(&v3, Some(&fallback), Some(&v2), private_copy)?;
    let validation_b = validate(&v3_b, None, None, private_copy)?;

    let exe = std::env::current_exe()
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| "csr_open_bench".into());
    let run_base = format!(
        "{exe} run --snapshot-dir {} --fallback-dir {} --v2-dir {} --samples {DEFAULT_SAMPLES} \
         --cold --warm",
        v3.display(),
        fallback.display(),
        v2.display()
    );
    let reload_base = format!(
        "--dir-a {} --dir-b {} --iters {DEFAULT_ITERS}",
        v3.display(),
        v3_b.display()
    );
    let report = json!({
        "snapshot_id": info.snapshot_id,
        "snapshot_b_id": info_b.snapshot_id,
        "namespace": info.namespace,
        "graph_version": info.graph_version,
        "graph_version_b": info_b.graph_version,
        "nodes": info.nodes,
        "edges": info.edges,
        "nodes_b": info_b.nodes,
        "edges_b": info_b.edges,
        "requested": {"nodes": nodes, "edges": edges},
        "edge_inputs": generated.edge_inputs,
        "writes": generated.writes,
        "layout": {
            "teams": generated.layout.teams,
            "hosts": generated.layout.hosts,
            "databases": generated.layout.dbs,
            "endpoints": generated.layout.endpoints,
            "services": generated.layout.services + 1,
        },
        "seed": seed,
        "generate_ms": round3(generate_ms),
        "snapshot_create": {
            "samples": create_samples,
            "order": "interleaved: the baseline runs first on even samples, v3 Full on odd \
                      ones; snapshot A is the last v3 sample",
            "arrow_only_baseline_ms": latency_stats(&arrow_only_ms),
            "arrow_only_baseline_samples_ms": samples_ms(&arrow_only_ms),
            "arrow_only_baseline_bytes": arrow_only_bytes,
            "arrow_only_baseline": "snapshot creation without CSR + digests: an equivalent \
                                    v2-style snapshot publication, timed from the copy \
                                    of the head graph (Store::graph_at) to the last \
                                    fsync: nodes.arrow + edges.arrow (Arrow IPC) and a \
                                    v2 meta.json (no graph.csr, no digests) into a new \
                                    snapshots/<id> directory, then manifest.json (the \
                                    store's manifest plus the entry, version bumped) \
                                    and head.json, every file with the store's atomic \
                                    write (temp file + fsync + rename + fsync of its \
                                    directory), in Store::create_snapshot's order. It \
                                    differs from v3_full only by the graph.csr build, \
                                    its write-time validation and write, and the \
                                    fs-verity digests",
            "v3_full_ms": latency_stats(&v3_full_ms),
            "v3_full_samples_ms": samples_ms(&v3_full_ms),
            "v3_full": "Store::create_snapshot(Full): head graph copied under the store \
                        lock, Arrow files + graph.csr (built and validated) + fs-verity \
                        digests + meta.json, then manifest.json and head.json, each \
                        written atomically (temp file + fsync + rename + fsync of its \
                        directory)",
            "v3_over_arrow_only_p50_ratio": overhead_p50_ratio,
            "v3_full_b_ms": round3(snapshot_b_ms),
            "v3_full_b": "one sample: snapshot B after the delta",
        },
        "files": {
            "nodes.arrow": nodes_bytes,
            "edges.arrow": edges_bytes,
            "graph.csr": csr_bytes,
            "meta.json": meta_bytes,
            "csr_to_arrow_ratio": csr_ratio,
        },
        "dirs": {
            "store": store_dir,
            "v3": v3,
            "v3_csr_refused": fallback,
            "v2": v2,
            "v3_b": v3_b,
            "arrow_baseline": baseline_dir,
        },
        "validation": validation,
        "validation_b": validation_b,
        "run_command": run_base,
        "run_command_h_map": format!(
            "{run_base} --modes h-map,h-heap,arrow-rebuild,v3-arrow-fallback,v2-rebuild \
             --{UNSAFE_FLAG}"
        ),
        "reload_command": format!("{exe} reload --mode h-heap {reload_base}"),
        "reload_command_h_map": format!(
            "{exe} reload --mode h-map {reload_base} --{UNSAFE_FLAG}"
        ),
        "h_map_note": "the *_h_map commands pass --allow-unsafe-immutable-dir: sound only \
                       while nothing writes, truncates or replaces the files under these \
                       private copies during the run",
    });
    println!(
        "{}",
        serde_json::to_string_pretty(&report).map_err(|e| e.to_string())?
    );
    Ok(())
}

fn cmd_validate(raw: &[String]) -> Result<(), String> {
    let args = Args::parse(
        raw,
        &[UNSAFE_FLAG],
        &["snapshot-dir", "fallback-dir", "v2-dir"],
    )?;
    let v3 = args.path("snapshot-dir")?;
    let fallback = args.opt_path("fallback-dir");
    let v2 = args.opt_path("v2-dir");
    let opt_in = immutable_opt_in(&args, &[])?;
    let report = validate(&v3, fallback.as_deref(), v2.as_deref(), opt_in)?;
    println!(
        "{}",
        serde_json::to_string(&report).map_err(|e| e.to_string())?
    );
    Ok(())
}

/// [`Mode::open`] against [`Mode::expected`] with an unlimited budget (untimed checks).
fn open_unlimited(
    mode: Mode,
    dir: &Path,
    opt_in: Option<ImmutableOptIn>,
) -> Result<Opened, String> {
    let expect = mode.expected(dir)?;
    mode.open(dir, &expect, ReadOnlyBudget::unlimited(), opt_in)
}

/// Validates a generated fixture once, so the timed runs measure clean opens:
///
/// 1. `VerifyLevel::Rebuild` through the safe heap open (`open_dir`): every 2.5
///    invariant, plus an owned rebuild of `graph.csr` from the Arrow files compared
///    byte for byte;
/// 2. the PoC mix answers identically on the heap, `arrow-rebuild` (today's direct
///    Arrow loader, always run on `v3`'s Arrow files: the reference),
///    `v3-arrow-fallback` (with `fallback`), `v2-rebuild` (with `v2`) and (only with
///    `opt_in`) mapped opens.
fn validate(
    v3: &Path,
    fallback: Option<&Path>,
    v2: Option<&Path>,
    opt_in: Option<ImmutableOptIn>,
) -> Result<Value, String> {
    let t = Instant::now();
    let mut o = Mode::HHeap.options(ReadOnlyBudget::unlimited());
    o.verify = VerifyLevel::Rebuild;
    let checked = ReadOnlySnapshot::open_dir(v3, &fixture::expect(), &o)
        .map_err(|e| format!("VerifyLevel::Rebuild open of {}: {e}", v3.display()))?;
    let rebuild_verify_ms = ms(t);
    let layout = layout_for(checked.info().nodes)?;
    drop(checked);

    let mut answers = Vec::new();
    // Today's loader first: it is the reference every other path must match.
    let mut check =
        |mode: Mode, dir: &Path, opt_in: Option<ImmutableOptIn>| -> Result<(), String> {
            let opened = open_unlimited(mode, dir, opt_in)?;
            answers.push((mode.name(), fixture::answers(opened.query(), &layout)));
            Ok(())
        };
    check(Mode::ArrowRebuild, v3, None)?;
    check(Mode::HHeap, v3, None)?;
    if opt_in.is_some() {
        check(Mode::HMap, v3, opt_in)?;
    }
    if let Some(dir) = fallback {
        check(Mode::V3ArrowFallback, dir, None)?;
    }
    if let Some(dir) = v2 {
        check(Mode::V2Rebuild, dir, None)?;
    }
    let (ref_name, want) = answers[0].clone();
    for (name, got) in &answers {
        fixture::compare_answers(&format!("{name} vs {ref_name}"), got, &want)?;
    }
    let rows: Map<String, Value> = want
        .iter()
        .map(|(name, a)| {
            let n = a["rows"].as_array().map_or(0, Vec::len);
            (name.clone(), json!(n))
        })
        .collect();
    Ok(json!({
        "verify_rebuild_open_ms": round3(rebuild_verify_ms),
        "csr_equals_arrow_rebuild": true,
        "compared": answers.iter().map(|(n, _)| *n).collect::<Vec<_>>(),
        "reference": ref_name,
        "answers_equal": true,
        "rows_per_query": rows,
    }))
}

// ---------------------------------------------------------------------------
// sample

fn cmd_sample(raw: &[String]) -> Result<(), String> {
    let args = Args::parse(
        raw,
        &["cold", "warm", "out-json", UNSAFE_FLAG],
        &["mode", "snapshot-dir"],
    )?;
    let mode = Mode::parse(args.required("mode")?)?;
    let opt_in = immutable_opt_in(&args, &[mode])?;
    let dir = args.path("snapshot-dir")?;
    let cache = Cache::from_args(&args)?;

    // The expected identity (for h-verity-trusted, the authenticated digests read from
    // meta.json; for arrow-rebuild, the snapshot id and graph version) is loaded first:
    // before the cache preparation (so a cold open finds meta.json evicted and a warm
    // one warmed only by the preparation) and outside the timer and the phase capture,
    // which see only the open call.
    let expect = mode.expected(&dir)?;
    // Cache preparation happens before the idle reading and the open timer.
    let cache_report = cache.prepare(&dir)?;
    let rss_idle = rss_now();

    let budget = ReadOnlyBudget::unlimited();
    let t = Instant::now();
    let (opened, phases) =
        open_timing::capture(|| mode.open(&dir, &expect, budget.clone(), opt_in));
    let open_ms = ms(t);
    let snap = opened?;
    let rss_after_open = rss_now();
    // Today's loader reserves nothing: no budget figure, not a zero one.
    let budget_after_open = if mode.uses_budget() {
        budget_json(&budget)
    } else {
        Value::Null
    };
    let owned_after_open = mode.uses_budget().then(|| budget.owned_in_use() as f64);
    let layout = layout_of(&snap)?;
    let query = snap.query();

    // The very first statement after the open: the 1-hop expansion.
    let first = fixture::one_hop(&layout);
    let (first_query_ms, first_rows) = timed_query(query, &first.cypher)?;
    let claim_ms = open_ms + first_query_ms;
    let rss_after_first = rss_now();

    // The section 8 query mix, exactly: 1-hop, 2-hop distinct, shortestPath, filtered
    // 2-hop aggregation. Nothing else runs between the first query and `after_mix`.
    let mix = fixture::query_mix(&layout);
    let mix_names: Vec<&str> = mix.iter().map(|q| q.name).collect();
    let mut mix_queries = Map::new();
    let mut mix_ms = 0.0;
    for q in &mix {
        let (elapsed, rows) = timed_query(query, &q.cypher)?;
        mix_ms += elapsed;
        mix_queries.insert(q.name.into(), json!({"ms": round3(elapsed), "rows": rows}));
    }
    let rss_after_mix = rss_now();

    let (prop_agg_ms, _) = timed_query(query, &fixture::prop_agg().cypher)?;
    let rss_after_prop_agg = rss_now();

    let arrow_bytes = file_len(&dir, "nodes.arrow") + file_len(&dir, "edges.arrow");
    let arrow = (arrow_bytes > 0).then_some(arrow_bytes as f64);
    let anon_growth = delta_kib(rss_after_open.rss_anon_kib, rss_idle.rss_anon_kib)
        .map(|kib| kib as f64 * 1024.0);

    let kind = snap.kind_label();
    // `open_timing` phases exist only for the ReadOnlySnapshot opens; today's loader
    // reports its own split instead.
    let (open_phases, direct_phases) = match snap.direct_phases() {
        Some(direct) => (Value::Null, direct.clone()),
        None => (phases_json(&phases), Value::Null),
    };
    let line = json!({
        "mode": mode.name(),
        "api": mode.api(),
        "snapshot_dir": dir,
        "snapshot_id": snap.snapshot_id(),
        "cache": cache_report,
        "open_kind": kind,
        "nodes": snap.nodes(),
        "edges": snap.edges(),
        "mapped_bytes": snap.mapped_bytes(),
        "resident_bytes": snap.resident_bytes(),
        "uses_budget": mode.uses_budget(),
        "budget_after_open": budget_after_open,
        "open_ms": round3(open_ms),
        "open_phases_ms": open_phases,
        "direct_arrow_phases_ms": direct_phases,
        "first_query_name": first.name,
        "first_query_ms": round3(first_query_ms),
        "first_query_rows": first_rows,
        "claim_ms": round3(claim_ms),
        "query_mix": mix_names,
        "query_mix_ms": round3(mix_ms),
        "query_mix_queries": mix_queries,
        "prop_agg_ms": round3(prop_agg_ms),
        "arrow_bytes": arrow_bytes,
        "owned_factors": {
            "rss_anon_over_arrow": ratio(anon_growth, arrow),
            "budget_owned_over_arrow": ratio(owned_after_open, arrow),
        },
        "legacy_admission_factor": budget.legacy_admission_factor(),
        "rss": {
            "idle": rss_idle.to_json(),
            "after_open": rss_after_open.to_json(),
            "after_first_query": rss_after_first.to_json(),
            "after_mix": rss_after_mix.to_json(),
            "after_prop_agg": rss_after_prop_agg.to_json(),
        },
        "derived": {
            "open_rss_delta_kib": delta_kib(rss_after_open.vm_rss_kib, rss_idle.vm_rss_kib),
            "open_rss_anon_delta_kib":
                delta_kib(rss_after_open.rss_anon_kib, rss_idle.rss_anon_kib),
            "open_rss_file_delta_kib":
                delta_kib(rss_after_open.rss_file_kib, rss_idle.rss_file_kib),
            "prop_agg_anon_delta_kib":
                delta_kib(rss_after_prop_agg.rss_anon_kib, rss_after_mix.rss_anon_kib),
        },
        "measurement": measurement_notes(),
    });
    println!(
        "{}",
        serde_json::to_string(&line).map_err(|e| e.to_string())?
    );
    if !args.has("out-json") {
        eprintln!(
            "{}: open {open_ms:.2} ms ({}), first query (one_hop) {first_query_ms:.2} ms, \
             claim {claim_ms:.2} ms, mix {mix_ms:.2} ms, prop agg {prop_agg_ms:.2} ms, \
             RSS after open {} KiB",
            mode.name(),
            kind,
            rss_after_open
                .vm_rss_kib
                .map_or_else(|| "?".to_string(), |v| v.to_string()),
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// reload

/// Runs `cmd` and parses the last non-empty stdout line as JSON.
fn spawn_json(mut cmd: Command, what: &str) -> Result<Value, String> {
    let out = cmd.output().map_err(|e| format!("spawn {what}: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "{what} failed ({}): {}",
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        ));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let line = stdout
        .lines()
        .rev()
        .find(|l| !l.trim().is_empty())
        .ok_or_else(|| format!("{what} printed nothing"))?;
    serde_json::from_str(line).map_err(|e| format!("{what} printed bad JSON: {e}"))
}

fn cmd_reload(raw: &[String]) -> Result<(), String> {
    let args = Args::parse(
        raw,
        &["cold", "warm", UNSAFE_FLAG],
        &["mode", "dir-a", "dir-b", "iters"],
    )?;
    let mode = Mode::parse(args.required("mode")?)?;
    let opt_in = immutable_opt_in(&args, &[mode])?;
    let dir_a = args.path("dir-a")?;
    let dir_b = args.path("dir-b")?;
    let iters = args.positive("iters", DEFAULT_ITERS)?;
    let cache = Cache::from_args(&args)?;
    let exe = std::env::current_exe().map_err(|e| format!("current_exe: {e}"))?;

    // One fresh process per iteration: no page-cache bookkeeping, allocator state or
    // RSS of one reload carries into the next.
    let mut runs = Vec::with_capacity(iters);
    for i in 0..iters {
        eprintln!("reload {}/{iters}: {}", i + 1, mode.name());
        let mut cmd = Command::new(&exe);
        cmd.arg("reload-once")
            .arg("--mode")
            .arg(mode.name())
            .arg("--dir-a")
            .arg(&dir_a)
            .arg("--dir-b")
            .arg(&dir_b);
        if let Some(flag) = cache.flag() {
            cmd.arg(flag);
        }
        if opt_in.is_some() {
            cmd.arg(format!("--{UNSAFE_FLAG}"));
        }
        runs.push(spawn_json(cmd, &format!("reload-once {}", i + 1))?);
    }

    let mut phases = Map::new();
    for phase in RELOAD_PHASES {
        let mut rss = Map::new();
        for field in RSS_FIELDS {
            rss.insert(
                field.into(),
                memory_stats(&collect(&runs, &["phases", phase, "rss", field])),
            );
        }
        let mut budget = Map::new();
        for field in ["mapped", "owned", "reserved_bytes"] {
            budget.insert(
                field.into(),
                memory_stats(&collect(&runs, &["phases", phase, "budget", field])),
            );
        }
        phases.insert(
            phase.into(),
            json!({"rss_kib": rss, "budget_bytes": budget}),
        );
    }
    // Null for arrow-rebuild: today's loader holds no budget reservation.
    let all_released = if mode.uses_budget() {
        Value::Bool(
            runs.iter()
                .all(|r| r["old_reservation_released"].as_bool() == Some(true)),
        )
    } else {
        Value::Null
    };
    let summary = json!({
        "mode": mode.name(),
        "api": mode.api(),
        "dir_a": dir_a,
        "dir_b": dir_b,
        "snapshot_a": runs.first().map(|r| r["snapshot_a"].clone()),
        "snapshot_b": runs.first().map(|r| r["snapshot_b"].clone()),
        "iters": iters,
        "isolation": "one reload-once subprocess per iteration",
        "cache": runs.first().map(|r| r["cache_b"]["state"].clone()),
        "open_a_ms": latency_stats(&collect(&runs, &["open_a_ms"])),
        "open_b_ms": latency_stats(&collect(&runs, &["open_b_ms"])),
        "first_query_b_ms": latency_stats(&collect(&runs, &["first_query_b_ms"])),
        "swap_us": latency_stats(&collect(&runs, &["swap_us"])),
        "in_flight_query_ms": latency_stats(&collect(&runs, &["in_flight_query_ms"])),
        "phases": phases,
        "old_reservation_released_every_iteration": all_released,
        "budget_note": "reserved_bytes = ReadOnlyBudget::mapped_in_use() + owned_in_use()",
        "measurement": measurement_notes(),
    });
    println!(
        "{}",
        serde_json::to_string(&summary).map_err(|e| e.to_string())?
    );
    Ok(())
}

fn poisoned<T>(_: T) -> String {
    "snapshot slot poisoned".to_string()
}

/// One isolated hot reload: open A and serve it from an `RwLock<Arc<_>>` slot, hold
/// it as an in-flight query would, open B, swap it in, finish the in-flight query on
/// A and drop A's last `Arc`. RSS and budget reservations are recorded before B is
/// opened, while both are alive, and after A is drained.
fn cmd_reload_once(raw: &[String]) -> Result<(), String> {
    let args = Args::parse(
        raw,
        &["cold", "warm", UNSAFE_FLAG],
        &["mode", "dir-a", "dir-b"],
    )?;
    let mode = Mode::parse(args.required("mode")?)?;
    let opt_in = immutable_opt_in(&args, &[mode])?;
    let dir_a = args.path("dir-a")?;
    let dir_b = args.path("dir-b")?;
    let cache = Cache::from_args(&args)?;

    // Both expected identities are loaded before any cache preparation or timer (see
    // `Mode::expected`).
    let expect_a = mode.expected(&dir_a)?;
    let expect_b = mode.expected(&dir_b)?;
    let budget = ReadOnlyBudget::unlimited();
    let t = Instant::now();
    let first = mode.open(&dir_a, &expect_a, budget.clone(), opt_in)?;
    let open_a_ms = ms(t);
    let layout = layout_of(&first)?;
    let probe = fixture::one_hop(&layout).cypher;
    timed_query(first.query(), &probe)?;
    let snapshot_a = first.snapshot_id().to_string();
    let slot = RwLock::new(Arc::new(first));

    // A query in flight holds the current snapshot across the swap.
    let in_flight = slot.read().map_err(poisoned)?.clone();
    let cache_b = cache.prepare(&dir_b)?;
    let before_open_b = reload_phase(&budget);

    let t = Instant::now();
    let next = Arc::new(mode.open(&dir_b, &expect_b, budget.clone(), opt_in)?);
    let open_b_ms = ms(t);
    let snapshot_b = next.snapshot_id().to_string();
    if snapshot_b == snapshot_a {
        return Err(format!(
            "--dir-a and --dir-b hold the same snapshot ({snapshot_a}); a reload needs two \
             distinct snapshots (generate writes v3/<a> and v3-b/<b>)"
        ));
    }
    let (first_query_b_ms, _) = timed_query(next.query(), &probe)?;

    let t = Instant::now();
    *slot.write().map_err(poisoned)? = next;
    let swap_us = t.elapsed().as_secs_f64() * 1e6;

    // Old (held by the in-flight query) and new (in the slot) are both alive.
    let coexisting = reload_phase(&budget);

    // The in-flight query finishes on the old snapshot, then drops its last `Arc`:
    // its reservation is released and its files unmapped or freed.
    let (in_flight_query_ms, _) = timed_query(in_flight.query(), &probe)?;
    if Arc::strong_count(&in_flight) != 1 {
        return Err("the in-flight handle is not the last reference to snapshot A".into());
    }
    drop(in_flight);
    let after_drain = reload_phase(&budget);

    let reserved = |v: &Value| v["budget"]["reserved_bytes"].as_u64().unwrap_or(0);
    // While both were alive the budget held A + B; after the drain it must hold B only.
    // Today's loader reserves nothing, so there is nothing to check (null).
    let new_share = reserved(&coexisting).checked_sub(reserved(&before_open_b));
    let old_released = if mode.uses_budget() {
        Value::Bool(new_share == Some(reserved(&after_drain)))
    } else {
        Value::Null
    };

    let line = json!({
        "mode": mode.name(),
        "dir_a": dir_a,
        "dir_b": dir_b,
        "snapshot_a": snapshot_a,
        "snapshot_b": snapshot_b,
        "cache_b": cache_b,
        "open_a_ms": round3(open_a_ms),
        "open_b_ms": round3(open_b_ms),
        "first_query_b_ms": round3(first_query_b_ms),
        "swap_us": round3(swap_us),
        "in_flight_query_ms": round3(in_flight_query_ms),
        "phases": {
            "before_open_b": before_open_b,
            "coexisting": coexisting,
            "after_drain": after_drain,
        },
        "old_reservation_released": old_released,
    });
    println!(
        "{}",
        serde_json::to_string(&line).map_err(|e| e.to_string())?
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// run

fn spawn_sample(
    exe: &Path,
    mode: Mode,
    dir: &Path,
    cache: Cache,
    opt_in: Option<ImmutableOptIn>,
) -> Result<Value, String> {
    let mut cmd = Command::new(exe);
    cmd.arg("sample")
        .arg("--mode")
        .arg(mode.name())
        .arg("--snapshot-dir")
        .arg(dir)
        .arg("--out-json");
    if let Some(flag) = cache.flag() {
        cmd.arg(flag);
    }
    if mode == Mode::HMap && opt_in.is_some() {
        cmd.arg(format!("--{UNSAFE_FLAG}"));
    }
    spawn_json(cmd, &format!("sample {}", mode.name()))
}

fn cmd_run(raw: &[String]) -> Result<(), String> {
    let args = Args::parse(
        raw,
        &["cold", "warm", UNSAFE_FLAG],
        &["snapshot-dir", "fallback-dir", "v2-dir", "samples", "modes"],
    )?;
    let v3 = args.path("snapshot-dir")?;
    let fallback = args.opt_path("fallback-dir");
    let v2 = args.opt_path("v2-dir");
    let samples = args.positive("samples", DEFAULT_SAMPLES)?;
    let modes = Mode::parse_list(args.get("modes").unwrap_or(DEFAULT_MODES))?;
    let opt_in = immutable_opt_in(&args, &modes)?;
    let mut caches = Vec::new();
    if args.has("cold") {
        caches.push(Cache::Cold);
    }
    if args.has("warm") || caches.is_empty() {
        caches.push(Cache::Warm);
    }
    let exe = std::env::current_exe().map_err(|e| format!("current_exe: {e}"))?;

    let mut skipped = Vec::new();
    let mut plan = Vec::new();
    for &mode in &modes {
        let dir = match mode.dir_option() {
            "fallback-dir" => fallback.clone(),
            "v2-dir" => v2.clone(),
            _ => Some(v3.clone()),
        };
        match dir {
            Some(dir) => plan.push((mode, dir)),
            None => skipped.push(format!("{}: no --{} given", mode.name(), mode.dir_option())),
        }
    }
    if plan.is_empty() {
        let requested: Vec<&str> = modes.iter().map(|m| m.name()).collect();
        return Err(format!(
            "nothing to run: every requested mode ({}) was skipped: {}",
            requested.join(","),
            skipped.join("; ")
        ));
    }
    if !plan.iter().any(|(mode, _)| *mode == Mode::ArrowRebuild) {
        skipped.push(format!(
            "acceptance ratios: {} (A, today's Arrow loader) not in --modes",
            Mode::ArrowRebuild.name()
        ));
    }

    // Interleaved, so drift (thermal, background load) spreads over every mode. Each
    // sample prepares its own cache state (cold: fadvise; warm: full sequential read).
    let mut results: BTreeMap<(usize, Cache), Vec<Value>> = BTreeMap::new();
    for i in 0..samples {
        for &cache in &caches {
            for (idx, (mode, dir)) in plan.iter().enumerate() {
                eprintln!("sample {}/{samples}: {} ({cache:?})", i + 1, mode.name());
                let sample = spawn_sample(&exe, *mode, dir, cache, opt_in)?;
                results.entry((idx, cache)).or_default().push(sample);
            }
        }
    }

    let mut rows = Vec::new();
    let mut table = String::from(
        "| mode | cache | n | open kind | open p50 | open p95 | open max | 1-hop first p50 \
         | claim p50 | claim p95 | claim max | mix p50 | prop agg p50 | VmRSS open p50 \
         | RssAnon open p50 | RssFile open p50 | VmHWM max | open ΔRSS p50 \
         | prop agg ΔAnon p50 |\n\
         |---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n",
    );
    let mut phase_table = String::from("| mode | cache |");
    for phase in OpenPhase::ALL {
        phase_table.push_str(&format!(" {} |", phase.name()));
    }
    phase_table.push_str(" phases total | open_ms |\n|---|---|");
    for _ in 0..OpenPhase::ALL.len() + 2 {
        phase_table.push_str("---|");
    }
    phase_table.push('\n');
    for ((idx, cache), samples) in &results {
        let (mode, dir) = &plan[*idx];
        let fadvised = samples
            .iter()
            .all(|s| s["cache"]["fadvise_dontneed_applied"].as_bool() == Some(true));
        let cache_label = match (cache, fadvised) {
            (Cache::Cold, true) => "cold (fadvise DONTNEED, advisory)",
            (Cache::Cold, false) => "cold (not applied)",
            (Cache::Warm, _) => "warm (sequential read)",
            (Cache::AsIs, _) => "as-is",
        };
        let mut latency = Map::new();
        for key in [
            "open_ms",
            "first_query_ms",
            "claim_ms",
            "query_mix_ms",
            "prop_agg_ms",
        ] {
            latency.insert(key.into(), latency_stats(&collect(samples, &[key])));
        }
        let mut per_query = Map::new();
        if let Some(names) = samples
            .first()
            .and_then(|s| s["query_mix_queries"].as_object())
        {
            for name in names.keys() {
                let path = ["query_mix_queries", name.as_str(), "ms"];
                per_query.insert(name.clone(), latency_stats(&collect(samples, &path)));
            }
        }
        let mut phases = Map::new();
        let phase_names = OpenPhase::ALL.map(OpenPhase::name);
        for name in phase_names.into_iter().chain(["total"]) {
            phases.insert(
                name.into(),
                latency_stats(&collect(samples, &["open_phases_ms", name])),
            );
        }
        // arrow-rebuild (A) only: today's loader's own split (no open_timing phases).
        let direct_phases = if *mode == Mode::ArrowRebuild {
            let mut split = Map::new();
            for name in DIRECT_PHASES {
                split.insert(
                    name.into(),
                    latency_stats(&collect(samples, &["direct_arrow_phases_ms", name])),
                );
            }
            Value::Object(split)
        } else {
            Value::Null
        };
        let mut factors = Map::new();
        for key in SAMPLE_FACTORS {
            factors.insert(
                key.into(),
                ratio_stats(&collect(samples, &["owned_factors", key])),
            );
        }
        let mut rss = Map::new();
        for phase in SAMPLE_PHASES {
            let mut fields = Map::new();
            for field in RSS_FIELDS {
                fields.insert(
                    field.into(),
                    memory_stats(&collect(samples, &["rss", phase, field])),
                );
            }
            rss.insert(phase.into(), Value::Object(fields));
        }
        let mut derived = Map::new();
        for key in SAMPLE_DERIVED {
            derived.insert(
                key.into(),
                memory_stats(&collect(samples, &["derived", key])),
            );
        }
        let kind = samples
            .first()
            .and_then(|s| s["open_kind"].as_str())
            .unwrap_or("?")
            .to_string();
        let open = &latency["open_ms"];
        let first = &latency["first_query_ms"];
        let claim = &latency["claim_ms"];
        table.push_str(&format!(
            "| {} | {cache_label} | {} | {kind} | {} | {} | {} | {} | {} | {} | {} | {} | {} \
             | {} | {} | {} | {} | {} | {} |\n",
            mode.name(),
            samples.len(),
            fmt_ms(&open["p50"]),
            fmt_ms(&open["p95"]),
            fmt_ms(&open["max"]),
            fmt_ms(&first["p50"]),
            fmt_ms(&claim["p50"]),
            fmt_ms(&claim["p95"]),
            fmt_ms(&claim["max"]),
            fmt_ms(&latency["query_mix_ms"]["p50"]),
            fmt_ms(&latency["prop_agg_ms"]["p50"]),
            fmt_mib(&rss["after_open"]["vm_rss_kib"]["p50"]),
            fmt_mib(&rss["after_open"]["rss_anon_kib"]["p50"]),
            fmt_mib(&rss["after_open"]["rss_file_kib"]["p50"]),
            fmt_mib(&rss["after_prop_agg"]["vm_hwm_kib"]["max"]),
            fmt_mib(&derived["open_rss_delta_kib"]["p50"]),
            fmt_mib(&derived["prop_agg_anon_delta_kib"]["p50"]),
        ));
        phase_table.push_str(&format!("| {} | {cache_label} |", mode.name()));
        for name in phase_names {
            phase_table.push_str(&format!(" {} |", fmt_ms(&phases[name]["p50"])));
        }
        phase_table.push_str(&format!(
            " {} | {} |\n",
            fmt_ms(&phases["total"]["p50"]),
            fmt_ms(&open["p50"])
        ));
        rows.push(json!({
            "mode": mode.name(),
            "api": mode.api(),
            "dir": dir,
            "cache": cache_label,
            "open_kind": kind,
            "samples": samples.len(),
            "first_query_name": "one_hop",
            "query_mix": samples.first().map(|s| s["query_mix"].clone()),
            "latency_ms": latency,
            "query_mix_queries_ms": per_query,
            "open_phases_ms": phases,
            "direct_arrow_phases_ms": direct_phases,
            "owned_factors": factors,
            "arrow_bytes": samples.first().map(|s| s["arrow_bytes"].clone()),
            "rss_kib": rss,
            "derived_kib": derived,
        }));
    }

    // legacy_owned_factor: the v2-rebuild (legacy owned) open's owned memory over its
    // Arrow bytes, beside the soft-admission heuristic it is checked against, and its
    // RssAnon growth over the heap (H) open's in the same cache state.
    let legacy: Vec<Value> = rows
        .iter()
        .filter(|r| r["mode"] == Mode::V2Rebuild.name())
        .map(|r| {
            let h_heap = rows
                .iter()
                .find(|h| h["mode"] == Mode::HHeap.name() && h["cache"] == r["cache"]);
            json!({
                "cache": r["cache"],
                "samples": r["samples"],
                "rss_anon_over_arrow_p50": r["owned_factors"]["rss_anon_over_arrow"]["p50"],
                "budget_owned_over_arrow_p50":
                    r["owned_factors"]["budget_owned_over_arrow"]["p50"],
                "rss_anon_growth_over_h_heap_p50":
                    ratio(anon_growth_p50(r), h_heap.and_then(anon_growth_p50)),
            })
        })
        .collect();
    let legacy_admission_factor = ReadOnlyBudget::unlimited().legacy_admission_factor();
    let mut legacy_table = String::from(
        "| cache | n | RssAnon / Arrow p50 | budget owned / Arrow p50 \
         | admission factor | RssAnon growth vs h-heap p50 |\n|---|---|---|---|---|---|\n",
    );
    for row in &legacy {
        legacy_table.push_str(&format!(
            "| {} | {} | {} | {} | {legacy_admission_factor} | {} |\n",
            row["cache"].as_str().unwrap_or("?"),
            row["samples"],
            fmt_ratio(&row["rss_anon_over_arrow_p50"]),
            fmt_ratio(&row["budget_owned_over_arrow_p50"]),
            fmt_ratio(&row["rss_anon_growth_over_h_heap_p50"]),
        ));
    }

    // Acceptance: every mode's open and claim p50 over (A), today's direct Arrow loader
    // (`arrow-rebuild`), in the same cache state. `v3-arrow-fallback` is one of the
    // numerators, never the denominator.
    let p50_of = |row: &Value, key: &str| at(row, &["latency_ms", key, "p50"]).as_f64();
    let mut acceptance = Vec::new();
    let mut acceptance_table = String::from(
        "| mode | cache | open p50 | A open p50 | open / A | claim p50 | A claim p50 \
         | claim / A |\n|---|---|---|---|---|---|---|---|\n",
    );
    let mut direct_table = String::from("| cache | n |");
    for name in DIRECT_PHASES {
        direct_table.push_str(&format!(" {name} |"));
    }
    direct_table.push_str(" open_ms |\n|---|---|");
    for _ in 0..DIRECT_PHASES.len() + 1 {
        direct_table.push_str("---|");
    }
    direct_table.push('\n');
    for a in rows
        .iter()
        .filter(|r| r["mode"] == Mode::ArrowRebuild.name())
    {
        direct_table.push_str(&format!(
            "| {} | {} |",
            a["cache"].as_str().unwrap_or("?"),
            a["samples"]
        ));
        for name in DIRECT_PHASES {
            direct_table.push_str(&format!(
                " {} |",
                fmt_ms(&a["direct_arrow_phases_ms"][name]["p50"])
            ));
        }
        direct_table.push_str(&format!(
            " {} |\n",
            fmt_ms(&a["latency_ms"]["open_ms"]["p50"])
        ));
    }
    for r in &rows {
        let Some(a) = rows
            .iter()
            .find(|a| a["mode"] == Mode::ArrowRebuild.name() && a["cache"] == r["cache"])
        else {
            continue;
        };
        let open_ratio = ratio(p50_of(r, "open_ms"), p50_of(a, "open_ms"));
        let claim_ratio = ratio(p50_of(r, "claim_ms"), p50_of(a, "claim_ms"));
        acceptance_table.push_str(&format!(
            "| {} | {} | {} | {} | {} | {} | {} | {} |\n",
            r["mode"].as_str().unwrap_or("?"),
            r["cache"].as_str().unwrap_or("?"),
            fmt_ms(&r["latency_ms"]["open_ms"]["p50"]),
            fmt_ms(&a["latency_ms"]["open_ms"]["p50"]),
            fmt_ratio(&open_ratio),
            fmt_ms(&r["latency_ms"]["claim_ms"]["p50"]),
            fmt_ms(&a["latency_ms"]["claim_ms"]["p50"]),
            fmt_ratio(&claim_ratio),
        ));
        acceptance.push(json!({
            "mode": r["mode"],
            "cache": r["cache"],
            "open_p50_ms": p50_of(r, "open_ms"),
            "baseline_open_p50_ms": p50_of(a, "open_ms"),
            "open_p50_over_baseline": open_ratio,
            "claim_p50_ms": p50_of(r, "claim_ms"),
            "baseline_claim_p50_ms": p50_of(a, "claim_ms"),
            "claim_p50_over_baseline": claim_ratio,
        }));
    }

    println!("## csr_open_bench: {samples} samples per mode and cache state\n");
    println!(
        "Latencies in ms (nearest-rank percentiles); memory in MiB. The first query is \
         `one_hop`, run right after the open; claim = open + first query.\n"
    );
    print!("{table}");
    let mix: Vec<&str> = rows
        .first()
        .and_then(|r| r["query_mix"].as_array())
        .map(|names| names.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default();
    println!(
        "\nmix = {} (the point lookup is not timed)\n\n\
         ### Open phases (p50 ms, ehgraph_store::open_timing)\n",
        mix.join(" + ")
    );
    print!("{phase_table}");
    println!(
        "\n(arrow-rebuild has no open_timing phases: it is today's loader, split below.)\n\n\
         ### Acceptance vs (A) = arrow-rebuild, today's direct Arrow loader (p50 ms)\n"
    );
    if acceptance.is_empty() {
        println!("not measured: arrow-rebuild was not run");
    } else {
        print!("{acceptance_table}");
        println!(
            "\n#### arrow-rebuild (A) load phases (p50 ms: fs::read, ipc_to_*, \
             MaterializedGraph::from_elements, SessionGraph::from_materialized)\n"
        );
        print!("{direct_table}");
    }
    println!("\n### legacy_owned_factor (v2-rebuild owned memory / Arrow bytes)\n");
    if legacy.is_empty() {
        println!("not measured: v2-rebuild was not run");
    } else {
        print!("{legacy_table}");
    }
    for note in &skipped {
        println!("\n- skipped {note}");
    }
    let summary = json!({
        "snapshot_dir": v3,
        "samples": samples,
        "os": std::env::consts::OS,
        "arch": std::env::consts::ARCH,
        "h_map_opt_in": opt_in.is_some(),
        "skipped": skipped,
        "measurement": measurement_notes(),
        "acceptance": {
            "baseline_mode": Mode::ArrowRebuild.name(),
            "baseline": Mode::ArrowRebuild.api(),
            "per_mode_and_cache": acceptance,
        },
        "legacy_owned_factor": {
            "legacy_admission_factor": legacy_admission_factor,
            "per_cache": legacy,
        },
        "results": rows,
    });
    println!(
        "\n```json\n{}\n```",
        serde_json::to_string_pretty(&summary).map_err(|e| e.to_string())?
    );
    Ok(())
}
