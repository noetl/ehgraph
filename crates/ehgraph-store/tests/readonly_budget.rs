//! Hard budgets of read-only opens (piece 3, 5.2 steps 0 and 5, O8/O8b): every open
//! reserves before reading or mapping; failures release; metadata admission is a
//! `MEMORY_BUDGET_EXCEEDED` refusal, never "damaged".

mod common;

use std::fs;
use std::sync::Arc;

use common::*;
use ehgraph_core::{ErrorCode, Scope};
use ehgraph_store::csr::full_scratch_bytes;
use ehgraph_store::{
    CsrPolicy, ExpectedSnapshot, LegacyAdmission, MetadataAdmission, OpenKind, ReadOnlyBudget,
    ReadOnlyOptions, RebuildReason, SnapshotBacking, SnapshotFiles, SnapshotSelector, VerifyLevel,
};

fn with_budget(budget: Arc<ReadOnlyBudget>) -> ReadOnlyOptions {
    ReadOnlyOptions::new(budget)
}

fn heap_need(dir: &std::path::Path) -> u64 {
    ["nodes.arrow", "edges.arrow", "graph.csr"]
        .iter()
        .map(|f| fs::metadata(dir.join(f)).unwrap().len().div_ceil(8) * 8)
        .sum()
}

#[test]
fn opens_reserve_before_reading_and_release_on_drop_and_failure() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    let sdir = snap_dir(dir.path(), &id);
    let budget = ReadOnlyBudget::new(None, Some(64 << 20), 4);
    let o = with_budget(budget.clone());
    let snap =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), &o)
            .unwrap();
    // Heap images are reserved rounded to 8 bytes; decoded metadata on top.
    assert!(budget.owned_in_use() >= heap_need(&sdir));
    assert_eq!(budget.owned_in_use(), snap.owned_bytes());
    let second =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), &o)
            .unwrap();
    assert_eq!(
        budget.owned_in_use(),
        snap.owned_bytes() + second.owned_bytes()
    );
    drop(snap);
    drop(second);
    assert_eq!(budget.owned_in_use(), 0, "released on last drop");

    // A cap below the heap images refuses before reading, and releases everything.
    let tight = ReadOnlyBudget::new(None, Some(heap_need(&sdir) / 2), 4);
    let err = SnapshotFiles::open_in_data_dir(
        dir.path(),
        NS,
        SnapshotSelector::Id(id.clone()),
        &with_budget(tight.clone()),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryBudgetExceeded, "{}", err.message);
    assert_eq!(tight.owned_in_use(), 0);

    // A mapped cap below the files refuses open_dir_mapped.
    let mapped = ReadOnlyBudget::new(Some(100), None, 4);
    // SAFETY: nothing writes this test's private temp directory while it is open.
    let token = unsafe { ehgraph_store::ImmutableDir::assert(&sdir) };
    let expect = ExpectedSnapshot {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    let err =
        SnapshotFiles::open_dir_mapped(token, &expect, &with_budget(mapped.clone())).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryBudgetExceeded);
    assert_eq!((mapped.mapped_in_use(), mapped.owned_in_use()), (0, 0));
}

#[test]
fn full_scratch_and_transient_buffers_are_reserved() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    let sdir = snap_dir(dir.path(), &id);
    // Find the smallest cap that opens under Full by bisection, then check that it
    // covers the heap images plus the fixed transient buffers (1 MiB+).
    let opens = |cap: u64| {
        let o = with_budget(ReadOnlyBudget::new(None, Some(cap), 4));
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), &o)
            .is_ok()
    };
    let (mut lo, mut hi) = (0u64, 64 << 20);
    while lo + 1 < hi {
        let mid = (lo + hi) / 2;
        if opens(mid) {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    assert!(
        hi >= heap_need(&sdir) + (1 << 20) + full_scratch_bytes(0),
        "minimum cap {hi}"
    );
}

#[test]
fn meta_json_admission_is_a_budget_refusal_not_damage() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    let sdir = snap_dir(dir.path(), &id);
    let len = fs::metadata(sdir.join("meta.json")).unwrap().len();
    let mut o = opts();
    o.metadata = MetadataAdmission {
        max_meta_bytes: Some(len - 1),
    };
    // Bundle mode reads meta.json without the manifest.
    let expect = ExpectedSnapshot {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    let err = SnapshotFiles::open_dir(&sdir, &expect, &o).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryBudgetExceeded, "{}", err.message);
    assert!(err.message.contains("max_meta_bytes"), "{}", err.message);
    o.metadata = MetadataAdmission {
        max_meta_bytes: None,
    };
    SnapshotFiles::open_dir(&sdir, &expect, &o).unwrap();
    // In data-dir mode the manifest entry is admitted the same way.
    o.metadata = MetadataAdmission {
        max_meta_bytes: Some(64),
    };
    let err =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id), &o).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryBudgetExceeded, "{}", err.message);
}

#[test]
fn a_large_valid_v2_manifest_opens_with_default_options() {
    // Many part entries and snapshot entries: the streaming decode keeps memory
    // independent of the manifest's size.
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    make_v2(dir.path(), &id);
    let mut manifest = json(&manifest_path(dir.path()));
    let parts = manifest["parts"].as_array_mut().unwrap();
    let template = parts[0].clone();
    for i in 0..20_000u64 {
        let mut part = template.clone();
        part["seq"] = serde_json::Value::from(10_000 + i);
        parts.push(part);
    }
    put_json(&manifest_path(dir.path()), &manifest);
    let budget = ReadOnlyBudget::new(None, Some(32 << 20), 4);
    let snap = SnapshotFiles::open_in_data_dir(
        dir.path(),
        NS,
        SnapshotSelector::LatestFull,
        &with_budget(budget.clone()),
    )
    .unwrap();
    assert!(matches!(
        snap.kind(),
        ehgraph_store::OpenKind::ArrowRebuild { .. }
    ));
    drop(snap);
    assert_eq!(budget.owned_in_use(), 0);
}

#[test]
fn legacy_admission_refuses_before_decoding_and_underreported_sizes_are_damage() {
    let dir = tempfile::tempdir().unwrap();
    let (_store, id) = store_with_snapshot(dir.path());
    make_v2(dir.path(), &id);
    let sdir = snap_dir(dir.path(), &id);
    let arrow = fs::metadata(sdir.join("nodes.arrow")).unwrap().len()
        + fs::metadata(sdir.join("edges.arrow")).unwrap().len();
    // factor x sum does not fit: refused before reading (by the heuristic admission
    // itself, not by an earlier metadata step).
    let cap = arrow * 2 + (1 << 20);
    let factor = u32::try_from(cap / arrow + 2).unwrap();
    let budget = ReadOnlyBudget::new(None, Some(cap), factor);
    let err = SnapshotFiles::open_in_data_dir(
        dir.path(),
        NS,
        SnapshotSelector::LatestFull,
        &with_budget(budget.clone()),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryBudgetExceeded, "{}", err.message);
    assert!(err.message.contains("heuristic"), "{}", err.message);
    assert_eq!(budget.owned_in_use(), 0);
    // meta.bytes below the real sizes: damaged.
    for path in [sdir.join("meta.json")] {
        let mut meta = json(&path);
        meta["bytes"] = serde_json::Value::from(arrow - 10);
        put_json(&path, &meta);
    }
    let mut manifest = json(&manifest_path(dir.path()));
    manifest["snapshots"][0]["bytes"] = serde_json::Value::from(arrow - 10);
    put_json(&manifest_path(dir.path()), &manifest);
    let err =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::LatestFull, &opts())
            .unwrap_err();
    assert!(err.message.contains("damaged"), "{}", err.message);
}

/// Smallest cap in `0..hi` under which `opens` succeeds (`opens(hi)` must hold).
fn min_cap(hi: u64, opens: impl Fn(u64) -> bool) -> u64 {
    assert!(opens(hi), "does not open under {hi}");
    let (mut lo, mut hi) = (0u64, hi);
    while lo + 1 < hi {
        let mid = (lo + hi) / 2;
        if opens(mid) {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    hi
}

/// P1-4: a clone of the backing (or of the views inside it) keeps the open's bytes
/// reserved after the `SnapshotFiles` is dropped; the last clone releases them.
#[test]
fn a_backing_clone_keeps_the_budget_reserved_until_it_drops() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    let budget = ReadOnlyBudget::new(None, Some(64 << 20), 4);
    let o = with_budget(budget.clone());

    // v3: Views (Heap here; Mapped only under fs-verity).
    let snap =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), &o)
            .unwrap();
    let held = budget.owned_in_use();
    assert!(held > 0);
    let backing = snap.backing().clone();
    assert!(Arc::ptr_eq(backing.reservation(), snap.reservation()));
    drop(snap);
    assert_eq!(
        budget.owned_in_use(),
        held,
        "the backing clone still holds the reservation"
    );
    let views = match backing.clone() {
        SnapshotBacking::Heap(views) | SnapshotBacking::Mapped(views) => views,
        SnapshotBacking::LegacyOwned { .. } => panic!("a v3 open is not LegacyOwned"),
    };
    drop(backing);
    assert_eq!(
        budget.owned_in_use(),
        held,
        "the views clone still holds the reservation"
    );
    drop(views);
    assert_eq!(
        budget.owned_in_use(),
        0,
        "released with the last views clone"
    );

    // v2: LegacyOwned.
    make_v2(dir.path(), &id);
    let snap =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::LatestFull, &o).unwrap();
    assert!(matches!(
        snap.kind(),
        OpenKind::ArrowRebuild {
            reason: RebuildReason::V2Snapshot
        }
    ));
    let held = budget.owned_in_use();
    assert!(held > 0);
    let backing = snap.backing().clone();
    assert!(matches!(
        backing,
        SnapshotBacking::LegacyOwned {
            admission: LegacyAdmission::Soft,
            ..
        }
    ));
    assert!(Arc::ptr_eq(backing.reservation(), snap.reservation()));
    drop(snap);
    assert_eq!(budget.owned_in_use(), held);
    drop(backing);
    assert_eq!(budget.owned_in_use(), 0);
}

/// Rewrite the manifest's raw text, so a token stays exactly as the edit gives it.
fn tamper_manifest(data: &std::path::Path, edit: impl Fn(&str) -> String) {
    let path = manifest_path(data);
    let text = fs::read_to_string(&path).unwrap();
    fs::write(&path, edit(&text)).unwrap();
}

/// P1-5: long tokens (escaped keys, a string `format` marker, a long version string)
/// and deep nesting inside an ignored value are bounded in the data-dir reader: an
/// admission refusal under `max_meta_bytes`, a budget refusal under a tight owned cap
/// without it, and nothing left reserved either way.
#[test]
fn long_tokens_and_deep_nesting_in_the_manifest_are_budget_refusals() {
    const CAP: u64 = 4 << 20;
    // 1 000 000 x `\u0061`: 6 000 000 raw bytes, 1 000 000 decoded.
    let long = "\\u0061".repeat(1_000_000);
    let deep = format!("{}{}", "[".repeat(5_000_000), "]".repeat(5_000_000));
    type Edit<'a> = Box<dyn Fn(&str) -> String + 'a>;
    let edits: Vec<(&str, Edit<'_>)> = vec![
        (
            "escaped key",
            Box::new(|t: &str| t.replacen('{', &format!("{{\"{long}\":1,"), 1)),
        ),
        (
            "string marker",
            Box::new(|t: &str| {
                let v: serde_json::Value = serde_json::from_str(t).unwrap();
                let f = v["format"].as_u64().unwrap();
                t.replacen(
                    &format!("\"format\":{f}"),
                    &format!("\"format\":\"{long}\""),
                    1,
                )
            }),
        ),
        (
            "version string",
            Box::new(|t: &str| {
                let v: serde_json::Value = serde_json::from_str(t).unwrap();
                let n = v["version"].as_u64().unwrap();
                t.replacen(
                    &format!("\"version\":{n}"),
                    &format!("\"version\":\"{long}\""),
                    1,
                )
            }),
        ),
        (
            "deep parts",
            Box::new(|t: &str| t.replacen("\"parts\":[", &format!("\"parts\":[{deep},"), 1)),
        ),
    ];
    for (what, edit) in &edits {
        let dir = tempfile::tempdir().unwrap();
        let (store, id) = store_with_snapshot(dir.path());
        drop(store);
        // Compact text, so the edits below can match `"key":value` exactly.
        let compact = serde_json::to_string(&json(&manifest_path(dir.path()))).unwrap();
        fs::write(manifest_path(dir.path()), &compact).unwrap();
        // The untampered manifest opens under both settings.
        let mut limited = with_budget(ReadOnlyBudget::new(None, Some(CAP), 4));
        limited.metadata = MetadataAdmission {
            max_meta_bytes: Some(64 << 10),
        };
        let mut unlimited = with_budget(ReadOnlyBudget::new(None, Some(CAP), 4));
        unlimited.metadata = MetadataAdmission {
            max_meta_bytes: None,
        };
        for o in [&limited, &unlimited] {
            SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), o)
                .unwrap();
            assert_eq!(o.budget.owned_in_use(), 0);
        }
        tamper_manifest(dir.path(), |t| edit(t));
        assert_ne!(
            fs::read_to_string(manifest_path(dir.path())).unwrap(),
            compact,
            "{what}: edit applied"
        );
        for (mode, o) in [("max_meta_bytes", &limited), ("owned cap", &unlimited)] {
            let err = SnapshotFiles::open_in_data_dir(
                dir.path(),
                NS,
                SnapshotSelector::Id(id.clone()),
                o,
            )
            .unwrap_err();
            assert_eq!(
                err.code,
                ErrorCode::MemoryBudgetExceeded,
                "{what} / {mode}: {}",
                err.message
            );
            assert_eq!(o.budget.owned_in_use(), 0, "{what} / {mode}");
        }
    }
}

/// P1-5: a valid v2 manifest larger than the owned cap opens without
/// `max_meta_bytes`: the stream holds one token at a time, not the document.
#[test]
fn a_large_valid_v2_manifest_opens_without_meta_admission_under_a_small_cap() {
    const CAP: u64 = 8 << 20;
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    make_v2(dir.path(), &id);
    let mut manifest = json(&manifest_path(dir.path()));
    let parts = manifest["parts"].as_array_mut().unwrap();
    let template = parts[0].clone();
    let each = serde_json::to_vec(&template).unwrap().len() as u64 + 8;
    for i in 0..(CAP / each + 10_000) {
        let mut part = template.clone();
        part["seq"] = serde_json::Value::from(10_000 + i);
        parts.push(part);
    }
    put_json(&manifest_path(dir.path()), &manifest);
    assert!(fs::metadata(manifest_path(dir.path())).unwrap().len() > CAP);
    let budget = ReadOnlyBudget::new(None, Some(CAP), 4);
    let mut o = with_budget(budget.clone());
    o.metadata = MetadataAdmission {
        max_meta_bytes: None,
    };
    let snap =
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::LatestFull, &o).unwrap();
    assert!(matches!(
        snap.kind(),
        OpenKind::ArrowRebuild {
            reason: RebuildReason::V2Snapshot
        }
    ));
    drop(snap);
    assert_eq!(budget.owned_in_use(), 0);
}

/// P2-2: the v3 Arrow fallback (refused `graph.csr`, `FallbackToArrow`) is hard,
/// fallible accounting, not the soft v2 admission: it opens with
/// `legacy_admission_factor = u32::MAX`, and one byte below its minimum cap is a
/// budget refusal that leaves nothing reserved.
#[test]
fn the_v3_arrow_fallback_is_hard_budgeted() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    let sdir = snap_dir(dir.path(), &id);
    let mut bytes = fs::read(sdir.join("graph.csr")).unwrap();
    let (off, _) = section(&bytes, 1);
    bytes[off] ^= 0xFF;
    install_csr(Some(dir.path()), &sdir, &bytes);
    let o = |cap: u64| {
        let mut o = with_budget(ReadOnlyBudget::new(None, Some(cap), u32::MAX));
        o.csr = CsrPolicy::FallbackToArrow;
        o
    };
    let open = |o: &ReadOnlyOptions| {
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), o)
    };
    let snap = open(&o(64 << 20)).unwrap();
    assert!(
        matches!(
            snap.kind(),
            OpenKind::ArrowRebuild {
                reason: RebuildReason::CsrRefused(_)
            }
        ),
        "{:?}",
        snap.kind()
    );
    // Hard admission, and the exact retained row charge travels with the rows.
    let SnapshotBacking::LegacyOwned {
        admission,
        rows_charged,
        ..
    } = snap.backing()
    else {
        panic!("the fallback is LegacyOwned")
    };
    assert_eq!(*admission, LegacyAdmission::Hard);
    assert!(*rows_charged > 0);
    assert!(*rows_charged <= snap.reservation().owned());
    drop(snap);
    let need = min_cap(64 << 20, |cap| open(&o(cap)).is_ok());
    let below = o(need - 1);
    let err = open(&below).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryBudgetExceeded, "{}", err.message);
    assert_eq!(below.budget.owned_in_use(), 0);
    let at = o(need);
    let snap = open(&at).unwrap();
    assert!(at.budget.owned_in_use() <= need);
    drop(snap);
    assert_eq!(at.budget.owned_in_use(), 0);
}

#[test]
fn structural_reserves_no_validation_scratch() {
    let _ = (Scope::Full, VerifyLevel::Structural);
    assert_eq!(full_scratch_bytes(0), 0);
    assert_eq!(full_scratch_bytes(64), 8);
    assert_eq!(
        full_scratch_bytes(u64::from(u32::MAX)),
        (u64::from(u32::MAX)).div_ceil(64) * 8
    );
}
