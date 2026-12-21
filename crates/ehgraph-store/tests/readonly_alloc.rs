//! Allocation-counted budget tests of read-only opens (piece 3, 6.2/O8; codex review
//! round 2, P2-3). A counting global allocator (per thread, no extra dependency)
//! measures the live heap bytes a step really allocates, so the tests see what the
//! `ReadOnlyBudget` counters alone cannot: an uncharged copy (a deep clone of the
//! rebuilt graph, a clone of a large `Scope` during validation, serde_json scratch
//! capacity above the charged length) or bytes that outlive their reservation.
//!
//! Each test runs at the **exact** cap: the smallest `max_owned` under which the open
//! succeeds (one byte less is refused).

mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::fs;
use std::sync::Arc;

use common::*;
use ehgraph_core::ErrorCode;
use ehgraph_store::{
    Charged, CsrPolicy, ExpectedSnapshot, MetadataAdmission, OpenKind, ReadOnlyBudget,
    ReadOnlyOptions, RebuildReason, SnapshotBacking, SnapshotFiles, SnapshotSelector, VerifyLevel,
};

// ---------------------------------------------------------------------------
// The counting allocator

struct Counting;

thread_local! {
    static LIVE: Cell<i64> = const { Cell::new(0) };
    static PEAK: Cell<i64> = const { Cell::new(0) };
    /// While [`measure_uncharged`] runs: the budget watched, and the live bytes at its
    /// start.
    static WATCH: Cell<Option<(*const ReadOnlyBudget, i64)>> = const { Cell::new(None) };
    /// Largest `live - start - budget.owned_in_use()` seen at an allocation.
    static UNCHARGED: Cell<i64> = const { Cell::new(0) };
}

fn account(delta: i64) {
    // `try_with`: the allocator also runs while thread-locals are torn down.
    let _ = LIVE.try_with(|live| {
        let now = live.get() + delta;
        live.set(now);
        let _ = PEAK.try_with(|peak| {
            if now > peak.get() {
                peak.set(now);
            }
        });
        if delta > 0 {
            if let Ok(Some((budget, start))) = WATCH.try_with(Cell::get) {
                // SAFETY: `measure_uncharged` keeps the budget alive while it is set,
                // and `owned_in_use` is an atomic load (it does not allocate).
                let owned = unsafe { &*budget }.owned_in_use() as i64;
                let _ = UNCHARGED.try_with(|u| u.set(u.get().max(now - start - owned)));
            }
        }
    });
}

// SAFETY: every call is forwarded unchanged to `System`; only counters are updated.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = System.alloc(layout);
        if !p.is_null() {
            account(layout.size() as i64);
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = System.alloc_zeroed(layout);
        if !p.is_null() {
            account(layout.size() as i64);
        }
        p
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout);
        account(-(layout.size() as i64));
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let p = System.realloc(ptr, layout, new_size);
        if !p.is_null() {
            account(new_size as i64 - layout.size() as i64);
        }
        p
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

/// Run `f` on this thread; return its value, the peak of live heap bytes above the
/// starting point while it ran, and the live bytes it left allocated.
fn measure<T>(f: impl FnOnce() -> T) -> (T, i64, i64) {
    let start = LIVE.with(Cell::get);
    PEAK.with(|p| p.set(start));
    let value = f();
    let peak = PEAK.with(Cell::get) - start;
    let left = LIVE.with(Cell::get) - start;
    (value, peak, left)
}

/// Run `f`; return its value and the most live heap bytes (above the start) that were
/// ever **not** charged to `budget` at an allocation: an uncharged copy shows up here
/// even when it fits into headroom freed earlier (so the real peak never rises above
/// the cap, as with a copy made right after the read buffer of `meta.json` is freed).
fn measure_uncharged<T>(budget: &Arc<ReadOnlyBudget>, f: impl FnOnce() -> T) -> (T, i64) {
    let start = LIVE.with(Cell::get);
    UNCHARGED.with(|u| u.set(0));
    WATCH.with(|w| w.set(Some((Arc::as_ptr(budget), start))));
    let value = f();
    WATCH.with(|w| w.set(None));
    (value, UNCHARGED.with(Cell::get))
}

/// Allocations of an open that are not snapshot data and so are not charged: paths,
/// `format!`ed labels, `Arc` headers, the `SnapshotFiles` struct itself. Far below
/// every uncharged copy these tests look for (each is >= 1 MiB).
const SLACK: i64 = 256 << 10;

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

fn capped(cap: u64) -> ReadOnlyOptions {
    ReadOnlyOptions::new(ReadOnlyBudget::new(None, Some(cap), u32::MAX))
}

// ---------------------------------------------------------------------------
// Tests

/// A detached `ArrowView`, its `SnapshotBytes` and the `CsrLayout` each keep the
/// open's bytes reserved after the `SnapshotFiles` (and every `Views`) is dropped: at
/// the exact cap a second open is refused until the last detached handle drops.
#[test]
fn detached_views_and_bytes_keep_the_reservation_at_the_exact_cap() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    let open = |o: &ReadOnlyOptions| {
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), o)
    };
    let need = min_cap(64 << 20, |cap| open(&capped(cap)).is_ok());
    let below = capped(need - 1);
    assert_eq!(
        open(&below).unwrap_err().code,
        ErrorCode::MemoryBudgetExceeded
    );
    assert_eq!(below.budget.owned_in_use(), 0);

    let o = capped(need);
    let budget = o.budget.clone();
    let (snap, uncharged) = measure_uncharged(&budget, || open(&o).unwrap());
    assert!(
        uncharged <= SLACK,
        "{uncharged} live heap bytes of the open were not charged (+{SLACK} slack)"
    );
    let held = budget.owned_in_use();
    assert!(held > 0 && held <= need);
    let (nodes, node_bytes, edge_bytes, csr) = match snap.backing() {
        SnapshotBacking::Heap(views) | SnapshotBacking::Mapped(views) => (
            views.nodes.clone(),
            views.nodes.bytes().clone(),
            views.edges.bytes().clone(),
            views.csr.clone(),
        ),
        SnapshotBacking::LegacyOwned { .. } => panic!("a v3 open is not LegacyOwned"),
    };
    for bytes in [&node_bytes, &edge_bytes, csr.bytes(), nodes.bytes()] {
        let res = bytes
            .reservation()
            .expect("opened bytes carry their reservation");
        assert!(Arc::ptr_eq(res, snap.reservation()));
    }
    drop(snap);
    // Only detached children are left: the bytes are still live, so still charged.
    assert_eq!(
        budget.owned_in_use(),
        held,
        "detached handles keep the reservation"
    );
    assert_eq!(
        open(&o).unwrap_err().code,
        ErrorCode::MemoryBudgetExceeded,
        "the cap is still in use"
    );
    assert_eq!(
        budget.owned_in_use(),
        held,
        "the refused open released its own charges"
    );
    drop(nodes);
    assert_eq!(
        budget.owned_in_use(),
        held,
        "node_bytes, edge_bytes and csr still hold it"
    );
    drop(node_bytes);
    drop(csr);
    assert_eq!(
        budget.owned_in_use(),
        held,
        "edge_bytes alone still holds it"
    );
    // The bytes are real and readable through the last handle.
    assert!(edge_bytes.bytes().ends_with(b"ARROW1"));
    drop(edge_bytes);
    assert_eq!(
        budget.owned_in_use(),
        0,
        "released with the last owner of any bytes"
    );
    drop(open(&o).unwrap());
    assert_eq!(budget.owned_in_use(), 0);
}

/// `LegacyOwned::clone` of the hard-budgeted v3 Arrow fallback (and of the v2
/// rebuild) shares the rebuilt graph: cloning allocates nothing, so the one charged
/// copy stays the only copy.
#[test]
fn legacy_owned_clones_share_the_graph_at_the_exact_cap() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    let sdir = snap_dir(dir.path(), &id);
    let mut bytes = fs::read(sdir.join("graph.csr")).unwrap();
    let (off, _) = section(&bytes, 1);
    bytes[off] ^= 0xFF;
    install_csr(Some(dir.path()), &sdir, &bytes);
    let fallback = |cap: u64| {
        let mut o = capped(cap);
        o.csr = CsrPolicy::FallbackToArrow;
        o
    };
    let open = |o: &ReadOnlyOptions| {
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), o)
    };
    let need = min_cap(64 << 20, |cap| open(&fallback(cap)).is_ok());
    assert_eq!(
        open(&fallback(need - 1)).unwrap_err().code,
        ErrorCode::MemoryBudgetExceeded
    );
    let o = fallback(need);
    let (snap, peak, _) = measure(|| open(&o).unwrap());
    assert!(matches!(
        snap.kind(),
        OpenKind::ArrowRebuild {
            reason: RebuildReason::CsrRefused(_)
        }
    ));
    assert!(
        peak <= need as i64 + SLACK,
        "the open allocated {peak} bytes, cap {need}"
    );
    drop(snap);
    let (snap, uncharged) = measure_uncharged(&o.budget, || open(&o).unwrap());
    assert!(
        uncharged <= SLACK,
        "{uncharged} live heap bytes of the fallback were not charged (+{SLACK} slack)"
    );
    let held = o.budget.owned_in_use();

    let (copy, peak, left) = measure(|| snap.backing().clone());
    assert_eq!(
        (peak, left),
        (0, 0),
        "cloning LegacyOwned allocates nothing"
    );
    match (&copy, snap.backing()) {
        (
            SnapshotBacking::LegacyOwned {
                nodes: a, edges: b, ..
            },
            SnapshotBacking::LegacyOwned {
                nodes: c, edges: d, ..
            },
        ) => {
            assert!(!a.is_empty() && !b.is_empty());
            assert!(
                Charged::ptr_eq(a, c) && Charged::ptr_eq(b, d),
                "the clone shares the rows"
            );
            assert!(Arc::ptr_eq(a.reservation(), snap.reservation()));
            assert!(Arc::ptr_eq(b.reservation(), snap.reservation()));
        }
        _ => panic!("the fallback is LegacyOwned"),
    }
    drop(snap);
    assert_eq!(
        o.budget.owned_in_use(),
        held,
        "the clone keeps the graph charged"
    );
    drop(copy);
    assert_eq!(o.budget.owned_in_use(), 0);

    // v2 (soft admission): the clone shares the rows too.
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    make_v2(dir.path(), &id);
    let soft = ReadOnlyOptions::new(ReadOnlyBudget::new(None, Some(64 << 20), 4));
    let snap = SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::LatestFull, &soft)
        .unwrap();
    let (copy, peak, left) = measure(|| snap.backing().clone());
    assert_eq!(
        (peak, left),
        (0, 0),
        "cloning the v2 LegacyOwned allocates nothing"
    );
    drop((copy, snap));
}

/// Open at the exact cap (`open` succeeds under `budget`, one byte less is refused),
/// `detach` one owner out of the open and drop everything else, then check that the
/// detached owner alone keeps the whole reservation charged (a second open at the cap
/// is refused) until it drops, and that dropping it really frees at least the live heap
/// bytes `check` returns (the budgeted data was still live, not a copy).
fn detached_owner_keeps_the_reservation<T>(
    label: &str,
    budget: &ReadOnlyBudget,
    open: impl Fn() -> Result<SnapshotFiles, ehgraph_core::EhError>,
    detach: impl FnOnce(SnapshotFiles) -> T,
    check: impl FnOnce(&T) -> i64,
) {
    assert_eq!(budget.owned_in_use(), 0, "{label}");
    let snap = open().unwrap_or_else(|err| panic!("{label}: {}", err.message));
    let held = budget.owned_in_use();
    assert!(held > 0, "{label}");
    // Detaching (a clone or a move, then dropping the rest) copies nothing.
    let (kept, peak, left) = measure(|| detach(snap));
    assert_eq!(peak, 0, "{label}: detaching allocated {peak} bytes");
    assert!(left <= 0, "{label}: detaching left {left} new bytes");
    assert_eq!(
        budget.owned_in_use(),
        held,
        "{label}: the detached owner keeps the reservation"
    );
    let err = open().expect_err("the cap is still in use");
    assert_eq!(
        err.code,
        ErrorCode::MemoryBudgetExceeded,
        "{label}: {}",
        err.message
    );
    assert_eq!(
        budget.owned_in_use(),
        held,
        "{label}: the refused open released its own charges"
    );
    let min_freed = check(&kept);
    let ((), _, freed) = measure(|| drop(kept));
    assert!(
        freed <= -min_freed,
        "{label}: dropping the detached owner freed {} bytes, expected >= {min_freed}",
        -freed
    );
    assert_eq!(
        budget.owned_in_use(),
        0,
        "{label}: released with the detached owner"
    );
    drop(open().unwrap_or_else(|err| panic!("{label}: {}", err.message)));
    assert_eq!(budget.owned_in_use(), 0, "{label}");
}

/// codex review r5, P1: a detached clone of only the `LegacyOwned` nodes, only the
/// edges, or only the metadata moved out by `into_parts` keeps the hard-budgeted v3
/// fallback's reservation charged at the exact cap until that owner drops; so does the
/// v2 rebuild's.
#[test]
fn detached_legacy_rows_and_metadata_keep_the_reservation_at_the_exact_cap() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    let sdir = snap_dir(dir.path(), &id);
    let mut bytes = fs::read(sdir.join("graph.csr")).unwrap();
    let (off, _) = section(&bytes, 1);
    bytes[off] ^= 0xFF;
    install_csr(Some(dir.path()), &sdir, &bytes);
    let fallback = |cap: u64| {
        let mut o = capped(cap);
        o.csr = CsrPolicy::FallbackToArrow;
        o
    };
    let open = |o: &ReadOnlyOptions| {
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), o)
    };
    let need = min_cap(64 << 20, |cap| open(&fallback(cap)).is_ok());
    assert_eq!(
        open(&fallback(need - 1)).unwrap_err().code,
        ErrorCode::MemoryBudgetExceeded
    );
    let o = fallback(need);
    let rows = |snap: &SnapshotFiles| match snap.backing() {
        SnapshotBacking::LegacyOwned { nodes, edges, .. } => (nodes.clone(), edges.clone()),
        _ => panic!("the fallback is LegacyOwned"),
    };
    // What dropping the last owner must free at least: the row vector's buffer.
    let node_rows = |nodes: &Charged<Vec<ehgraph_core::Node>>| {
        assert!(!nodes.is_empty());
        (nodes.len() * std::mem::size_of::<ehgraph_core::Node>()) as i64
    };
    let edge_rows = |edges: &Charged<Vec<ehgraph_core::Edge>>| {
        assert!(!edges.is_empty());
        (edges.len() * std::mem::size_of::<ehgraph_core::Edge>()) as i64
    };
    let meta_of = |id: &str| {
        let id = id.to_string();
        move |meta: &Charged<ehgraph_store::SnapshotMetaFile>| {
            assert_eq!(meta.snapshot_id, id);
            std::mem::size_of::<ehgraph_store::SnapshotMetaFile>() as i64
        }
    };
    let only_meta = |snap: SnapshotFiles| {
        let (backing, meta, reservation) = snap.into_parts();
        drop((backing, reservation));
        meta
    };

    detached_owner_keeps_the_reservation(
        "v3 fallback nodes",
        &o.budget,
        || open(&o),
        |snap| rows(&snap).0,
        node_rows,
    );
    detached_owner_keeps_the_reservation(
        "v3 fallback edges",
        &o.budget,
        || open(&o),
        |snap| rows(&snap).1,
        edge_rows,
    );
    detached_owner_keeps_the_reservation(
        "v3 fallback metadata",
        &o.budget,
        || open(&o),
        only_meta,
        meta_of(&id),
    );
    // The metadata owner a live open hands out binds the reservation too.
    detached_owner_keeps_the_reservation(
        "v3 fallback meta_owner",
        &o.budget,
        || open(&o),
        |snap| snap.meta_owner().clone(),
        meta_of(&id),
    );

    // v2 (soft admission): the same at its exact cap.
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    make_v2(dir.path(), &id);
    let soft = |cap: u64| ReadOnlyOptions::new(ReadOnlyBudget::new(None, Some(cap), 4));
    let open = |o: &ReadOnlyOptions| {
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::LatestFull, o)
    };
    let need = min_cap(64 << 20, |cap| open(&soft(cap)).is_ok());
    assert_eq!(
        open(&soft(need - 1)).unwrap_err().code,
        ErrorCode::MemoryBudgetExceeded
    );
    let o = soft(need);
    detached_owner_keeps_the_reservation(
        "v2 nodes",
        &o.budget,
        || open(&o),
        |snap| rows(&snap).0,
        node_rows,
    );
    detached_owner_keeps_the_reservation(
        "v2 edges",
        &o.budget,
        || open(&o),
        |snap| rows(&snap).1,
        edge_rows,
    );
    detached_owner_keeps_the_reservation(
        "v2 metadata",
        &o.budget,
        || open(&o),
        only_meta,
        meta_of(&id),
    );
}

/// The hard-budgeted v3 Arrow fallback charges serde_json's scratch *capacity* for each
/// `props_json`, not its length (codex review r4, P1): a valid 4 MiB property string
/// ending in an escape is copied into the scratch with one exact-size extend, then the
/// escape's push doubles the capacity to ~8 MiB, far above the fixed transient headroom
/// of the rebuild (~1.5 MiB). At the exact cap the open's real peak heap use stays
/// within the cap.
#[test]
fn v3_fallback_charges_props_scratch_capacity_at_the_exact_cap() {
    let dir = tempfile::tempdir().unwrap();
    let store = ehgraph_store::Store::open(cfg(dir.path())).unwrap();
    seed(&store);
    let big = format!("{}\n", "a".repeat(4 << 20));
    let mut node = node_input(99);
    node.props
        .insert("blob".into(), ehgraph_core::PropValue::String(big.clone()));
    write(&store, vec![node], vec![], 30);
    let id = store
        .create_snapshot(NS, &ehgraph_core::Scope::Full)
        .unwrap()
        .snapshot_id;
    drop(store);
    let sdir = snap_dir(dir.path(), &id);
    let mut bytes = fs::read(sdir.join("graph.csr")).unwrap();
    let (off, _) = section(&bytes, 1);
    bytes[off] ^= 0xFF;
    install_csr(Some(dir.path()), &sdir, &bytes);

    let fallback = |cap: u64| {
        let mut o = capped(cap);
        o.csr = CsrPolicy::FallbackToArrow;
        o
    };
    let open = |o: &ReadOnlyOptions| {
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), o)
    };
    let need = min_cap(256 << 20, |cap| open(&fallback(cap)).is_ok());
    let below = fallback(need - 1);
    let err = open(&below).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryBudgetExceeded, "{}", err.message);
    assert_eq!(below.budget.owned_in_use(), 0);

    let o = fallback(need);
    let (snap, peak, _) = measure(|| open(&o).unwrap());
    assert!(matches!(
        snap.kind(),
        OpenKind::ArrowRebuild {
            reason: RebuildReason::CsrRefused(_)
        }
    ));
    match snap.backing() {
        SnapshotBacking::LegacyOwned { nodes, .. } => {
            let n = nodes
                .iter()
                .find(|n| n.id == dev(99))
                .expect("the big node is rebuilt");
            assert_eq!(
                n.props.get("blob"),
                Some(&ehgraph_core::PropValue::String(big))
            );
        }
        _ => panic!("the fallback is LegacyOwned"),
    }
    assert!(
        peak <= need as i64 + SLACK,
        "the fallback's peak heap use {peak} exceeds the exact cap {need} (+{SLACK} slack)"
    );
    drop(snap);
    assert_eq!(o.budget.owned_in_use(), 0);
    let (snap, uncharged) = measure_uncharged(&o.budget, || open(&o).unwrap());
    assert!(
        uncharged <= SLACK,
        "{uncharged} live heap bytes of the fallback were not charged to the budget (+{SLACK} slack)"
    );
    drop(snap);
}

/// codex review r6, P2-a: `VerifyLevel::Rebuild` keeps the hard v3 budget (5.2 step 5,
/// O8). A node whose compact `props_json` (`[]` per element) decodes into a large
/// `PropValue::List` expands far beyond `legacy_admission_factor x` the Arrow size, so
/// the former up-front reservation (`factor x Arrow + graph.csr` beside the `Full`
/// needs) admitted the open while the unbudgeted legacy decoders allocated past the
/// cap. Now every allocation of the rebuild is charged first: at that former
/// reservation the open is refused with `MEMORY_BUDGET_EXCEEDED`, and at the exact cap
/// (factor 1 and the default 4) the real peak heap use stays within the cap and no
/// live byte goes uncharged.
#[test]
fn rebuild_charges_high_expansion_properties_at_the_exact_cap() {
    let dir = tempfile::tempdir().unwrap();
    let store = ehgraph_store::Store::open(cfg(dir.path())).unwrap();
    seed(&store);
    let mut node = node_input(99);
    let expand =
        ehgraph_core::PropValue::List(vec![ehgraph_core::PropValue::List(Vec::new()); 400_000]);
    node.props.insert("expand".into(), expand.clone());
    write(&store, vec![node], vec![], 30);
    let id = store
        .create_snapshot(NS, &ehgraph_core::Scope::Full)
        .unwrap()
        .snapshot_id;
    drop(store);
    let sdir = snap_dir(dir.path(), &id);
    let len = |name: &str| fs::metadata(sdir.join(name)).unwrap().len();
    let arrow = len("nodes.arrow") + len("edges.arrow");
    let csr_len = len("graph.csr");

    let with = |cap: u64, factor: u32, verify: VerifyLevel| {
        let mut o = ReadOnlyOptions::new(ReadOnlyBudget::new(None, Some(cap), factor));
        o.verify = verify;
        o
    };
    let open = |o: &ReadOnlyOptions| {
        SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), o)
    };
    let full_need = min_cap(512 << 20, |cap| {
        open(&with(cap, 1, VerifyLevel::Full)).is_ok()
    });

    for factor in [1u32, 4] {
        let label = format!("factor {factor}");
        // What the former code reserved for Rebuild, and so admitted.
        let former = full_need + u64::from(factor) * arrow + csr_len;
        let o = with(former, factor, VerifyLevel::Rebuild);
        let err = open(&o).expect_err("the expanded graph does not fit the former reservation");
        assert_eq!(
            err.code,
            ErrorCode::MemoryBudgetExceeded,
            "{label}: {}",
            err.message
        );
        assert_eq!(
            o.budget.owned_in_use(),
            0,
            "{label}: the refused open released its charges"
        );

        let need = min_cap(512 << 20, |cap| {
            open(&with(cap, factor, VerifyLevel::Rebuild)).is_ok()
        });
        assert!(
            need > former,
            "{label}: exact cap {need}, former reservation {former}"
        );
        let below = with(need - 1, factor, VerifyLevel::Rebuild);
        let err = open(&below).unwrap_err();
        assert_eq!(
            err.code,
            ErrorCode::MemoryBudgetExceeded,
            "{label}: {}",
            err.message
        );
        assert_eq!(below.budget.owned_in_use(), 0, "{label}");

        let o = with(need, factor, VerifyLevel::Rebuild);
        let (snap, peak, _) = measure(|| open(&o).unwrap());
        assert_eq!(snap.kind(), OpenKind::Heap, "{label}");
        assert!(
            peak <= need as i64 + SLACK,
            "{label}: the Rebuild open's peak heap use {peak} exceeds the exact cap {need} (+{SLACK} slack)"
        );
        match snap.backing() {
            SnapshotBacking::Heap(views) => {
                let row = views
                    .nodes
                    .find_node(&dev(99))
                    .unwrap()
                    .expect("the expanded node");
                assert_eq!(
                    views.nodes.prop(row, "expand").unwrap(),
                    Some(expand.clone()),
                    "{label}"
                );
            }
            _ => panic!("{label}: a Rebuild open keeps the Heap views"),
        }
        drop(snap);
        assert_eq!(o.budget.owned_in_use(), 0, "{label}");
        let (snap, uncharged) = measure_uncharged(&o.budget, || open(&o).unwrap());
        assert!(
            uncharged <= SLACK,
            "{label}: {uncharged} live heap bytes of the Rebuild open were not charged (+{SLACK} slack)"
        );
        drop(snap);
        assert_eq!(o.budget.owned_in_use(), 0, "{label}");
    }
}

/// A large, valid scope in `meta.json` passes the section-4 check without an
/// uncharged copy, and serde_json's scratch capacity is charged (an escaped string
/// whose scratch `Vec` doubles past its length): at the exact cap the open's real
/// peak heap use stays within the cap.
#[test]
fn a_large_valid_scope_and_escaped_scratch_stay_within_the_exact_cap() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    let sdir = snap_dir(dir.path(), &id);
    let meta_path = sdir.join("meta.json");
    let mut meta = json(&meta_path);
    // 40 000 seeds of 64 bytes (a ~3.5 MiB decoded scope: a copy would be visible),
    // plus one 600 000-byte seed ending in an escape: from a slice serde_json copies
    // it into its scratch with one exact-size extend, then the escape's push doubles
    // the capacity to ~1.2 MB.
    let mut seeds: Vec<serde_json::Value> = (0..40_000)
        .map(|i| serde_json::Value::from(format!("{i:064}")))
        .collect();
    seeds.push(serde_json::Value::from(format!(
        "{}\n",
        "a".repeat(600_000)
    )));
    meta["scope"] = serde_json::json!({ "kind": "khop", "seeds": seeds, "k": 2 });
    meta["full"] = serde_json::Value::from(false);
    fs::write(&meta_path, serde_json::to_vec(&meta).unwrap()).unwrap();
    assert!(fs::metadata(&meta_path).unwrap().len() > 3 << 20);

    let expect = ExpectedSnapshot {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    let opts = |cap: u64| {
        let mut o = capped(cap);
        o.metadata = MetadataAdmission {
            max_meta_bytes: None,
        };
        o
    };
    let open = |o: &ReadOnlyOptions| SnapshotFiles::open_dir(&sdir, &expect, o);
    let need = min_cap(256 << 20, |cap| open(&opts(cap)).is_ok());
    let below = opts(need - 1);
    let err = open(&below).unwrap_err();
    assert_eq!(err.code, ErrorCode::MemoryBudgetExceeded, "{}", err.message);
    assert_eq!(below.budget.owned_in_use(), 0);

    let o = opts(need);
    let (snap, peak, _) = measure(|| open(&o).unwrap());
    match &snap.meta().scope {
        ehgraph_core::Scope::Khop { seeds, .. } => assert_eq!(seeds.len(), 40_001),
        other => panic!("{other:?}"),
    }
    assert!(
        peak <= need as i64 + SLACK,
        "the open's peak heap use {peak} exceeds the exact cap {need} (+{SLACK} slack)"
    );
    drop(snap);
    assert_eq!(o.budget.owned_in_use(), 0);
    let (snap, uncharged) = measure_uncharged(&o.budget, || open(&o).unwrap());
    assert!(
        uncharged <= SLACK,
        "{uncharged} live heap bytes of the open were not charged (+{SLACK} slack)"
    );
    drop(snap);

    // codex review r5, P1: the metadata moved out by `into_parts`, retained alone,
    // keeps the open charged while its large scope is live.
    detached_owner_keeps_the_reservation(
        "large-scope metadata",
        &o.budget,
        || open(&o),
        |snap| {
            let (backing, meta, reservation) = snap.into_parts();
            drop((backing, reservation));
            meta
        },
        |meta| match &meta.scope {
            ehgraph_core::Scope::Khop { seeds, .. } => {
                assert_eq!(seeds.len(), 40_001);
                // The seed strings alone: 40 000 x 64 bytes + 600 001 bytes.
                40_000 * 64 + 600_001
            }
            other => panic!("{other:?}"),
        },
    );
}

// ---------------------------------------------------------------------------
// Malformed metadata: error formatting stays within the budget (codex review r3, P1)

/// An untrusted string just above a power of two, so serde_json's scratch capacity
/// (doubling) is close to its charged bound and an uncharged copy of the string (in a
/// serde error or a validation message) would show up above `SLACK` (4x smaller).
fn huge() -> String {
    "x".repeat((1 << 20) + 1000)
}

/// Longest error message any of these opens may return: the bounded text plus paths.
const MESSAGE_MAX: usize = 4 << 10;

/// A refused open at its exact cap: the smallest cap under which the decode runs to
/// its (non-budget) refusal; one byte less is a budget refusal. At that cap the
/// open's real peak heap use stays within the cap (+`SLACK`), nothing stays charged,
/// and the message is short.
fn refused_within_exact_cap(
    label: &str,
    open: impl Fn(&ReadOnlyOptions) -> Option<ehgraph_core::EhError>,
) {
    let opts = |cap: u64| {
        let mut o = capped(cap);
        o.metadata = MetadataAdmission {
            max_meta_bytes: None,
        };
        o
    };
    let refused = |cap: u64| {
        let o = opts(cap);
        let err = open(&o).unwrap_or_else(|| panic!("{label}: the malformed metadata opened"));
        assert_eq!(
            o.budget.owned_in_use(),
            0,
            "{label}: a refused open keeps no charge"
        );
        err
    };
    let need = min_cap(64 << 20, |cap| {
        refused(cap).code != ErrorCode::MemoryBudgetExceeded
    });
    assert_eq!(
        refused(need - 1).code,
        ErrorCode::MemoryBudgetExceeded,
        "{label}"
    );
    let o = opts(need);
    let (err, peak, _) = measure(|| open(&o).expect("refused"));
    assert_ne!(
        err.code,
        ErrorCode::MemoryBudgetExceeded,
        "{label}: {}",
        err.message
    );
    assert!(
        peak <= need as i64 + SLACK,
        "{label}: the refused open's peak heap use {peak} exceeds the exact cap {need} (+{SLACK} slack)"
    );
    assert!(
        err.message.len() <= MESSAGE_MAX,
        "{label}: a {}-byte message: {}",
        err.message.len(),
        &err.message[..MESSAGE_MAX]
    );
    assert_eq!(o.budget.owned_in_use(), 0, "{label}");
    // No uncharged copy either, even one that fits into headroom freed before it.
    let o = opts(need);
    let (refused, uncharged) = measure_uncharged(&o.budget, || open(&o));
    assert!(refused.is_some(), "{label}");
    assert!(
        uncharged <= SLACK,
        "{label}: {uncharged} live heap bytes were not charged to the budget (+{SLACK} slack)"
    );
}

/// `meta` serialized with `scope` replaced by the raw JSON text `scope`.
fn with_raw_scope(meta: &serde_json::Value, scope: &str) -> Vec<u8> {
    let mut m = meta.clone();
    m["scope"] = serde_json::Value::from("__RAW_SCOPE__");
    m["full"] = serde_json::Value::from(false);
    serde_json::to_string(&m)
        .unwrap()
        .replacen("\"__RAW_SCOPE__\"", scope, 1)
        .into_bytes()
}

/// Malformed `meta.json` (decoded from a slice, so unescaped strings are borrowed):
/// multi-megabyte unknown field names, scope kinds, mistyped values (also one
/// buffered before the scope's `kind` and replayed) and a top-level string are refused
/// at the exact cap without an uncharged copy of the string. So are refusals made
/// after the decode returned (bundle mode): a multi-megabyte unsupported
/// `csr.digest_alg` (the `csr` block is borrowed, not cloned) and namespace /
/// snapshot-id binding mismatches, formatted under the post-decode allowance.
#[test]
fn malformed_meta_json_errors_stay_within_the_exact_cap() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    let sdir = snap_dir(dir.path(), &id);
    let meta_path = sdir.join("meta.json");
    let good = fs::read(&meta_path).unwrap();
    let base: serde_json::Value = serde_json::from_slice(&good).unwrap();
    let long = huge();
    let set = |field: &str, value: serde_json::Value| {
        let mut m = base.clone();
        m[field] = value;
        serde_json::to_vec(&m).unwrap()
    };
    let set_csr = |field: &str, value: serde_json::Value| {
        let mut m = base.clone();
        assert!(m["csr"].is_object(), "a v3 meta.json has a csr block");
        m["csr"][field] = value;
        serde_json::to_vec(&m).unwrap()
    };
    let cases: Vec<(&str, Vec<u8>)> = vec![
        (
            "unknown borrowed field name",
            set(&long, serde_json::Value::from(1)),
        ),
        (
            "unknown escaped field name",
            set(&format!("{long}\n"), serde_json::Value::from(1)),
        ),
        (
            "borrowed scope kind",
            set("scope", serde_json::json!({ "kind": long })),
        ),
        (
            "escaped scope kind",
            set("scope", serde_json::json!({ "kind": format!("{long}\t") })),
        ),
        (
            "string for a number",
            set("nodes", serde_json::Value::from(long.clone())),
        ),
        (
            "string for a bool",
            set("full", serde_json::Value::from(long.clone())),
        ),
        (
            "string for the csr object",
            set("csr", serde_json::Value::from(long.clone())),
        ),
        (
            "string for the scope",
            set("scope", serde_json::Value::from(long.clone())),
        ),
        (
            "string for the seeds",
            with_raw_scope(
                &base,
                &format!(r#"{{"kind":"khop","seeds":"{long}","k":1}}"#),
            ),
        ),
        (
            "buffered string for k",
            with_raw_scope(
                &base,
                &format!(r#"{{"k":"{long}","seeds":[],"kind":"khop"}}"#),
            ),
        ),
        (
            "buffered string for props",
            with_raw_scope(&base, &format!(r#"{{"props":"{long}","kind":"filter"}}"#)),
        ),
        (
            "invalid namespace",
            set("namespace", serde_json::Value::from(long.clone())),
        ),
        (
            "invalid snapshot id",
            set("snapshot_id", serde_json::Value::from(long.clone())),
        ),
        (
            "top-level string",
            serde_json::to_vec(&serde_json::Value::from(long.clone())).unwrap(),
        ),
        // Decoded and checked fine, refused after the decode (its envelope released):
        // the csr block is borrowed, never cloned, and the refusal is formatted under
        // the post-decode allowance (codex review r4, P1).
        (
            "unsupported borrowed digest_alg",
            set_csr("digest_alg", serde_json::Value::from(long.clone())),
        ),
        (
            "unsupported escaped digest_alg",
            set_csr("digest_alg", serde_json::Value::from(format!("{long}\n"))),
        ),
        // Post-decode binding refusals. A meta.json namespace above 128 bytes is
        // already refused inside the decode ("invalid namespace"), so the longest one
        // that reaches the binding check is 128 bytes.
        (
            "namespace mismatch",
            set(
                "namespace",
                serde_json::Value::from(format!("n{}", "y".repeat(127))),
            ),
        ),
        (
            "snapshot id mismatch",
            set(
                "snapshot_id",
                serde_json::Value::from(format!("snap-{}-{}", base["graph_version"], u64::MAX)),
            ),
        ),
    ];
    let expect = ExpectedSnapshot {
        namespace: NS.into(),
        snapshot_id: None,
        digests: None,
    };
    for (label, bytes) in cases {
        fs::write(&meta_path, &bytes).unwrap();
        // The post-decode cases really get past the decoder to the check they target.
        let expected = if label.contains("digest_alg") {
            Some("unsupported by this build")
        } else if label.contains("mismatch") {
            Some("does not match its expected identity")
        } else {
            None
        };
        if let Some(text) = expected {
            let err = SnapshotFiles::open_dir(&sdir, &expect, &capped(256 << 20)).unwrap_err();
            assert!(
                err.message.contains(text),
                "{label}: {}",
                &err.message[..err.message.len().min(MESSAGE_MAX)]
            );
        }
        refused_within_exact_cap(label, |o| SnapshotFiles::open_dir(&sdir, &expect, o).err());
    }
    fs::write(&meta_path, &good).unwrap();
    assert!(SnapshotFiles::open_dir(&sdir, &expect, &capped(256 << 20)).is_ok());
}

/// Malformed `manifest.json` (streamed): a multi-megabyte `csr.digest_alg`, snapshot
/// id, namespace, unknown key and mistyped values are refused at the exact cap without
/// an uncharged copy of the string (validation messages quote through `shown`, the
/// damaged-entry detail is kept once, never copied into a second serde error).
#[test]
fn malformed_manifest_errors_stay_within_the_exact_cap() {
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = store_with_snapshot(dir.path());
    drop(store);
    let path = manifest_path(dir.path());
    let good = fs::read(&path).unwrap();
    let base: serde_json::Value = serde_json::from_slice(&good).unwrap();
    assert!(base["snapshots"][0]["csr"].is_object());
    let long = huge();
    let edit = |f: &dyn Fn(&mut serde_json::Value)| {
        let mut m = base.clone();
        f(&mut m);
        m
    };
    let s = || serde_json::Value::from(long.clone());
    let cases: Vec<(&str, serde_json::Value)> = vec![
        (
            "unsupported digest_alg",
            edit(&|m| m["snapshots"][0]["csr"]["digest_alg"] = s()),
        ),
        (
            "csr block below format 3",
            edit(&|m| {
                m["format"] = serde_json::Value::from(2);
                m["snapshots"][0]["snapshot_id"] = s();
            }),
        ),
        (
            "bad snapshot id",
            edit(&|m| m["snapshots"][0]["snapshot_id"] = s()),
        ),
        // Refused after the decode returned (the namespace is not validated by the
        // decoder): the binding check formats under the post-decode allowance.
        ("namespace mismatch", edit(&|m| m["namespace"] = s())),
        (
            "escaped namespace mismatch",
            edit(&|m| m["namespace"] = serde_json::Value::from(format!("{long}\n"))),
        ),
        (
            "unknown top-level key",
            edit(&|m| m[long.as_str()] = serde_json::Value::from(1)),
        ),
        (
            "unknown entry key",
            edit(&|m| m["snapshots"][0][long.as_str()] = serde_json::Value::from(1)),
        ),
        ("string for the version", edit(&|m| m["version"] = s())),
        (
            "string for an entry number",
            edit(&|m| m["snapshots"][0]["nodes"] = s()),
        ),
        ("string for an entry", edit(&|m| m["snapshots"][0] = s())),
        (
            "string for the snapshots list",
            edit(&|m| m["snapshots"] = s()),
        ),
        ("string for the parts list", edit(&|m| m["parts"] = s())),
    ];
    for (label, manifest) in cases {
        fs::write(&path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        refused_within_exact_cap(label, |o| {
            SnapshotFiles::open_in_data_dir(dir.path(), NS, SnapshotSelector::Id(id.clone()), o)
                .err()
        });
    }
    fs::write(&path, &good).unwrap();
    assert!(SnapshotFiles::open_in_data_dir(
        dir.path(),
        NS,
        SnapshotSelector::Id(id),
        &capped(256 << 20)
    )
    .is_ok());
}
