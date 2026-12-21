//! Opt-in, per-thread phase timings of a read-only snapshot open (benchmarks only).
//!
//! [`capture`] runs a closure with a recorder installed on the calling thread. The open
//! path of [`crate::SnapshotFiles`] marks where each [`OpenPhase`] begins, and every
//! instant between the start and the end of the capture is attributed to exactly one
//! phase (the one running at that instant), so the phases sum to the captured total.
//! Work the open does on other threads is attributed to the phase that waits for it.
//!
//! Without a recorder, a mark is one thread-local read: no clock is read and nothing is
//! allocated. Not a stable API: the phases follow the open's steps and change with
//! them.

use std::cell::RefCell;
use std::time::{Duration, Instant};

/// One phase of a read-only open, in the order the open runs them. Phases a given open
/// does not run (a mapped open reads no heap image, a v2 open has no `graph.csr`) stay
/// at zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OpenPhase {
    /// From the start of the capture to the `meta.json` read: argument checks, the
    /// directory identity (canonical name, restore marker, `graph.csr` presence) and,
    /// in data-dir mode, the manifest selection.
    Identity,
    /// `meta.json`: admission, budgeted decode and the identity/binding checks on it.
    Meta,
    /// File opens and sizes, the `graph.csr` header and section table (both CRC-checked),
    /// the Arrow trailers, the integrity profile and the budget reservation (steps 4-5).
    Header,
    /// Reading the three files into heap images (`Integrity::Hash` without a mapping).
    Read,
    /// The fs-verity digests of the actual bytes (computed or measured) and their
    /// comparison with `meta.json`, `expect.digests` and the `graph.csr` header (step 6).
    Digest,
    /// The per-section CRC-32 of `graph.csr` (step 7).
    Crc,
    /// The Arrow structure parse of `nodes.arrow` and `edges.arrow` (step 7).
    ArrowStructure,
    /// Mapped opens below `VerifyLevel::Structural`: reading the Full columns by `pread`
    /// so the kernel verifies those pages before anything is mapped (step 7).
    PageVerify,
    /// Mapping or adopting the bytes, the header/row-count binding to `meta.json` and
    /// the CSR view construction (steps 8-9).
    MapBind,
    /// The `VerifyLevel::Full` graph invariants (step 10).
    Invariants,
    /// `VerifyLevel::Rebuild` only: the owned rebuild of `graph.csr` compared byte for
    /// byte (step 10).
    RebuildCompare,
    /// The owned Arrow rebuild of a v2 snapshot, or of a v3 snapshot whose `graph.csr`
    /// was refused under `CsrPolicy::FallbackToArrow`.
    Rebuild,
    /// After `SnapshotFiles` returned: whatever the caller does inside the capture
    /// (for `ReadOnlySnapshot`, the session graph and the handle).
    AfterFiles,
}

const PHASES: usize = 13;

impl OpenPhase {
    /// Every phase, in open order.
    pub const ALL: [OpenPhase; PHASES] = [
        OpenPhase::Identity,
        OpenPhase::Meta,
        OpenPhase::Header,
        OpenPhase::Read,
        OpenPhase::Digest,
        OpenPhase::Crc,
        OpenPhase::ArrowStructure,
        OpenPhase::PageVerify,
        OpenPhase::MapBind,
        OpenPhase::Invariants,
        OpenPhase::RebuildCompare,
        OpenPhase::Rebuild,
        OpenPhase::AfterFiles,
    ];

    /// A stable snake-case name for reports.
    pub fn name(self) -> &'static str {
        match self {
            OpenPhase::Identity => "identity",
            OpenPhase::Meta => "meta",
            OpenPhase::Header => "header",
            OpenPhase::Read => "read",
            OpenPhase::Digest => "digest",
            OpenPhase::Crc => "crc",
            OpenPhase::ArrowStructure => "arrow_structure",
            OpenPhase::PageVerify => "page_verify",
            OpenPhase::MapBind => "map_bind",
            OpenPhase::Invariants => "invariants",
            OpenPhase::RebuildCompare => "rebuild_compare",
            OpenPhase::Rebuild => "rebuild",
            OpenPhase::AfterFiles => "after_files",
        }
    }

    fn index(self) -> usize {
        self as usize
    }
}

/// The time each [`OpenPhase`] took during one [`capture`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OpenPhaseTimings {
    durations: [Duration; PHASES],
}

impl OpenPhaseTimings {
    /// The time attributed to `phase`.
    pub fn get(&self, phase: OpenPhase) -> Duration {
        self.durations[phase.index()]
    }

    /// The sum of every phase: the captured total.
    pub fn total(&self) -> Duration {
        self.durations.iter().sum()
    }

    /// Every phase and its time, in open order.
    pub fn iter(&self) -> impl Iterator<Item = (OpenPhase, Duration)> + '_ {
        OpenPhase::ALL.into_iter().map(|p| (p, self.get(p)))
    }
}

struct Recorder {
    current: OpenPhase,
    since: Instant,
    timings: OpenPhaseTimings,
}

impl Recorder {
    fn switch(&mut self, next: OpenPhase) {
        let now = Instant::now();
        self.timings.durations[self.current.index()] += now.saturating_duration_since(self.since);
        self.current = next;
        self.since = now;
    }
}

thread_local! {
    static RECORDER: RefCell<Option<Recorder>> = const { RefCell::new(None) };
}

/// Puts back the recorder a [`capture`] replaced, also when its closure panics.
struct Restore(Option<Recorder>);

impl Drop for Restore {
    fn drop(&mut self) {
        let previous = self.0.take();
        let _ = RECORDER.try_with(|r| *r.borrow_mut() = previous);
    }
}

/// Runs `f` with phase recording on for this thread and returns its result with the
/// time of every phase. Recording starts in [`OpenPhase::Identity`]. A nested capture
/// records on its own; the outer one resumes afterwards, and the nested capture's time
/// counts toward the outer phase that was running when it started.
pub fn capture<R>(f: impl FnOnce() -> R) -> (R, OpenPhaseTimings) {
    let fresh = Recorder {
        current: OpenPhase::Identity,
        since: Instant::now(),
        timings: OpenPhaseTimings::default(),
    };
    let restore = Restore(RECORDER.with(|r| r.borrow_mut().replace(fresh)));
    let out = f();
    let finished = RECORDER.with(|r| r.borrow_mut().take());
    drop(restore);
    let timings = finished
        .map(|mut rec| {
            // Closes the running phase; the target phase is never timed.
            rec.switch(OpenPhase::AfterFiles);
            rec.timings
        })
        .unwrap_or_default();
    (out, timings)
}

/// Marks the start of `phase` on this thread (a no-op without a recorder).
pub(crate) fn enter(phase: OpenPhase) {
    let _ = RECORDER.try_with(|r| {
        if let Some(rec) = r.borrow_mut().as_mut() {
            rec.switch(phase);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn phases_sum_to_the_capture_and_marks_without_a_recorder_are_ignored() {
        enter(OpenPhase::Digest);
        let ((), timings) = capture(|| {
            std::thread::sleep(Duration::from_millis(2));
            enter(OpenPhase::Crc);
            std::thread::sleep(Duration::from_millis(2));
        });
        assert!(timings.get(OpenPhase::Identity) >= Duration::from_millis(2));
        assert!(timings.get(OpenPhase::Crc) >= Duration::from_millis(2));
        assert_eq!(timings.get(OpenPhase::Digest), Duration::ZERO);
        let sum: Duration = timings.iter().map(|(_, d)| d).sum();
        assert_eq!(timings.total(), sum);
        RECORDER.with(|r| assert!(r.borrow().is_none()));
    }

    #[test]
    fn a_nested_capture_leaves_the_outer_one_running() {
        let (inner, outer) = capture(|| {
            enter(OpenPhase::Header);
            let ((), inner) = capture(|| enter(OpenPhase::Rebuild));
            enter(OpenPhase::Invariants);
            inner
        });
        assert_eq!(outer.get(OpenPhase::Rebuild), Duration::ZERO);
        let sum: Duration = outer.iter().map(|(_, d)| d).sum();
        assert_eq!(outer.total(), sum);
        assert_eq!(inner.get(OpenPhase::Header), Duration::ZERO);
        RECORDER.with(|r| assert!(r.borrow().is_none()));
    }
}
