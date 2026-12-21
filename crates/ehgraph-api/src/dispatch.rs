use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{SyncSender, TrySendError};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use ehgraph_backup::{self, NamespaceCheckpoint};
use ehgraph_core::{
    now_ms, EhError, Envelope, ErrorCode, InstanceIdentity, Role, Scope, WriteRequest,
};
use ehgraph_memory::{
    Direction, NeighborQuery, NodeQuery, OpenRequest, PathQuery, SessionGraph, SessionRegistry,
    SubgraphQuery,
};
use ehgraph_store::{DeactivateRequest, Store};
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Clone, Debug)]
pub struct Caller {
    pub principal: String,
    pub read_all: bool,
    pub write_all: bool,
    pub read: BTreeSet<String>,
    pub write: BTreeSet<String>,
}

impl Caller {
    pub fn full(principal: impl Into<String>) -> Self {
        Self {
            principal: principal.into(),
            read_all: true,
            write_all: true,
            read: BTreeSet::new(),
            write: BTreeSet::new(),
        }
    }

    pub fn can_read(&self, namespace: &str) -> bool {
        self.read_all || self.read.contains(namespace)
    }

    pub fn can_write(&self, namespace: &str) -> bool {
        self.write_all || self.write.contains(namespace)
    }

    /// `UNAUTHORIZED` unless this caller may read (`write == false`) or write
    /// `namespace`. Every tool of the engine and every read-only snapshot query
    /// (`ehgraph::ReadOnlySnapshot::cypher_as`) authorizes through this one check,
    /// so the code and message are the same everywhere.
    pub fn require(&self, namespace: &str, write: bool) -> Result<(), EhError> {
        let allowed = if write {
            self.can_write(namespace)
        } else {
            self.can_read(namespace)
        };
        if allowed {
            Ok(())
        } else {
            Err(EhError::unauthorized(format!(
                "principal {} lacks {} access to namespace {namespace}",
                self.principal,
                if write { "write" } else { "read" }
            )))
        }
    }
}

#[derive(Clone, Debug)]
pub struct ToolSpec {
    pub name: &'static str,
    pub description: &'static str,
    pub input_schema: Value,
}

/// Query views of each namespace at head, for sessionless reads (C17).
///
/// Building a view is O(namespace), so doing it per call made every sessionless read
/// as slow as a full scan. A view is reused until the head moves; then it is
/// **advanced** by the batches committed since (`Store::changes_since`) into a new
/// immutable view (flat base plus a small copy-on-write delta), instead of being
/// rebuilt (noetl/ehgraph#36). A gap, a change the delta does not patch, or a delta
/// over [`SessionGraph::delta_limit`] rebuilds it (synchronously). Only views up to
/// `per_session_bytes` (base plus delta) are kept, so the cache is bounded like one
/// session per namespace; a larger namespace is still served, just rebuilt per call
/// (open a session for repeated reads of a large graph, or use point reads).
///
/// A view's `resident_bytes` counts every heap allocation it holds (elements,
/// Arrow batches, id indexes, CSR; noetl/ehgraph#43), so a view over the budget
/// really is that large. Before a rebuild copies anything, its size is predicted
/// from the store's O(1) footprint of the namespace
/// ([`SessionGraph::estimate_from_store`], a little low); a namespace predicted
/// over `per_session_bytes` gets a view built for that call (and the callers
/// sharing its flight) only: never published, no recent commits kept, dropped
/// off the request thread where the caller holds the last reference, counted in
/// [`HeadViews::uncached`] (`ehgraph_head_view_uncached_total`) with a warning at
/// most once a minute per namespace. A view predicted to fit is still checked
/// exactly when it is published; one over the budget then is served the same
/// way and counted too. Before a synchronous rebuild, a cached (and parked) view
/// that would not fit `per_session_bytes` beside the predicted new one is
/// evicted and dropped first, so the cache never holds the old view and builds
/// the new one at once past the budget (the new view raises the version floor
/// as usual; the floor is not lowered by the eviction).
///
/// Two things keep the synchronous rebuild off the hot path:
///
/// - **Background compaction.** When an advance leaves a cached view with a delta of
///   at least `max(delta_limit / 2, 128)` elements, one store-wide worker thread
///   rebuilds a flat base from the view itself ([`SessionGraph::compacted`]; no
///   store lock at all) and publishes it newest-wins: a result no newer than the
///   cached base is discarded, one at the cached version replaces it, and an older
///   one is parked (only if cached plus parked fit `per_session_bytes`) and caught
///   up by the next read (`changes_since` + `advance`). At most one compaction per
///   namespace is queued or running, and only when the cached view, a parked
///   view and the compaction's output (estimated at the view's size plus 1/8:
///   the fresh base also holds Arrow copies of the delta's elements, which the
///   delta does not) fit `per_session_bytes` together, as they coexist while it
///   builds; otherwise it is skipped and the delta grows to its limit, then the
///   view is rebuilt synchronously (evicting the cached view first when both do
///   not fit).
/// - **Single flight.** Concurrent misses of one namespace share one rebuild: the
///   first caller builds, the others wait for its result (retrying once if it
///   fails, and rebuilding on their own if it takes over [`FLIGHT_WAIT`]).
#[derive(Default)]
pub struct HeadViews {
    inner: Arc<HeadInner>,
    worker: Mutex<Option<Compactor>>,
}

/// Elements below which a delta is never worth compacting in the background.
const COMPACT_MIN_DELTA: usize = 128;
/// Compaction jobs waiting for the worker, store-wide.
const COMPACT_QUEUE: usize = 64;
/// Short-lived threads dropping retired views while the worker is busy, at
/// most (beyond that, retires queue for the worker as when it is idle).
const RETIRE_THREADS: u64 = 2;
/// How long a caller waits for another caller's rebuild before rebuilding itself.
const FLIGHT_WAIT: Duration = Duration::from_secs(30);
/// At most one "served uncached" warning per namespace this often.
const UNCACHED_WARN_EVERY: Duration = Duration::from_secs(60);
/// Slack for a compaction's output over the view it compacts, as a divisor (the
/// output is estimated at `view + view / COMPACT_OUTPUT_SLACK`): the fresh base
/// carries Arrow copies of the delta's elements, which the delta itself does not.
const COMPACT_OUTPUT_SLACK: u64 = 8;

/// State shared with the compaction worker. The worker holds only this and the
/// views it compacts, never the store or the engine, so engine shutdown never
/// waits for it.
#[derive(Default)]
struct HeadInner {
    slots: Mutex<HashMap<String, Slot>>,
    flights: Mutex<HashMap<String, Arc<Flight>>>,
    rebuilds: AtomicU64,
    advances: AtomicU64,
    compactions: AtomicU64,
    compaction_failures: AtomicU64,
    compactions_skipped: AtomicU64,
    rebuilds_coalesced: AtomicU64,
    /// Rebuilds served to their callers without being cached, because the view
    /// (predicted from the store's footprint, or measured once built) is over
    /// `per_session_bytes`.
    uncached: AtomicU64,
    /// When the last "served uncached" warning was logged, per namespace.
    uncached_warned: Mutex<HashMap<String, Instant>>,
    /// Compaction jobs queued or running.
    pending: AtomicU64,
    /// Work items (compactions and retires) queued for the worker or being
    /// processed by it. Raised by the sender before the item is queued, lowered
    /// by the worker only after the item (and every view it holds) is dropped,
    /// so `0` means the worker is idle with an empty queue.
    busy: AtomicU64,
    /// Retire threads alive (see [`HeadViews::retire`]); lowered by each thread
    /// after its views are dropped. Independent of `busy`: these threads are not
    /// the worker, hold only view `Arc`s and are never joined.
    retire_threads: AtomicU64,
    stop: AtomicBool,
    /// Test hook: run once, on the worker, at the first cancellation check of a
    /// running compaction (i.e. after it has started building).
    #[cfg(test)]
    cancel_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    /// Test counter: `Work::Retire` items the worker has dropped.
    #[cfg(test)]
    worker_retires: AtomicU64,
}

/// One namespace in the cache. A slot outlives its view (it is never removed),
/// so the version floor and the "one compaction per namespace" flag survive an
/// eviction; without a view it is a few words.
#[derive(Default)]
struct Slot {
    view: Option<Arc<SessionGraph>>,
    compacting: bool,
    /// A compacted view older than `view`, waiting to be caught up by a read.
    parked: Option<Arc<SessionGraph>>,
    /// Newest version ever accepted for the namespace, cached or not (a view too
    /// large to cache still raises it): nothing older may become the cached view,
    /// so a delayed publisher never moves the cache backwards after an eviction.
    min_version: u64,
    /// Base version of the view that set `min_version`: at the floor's version
    /// a view on an older base is below the floor too (a flatter base wins).
    min_base: u64,
}

impl Slot {
    /// Whether `view` is below the floor: older, or at the floor's version on an
    /// older base.
    fn below_floor(&self, view: &SessionGraph) -> bool {
        (view.version, view.base_version()) < (self.min_version, self.min_base)
    }

    /// Raise the floor to `view` (call only when `view` is not below it).
    fn raise_floor(&mut self, view: &SessionGraph) {
        self.min_version = view.version;
        self.min_base = view.base_version();
    }
}

struct CompactJob {
    namespace: String,
    view: Arc<SessionGraph>,
    max_bytes: u64,
}

/// Work for the background thread.
enum Work {
    Compact(CompactJob),
    /// Views replaced in the cache whose drop may free a whole base (O(graph)):
    /// dropped here, off the request path and outside every lock.
    Retire(Vec<Arc<SessionGraph>>),
    /// Arbitrary work, for tests (blocking or panicking jobs).
    #[cfg(test)]
    Run(Box<dyn FnOnce() + Send>),
}

struct Compactor {
    jobs: Option<SyncSender<Work>>,
    thread: Option<JoinHandle<()>>,
}

type FlightResult = Result<Arc<SessionGraph>, EhError>;

/// One in-progress synchronous rebuild that other callers can wait for.
#[derive(Default)]
struct Flight {
    done: Mutex<Option<FlightResult>>,
    cv: Condvar,
    #[cfg(test)]
    waiters: std::sync::atomic::AtomicUsize,
}

impl Flight {
    /// The leader's result, or `None` after `timeout`.
    fn wait(&self, timeout: Duration) -> Option<FlightResult> {
        let deadline = Instant::now() + timeout;
        let mut done = lock(&self.done);
        loop {
            if let Some(result) = done.as_ref() {
                return Some(result.clone());
            }
            let now = Instant::now();
            if now >= deadline {
                return None;
            }
            done = match self.cv.wait_timeout(done, deadline - now) {
                Ok((guard, _)) => guard,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
    }
}

/// Completes a flight on every exit path: a leader that returns early or panics
/// still wakes its waiters (with an error) and frees the namespace for a new
/// leader.
struct FlightGuard<'a> {
    inner: &'a HeadInner,
    namespace: &'a str,
    flight: Arc<Flight>,
    finished: bool,
}

impl FlightGuard<'_> {
    fn complete(mut self, result: FlightResult) {
        self.finish(result);
    }

    fn finish(&mut self, result: FlightResult) {
        if self.finished {
            return;
        }
        self.finished = true;
        *lock(&self.flight.done) = Some(result);
        {
            let mut flights = lock(&self.inner.flights);
            if flights
                .get(self.namespace)
                .is_some_and(|f| Arc::ptr_eq(f, &self.flight))
            {
                flights.remove(self.namespace);
            }
        }
        self.flight.cv.notify_all();
    }
}

impl Drop for FlightGuard<'_> {
    fn drop(&mut self) {
        self.finish(Err(EhError::unavailable(
            "head view rebuild did not complete",
        )));
    }
}

enum FlightRole<'a> {
    Leader(FlightGuard<'a>),
    Waiter(Arc<Flight>),
}

/// Lock, recovering from poisoning: every critical section below leaves the
/// protected state consistent, so a panic elsewhere never invalidates it.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl HeadInner {
    /// See [`HeadViews::publish`]. Views it removes from the slot are moved into
    /// `retired`, for the caller to drop after the lock is released.
    fn publish(
        &self,
        namespace: &str,
        view: &Arc<SessionGraph>,
        max_bytes: u64,
        retired: &mut Vec<Arc<SessionGraph>>,
    ) -> bool {
        let mut slots = lock(&self.slots);
        if !slots.contains_key(namespace) {
            slots.insert(namespace.to_string(), Slot::default());
        }
        let slot = slots.get_mut(namespace).expect("inserted above");
        // Never below the floor: not older, and at equal version not on an older
        // base (a view on an older base must not replace one a compaction
        // flattened, nor fill the slot after such a view was evicted). The cached
        // view, if any, always sits at the floor.
        if slot.below_floor(view) {
            return slot.view.is_none();
        }
        slot.raise_floor(view);
        if view.resident_bytes <= max_bytes {
            retired.extend(slot.view.replace(view.clone()));
        } else {
            retired.extend(slot.view.take());
        }
        // Keep a parked view only while it is still worth catching up (newer than
        // the cached base) and still fits beside the cached view.
        let keep_parked = slot.parked.as_ref().is_some_and(|parked| {
            slot.view.as_ref().is_some_and(|cached| {
                parked.version > cached.base_version()
                    && cached.resident_bytes.saturating_add(parked.resident_bytes) <= max_bytes
            })
        });
        if !keep_parked {
            retired.extend(slot.parked.take());
        }
        slot.view.is_none()
    }

    /// Publish a background-compacted view, newest wins; the cache never moves
    /// backwards. No newer than the cached base: discarded. At the cached version
    /// (never below the slot's floor): replaces it if it fits. Older: parked for
    /// the next read to catch up (its result is published, floor-checked), but
    /// only if cached plus parked fit `max_bytes` together (else discarded and
    /// counted as skipped). Replaced and discarded views are dropped after the
    /// lock is released (this runs on the worker thread).
    fn offer_compacted(&self, namespace: &str, view: Arc<SessionGraph>, max_bytes: u64) {
        if view.resident_bytes > max_bytes {
            return;
        }
        let garbage = {
            let mut slots = lock(&self.slots);
            self.offer_locked(slots.get_mut(namespace), view, max_bytes)
        };
        drop(garbage);
    }

    /// [`HeadInner::offer_compacted`] under the slots lock; returns the views to
    /// drop once it is released.
    fn offer_locked(
        &self,
        slot: Option<&mut Slot>,
        view: Arc<SessionGraph>,
        max_bytes: u64,
    ) -> Vec<Arc<SessionGraph>> {
        let Some(slot) = slot else {
            return vec![view];
        };
        let Some(cached) = slot.view.as_ref() else {
            return vec![view];
        };
        if view.version <= cached.base_version() {
            return vec![view];
        }
        if view.version >= cached.version {
            if slot.below_floor(&view) {
                return vec![view];
            }
            slot.raise_floor(&view);
            let mut old: Vec<_> = slot.view.replace(view).into_iter().collect();
            old.extend(slot.parked.take());
            return old;
        }
        if slot
            .parked
            .as_ref()
            .is_some_and(|parked| parked.version >= view.version)
        {
            return vec![view];
        }
        if cached.resident_bytes.saturating_add(view.resident_bytes) <= max_bytes {
            slot.parked.replace(view).into_iter().collect()
        } else {
            self.compactions_skipped.fetch_add(1, Ordering::Relaxed);
            vec![view]
        }
    }

    /// Whether a queued compaction of `view` is still worth running: the namespace
    /// is cached and its view does not already sit on a newer base.
    fn still_wanted(&self, namespace: &str, view: &SessionGraph) -> bool {
        lock(&self.slots)
            .get(namespace)
            .and_then(|slot| slot.view.as_ref())
            .is_some_and(|cached| cached.base_version() <= view.base_version())
    }

    /// Clear the namespace's compaction flag.
    fn end_compaction(&self, namespace: &str) {
        if let Some(slot) = lock(&self.slots).get_mut(namespace) {
            slot.compacting = false;
        }
    }

    /// Run one work item on the worker thread. A panic anywhere in it (compaction,
    /// `offer_compacted`, dropping retired views) is caught, so it never kills the
    /// worker; `run_job`'s guard still clears the compaction flag and the pending
    /// count. `busy` is lowered last, after the item and its views are dropped.
    fn process(&self, work: Work) {
        struct Busy<'a>(&'a AtomicU64);
        impl Drop for Busy<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let _busy = Busy(&self.busy);
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match work {
            Work::Compact(job) => self.run_job(job),
            Work::Retire(views) => {
                drop(views);
                #[cfg(test)]
                self.worker_retires.fetch_add(1, Ordering::SeqCst);
            }
            #[cfg(test)]
            Work::Run(job) => job(),
        }));
        if outcome.is_err() {
            tracing::warn!("head view worker job panicked");
        }
    }

    fn run_job(&self, job: CompactJob) {
        /// Clears the flag and the pending count however the job ends.
        struct Done<'a>(&'a HeadInner, &'a str);
        impl Drop for Done<'_> {
            fn drop(&mut self) {
                self.0.end_compaction(self.1);
                self.0.pending.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let _done = Done(self, &job.namespace);
        // Shutdown, or the namespace was evicted / re-based while the job queued:
        // a result would only be discarded.
        if self.stop.load(Ordering::SeqCst) || !self.still_wanted(&job.namespace, &job.view) {
            self.compactions_skipped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        let stopped = || self.stop.load(Ordering::SeqCst);
        // Checked by `compacted_unless` every few thousand elements while it
        // builds (it takes the slots lock, so never per element): shutdown, or a
        // newer / different base was cached meanwhile (a synchronous rebuild, an
        // eviction). Gives up at once instead of building a base that would only
        // be discarded while keeping the old view alive (noetl/ehgraph#43).
        let cancelled = || {
            #[cfg(test)]
            {
                let hook = lock(&self.cancel_hook).take();
                if let Some(hook) = hook {
                    hook();
                }
            }
            stopped() || !self.still_wanted(&job.namespace, &job.view)
        };
        let built = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            job.view.compacted_unless(&cancelled)
        }));
        match built {
            Ok(Ok(Some(view))) if !stopped() => {
                self.compactions.fetch_add(1, Ordering::Relaxed);
                self.offer_compacted(&job.namespace, Arc::new(view), job.max_bytes);
            }
            Ok(Ok(_)) => {
                self.compactions_skipped.fetch_add(1, Ordering::Relaxed);
            }
            Ok(Err(err)) => {
                self.compaction_failures.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(namespace = %job.namespace, error = %err, "head view compaction failed");
            }
            Err(_) => {
                self.compaction_failures.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(namespace = %job.namespace, "head view compaction panicked");
            }
        }
    }
}

impl HeadViews {
    /// Resident bytes of the cached views (parked compacted views included).
    pub fn bytes(&self) -> u64 {
        lock(&self.inner.slots)
            .values()
            .flat_map(|slot| slot.view.iter().chain(slot.parked.iter()))
            .map(|v| v.resident_bytes)
            .sum()
    }

    /// Head views built from scratch on the request path (O(namespace) each).
    pub fn rebuilds(&self) -> u64 {
        self.inner.rebuilds.load(Ordering::Relaxed)
    }

    /// Head views derived from the cached one by applying later commits.
    pub fn advances(&self) -> u64 {
        self.inner.advances.load(Ordering::Relaxed)
    }

    /// Views rebuilt in the background from a cached view with a large delta.
    pub fn compactions(&self) -> u64 {
        self.inner.compactions.load(Ordering::Relaxed)
    }

    /// Background compactions that failed (error or panic).
    pub fn compaction_failures(&self) -> u64 {
        self.inner.compaction_failures.load(Ordering::Relaxed)
    }

    /// Background compactions not run or given up: queue full, worker
    /// unavailable, shutdown, or stale (a newer or different base was cached
    /// before or while it ran).
    pub fn compactions_skipped(&self) -> u64 {
        self.inner.compactions_skipped.load(Ordering::Relaxed)
    }

    /// Callers served by another caller's concurrent rebuild instead of their own.
    pub fn rebuilds_coalesced(&self) -> u64 {
        self.inner.rebuilds_coalesced.load(Ordering::Relaxed)
    }

    /// Head views rebuilt for their callers only and not cached, because the
    /// view predicted from the store's footprint of the namespace, or the built
    /// view's exact size, is over `per_session_bytes` (each such call builds a
    /// temporary copy).
    pub fn uncached(&self) -> u64 {
        self.inner.uncached.load(Ordering::Relaxed)
    }

    /// Count a view served uncached and warn, at most once per namespace per
    /// [`UNCACHED_WARN_EVERY`].
    fn note_uncached(&self, namespace: &str, view_bytes: u64, max_bytes: u64) {
        self.inner.uncached.fetch_add(1, Ordering::Relaxed);
        let now = Instant::now();
        let warn = {
            let mut warned = lock(&self.inner.uncached_warned);
            match warned.get_mut(namespace) {
                Some(last) if now.duration_since(*last) < UNCACHED_WARN_EVERY => false,
                Some(last) => {
                    *last = now;
                    true
                }
                None => {
                    warned.insert(namespace.to_string(), now);
                    true
                }
            }
        };
        if warn {
            tracing::warn!(
                namespace,
                view_bytes,
                per_session_bytes = max_bytes,
                "head view of this namespace is over [budgets] per_session_bytes (predicted \
                 before building, or measured after), so it is not cached and each sessionless read or Cypher write rebuilds a \
                 temporary copy; raise [budgets] per_session_bytes or use point reads \
                 (graph.node / graph.edge)"
            );
        }
    }

    /// Done with `view`: when the caller holds its last reference (a view that
    /// was not cached), its drop may free a whole graph, so it goes to the
    /// retire path ([`HeadViews::retire`]) instead of being dropped on the
    /// request thread. A view still referenced elsewhere (cached, or shared
    /// with another caller) is just released. Best effort: two callers sharing
    /// an uncached view may each see the other's reference, and then the last
    /// of them drops it in place, as before.
    ///
    /// Unlike [`HeadViews::retire`] it never queues the view behind a busy
    /// worker: with no idle worker and no free retire thread it is dropped here.
    /// A compaction can run for minutes, and every uncached view queued behind
    /// it would stay alive (each over `per_session_bytes`); dropping in place
    /// keeps at most the current callers' views alive.
    pub(crate) fn release(&self, view: Arc<SessionGraph>) {
        if Arc::strong_count(&view) != 1 {
            return;
        }
        let Err(views) = self.send_retire_if_idle(vec![view]) else {
            return;
        };
        let Err(views) = self.retire_on_thread(views) else {
            return;
        };
        drop(views);
    }

    /// Before a synchronous rebuild of a view predicted at `needed` bytes: if the
    /// namespace's cached and parked views plus `needed` would exceed
    /// `max_bytes`, take both out of the slot and drop them here, now, so the
    /// old copy is gone before the new one is built (the caller is about to pay
    /// O(graph) for the build anyway). `true` when it evicted something.
    ///
    /// Only the views leave the slot: the version floor stays where the cached
    /// view put it (so no older view can be cached afterwards, and the rebuilt
    /// view, at the store's head, is never below it), and a running compaction
    /// keeps its flag, notices the empty slot at its next cancellation check and
    /// gives up. Recent-commit tracking is the caller's to settle (the rebuild
    /// publishes its view, or turns tracking off when it fails). Best effort:
    /// a reader still holding the old view keeps it alive until it is done.
    fn evict_for_rebuild(&self, namespace: &str, needed: u64, max_bytes: u64) -> bool {
        let evicted: Vec<Arc<SessionGraph>> = {
            let mut slots = lock(&self.inner.slots);
            let Some(slot) = slots.get_mut(namespace) else {
                return false;
            };
            let held = slot
                .view
                .iter()
                .chain(slot.parked.iter())
                .fold(0u64, |sum, v| sum.saturating_add(v.resident_bytes));
            if held == 0 || held.saturating_add(needed) <= max_bytes {
                return false;
            }
            slot.view
                .take()
                .into_iter()
                .chain(slot.parked.take())
                .collect()
        };
        drop(evicted);
        true
    }

    /// The cached view of `namespace`, if any.
    pub fn cached(&self, namespace: &str) -> Option<Arc<SessionGraph>> {
        lock(&self.inner.slots)
            .get(namespace)
            .and_then(|slot| slot.view.clone())
    }

    /// Run `f` on the cached view of every namespace that has one, with the
    /// slots lock held for the whole call, so the cache cannot replace or drop
    /// a view while `f` classifies snapshots against it (noetl/ehgraph#43).
    /// The map holds `Arc` clones of views that stay in their slots until the
    /// lock is released, so dropping it here only lowers reference counts and
    /// never frees a view under the lock. `f` must be short and must not touch
    /// the head-view cache.
    ///
    /// Lock order: the transaction registry calls this while it holds its own
    /// lock (registry, then slots). Nothing in the head-view cache takes the
    /// registry lock (it never sees the registry), so the order is never
    /// reversed.
    pub(crate) fn with_cached_views<R>(
        &self,
        f: impl FnOnce(&HashMap<String, Arc<SessionGraph>>) -> R,
    ) -> R {
        let slots = lock(&self.inner.slots);
        let views: HashMap<String, Arc<SessionGraph>> = slots
            .iter()
            .filter_map(|(namespace, slot)| Some((namespace.clone(), slot.view.clone()?)))
            .collect();
        let out = f(&views);
        drop(views);
        drop(slots);
        out
    }

    /// Background compactions queued or running right now.
    pub fn compactions_pending(&self) -> u64 {
        self.inner.pending.load(Ordering::SeqCst)
    }

    /// Wait (up to 30 s) until no background compaction is queued or running.
    /// For tests: makes compaction deterministic. `false` on timeout.
    #[cfg(test)]
    fn wait_idle(&self) -> bool {
        let deadline = Instant::now() + FLIGHT_WAIT;
        while self.inner.pending.load(Ordering::SeqCst) > 0 {
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        true
    }

    /// Offer `view` for the cache. Versions only move forward: a view older than
    /// the cached one changes nothing, whether it fits `max_bytes` or not, so an
    /// older oversized candidate never evicts a newer cached view. A view not
    /// older than the cached one replaces it if it fits, and removes it if it
    /// does not; either way it raises the namespace's version floor, so no older
    /// view is cached afterwards. `true` when the namespace has no cached view.
    ///
    /// Replaced views are dropped outside the lock; one on another base than
    /// `view` (its drop may free a whole graph) goes to the background thread.
    fn publish(&self, namespace: &str, view: &Arc<SessionGraph>, max_bytes: u64) -> bool {
        let mut retired = Vec::new();
        let empty = self.inner.publish(namespace, view, max_bytes, &mut retired);
        self.retire(retired, Some(view));
        empty
    }

    /// Drop `views` off the request path: those on `keep`'s base free only a
    /// delta and are dropped here; the rest are handed to the background thread
    /// or, while it is busy, to a short-lived retire thread (dropped here only if
    /// neither can take them). Call with no lock held.
    ///
    /// While the worker has work (`busy > 0`, e.g. a compaction building for
    /// minutes) a retire queued behind it would keep a replaced base, possibly
    /// gigabytes, alive beside the new one (noetl/ehgraph#43). Then the views go
    /// to a short-lived retire thread instead (at most `RETIRE_THREADS` at once;
    /// beyond that, or if one cannot start, they queue for the worker as before).
    /// The "idle?" check and the enqueue happen under one worker lock
    /// ([`HeadViews::send_retire_if_idle`]), so a retire handed to the worker
    /// never lands behind work queued between the check and the send.
    fn retire(&self, mut views: Vec<Arc<SessionGraph>>, keep: Option<&SessionGraph>) {
        if let Some(keep) = keep {
            views.retain(|old| !old.shares_base(keep));
        }
        if views.is_empty() {
            return;
        }
        // Busy (or the worker cannot take them): try a retire thread.
        let Err(views) = self.send_retire_if_idle(views) else {
            return;
        };
        let Err(views) = self.retire_on_thread(views) else {
            return;
        };
        // Last resort: queue for the worker even though it is busy.
        let _ = self.send(Work::Retire(views));
    }

    /// Queue `views` for the worker only if it is idle with an empty queue
    /// (`busy == 0`), deciding and enqueuing under the worker lock. Every sender
    /// raises `busy` under that lock, so while it is held `busy` can only fall:
    /// `0` here means nothing is queued or running and nothing can be queued
    /// ahead of this retire. Gives the views back when the worker has work, or
    /// cannot take them (queue full, worker not running).
    fn send_retire_if_idle(
        &self,
        views: Vec<Arc<SessionGraph>>,
    ) -> Result<(), Vec<Arc<SessionGraph>>> {
        let mut worker = lock(&self.worker);
        if self.inner.busy.load(Ordering::SeqCst) > 0 {
            return Err(views);
        }
        self.send_locked(&mut worker, Work::Retire(views))
            .map_err(|work| match work {
                Work::Retire(views) => views,
                _ => unreachable!("only a retire was sent"),
            })
    }

    /// Drop `views` on a new short-lived thread. Gives them back when
    /// `RETIRE_THREADS` are already running or the thread cannot start (never
    /// dropping them on the calling thread).
    fn retire_on_thread(
        &self,
        views: Vec<Arc<SessionGraph>>,
    ) -> Result<(), Vec<Arc<SessionGraph>>> {
        let running = &self.inner.retire_threads;
        if running.fetch_add(1, Ordering::SeqCst) >= RETIRE_THREADS {
            running.fetch_sub(1, Ordering::SeqCst);
            return Err(views);
        }
        /// Lowers `retire_threads` however the thread ends, or with the closure
        /// if the thread never starts.
        struct Running(Arc<HeadInner>);
        impl Drop for Running {
            fn drop(&mut self) {
                self.0.retire_threads.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let running = Running(self.inner.clone());
        // The views travel by channel, so a failed spawn hands them back.
        let (tx, rx) = std::sync::mpsc::channel::<Vec<Arc<SessionGraph>>>();
        let spawned = std::thread::Builder::new()
            .name("ehgraph-head-retire".into())
            .spawn(move || {
                let _running = running;
                if let Ok(views) = rx.recv() {
                    let dropped =
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| drop(views)));
                    if dropped.is_err() {
                        tracing::warn!("head view retire panicked");
                    }
                }
            });
        if let Err(err) = spawned {
            tracing::warn!(error = %err, "head view retire thread did not start");
            return Err(views);
        }
        tx.send(views).map_err(|err| err.0)
    }

    /// Take the parked compacted view of `namespace`, for the caller to catch up.
    fn take_parked(&self, namespace: &str) -> Option<Arc<SessionGraph>> {
        lock(&self.inner.slots)
            .get_mut(namespace)
            .and_then(|slot| slot.parked.take())
    }

    /// Queue a background compaction of `view` if its delta is large enough, it
    /// fits `max_bytes`, and none is queued or running for `namespace` yet.
    ///
    /// While it builds, the compaction's output coexists with the cached view
    /// and any parked one, and [`HeadInner::offer_locked`] keeps an older result
    /// only beside the cached view; so it is not scheduled (counted as skipped)
    /// unless cached + parked + the output fit `max_bytes`. The output is
    /// estimated at `view`'s size plus 1/[`COMPACT_OUTPUT_SLACK`]: a flat base
    /// holds Arrow copies of the delta's elements, which the delta does not.
    fn maybe_compact(&self, namespace: &str, view: &Arc<SessionGraph>, max_bytes: u64) {
        let threshold = (view.delta_limit() / 2).max(COMPACT_MIN_DELTA);
        if view.delta_len() < threshold
            || view.resident_bytes > max_bytes
            || self.inner.stop.load(Ordering::SeqCst)
        {
            return;
        }
        {
            let mut slots = lock(&self.inner.slots);
            let Some(slot) = slots.get_mut(namespace) else {
                return; // not cached: nothing to publish a compaction into
            };
            // Skip if one is in flight, or the cached view already sits on a newer
            // base (a compaction of `view` would only be discarded).
            let stale = slot
                .view
                .as_ref()
                .is_none_or(|cached| cached.base_version() > view.base_version());
            if slot.compacting || stale {
                return;
            }
            let held = slot
                .view
                .iter()
                .chain(slot.parked.iter())
                .fold(0u64, |sum, v| sum.saturating_add(v.resident_bytes));
            let output = view
                .resident_bytes
                .saturating_add(view.resident_bytes / COMPACT_OUTPUT_SLACK);
            if held.saturating_add(output) > max_bytes {
                self.inner
                    .compactions_skipped
                    .fetch_add(1, Ordering::Relaxed);
                return;
            }
            slot.compacting = true;
        }
        self.inner.pending.fetch_add(1, Ordering::SeqCst);
        let job = CompactJob {
            namespace: namespace.to_string(),
            view: view.clone(),
            max_bytes,
        };
        if let Err(job) = self.send(Work::Compact(job)) {
            self.inner
                .compactions_skipped
                .fetch_add(1, Ordering::Relaxed);
            self.inner.end_compaction(namespace);
            self.inner.pending.fetch_sub(1, Ordering::SeqCst);
            drop(job);
        }
    }

    /// Hand `work` to the worker, starting it on first use. Gives it back when
    /// the queue is full or the worker cannot run (it is never dropped while the
    /// worker lock is held).
    fn send(&self, work: Work) -> Result<(), Work> {
        let mut worker = lock(&self.worker);
        self.send_locked(&mut worker, work)
    }

    /// [`HeadViews::send`] with the worker lock already held (`worker` is its
    /// guarded value). `busy` is raised here, under that lock.
    fn send_locked(&self, worker: &mut Option<Compactor>, work: Work) -> Result<(), Work> {
        if worker.is_none() {
            let (tx, rx) = std::sync::mpsc::sync_channel::<Work>(COMPACT_QUEUE);
            let inner = self.inner.clone();
            let spawned = std::thread::Builder::new()
                .name("ehgraph-head-compact".into())
                .spawn(move || {
                    for work in rx {
                        inner.process(work);
                    }
                });
            match spawned {
                Ok(thread) => {
                    *worker = Some(Compactor {
                        jobs: Some(tx),
                        thread: Some(thread),
                    })
                }
                Err(err) => {
                    tracing::warn!(error = %err, "head view compaction worker did not start");
                    return Err(work);
                }
            }
        }
        let Some(jobs) = worker.as_ref().and_then(|w| w.jobs.as_ref()) else {
            return Err(work);
        };
        // Raised before the item is visible to the worker, which lowers it.
        self.inner.busy.fetch_add(1, Ordering::SeqCst);
        jobs.try_send(work).map_err(|err| {
            self.inner.busy.fetch_sub(1, Ordering::SeqCst);
            match err {
                TrySendError::Full(work) | TrySendError::Disconnected(work) => work,
            }
        })
    }

    /// Become the rebuild leader for `namespace`, or join the rebuild in flight.
    fn join_or_lead<'a>(&'a self, namespace: &'a str) -> FlightRole<'a> {
        let mut flights = lock(&self.inner.flights);
        if let Some(flight) = flights.get(namespace) {
            #[cfg(test)]
            flight.waiters.fetch_add(1, Ordering::SeqCst);
            return FlightRole::Waiter(flight.clone());
        }
        let flight = Arc::new(Flight::default());
        flights.insert(namespace.to_string(), flight.clone());
        FlightRole::Leader(FlightGuard {
            inner: &self.inner,
            namespace,
            flight,
            finished: false,
        })
    }

    /// The head view of `namespace` through a single-flight rebuild.
    ///
    /// The leader runs `build` and shares its result. A waiter reads `need` (the
    /// head when it joined) and uses the shared result if it is at least that
    /// version (a newer result is fine for an older target); otherwise a write
    /// landed after the leader read, so it advances from the cache (`catch_up`) or
    /// takes another turn, so a client always sees its own writes. A failed
    /// flight is retried once (as a waiter or, if none is in flight, the leader),
    /// then its error is returned. A flight that takes over `FLIGHT_WAIT` is not
    /// rejoined: the waiter runs `build` itself, outside any flight, so a stuck
    /// leader never strands reads.
    fn coalesce(
        &self,
        namespace: &str,
        need: &dyn Fn() -> Result<u64, EhError>,
        catch_up: &dyn Fn() -> Result<Option<Arc<SessionGraph>>, EhError>,
        build: &dyn Fn() -> FlightResult,
    ) -> FlightResult {
        self.coalesce_with(namespace, need, catch_up, build, FLIGHT_WAIT)
    }

    /// [`HeadViews::coalesce`] with the flight wait as a parameter (for tests).
    fn coalesce_with(
        &self,
        namespace: &str,
        need: &dyn Fn() -> Result<u64, EhError>,
        catch_up: &dyn Fn() -> Result<Option<Arc<SessionGraph>>, EhError>,
        build: &dyn Fn() -> FlightResult,
        wait: Duration,
    ) -> FlightResult {
        let mut required: Option<u64> = None;
        let mut failures = 0;
        loop {
            match self.join_or_lead(namespace) {
                FlightRole::Leader(guard) => {
                    let result = build();
                    guard.complete(result.clone());
                    return result;
                }
                FlightRole::Waiter(flight) => {
                    let required = match required {
                        Some(v) => v,
                        None => *required.insert(need()?),
                    };
                    let err = match flight.wait(wait) {
                        Some(Ok(view)) => {
                            if view.version >= required {
                                self.inner
                                    .rebuilds_coalesced
                                    .fetch_add(1, Ordering::Relaxed);
                                return Ok(view);
                            }
                            if let Some(view) = catch_up()? {
                                if view.version >= required {
                                    return Ok(view);
                                }
                            }
                            continue;
                        }
                        Some(Err(err)) => err,
                        None => {
                            tracing::warn!(
                                namespace,
                                "head view rebuild in flight took over {wait:?}; rebuilding directly"
                            );
                            return build();
                        }
                    };
                    failures += 1;
                    if failures > 1 {
                        return Err(err);
                    }
                }
            }
        }
    }
}

impl Drop for HeadViews {
    /// Stop the worker: queued compactions are skipped and a running one gives up
    /// at its next check. The worker is joined only when it is idle with an empty
    /// queue (`busy == 0`); while it has any work, a compaction or a retire
    /// (dropping a replaced view can free a whole base), queued or in progress,
    /// it is detached rather than waited for, so shutdown never stalls on it.
    /// Detaching is safe: the worker holds only `Arc<HeadInner>` and view `Arc`s
    /// (never the store or the engine) and exits once its queue is drained.
    fn drop(&mut self) {
        // `&mut self`: no `send` runs concurrently, so once the queue is closed
        // `busy` only falls. `busy == 0` (SeqCst, lowered by the worker after the
        // item is dropped) means nothing is queued or in progress, and the join
        // returns as soon as the worker sees the closed queue.
        self.inner.stop.store(true, Ordering::SeqCst);
        let worker = lock(&self.worker).take();
        if let Some(mut worker) = worker {
            drop(worker.jobs.take());
            if let Some(thread) = worker.thread.take() {
                if self.inner.busy.load(Ordering::SeqCst) == 0 {
                    let _ = thread.join();
                }
            }
        }
    }
}

pub struct Engine {
    pub store: Arc<Store>,
    pub sessions: Arc<SessionRegistry>,
    pub identity: InstanceIdentity,
    pub backup: Arc<ehgraph_backup::Backup>,
    pub build: String,
    pub global_bytes: u64,
    pub per_session_bytes: u64,
    /// `0` is unlimited.
    pub resident_graph_bytes: u64,
    pub head_views: HeadViews,
    /// Open multi-statement transactions (`graph.tx.*`, Bolt BEGIN, Query API `/tx`).
    pub txs: crate::tx::TxRegistry,
}

impl Engine {
    pub fn call(&self, tool: &str, args: &Value, caller: &Caller, now_ms: i64) -> Envelope {
        match self.dispatch(tool, args, caller, now_ms) {
            Ok(envelope) => envelope,
            Err(err) => Envelope::failure(&self.identity, &err),
        }
    }

    fn dispatch(
        &self,
        tool: &str,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<Envelope, EhError> {
        if args
            .get("graph_session_id")
            .and_then(|v| v.as_str())
            .is_some()
            && matches!(
                tool,
                "graph.upsert" | "graph.deactivate" | "graph.snapshot.create"
            )
        {
            return Err(EhError::new(
                ErrorCode::ReadOnlySession,
                "session graphs are read-only; writes go to the change log without a session id",
            ));
        }
        match tool {
            "graph.upsert" => self.upsert(args, caller),
            "graph.deactivate" => self.deactivate(args, caller),
            "graph.snapshot.create" => self.snapshot_create(args, caller),
            "graph.node" => self.read_node(args, caller, now_ms),
            "graph.edge" => self.read_edge(args, caller, now_ms),
            "graph.query" => self.read_query(args, caller, now_ms),
            "graph.cypher" => self.cypher(args, caller, now_ms),
            "graph.tx.begin" => self.tool_tx_begin(args, caller, now_ms),
            "graph.tx.run" => self.tool_tx_run(args, caller, now_ms),
            "graph.tx.commit" => self.tool_tx_commit(args, caller, now_ms),
            "graph.tx.rollback" => self.tool_tx_rollback(args, caller, now_ms),
            "graph.neighbors" => self.read_neighbors(args, caller, now_ms),
            "graph.subgraph" => self.read_subgraph(args, caller, now_ms),
            "graph.path" => self.read_path(args, caller, now_ms),
            "graph.snapshot.info" => self.snapshot_info(args, caller),
            "graph.session.open" => self.session_open(args, caller, now_ms),
            "graph.session.refresh" => self.session_refresh(args, caller, now_ms),
            "graph.session.close" => self.session_close(args, caller, now_ms),
            "graph.session.info" => self.session_info(args, caller, now_ms),
            "graph.session.list" => self.session_list(args, caller, now_ms),
            "graph.instance.info" => self.instance_info(),
            "graph.backup.status" => self.backup_status(args, caller),
            _ => Err(EhError::invalid(format!("unknown tool {tool}"))),
        }
    }

    fn upsert(&self, args: &Value, caller: &Caller) -> Result<Envelope, EhError> {
        let mut request: WriteRequest = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.upsert: {err}")))?;
        if request.ts_ms == 0 {
            request.ts_ms = now_ms();
        }
        self.require(caller, &request.namespace, true)?;
        let expect = parse_expect(args, "graph.upsert")?;
        let outcome = if expect.is_empty() {
            self.store.upsert(request)?
        } else {
            self.store.transact(
                ehgraph_store::TxRequest {
                    namespace: request.namespace,
                    nodes: request.nodes,
                    edges: request.edges,
                    deactivate: Vec::new(),
                    expect,
                    idempotency_key: request.idempotency_key,
                    source: request.source,
                    execution_id: request.execution_id,
                    ts_ms: request.ts_ms,
                },
                &|_| Ok(()),
            )?
        };
        Ok(self.done(
            outcome.graph_version,
            json!({
                "graph_version": outcome.graph_version,
                "changed": outcome.changed,
                "applied": outcome.applied,
            }),
        ))
    }

    fn deactivate(&self, args: &Value, caller: &Caller) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            #[serde(default)]
            ids: Vec<String>,
            #[serde(default)]
            origin: Option<String>,
            #[serde(default)]
            source: Option<String>,
            #[serde(default)]
            not_seen_since: Option<i64>,
            #[serde(default)]
            idempotency_key: Option<String>,
            execution_id: String,
            #[serde(default)]
            ts_ms: i64,
            #[serde(default)]
            expect: ehgraph_core::Expect,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.deactivate: {err}")))?;
        self.require(caller, &parsed.namespace, true)?;
        let ts_ms = if parsed.ts_ms == 0 {
            now_ms()
        } else {
            parsed.ts_ms
        };
        if !parsed.expect.is_empty() {
            if parsed.ids.is_empty() || parsed.source.is_some() || parsed.not_seen_since.is_some() {
                return Err(EhError::invalid(
                    "graph.deactivate: `expect` needs deactivation by `ids`",
                ));
            }
            let outcome = self.store.transact(
                ehgraph_store::TxRequest {
                    namespace: parsed.namespace,
                    nodes: Vec::new(),
                    edges: Vec::new(),
                    deactivate: parsed.ids,
                    expect: parsed.expect,
                    idempotency_key: parsed.idempotency_key,
                    source: "graph.deactivate".to_string(),
                    execution_id: parsed.execution_id,
                    ts_ms,
                },
                &|_| Ok(()),
            )?;
            return Ok(self.done(
                outcome.graph_version,
                json!({
                    "graph_version": outcome.graph_version,
                    "changed": outcome.changed,
                    "applied": outcome.applied,
                }),
            ));
        }
        let outcome = self.store.deactivate(DeactivateRequest {
            namespace: parsed.namespace,
            ids: parsed.ids,
            origin: parsed.origin,
            source: parsed.source,
            not_seen_since_ms: parsed.not_seen_since,
            idempotency_key: parsed.idempotency_key,
            execution_id: parsed.execution_id,
            ts_ms,
        })?;
        Ok(self.done(
            outcome.graph_version,
            json!({
                "graph_version": outcome.graph_version,
                "changed": outcome.changed,
                "applied": outcome.applied,
            }),
        ))
    }

    fn snapshot_create(&self, args: &Value, caller: &Caller) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            #[serde(default)]
            scope: Option<Scope>,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.snapshot.create: {err}")))?;
        self.require(caller, &parsed.namespace, true)?;
        let info = self
            .store
            .create_snapshot(&parsed.namespace, &parsed.scope.unwrap_or(Scope::Full))?;
        let version = info.graph_version;
        Ok(self.done(version, serde_json::to_value(info)?))
    }

    fn read_node(&self, args: &Value, caller: &Caller, now_ms: i64) -> Result<Envelope, EhError> {
        let located = locate(args)?;
        self.require(caller, &located.namespace, false)?;
        let wanted = located.id.clone().unwrap_or_default();
        if let Some(found) = self.head_lookup(&located, |g| g.nodes.get(&wanted).cloned()) {
            let (version, node) = found?;
            let node =
                node.ok_or_else(|| EhError::not_found(format!("node {wanted} not found")))?;
            return Ok(self.done(version, serde_json::to_value(node)?));
        }
        let (version, node) = self.with_graph(&located, now_ms, |graph| {
            graph
                .node(&located.id.clone().unwrap_or_default())?
                .map(|node| node.to_node())
                .transpose()?
                .ok_or_else(|| {
                    EhError::not_found(format!(
                        "node {} not found",
                        located.id.as_deref().unwrap_or("")
                    ))
                })
        })?;
        Ok(self.done(version, serde_json::to_value(node)?))
    }

    fn read_edge(&self, args: &Value, caller: &Caller, now_ms: i64) -> Result<Envelope, EhError> {
        let located = locate(args)?;
        self.require(caller, &located.namespace, false)?;
        let id = located
            .id
            .clone()
            .ok_or_else(|| EhError::invalid("id is required"))?;
        if let Some(found) = self.head_lookup(&located, |g| g.edges.get(&id).cloned()) {
            let (version, edge) = found?;
            let edge = edge.ok_or_else(|| EhError::not_found(format!("edge {id} not found")))?;
            return Ok(self.done(version, serde_json::to_value(edge)?));
        }
        let (version, edge) = self.with_graph(&located, now_ms, |graph| {
            graph
                .edge(&id)?
                .map(|edge| edge.to_edge())
                .transpose()?
                .ok_or_else(|| EhError::not_found(format!("edge {id} not found")))
        })?;
        Ok(self.done(version, serde_json::to_value(edge)?))
    }

    fn read_query(&self, args: &Value, caller: &Caller, now_ms: i64) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            #[serde(default)]
            graph_session_id: Option<String>,
            #[serde(default)]
            version: Option<u64>,
            #[serde(rename = "type", default)]
            type_name: Option<String>,
            #[serde(default)]
            origin: Option<String>,
            #[serde(default)]
            props: std::collections::BTreeMap<String, ehgraph_core::PropPredicate>,
            #[serde(default)]
            active: ehgraph_core::ActiveFilter,
            #[serde(default = "default_limit")]
            limit: usize,
            #[serde(default)]
            cursor: Option<String>,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.query: {err}")))?;
        self.require(caller, &parsed.namespace, false)?;
        let located = Located {
            namespace: parsed.namespace,
            graph_session_id: parsed.graph_session_id,
            version: parsed.version,
            id: None,
        };
        let query = NodeQuery {
            type_name: parsed.type_name,
            origin: parsed.origin,
            props: parsed.props,
            active: parsed.active,
            limit: parsed.limit,
            cursor: parsed.cursor,
        };
        let (version, page) = self.with_graph(&located, now_ms, |graph| graph.query(&query))?;
        Ok(self.page(
            version,
            json!({"nodes": page.items}),
            page.truncated,
            page.next_cursor,
        ))
    }

    /// openCypher subset (`docs/wiki/Cypher.md`). Reads run on the head view, a
    /// pinned version, or a session. Updating clauses run on a copy-on-write overlay
    /// of the head view; the net change is committed through the same paths as
    /// `graph.upsert` (one version for all upserts) then `graph.deactivate` (one
    /// version for all deletions), so validation, schema checks and the no-op on
    /// identical content apply unchanged.
    fn cypher(&self, args: &Value, caller: &Caller, now_ms: i64) -> Result<Envelope, EhError> {
        let run = self.run_cypher(args, caller, now_ms)?;
        Ok(self.done(
            run.graph_version,
            json!({
                "columns": run.outcome.columns,
                "rows": run.outcome.rows_json(),
                "stats": run.outcome.stats.to_json(),
                "writes": run.writes,
            }),
        ))
    }

    /// `graph.cypher` with typed results, for protocol front ends (Bolt).
    pub fn run_cypher(
        &self,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<CypherRun, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            query: String,
            #[serde(default)]
            params: serde_json::Map<String, Value>,
            #[serde(default)]
            graph_session_id: Option<String>,
            #[serde(default)]
            version: Option<u64>,
            #[serde(default)]
            active: ehgraph_core::ActiveFilter,
            #[serde(default)]
            source: Option<String>,
            #[serde(default)]
            execution_id: Option<String>,
            #[serde(default)]
            idempotency_key: Option<String>,
            #[serde(default)]
            max_rows: Option<usize>,
            #[serde(default)]
            expect: ehgraph_core::Expect,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.cypher: {err}")))?;
        let query = ehgraph_cypher::parse(&parsed.query)?;
        let updating = query.is_updating();
        self.require(caller, &parsed.namespace, updating)?;
        if updating && (parsed.graph_session_id.is_some() || parsed.version.is_some()) {
            return Err(EhError::new(
                ErrorCode::ReadOnlySession,
                "updating Cypher runs against head; drop graph_session_id and version",
            ));
        }
        let params = parsed
            .params
            .iter()
            .map(|(k, v)| (k.clone(), ehgraph_cypher::Val::from_json(v)))
            .collect();
        let write_ts = now_ms;
        let source = parsed.source.unwrap_or_else(|| "cypher".to_string());
        let execution_id = parsed
            .execution_id
            .unwrap_or_else(|| format!("cypher:{write_ts}"));
        let opts = ehgraph_cypher::ExecOptions {
            source: source.clone(),
            execution_id: execution_id.clone(),
            now_ms: write_ts,
            max_hops: default_hops(),
            max_rows: parsed.max_rows.unwrap_or(100_000).clamp(1, 1_000_000),
            visibility: parsed.active,
        };
        let located = Located {
            namespace: parsed.namespace.clone(),
            graph_session_id: parsed.graph_session_id,
            version: parsed.version,
            id: None,
        };
        if !updating {
            if !parsed.expect.is_empty() {
                return Err(EhError::invalid(
                    "graph.cypher: `expect` applies to updating queries only",
                ));
            }
            let (version, outcome) = self.with_graph(&located, now_ms, |graph| {
                ehgraph_cypher::execute(graph, &query, &params, &opts).map_err(EhError::from)
            })?;
            return Ok(CypherRun {
                graph_version: version,
                outcome,
                writes: Vec::new(),
            });
        }
        // Auto-commit write: run against a head snapshot, then commit the net effect
        // atomically (one graph version) on condition that nothing the statement read
        // changed meanwhile. A lost race re-runs the statement on the new head; the
        // caller only ever sees the committed attempt.
        let mut attempt = 0;
        loop {
            attempt += 1;
            let base = self.tx_base(&parsed.namespace)?;
            let mut state = ehgraph_cypher::TxState::default();
            let outcome =
                match ehgraph_cypher::execute_in(&base, &mut state, &query, &params, &opts) {
                    Ok(outcome) => outcome,
                    Err(err) => {
                        self.head_views.release(base);
                        return Err(err.into());
                    }
                };
            let commit = crate::tx::Commit {
                namespace: &parsed.namespace,
                base: &base,
                changes: &outcome.changes,
                footprint: &state.footprint,
                expect: &parsed.expect,
                idempotency_key: parsed.idempotency_key.clone(),
                source: &source,
                execution_id: &execution_id,
                ts_ms: write_ts,
            };
            let committed = self.commit_tx(commit);
            // An uncached head view's drop goes off the request thread.
            self.head_views.release(base);
            match committed {
                Ok((version, writes)) => {
                    return Ok(CypherRun {
                        graph_version: version,
                        outcome,
                        writes,
                    })
                }
                Err(crate::tx::CommitError::Serialization(_)) if attempt < AUTOCOMMIT_ATTEMPTS => {
                    continue
                }
                Err(err) => return Err(err.into()),
            }
        }
    }

    fn read_neighbors(
        &self,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            node_id: String,
            #[serde(default)]
            graph_session_id: Option<String>,
            #[serde(default)]
            version: Option<u64>,
            #[serde(default)]
            edge_type: Option<String>,
            #[serde(default = "default_direction")]
            direction: String,
            #[serde(default = "default_limit")]
            limit: usize,
            #[serde(default)]
            cursor: Option<String>,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.neighbors: {err}")))?;
        self.require(caller, &parsed.namespace, false)?;
        let direction = parse_direction(&parsed.direction)?;
        let located = Located {
            namespace: parsed.namespace,
            graph_session_id: parsed.graph_session_id,
            version: parsed.version,
            id: None,
        };
        let query = NeighborQuery {
            node_id: parsed.node_id,
            edge_type: parsed.edge_type,
            direction,
            limit: parsed.limit,
            cursor: parsed.cursor,
            active_only: true,
        };
        let (version, page) = self.with_graph(&located, now_ms, |graph| graph.neighbors(&query))?;
        Ok(self.page(
            version,
            json!({"edges": page.items}),
            page.truncated,
            page.next_cursor,
        ))
    }

    fn read_subgraph(
        &self,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            seeds: Vec<String>,
            k: u32,
            #[serde(default)]
            graph_session_id: Option<String>,
            #[serde(default)]
            version: Option<u64>,
            #[serde(default)]
            edge_types: Option<Vec<String>>,
            #[serde(default = "default_max_nodes")]
            max_nodes: usize,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.subgraph: {err}")))?;
        self.require(caller, &parsed.namespace, false)?;
        let located = Located {
            namespace: parsed.namespace,
            graph_session_id: parsed.graph_session_id,
            version: parsed.version,
            id: None,
        };
        let query = SubgraphQuery {
            seeds: parsed.seeds,
            k: parsed.k,
            edge_types: parsed.edge_types,
            max_nodes: parsed.max_nodes,
        };
        let (version, sub) = self.with_graph(&located, now_ms, |graph| graph.subgraph(&query))?;
        let truncated = sub.truncated;
        Ok(self.page(version, serde_json::to_value(sub)?, truncated, None))
    }

    fn read_path(&self, args: &Value, caller: &Caller, now_ms: i64) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            src: String,
            dst: String,
            #[serde(default)]
            graph_session_id: Option<String>,
            #[serde(default)]
            version: Option<u64>,
            #[serde(default)]
            edge_types: Option<Vec<String>>,
            #[serde(default = "default_hops")]
            max_hops: u32,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.path: {err}")))?;
        self.require(caller, &parsed.namespace, false)?;
        let located = Located {
            namespace: parsed.namespace,
            graph_session_id: parsed.graph_session_id,
            version: parsed.version,
            id: None,
        };
        let query = PathQuery {
            src: parsed.src,
            dst: parsed.dst,
            edge_types: parsed.edge_types,
            max_hops: parsed.max_hops,
        };
        let (version, path) = self.with_graph(&located, now_ms, |graph| graph.path(&query))?;
        Ok(self.done(version, serde_json::to_value(path)?))
    }

    fn snapshot_info(&self, args: &Value, caller: &Caller) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            #[serde(default)]
            version: Option<u64>,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.snapshot.info: {err}")))?;
        self.require(caller, &parsed.namespace, false)?;
        let info = self.store.version_info(&parsed.namespace, parsed.version)?;
        let version = info.graph_version;
        Ok(self.done(version, serde_json::to_value(info)?))
    }

    fn session_open(
        &self,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            namespace: String,
            owner: String,
            #[serde(default)]
            scope: Option<Scope>,
            #[serde(default)]
            version: Option<u64>,
            #[serde(default)]
            idle_timeout_s: Option<u64>,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.session.open: {err}")))?;
        self.require(caller, &parsed.namespace, false)?;
        let scope = parsed.scope.unwrap_or(Scope::Full);
        let namespace = parsed.namespace.clone();
        let version = parsed.version;
        let store = self.store.clone();
        let outcome = self.sessions.open(
            OpenRequest {
                owner: parsed.owner,
                namespace: parsed.namespace,
                scope: scope.clone(),
                requested_version: version,
                idle_timeout: parsed.idle_timeout_s.map(Duration::from_secs),
                now_ms,
            },
            move || load_scope(&store, &namespace, &scope, version),
        )?;
        let version = outcome.snapshot_version;
        Ok(self.done(version, serde_json::to_value(outcome)?))
    }

    fn session_refresh(
        &self,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<Envelope, EhError> {
        #[derive(Deserialize)]
        struct Args {
            graph_session_id: String,
            #[serde(default)]
            to_version: Option<u64>,
        }
        let parsed: Args = serde_json::from_value(args.clone())
            .map_err(|err| EhError::invalid(format!("graph.session.refresh: {err}")))?;
        let info = self.sessions.info(&parsed.graph_session_id, now_ms)?;
        self.require(caller, &info.namespace, false)?;
        let store = self.store.clone();
        let namespace = info.namespace.clone();
        let scope: Scope = serde_json::from_str(&info.scope).unwrap_or(Scope::Full);
        let outcome = self
            .sessions
            .refresh(&parsed.graph_session_id, now_ms, move |_current| {
                let version = parsed.to_version;
                load_scope(&store, &namespace, &scope, version)
            })?;
        let version = outcome.snapshot_version;
        Ok(self.done(version, serde_json::to_value(outcome)?))
    }

    fn session_close(
        &self,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<Envelope, EhError> {
        let id = required_session(args)?;
        let info = self.sessions.info(&id, now_ms)?;
        self.require(caller, &info.namespace, false)?;
        let outcome = self.sessions.close(&id, now_ms)?;
        Ok(self.done(info.snapshot_version, serde_json::to_value(outcome)?))
    }

    fn session_info(
        &self,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<Envelope, EhError> {
        let id = required_session(args)?;
        let info = self.sessions.info(&id, now_ms)?;
        self.require(caller, &info.namespace, false)?;
        Ok(self.done(info.snapshot_version, serde_json::to_value(info)?))
    }

    fn session_list(
        &self,
        args: &Value,
        caller: &Caller,
        now_ms: i64,
    ) -> Result<Envelope, EhError> {
        #[derive(Deserialize, Default)]
        struct Args {
            #[serde(default)]
            namespace: Option<String>,
            #[serde(default)]
            owner: Option<String>,
        }
        let parsed: Args = if args.is_null() {
            Args::default()
        } else {
            serde_json::from_value(args.clone())
                .map_err(|err| EhError::invalid(format!("graph.session.list: {err}")))?
        };
        if let Some(namespace) = &parsed.namespace {
            self.require(caller, namespace, false)?;
        }
        let mut sessions =
            self.sessions
                .list(parsed.namespace.as_deref(), parsed.owner.as_deref(), now_ms)?;
        if !caller.read_all {
            sessions.retain(|session| caller.can_read(&session.namespace));
        }
        Ok(Envelope::success(
            &self.identity,
            None,
            json!({"sessions": sessions}),
        ))
    }

    fn instance_info(&self) -> Result<Envelope, EhError> {
        let namespaces: Vec<_> = self
            .store
            .summaries()?
            .into_iter()
            .map(|summary| {
                json!({
                    "namespace": summary.namespace,
                    "head_version": summary.head_version,
                    "sealed_version": summary.sealed_version,
                    "nodes": summary.nodes,
                    "edges": summary.edges,
                    "graph_bytes": summary.graph_bytes,
                })
            })
            .collect();
        Ok(Envelope::success(
            &self.identity,
            None,
            json!({
                "instance_id": self.identity.instance_id,
                "domain": self.identity.domain,
                "role": self.identity.role.as_str(),
                "build": self.build,
                "features": ["cypher", "transactions", "expect", "serializable_commits"],
                "open_transactions": self.txs.open(),
                "budgets": {
                    "global_bytes": self.global_bytes,
                    "per_session_bytes": self.per_session_bytes,
                    "resident_graph_bytes": self.resident_graph_bytes,
                },
                "namespaces": namespaces,
            }),
        ))
    }

    fn backup_status(&self, args: &Value, caller: &Caller) -> Result<Envelope, EhError> {
        #[derive(Deserialize, Default)]
        struct Args {
            #[serde(default)]
            namespace: Option<String>,
        }
        let parsed: Args = if args.is_null() {
            Args::default()
        } else {
            serde_json::from_value(args.clone())
                .map_err(|err| EhError::invalid(format!("graph.backup.status: {err}")))?
        };
        if let Some(namespace) = &parsed.namespace {
            self.require(caller, namespace, false)?;
        }
        let checkpoint = self.backup.checkpoint()?;
        let now = now_ms();
        let mut rows = Vec::new();
        for summary in self.store.summaries()? {
            if parsed
                .namespace
                .as_ref()
                .is_some_and(|name| name != &summary.namespace)
            {
                continue;
            }
            if !caller.can_read(&summary.namespace) {
                continue;
            }
            let saved: Option<&NamespaceCheckpoint> = checkpoint
                .as_ref()
                .and_then(|item| item.namespaces.get(&summary.namespace));
            let (lag_versions, lag_seconds) = ehgraph_backup::lag(summary.head_version, saved, now);
            rows.push(json!({
                "namespace": summary.namespace,
                "head_version": summary.head_version,
                "backed_up_version": saved.map(|item| item.backed_up_version).unwrap_or(0),
                "lag_versions": lag_versions,
                "lag_seconds": lag_seconds,
                "shipped_at_ms": saved.map(|item| item.shipped_at_ms),
            }));
        }
        Ok(Envelope::success(
            &self.identity,
            None,
            json!({"namespaces": rows}),
        ))
    }

    fn with_graph<T>(
        &self,
        located: &Located,
        now_ms: i64,
        f: impl FnOnce(&SessionGraph) -> Result<T, EhError>,
    ) -> Result<(u64, T), EhError> {
        if let Some(session_id) = &located.graph_session_id {
            let mut slot = None;
            self.sessions.read(session_id, now_ms, |graph| {
                slot = Some(match f(graph) {
                    Ok(value) => Ok((graph.version, value)),
                    Err(err) => Err(err),
                });
            })?;
            return slot
                .unwrap_or_else(|| Err(EhError::unavailable("session read produced no result")));
        }
        let head = self.store.head(&located.namespace)?;
        if located.version.is_none_or(|version| version == head) {
            let view = self.head_view(&located.namespace)?;
            let version = view.version;
            let result = f(&view);
            self.head_views.release(view);
            return Ok((version, result?));
        }
        let materialized = self.store.graph_at(&located.namespace, located.version)?;
        let graph = SessionGraph::from_materialized(&materialized)?;
        let version = graph.version;
        Ok((version, f(&graph)?))
    }

    /// The view at head. Reuses the cached view when it is current, advances it by
    /// the commits it missed when it can, and rebuilds otherwise. Every view this
    /// returns is one complete version, and a published view is never changed.
    pub(crate) fn head_view(&self, namespace: &str) -> Result<Arc<SessionGraph>, EhError> {
        if let Some(view) = self.advance_cached(namespace)? {
            return Ok(view);
        }
        // Concurrent misses share one rebuild.
        self.head_views.coalesce(
            namespace,
            &|| self.store.head(namespace),
            &|| self.advance_cached(namespace),
            &|| self.rebuild_head_view(namespace),
        )
    }

    /// The head view from the cache, without a rebuild: a parked compacted view
    /// caught up to head, else the cached view as is or advanced. `None` when
    /// there is no cached view or it cannot be advanced (a ring gap, a change the
    /// delta does not patch, or a delta over the limit).
    fn advance_cached(&self, namespace: &str) -> Result<Option<Arc<SessionGraph>>, EhError> {
        // A background compaction finished behind head: catch it up and prefer
        // it (a small delta over a fresh base). On a ring gap, use the cached view.
        // A parked view that is not used holds the only reference to its base:
        // retire it to the background thread instead of dropping it here.
        if let Some(parked) = self.head_views.take_parked(namespace) {
            let caught_up = match self.store.changes_since(namespace, parked.version) {
                Ok(Some((_, batches))) => parked
                    .advance(&batches, parked.delta_limit())
                    .map(|view| (view, !batches.is_empty())),
                Ok(None) => None,
                Err(err) => {
                    self.head_views.retire(vec![parked], None);
                    return Err(err);
                }
            };
            match caught_up {
                Some((view, advanced)) => {
                    if advanced {
                        self.head_views
                            .inner
                            .advances
                            .fetch_add(1, Ordering::Relaxed);
                    }
                    return Ok(Some(self.publish_view(namespace, Arc::new(view))));
                }
                None => self.head_views.retire(vec![parked], None),
            }
        }
        let Some(cached) = self.head_views.cached(namespace) else {
            return Ok(None);
        };
        // Head and the batches up to it are read together under the store lock,
        // so the advanced view is exactly that head, whatever commits race us.
        let Some((_, batches)) = self.store.changes_since(namespace, cached.version)? else {
            return Ok(None);
        };
        if batches.is_empty() {
            return Ok(Some(cached));
        }
        let Some(view) = cached.advance(&batches, cached.delta_limit()) else {
            return Ok(None);
        };
        self.head_views
            .inner
            .advances
            .fetch_add(1, Ordering::Relaxed);
        let view = self.publish_view(namespace, Arc::new(view));
        // A large delta: compact it in the background before it hits the limit.
        self.head_views
            .maybe_compact(namespace, &view, self.per_session_bytes);
        Ok(Some(view))
    }

    /// Build the head view from the store (the single-flight leader's work).
    ///
    /// First predicts the view's size from the store's O(1) footprint of the
    /// namespace ([`SessionGraph::estimate_from_store`], calibrated a little low).
    /// Over `per_session_bytes` it cannot be cached, so it is built for this call
    /// (and its single-flight waiters) only: recent-commit tracking stays off,
    /// the view is never published (an older cached one is evicted, as an
    /// oversized publish does), and it is counted in
    /// [`HeadViews::uncached`] with a rate-limited warning. The built view's
    /// exact size is still checked when a predicted-to-fit view is published;
    /// one over the budget then is not cached either, and is counted the same.
    ///
    /// Either way, a cached (and parked) view that would not fit the budget
    /// beside the predicted one is evicted and dropped before the build
    /// ([`HeadViews::evict_for_rebuild`]), so this rebuild never holds the old
    /// and the new copy past `per_session_bytes` at once.
    fn rebuild_head_view(&self, namespace: &str) -> Result<Arc<SessionGraph>, EhError> {
        let footprint = self.store.head_footprint(namespace)?;
        let predicted = SessionGraph::estimate_from_store(
            footprint.graph_bytes,
            footprint.nodes,
            footprint.edges,
            footprint.edge_id_bytes,
        );
        let cacheable = predicted <= self.per_session_bytes;
        if cacheable {
            // Keep this namespace's commits from here on, so the view built below
            // can advance; on before the read, so no commit after its version is
            // missed. `publish_view` turns it off again if the view is not cached.
            self.store.track_recent_commits(namespace, true)?;
        }
        let evicted =
            self.head_views
                .evict_for_rebuild(namespace, predicted, self.per_session_bytes);
        // Copy only the element lists out of the live graph, under the store lock,
        // with the version they belong to; build the view after the lock is
        // released. No intermediate clone of the whole graph (noetl/ehgraph#43).
        let built = self
            .store
            .with_head(namespace, |graph| {
                (graph.version, graph.node_list(), graph.edge_list())
            })
            .and_then(|(version, nodes, edges)| SessionGraph::from_lists(version, nodes, edges));
        let view = match built {
            Ok(view) => Arc::new(view),
            Err(err) => {
                // The eviction left the namespace without a view: nothing would
                // advance from its recent commits (unless a racing reader cached
                // one, whose next advance then rebuilds and turns tracking on).
                if evicted && self.head_views.cached(namespace).is_none() {
                    let _ = self.store.track_recent_commits(namespace, false);
                }
                return Err(err);
            }
        };
        self.head_views
            .inner
            .rebuilds
            .fetch_add(1, Ordering::Relaxed);
        if cacheable {
            // Predicted to fit, but the exact size decides: over the budget it
            // is served uncached like a view predicted over it (and counted).
            let bytes = view.resident_bytes;
            let view = self.publish_view(namespace, view);
            if bytes > self.per_session_bytes {
                self.head_views
                    .note_uncached(namespace, bytes, self.per_session_bytes);
            }
            return Ok(view);
        }
        // Not cached. With a budget of 0 nothing fits, so this only evicts an
        // older cached or parked view and raises the version floor, exactly as
        // publishing an oversized view does, and turns tracking off when the
        // namespace is left without a cached view.
        if self.head_views.publish(namespace, &view, 0) {
            let _ = self.store.track_recent_commits(namespace, false);
        }
        self.head_views
            .note_uncached(namespace, predicted, self.per_session_bytes);
        Ok(view)
    }

    /// Cache `view` unless a newer one is cached already (versions only move
    /// forward) or it is over `per_session_bytes`. When the namespace is left with
    /// no cached view, the store stops keeping its recent commits (nothing would
    /// advance from them).
    fn publish_view(&self, namespace: &str, view: Arc<SessionGraph>) -> Arc<SessionGraph> {
        if self
            .head_views
            .publish(namespace, &view, self.per_session_bytes)
        {
            // A racing reader may cache a view after this; its next advance then
            // finds no batches and rebuilds, which turns tracking back on.
            let _ = self.store.track_recent_commits(namespace, false);
        }
        view
    }

    /// Point read at head straight from the live graph: no view, no copy.
    fn head_lookup<T>(
        &self,
        located: &Located,
        f: impl FnOnce(&ehgraph_store::MaterializedGraph) -> Option<T>,
    ) -> Option<Result<(u64, Option<T>), EhError>> {
        if located.graph_session_id.is_some() || located.version.is_some() {
            return None;
        }
        Some(
            self.store
                .with_head(&located.namespace, |graph| (graph.version, f(graph))),
        )
    }

    /// [`Caller::require`]: the one authorization check of every tool.
    pub(crate) fn require(
        &self,
        caller: &Caller,
        namespace: &str,
        write: bool,
    ) -> Result<(), EhError> {
        caller.require(namespace, write)
    }

    pub(crate) fn done(&self, version: u64, data: Value) -> Envelope {
        Envelope::success(&self.identity, Some(version), data)
    }

    pub(crate) fn page(
        &self,
        version: u64,
        data: Value,
        truncated: bool,
        cursor: Option<String>,
    ) -> Envelope {
        self.done(version, data).with_page(truncated, cursor)
    }
}

/// How many times an auto-commit Cypher write is run before a serialization
/// conflict is returned to the caller.
const AUTOCOMMIT_ATTEMPTS: u32 = 3;

/// Result of one Cypher statement: the version it read (or wrote), its typed
/// rows, and the write operations it committed.
#[derive(Debug, Clone)]
pub struct CypherRun {
    pub graph_version: u64,
    pub outcome: ehgraph_cypher::Outcome,
    pub writes: Vec<Value>,
}

struct Located {
    namespace: String,
    graph_session_id: Option<String>,
    version: Option<u64>,
    id: Option<String>,
}

fn locate(args: &Value) -> Result<Located, EhError> {
    #[derive(Deserialize)]
    struct Args {
        namespace: String,
        #[serde(default)]
        id: Option<String>,
        #[serde(default)]
        graph_session_id: Option<String>,
        #[serde(default)]
        version: Option<u64>,
    }
    let parsed: Args =
        serde_json::from_value(args.clone()).map_err(|err| EhError::invalid(err.to_string()))?;
    if parsed.id.as_deref().is_none() {
        return Err(EhError::invalid("id is required"));
    }
    Ok(Located {
        namespace: parsed.namespace,
        graph_session_id: parsed.graph_session_id,
        version: parsed.version,
        id: parsed.id,
    })
}

/// The optional `expect` argument of a write tool.
fn parse_expect(args: &Value, tool: &str) -> Result<ehgraph_core::Expect, EhError> {
    match args.get("expect") {
        None | Some(Value::Null) => Ok(Default::default()),
        Some(value) => serde_json::from_value(value.clone())
            .map_err(|err| EhError::invalid(format!("{tool}: expect: {err}"))),
    }
}

fn required_session(args: &Value) -> Result<String, EhError> {
    args.get("graph_session_id")
        .and_then(|value| value.as_str())
        .filter(|id| !id.is_empty())
        .map(str::to_string)
        .ok_or_else(|| EhError::invalid("graph_session_id is required"))
}

fn load_scope(
    store: &Store,
    namespace: &str,
    scope: &Scope,
    version: Option<u64>,
) -> Result<SessionGraph, EhError> {
    let graph = if let Scope::Snapshot { snapshot_id } = scope {
        store.load_snapshot(namespace, snapshot_id)?
    } else {
        store.graph_at(namespace, version)?.apply_scope(scope)?
    };
    SessionGraph::from_materialized(&graph)
}

fn parse_direction(value: &str) -> Result<Direction, EhError> {
    match value {
        "out" => Ok(Direction::Out),
        "in" => Ok(Direction::In),
        "both" => Ok(Direction::Both),
        other => Err(EhError::invalid(format!(
            "direction must be out, in, or both, got {other}"
        ))),
    }
}

fn default_limit() -> usize {
    100
}
fn default_max_nodes() -> usize {
    100
}
pub(crate) fn default_hops() -> u32 {
    16
}
fn default_direction() -> String {
    "out".into()
}

pub fn tool_specs() -> Vec<ToolSpec> {
    let object = |props: &[(&str, &str, bool)]| {
        let mut properties = serde_json::Map::new();
        let mut required = Vec::new();
        for (name, type_name, is_required) in props {
            properties.insert((*name).to_string(), json!({"type": type_name}));
            if *is_required {
                required.push(*name);
            }
        }
        json!({
            "type": "object",
            "properties": properties,
            "required": required,
        })
    };
    vec![
        spec(
            "graph.upsert",
            "Batch upsert nodes and edges.",
            object(&[
                ("namespace", "string", true),
                ("nodes", "array", false),
                ("edges", "array", false),
                ("idempotency_key", "string", false),
                ("source", "string", true),
                ("execution_id", "string", true),
                ("expect", "object", false),
            ]),
        ),
        spec(
            "graph.deactivate",
            "Soft-deactivate elements by id or by source.",
            object(&[
                ("namespace", "string", true),
                ("ids", "array", false),
                ("source", "string", false),
                ("not_seen_since", "integer", false),
                ("execution_id", "string", true),
                ("expect", "object", false),
            ]),
        ),
        spec(
            "graph.snapshot.create",
            "Write an immutable snapshot.",
            object(&[("namespace", "string", true), ("scope", "object", false)]),
        ),
        spec(
            "graph.node",
            "Fetch one node.",
            object(&[
                ("namespace", "string", true),
                ("id", "string", true),
                ("graph_session_id", "string", false),
                ("version", "integer", false),
            ]),
        ),
        spec(
            "graph.edge",
            "Fetch one edge.",
            object(&[
                ("namespace", "string", true),
                ("id", "string", true),
                ("graph_session_id", "string", false),
            ]),
        ),
        spec(
            "graph.query",
            "Filter nodes.",
            object(&[
                ("namespace", "string", true),
                ("type", "string", false),
                ("limit", "integer", false),
                ("graph_session_id", "string", false),
            ]),
        ),
        spec(
            "graph.cypher",
            "Run an openCypher (GQL-aligned) query: MATCH/OPTIONAL MATCH/WHERE/WITH/UNWIND/RETURN, variable-length paths, shortestPath, CREATE/MERGE/SET/REMOVE, DELETE as soft deactivation. Labels are node types; the property `id` is the element id.",
            object(&[
                ("namespace", "string", true),
                ("query", "string", true),
                ("params", "object", false),
                ("active", "string", false),
                ("source", "string", false),
                ("execution_id", "string", false),
                ("idempotency_key", "string", false),
                ("graph_session_id", "string", false),
                ("version", "integer", false),
                ("expect", "object", false),
            ]),
        ),
        spec(
            "graph.tx.begin",
            "Open a multi-statement transaction on a namespace. Statements read the snapshot at begin plus the transaction's own writes; nothing is written until graph.tx.commit. Idle timeout timeout_ms (default 30000).",
            object(&[
                ("namespace", "string", true),
                ("timeout_ms", "integer", false),
                ("source", "string", false),
                ("execution_id", "string", false),
            ]),
        ),
        spec(
            "graph.tx.run",
            "Run one openCypher statement inside a transaction.",
            object(&[
                ("tx_id", "string", true),
                ("query", "string", true),
                ("params", "object", false),
                ("max_rows", "integer", false),
            ]),
        ),
        spec(
            "graph.tx.commit",
            "Commit a transaction atomically as one graph version, only if nothing it read changed since its snapshot (serializable) and every `expect` holds; otherwise VERSION_CONFLICT and nothing is written.",
            object(&[
                ("tx_id", "string", true),
                ("expect", "object", false),
                ("idempotency_key", "string", false),
            ]),
        ),
        spec(
            "graph.tx.rollback",
            "Discard a transaction and everything it wrote.",
            object(&[("tx_id", "string", true)]),
        ),
        spec(
            "graph.neighbors",
            "Edges adjacent to a node.",
            object(&[
                ("namespace", "string", true),
                ("node_id", "string", true),
                ("direction", "string", false),
                ("graph_session_id", "string", false),
            ]),
        ),
        spec(
            "graph.subgraph",
            "Directed k-hop subgraph.",
            object(&[
                ("namespace", "string", true),
                ("seeds", "array", true),
                ("k", "integer", true),
            ]),
        ),
        spec(
            "graph.path",
            "Directed shortest path.",
            object(&[
                ("namespace", "string", true),
                ("src", "string", true),
                ("dst", "string", true),
            ]),
        ),
        spec(
            "graph.snapshot.info",
            "Counts at a version.",
            object(&[("namespace", "string", true), ("version", "integer", false)]),
        ),
        spec(
            "graph.session.open",
            "Load a scope into session memory.",
            object(&[
                ("namespace", "string", true),
                ("owner", "string", true),
                ("scope", "object", false),
            ]),
        ),
        spec(
            "graph.session.refresh",
            "Atomically swap the pinned version.",
            object(&[("graph_session_id", "string", true)]),
        ),
        spec(
            "graph.session.close",
            "End a session.",
            object(&[("graph_session_id", "string", true)]),
        ),
        spec(
            "graph.session.info",
            "Describe one session.",
            object(&[("graph_session_id", "string", true)]),
        ),
        spec(
            "graph.session.list",
            "List sessions.",
            object(&[("namespace", "string", false)]),
        ),
        spec(
            "graph.instance.info",
            "Identity, role, namespaces, budgets.",
            object(&[]),
        ),
        spec(
            "graph.backup.status",
            "Backup lag per namespace.",
            object(&[("namespace", "string", false)]),
        ),
    ]
}

fn spec(name: &'static str, description: &'static str, input_schema: Value) -> ToolSpec {
    ToolSpec {
        name,
        description,
        input_schema,
    }
}

/// Role gate used by the server before it accepts writes. Replicas are refused at startup.
pub fn ensure_primary(role: Role) -> Result<(), EhError> {
    match role {
        Role::Primary => Ok(()),
        Role::Replica | Role::Standby => Err(EhError::new(
            ErrorCode::Unavailable,
            "read replicas and standby are not enabled; Stage 1 needs election and store-side fencing",
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Barrier};
    use std::time::{Duration, Instant};

    use ehgraph_core::{ChangeBatch, EhError, Node, StoredOp};
    use ehgraph_memory::SessionGraph;
    use ehgraph_store::MaterializedGraph;

    use super::{lock, HeadViews};

    /// A view at `version` with `nodes` nodes (more nodes, more bytes).
    fn view(version: u64, nodes: usize) -> Arc<SessionGraph> {
        let nodes = (0..nodes)
            .map(|i| Node {
                id: format!("n{i}"),
                type_name: "T".into(),
                props: BTreeMap::new(),
                origin: None,
                source: "t".into(),
                execution_id: "x".into(),
                first_seen: 1,
                last_seen: 1,
                active: true,
                version_created: 1,
                version_updated: 1,
            })
            .collect();
        Arc::new(
            SessionGraph::from_materialized(&MaterializedGraph::from_elements(
                version,
                nodes,
                vec![],
            ))
            .unwrap(),
        )
    }

    fn cached_version(views: &HeadViews) -> Option<u64> {
        views.cached("lab").map(|v| v.version)
    }

    #[test]
    fn an_older_oversized_view_never_evicts_a_newer_cached_one() {
        let small = view(5, 1);
        let big_old = view(4, 200);
        let max = small.resident_bytes;
        assert!(big_old.resident_bytes > max);
        let views = HeadViews::default();
        assert!(!views.publish("lab", &small, max));
        assert!(!views.publish("lab", &big_old, max), "older: no change");
        assert_eq!(cached_version(&views), Some(5));
        // An older view that fits does not replace the newer one either.
        assert!(!views.publish("lab", &view(3, 1), max));
        assert_eq!(cached_version(&views), Some(5));
        // A newer (or same-version) oversized view does remove it.
        assert!(views.publish("lab", &view(6, 200), max));
        assert_eq!(cached_version(&views), None);
        assert!(!views.publish("lab", &view(7, 1), max));
        assert!(views.publish("lab", &view(7, 200), max));
        assert_eq!(cached_version(&views), None);
    }

    /// Two readers publish at once: a newer view that fits and an older one that
    /// does not. Whatever the interleaving, the newer view stays cached.
    #[test]
    fn concurrent_publication_keeps_the_newest_view() {
        let newer = view(10, 1);
        let older_big = view(9, 200);
        let max = newer.resident_bytes;
        for round in 0..200 {
            let views = Arc::new(HeadViews::default());
            if round % 3 == 0 {
                // A stale view already cached: both candidates race to replace it.
                views.publish("lab", &view(1, 1), max);
            }
            let barrier = Arc::new(Barrier::new(2));
            let handles: Vec<_> = [newer.clone(), older_big.clone()]
                .into_iter()
                .enumerate()
                .map(|(i, candidate)| {
                    let (views, barrier) = (views.clone(), barrier.clone());
                    std::thread::spawn(move || {
                        barrier.wait();
                        if (round + i) % 2 == 0 {
                            std::thread::yield_now();
                        }
                        views.publish("lab", &candidate, max)
                    })
                })
                .collect();
            let uncached: Vec<bool> = handles.into_iter().map(|h| h.join().unwrap()).collect();
            assert_eq!(cached_version(&views), Some(10), "round {round}");
            assert!(!uncached[0], "round {round}: the fitting view is cached");
        }
    }

    fn new_node(id: String, version: u64) -> Node {
        Node {
            id,
            type_name: "T".into(),
            props: BTreeMap::new(),
            origin: None,
            source: "t".into(),
            execution_id: "x".into(),
            first_seen: 1,
            last_seen: 1,
            active: true,
            version_created: version,
            version_updated: version,
        }
    }

    /// `view` advanced by `commits` batches, each creating `per` new nodes.
    fn advanced(view: &SessionGraph, commits: u64, per: usize) -> Arc<SessionGraph> {
        let batches: Vec<Arc<ChangeBatch>> = (1..=commits)
            .map(|i| {
                let version = view.version + i;
                Arc::new(ChangeBatch {
                    namespace: "lab".into(),
                    graph_version: version,
                    idempotency_key: None,
                    body_hash: String::new(),
                    source: "t".into(),
                    execution_id: "t".into(),
                    ts_ms: 1,
                    ops: (0..per)
                        .map(|j| StoredOp::UpsertNode {
                            node: new_node(format!("v{version}-{j}"), version),
                        })
                        .collect(),
                })
            })
            .collect();
        Arc::new(view.advance(&batches, usize::MAX).unwrap())
    }

    const NEED_ZERO: &dyn Fn() -> Result<u64, EhError> = &|| Ok(0);
    const NO_CATCH_UP: &dyn Fn() -> Result<Option<Arc<SessionGraph>>, EhError> = &|| Ok(None);

    fn waiters(views: &HeadViews, namespace: &str) -> usize {
        lock(&views.inner.flights)
            .get(namespace)
            .map_or(0, |f| f.waiters.load(Ordering::SeqCst))
    }

    /// Spin until `n` callers wait on the flight of "lab" (10 s cap).
    fn until_waiters(views: &HeadViews, n: usize) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while waiters(views, "lab") < n {
            assert!(
                Instant::now() < deadline,
                "only {} waiters",
                waiters(views, "lab")
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn concurrent_misses_share_one_rebuild() {
        let views = Arc::new(HeadViews::default());
        let builds = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(16));
        let handles: Vec<_> = (0..16)
            .map(|_| {
                let (views, builds, barrier) = (views.clone(), builds.clone(), barrier.clone());
                std::thread::spawn(move || {
                    barrier.wait();
                    let build = || {
                        builds.fetch_add(1, Ordering::SeqCst);
                        // Hold the flight until every other caller has joined it.
                        until_waiters(&views, 15);
                        Ok(view(3, 4))
                    };
                    views.coalesce("lab", NEED_ZERO, NO_CATCH_UP, &build)
                })
            })
            .collect();
        let results: Vec<Arc<SessionGraph>> = handles
            .into_iter()
            .map(|h| h.join().unwrap().unwrap())
            .collect();
        assert_eq!(builds.load(Ordering::SeqCst), 1, "exactly one rebuild");
        assert!(results.iter().all(|r| Arc::ptr_eq(r, &results[0])));
        assert_eq!(views.rebuilds_coalesced(), 15);
        assert!(lock(&views.inner.flights).is_empty(), "the flight is gone");
    }

    #[test]
    fn a_panicking_leader_releases_its_waiters() {
        let views = Arc::new(HeadViews::default());
        let builds = Arc::new(AtomicUsize::new(0));
        let barrier = Arc::new(Barrier::new(16));
        let handles: Vec<_> = (0..16)
            .map(|_| {
                let (views, builds, barrier) = (views.clone(), builds.clone(), barrier.clone());
                std::thread::spawn(move || {
                    barrier.wait();
                    let build = || {
                        if builds.fetch_add(1, Ordering::SeqCst) == 0 {
                            until_waiters(&views, 15);
                            panic!("leader dies mid-rebuild");
                        }
                        Ok(view(3, 4))
                    };
                    views.coalesce("lab", NEED_ZERO, NO_CATCH_UP, &build)
                })
            })
            .collect();
        let outcomes: Vec<_> = handles.into_iter().map(|h| h.join()).collect();
        let panicked = outcomes.iter().filter(|o| o.is_err()).count();
        assert_eq!(panicked, 1, "only the leader panics");
        for outcome in outcomes.into_iter().flatten() {
            let view = outcome.expect("a waiter retries and gets a view");
            assert_eq!(view.version, 3);
        }
        assert!(lock(&views.inner.flights).is_empty());
        // A later call leads a fresh flight and succeeds.
        let later = views
            .coalesce("lab", NEED_ZERO, NO_CATCH_UP, &|| Ok(view(4, 1)))
            .unwrap();
        assert_eq!(later.version, 4);
    }

    #[test]
    fn a_waiter_needing_a_newer_version_does_not_take_an_older_result() {
        let views = Arc::new(HeadViews::default());
        let leader = {
            let views = views.clone();
            std::thread::spawn(move || {
                views.coalesce("lab", NEED_ZERO, NO_CATCH_UP, &|| {
                    until_waiters(&views, 1);
                    Ok(view(5, 1))
                })
            })
        };
        // Wait for the leader's flight, then join it needing version 6.
        while lock(&views.inner.flights).is_empty() {
            std::thread::yield_now();
        }
        let got = views
            .coalesce("lab", &|| Ok(6), &|| Ok(Some(view(6, 1))), &|| {
                Ok(view(7, 1))
            })
            .unwrap();
        assert!(got.version >= 6, "got {}", got.version);
        assert_eq!(leader.join().unwrap().unwrap().version, 5);
    }

    #[test]
    fn compacted_views_publish_newest_wins() {
        let max = u64::MAX;
        let views = HeadViews::default();
        let v1 = view(1, 2);
        let v2 = advanced(&v1, 1, 2);
        let v3 = advanced(&v2, 1, 2);
        views.publish("lab", &v3, max);
        // Older than the cached view but newer than its base: parked, not served.
        let c2 = Arc::new(v2.compacted().unwrap());
        views.inner.offer_compacted("lab", c2.clone(), max);
        assert!(Arc::ptr_eq(&views.cached("lab").unwrap(), &v3));
        assert_eq!(views.bytes(), v3.resident_bytes + c2.resident_bytes);
        let parked = views.take_parked("lab").expect("parked");
        assert!(Arc::ptr_eq(&parked, &c2));
        assert!(views.take_parked("lab").is_none(), "taken once");
        // At the cached version: replaces it.
        let c3 = Arc::new(v3.compacted().unwrap());
        views.inner.offer_compacted("lab", c3.clone(), max);
        assert!(Arc::ptr_eq(&views.cached("lab").unwrap(), &c3));
        assert_eq!(c3.delta_len(), 0);
        // No newer than the cached base: discarded (cache never moves back).
        views.inner.offer_compacted("lab", c2.clone(), max);
        views
            .inner
            .offer_compacted("lab", Arc::new(v3.compacted().unwrap()), max);
        assert!(Arc::ptr_eq(&views.cached("lab").unwrap(), &c3));
        assert!(views.take_parked("lab").is_none());
        // Over max bytes: discarded.
        let v4 = advanced(&c3, 1, 2);
        views.publish("lab", &v4, max);
        views
            .inner
            .offer_compacted("lab", Arc::new(v4.compacted().unwrap()), 1);
        assert!(Arc::ptr_eq(&views.cached("lab").unwrap(), &v4));
        // A parked view is dropped once a newer base is published.
        let v5 = advanced(&v4, 1, 2);
        views.publish("lab", &v5, max);
        views
            .inner
            .offer_compacted("lab", Arc::new(v4.compacted().unwrap()), max);
        assert!(views.take_parked("lab").is_some());
        views
            .inner
            .offer_compacted("lab", Arc::new(v4.compacted().unwrap()), max);
        views.publish("lab", &Arc::new(v5.compacted().unwrap()), max);
        assert!(views.take_parked("lab").is_none());
        // No cached view: nothing to publish into.
        let other = HeadViews::default();
        other.inner.offer_compacted("lab", c3, max);
        assert!(other.cached("lab").is_none());
    }

    #[test]
    fn a_large_delta_is_compacted_in_the_background() {
        let views = HeadViews::default();
        let base = view(1, 4);
        let small = advanced(&base, 10, 1);
        views.publish("lab", &small, u64::MAX);
        views.maybe_compact("lab", &small, u64::MAX);
        assert!(views.wait_idle());
        assert_eq!(views.compactions(), 0, "below the low-water mark");

        let big = advanced(&small, 1, 130);
        views.publish("lab", &big, u64::MAX);
        views.maybe_compact("lab", &big, u64::MAX);
        // Already queued or running for this namespace: not queued twice.
        views.maybe_compact("lab", &big, u64::MAX);
        assert!(views.wait_idle());
        assert_eq!(views.compactions(), 1);
        assert_eq!(views.compaction_failures(), 0);
        let cached = views.cached("lab").unwrap();
        assert_eq!(cached.version, big.version);
        assert_eq!(cached.delta_len(), 0, "the compacted base replaced it");
        let owned = |g: &SessionGraph| {
            g.nodes()
                .map(|n| n.and_then(|n| n.to_node()))
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        assert_eq!(owned(&cached), owned(&big));
        assert!(!lock(&views.inner.slots)["lab"].compacting);
        // Dropping joins the (idle) worker.
        drop(views);
    }

    /// A compaction's output coexists with the cached view (and any parked
    /// one) while it builds, so it is not scheduled when cached + parked + the
    /// output (the view's size plus 1/8) would exceed the budget (a result that
    /// could never be kept is not built), even though the view alone fits.
    #[test]
    fn a_compaction_whose_second_copy_cannot_fit_is_not_scheduled() {
        let base = view(1, 4);
        let big = advanced(&base, 1, 130);
        let views = HeadViews::default();
        let both = 2 * big.resident_bytes + big.resident_bytes / super::COMPACT_OUTPUT_SLACK;
        let max = both - 1;
        assert!(big.resident_bytes <= max, "the view alone fits");
        views.publish("lab", &big, max);
        views.maybe_compact("lab", &big, max);
        assert!(views.wait_idle());
        assert_eq!((views.compactions(), views.compactions_skipped()), (0, 1));
        assert_eq!(views.compactions_pending(), 0);
        assert!(!lock(&views.inner.slots)["lab"].compacting);
        assert!(Arc::ptr_eq(&views.cached("lab").unwrap(), &big));

        // A parked view counts too: with one, the same room is not enough.
        let parked = view(1, 1);
        lock(&views.inner.slots).get_mut("lab").unwrap().parked = Some(parked.clone());
        views.maybe_compact("lab", &big, both);
        assert!(views.wait_idle());
        assert_eq!((views.compactions(), views.compactions_skipped()), (0, 2));
        assert!(!lock(&views.inner.slots)["lab"].compacting);
        views.maybe_compact("lab", &big, both + parked.resident_bytes);
        assert!(views.wait_idle());
        assert_eq!((views.compactions(), views.compactions_skipped()), (1, 2));
        assert_eq!(views.cached("lab").unwrap().delta_len(), 0);
        drop(views);

        // Room for both: scheduled and run.
        let views = HeadViews::default();
        let max = both;
        views.publish("lab", &big, max);
        views.maybe_compact("lab", &big, max);
        assert!(views.wait_idle());
        assert_eq!((views.compactions(), views.compactions_skipped()), (1, 0));
        assert_eq!(views.cached("lab").unwrap().delta_len(), 0);
    }

    /// Before a synchronous rebuild, the cached and parked views are evicted
    /// (and freed, not queued) when they and the predicted new view would not
    /// fit the budget together; the version floor stays, so an older view still
    /// cannot be cached, while a view at or past the floor can.
    #[test]
    fn a_rebuild_that_cannot_fit_beside_the_cached_view_evicts_it_first() {
        let views = HeadViews::default();
        let cached = view(5, 50);
        let parked = view(4, 10);
        let max = 4 * cached.resident_bytes;
        views.publish("lab", &cached, max);
        lock(&views.inner.slots).get_mut("lab").unwrap().parked = Some(parked.clone());
        let held = cached.resident_bytes + parked.resident_bytes;
        let (weak_cached, weak_parked) = (Arc::downgrade(&cached), Arc::downgrade(&parked));
        drop((cached, parked));

        // Room for both: nothing evicted.
        assert!(!views.evict_for_rebuild("lab", max - held, max));
        assert!(views.cached("lab").is_some());
        // Not unknown namespaces either.
        assert!(!views.evict_for_rebuild("other", u64::MAX, max));

        // One byte more: both leave the slot and are dropped right away.
        assert!(views.evict_for_rebuild("lab", max - held + 1, max));
        assert!(views.cached("lab").is_none());
        assert!(
            weak_cached.upgrade().is_none(),
            "dropped before the rebuild"
        );
        assert!(
            weak_parked.upgrade().is_none(),
            "dropped before the rebuild"
        );
        assert_eq!(views.bytes(), 0);
        // Nothing left to evict.
        assert!(!views.evict_for_rebuild("lab", u64::MAX, max));
        // The floor stayed at version 5: older views are refused, the rebuilt
        // one (at head, not older) is cached.
        assert!(views.publish("lab", &view(4, 1), max));
        assert!(!views.publish("lab", &view(5, 1), max));
        assert_eq!(cached_version(&views), Some(5));
    }

    #[test]
    fn at_equal_version_the_fresher_base_wins() {
        let max = u64::MAX;
        let v1 = view(1, 2);
        let v2 = advanced(&v1, 1, 2); // version 2 on base 1
        let c2 = Arc::new(v2.compacted().unwrap()); // version 2 on base 2
        assert_eq!((v2.version, c2.version), (2, 2));
        assert!(c2.base_version() > v2.base_version());

        let views = HeadViews::default();
        views.publish("lab", &c2, max);
        assert!(!views.publish("lab", &v2, max), "still cached");
        assert!(
            Arc::ptr_eq(&views.cached("lab").unwrap(), &c2),
            "an older base does not replace a fresher one"
        );

        let views = HeadViews::default();
        views.publish("lab", &v2, max);
        views.publish("lab", &c2, max);
        assert!(Arc::ptr_eq(&views.cached("lab").unwrap(), &c2));
    }

    #[test]
    fn a_parked_view_must_fit_beside_the_cached_one() {
        let v1 = view(1, 2);
        let v2 = advanced(&v1, 1, 2);
        let v3 = advanced(&v2, 1, 2);
        let c2 = Arc::new(v2.compacted().unwrap());
        let views = HeadViews::default();
        // Each fits alone, both together do not: discarded, counted as skipped.
        let max = v3.resident_bytes + c2.resident_bytes - 1;
        assert!(v3.resident_bytes <= max && c2.resident_bytes <= max);
        views.publish("lab", &v3, max);
        views.inner.offer_compacted("lab", c2.clone(), max);
        assert!(views.take_parked("lab").is_none());
        assert_eq!(views.compactions_skipped(), 1);
        assert_eq!(views.bytes(), v3.resident_bytes);
        // With room for both: parked.
        let max = v3.resident_bytes + c2.resident_bytes;
        views.inner.offer_compacted("lab", c2, max);
        assert!(views.take_parked("lab").is_some());
        assert_eq!(views.compactions_skipped(), 1);
    }

    #[test]
    fn publish_drops_a_parked_view_that_no_longer_fits() {
        let v1 = view(1, 2);
        let v2 = advanced(&v1, 1, 2);
        let v3 = advanced(&v2, 1, 2);
        let v4 = advanced(&v3, 1, 2);
        let c2 = Arc::new(v2.compacted().unwrap());
        assert!(v4.resident_bytes > v3.resident_bytes);
        // Room for v3 + c2 but not v4 + c2.
        let max = v3.resident_bytes + c2.resident_bytes;
        assert!(v4.resident_bytes <= max);
        let views = HeadViews::default();
        views.publish("lab", &v3, max);
        views.inner.offer_compacted("lab", c2.clone(), max);
        assert_eq!(views.bytes(), v3.resident_bytes + c2.resident_bytes);
        // A bigger view on the same base: the parked view no longer fits beside it.
        views.publish("lab", &v4, max);
        assert!(Arc::ptr_eq(&views.cached("lab").unwrap(), &v4));
        assert!(views.take_parked("lab").is_none());
        assert!(views.bytes() <= max);

        // With room for both, the parked view survives the publish.
        let max = u64::MAX;
        let views = HeadViews::default();
        views.publish("lab", &v3, max);
        views.inner.offer_compacted("lab", c2.clone(), max);
        views.publish("lab", &v4, max);
        assert!(Arc::ptr_eq(&views.take_parked("lab").unwrap(), &c2));
    }

    #[test]
    fn the_version_floor_survives_an_eviction() {
        let small = view(5, 1);
        let max = small.resident_bytes;
        let views = HeadViews::default();
        views.publish("lab", &small, max);
        // A newer view too big to cache empties the slot but raises the floor.
        assert!(views.publish("lab", &view(6, 200), max));
        assert_eq!(cached_version(&views), None);
        // A delayed older publisher cannot cache an older version now.
        assert!(
            views.publish("lab", &view(5, 1), max),
            "refused, still empty"
        );
        assert_eq!(cached_version(&views), None);
        // Nor can a compaction (nothing cached to replace or park beside).
        views
            .inner
            .offer_compacted("lab", Arc::new(small.compacted().unwrap()), max);
        assert_eq!(cached_version(&views), None);
        assert!(views.take_parked("lab").is_none());
        // The floor outlives the compaction flag too.
        views.inner.end_compaction("lab");
        assert_eq!(lock(&views.inner.slots)["lab"].min_version, 6);
        // At or above the floor: cached again.
        assert!(!views.publish("lab", &view(6, 1), max));
        assert_eq!(cached_version(&views), Some(6));
    }

    #[test]
    fn replaced_bases_are_dropped_off_the_request_thread() {
        let max = u64::MAX;
        let v1 = view(1, 2);
        let v2 = advanced(&v1, 1, 2);
        let views = HeadViews::default();
        views.publish("lab", &v2, max);
        let old_base = Arc::downgrade(&v2);
        drop(v2);
        // A view on another base replaces it: the old one goes to the worker.
        let c2 = Arc::new(view(2, 2).compacted().unwrap());
        views.publish("lab", &c2, max);
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while old_base.strong_count() > 0 {
            assert!(std::time::Instant::now() < deadline, "never dropped");
            std::thread::yield_now();
        }
        assert!(Arc::ptr_eq(&views.cached("lab").unwrap(), &c2));
        drop(v1);
    }

    #[test]
    fn stale_queued_jobs_are_skipped_at_dequeue() {
        let max = u64::MAX;
        let v1 = view(1, 2);
        let v2 = advanced(&v1, 1, 2);
        let job = |view: &Arc<SessionGraph>| super::CompactJob {
            namespace: "lab".into(),
            view: view.clone(),
            max_bytes: max,
        };
        let views = HeadViews::default();
        // Not cached (evicted while queued).
        views.inner.pending.fetch_add(1, Ordering::SeqCst);
        views.inner.run_job(job(&v2));
        assert_eq!((views.compactions(), views.compactions_skipped()), (0, 1));
        // Cached view already on a newer base than the job's.
        let c2 = Arc::new(v2.compacted().unwrap());
        views.publish("lab", &c2, max);
        views.inner.pending.fetch_add(1, Ordering::SeqCst);
        views.inner.run_job(job(&v2));
        assert_eq!((views.compactions(), views.compactions_skipped()), (0, 2));
        assert!(Arc::ptr_eq(&views.cached("lab").unwrap(), &c2));
        // Still wanted: runs.
        let v3 = advanced(&c2, 1, 2);
        views.publish("lab", &v3, max);
        views.inner.pending.fetch_add(1, Ordering::SeqCst);
        views.inner.run_job(job(&v3));
        assert_eq!((views.compactions(), views.compactions_skipped()), (1, 2));
        assert_eq!(views.cached("lab").unwrap().delta_len(), 0);
        assert_eq!(views.compactions_pending(), 0);
    }

    use super::Work;

    /// Spin (up to 30 s) until `done`.
    fn eventually(what: &str, done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        while !done() {
            assert!(std::time::Instant::now() < deadline, "timed out: {what}");
            std::thread::yield_now();
        }
    }

    #[test]
    fn the_worker_is_busy_for_retires_too_and_only_then_idle() {
        let views = HeadViews::default();
        let retired = view(1, 50);
        let weak = Arc::downgrade(&retired);
        assert!(views.send(Work::Retire(vec![retired])).is_ok());
        // `busy` falls to 0 only after the retired view is dropped.
        eventually("retire processed", || {
            views.inner.busy.load(Ordering::SeqCst) == 0
        });
        assert_eq!(weak.strong_count(), 0);
    }

    #[test]
    fn drop_detaches_a_worker_busy_with_a_retire() {
        let views = HeadViews::default();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (started, running) = std::sync::mpsc::channel::<()>();
        // Stands in for a slow retire: holds the worker until released.
        let slow = Work::Run(Box::new(move || {
            let _ = started.send(());
            let _ = released.recv();
        }));
        assert!(views.send(slow).is_ok());
        running.recv().unwrap();
        let retired = view(1, 50);
        let weak = Arc::downgrade(&retired);
        assert!(views.send(Work::Retire(vec![retired])).is_ok());
        assert_eq!(views.inner.busy.load(Ordering::SeqCst), 2);
        let inner = views.inner.clone();
        // Drop returns while the worker is still busy (it would hang if it joined).
        let (dropped, done) = std::sync::mpsc::channel::<()>();
        std::thread::spawn(move || {
            drop(views);
            let _ = dropped.send(());
        });
        done.recv_timeout(Duration::from_secs(30))
            .expect("drop joined a busy worker");
        assert!(weak.strong_count() > 0, "retire still queued");
        // The detached worker drains its queue and exits.
        release.send(()).unwrap();
        eventually("retire drained", || weak.strong_count() == 0);
        eventually("worker idle", || inner.busy.load(Ordering::SeqCst) == 0);
    }

    /// noetl/ehgraph#43: a base replaced while the worker is busy (a long
    /// compaction) is dropped at once, not queued behind the worker.
    #[test]
    fn a_replaced_base_is_not_queued_behind_a_busy_worker() {
        let max = u64::MAX;
        let views = HeadViews::default();
        let old = view(1, 50);
        views.publish("lab", &old, max);
        let old_base = Arc::downgrade(&old);
        drop(old);
        // Stands in for a long compaction: holds the worker until released (or
        // until the test fails and drops `release`).
        let (started, running) = std::sync::mpsc::channel::<()>();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let slow = Work::Run(Box::new(move || {
            let _ = started.send(());
            let _ = released.recv();
        }));
        assert!(views.send(slow).is_ok());
        running
            .recv_timeout(Duration::from_secs(30))
            .expect("worker blocked");
        // A rebuild publishes a view on a new base while the worker is blocked.
        let rebuilt = view(2, 2);
        views.publish("lab", &rebuilt, max);
        // The old base is freed with the worker still blocked, nothing queued
        // behind it.
        eventually("old base dropped while the worker is blocked", || {
            old_base.strong_count() == 0
        });
        assert_eq!(
            views.inner.busy.load(Ordering::SeqCst),
            1,
            "only the blocker"
        );
        assert_eq!(
            views.inner.worker_retires.load(Ordering::SeqCst),
            0,
            "not retired by the worker"
        );
        eventually("retire thread done", || {
            views.inner.retire_threads.load(Ordering::SeqCst) == 0
        });
        assert!(Arc::ptr_eq(&views.cached("lab").unwrap(), &rebuilt));
        release.send(()).unwrap();
        eventually("worker idle", || {
            views.inner.busy.load(Ordering::SeqCst) == 0
        });
        // Idle again: a retire goes back to the worker (no retire thread).
        let newer = view(3, 2);
        views.publish("lab", &newer, max);
        let rebuilt_base = Arc::downgrade(&rebuilt);
        drop(rebuilt);
        eventually("retired by the worker", || {
            views.inner.worker_retires.load(Ordering::SeqCst) == 1
        });
        eventually("rebuilt base dropped", || rebuilt_base.strong_count() == 0);
        assert_eq!(views.inner.retire_threads.load(Ordering::SeqCst), 0);
    }

    /// The idle check and the enqueue of a retire are one decision under the
    /// worker lock: with work already queued or running at that moment (here a
    /// running blocker and a queued probe, standing in for a compaction another
    /// namespace queued after a caller's first look), the views are handed back
    /// rather than queued behind it; with the worker idle, the worker takes them.
    ///
    /// The atomicity itself (no compaction slipping in between the idle check and
    /// the send) comes from `send_retire_if_idle` reading `busy` and enqueueing in
    /// one hold of the worker lock, which every enqueue also takes, and from
    /// `busy` being raised before an item is visible to the worker. A test cannot
    /// force that interleaving, so this one does not try to reproduce the
    /// check-then-send race; it pins the decision function's outcome in each
    /// state the race could leave behind: idle (queued for the worker), a
    /// compaction already queued behind running work (handed back), and a `Run`
    /// just queued on a fresh worker that may not have picked it up yet (handed
    /// back too: `busy` already counts it).
    #[test]
    fn a_retire_is_queued_for_the_worker_only_when_it_is_idle_at_enqueue() {
        let views = HeadViews::default();
        // Idle (worker not even started): queued, and the worker drops it.
        let first = view(1, 2);
        let first_weak = Arc::downgrade(&first);
        assert!(views.send_retire_if_idle(vec![first]).is_ok());
        eventually("retired by the worker", || {
            views.inner.worker_retires.load(Ordering::SeqCst) == 1
        });
        assert_eq!(first_weak.strong_count(), 0);
        eventually("worker idle", || {
            views.inner.busy.load(Ordering::SeqCst) == 0
        });
        // A running blocker plus a queued item behind it.
        let (started, running) = std::sync::mpsc::channel::<()>();
        let (release, released) = std::sync::mpsc::channel::<()>();
        assert!(views
            .send(Work::Run(Box::new(move || {
                let _ = started.send(());
                let _ = released.recv();
            })))
            .is_ok());
        running
            .recv_timeout(Duration::from_secs(30))
            .expect("worker blocked");
        let (probed, probe) = std::sync::mpsc::channel::<()>();
        assert!(views
            .send(Work::Run(Box::new(move || {
                let _ = probed.send(());
            })))
            .is_ok());
        assert_eq!(views.inner.busy.load(Ordering::SeqCst), 2);
        let second = view(2, 2);
        let back = views.send_retire_if_idle(vec![second.clone()]);
        assert!(
            back.is_err_and(|v| v.len() == 1 && Arc::ptr_eq(&v[0], &second)),
            "handed back, not queued behind the worker's work"
        );
        assert_eq!(views.inner.busy.load(Ordering::SeqCst), 2, "nothing queued");
        release.send(()).unwrap();
        probe
            .recv_timeout(Duration::from_secs(30))
            .expect("queued item ran");
        eventually("worker idle", || {
            views.inner.busy.load(Ordering::SeqCst) == 0
        });
        assert_eq!(views.inner.worker_retires.load(Ordering::SeqCst), 1);
        assert_eq!(Arc::strong_count(&second), 1, "only the test's handle");

        // A `Run` queued on a fresh worker (its first send starts the thread), the
        // retire decided right after: the worker may or may not have picked the
        // item up yet, but `busy` counted it before it became visible, and the
        // item blocks until released, so either way the retire is handed back.
        let fresh = HeadViews::default();
        let (release, released) = std::sync::mpsc::channel::<()>();
        let (ran, run_done) = std::sync::mpsc::channel::<()>();
        assert!(fresh
            .send(Work::Run(Box::new(move || {
                let _ = released.recv();
                let _ = ran.send(());
            })))
            .is_ok());
        let third = view(3, 2);
        let back = fresh.send_retire_if_idle(vec![third.clone()]);
        assert!(
            back.is_err_and(|v| v.len() == 1 && Arc::ptr_eq(&v[0], &third)),
            "handed back while a queued Run is pending"
        );
        assert_eq!(fresh.inner.busy.load(Ordering::SeqCst), 1, "only the Run");
        release.send(()).unwrap();
        run_done
            .recv_timeout(Duration::from_secs(30))
            .expect("queued Run ran");
        eventually("fresh worker idle", || {
            fresh.inner.busy.load(Ordering::SeqCst) == 0
        });
        assert_eq!(fresh.inner.worker_retires.load(Ordering::SeqCst), 0);
        assert_eq!(Arc::strong_count(&third), 1, "only the test's handle");
    }

    /// An engine over a fresh store in a temp dir (returned, for cleanup) with
    /// the given `per_session_bytes`.
    fn test_engine(per_session_bytes: u64) -> (super::Engine, std::path::PathBuf) {
        use ehgraph_core::InstanceIdentity;
        use ehgraph_memory::{Limits, SessionRegistry};
        use ehgraph_store::{Store, StoreConfig};

        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "ehgraph-api-head-view-{}-{nanos}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(dir.join("data")).unwrap();
        let engine = super::Engine {
            store: Arc::new(Store::open(StoreConfig::for_tests(dir.join("data"))).unwrap()),
            sessions: Arc::new(SessionRegistry::new(Limits::default())),
            identity: InstanceIdentity::primary("ehgraph-test", "test"),
            backup: Arc::new(ehgraph_backup::Backup::new(Arc::new(
                ehgraph_backup::FsStore::new(dir.join("backup")),
            ))),
            build: "test".into(),
            global_bytes: 256 << 20,
            per_session_bytes,
            resident_graph_bytes: 0,
            head_views: HeadViews::default(),
            txs: Default::default(),
        };
        (engine, dir)
    }

    /// Upsert `Device` nodes and `UPLINK` edges into namespace "lab".
    fn write_lab(engine: &super::Engine, nodes: &[&str], edges: &[(&str, &str)], ts: i64) {
        use ehgraph_core::{EdgeInput, NodeInput, WriteRequest};
        engine
            .store
            .upsert(WriteRequest {
                namespace: "lab".into(),
                nodes: nodes
                    .iter()
                    .map(|id| NodeInput {
                        id: (*id).into(),
                        type_name: "Device".into(),
                        props: Default::default(),
                        origin: None,
                        first_seen: Some(ts),
                        last_seen: Some(ts),
                    })
                    .collect(),
                edges: edges
                    .iter()
                    .map(|(src, dst)| EdgeInput {
                        id: None,
                        src: (*src).into(),
                        dst: (*dst).into(),
                        type_name: "UPLINK".into(),
                        props: Default::default(),
                        origin: None,
                        first_seen: Some(ts),
                        last_seen: Some(ts),
                    })
                    .collect(),
                idempotency_key: None,
                source: "head-view-test".into(),
                execution_id: "x".into(),
                ts_ms: ts,
            })
            .unwrap();
    }

    /// noetl/ehgraph#43: `Engine::rebuild_head_view` builds the view from the
    /// head lists read under `store.with_head` (no `graph_at` clone). The view is
    /// exactly the store head, and recent-commit tracking is on before the read,
    /// so the next commit advances it instead of forcing another rebuild.
    #[test]
    fn rebuild_head_view_is_the_store_head_and_then_advances() {
        let (engine, dir) = test_engine(64 << 20);
        let write =
            |nodes: &[&str], edges: &[(&str, &str)], ts: i64| write_lab(&engine, nodes, edges, ts);
        let store_head = || {
            engine
                .store
                .with_head("lab", |g| {
                    (g.version, g.node_list().len(), g.edge_list().len())
                })
                .unwrap()
        };
        write(&["a", "b"], &[("a", "b")], 1);
        write(&["c"], &[("b", "c")], 2);

        let view = engine.rebuild_head_view("lab").unwrap();
        let (version, nodes, edges) = store_head();
        assert_eq!((nodes, edges), (3, 2));
        assert_eq!(view.version, version);
        assert_eq!(view.version, engine.store.head("lab").unwrap());
        assert_eq!((view.node_count(), view.edge_count()), (nodes, edges));
        assert!(Arc::ptr_eq(
            &engine.head_views.cached("lab").unwrap(),
            &view
        ));
        assert_eq!(
            (engine.head_views.rebuilds(), engine.head_views.advances()),
            (1, 0)
        );

        // One more commit: the cached view advances (tracking was on), no rebuild.
        write(&["d"], &[("c", "d")], 3);
        let next = engine.head_view("lab").unwrap();
        let (version, nodes, edges) = store_head();
        assert!(next.version > view.version);
        assert_eq!(next.version, version);
        assert_eq!((next.node_count(), next.edge_count()), (nodes, edges));
        assert_eq!((nodes, edges), (4, 3));
        assert!(next.shares_base(&view), "advanced from the rebuilt view");
        assert!(Arc::ptr_eq(
            &engine.head_views.cached("lab").unwrap(),
            &next
        ));
        assert_eq!(
            (engine.head_views.rebuilds(), engine.head_views.advances()),
            (1, 1)
        );

        drop((view, next, engine));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// noetl/ehgraph#43: a namespace whose view is predicted (from the store's
    /// footprint, before any copy) over `per_session_bytes` is served by a
    /// rebuild for the call only: correct results for sessionless reads and
    /// Cypher writes, nothing cached, no recent commits kept, each such rebuild
    /// counted as uncached. With room in the budget the same namespace is cached
    /// and nothing is counted.
    #[test]
    fn a_view_predicted_over_the_budget_is_served_uncached() {
        use serde_json::json;

        let caller = super::Caller::full("t");
        let cypher = |engine: &super::Engine, query: &str| {
            let envelope = engine.call(
                "graph.cypher",
                &json!({"namespace": "lab", "query": query}),
                &caller,
                10,
            );
            assert!(envelope.ok, "{query}: {envelope:?}");
            envelope.data.unwrap()["rows"].clone()
        };

        let (engine, dir) = test_engine(1);
        write_lab(&engine, &["a", "b"], &[("a", "b")], 1);
        let footprint = engine.store.head_footprint("lab").unwrap();
        assert_eq!((footprint.nodes, footprint.edges), (2, 1));
        assert!(
            SessionGraph::estimate_from_store(
                footprint.graph_bytes,
                footprint.nodes,
                footprint.edges,
                footprint.edge_id_bytes,
            ) > engine.per_session_bytes
        );
        assert_eq!(
            cypher(&engine, "MATCH (d:Device) RETURN count(d)"),
            json!([[2]])
        );
        assert_eq!(engine.head_views.uncached(), 1);
        assert_eq!(engine.head_views.bytes(), 0, "nothing cached");
        assert!(engine.head_views.cached("lab").is_none());
        // Tracking stayed off: a commit now is not kept for an advance.
        write_lab(&engine, &["c"], &[("b", "c")], 2);
        assert_eq!(engine.store.recent_commits_bytes(), 0);
        // The next read sees that write (a fresh uncached rebuild).
        assert_eq!(
            cypher(&engine, "MATCH (d:Device) RETURN count(d)"),
            json!([[3]])
        );
        // A Cypher write runs on an uncached head view too, and commits.
        cypher(&engine, "MATCH (d:Device {id: 'a'}) SET d.n = 7");
        assert_eq!(
            cypher(&engine, "MATCH (d:Device {id: 'a'}) RETURN d.n"),
            json!([[7]])
        );
        // A point read needs no view at all.
        let envelope = engine.call(
            "graph.node",
            &json!({"namespace": "lab", "id": "c"}),
            &caller,
            10,
        );
        assert!(envelope.ok, "{envelope:?}");
        assert_eq!(engine.head_views.uncached(), 4);
        assert_eq!(engine.head_views.rebuilds(), 4);
        assert_eq!(engine.head_views.bytes(), 0);
        assert_eq!(engine.store.recent_commits_bytes(), 0);
        drop(engine);
        let _ = std::fs::remove_dir_all(&dir);

        // The same namespace with room in the budget: cached, never uncached.
        let (engine, dir) = test_engine(64 << 20);
        write_lab(&engine, &["a", "b"], &[("a", "b")], 1);
        assert_eq!(
            cypher(&engine, "MATCH (d:Device) RETURN count(d)"),
            json!([[2]])
        );
        write_lab(&engine, &["c"], &[("b", "c")], 2);
        assert!(engine.store.recent_commits_bytes() > 0, "tracking is on");
        assert_eq!(
            cypher(&engine, "MATCH (d:Device) RETURN count(d)"),
            json!([[3]])
        );
        assert_eq!(engine.head_views.uncached(), 0);
        assert!(engine.head_views.bytes() > 0);
        assert_eq!(
            (engine.head_views.rebuilds(), engine.head_views.advances()),
            (1, 1)
        );
        drop(engine);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The view `rebuild_head_view` would build for "lab" now, and its
    /// prediction from the store's footprint.
    fn lab_view_and_prediction(engine: &super::Engine) -> (SessionGraph, u64) {
        let footprint = engine.store.head_footprint("lab").unwrap();
        let predicted = SessionGraph::estimate_from_store(
            footprint.graph_bytes,
            footprint.nodes,
            footprint.edges,
            footprint.edge_id_bytes,
        );
        let (version, nodes, edges) = engine
            .store
            .with_head("lab", |g| (g.version, g.node_list(), g.edge_list()))
            .unwrap();
        (
            SessionGraph::from_lists(version, nodes, edges).unwrap(),
            predicted,
        )
    }

    /// noetl/ehgraph#43: a synchronous rebuild whose predicted view does not fit
    /// the budget beside the cached one evicts (and frees) the cached view
    /// before it builds, then caches the new view, which fits on its own.
    #[test]
    fn a_synchronous_rebuild_evicts_a_cached_view_that_cannot_fit_beside_it() {
        let (mut engine, dir) = test_engine(64 << 20);
        write_lab(&engine, &["a", "b"], &[("a", "b")], 1);
        let old = engine.head_view("lab").unwrap();
        assert!(Arc::ptr_eq(&engine.head_views.cached("lab").unwrap(), &old));
        let weak = Arc::downgrade(&old);
        let old_bytes = old.resident_bytes;
        drop(old);

        write_lab(&engine, &["c"], &[("b", "c")], 2);
        let (next, predicted) = lab_view_and_prediction(&engine);
        assert!(predicted <= next.resident_bytes, "the prediction is low");
        // The new view fits on its own, not beside the cached one.
        engine.per_session_bytes = next.resident_bytes;
        assert!(old_bytes + predicted > engine.per_session_bytes);

        let rebuilt = engine.rebuild_head_view("lab").unwrap();
        assert!(
            weak.upgrade().is_none(),
            "the old view was dropped in place"
        );
        assert_eq!(rebuilt.version, 2);
        assert!(Arc::ptr_eq(
            &engine.head_views.cached("lab").unwrap(),
            &rebuilt
        ));
        assert_eq!(engine.head_views.uncached(), 0);
        // Tracking stayed on for the new cached view: the next commit advances it.
        write_lab(&engine, &["d"], &[], 3);
        assert!(engine.store.recent_commits_bytes() > 0);
        drop(rebuilt);
        drop(engine);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// noetl/ehgraph#43: a view predicted to fit whose exact size is over the
    /// budget is served uncached and counted like one predicted over it.
    #[test]
    fn a_view_predicted_to_fit_but_over_the_budget_is_counted_uncached() {
        let (mut engine, dir) = test_engine(64 << 20);
        write_lab(&engine, &["a", "b"], &[("a", "b")], 1);
        let (view, predicted) = lab_view_and_prediction(&engine);
        assert!(predicted < view.resident_bytes);
        engine.per_session_bytes = predicted;
        let served = engine.head_view("lab").unwrap();
        assert_eq!(served.version, 1);
        assert_eq!(engine.head_views.uncached(), 1);
        assert!(engine.head_views.cached("lab").is_none());
        assert_eq!(engine.head_views.bytes(), 0);
        drop(served);
        drop(engine);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `graph.tx.begin` on "lab" as a full caller.
    fn begin_lab(engine: &super::Engine) -> Result<crate::tx::TxInfo, EhError> {
        engine.tx_begin(
            &super::Caller::full("t"),
            crate::tx::TxBegin {
                namespace: "lab".into(),
                ..Default::default()
            },
            0,
        )
    }

    /// noetl/ehgraph#43: a BEGIN on a namespace whose head view is not cached
    /// pins a whole copy of the graph; those copies count against the global
    /// budget and a BEGIN that would pass it is refused, until a transaction
    /// ends. Snapshots that share the cached view are not counted, and the
    /// empty graph of a namespace that does not exist yet is never refused.
    #[test]
    fn uncached_transaction_snapshots_are_bounded_by_the_global_budget() {
        use ehgraph_core::ErrorCode;

        let caller = super::Caller::full("t");
        let (mut engine, dir) = test_engine(1);
        write_lab(&engine, &["a", "b"], &[("a", "b")], 1);
        let (view, _) = lab_view_and_prediction(&engine);
        let bytes = view.resident_bytes;
        drop(view);
        engine.global_bytes = bytes + bytes / 2;
        let first = begin_lab(&engine).unwrap();
        assert_eq!(engine.tx_pinned_bytes(), bytes);
        let err = begin_lab(&engine).unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryBudgetExceeded, "{err:?}");
        assert!(err.message.contains("per_session_bytes"), "{err:?}");
        assert_eq!(engine.tx_pinned_bytes(), bytes);
        assert_eq!(engine.txs.open(), 1);
        // Ending the first frees its share.
        assert!(engine.tx_rollback(&caller, &first.tx_id, 0).unwrap());
        assert_eq!(engine.tx_pinned_bytes(), 0);
        let second = begin_lab(&engine).unwrap();
        assert_eq!(engine.tx_pinned_bytes(), bytes);
        // A namespace that does not exist yet: its fresh empty graph is not
        // refused, even with the budget already full.
        let fresh = engine
            .tx_begin(
                &caller,
                crate::tx::TxBegin {
                    namespace: "fresh".into(),
                    ..Default::default()
                },
                0,
            )
            .unwrap();
        assert_eq!(fresh.graph_version, 0);
        assert!(engine.tx_rollback(&caller, &fresh.tx_id, 0).unwrap());
        engine
            .tx_commit(&caller, &second.tx_id, &Default::default(), None, 0)
            .unwrap();
        assert_eq!(engine.tx_pinned_bytes(), 0);
        drop(engine);
        let _ = std::fs::remove_dir_all(&dir);

        // Cached: every BEGIN shares the cached view, nothing is counted.
        let (mut engine, dir) = test_engine(64 << 20);
        write_lab(&engine, &["a", "b"], &[("a", "b")], 1);
        engine.global_bytes = 1;
        for _ in 0..3 {
            begin_lab(&engine).unwrap();
        }
        assert_eq!(engine.txs.open(), 3);
        assert_eq!(engine.tx_pinned_bytes(), 0);
        drop(engine);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// noetl/ehgraph#43: a transaction whose snapshot was the cached base is
    /// counted once the cache drops that base (here a synchronous rebuild
    /// replaces it): it is then the base's only pin, and a BEGIN that would
    /// pass `global_bytes` because of it is refused.
    #[test]
    fn a_tx_snapshot_is_counted_once_its_cached_base_is_displaced() {
        use ehgraph_core::ErrorCode;

        let caller = super::Caller::full("t");
        let (mut engine, dir) = test_engine(64 << 20);
        write_lab(&engine, &["a", "b"], &[("a", "b")], 1);
        let first = begin_lab(&engine).unwrap();
        assert_eq!(engine.tx_pinned_bytes(), 0, "shares the cached base");
        let old_bytes = engine.head_views.cached("lab").unwrap().resident_bytes;

        // A synchronous rebuild caches a new base: the transaction is now the
        // only holder of the old one, and it is counted.
        write_lab(&engine, &["c"], &[], 2);
        let rebuilt = engine.rebuild_head_view("lab").unwrap();
        assert_eq!(rebuilt.version, 2);
        drop(rebuilt);
        assert_eq!(engine.tx_pinned_bytes(), old_bytes);

        // Pinned memory already over `global_bytes`: even a BEGIN on the cached
        // view (it adds nothing today) is refused, since a later displacement
        // would make it one more pinned base. The message names what fills the
        // budget, not `per_session_bytes` (the snapshot is the cached view).
        let global = engine.global_bytes;
        engine.global_bytes = old_bytes - 1;
        let err = begin_lab(&engine).unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryBudgetExceeded, "{err:?}");
        assert!(
            err.message
                .contains("shares the namespace's cached head view"),
            "{err:?}"
        );
        assert!(!err.message.contains("per_session_bytes"), "{err:?}");
        assert_eq!(engine.txs.open(), 1);
        assert_eq!(engine.tx_pinned_bytes(), old_bytes);
        // Under the budget again, the same BEGIN shares the cached view: admitted, free.
        engine.global_bytes = global;
        let shared = begin_lab(&engine).unwrap();
        assert_eq!(engine.tx_pinned_bytes(), old_bytes);
        assert!(engine.tx_rollback(&caller, &shared.tx_id, 0).unwrap());

        // The next BEGIN builds an uncached copy (the view no longer fits the
        // per-session budget): it alone fits `global_bytes`, but not beside the
        // displaced base the first transaction pins.
        assert!(engine.head_views.evict_for_rebuild("lab", u64::MAX, 0));
        engine.per_session_bytes = 1;
        let (view, _) = lab_view_and_prediction(&engine);
        let new_bytes = view.resident_bytes;
        drop(view);
        engine.global_bytes = new_bytes + old_bytes / 2;
        let err = begin_lab(&engine).unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryBudgetExceeded, "{err:?}");
        assert_eq!(engine.txs.open(), 1);
        assert!(engine.tx_rollback(&caller, &first.tx_id, 0).unwrap());
        assert_eq!(engine.tx_pinned_bytes(), 0);
        begin_lab(&engine).unwrap();
        assert_eq!(engine.tx_pinned_bytes(), new_bytes);
        drop(engine);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// noetl/ehgraph#43: transactions sharing one uncached snapshot (concurrent
    /// BEGINs coalesced onto one rebuild) pin one copy and are counted once.
    #[test]
    fn transactions_sharing_one_uncached_snapshot_are_counted_once() {
        use crate::tx::{TxBegin, DEFAULT_TX_TIMEOUT_MS};
        use ehgraph_core::ErrorCode;

        let caller = super::Caller::full("t");
        let (mut engine, dir) = test_engine(1);
        write_lab(&engine, &["a", "b"], &[("a", "b")], 1);
        let shared = engine.head_view("lab").unwrap();
        assert!(engine.head_views.cached("lab").is_none());
        let bytes = shared.resident_bytes;
        engine.global_bytes = bytes + bytes / 2;
        let on_shared = || {
            engine.tx_begin_on(
                &caller,
                TxBegin {
                    namespace: "lab".into(),
                    ..Default::default()
                },
                DEFAULT_TX_TIMEOUT_MS,
                shared.clone(),
                false,
                0,
            )
        };
        on_shared().unwrap();
        on_shared().unwrap();
        assert_eq!(engine.txs.open(), 2);
        assert_eq!(engine.tx_pinned_bytes(), bytes);
        // A third BEGIN building its own copy would pin a second one.
        let err = begin_lab(&engine).unwrap_err();
        assert_eq!(err.code, ErrorCode::MemoryBudgetExceeded, "{err:?}");
        drop(engine);
        drop(shared);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// noetl/ehgraph#43: each advance copies the delta, so transactions at
    /// different versions of one cached base pin distinct deltas. The shared
    /// base is the cache's (not counted); each snapshot's own delta is, added
    /// up, except the cached view's own.
    #[test]
    fn tx_snapshots_on_one_base_count_each_distinct_delta() {
        let (engine, dir) = test_engine(64 << 20);
        write_lab(&engine, &["a", "b"], &[("a", "b")], 1);
        let v1 = engine.head_view("lab").unwrap();

        write_lab(&engine, &["c"], &[], 2);
        begin_lab(&engine).unwrap();
        let v2 = engine.head_views.cached("lab").unwrap();
        assert_eq!(v2.version, 2);
        assert!(v2.shares_base(&v1) && v2.delta_bytes() > 0);
        assert_eq!(engine.tx_pinned_bytes(), 0, "the cached view itself");

        write_lab(&engine, &["d"], &[], 3);
        begin_lab(&engine).unwrap();
        begin_lab(&engine).unwrap();
        let v3 = engine.head_views.cached("lab").unwrap();
        assert_eq!(v3.version, 3);
        assert!(v3.shares_base(&v1) && !v3.shares_delta(&v2));
        assert_eq!(engine.tx_pinned_bytes(), v2.delta_bytes());

        // The cache advances past both: two distinct deltas (the two BEGINs at
        // version 3 share one) on the still cached base.
        write_lab(&engine, &["e"], &[], 4);
        let v4 = engine.head_view("lab").unwrap();
        assert!(v4.shares_base(&v1));
        assert_eq!(engine.txs.open(), 3);
        assert_eq!(
            engine.tx_pinned_bytes(),
            v2.delta_bytes() + v3.delta_bytes()
        );
        drop((v1, v2, v3, v4));
        drop(engine);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn retire_threads_are_capped() {
        let views = HeadViews::default();
        views
            .inner
            .retire_threads
            .store(super::RETIRE_THREADS, Ordering::SeqCst);
        let retired = view(1, 2);
        let back = views.retire_on_thread(vec![retired.clone()]);
        assert!(
            back.is_err_and(|v| Arc::ptr_eq(&v[0], &retired)),
            "handed back"
        );
        assert_eq!(
            views.inner.retire_threads.load(Ordering::SeqCst),
            super::RETIRE_THREADS
        );
        views.inner.retire_threads.store(0, Ordering::SeqCst);
        let weak = Arc::downgrade(&retired);
        assert!(views.retire_on_thread(vec![retired]).is_ok());
        eventually("dropped on the retire thread", || weak.strong_count() == 0);
        eventually("retire thread done", || {
            views.inner.retire_threads.load(Ordering::SeqCst) == 0
        });
    }

    #[test]
    fn a_panicking_job_neither_kills_the_worker_nor_sticks_its_flags() {
        let max = u64::MAX;
        let views = HeadViews::default();
        assert!(views.send(Work::Run(Box::new(|| panic!("boom")))).is_ok());
        let retired = view(1, 2);
        let weak = Arc::downgrade(&retired);
        assert!(views.send(Work::Retire(vec![retired])).is_ok());
        eventually("worker survived", || weak.strong_count() == 0);
        eventually("worker idle", || {
            views.inner.busy.load(Ordering::SeqCst) == 0
        });
        // Still serving: a later compaction runs and clears its flags.
        let v1 = view(1, 2);
        let v2 = advanced(&v1, 1, 2);
        views.publish("lab", &v2, max);
        lock(&views.inner.slots).get_mut("lab").unwrap().compacting = true;
        views.inner.pending.fetch_add(1, Ordering::SeqCst);
        let job = super::CompactJob {
            namespace: "lab".into(),
            view: v2.clone(),
            max_bytes: max,
        };
        assert!(views.send(Work::Compact(job)).is_ok());
        assert!(views.wait_idle());
        assert_eq!(views.compactions(), 1);
        assert!(!lock(&views.inner.slots)["lab"].compacting);
    }

    #[test]
    fn a_running_compaction_gives_up_once_a_newer_base_is_cached() {
        let max = u64::MAX;
        let views = HeadViews::default();
        let v1 = view(1, 2);
        let v2 = advanced(&v1, 1, 2);
        views.publish("lab", &v2, max);
        // Blocks the compaction at its first cancellation check inside
        // `compacted_unless`: past the dequeue `still_wanted` check, building.
        let (started, running) = std::sync::mpsc::channel::<()>();
        let (release, released) = std::sync::mpsc::channel::<()>();
        *lock(&views.inner.cancel_hook) = Some(Box::new(move || {
            let _ = started.send(());
            let _ = released.recv();
        }));
        lock(&views.inner.slots).get_mut("lab").unwrap().compacting = true;
        views.inner.pending.fetch_add(1, Ordering::SeqCst);
        let job = super::CompactJob {
            namespace: "lab".into(),
            view: v2.clone(),
            max_bytes: max,
        };
        assert!(views.send(Work::Compact(job)).is_ok());
        running
            .recv_timeout(Duration::from_secs(30))
            .expect("compaction started building");
        assert_eq!(Arc::strong_count(&v2), 3, "test, cache and job");
        // A synchronous rebuild publishes a newer flat base meanwhile (the
        // worker being busy, the replaced v2 is dropped on a retire thread).
        let rebuilt = view(3, 2);
        views.publish("lab", &rebuilt, max);
        release.send(()).unwrap();
        eventually("worker idle", || {
            views.inner.busy.load(Ordering::SeqCst) == 0
        });
        eventually("retire thread done", || {
            views.inner.retire_threads.load(Ordering::SeqCst) == 0
        });
        // Cancelled mid-build: counted as skipped, nothing published or parked.
        assert_eq!(
            (
                views.compactions(),
                views.compactions_skipped(),
                views.compaction_failures()
            ),
            (0, 1, 0)
        );
        assert!(Arc::ptr_eq(&views.cached("lab").unwrap(), &rebuilt));
        assert!(views.take_parked("lab").is_none());
        assert_eq!(views.bytes(), rebuilt.resident_bytes);
        // The job let go of the old view (only the test's handle is left).
        assert_eq!(Arc::strong_count(&v2), 1);
        assert!(!lock(&views.inner.slots)["lab"].compacting);
        assert_eq!(views.compactions_pending(), 0);
    }

    #[test]
    fn still_wanted_only_while_the_cached_base_is_not_newer() {
        let max = u64::MAX;
        let views = HeadViews::default();
        let v1 = view(1, 2);
        let v2 = advanced(&v1, 1, 2);
        let v3 = advanced(&v2, 1, 2);
        // Nothing cached: not wanted.
        assert!(!views.inner.still_wanted("lab", &v2));
        // Cached on the same base (even a later version): wanted.
        views.publish("lab", &v3, max);
        assert!(views.inner.still_wanted("lab", &v2));
        assert!(views.inner.still_wanted("lab", &v3));
        assert!(!views.inner.still_wanted("other", &v2));
        // A newer flat base cached (a rebuild): no longer wanted.
        views.publish("lab", &view(4, 2), max);
        assert!(!views.inner.still_wanted("lab", &v3));
        // Evicted (a newer view too large to cache): not wanted.
        let views = HeadViews::default();
        views.publish("lab", &v3, max);
        views.publish("lab", &view(5, 200), v3.resident_bytes);
        assert!(views.cached("lab").is_none());
        assert!(!views.inner.still_wanted("lab", &v3));
    }

    #[test]
    fn at_the_floor_version_an_older_base_is_below_the_floor() {
        let v5 = view(5, 1);
        let v6_on_5 = advanced(&v5, 1, 1);
        assert_eq!((v6_on_5.version, v6_on_5.base_version()), (6, 5));
        let max = v6_on_5.resident_bytes.max(v5.resident_bytes);
        let views = HeadViews::default();
        // A flat v6 too big to cache evicts and sets the floor to (6, 6).
        assert!(views.publish("lab", &view(6, 200), max));
        // A same-version view on an older base may not fill the slot.
        assert!(views.publish("lab", &v6_on_5, max));
        assert_eq!(cached_version(&views), None);
        // A flat v6 that fits may.
        assert!(!views.publish("lab", &view(6, 1), max));
        assert_eq!(cached_version(&views), Some(6));
    }

    #[test]
    fn a_waiter_rebuilds_itself_when_the_leader_is_stuck() {
        let views = Arc::new(HeadViews::default());
        let (release, released) = std::sync::mpsc::channel::<()>();
        let leader = {
            let views = views.clone();
            std::thread::spawn(move || {
                views.coalesce("lab", NEED_ZERO, NO_CATCH_UP, &|| {
                    released.recv().unwrap(); // stuck until the test lets go
                    Ok(view(5, 1))
                })
            })
        };
        while lock(&views.inner.flights).is_empty() {
            std::thread::yield_now();
        }
        let builds = AtomicUsize::new(0);
        let got = views
            .coalesce_with(
                "lab",
                NEED_ZERO,
                NO_CATCH_UP,
                &|| {
                    builds.fetch_add(1, Ordering::SeqCst);
                    Ok(view(6, 1))
                },
                Duration::from_millis(20),
            )
            .expect("falls back to its own rebuild, not unavailable");
        assert_eq!(got.version, 6);
        assert_eq!(builds.load(Ordering::SeqCst), 1);
        assert_eq!(views.rebuilds_coalesced(), 0);
        // The stuck flight is still the leader's; it finishes normally.
        assert_eq!(lock(&views.inner.flights).len(), 1);
        release.send(()).unwrap();
        assert_eq!(leader.join().unwrap().unwrap().version, 5);
        assert!(lock(&views.inner.flights).is_empty());
    }
}
