//! The object-store seam a backup ships through.
//!
//! A backup prefix holds three kinds of object, with the same rules on every
//! target:
//!
//! | Object | Write | Why |
//! |---|---|---|
//! | sealed parts, snapshots, `instance.json`, schema files | [`ObjectStore::put_if_absent`] | immutable: a name is never rewritten, so a retried or concurrent ship cannot change a shipped object |
//! | `namespaces/<ns>/manifest.json`, `namespaces/<ns>/head.json` | [`ObjectStore::put`] | replaced whole; the head is written after the objects it names |
//! | `checkpoint.json` | [`ObjectStore::put`] | written last of all, so it never names a version whose objects are missing |
//!
//! Keys are `/`-separated paths relative to the prefix. A `put` must replace the
//! object atomically: a reader sees the old bytes or the new bytes, never a mix.
//!
//! # Consistency contract (piece 3, 4.2, R5-P2-03)
//!
//! Every implementation must provide:
//!
//! 1. **Atomic replace.** `put` replaces an object atomically: a reader sees the old
//!    bytes or the new bytes, never a mix or a truncated object. `put_if_absent` and
//!    `put_file_if_absent` never replace an existing object and never leave a partial
//!    object under the final key.
//! 2. **Real-time read-after-write across keys.** A `get`, `exists`, `sha256` or `list`
//!    that starts after a `put`/`put_if_absent` returned `Ok` observes that write (or a
//!    later one), whatever the key.
//! 3. **Complete listing.** `list` returns every key whose write completed before the
//!    call started. Pagination need not be a snapshot, because keys are only added.
//!
//! Restore's *safety* does not depend on this contract: every cross-object relation it
//! relies on is checked on the captured bytes it writes, so a stale or reordered read
//! makes it retry or refuse, never write an incoherent directory. The contract is what
//! makes a quiescent prefix restore on the first attempt (*progress*). Ship relies on
//! (2) only to read its own previous checkpoint (the format fence) and for
//! [`ObjectStore::sha256`] read-back.
//!
//! - [`FsStore`] meets it on a **local POSIX filesystem**: rename and link are atomic
//!   and immediately visible to later syscalls, and `readdir` reflects completed
//!   renames. It is **not** guaranteed on NFS or SMB (close-to-open semantics,
//!   attribute caches), which is unsupported for a restore that overlaps a ship.
//! - [`crate::gcs::GcsStore`] uses authenticated JSON-API object reads and listing.
//!   Google documents strong global consistency for read-after-write and for object
//!   listing (<https://cloud.google.com/storage/docs/consistency>); that is an external
//!   claim, not something this crate verifies.

use std::collections::HashSet;
use std::fmt;
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};

use ehgraph_core::EhError;
use sha2::{Digest, Sha256};

/// Where a backup lives. Implementations: [`FsStore`] (a directory) and
/// [`crate::gcs::GcsStore`] (a Google Cloud Storage bucket prefix).
///
/// Implementations must meet the consistency contract in the [module
/// documentation](self): (i) `put` replaces atomically; (ii) real-time
/// read-after-write across keys; (iii) `list` returns every key whose write completed
/// before the call started. `FsStore` meets it on local POSIX filesystems (not NFS or
/// SMB); `GcsStore` relies on GCS's documented strong global consistency.
pub trait ObjectStore: Send + Sync + fmt::Debug {
    /// A human-readable location for logs and errors, e.g. `gs://bucket/prefix`.
    fn describe(&self) -> String;

    /// Write `bytes` at `key` unless an object is already there. Returns `true` when
    /// this call wrote it, `false` when it already existed (the existing object is
    /// left alone). Retrying after an ambiguous failure is safe.
    fn put_if_absent(&self, key: &str, bytes: &[u8]) -> Result<bool, EhError>;

    /// [`ObjectStore::put_if_absent`] from a local file. The default reads the file
    /// into memory; [`FsStore`] copies it.
    fn put_file_if_absent(&self, key: &str, src: &Path) -> Result<bool, EhError> {
        if self.exists(key)? {
            return Ok(false);
        }
        self.put_if_absent(key, &fs::read(src)?)
    }

    /// Replace the object at `key` atomically.
    fn put(&self, key: &str, bytes: &[u8]) -> Result<(), EhError>;

    /// The object's bytes, or `None` when there is no object at `key`. Holds the whole
    /// object in memory: use it for the small mutable objects (checkpoint, manifests,
    /// heads, `instance.json`) only; immutable leaves are read with
    /// [`ObjectStore::get_to_writer`].
    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, EhError>;

    /// Stream the object's bytes into `writer` in bounded chunks, never holding the
    /// whole object in memory. Returns `Some(n)` with the number of bytes written, or
    /// `None` when there is no object at `key` (nothing is written). On an error
    /// `writer` may have received a prefix of the object; the caller discards it.
    ///
    /// Errors from the target keep their classification (`UNAVAILABLE` for a
    /// transient failure, `UNAUTHORIZED` / `INVALID_ARGUMENT` for a permanent one); an
    /// error returned by `writer` is reported as `UNAVAILABLE`.
    fn get_to_writer(&self, key: &str, writer: &mut dyn Write) -> Result<Option<u64>, EhError>;

    /// Whether an object exists at `key`.
    fn exists(&self, key: &str) -> Result<bool, EhError>;

    /// Every key under the prefix, relative to it, sorted.
    fn list(&self) -> Result<Vec<String>, EhError>;

    /// SHA-256 of the object's bytes, or `None` when there is no object at `key`.
    /// The default reads the object with [`ObjectStore::get`] and hashes it;
    /// [`FsStore`] and [`crate::gcs::GcsStore`] stream it instead.
    fn sha256(&self, key: &str) -> Result<Option<[u8; 32]>, EhError> {
        Ok(self.get(key)?.map(|bytes| Sha256::digest(&bytes).into()))
    }
}

/// SHA-256 of everything `reader` yields, streamed in 64 KiB chunks.
pub fn sha256_reader(mut reader: impl Read) -> std::io::Result<[u8; 32]> {
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 64 << 10];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => hasher.update(&buf[..n]),
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(hasher.finalize().into())
}

/// Copy everything `reader` yields into `writer` in 64 KiB chunks (one buffer, never
/// the whole object). A read error is mapped with `read_err`; a write error is
/// `UNAVAILABLE` naming `what`. Returns the number of bytes copied.
pub fn copy_stream(
    reader: &mut dyn Read,
    writer: &mut dyn Write,
    what: &str,
    read_err: impl Fn(std::io::Error) -> EhError,
) -> Result<u64, EhError> {
    let mut buf = vec![0u8; 64 << 10];
    let mut total = 0u64;
    loop {
        let n = match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(read_err(err)),
        };
        writer.write_all(&buf[..n]).map_err(|err| {
            EhError::unavailable(format!("could not write the bytes of {what}: {err}"))
        })?;
        total += n as u64;
    }
    writer.flush().map_err(|err| {
        EhError::unavailable(format!("could not write the bytes of {what}: {err}"))
    })?;
    Ok(total)
}

/// A local read error of `path`: permission problems are permanent
/// (`UNAUTHORIZED`), anything else is `UNAVAILABLE` (retryable).
fn fs_read_error(path: &Path, err: std::io::Error) -> EhError {
    if err.kind() == std::io::ErrorKind::PermissionDenied {
        EhError::unauthorized(format!("could not read {}: {err}", path.display()))
    } else {
        EhError::unavailable(format!("could not read {}: {err}", path.display()))
    }
}

/// SHA-256 of a local file, streamed.
pub fn sha256_file(path: &Path) -> Result<[u8; 32], EhError> {
    let file = fs::File::open(path)
        .map_err(|err| EhError::unavailable(format!("could not read {}: {err}", path.display())))?;
    sha256_reader(file)
        .map_err(|err| EhError::unavailable(format!("could not read {}: {err}", path.display())))
}

/// The key for a data-dir-relative path: always `/`-separated.
pub fn key_for(relative: &Path) -> String {
    relative
        .components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

/// Refuse a key that could escape the prefix or the restore directory.
pub(crate) fn check_key(key: &str) -> Result<(), EhError> {
    let bad = key.is_empty()
        || key.starts_with('/')
        || key.contains('\\')
        || key
            .split('/')
            .any(|part| part.is_empty() || part == "." || part == "..");
    if bad {
        return Err(EhError::invalid(format!(
            "backup object key {key:?} is not a relative path"
        )));
    }
    Ok(())
}

/// A backup prefix that is a local (or mounted) directory. This is the original
/// target: `put_if_absent`/`put_file_if_absent` write `<key>.tmp`, fsync it and
/// hard-link it to the final key (atomic no-replace), and `put` writes a temporary
/// file and renames it. Meets the [consistency contract](self) on a local POSIX
/// filesystem only (not NFS or SMB).
///
/// Every directory on the path of an object (the prefix root, its ancestors and the
/// key's own directories) has its entry fsynced in its parent by this handle before
/// the first write into it reports success (`create_dir_durable`); directories a
/// handle already made durable are remembered, so later writes only fsync the
/// object's own directory.
#[derive(Debug, Clone)]
pub struct FsStore {
    root: PathBuf,
    durable: Arc<DurableDirs>,
}

impl FsStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            durable: Arc::default(),
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    fn path(&self, key: &str) -> Result<PathBuf, EhError> {
        check_key(key)?;
        Ok(self.root.join(key))
    }

    /// Make `dir` (the parent of an object) and every component of its path durable.
    fn ensure_dir(&self, dir: &Path) -> Result<(), EhError> {
        create_dir_durable(dir, Some(&*self.durable))
    }
}

impl ObjectStore for FsStore {
    fn describe(&self) -> String {
        self.root.display().to_string()
    }

    /// See [`FsStore::put_file_if_absent`](ObjectStore::put_file_if_absent): the same
    /// atomic no-replace protocol, from memory.
    fn put_if_absent(&self, key: &str, bytes: &[u8]) -> Result<bool, EhError> {
        link_if_absent(
            &self.path(key)?,
            |dir| self.ensure_dir(dir),
            |tmp| tmp.write_all(bytes),
        )
    }

    /// Atomic no-replace (4.1): create missing ancestor directories durably, copy to
    /// `<key>.tmp` (never listed), fsync it, `hard_link` it to the final key (fails if
    /// the key exists), unlink the temporary file and fsync the directory. A crash
    /// leaves at most a `.tmp` file, never a truncated object under the final key.
    ///
    /// `Ok(false)` (already present) is returned only after the destination's parent
    /// directory was fsynced by this call: an earlier attempt may have linked the key
    /// and then failed before its directory fsync, and such a key is not durable yet
    /// (P1: a retry must not mistake it for a durable leaf).
    fn put_file_if_absent(&self, key: &str, src: &Path) -> Result<bool, EhError> {
        link_if_absent(
            &self.path(key)?,
            |dir| self.ensure_dir(dir),
            |tmp| {
                let mut source = fs::File::open(src)?;
                std::io::copy(&mut source, tmp)?;
                Ok(())
            },
        )
    }

    fn put(&self, key: &str, bytes: &[u8]) -> Result<(), EhError> {
        let path = self.path(key)?;
        let parent = path.parent().map(Path::to_path_buf).unwrap_or_default();
        self.ensure_dir(&parent)?;
        atomic_write(&path, bytes)
    }

    fn get(&self, key: &str) -> Result<Option<Vec<u8>>, EhError> {
        let path = self.path(key)?;
        match fs::read(&path) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(fs_read_error(&path, err)),
        }
    }

    fn get_to_writer(&self, key: &str, writer: &mut dyn Write) -> Result<Option<u64>, EhError> {
        let path = self.path(key)?;
        let mut file = match fs::File::open(&path) {
            Ok(file) => file,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(fs_read_error(&path, err)),
        };
        copy_stream(&mut file, writer, key, |err| fs_read_error(&path, err)).map(Some)
    }

    fn exists(&self, key: &str) -> Result<bool, EhError> {
        Ok(self.path(key)?.exists())
    }

    fn list(&self) -> Result<Vec<String>, EhError> {
        let mut out = Vec::new();
        if self.root.exists() {
            walk(&self.root, &self.root, &mut out)?;
        }
        out.sort();
        Ok(out)
    }

    fn sha256(&self, key: &str) -> Result<Option<[u8; 32]>, EhError> {
        let path = self.path(key)?;
        match fs::File::open(&path) {
            Ok(file) => Ok(Some(
                sha256_reader(file).map_err(|err| fs_read_error(&path, err))?,
            )),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(fs_read_error(&path, err)),
        }
    }
}

/// `<dest>.tmp`: an extension `list` skips.
fn tmp_path(dest: &Path) -> PathBuf {
    let mut name = dest.file_name().unwrap_or_default().to_os_string();
    name.push(".tmp");
    dest.with_file_name(name)
}

// ---------------------------------------------------------------------------
// Test hooks (feature `test-hooks`, and this crate's unit tests). Thread-local, so
// tests running in parallel never see each other's faults.

#[cfg(any(test, feature = "test-hooks"))]
thread_local! {
    static LINK_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static AFTER_LINK_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static DIR_SYNC_FAULTS: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
    static DIR_SYNC_FAIL_PATH: std::cell::RefCell<Option<PathBuf>> = const { std::cell::RefCell::new(None) };
    static DIR_SYNC_LOG: std::cell::RefCell<Vec<PathBuf>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Test hook (feature `test-hooks`): on this thread, every fsync of exactly directory
/// `dir` (as this crate names it: canonical for ancestor directories) fails with an
/// injected I/O error until the hook is cleared with `None`. Other directories are
/// fsynced normally.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn testing_fail_dir_sync_of(dir: Option<PathBuf>) {
    DIR_SYNC_FAIL_PATH.with(|path| *path.borrow_mut() = dir);
}

#[cfg(any(test, feature = "test-hooks"))]
fn dir_sync_path_fault(dir: &Path) -> bool {
    DIR_SYNC_FAIL_PATH.with(|path| path.borrow().as_deref() == Some(dir))
}

#[cfg(not(any(test, feature = "test-hooks")))]
fn dir_sync_path_fault(_dir: &Path) -> bool {
    false
}

/// Test hook (feature `test-hooks`): the next `FsStore` put-if-absent on this thread
/// stops after the temporary copy is written and fsynced and before the link, as a
/// crash between copy and link would (the `.tmp` file is left behind).
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn testing_crash_next_link() {
    LINK_FAULT.with(|fault| fault.set(true));
}

/// Test hook (feature `test-hooks`): the next `FsStore` put-if-absent on this thread
/// fails right after its `hard_link` succeeded, before the temporary file is unlinked
/// and before the directory fsync, as a failed unlink would (the final key exists
/// but its directory entry is not durable yet, and the `.tmp` file is left behind).
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn testing_fail_after_next_link() {
    AFTER_LINK_FAULT.with(|fault| fault.set(true));
}

/// Test hook (feature `test-hooks`): the next `count` directory fsyncs `FsStore`
/// performs on this thread fail with an injected I/O error.
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn testing_fail_dir_syncs(count: u32) {
    DIR_SYNC_FAULTS.with(|faults| faults.set(count));
}

/// Test hook (feature `test-hooks`): the directories `FsStore` fsynced successfully on
/// this thread since the last call, in order (the log is cleared).
#[cfg(any(test, feature = "test-hooks"))]
#[doc(hidden)]
pub fn testing_take_dir_syncs() -> Vec<PathBuf> {
    DIR_SYNC_LOG.with(|log| std::mem::take(&mut *log.borrow_mut()))
}

#[cfg(any(test, feature = "test-hooks"))]
fn take_link_fault() -> bool {
    LINK_FAULT.with(|fault| fault.replace(false))
}

#[cfg(not(any(test, feature = "test-hooks")))]
fn take_link_fault() -> bool {
    false
}

#[cfg(any(test, feature = "test-hooks"))]
fn take_after_link_fault() -> bool {
    AFTER_LINK_FAULT.with(|fault| fault.replace(false))
}

#[cfg(not(any(test, feature = "test-hooks")))]
fn take_after_link_fault() -> bool {
    false
}

#[cfg(any(test, feature = "test-hooks"))]
fn take_dir_sync_fault() -> bool {
    DIR_SYNC_FAULTS.with(|faults| {
        let left = faults.get();
        if left > 0 {
            faults.set(left - 1);
            true
        } else {
            false
        }
    })
}

#[cfg(not(any(test, feature = "test-hooks")))]
fn take_dir_sync_fault() -> bool {
    false
}

#[cfg(any(test, feature = "test-hooks"))]
fn record_dir_sync(dir: &Path) {
    DIR_SYNC_LOG.with(|log| log.borrow_mut().push(dir.to_path_buf()));
}

#[cfg(not(any(test, feature = "test-hooks")))]
fn record_dir_sync(_dir: &Path) {}

// ---------------------------------------------------------------------------
// Durable directory operations.

/// Fsync directory `dir`, so the entries created or removed in it are durable. A
/// path with no components (the parent of a bare relative name) is the current
/// directory.
pub(crate) fn sync_dir(dir: &Path) -> Result<(), EhError> {
    let dir = if dir.as_os_str().is_empty() {
        Path::new(".")
    } else {
        dir
    };
    if take_dir_sync_fault() || dir_sync_path_fault(dir) {
        return Err(EhError::unavailable(format!(
            "injected I/O error fsyncing directory {}",
            dir.display()
        )));
    }
    fs::File::open(dir)
        .and_then(|handle| handle.sync_all())
        .map_err(|err| {
            EhError::unavailable(format!(
                "could not fsync directory {}: {err}",
                dir.display()
            ))
        })?;
    record_dir_sync(dir);
    Ok(())
}

/// The directories one [`FsStore`] handle has already made durable (every one of them
/// existed as a directory and its entry was fsynced in its parent by this handle).
#[derive(Debug, Default)]
pub(crate) struct DurableDirs {
    known: Mutex<HashSet<PathBuf>>,
}

impl DurableDirs {
    fn contains(&self, dir: &Path) -> bool {
        self.known
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(dir)
    }

    fn insert(&self, dir: PathBuf) {
        self.known
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(dir);
    }
}

/// `path` made absolute and free of symlinks without requiring it to exist: the
/// deepest existing ancestor is canonicalized and the missing tail (plain names only)
/// is joined back. Returns the canonical path and how many trailing components were
/// missing.
fn canonical_lenient(path: &Path) -> Result<(PathBuf, usize), EhError> {
    let mut tail: Vec<std::ffi::OsString> = Vec::new();
    let mut cursor: PathBuf = if path.as_os_str().is_empty() {
        PathBuf::from(".")
    } else {
        path.to_path_buf()
    };
    let base = loop {
        match fs::symlink_metadata(&cursor) {
            Ok(_) => {
                break fs::canonicalize(&cursor).map_err(|err| {
                    EhError::unavailable(format!(
                        "could not resolve directory {}: {err}",
                        cursor.display()
                    ))
                })?
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                match cursor.components().next_back() {
                    Some(Component::Normal(name)) => tail.push(name.to_os_string()),
                    _ => {
                        return Err(EhError::invalid(format!(
                            "directory {} has a missing component that is not a plain name",
                            path.display()
                        )))
                    }
                }
                cursor = match cursor.parent() {
                    Some(parent) if !parent.as_os_str().is_empty() => parent.to_path_buf(),
                    _ => PathBuf::from("."),
                };
            }
            Err(err) => {
                return Err(EhError::unavailable(format!(
                    "could not inspect {}: {err}",
                    cursor.display()
                )))
            }
        }
    };
    let missing = tail.len();
    let mut out = base;
    for name in tail.into_iter().rev() {
        out.push(name);
    }
    Ok((out, missing))
}

/// Make directory `dir` exist and make **every component of its path** durable:
/// for each component, top-down from the filesystem root, the component is created
/// if it is missing (one `create_dir` at a time, never `create_dir_all`) and its
/// parent directory is then fsynced, **whether this call created it or found it**
/// (P1#1, Codex round 2). A component found already present may have been created by
/// an earlier attempt (or another caller) whose parent fsync failed or never ran, and
/// fsyncing only after a fresh `create_dir` would leave such an entry non-durable
/// forever; so `Ok` always means every entry on the path is durable. Components that
/// `known` already holds (made durable earlier by the same handle, and still a
/// directory) are skipped; a component is recorded only after its parent fsync
/// succeeded.
///
/// The parent fsync is **strict for every component**, created or found, at any
/// depth (P1#1, Codex round 3): every failure, including a permission error opening
/// the parent, is returned and the component is not recorded in `known`. There is no
/// lenient case for pre-existing ancestors: a process may be able to create a child
/// in a directory it cannot open for reading (write and search permission without
/// read), so an attempt can create a component, fail its parent fsync, and leave an
/// entry that only looks pre-existing to the retry.
///
/// A failed parent fsync leaves the new directory in place: the retry finds it and
/// repeats the fsync before it reports success.
pub(crate) fn create_dir_durable(dir: &Path, known: Option<&DurableDirs>) -> Result<(), EhError> {
    let (target, missing) = canonical_lenient(dir)?;
    let chain: Vec<&Path> = {
        let mut chain: Vec<&Path> = target.ancestors().collect();
        chain.reverse();
        chain
    };
    let first_missing = chain.len().saturating_sub(missing);
    for (index, component) in chain.into_iter().enumerate() {
        let Some(parent) = component.parent() else {
            continue; // the filesystem root has no entry of its own
        };
        let is_dir = fs::symlink_metadata(component).is_ok_and(|m| m.file_type().is_dir());
        if is_dir && known.is_some_and(|known| known.contains(component)) {
            continue;
        }
        if !is_dir {
            if index < first_missing {
                // Resolved through `canonicalize`, so it exists, and it is not a
                // directory: nothing can be written under it.
                return Err(EhError::unavailable(format!(
                    "{} is not a directory",
                    component.display()
                )));
            }
            if let Err(err) = fs::create_dir(component) {
                // A concurrent creator won: fsync its parent all the same.
                let raced = err.kind() == std::io::ErrorKind::AlreadyExists && component.is_dir();
                if !raced {
                    return Err(EhError::unavailable(format!(
                        "could not create directory {}: {err}",
                        component.display()
                    )));
                }
            }
        }
        // Strict for created and found components alike: only a successful fsync
        // makes the entry durable and lets it be recorded.
        sync_dir(parent)?;
        if let Some(known) = known {
            known.insert(component.to_path_buf());
        }
    }
    Ok(())
}

/// Remove `path` if it exists; a missing file is not an error.
fn remove_if_present(path: &Path) -> Result<(), EhError> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(EhError::unavailable(format!(
            "could not remove {}: {err}",
            path.display()
        ))),
    }
}

/// Write `<dest>.tmp` with `fill`, fsync it, `hard_link` it to `dest` (atomic
/// no-replace), unlink the temporary file and fsync the directory. `ensure_dir` first
/// makes the destination's directory and every component of its path durable
/// ([`create_dir_durable`]), on both paths below.
///
/// `Ok(false)` when `dest` already exists (seen up front, or the link fails with
/// `AlreadyExists`) — but **only after** any leftover temporary file was removed and
/// the destination's parent directory (and its ancestors' entries) were fsynced
/// successfully by this call. An earlier attempt may have linked `dest` and then
/// failed to unlink the temporary file or to fsync the directory, and its entry is not
/// durable until such an fsync succeeds; until then every call keeps returning the
/// error (P1).
///
/// The temporary file is removed on every other error (an injected crash leaves it,
/// as a real crash would).
fn link_if_absent(
    dest: &Path,
    ensure_dir: impl FnOnce(&Path) -> Result<(), EhError>,
    fill: impl FnOnce(&mut fs::File) -> std::io::Result<()>,
) -> Result<bool, EhError> {
    let parent = dest.parent().map(Path::to_path_buf).unwrap_or_default();
    let tmp = tmp_path(dest);
    if fs::symlink_metadata(dest).is_ok() {
        ensure_dir(&parent)?;
        remove_if_present(&tmp)?;
        sync_dir(&parent)?;
        return Ok(false);
    }
    ensure_dir(&parent)?;
    let written = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&tmp)
        .and_then(|mut file| {
            fill(&mut file)?;
            file.sync_all()
        });
    if let Err(err) = written {
        let _ = fs::remove_file(&tmp);
        return Err(err.into());
    }
    if take_link_fault() {
        return Err(EhError::unavailable(format!(
            "injected crash before linking {}",
            dest.display()
        )));
    }
    let created = match fs::hard_link(&tmp, dest) {
        Ok(()) => true,
        Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => false,
        Err(err) => {
            let _ = fs::remove_file(&tmp);
            return Err(err.into());
        }
    };
    if take_after_link_fault() {
        return Err(EhError::unavailable(format!(
            "injected failure after linking {} (temporary file left, directory not fsynced)",
            dest.display()
        )));
    }
    remove_if_present(&tmp)?;
    sync_dir(&parent)?;
    Ok(created)
}

fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) -> Result<(), EhError> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if entry.file_type()?.is_dir() {
            walk(root, &path, out)?;
        } else if path.extension().is_none_or(|ext| ext != "tmp") {
            out.push(key_for(path.strip_prefix(root).unwrap_or(&path)));
        }
    }
    Ok(())
}

/// Replace `path` atomically: write and fsync a temporary file, rename it over `path`,
/// and fsync the parent directory. The caller has made the parent and its path
/// durable first ([`create_dir_durable`]). A retry after any failure repeats the
/// rename and the fsync, so `Ok` always means the new entry is durable.
fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), EhError> {
    let parent = path.parent().map(Path::to_path_buf).unwrap_or_default();
    let tmp = path.with_extension("tmp");
    {
        let mut file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    sync_dir(&parent)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_relative_and_slash_separated() {
        assert_eq!(
            key_for(Path::new("namespaces/lab/head.json")),
            "namespaces/lab/head.json"
        );
        for bad in ["", "/abs", "a/../b", "a//b", "./a", "a\\b"] {
            assert!(check_key(bad).is_err(), "{bad:?}");
        }
        assert!(check_key("namespaces/lab/parts/0001.part").is_ok());
    }

    #[test]
    fn fs_put_if_absent_never_rewrites() {
        let dir = tempfile::tempdir().unwrap();
        let store = FsStore::new(dir.path());
        assert!(store.put_if_absent("a/b.part", b"one").unwrap());
        assert!(!store.put_if_absent("a/b.part", b"two").unwrap());
        assert_eq!(store.get("a/b.part").unwrap().unwrap(), b"one");
        store.put("a/head.json", b"1").unwrap();
        store.put("a/head.json", b"2").unwrap();
        assert_eq!(store.get("a/head.json").unwrap().unwrap(), b"2");
        assert_eq!(store.get("missing").unwrap(), None);
        assert_eq!(store.list().unwrap(), vec!["a/b.part", "a/head.json"]);
    }

    #[test]
    fn fs_put_file_if_absent_is_no_replace_and_leaves_no_tmp() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src.bin");
        fs::write(&src, b"first").unwrap();
        let store = FsStore::new(dir.path().join("prefix"));
        assert!(store.put_file_if_absent("ns/x.arrow", &src).unwrap());
        fs::write(&src, b"second, longer").unwrap();
        assert!(!store.put_file_if_absent("ns/x.arrow", &src).unwrap());
        assert_eq!(store.get("ns/x.arrow").unwrap().unwrap(), b"first");
        assert!(!dir.path().join("prefix/ns/x.arrow.tmp").exists());
        assert_eq!(store.list().unwrap(), vec!["ns/x.arrow"]);
        let want: [u8; 32] = Sha256::digest(b"first").into();
        assert_eq!(store.sha256("ns/x.arrow").unwrap(), Some(want));
        assert_eq!(store.sha256("ns/none").unwrap(), None);
        // A destination that appears after the existence check (a racing writer) is
        // not replaced: the link fails with AlreadyExists.
        let dest = dir.path().join("prefix/ns/y.arrow");
        fs::write(&dest, b"racer").unwrap();
        assert!(!link_if_absent(&dest, |_| Ok(()), |f| f.write_all(b"mine")).unwrap());
        assert_eq!(fs::read(&dest).unwrap(), b"racer");
        assert!(!dir.path().join("prefix/ns/y.arrow.tmp").exists());
    }

    /// P1: a put-if-absent whose link landed but whose temporary-file unlink or
    /// directory fsync failed must not be reported as a durable existing leaf by a
    /// retry: every retry keeps failing until the destination's parent directory is
    /// fsynced successfully, and only then answers `Ok(false)`.
    #[test]
    fn an_existing_key_is_reported_only_after_its_directory_fsync_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src.bin");
        fs::write(&src, b"leaf bytes").unwrap();
        let root = dir.path().join("prefix");
        let store = FsStore::new(&root);
        let ns_dir = root.join("ns");

        // (a) A failure right after `hard_link` (a failed unlink): the key exists,
        // the temporary file is left, and the directory was never fsynced.
        testing_fail_after_next_link();
        assert!(store.put_file_if_absent("ns/a.part", &src).is_err());
        let dest = ns_dir.join("a.part");
        let tmp = ns_dir.join("a.part.tmp");
        assert!(dest.is_file());
        assert!(tmp.is_file());
        // A retry whose parent fsync fails is still an error (never `Ok(false)`);
        // it already removed the leftover temporary file.
        for _ in 0..2 {
            testing_fail_dir_syncs(1);
            let err = store.put_file_if_absent("ns/a.part", &src).unwrap_err();
            assert!(
                err.message.contains("injected I/O error fsyncing"),
                "{}",
                err.message
            );
            assert!(!tmp.exists());
        }
        testing_fail_dir_syncs(1);
        assert!(store.put_if_absent("ns/a.part", b"leaf bytes").is_err());
        // Once the parent fsync succeeds the retry answers "already present", and it
        // fsynced the destination's parent to get there.
        testing_take_dir_syncs();
        assert!(!store.put_file_if_absent("ns/a.part", &src).unwrap());
        assert_eq!(testing_take_dir_syncs(), vec![ns_dir.clone()]);
        assert!(!store.put_if_absent("ns/a.part", b"other").unwrap());
        assert_eq!(testing_take_dir_syncs(), vec![ns_dir.clone()]);
        assert_eq!(store.get("ns/a.part").unwrap().unwrap(), b"leaf bytes");
        assert_eq!(store.list().unwrap(), vec!["ns/a.part"]);

        // (b) The link and the unlink succeed but the parent fsync fails: an error,
        // and so is every retry until the fsync succeeds.
        testing_fail_dir_syncs(1);
        let err = store.put_if_absent("ns/b.part", b"bee").unwrap_err();
        assert!(
            err.message.contains("injected I/O error fsyncing"),
            "{}",
            err.message
        );
        assert!(ns_dir.join("b.part").is_file());
        assert!(!ns_dir.join("b.part.tmp").exists());
        testing_fail_dir_syncs(1);
        assert!(store.put_if_absent("ns/b.part", b"bee").is_err());
        testing_take_dir_syncs();
        assert!(!store.put_if_absent("ns/b.part", b"bee").unwrap());
        assert_eq!(testing_take_dir_syncs(), vec![ns_dir.clone()]);
        assert_eq!(store.get("ns/b.part").unwrap().unwrap(), b"bee");
    }

    /// Every directory from the filesystem root down to `dir`, top-down (`dir`
    /// included): the directories whose fsync makes every entry on the path of a
    /// file in `dir` durable, ending with `dir` itself.
    fn chain(dir: &Path) -> Vec<PathBuf> {
        let mut out: Vec<PathBuf> = dir.ancestors().map(Path::to_path_buf).collect();
        out.reverse();
        out
    }

    /// P2: missing ancestors are created one at a time, from the deepest existing one
    /// downward, and each parent is fsynced after its child directory was created —
    /// for atomic no-replace and for replacing writes. P1#1 (round 2): the entries of
    /// pre-existing components (the temp dir and its ancestors) are fsynced too, once
    /// per handle. A failed ancestor fsync leaves the new directory, and the retry
    /// fsyncs its parent again before it succeeds.
    #[test]
    fn new_ancestor_directories_are_created_one_at_a_time_and_fsynced() {
        let dir = tempfile::tempdir().unwrap();
        let base = fs::canonicalize(dir.path()).unwrap();
        let root = base.join("prefix");
        let store = FsStore::new(&root);
        let ns = root.join("namespaces");
        testing_take_dir_syncs();

        // No-replace write: prefix/, namespaces/, lab/, changelog/ are all new; every
        // component from `/` down has its parent fsynced, then the leaf directory.
        assert!(store
            .put_if_absent("namespaces/lab/changelog/part-00000001.sealed", b"part")
            .unwrap());
        assert_eq!(testing_take_dir_syncs(), chain(&ns.join("lab/changelog")));
        assert!(chain(&ns.join("lab/changelog")).ends_with(&[
            base.clone(),
            root.clone(),
            ns.clone(),
            ns.join("lab"),
            ns.join("lab/changelog"),
        ]));

        // Replacing write into a new namespace directory.
        store.put("namespaces/other/head.json", b"1").unwrap();
        assert_eq!(testing_take_dir_syncs(), vec![ns.clone(), ns.join("other")]);
        // Nothing new to create: only the parent of the renamed entry.
        store.put("namespaces/other/head.json", b"2").unwrap();
        assert_eq!(testing_take_dir_syncs(), vec![ns.join("other")]);
        assert_eq!(
            store.get("namespaces/other/head.json").unwrap().unwrap(),
            b"2"
        );

        // File copy into new snapshot directories.
        let src = base.join("nodes.src");
        fs::write(&src, b"arrow").unwrap();
        assert!(store
            .put_file_if_absent("namespaces/lab/snapshots/snap-1-2/nodes.arrow", &src)
            .unwrap());
        assert_eq!(
            testing_take_dir_syncs(),
            vec![
                ns.join("lab"),
                ns.join("lab/snapshots"),
                ns.join("lab/snapshots/snap-1-2"),
            ]
        );

        // A failed fsync of the first new ancestor's parent: an error; the new
        // directory stays, and the retry fsyncs its parent before going on.
        testing_fail_dir_syncs(1);
        assert!(store.put_if_absent("deep/a/leaf", b"x").is_err());
        assert!(root.join("deep").is_dir());
        assert!(!root.join("deep/a").exists());
        testing_take_dir_syncs();
        assert!(store.put_if_absent("deep/a/leaf", b"x").unwrap());
        assert_eq!(
            testing_take_dir_syncs(),
            vec![root.clone(), root.join("deep"), root.join("deep/a")]
        );
        // The same for a replacing write.
        testing_fail_dir_syncs(1);
        assert!(store.put("deeper/b/head.json", b"h").is_err());
        assert!(root.join("deeper").is_dir());
        store.put("deeper/b/head.json", b"h").unwrap();
        assert_eq!(
            testing_take_dir_syncs(),
            vec![root.clone(), root.join("deeper"), root.join("deeper/b")]
        );
    }

    /// P1#1 (round 2): a directory left by an earlier interrupted attempt (created,
    /// then its parent fsync failed or never ran) is not trusted because it exists:
    /// every retry fsyncs its parent again and fails while that fsync fails, for a
    /// warm handle and for a fresh one, for no-replace and replacing writes.
    #[test]
    fn a_pre_existing_directory_from_an_interrupted_attempt_is_fsynced_by_the_retry() {
        let dir = tempfile::tempdir().unwrap();
        let base = fs::canonicalize(dir.path()).unwrap();
        let root = base.join("prefix");
        let store = FsStore::new(&root);
        assert!(store.put_if_absent("warm/leaf", b"w").unwrap());

        // An earlier attempt created `deep/` and failed fsyncing `prefix/`.
        testing_fail_dir_sync_of(Some(root.clone()));
        assert!(store.put_if_absent("deep/a/leaf", b"x").is_err());
        assert!(
            root.join("deep").is_dir(),
            "the interrupted attempt left it"
        );
        assert!(!root.join("deep/a").exists());
        // Retries (same handle, then a fresh handle) find `deep/` and still fsync its
        // parent: while that fails, every retry fails and nothing below is created.
        for retry in [store.clone(), FsStore::new(&root)] {
            for _ in 0..2 {
                let err = retry.put_if_absent("deep/a/leaf", b"x").unwrap_err();
                assert!(
                    err.message.contains("injected I/O error fsyncing"),
                    "{}",
                    err.message
                );
                assert!(!root.join("deep/a").exists());
                let err = retry.put("deep/head.json", b"h").unwrap_err();
                assert!(
                    err.message.contains("injected I/O error fsyncing"),
                    "{}",
                    err.message
                );
                assert!(!root.join("deep/head.json").exists());
            }
        }
        testing_fail_dir_sync_of(None);
        testing_take_dir_syncs();
        assert!(store.put_if_absent("deep/a/leaf", b"x").unwrap());
        assert_eq!(
            testing_take_dir_syncs(),
            vec![root.clone(), root.join("deep"), root.join("deep/a")]
        );

        // A prefix (and its ancestors) made by someone else (`create_dir_all`, never
        // fsynced): a fresh handle fsyncs every component's parent before the first
        // write succeeds, and fails while one of those fsyncs fails.
        let made = base.join("made/by/create_dir_all");
        fs::create_dir_all(&made).unwrap();
        let fresh = FsStore::new(&made);
        testing_fail_dir_sync_of(Some(base.join("made")));
        assert!(fresh.put("checkpoint.json", b"{}").is_err());
        assert!(fresh.put_if_absent("instance.json", b"{}").is_err());
        testing_fail_dir_sync_of(None);
        // A handle that has not made anything durable yet fsyncs the whole path.
        let fresh = FsStore::new(&made);
        testing_take_dir_syncs();
        fresh.put("checkpoint.json", b"{}").unwrap();
        assert_eq!(testing_take_dir_syncs(), chain(&made));
        // Durable now: later writes into the same directory fsync it alone.
        assert!(fresh.put_if_absent("instance.json", b"{}").unwrap());
        assert_eq!(testing_take_dir_syncs(), vec![made.clone()]);
    }

    /// P1#1 (Codex round 3): a failed parent fsync of a **pre-existing ancestor above
    /// the handle's root** is never skipped and never cached as durable, whether it
    /// is an I/O error or a `PermissionDenied` opening the parent. Components above
    /// the failure whose own parent fsync succeeded are durable and stay cached; the
    /// retry repeats the failed fsync and everything below it.
    ///
    /// The permission case is the one the old lenient branch skipped: a directory
    /// with write and search permission but no read permission (`0o300`) lets this
    /// process create a child in it but not open it for the fsync. Attempt 1 creates
    /// the child and fails; the retry finds the child pre-existing and must fail too.
    #[cfg(unix)]
    #[test]
    fn a_failed_fsync_of_a_pre_existing_ancestor_is_never_skipped_or_cached() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let base = fs::canonicalize(dir.path()).unwrap();

        // (a) An injected fsync failure of a pre-existing ancestor's parent: `base`
        // is the parent of the pre-existing `above`, and its fsync fails.
        let above = base.join("above");
        fs::create_dir(&above).unwrap();
        let root = above.join("prefix");
        let known = DurableDirs::default();
        // The components above `base` (every ancestor with a parent of its own):
        // their parents' fsyncs succeed, so they are legitimately durable.
        let durable_above: Vec<&Path> = base
            .ancestors()
            .filter(|dir| dir.parent().is_some())
            .collect();
        testing_fail_dir_sync_of(Some(base.clone()));
        testing_take_dir_syncs();
        for attempt in 0..2 {
            let err = create_dir_durable(&root, Some(&known)).unwrap_err();
            assert!(
                err.message.contains("injected I/O error fsyncing"),
                "{}",
                err.message
            );
            // Attempt 1 fsyncs every parent down to that of `base` (and caches
            // those components); attempt 2 skips them and goes straight to the
            // failing fsync of `base` again (the injected error proves it ran).
            let expected = if attempt == 0 {
                chain(base.parent().unwrap())
            } else {
                Vec::new()
            };
            assert_eq!(testing_take_dir_syncs(), expected);
            for dir in &durable_above {
                assert!(known.contains(dir), "{} not cached", dir.display());
            }
            assert!(!known.contains(&above), "failed but cached");
            assert!(!known.contains(&root));
            assert!(!root.exists(), "created below a failure");
        }
        testing_fail_dir_sync_of(None);
        create_dir_durable(&root, Some(&known)).unwrap();
        // The failed fsync is never skipped: the retry repeats it (`base`, for
        // `above`) and continues below it (`above`, for the new `root`); only the
        // components whose parent fsync succeeded earlier are skipped.
        assert_eq!(testing_take_dir_syncs(), vec![base.clone(), above.clone()]);
        assert!(known.contains(&above) && known.contains(&root));

        // (b) A real `PermissionDenied` opening a pre-existing ancestor's parent.
        let locked = base.join("locked");
        fs::create_dir(&locked).unwrap();
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o300)).unwrap();
        // Restores the mode however the test ends, so the temp dir can be removed.
        struct Unlock(PathBuf);
        impl Drop for Unlock {
            fn drop(&mut self) {
                let _ = fs::set_permissions(&self.0, fs::Permissions::from_mode(0o700));
            }
        }
        let _unlock = Unlock(locked.clone());
        if fs::File::open(&locked).is_ok() {
            // Privileged (root, CAP_DAC_READ_SEARCH): permissions cannot make this
            // directory unreadable here, so the case cannot be set up. (a) above
            // still covers a failed fsync of a pre-existing ancestor.
            return;
        }
        let child = locked.join("child");
        let root = child.join("prefix");
        let known = DurableDirs::default();
        // Attempt 1 creates `child` (write + search suffice) and fails to open
        // `locked` for the fsync.
        let err = create_dir_durable(&root, Some(&known)).unwrap_err();
        assert!(
            err.message.contains("could not fsync directory"),
            "{}",
            err.message
        );
        assert!(child.is_dir(), "left in place");
        assert!(!known.contains(&child));
        // Retries (same `known`, then a fresh one) find `child` pre-existing above
        // the requested directory: still an error, never skipped, never cached, and
        // nothing is created below it.
        for known in [known, DurableDirs::default()] {
            for _ in 0..2 {
                let err = create_dir_durable(&root, Some(&known)).unwrap_err();
                assert!(
                    err.message.contains("could not fsync directory"),
                    "{}",
                    err.message
                );
                assert!(!known.contains(&child), "skipped and cached");
                assert!(!known.contains(&root));
                assert!(!root.exists());
            }
        }
        // Once `locked` is readable again the retry fsyncs it and succeeds.
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o700)).unwrap();
        let known = DurableDirs::default();
        testing_take_dir_syncs();
        create_dir_durable(&root, Some(&known)).unwrap();
        assert_eq!(testing_take_dir_syncs(), chain(&child));
        assert!(known.contains(&child) && known.contains(&root));
    }

    #[test]
    fn get_to_writer_streams_the_object_and_reports_a_missing_one() {
        let dir = tempfile::tempdir().unwrap();
        let store = FsStore::new(dir.path());
        let big: Vec<u8> = (0..300_000u32).map(|i| (i % 251) as u8).collect();
        assert!(store.put_if_absent("ns/big.part", &big).unwrap());
        let mut out = Vec::new();
        assert_eq!(
            store.get_to_writer("ns/big.part", &mut out).unwrap(),
            Some(big.len() as u64)
        );
        assert_eq!(out, big);
        let mut none = Vec::new();
        assert_eq!(store.get_to_writer("ns/missing", &mut none).unwrap(), None);
        assert!(none.is_empty());
        assert!(store.get_to_writer("../escape", &mut none).is_err());
    }
}
