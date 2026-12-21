//! Safe wrappers for the syscalls of the read-only snapshot path (piece 3, section 6.1).
//!
//! This module and [`crate::mapped`] (the one `Mmap::map`) hold the only `unsafe` of
//! the feature. Each wrapper is small and carries a `SAFETY` comment.
//!
//! * `statx` / `ioctl(FS_IOC_GETFLAGS)`: is fs-verity enabled on an open file?
//! * `ioctl(FS_IOC_MEASURE_VERITY)`: the kernel-measured file digest of a verity file.
//! * `posix_fadvise(POSIX_FADV_DONTNEED)`: evict a file's pages (benchmarks and
//!   residency tests only).
//!
//! fs-verity is Linux-only. Elsewhere every file reports "not verity", so the safe
//! read-only constructors use owned memory (Heap).

use std::fs::File;
use std::io;

/// Whether fs-verity is enabled on `file` (Linux: `statx` `STATX_ATTR_VERITY` where the
/// filesystem reports it, else `FS_IOC_GETFLAGS` & `FS_VERITY_FL`). `Ok(false)` on other
/// platforms and filesystems without verity.
pub fn is_verity(file: &File) -> io::Result<bool> {
    imp::is_verity(file)
}

/// The kernel-measured fs-verity SHA-256 file digest of a verity file, or `None` when
/// verity is not enabled or uses another hash algorithm.
pub fn measure_verity(file: &File) -> io::Result<Option<[u8; 32]>> {
    imp::measure_verity(file)
}

/// Drop `file`'s cached pages (`POSIX_FADV_DONTNEED`). A no-op where unsupported.
pub fn fadvise_dontneed(file: &File) -> io::Result<()> {
    imp::fadvise_dontneed(file)
}

/// Whether this host is big-endian: the native `graph.csr` views (typed `u32` slices)
/// are unsupported there, while the Arrow reader (every integer `from_le_bytes`) stays
/// endian-neutral.
///
/// In normal builds this is exactly `cfg!(target_endian = "big")`. Only test builds
/// (`cfg(test)`, or the test-only `test-endian-hook` feature that this crate's own
/// dev-dependency on itself enables for its integration tests) also compile a
/// thread-local simulation that can make it `true` on a little-endian host.
pub fn big_endian_host() -> bool {
    cfg!(target_endian = "big") || endian_hook::simulated()
}

#[cfg(any(test, feature = "test-endian-hook"))]
pub use endian_hook::{simulate_big_endian_host, SimulatedBigEndian};

/// Normal builds: no simulation state and no hook, nothing a caller can switch.
#[cfg(not(any(test, feature = "test-endian-hook")))]
mod endian_hook {
    #[inline(always)]
    pub(super) fn simulated() -> bool {
        false
    }
}

/// Test builds only: the thread-local big-endian simulation.
#[cfg(any(test, feature = "test-endian-hook"))]
mod endian_hook {
    use std::cell::Cell;

    thread_local! {
        static SIMULATE_BIG_ENDIAN: Cell<bool> = const { Cell::new(false) };
    }

    pub(super) fn simulated() -> bool {
        SIMULATE_BIG_ENDIAN.with(Cell::get)
    }

    /// Test hook (test builds only): until the guard drops,
    /// [`big_endian_host`](super::big_endian_host) is `true` on the calling thread, so
    /// a little-endian test host takes the big-endian path of the read-only open
    /// (`graph.csr` views unsupported, endian-neutral Arrow decoding).
    #[doc(hidden)]
    pub fn simulate_big_endian_host() -> SimulatedBigEndian {
        let previous = SIMULATE_BIG_ENDIAN.with(|cell| cell.replace(true));
        SimulatedBigEndian { previous }
    }

    /// Restores the previous simulation state of its thread on drop.
    #[doc(hidden)]
    #[must_use = "the simulation ends when the guard drops"]
    pub struct SimulatedBigEndian {
        previous: bool,
    }

    impl Drop for SimulatedBigEndian {
        fn drop(&mut self) {
            let previous = self.previous;
            SIMULATE_BIG_ENDIAN.with(|cell| cell.set(previous));
        }
    }
}

#[cfg(target_os = "linux")]
mod imp {
    use std::fs::File;
    use std::io;
    use std::os::unix::io::AsRawFd;

    /// `_IOR('f', 1, long)` (`linux/fs.h`).
    const FS_IOC_GETFLAGS: u64 = 0x8008_6601;
    /// `FS_VERITY_FL` (`linux/fs.h`).
    const FS_VERITY_FL: libc::c_long = 0x0010_0000;
    /// `_IOWR('f', 134, struct fsverity_digest)`, `sizeof(struct fsverity_digest) == 4`
    /// (`linux/fsverity.h`).
    const FS_IOC_MEASURE_VERITY: u64 = 0xc004_6686;
    const FS_VERITY_HASH_ALG_SHA256: u16 = 1;

    /// `struct fsverity_digest` followed by room for the largest digest (64 bytes).
    #[repr(C)]
    struct FsverityDigest {
        digest_algorithm: u16,
        digest_size: u16,
        digest: [u8; 64],
    }

    #[cfg(target_env = "gnu")]
    fn statx_verity(file: &File) -> Option<bool> {
        /// `STATX_ATTR_VERITY` (`linux/stat.h`).
        const STATX_ATTR_VERITY: u64 = 0x0010_0000;
        // SAFETY: an all-zero `struct statx` is a valid value of a plain C struct.
        let mut buf: libc::statx = unsafe { std::mem::zeroed() };
        let empty = b"\0";
        // SAFETY: the fd is open for the lifetime of `file`; `empty` is a NUL-terminated
        // path used with AT_EMPTY_PATH so the fd itself is queried; `buf` is a valid,
        // exclusively borrowed `struct statx` the kernel fills.
        let rc = unsafe {
            libc::statx(
                file.as_raw_fd(),
                empty.as_ptr().cast(),
                libc::AT_EMPTY_PATH,
                0,
                &mut buf,
            )
        };
        if rc != 0 || buf.stx_attributes_mask & STATX_ATTR_VERITY == 0 {
            return None;
        }
        Some(buf.stx_attributes & STATX_ATTR_VERITY != 0)
    }

    #[cfg(not(target_env = "gnu"))]
    fn statx_verity(_file: &File) -> Option<bool> {
        None
    }

    pub fn is_verity(file: &File) -> io::Result<bool> {
        if let Some(on) = statx_verity(file) {
            return Ok(on);
        }
        let mut flags: libc::c_long = 0;
        // SAFETY: the fd is open; `flags` is a valid, exclusively borrowed integer at
        // least as wide as the `int` the kernel writes for FS_IOC_GETFLAGS.
        let rc = unsafe { libc::ioctl(file.as_raw_fd(), FS_IOC_GETFLAGS as _, &mut flags) };
        if rc != 0 {
            let err = io::Error::last_os_error();
            return match err.raw_os_error() {
                Some(libc::ENOTTY) | Some(libc::EOPNOTSUPP) | Some(libc::EINVAL) => Ok(false),
                _ => Err(err),
            };
        }
        Ok(flags & FS_VERITY_FL != 0)
    }

    pub fn measure_verity(file: &File) -> io::Result<Option<[u8; 32]>> {
        let mut out = FsverityDigest {
            digest_algorithm: 0,
            digest_size: 64,
            digest: [0; 64],
        };
        // SAFETY: the fd is open; `out` is a valid, exclusively borrowed
        // `struct fsverity_digest` with `digest_size` (64) bytes of room after the
        // header, as `linux/fsverity.h` requires.
        let rc = unsafe {
            libc::ioctl(
                file.as_raw_fd(),
                FS_IOC_MEASURE_VERITY as _,
                &mut out as *mut FsverityDigest,
            )
        };
        if rc != 0 {
            let err = io::Error::last_os_error();
            return match err.raw_os_error() {
                Some(libc::ENODATA)
                | Some(libc::ENOTTY)
                | Some(libc::EOPNOTSUPP)
                | Some(libc::EINVAL) => Ok(None),
                _ => Err(err),
            };
        }
        if out.digest_algorithm != FS_VERITY_HASH_ALG_SHA256 || out.digest_size != 32 {
            return Ok(None);
        }
        let mut digest = [0u8; 32];
        digest.copy_from_slice(&out.digest[..32]);
        Ok(Some(digest))
    }

    pub fn fadvise_dontneed(file: &File) -> io::Result<()> {
        // SAFETY: the fd is open; offset 0 and length 0 cover the whole file; the call
        // only drops clean page-cache pages.
        let rc = unsafe { libc::posix_fadvise(file.as_raw_fd(), 0, 0, libc::POSIX_FADV_DONTNEED) };
        if rc != 0 {
            return Err(io::Error::from_raw_os_error(rc));
        }
        Ok(())
    }
}

#[cfg(not(target_os = "linux"))]
mod imp {
    use std::fs::File;
    use std::io;

    pub fn is_verity(_file: &File) -> io::Result<bool> {
        Ok(false)
    }

    pub fn measure_verity(_file: &File) -> io::Result<Option<[u8; 32]>> {
        Ok(None)
    }

    pub fn fadvise_dontneed(_file: &File) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn a_plain_file_is_not_verity() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        File::create(&path).unwrap().write_all(b"x").unwrap();
        let file = File::open(&path).unwrap();
        assert!(!is_verity(&file).unwrap());
        assert_eq!(measure_verity(&file).unwrap(), None);
        fadvise_dontneed(&file).unwrap();
    }
}
