//! Backing bytes of read-only snapshot files (piece 3, section 6.1).
//!
//! * [`MappedFile`]: a read-only shared memory map. The **only raw-memory `unsafe`**
//!   of the feature, `memmap2::Mmap::map`, is here. It can only be reached with a
//!   [`MapProof`], which `crate::readonly` creates either after proving fs-verity on
//!   that very fd (kernel-enforced immutability) or from an `ImmutableDir` token (the
//!   caller's `unsafe` assertion).
//! * [`HeapFile`]: an owned copy allocated once as `Box<[u64]>` (8-byte aligned, so
//!   the `u32` CSR casts and Arrow buffer offsets are aligned), filled with positioned
//!   reads of exactly the file length, then checked for EOF.
//! * [`SnapshotBytes`]: either, behind an `Arc`, exposing `&[u8]` of exactly the file
//!   length.
//!
//! A file opened by `crate::readonly` holds the open's [`Reservation`] **inside** the
//! `MappedFile`/`HeapFile` itself, so every owner of the bytes — a `SnapshotBytes`
//! clone, an `ArrowView` or `CsrLayout` clone, a whole `Views` — keeps the bytes
//! reserved in the [`ReadOnlyBudget`](crate::ReadOnlyBudget) until the last of them is
//! dropped (6.2, R2-P1-1). No handle to the bytes can outlive their reservation.
//!
//! [`ReadAt`] abstracts "bytes at an offset" over an open fd (`pread`, used for the
//! pre-map validation, 5.2 step 7) and over memory.

use std::fs::File;
use std::ops::Range;
use std::sync::Arc;

use ehgraph_core::EhError;

pub use crate::csr::CsrLayout;
use crate::readonly::Reservation;

/// Bytes of one snapshot file, read by offset.
pub trait ReadAt {
    /// Length in bytes.
    fn len(&self) -> u64;

    /// Whether the source is empty.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Fill `buf` from `offset`; any I/O error or short read is an error.
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<(), EhError>;

    /// Zero-copy access when the bytes are already in memory.
    fn slice(&self, _range: Range<u64>) -> Option<&[u8]> {
        None
    }
}

/// Bytes already in memory, as a [`ReadAt`].
#[derive(Clone, Copy)]
pub struct Mem<'a>(pub &'a [u8]);

impl ReadAt for Mem<'_> {
    fn len(&self) -> u64 {
        self.0.len() as u64
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<(), EhError> {
        let range = self
            .slice(offset..offset.saturating_add(buf.len() as u64))
            .ok_or_else(|| EhError::unavailable("read past the end of the file"))?;
        buf.copy_from_slice(range);
        Ok(())
    }

    fn slice(&self, range: Range<u64>) -> Option<&[u8]> {
        let start = usize::try_from(range.start).ok()?;
        let end = usize::try_from(range.end).ok()?;
        self.0.get(start..end)
    }
}

/// An open, `fstat`ed regular file read with `pread`.
pub struct FileSource<'f> {
    pub file: &'f File,
    pub len: u64,
    /// For error messages, e.g. `"snapshot snap-3-2 graph.csr"`.
    pub what: &'f str,
}

impl ReadAt for FileSource<'_> {
    fn len(&self) -> u64 {
        self.len
    }

    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> Result<(), EhError> {
        let end = offset.checked_add(buf.len() as u64);
        if end.is_none_or(|end| end > self.len) {
            return Err(EhError::unavailable(format!(
                "{} is damaged: read past its length",
                self.what
            )));
        }
        pread_exact(self.file, buf, offset).map_err(|err| {
            EhError::unavailable(format!("{} is damaged: read failed: {err}", self.what))
        })
    }
}

fn pread_exact(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(buf, offset)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut done = 0usize;
        while done < buf.len() {
            let n = file.seek_read(&mut buf[done..], offset + done as u64)?;
            if n == 0 {
                return Err(std::io::ErrorKind::UnexpectedEof.into());
            }
            done += n;
        }
        Ok(())
    }
}

fn pread_some(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_at(buf, offset)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        file.seek_read(buf, offset)
    }
}

/// Visit `range` of `src` in pieces of at most `chunk.len()` bytes (whole slices when
/// the source is in memory).
pub fn for_each_chunk(
    src: &dyn ReadAt,
    range: Range<u64>,
    chunk: &mut [u8],
    mut f: impl FnMut(&[u8]) -> Result<(), EhError>,
) -> Result<(), EhError> {
    if range.start >= range.end {
        return Ok(());
    }
    if let Some(bytes) = src.slice(range.clone()) {
        return f(bytes);
    }
    if chunk.is_empty() {
        return Err(EhError::unavailable("empty read buffer"));
    }
    let mut at = range.start;
    while at < range.end {
        let take = (range.end - at).min(chunk.len() as u64) as usize;
        src.read_exact_at(&mut chunk[..take], at)?;
        f(&chunk[..take])?;
        at += take as u64;
    }
    Ok(())
}

/// An owned file image: allocated once, 8-byte aligned, exactly `len` bytes exposed.
pub struct HeapFile {
    words: Box<[u64]>,
    len: usize,
    /// The reservation these bytes are charged to (`None` for unbudgeted copies:
    /// the writer's own validation and tests). Dropped after `words`.
    hold: Option<Arc<Reservation>>,
}

impl HeapFile {
    /// Heap bytes reserved for a file of `len` bytes: the `Box<[u64]>` size.
    pub fn reserved_len(len: u64) -> u64 {
        len.div_ceil(8).saturating_mul(8)
    }

    /// Read exactly `len` bytes of `file` into one allocation, then require EOF (a
    /// short read or a file that grew is damage).
    pub fn read_from(file: &File, len: usize, what: &str) -> Result<Self, EhError> {
        let mut words = vec![0u64; len.div_ceil(8)].into_boxed_slice();
        {
            let bytes = &mut bytemuck::cast_slice_mut::<u64, u8>(&mut words)[..len];
            pread_exact(file, bytes, 0).map_err(|err| {
                EhError::unavailable(format!(
                    "{what} is damaged: could not read its {len} bytes: {err}"
                ))
            })?;
        }
        let mut probe = [0u8; 1];
        let extra = pread_some(file, &mut probe, len as u64).map_err(|err| {
            EhError::unavailable(format!("{what} is damaged: read failed: {err}"))
        })?;
        if extra != 0 {
            return Err(EhError::unavailable(format!(
                "{what} is damaged: it grew past its {len} bytes while it was read"
            )));
        }
        Ok(Self {
            words,
            len,
            hold: None,
        })
    }

    /// An owned copy of `bytes` (the writer's in-memory validation and tests).
    pub fn from_bytes(bytes: &[u8]) -> Self {
        let mut words = vec![0u64; bytes.len().div_ceil(8)].into_boxed_slice();
        bytemuck::cast_slice_mut::<u64, u8>(&mut words)[..bytes.len()].copy_from_slice(bytes);
        Self {
            words,
            len: bytes.len(),
            hold: None,
        }
    }

    /// Bind these bytes to `reservation`: it stays alive (charged) as long as any
    /// owner of this image does.
    pub(crate) fn held_by(mut self, reservation: Arc<Reservation>) -> Self {
        self.hold = Some(reservation);
        self
    }

    /// The reservation these bytes are charged to, if any.
    pub fn reservation(&self) -> Option<&Arc<Reservation>> {
        self.hold.as_ref()
    }

    pub fn bytes(&self) -> &[u8] {
        &bytemuck::cast_slice::<u64, u8>(&self.words)[..self.len]
    }
}

/// Why a file may be mapped. Only `crate::readonly` creates one.
pub(crate) enum MapProof {
    /// fs-verity is enabled on this fd (irreversible per inode; the kernel refuses
    /// write opens and truncation and verifies every page on read).
    Verity,
    /// The caller asserted the `ImmutableDir` contract (`unsafe fn ImmutableDir::assert`).
    Immutable,
}

/// A read-only shared memory map of a whole snapshot file.
pub struct MappedFile {
    map: memmap2::Mmap,
    /// The reservation the mapping is charged to; dropped after the unmap.
    hold: Arc<Reservation>,
}

impl MappedFile {
    /// Map `file` (already validated by `pread`, 5.2 steps 6-7). A zero-length file
    /// cannot be mapped and is exposed as an empty slice.
    pub(crate) fn map(
        file: &File,
        len: usize,
        proof: MapProof,
        hold: Arc<Reservation>,
    ) -> Result<Self, EhError> {
        let _ = proof;
        // SAFETY: `memmap2::Mmap::map` is unsound only if the file's contents change
        // while mapped. A `MapProof` exists only when (a) fs-verity was proven on this
        // very fd, so the kernel refuses every write open and truncation of the inode,
        // or (b) the caller made the `ImmutableDir::assert` promise that no process
        // modifies the inode until everything derived from the open is dropped.
        // Unlinking or renaming does not affect a mapped inode. Every accessor reads
        // through bounds-checked slices of `len` bytes.
        let map = unsafe { memmap2::MmapOptions::new().len(len).map(file) }
            .map_err(|err| EhError::unavailable(format!("could not map a snapshot file: {err}")))?;
        if map.len() != len {
            return Err(EhError::unavailable(
                "a snapshot file changed size while mapped",
            ));
        }
        Ok(Self { map, hold })
    }

    /// The reservation the mapping is charged to.
    pub fn reservation(&self) -> &Arc<Reservation> {
        &self.hold
    }

    pub fn bytes(&self) -> &[u8] {
        &self.map
    }
}

/// The bytes of one snapshot file: mapped or owned. A clone shares the file and, for
/// an opened snapshot, its reservation (see the module docs).
#[derive(Clone)]
pub enum SnapshotBytes {
    Map(Arc<MappedFile>),
    Heap(Arc<HeapFile>),
}

impl std::fmt::Debug for SnapshotBytes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match self {
            Self::Map(_) => "Map",
            Self::Heap(_) => "Heap",
        };
        f.debug_struct("SnapshotBytes")
            .field("kind", &kind)
            .field("len", &self.bytes().len())
            .finish()
    }
}

impl SnapshotBytes {
    /// An owned copy of `bytes`.
    pub fn heap_copy(bytes: &[u8]) -> Self {
        Self::Heap(Arc::new(HeapFile::from_bytes(bytes)))
    }

    pub fn bytes(&self) -> &[u8] {
        match self {
            Self::Map(map) => map.bytes(),
            Self::Heap(heap) => heap.bytes(),
        }
    }

    pub fn is_mapped(&self) -> bool {
        matches!(self, Self::Map(_))
    }

    /// The reservation these bytes are charged to (`None` for unbudgeted heap copies
    /// such as [`SnapshotBytes::heap_copy`]).
    pub fn reservation(&self) -> Option<&Arc<Reservation>> {
        match self {
            Self::Map(map) => Some(map.reservation()),
            Self::Heap(heap) => heap.reservation(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn heap_files_are_aligned_and_expose_exactly_len_bytes_for_every_tail() {
        let dir = tempfile::tempdir().unwrap();
        for len in 0..=17usize {
            let data: Vec<u8> = (0..len as u8).collect();
            let path = dir.path().join(format!("f{len}"));
            File::create(&path).unwrap().write_all(&data).unwrap();
            let file = File::open(&path).unwrap();
            let heap = HeapFile::read_from(&file, len, "f").unwrap();
            assert_eq!(heap.bytes(), &data[..]);
            assert_eq!(heap.bytes().as_ptr() as usize % 8, 0);
            assert_eq!(
                HeapFile::reserved_len(len as u64),
                8 * (len as u64).div_ceil(8)
            );
            // A short read and a grown file are both damage.
            assert!(HeapFile::read_from(&file, len + 1, "f").is_err());
            if len > 0 {
                assert!(HeapFile::read_from(&file, len - 1, "f").is_err());
            }
        }
    }

    #[test]
    fn chunks_cover_the_range_from_files_and_memory() {
        let data: Vec<u8> = (0..10_000u32).map(|i| i as u8).collect();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("f");
        File::create(&path).unwrap().write_all(&data).unwrap();
        let file = File::open(&path).unwrap();
        let src = FileSource {
            file: &file,
            len: data.len() as u64,
            what: "f",
        };
        let mut seen = Vec::new();
        let mut chunk = vec![0u8; 333];
        for_each_chunk(&src, 17..9_999, &mut chunk, |piece| {
            seen.extend_from_slice(piece);
            Ok(())
        })
        .unwrap();
        assert_eq!(seen, &data[17..9_999]);
        let mut short = [0u8; 4];
        assert!(src.read_exact_at(&mut short, 9_998).is_err());
        assert!(Mem(&data).slice(0..10).is_some());
        assert!(Mem(&data).slice(0..10_001).is_none());
    }
}
