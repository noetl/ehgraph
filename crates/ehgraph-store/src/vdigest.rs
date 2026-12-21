//! The **file digest** of every format-3 snapshot file (piece 3, section 2.1): the
//! Linux fs-verity file digest with SHA-256, 4096-byte Merkle tree blocks and no salt
//! (`Documentation/filesystems/fsverity.rst`), computed in userspace. On a verity file
//! the kernel returns the same value from `FS_IOC_MEASURE_VERITY`.
//!
//! In JSON it is written as exactly 64 lowercase hex characters ([`hex`],
//! [`parse_hex_digest`]).

use sha2::{Digest, Sha256};

use ehgraph_core::EhError;

use crate::mapped::ReadAt;

/// fs-verity Merkle tree block size.
pub const FSVERITY_BLOCK: usize = 4096;
const HASH_LEN: usize = 32;

/// Streaming fs-verity SHA-256 (4 KiB blocks, no salt) file digest.
pub struct FsVerityHasher {
    data_size: u64,
    block: Vec<u8>,
    /// Per tree level: the pending hashes of the level below and how many it got.
    levels: Vec<(Vec<u8>, u64)>,
}

impl Default for FsVerityHasher {
    fn default() -> Self {
        Self::new()
    }
}

impl FsVerityHasher {
    pub fn new() -> Self {
        Self {
            data_size: 0,
            block: Vec::with_capacity(FSVERITY_BLOCK),
            levels: Vec::new(),
        }
    }

    pub fn update(&mut self, mut data: &[u8]) {
        self.data_size += data.len() as u64;
        while !data.is_empty() {
            let take = (FSVERITY_BLOCK - self.block.len()).min(data.len());
            self.block.extend_from_slice(&data[..take]);
            data = &data[take..];
            if self.block.len() == FSVERITY_BLOCK {
                let hash = sha256(&self.block);
                self.block.clear();
                self.push(0, hash);
            }
        }
    }

    fn push(&mut self, level: usize, hash: [u8; HASH_LEN]) {
        if self.levels.len() == level {
            self.levels.push((Vec::with_capacity(FSVERITY_BLOCK), 0));
        }
        let (buf, count) = &mut self.levels[level];
        buf.extend_from_slice(&hash);
        *count += 1;
        if buf.len() == FSVERITY_BLOCK {
            let hash = sha256(buf);
            buf.clear();
            self.push(level + 1, hash);
        }
    }

    /// The Merkle tree root: all zeros for an empty file, the hash of the single
    /// zero-padded data block for a one-block file, else the hash of the top block.
    fn root(&mut self) -> [u8; HASH_LEN] {
        if self.data_size == 0 {
            return [0; HASH_LEN];
        }
        if !self.block.is_empty() {
            self.block.resize(FSVERITY_BLOCK, 0);
            let hash = sha256(&self.block);
            self.block.clear();
            self.push(0, hash);
        }
        let mut level = 0;
        loop {
            let (buf, count) = &mut self.levels[level];
            if *count == 1 {
                let mut root = [0u8; HASH_LEN];
                root.copy_from_slice(&buf[..HASH_LEN]);
                return root;
            }
            if !buf.is_empty() {
                buf.resize(FSVERITY_BLOCK, 0);
                let hash = sha256(buf);
                buf.clear();
                self.push(level + 1, hash);
            }
            level += 1;
        }
    }

    /// SHA-256 of the 256-byte `fsverity_descriptor` (version 1, SHA-256, log2 block
    /// size 12, no salt, data size, root hash).
    pub fn finish(mut self) -> [u8; 32] {
        let root = self.root();
        let mut desc = [0u8; 256];
        desc[0] = 1; // version
        desc[1] = 1; // FS_VERITY_HASH_ALG_SHA256
        desc[2] = 12; // log2(4096)
        desc[3] = 0; // salt size
        desc[8..16].copy_from_slice(&self.data_size.to_le_bytes());
        desc[16..16 + HASH_LEN].copy_from_slice(&root);
        sha256(&desc)
    }
}

fn sha256(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// The file digest of `bytes`.
pub fn fsverity_digest(bytes: &[u8]) -> [u8; 32] {
    let mut hasher = FsVerityHasher::new();
    hasher.update(bytes);
    hasher.finish()
}

/// The file digest of a whole source, streamed through `chunk` with positioned reads
/// (or straight from memory when the source is in memory).
pub fn digest_source(src: &dyn ReadAt, chunk: &mut [u8]) -> Result<[u8; 32], EhError> {
    let mut hasher = FsVerityHasher::new();
    crate::mapped::for_each_chunk(src, 0..src.len(), chunk, |piece| {
        hasher.update(piece);
        Ok(())
    })?;
    Ok(hasher.finish())
}

/// Lowercase hex.
pub fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

/// Parse a digest written as exactly 64 lowercase hex characters.
pub fn parse_hex_digest(text: &str) -> Option<[u8; 32]> {
    let raw = text.as_bytes();
    if raw.len() != 64 {
        return None;
    }
    let nibble = |c: u8| match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        _ => None,
    };
    let mut out = [0u8; 32];
    for (i, pair) in raw.chunks_exact(2).enumerate() {
        out[i] = (nibble(pair[0])? << 4) | nibble(pair[1])?;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_round_trips_and_rejects_junk() {
        let digest = fsverity_digest(b"abc");
        assert_eq!(parse_hex_digest(&hex(&digest)), Some(digest));
        assert_eq!(parse_hex_digest("00"), None);
        assert_eq!(parse_hex_digest(&"G".repeat(64)), None);
        assert_eq!(parse_hex_digest(&hex(&digest).to_uppercase()), None);
    }

    /// The root computed level by level, as the kernel documentation describes it.
    fn reference_root(data: &[u8]) -> [u8; 32] {
        if data.is_empty() {
            return [0; 32];
        }
        let hash_blocks = |input: &[u8]| -> Vec<u8> {
            input
                .chunks(FSVERITY_BLOCK)
                .flat_map(|chunk| {
                    let mut block = chunk.to_vec();
                    block.resize(FSVERITY_BLOCK, 0);
                    sha256(&block)
                })
                .collect()
        };
        let mut level = hash_blocks(data);
        while level.len() > HASH_LEN {
            level = hash_blocks(&level);
        }
        level.try_into().unwrap()
    }

    fn reference_digest(data: &[u8]) -> [u8; 32] {
        let mut desc = [0u8; 256];
        desc[0] = 1;
        desc[1] = 1;
        desc[2] = 12;
        desc[8..16].copy_from_slice(&(data.len() as u64).to_le_bytes());
        desc[16..48].copy_from_slice(&reference_root(data));
        sha256(&desc)
    }

    #[test]
    fn the_streaming_hasher_matches_the_reference_tree_at_every_boundary() {
        let block = FSVERITY_BLOCK;
        let per = block / HASH_LEN;
        for len in [
            0,
            1,
            block - 1,
            block,
            block + 1,
            2 * block,
            per * block - 1,
            per * block,
            per * block + 1,
            (per + 3) * block + 17,
            1 << 20,
        ] {
            let data: Vec<u8> = (0..len).map(|i| (i * 31 % 251) as u8).collect();
            let want = reference_digest(&data);
            assert_eq!(fsverity_digest(&data), want, "len {len}");
            let mut hasher = FsVerityHasher::new();
            for piece in data.chunks(1237) {
                hasher.update(piece);
            }
            assert_eq!(hasher.finish(), want, "streamed len {len}");
            let mut chunk = vec![0u8; 1000];
            assert_eq!(
                digest_source(&crate::mapped::Mem(&data), &mut chunk).unwrap(),
                want
            );
        }
    }

    /// The well-known fs-verity SHA-256 digest of an empty file (the value
    /// `fsverity digest --hash-alg=sha256 --block-size=4096` prints for it).
    #[test]
    fn the_digest_of_an_empty_file_matches_fsverity_utils() {
        assert_eq!(
            hex(&fsverity_digest(b"")),
            "3d248ca542a24fc62d1c43b916eae5016878e2533c88238480b26128a1f1af95"
        );
    }

    /// Zero-filled files of 0 B, 1 B, 4096 B, 4097 B and 1 MiB, so every value is
    /// reproducible on Linux with
    /// `truncate -s N f && fsverity digest --hash-alg=sha256 --block-size=4096 f`.
    const ZERO_SIZES: [usize; 5] = [0, 1, 4096, 4097, 1 << 20];

    /// External digests for [`ZERO_SIZES`], produced on Linux by fsverity-utils 1.5
    /// (`fsverity digest --hash-alg=sha256 --block-size=4096` on files made with
    /// `truncate -s N`), never from this crate's own output.
    const FSVERITY_UTILS_ZERO_VECTORS: [Option<&str>; 5] = [
        Some("3d248ca542a24fc62d1c43b916eae5016878e2533c88238480b26128a1f1af95"),
        Some("b803429503d95915829b29fdbc8bbad142f3abfd11b1cadf5526582e685c0551"),
        Some("babc284ee4ffe7f449377fbf6692715b43aec7bc39c094a95878904d34bac97e"),
        Some("093756e4ea9683329106d4a16982682ed182c14bf076463a9e7f97305cbac743"),
        Some("feb19a23e72cb1b8f935d668a09ecaad0bf7c5b9cdfa6dbba7c88a9998ed2b87"),
    ];

    /// The tree shape of the pinned sizes, derived by hand rather than by the level
    /// loop: a file of one block has that block's hash as its root (no tree); two
    /// blocks give one hash block; 256 blocks (1 MiB) give two full hash blocks under
    /// one more level. Every pinned fsverity-utils value must match.
    #[test]
    fn zero_filled_vectors_have_the_expected_tree_and_match_fsverity_utils() {
        let zero_block = [0u8; FSVERITY_BLOCK];
        let h0 = sha256(&zero_block);
        let hash_block = |hashes: &[u8]| -> [u8; 32] {
            assert!(hashes.len() <= FSVERITY_BLOCK);
            let mut block = hashes.to_vec();
            block.resize(FSVERITY_BLOCK, 0);
            sha256(&block)
        };
        let two = hash_block(&[h0, h0].concat());
        let half = hash_block(&h0.repeat(128));
        let mib = hash_block(&[half, half].concat());
        let roots: [[u8; 32]; 5] = [[0; 32], h0, h0, two, mib];
        for ((size, root), pinned) in ZERO_SIZES
            .iter()
            .zip(roots)
            .zip(FSVERITY_UTILS_ZERO_VECTORS)
        {
            let data = vec![0u8; *size];
            assert_eq!(reference_root(&data), root, "root of {size} B");
            let mut desc = [0u8; 256];
            desc[..4].copy_from_slice(&[1, 1, 12, 0]); // version, SHA-256, 4 KiB, no salt
            desc[8..16].copy_from_slice(&(*size as u64).to_le_bytes());
            desc[16..48].copy_from_slice(&root);
            let digest = fsverity_digest(&data);
            assert_eq!(digest, sha256(&desc), "descriptor of {size} B");
            if let Some(want) = pinned {
                assert_eq!(
                    hex(&digest),
                    want,
                    "fsverity-utils digest of {size} zero bytes"
                );
            }
        }
    }
}
