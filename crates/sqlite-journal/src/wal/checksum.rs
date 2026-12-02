//! Cumulative SQLite Format 3 WAL checksum engine.

use crate::WalError;

/// SQLite WAL header magic number when checksums read 32-bit words as little-endian.
pub const WAL_MAGIC_LE: u32 = 0x377F_0682;

/// SQLite WAL header magic number when checksums read 32-bit words as big-endian.
pub const WAL_MAGIC_BE: u32 = 0x377F_0683;

/// Word byte-order used by [`wal_checksum_bytes`], selected by the WAL header magic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChecksumEndian {
    /// Little-endian 32-bit words (`magic == 0x377F_0682`).
    Little,
    /// Big-endian 32-bit words (`magic == 0x377F_0683`).
    Big,
}

impl ChecksumEndian {
    /// Decodes word endianness from a 32-bit WAL magic value.
    #[must_use]
    pub const fn from_magic(magic: u32) -> Option<Self> {
        match magic {
            WAL_MAGIC_LE => Some(Self::Little),
            WAL_MAGIC_BE => Some(Self::Big),
            _ => None,
        }
    }

    /// Returns the WAL header magic number corresponding to this checksum endianness.
    #[must_use]
    pub const fn magic(self) -> u32 {
        match self {
            Self::Little => WAL_MAGIC_LE,
            Self::Big => WAL_MAGIC_BE,
        }
    }
}

/// Pair of 32-bit cumulative WAL checksum accumulators `(s0, s1)`.
pub type WalChecksum = (u32, u32);

/// Extends cumulative SQLite WAL checksum `initial` across `bytes`.
///
/// Mirrors SQLite's `walChecksumBytes` in `src/wal.c`: processes 8-byte `(x0, x1)`
/// pairs in the word order dictated by `endian`, updating:
/// `s0 = s0.wrapping_add(x0).wrapping_add(s1)`
/// `s1 = s1.wrapping_add(x1).wrapping_add(s0)`.
///
/// # Errors
///
/// Returns [`WalError::InvalidFrame`] if `bytes` is empty or its length is not a
/// multiple of 8.
pub fn wal_checksum_bytes(
    endian: ChecksumEndian,
    initial: WalChecksum,
    bytes: &[u8],
) -> Result<WalChecksum, WalError> {
    if bytes.is_empty() || !bytes.len().is_multiple_of(8) {
        return Err(WalError::InvalidFrame);
    }

    let (mut s0, mut s1) = initial;
    let (chunks, _) = bytes.as_chunks::<8>();
    match endian {
        ChecksumEndian::Little => {
            for chunk in chunks {
                let x0 = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
                let x1 = u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
                s0 = s0.wrapping_add(x0).wrapping_add(s1);
                s1 = s1.wrapping_add(x1).wrapping_add(s0);
            }
        }
        ChecksumEndian::Big => {
            for chunk in chunks {
                let x0 = u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
                let x1 = u32::from_be_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
                s0 = s0.wrapping_add(x0).wrapping_add(s1);
                s1 = s1.wrapping_add(x1).wrapping_add(s0);
            }
        }
    }

    Ok((s0, s1))
}
