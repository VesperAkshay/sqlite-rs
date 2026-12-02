//! SQLite Format 3 `-wal` 32-byte header and 24-byte frame header codecs.

use sqlite_storage::{PageId, PageSize};

use crate::WalError;
use crate::wal::{ChecksumEndian, WalChecksum, wal_checksum_bytes};

/// Byte length of the SQLite WAL file header.
pub const WAL_HEADER_SIZE: usize = 32;

/// Byte length of each SQLite WAL frame header.
pub const WAL_FRAME_HEADER_SIZE: usize = 24;

/// SQLite Format 3 WAL file format version constant (`WAL_MAX_VERSION`).
pub const WAL_FORMAT_VERSION: u32 = 3_007_000;

/// Decoded 32-byte SQLite WAL file header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalHeader {
    /// Word endianness selected by `magic` (`0x377F_0682` LE / `0x377F_0683` BE).
    pub checksum_endian: ChecksumEndian,
    /// WAL format version (must equal [`WAL_FORMAT_VERSION`] = `3_007_000`).
    pub format_version: u32,
    /// Database page size in bytes (`512..=65_536`, power of two).
    pub page_size: PageSize,
    /// Monotonic checkpoint sequence number.
    pub checkpoint_seq: u32,
    /// Generation salt word 1.
    pub salt1: u32,
    /// Generation salt word 2.
    pub salt2: u32,
    /// Checksum `(s0, s1)` over header bytes `0..24`.
    pub checksum: WalChecksum,
}

impl WalHeader {
    /// Constructs a valid WAL header and computes its header checksum `(s0, s1)`.
    #[must_use]
    pub fn new(
        checksum_endian: ChecksumEndian,
        page_size: PageSize,
        checkpoint_seq: u32,
        salt1: u32,
        salt2: u32,
    ) -> Self {
        let mut raw = [0_u8; WAL_HEADER_SIZE];
        write_header_prefix(
            &mut raw,
            checksum_endian,
            WAL_FORMAT_VERSION,
            page_size,
            checkpoint_seq,
            salt1,
            salt2,
        );
        let checksum = wal_checksum_bytes(checksum_endian, (0, 0), &raw[..24]).unwrap_or((0, 0));
        Self {
            checksum_endian,
            format_version: WAL_FORMAT_VERSION,
            page_size,
            checkpoint_seq,
            salt1,
            salt2,
            checksum,
        }
    }

    /// Returns `(salt1, salt2)`.
    #[must_use]
    pub const fn salts(self) -> (u32, u32) {
        (self.salt1, self.salt2)
    }

    /// Returns the total byte stride of one WAL frame (`24 + page_size`).
    #[must_use]
    pub const fn frame_stride(self) -> usize {
        WAL_FRAME_HEADER_SIZE + self.page_size.as_usize()
    }

    /// Encodes this WAL header into a 32-byte array.
    #[must_use]
    pub fn encode(self) -> [u8; WAL_HEADER_SIZE] {
        let mut out = [0_u8; WAL_HEADER_SIZE];
        self.encode_into(&mut out);
        out
    }

    /// Encodes this WAL header directly into `out`.
    pub fn encode_into(self, out: &mut [u8; WAL_HEADER_SIZE]) {
        write_header_prefix(
            out,
            self.checksum_endian,
            self.format_version,
            self.page_size,
            self.checkpoint_seq,
            self.salt1,
            self.salt2,
        );
        out[24..28].copy_from_slice(&self.checksum.0.to_be_bytes());
        out[28..32].copy_from_slice(&self.checksum.1.to_be_bytes());
    }
}

fn write_header_prefix(
    out: &mut [u8; WAL_HEADER_SIZE],
    checksum_endian: ChecksumEndian,
    format_version: u32,
    page_size: PageSize,
    checkpoint_seq: u32,
    salt1: u32,
    salt2: u32,
) {
    out[0..4].copy_from_slice(&checksum_endian.magic().to_be_bytes());
    out[4..8].copy_from_slice(&format_version.to_be_bytes());
    out[8..12].copy_from_slice(&page_size.get().to_be_bytes());
    out[12..16].copy_from_slice(&checkpoint_seq.to_be_bytes());
    out[16..20].copy_from_slice(&salt1.to_be_bytes());
    out[20..24].copy_from_slice(&salt2.to_be_bytes());
}

/// Exact classification of WAL header inspection matching `wal.c` (`walIndexRecover`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeaderInspection {
    Valid(WalHeader),
    InvalidMagic(u32),
    InvalidPageSize(u32),
    ChecksumMismatch,
    UnsupportedFormatVersion(u32),
}

/// Inspects a 32-byte WAL header buffer following the exact validation order in
/// `upstream/sqlite/src/wal.c` (`walIndexRecover`).
#[must_use]
pub(crate) fn inspect_wal_header(bytes: &[u8; WAL_HEADER_SIZE]) -> HeaderInspection {
    let magic = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    let Some(checksum_endian) = ChecksumEndian::from_magic(magic) else {
        return HeaderInspection::InvalidMagic(magic);
    };

    let raw_page_size = u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
    let Ok(page_size) = PageSize::new(raw_page_size) else {
        return HeaderInspection::InvalidPageSize(raw_page_size);
    };

    let expected_s0 = u32::from_be_bytes([bytes[24], bytes[25], bytes[26], bytes[27]]);
    let expected_s1 = u32::from_be_bytes([bytes[28], bytes[29], bytes[30], bytes[31]]);
    let Ok(computed) = wal_checksum_bytes(checksum_endian, (0, 0), &bytes[..24]) else {
        return HeaderInspection::ChecksumMismatch;
    };
    if computed != (expected_s0, expected_s1) {
        return HeaderInspection::ChecksumMismatch;
    }

    let format_version = u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
    if format_version != WAL_FORMAT_VERSION {
        return HeaderInspection::UnsupportedFormatVersion(format_version);
    }

    let checkpoint_seq = u32::from_be_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);
    let salt1 = u32::from_be_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]);
    let salt2 = u32::from_be_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]);

    HeaderInspection::Valid(WalHeader {
        checksum_endian,
        format_version,
        page_size,
        checkpoint_seq,
        salt1,
        salt2,
        checksum: computed,
    })
}

/// Decodes and checksum-verifies a 32-byte SQLite WAL header.
///
/// # Errors
///
/// Returns [`WalError::InvalidHeader`] if truncated, magic/page size is invalid, or
/// the header checksum fails, or [`WalError::UnsupportedFormatVersion`] if the
/// checksum-valid header uses a format version other than `3007000`.
pub fn decode_wal_header(bytes: &[u8]) -> Result<WalHeader, WalError> {
    if bytes.len() < WAL_HEADER_SIZE {
        return Err(WalError::InvalidHeader);
    }
    let hdr_bytes: &[u8; WAL_HEADER_SIZE] = bytes[..WAL_HEADER_SIZE]
        .try_into()
        .map_err(|_| WalError::InvalidHeader)?;
    match inspect_wal_header(hdr_bytes) {
        HeaderInspection::Valid(hdr) => Ok(hdr),
        HeaderInspection::UnsupportedFormatVersion(v) => Err(WalError::UnsupportedFormatVersion(v)),
        HeaderInspection::InvalidMagic(_)
        | HeaderInspection::InvalidPageSize(_)
        | HeaderInspection::ChecksumMismatch => Err(WalError::InvalidHeader),
    }
}

/// Decoded 24-byte SQLite WAL frame header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalFrameHeader {
    /// One-based database page number written by this frame.
    pub page_id: PageId,
    /// Post-commit database size in pages (`> 0` marks a commit frame, `0` intermediate).
    pub db_size_after_commit: u32,
    /// Frame generation salt word 1.
    pub salt1: u32,
    /// Frame generation salt word 2.
    pub salt2: u32,
    /// Cumulative checksum `(s0, s1)` stored in this frame header.
    pub checksum: WalChecksum,
}

impl WalFrameHeader {
    /// Returns `true` when this frame closes and commits a transaction (`db_size_after_commit > 0`).
    #[must_use]
    pub const fn is_commit(self) -> bool {
        self.db_size_after_commit > 0
    }

    /// Encodes this 24-byte frame header into `out`.
    pub fn encode_into(self, out: &mut [u8; WAL_FRAME_HEADER_SIZE]) {
        out[0..4].copy_from_slice(&self.page_id.get().to_be_bytes());
        out[4..8].copy_from_slice(&self.db_size_after_commit.to_be_bytes());
        out[8..12].copy_from_slice(&self.salt1.to_be_bytes());
        out[12..16].copy_from_slice(&self.salt2.to_be_bytes());
        out[16..20].copy_from_slice(&self.checksum.0.to_be_bytes());
        out[20..24].copy_from_slice(&self.checksum.1.to_be_bytes());
    }
}

/// Raw fields extracted from a 24-byte frame header prior to `PageId` validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RawWalFrameHeader {
    pub raw_page_number: u32,
    pub db_size_after_commit: u32,
    pub salt1: u32,
    pub salt2: u32,
    pub checksum: WalChecksum,
}

#[must_use]
pub(crate) fn parse_raw_frame_header(bytes: &[u8; WAL_FRAME_HEADER_SIZE]) -> RawWalFrameHeader {
    RawWalFrameHeader {
        raw_page_number: u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]),
        db_size_after_commit: u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]),
        salt1: u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]),
        salt2: u32::from_be_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]),
        checksum: (
            u32::from_be_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]),
            u32::from_be_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]),
        ),
    }
}

/// Encodes one complete WAL frame (`24B` header + `page_data`) onto `out`, chaining
/// `prev_cksum` across header bytes `0..8` and `page_data` and returning the new
/// cumulative checksum.
///
/// # Errors
///
/// Returns [`WalError::BufferLengthMismatch`] if `page_data.len()` does not equal
/// `page_size.as_usize()`.
pub fn encode_wal_frame_into(
    header: &WalHeader,
    prev_cksum: WalChecksum,
    page_id: PageId,
    db_size_after_commit: u32,
    page_data: &[u8],
    out: &mut Vec<u8>,
) -> Result<WalChecksum, WalError> {
    if page_data.len() != header.page_size.as_usize() {
        return Err(WalError::BufferLengthMismatch {
            expected: header.page_size.as_usize(),
            actual: page_data.len(),
        });
    }

    let mut hdr_buf = [0_u8; WAL_FRAME_HEADER_SIZE];
    hdr_buf[0..4].copy_from_slice(&page_id.get().to_be_bytes());
    hdr_buf[4..8].copy_from_slice(&db_size_after_commit.to_be_bytes());
    hdr_buf[8..12].copy_from_slice(&header.salt1.to_be_bytes());
    hdr_buf[12..16].copy_from_slice(&header.salt2.to_be_bytes());

    let cksum = wal_checksum_bytes(header.checksum_endian, prev_cksum, &hdr_buf[..8])?;
    let cksum = wal_checksum_bytes(header.checksum_endian, cksum, page_data)?;

    hdr_buf[16..20].copy_from_slice(&cksum.0.to_be_bytes());
    hdr_buf[20..24].copy_from_slice(&cksum.1.to_be_bytes());

    out.reserve(WAL_FRAME_HEADER_SIZE + page_data.len());
    out.extend_from_slice(&hdr_buf);
    out.extend_from_slice(page_data);
    Ok(cksum)
}

/// Returns the byte offset of 1-based WAL `frame_index` (`32 + (frame_index - 1) * (24 + page_size)`).
///
/// # Errors
///
/// Returns [`WalError::InvalidFrame`] if `frame_index == 0` or offset calculation overflows `u64`.
pub fn wal_frame_byte_offset(frame_index: u32, page_size: PageSize) -> Result<u64, WalError> {
    if frame_index == 0 {
        return Err(WalError::InvalidFrame);
    }
    let header_len = u64::try_from(WAL_HEADER_SIZE).map_err(|_| WalError::InvalidFrame)?;
    let frame_hdr_len = u64::try_from(WAL_FRAME_HEADER_SIZE).map_err(|_| WalError::InvalidFrame)?;
    let frame_stride = frame_hdr_len
        .checked_add(u64::from(page_size.get()))
        .ok_or(WalError::InvalidFrame)?;
    let rel_frames = u64::from(frame_index - 1);
    rel_frames
        .checked_mul(frame_stride)
        .and_then(|rel_bytes| header_len.checked_add(rel_bytes))
        .ok_or(WalError::InvalidFrame)
}
