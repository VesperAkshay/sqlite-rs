//! SQLite rollback journal header encoding and decoding.

use crate::JournalError;

/// SQLite rollback journal magic header prefix (8 bytes).
pub const JOURNAL_MAGIC: [u8; 8] = [0xD9, 0xD5, 0x05, 0xF9, 0x20, 0xA1, 0x63, 0xD7];

/// Default journal header sector size in bytes.
pub const DEFAULT_SECTOR_SIZE: u32 = 512;

/// Minimum byte length of the populated fields in a rollback journal header.
const MIN_HEADER_FIELDS_LEN: usize = 28;

/// Decoded SQLite rollback journal header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JournalHeader {
    /// Number of valid page records in this journal segment (`0xFFFF_FFFF` means
    /// derive count from file length).
    pub record_count: u32,
    /// Random checksum initializer nonce.
    pub nonce: u32,
    /// Database page count prior to the transaction.
    pub initial_db_pages: u32,
    /// Device sector size (and padded header size) in bytes.
    pub sector_size: u32,
    /// Database page size in bytes.
    pub page_size: u32,
}

/// Encodes `header` into a zero-padded `header.sector_size`-byte buffer.
///
/// # Errors
///
/// Returns [`JournalError::InvalidHeader`] if `sector_size < 512`, is not a power of two,
/// or `page_size` is outside `[512, 65536]` / not a power of two.
pub fn encode_journal_header(header: &JournalHeader) -> Result<Vec<u8>, JournalError> {
    if header.sector_size < 512
        || !header.sector_size.is_power_of_two()
        || !(512..=65_536).contains(&header.page_size)
        || !header.page_size.is_power_of_two()
    {
        return Err(JournalError::InvalidHeader);
    }

    let sector_len =
        usize::try_from(header.sector_size).map_err(|_| JournalError::InvalidHeader)?;
    let mut buf = vec![0_u8; sector_len];

    buf[0..8].copy_from_slice(&JOURNAL_MAGIC);
    buf[8..12].copy_from_slice(&header.record_count.to_be_bytes());
    buf[12..16].copy_from_slice(&header.nonce.to_be_bytes());
    buf[16..20].copy_from_slice(&header.initial_db_pages.to_be_bytes());
    buf[20..24].copy_from_slice(&header.sector_size.to_be_bytes());
    buf[24..28].copy_from_slice(&header.page_size.to_be_bytes());
    Ok(buf)
}

/// Decodes a SQLite rollback journal header from the start of `bytes`.
///
/// # Errors
///
/// Returns [`JournalError::InvalidHeader`] if `bytes` is shorter than 28 bytes or
/// `sector_size`/`page_size` are invalid, or [`JournalError::InvalidMagic`] if the
/// 8-byte journal magic prefix does not match.
pub fn decode_journal_header(bytes: &[u8]) -> Result<JournalHeader, JournalError> {
    if bytes.len() < MIN_HEADER_FIELDS_LEN {
        return Err(JournalError::InvalidHeader);
    }

    if bytes[0..8] != JOURNAL_MAGIC {
        return Err(JournalError::InvalidMagic);
    }

    let record_count = u32::from_be_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
    let nonce = u32::from_be_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]);
    let initial_db_pages = u32::from_be_bytes([bytes[16], bytes[17], bytes[18], bytes[19]]);
    let sector_size = u32::from_be_bytes([bytes[20], bytes[21], bytes[22], bytes[23]]);
    let page_size = u32::from_be_bytes([bytes[24], bytes[25], bytes[26], bytes[27]]);

    if sector_size < 512
        || !sector_size.is_power_of_two()
        || !(512..=65_536).contains(&page_size)
        || !page_size.is_power_of_two()
    {
        return Err(JournalError::InvalidHeader);
    }

    let sector_len = usize::try_from(sector_size).map_err(|_| JournalError::InvalidHeader)?;
    if bytes.len() < sector_len {
        return Err(JournalError::InvalidHeader);
    }

    Ok(JournalHeader {
        record_count,
        nonce,
        initial_db_pages,
        sector_size,
        page_size,
    })
}

/// Validates whether `name` matches SQLite's super-journal naming rules (`-mj...` or `.9XX`).
#[must_use]
pub fn is_valid_super_journal_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    let n = bytes.len();
    if n >= 4
        && bytes[n - 4] == b'.'
        && bytes[n - 3] == b'9'
        && bytes[n - 2..].iter().all(u8::is_ascii_hexdigit)
    {
        return true;
    }
    n >= 12
        && &bytes[n - 12..n - 9] == b"-mj"
        && bytes[n - 3] == b'9'
        && bytes[n - 9..].iter().all(u8::is_ascii_hexdigit)
}

// SQLite adds plain C chars to an unsigned 32-bit accumulator. Use
// the local ABI for writing, and accept either signedness on recovery.
fn path_checksum(bytes: &[u8]) -> u32 {
    bytes.iter().fold(0_u32, |acc, &b| {
        acc.wrapping_add_signed(i32::from(std::ffi::c_char::from_ne_bytes([b])))
    })
}
/// Encodes a SQLite super-journal trailer (`name || len: u32 || cksum: u32 || JOURNAL_MAGIC`).
#[must_use]
pub fn encode_super_journal_trailer(super_journal_name: &str) -> Vec<u8> {
    let name_bytes = super_journal_name.as_bytes();
    let len = u32::try_from(name_bytes.len()).unwrap_or(u32::MAX);
    let cksum = path_checksum(name_bytes);

    let mut out = Vec::with_capacity(name_bytes.len() + 16);
    out.extend_from_slice(name_bytes);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(&cksum.to_be_bytes());
    out.extend_from_slice(&JOURNAL_MAGIC);
    out
}

/// Reads a valid super-journal reference from the end of a rollback journal, if present.
#[must_use]
pub fn read_super_journal_trailer(journal_bytes: &[u8]) -> Option<String> {
    let sz = journal_bytes.len();
    if sz < 16 {
        return None;
    }
    if journal_bytes[sz - 8..] != JOURNAL_MAGIC {
        return None;
    }
    let len = usize::try_from(u32::from_be_bytes([
        journal_bytes[sz - 16],
        journal_bytes[sz - 15],
        journal_bytes[sz - 14],
        journal_bytes[sz - 13],
    ]))
    .ok()?;
    if len == 0 || len > sz - 16 {
        return None;
    }
    let expected_cksum = u32::from_be_bytes([
        journal_bytes[sz - 12],
        journal_bytes[sz - 11],
        journal_bytes[sz - 10],
        journal_bytes[sz - 9],
    ]);
    let name_start = sz - 16 - len;
    let name_bytes = &journal_bytes[name_start..sz - 16];
    let actual_cksum: u32 = name_bytes
        .iter()
        .fold(0_u32, |acc, &b| acc.wrapping_add(u32::from(b)));
    if actual_cksum != expected_cksum
        && name_bytes.iter().fold(0_u32, |acc, &b| {
            acc.wrapping_add_signed(i32::from(i8::from_ne_bytes([b])))
        }) != expected_cksum
    {
        return None;
    }
    let name = std::str::from_utf8(name_bytes).ok()?;
    is_valid_super_journal_name(name).then(|| name.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn journal_header_round_trips() {
        let header = JournalHeader {
            record_count: 3,
            nonce: 0x1234_5678,
            initial_db_pages: 2,
            sector_size: 512,
            page_size: 512,
        };
        let encoded = encode_journal_header(&header).unwrap();
        assert_eq!(encoded.len(), 512);
        let decoded = decode_journal_header(&encoded).unwrap();
        assert_eq!(decoded, header);
    }
}
