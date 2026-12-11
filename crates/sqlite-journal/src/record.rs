//! SQLite rollback journal page record encoding, decoding, and checksums.

use sqlite_storage::PageId;

use crate::JournalError;

/// A single pre-transaction page snapshot stored in a rollback journal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalRecord {
    /// One-based page number of the recorded page.
    pub page_id: PageId,
    /// Original pre-transaction bytes of the page.
    pub data: Vec<u8>,
    /// SQLite `pager_cksum` computed over `data` using the header nonce.
    pub checksum: u32,
}

/// Computes SQLite's `pager_cksum` over `page_data` starting from `nonce`.
///
/// Matches SQLite's `pager.c` algorithm: starting at `i = page_size - 200`,
/// sum `page_data[i]` while `i > 0`, stepping `i -= 200`.
#[must_use]
pub fn pager_checksum(page_data: &[u8], nonce: u32) -> u32 {
    let mut cksum = nonce;
    if page_data.len() <= 200 {
        return cksum;
    }

    let mut idx = page_data.len() - 200;
    while idx > 0 {
        cksum = cksum.wrapping_add(u32::from(page_data[idx]));
        if idx < 200 {
            break;
        }
        idx -= 200;
    }
    cksum
}

/// Encodes a rollback journal page record (`page_no: u32 || page_data || checksum: u32`).
#[must_use]
pub fn encode_journal_record(page_id: PageId, page_data: &[u8], nonce: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + page_data.len());
    encode_journal_record_into(page_id, page_data, nonce, &mut out);
    out
}

/// Appends an encoded rollback journal page record (`page_no: u32 || page_data || checksum: u32`)
/// into `out`.
pub fn encode_journal_record_into(
    page_id: PageId,
    page_data: &[u8],
    nonce: u32,
    out: &mut Vec<u8>,
) {
    let cksum = pager_checksum(page_data, nonce);
    out.reserve(8 + page_data.len());
    out.extend_from_slice(&page_id.get().to_be_bytes());
    out.extend_from_slice(page_data);
    out.extend_from_slice(&cksum.to_be_bytes());
}

/// Validates and decodes a single rollback journal record of `page_size` bytes in place,
/// returning `(page_id, page_slice, checksum)` without allocating a `Vec<u8>`.
///
/// # Errors
///
/// Returns [`JournalError::CorruptRecord`] if `bytes` has the wrong length, the
/// page number is `0`, or the checksum does not match `nonce`.
pub fn decode_journal_record_ref(
    bytes: &[u8],
    page_size: usize,
    nonce: u32,
) -> Result<(PageId, &[u8], u32), JournalError> {
    let expected_len = 8 + page_size;
    if bytes.len() < expected_len {
        return Err(JournalError::CorruptRecord);
    }

    let raw_page_id = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    let page_id = PageId::new(raw_page_id).map_err(|_| JournalError::CorruptRecord)?;
    let data = &bytes[4..4 + page_size];
    let checksum = u32::from_be_bytes([
        bytes[4 + page_size],
        bytes[5 + page_size],
        bytes[6 + page_size],
        bytes[7 + page_size],
    ]);

    if pager_checksum(data, nonce) != checksum {
        return Err(JournalError::CorruptRecord);
    }

    Ok((page_id, data, checksum))
}

/// Decodes and checksum-verifies a single rollback journal record of `page_size` bytes.
///
/// # Errors
///
/// Returns [`JournalError::CorruptRecord`] if `bytes` has the wrong length, the
/// page number is `0`, or the checksum does not match `nonce`.
pub fn decode_journal_record(
    bytes: &[u8],
    page_size: usize,
    nonce: u32,
) -> Result<JournalRecord, JournalError> {
    let (page_id, data, checksum) = decode_journal_record_ref(bytes, page_size, nonce)?;
    Ok(JournalRecord {
        page_id,
        data: data.to_vec(),
        checksum,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksum_and_record_round_trip() {
        let mut page = vec![0_u8; 512];
        page[112] = 0x11;
        page[312] = 0x22;
        page[0] = 0xFF; // index 0 is excluded by SQLite's `while (i > 0)` loop

        let nonce = 0xDEAD_BEEF;
        assert_eq!(
            pager_checksum(&page, nonce),
            nonce.wrapping_add(0x11).wrapping_add(0x22)
        );

        let id = PageId::new(2).unwrap();
        let encoded = encode_journal_record(id, &page, nonce);
        assert_eq!(encoded.len(), 520);

        let decoded = decode_journal_record(&encoded, 512, nonce).unwrap();
        assert_eq!(decoded.page_id, id);
        assert_eq!(decoded.data, page);

        // Corrupting a checksummed byte fails verification.
        let mut tampered = encoded;
        tampered[4 + 112] ^= 0x01;
        assert!(matches!(
            decode_journal_record(&tampered, 512, nonce),
            Err(JournalError::CorruptRecord)
        ));
    }
}
