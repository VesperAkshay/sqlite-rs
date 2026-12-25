//! SQLite record serialization and varint encoding.

use std::cmp::Ordering;

use crate::{IndexColumnSpec, Value, ValueRef};

/// Errors returned by record encoding and decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RecordError {
    /// Input ended before a complete value could be read.
    UnexpectedEof,
    /// Record header size is invalid.
    InvalidHeaderSize,
    /// Serial type 10 or 11 is reserved.
    ReservedSerialType(u64),
    /// Length or size cannot be represented.
    LengthOverflow,
    /// Text payload is not valid UTF-8.
    InvalidUtf8,
    /// Record contains bytes beyond its declared values.
    TrailingBytes,
    /// Seek or column index exceeds the configured column specification length.
    ColumnOutOfBounds {
        /// Zero-based column index requested.
        column: usize,
        /// Number of configured columns.
        column_count: usize,
    },
}

impl std::fmt::Display for RecordError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::UnexpectedEof => f.write_str("unexpected end of record input"),
            Self::InvalidHeaderSize => f.write_str("invalid record header size"),
            Self::ReservedSerialType(serial) => {
                write!(f, "reserved SQLite serial type: {serial}")
            }
            Self::LengthOverflow => f.write_str("record length or size overflow"),
            Self::InvalidUtf8 => f.write_str("invalid UTF-8 in record text payload"),
            Self::TrailingBytes => f.write_str("unexpected trailing bytes in record payload"),
            Self::ColumnOutOfBounds {
                column,
                column_count,
            } => write!(
                f,
                "record column index {column} out of bounds for {column_count} columns"
            ),
        }
    }
}

impl std::error::Error for RecordError {}

/// Returns the encoded byte length of `value` as a SQLite varint (`1..=9`).
#[must_use]
pub const fn varint_len(value: u64) -> usize {
    if value > 0x00FF_FFFF_FFFF_FFFF {
        return 9;
    }

    let mut bytes_needed = 1;
    while bytes_needed < 8 && value > ((1_u64 << (bytes_needed * 7)) - 1) {
        bytes_needed += 1;
    }
    bytes_needed
}

/// Appends `value` in SQLite's 1ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã¢â‚¬Å“9 byte varint format directly onto `output`.
pub fn encode_varint_into(value: u64, output: &mut Vec<u8>) {
    // SQLite's 9-byte varint stores bits 63..8 across 8 7-bit groups (MSB set),
    // followed by the full low byte (bits 7..0) in the 9th byte.
    if value > 0x00FF_FFFF_FFFF_FFFF {
        let top = value >> 8;
        for shift in (0..8).rev() {
            let byte = ((top >> (shift * 7)) & 0x7F) as u8;
            output.push(byte | 0x80);
        }
        output.push((value & 0xFF) as u8);
        return;
    }

    let bytes_needed = varint_len(value);
    for index in 0..bytes_needed {
        let shift = (bytes_needed - index - 1) * 7;
        let mut byte = ((value >> shift) & 0x7F) as u8;
        if index + 1 != bytes_needed {
            byte |= 0x80;
        }
        output.push(byte);
    }
}

/// Encodes an unsigned integer using SQLite's 1ÃƒÆ’Ã†â€™Ãƒâ€šÃ‚Â¢ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â€šÂ¬Ã…Â¡Ãƒâ€šÃ‚Â¬ÃƒÆ’Ã‚Â¢ÃƒÂ¢Ã¢â‚¬Å¡Ã‚Â¬Ãƒâ€¦Ã¢â‚¬Å“9 byte varint format.
#[must_use]
pub fn encode_varint(value: u64) -> Vec<u8> {
    let mut output = Vec::with_capacity(varint_len(value));
    encode_varint_into(value, &mut output);
    output
}

/// Decodes an SQLite varint.
///
/// Returns the decoded value and number of bytes consumed.
///
/// # Errors
///
/// Returns [`RecordError::UnexpectedEof`] if `input` is empty or ends before the
/// varint terminates.
pub fn decode_varint(input: &[u8]) -> Result<(u64, usize), RecordError> {
    if input.is_empty() {
        return Err(RecordError::UnexpectedEof);
    }

    if input[0] < 128 {
        return Ok((u64::from(input[0]), 1));
    }
    let mut value = 0_u64;

    for index in 0..8 {
        let byte = *input.get(index).ok_or(RecordError::UnexpectedEof)?;

        value = (value << 7) | u64::from(byte & 0x7F);

        if byte & 0x80 == 0 {
            return Ok((value, index + 1));
        }
    }

    let ninth = *input.get(8).ok_or(RecordError::UnexpectedEof)?;

    value = (value << 8) | u64::from(ninth);

    Ok((value, 9))
}

fn serial_type_and_payload_len(value: ValueRef<'_>) -> Result<(u64, usize), RecordError> {
    match value {
        ValueRef::Null => Ok((0, 0)),

        ValueRef::Integer(0) => Ok((8, 0)),
        ValueRef::Integer(1) => Ok((9, 0)),

        ValueRef::Integer(v) if i8::try_from(v).is_ok() => Ok((1, 1)),
        ValueRef::Integer(v) if i16::try_from(v).is_ok() => Ok((2, 2)),
        ValueRef::Integer(v) if (-8_388_608..=8_388_607).contains(&v) => Ok((3, 3)),
        ValueRef::Integer(v) if i32::try_from(v).is_ok() => Ok((4, 4)),
        ValueRef::Integer(v) if (-140_737_488_355_328..=140_737_488_355_327).contains(&v) => {
            Ok((5, 6))
        }
        ValueRef::Integer(_) => Ok((6, 8)),

        ValueRef::Real(_) => Ok((7, 8)),

        ValueRef::Blob(bytes) => {
            let length = u64::try_from(bytes.len()).map_err(|_| RecordError::LengthOverflow)?;
            let serial = length
                .checked_mul(2)
                .and_then(|n| n.checked_add(12))
                .ok_or(RecordError::LengthOverflow)?;
            Ok((serial, bytes.len()))
        }

        ValueRef::Text(text) => {
            let length = u64::try_from(text.len()).map_err(|_| RecordError::LengthOverflow)?;
            let serial = length
                .checked_mul(2)
                .and_then(|n| n.checked_add(13))
                .ok_or(RecordError::LengthOverflow)?;
            Ok((serial, text.len()))
        }
    }
}

/// Returns the SQLite serial type for a value.
///
/// # Errors
///
/// Returns [`RecordError::LengthOverflow`] if a text or blob length cannot be
/// represented as a SQLite serial type.
pub fn serial_type(value: &Value) -> Result<u64, RecordError> {
    serial_type_and_payload_len(value.as_ref()).map(|(serial, _)| serial)
}

fn measure_record_refs_iter<'a, I>(refs: I) -> Result<(usize, usize), RecordError>
where
    I: IntoIterator<Item = ValueRef<'a>>,
{
    let mut header_body_len = 0_usize;
    let mut payload_len = 0_usize;

    for value in refs {
        let (serial, value_len) = serial_type_and_payload_len(value)?;
        header_body_len = header_body_len
            .checked_add(varint_len(serial))
            .ok_or(RecordError::LengthOverflow)?;
        payload_len = payload_len
            .checked_add(value_len)
            .ok_or(RecordError::LengthOverflow)?;
    }

    // Header size includes the varint that stores the header size itself.
    let mut header_size = header_body_len
        .checked_add(1)
        .ok_or(RecordError::LengthOverflow)?;

    loop {
        let header_u64 = u64::try_from(header_size).map_err(|_| RecordError::LengthOverflow)?;
        let new_size = header_body_len
            .checked_add(varint_len(header_u64))
            .ok_or(RecordError::LengthOverflow)?;
        if new_size == header_size {
            break;
        }
        header_size = new_size;
    }

    Ok((header_size, payload_len))
}

fn append_record_refs_iter_into<'a, I>(refs: I, output: &mut Vec<u8>) -> Result<(), RecordError>
where
    I: Iterator<Item = ValueRef<'a>> + Clone,
{
    #[cfg(feature = "write-profile")]
    let t0 = std::time::Instant::now();
    #[cfg(feature = "write-profile")]
    let start_len = output.len();

    let (header_size, payload_len) = measure_record_refs_iter(refs.clone())?;
    let total_size = header_size
        .checked_add(payload_len)
        .ok_or(RecordError::LengthOverflow)?;
    output.reserve(total_size);

    let header_u64 = u64::try_from(header_size).map_err(|_| RecordError::LengthOverflow)?;
    encode_varint_into(header_u64, output);

    for value in refs.clone() {
        let (serial, _) = serial_type_and_payload_len(value)?;
        encode_varint_into(serial, output);
    }

    for value in refs {
        match value {
            ValueRef::Null => {}
            ValueRef::Integer(val) => {
                let (_, width) = serial_type_and_payload_len(value)?;
                if width > 0 {
                    let bytes = val.to_be_bytes();
                    output.extend_from_slice(&bytes[8 - width..]);
                }
            }
            ValueRef::Real(val) => output.extend_from_slice(&val.to_be_bytes()),
            ValueRef::Text(text) => output.extend_from_slice(text.as_bytes()),
            ValueRef::Blob(bytes) => output.extend_from_slice(bytes),
        }
    }

    #[cfg(feature = "write-profile")]
    crate::write_profile::record_encode(
        t0.elapsed().as_nanos(),
        u64::try_from(output.len().saturating_sub(start_len)).unwrap_or(0),
    );
    Ok(())
}

/// Returns the exact encoded byte length of `values` in SQLite record format without allocating.
///
/// # Errors
/// Returns [`RecordError::LengthOverflow`] if any serial type or the total size overflows.
pub fn encoded_record_size(values: &[Value]) -> Result<usize, RecordError> {
    let (header_size, payload_len) = measure_record_refs_iter(values.iter().map(Value::as_ref))?;
    header_size
        .checked_add(payload_len)
        .ok_or(RecordError::LengthOverflow)
}

/// Returns the exact encoded byte length of borrowed `refs` in SQLite record format without
/// allocating.
///
/// # Errors
/// Returns [`RecordError::LengthOverflow`] if any serial type or the total size overflows.
pub fn encoded_record_refs_size(refs: &[ValueRef<'_>]) -> Result<usize, RecordError> {
    let (header_size, payload_len) = measure_record_refs_iter(refs.iter().copied())?;
    header_size
        .checked_add(payload_len)
        .ok_or(RecordError::LengthOverflow)
}

/// Appends the two-pass SQLite record encoding of `values` directly onto `output` without
/// intermediate allocations.
///
/// # Errors
/// Returns [`RecordError::LengthOverflow`] if any value's serial type or record size overflows.
pub fn append_record_into(values: &[Value], output: &mut Vec<u8>) -> Result<(), RecordError> {
    append_record_refs_iter_into(values.iter().map(Value::as_ref), output)
}

/// Appends the two-pass SQLite record encoding of borrowed `refs` directly onto `output` without
/// intermediate allocations or `String`/`Vec<u8>` clones.
///
/// # Errors
/// Returns [`RecordError::LengthOverflow`] if any value's serial type or record size overflows.
pub fn append_record_refs_into(
    refs: &[ValueRef<'_>],
    output: &mut Vec<u8>,
) -> Result<(), RecordError> {
    append_record_refs_iter_into(refs.iter().copied(), output)
}

/// Encodes `values` into SQLite record format inside `output` using a two-pass flat-buffer
/// encoder (`output` is cleared and reused with zero intermediate `Vec` allocations).
///
/// # Errors
/// Returns [`RecordError::LengthOverflow`] if any value's serial type or record size overflows.
pub fn encode_record_into(values: &[Value], output: &mut Vec<u8>) -> Result<(), RecordError> {
    output.clear();
    append_record_into(values, output)
}

/// Encodes borrowed `refs` into SQLite record format inside `output` using a two-pass
/// flat-buffer encoder (`output` is cleared and reused with zero intermediate `Vec` or element
/// allocations).
///
/// # Errors
/// Returns [`RecordError::LengthOverflow`] if any value's serial type or record size overflows.
pub fn encode_record_refs_into(
    refs: &[ValueRef<'_>],
    output: &mut Vec<u8>,
) -> Result<(), RecordError> {
    output.clear();
    append_record_refs_into(refs, output)
}

/// Encodes a record containing SQLite values.
///
/// The output contains:
/// - Header-size varint
/// - One serial-type varint per value
/// - The value payloads
///
/// # Errors
///
/// Returns [`RecordError::LengthOverflow`] if any value's serial type or the
/// resulting header size overflows `u64`.
pub fn encode_record(values: &[Value]) -> Result<Vec<u8>, RecordError> {
    let mut output = Vec::new();
    encode_record_into(values, &mut output)?;
    Ok(output)
}

/// Decodes an SQLite record into values.
///
/// # Errors
///
/// Returns an error if the input is truncated ([`RecordError::UnexpectedEof`]),
/// the header size is invalid ([`RecordError::InvalidHeaderSize`]), a length
/// overflows `usize` ([`RecordError::LengthOverflow`]), a reserved serial type
/// is encountered ([`RecordError::ReservedSerialType`]), a text payload is
/// not valid UTF-8 ([`RecordError::InvalidUtf8`]), or trailing bytes remain
/// after the declared values ([`RecordError::TrailingBytes`]).
pub fn decode_record(input: &[u8]) -> Result<Vec<Value>, RecordError> {
    let (header_size, header_varint_size) = decode_varint(input)?;

    let header_size = usize::try_from(header_size).map_err(|_| RecordError::LengthOverflow)?;

    if header_size < header_varint_size || header_size > input.len() {
        return Err(RecordError::InvalidHeaderSize);
    }

    let mut header_cursor = header_varint_size;
    let mut serial_types = Vec::new();

    while header_cursor < header_size {
        let (serial, consumed) = decode_varint(&input[header_cursor..header_size])?;
        serial_types.push(serial);
        header_cursor += consumed;
    }

    if header_cursor != header_size {
        return Err(RecordError::InvalidHeaderSize);
    }

    let mut payload_cursor = header_size;
    let mut values = Vec::with_capacity(serial_types.len());

    for serial in serial_types {
        let value = decode_value(serial, input, &mut payload_cursor)?;
        values.push(value);
    }

    if payload_cursor != input.len() {
        return Err(RecordError::TrailingBytes);
    }

    Ok(values)
}

/// Compares a search key slice `target` against a complete local SQLite record slice
/// column-by-column without allocating a decoded `Vec<Value>`, stopping at the first
/// differing column.
///
/// Algorithmic reference: SQLite 3.55.0 `src/vdbeaux.c` (`vdbeRecordCompareDebug` /
/// `sqlite3VdbeSerialGet`), delegating column ordering to [`ValueRef::sqlite_cmp_collation`].
///
/// # Errors
/// Returns [`RecordError`] if the record header, serial types, payload bounds, or
/// inspected UTF-8 text slices are malformed.
pub fn compare_index_values_to_record(
    target: &[Value],
    record_bytes: &[u8],
    specs: &[IndexColumnSpec],
) -> Result<Ordering, RecordError> {
    compare_record_columns(target, record_bytes, specs, false)
}

/// Compares `target` against the leading `target.len()` columns of a complete local
/// SQLite record slice without allocating a decoded `Vec<Value>`.
///
/// Returns [`Ordering::Equal`] when all `target.len()` columns match (even when the
/// record stores additional trailing columns such as an index `rowid` tie-breaker).
///
/// # Errors
/// Returns [`RecordError`] if the record header, serial types, payload bounds, or
/// inspected UTF-8 text slices are malformed.
pub fn compare_index_values_to_record_prefix(
    target: &[Value],
    record_bytes: &[u8],
    specs: &[IndexColumnSpec],
) -> Result<Ordering, RecordError> {
    compare_record_columns(target, record_bytes, specs, true)
}

/// Compares a borrowed [`ValueRef`] slice `target` against a complete local SQLite
/// record slice using [`RecordScratch`] and [`BorrowedRecord`] without allocating
/// owned [`Value`]s.
///
/// Trailing columns beyond `specs.len()` (including an index `rowid` tie-breaker)
/// always compare ascending with [`Collation::Binary`](crate::Collation::Binary).
///
/// # Errors
/// Returns [`RecordError`] if the record header, serial types, payload bounds, or
/// inspected UTF-8 text slices are malformed.
pub fn compare_index_valuerefs_to_record(
    target: &[ValueRef<'_>],
    record_bytes: &[u8],
    specs: &[IndexColumnSpec],
    scratch: &mut RecordScratch,
) -> Result<Ordering, RecordError> {
    compare_valuerefs_with_borrowed_record(target, record_bytes, specs, false, scratch)
}

/// Compares `target` against the leading `target.len()` columns of a complete local
/// SQLite record slice using [`BorrowedRecord`] without allocating owned [`Value`]s.
///
/// # Errors
/// Returns [`RecordError`] if the record header, serial types, payload bounds, or
/// inspected UTF-8 text slices are malformed.
pub fn compare_index_valuerefs_to_record_prefix(
    target: &[ValueRef<'_>],
    record_bytes: &[u8],
    specs: &[IndexColumnSpec],
    scratch: &mut RecordScratch,
) -> Result<Ordering, RecordError> {
    compare_valuerefs_with_borrowed_record(target, record_bytes, specs, true, scratch)
}

/// Compares two complete encoded SQLite index records lazily column-by-column via
/// [`BorrowedRecord`] without allocating decoded `Vec<Value>`s.
///
/// When `prefix_only` is `true`, only the leading `specs.len()` key columns are
/// compared (returning [`Ordering::Equal`] if all key columns match regardless of
/// trailing `rowid` tie-breakers). When `prefix_only` is `false`, trailing columns
/// including `rowid` always compare ascending with [`Collation::Binary`](crate::Collation::Binary).
///
/// # Errors
/// Returns [`RecordError`] if either record header, serial types, payload bounds, or
/// inspected UTF-8 text slices are malformed.
pub fn compare_index_records(
    lhs_record: &[u8],
    rhs_record: &[u8],
    specs: &[IndexColumnSpec],
    prefix_only: bool,
    lhs_scratch: &mut RecordScratch,
    rhs_scratch: &mut RecordScratch,
) -> Result<Ordering, RecordError> {
    let mut col = 0_usize;
    let limit = if prefix_only { specs.len() } else { usize::MAX };
    lhs_scratch.parse(lhs_record, Some(0))?;
    rhs_scratch.parse(rhs_record, Some(0))?;

    while col < limit {
        let lhs_rec = lhs_scratch.extend_to(lhs_record, Some(col + 1))?;
        let rhs_rec = rhs_scratch.extend_to(rhs_record, Some(col + 1))?;
        let lhs_col = lhs_rec.get_column(col)?;
        let rhs_col = rhs_rec.get_column(col)?;
        match (lhs_col, rhs_col) {
            (Some(lv), Some(rv)) => {
                // Only leading key columns in 0..specs.len() honor DESC/collation;
                // trailing rowid tie-breakers use default (Binary, ascending).
                let spec = specs.get(col).copied().unwrap_or_default();
                let mut ord = lv.sqlite_cmp_collation(rv, spec.collation);
                if spec.descending {
                    ord = ord.reverse();
                }
                if ord != Ordering::Equal {
                    return Ok(ord);
                }
                col += 1;
            }
            (Some(_), None) => return Ok(Ordering::Greater),
            (None, Some(_)) => return Ok(Ordering::Less),
            (None, None) => return Ok(Ordering::Equal),
        }
    }

    Ok(Ordering::Equal)
}

/// Inclusive or exclusive bound on the range-constrained column of an index seek.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexRangeBound {
    /// Bound comparison value.
    pub value: Value,
    /// `true` for `>=` / `<=`, `false` for `>` / `<`.
    pub inclusive: bool,
}

/// Physical B-tree position of an index record relative to an equality prefix and range bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexSeekPos {
    /// Entry sorts strictly before the seek target range in physical B-tree order.
    Before,
    /// Entry matches the equality prefix and optional range bounds.
    InRange,
    /// Entry sorts strictly after the seek target range in physical B-tree order.
    After,
}

/// Single shared borrowed comparator for index range seeks, built directly on
/// [`compare_index_valuerefs_to_record_prefix`] and [`BorrowedRecord`].
#[derive(Debug)]
pub struct IndexSeekComparator<'a> {
    specs: &'a [IndexColumnSpec],
    eq_prefix: &'a [Value],
    range_low: Option<(ValueRef<'a>, bool)>,
    range_high: Option<(ValueRef<'a>, bool)>,
    resume_after: Option<(Vec<ValueRef<'a>>, bool)>,
}

impl<'a> IndexSeekComparator<'a> {
    /// Constructs a comparator for `eq_prefix` followed by optional `range_lower` / `range_upper`
    /// bounds on column `eq_prefix.len()`.
    #[must_use]
    pub fn new(
        specs: &'a [IndexColumnSpec],
        eq_prefix: &'a [Value],
        range_lower: Option<&'a IndexRangeBound>,
        range_upper: Option<&'a IndexRangeBound>,
    ) -> Self {
        Self {
            specs,
            eq_prefix,
            range_low: range_lower.map(|b| (b.value.as_ref(), b.inclusive)),
            range_high: range_upper.map(|b| (b.value.as_ref(), b.inclusive)),
            resume_after: None,
        }
    }

    /// Attaches a full composite key `(key_cols..., rowid)` so subsequent chunked seeks
    /// resume strictly after that entry in the active traversal direction (`reverse`).
    #[must_use]
    pub fn with_resume_after(mut self, resume_key: Option<&'a [Value]>, reverse: bool) -> Self {
        self.resume_after =
            resume_key.map(|key| (key.iter().map(Value::as_ref).collect(), reverse));
        self
    }

    /// Returns `true` when neither an equality prefix nor any range bound is present.
    #[must_use]
    pub const fn is_unbounded(&self) -> bool {
        self.eq_prefix.is_empty()
            && self.range_low.is_none()
            && self.range_high.is_none()
            && self.resume_after.is_none()
    }

    /// Classifies an encoded index `record_bytes` payload using `scratch` without allocating
    /// owned [`Value`]s.
    ///
    /// # Errors
    /// Returns [`RecordError`] if the record header, serial types, payload bounds, or inspected
    /// UTF-8 text slices are malformed.
    #[inline]
    pub fn classify_record(
        &self,
        record_bytes: &[u8],
        scratch: &mut RecordScratch,
    ) -> Result<IndexSeekPos, RecordError> {
        let pos = self.classify_base_range(record_bytes, scratch)?;
        if pos == IndexSeekPos::InRange
            && let Some((resume_refs, reverse)) = &self.resume_after
        {
            let ord =
                compare_index_valuerefs_to_record(resume_refs, record_bytes, self.specs, scratch)?;
            if !*reverse && ord != Ordering::Less {
                return Ok(IndexSeekPos::Before);
            }
            if *reverse && ord != Ordering::Greater {
                return Ok(IndexSeekPos::After);
            }
        }
        Ok(pos)
    }

    #[inline]
    fn classify_base_range(
        &self,
        record_bytes: &[u8],
        scratch: &mut RecordScratch,
    ) -> Result<IndexSeekPos, RecordError> {
        let eq_len = self.eq_prefix.len();
        if eq_len > 0 {
            // A following range column resumes the prefix decoder below.
            // Only pure equality seeks may omit initializing its scratch.
            let order = if self.range_low.is_none() && self.range_high.is_none() {
                compare_record_prefix(self.eq_prefix, record_bytes, self.specs, scratch)?
            } else {
                compare_borrowed_columns(
                    self.eq_prefix.iter().map(Value::as_ref),
                    record_bytes,
                    self.specs,
                    true,
                    scratch,
                )?
            };
            match order {
                Ordering::Greater => return Ok(IndexSeekPos::Before),
                Ordering::Less => return Ok(IndexSeekPos::After),
                Ordering::Equal => {}
            }
        }

        if self.range_low.is_none() && self.range_high.is_none() {
            return Ok(IndexSeekPos::InRange);
        }

        let Some(&range_spec) = self.specs.get(eq_len) else {
            return Err(RecordError::ColumnOutOfBounds {
                column: eq_len,
                column_count: self.specs.len(),
            });
        };

        // With no equality prefix the range is on the leading field.
        // Keep the normal SQLite comparisons for real bounds and DESC keys.
        let value = if eq_len == 0 {
            if let Some(n) = leading_integer(record_bytes) {
                Some(ValueRef::Integer(n))
            } else {
                scratch.parse(record_bytes, Some(1))?.get_column(0)?
            }
        } else {
            scratch
                .extend_to(record_bytes, Some(eq_len + 1))?
                .get_column(eq_len)?
        };
        let Some(col_val) = value else {
            return Ok(IndexSeekPos::Before);
        };

        if matches!(col_val, ValueRef::Null) {
            // SQL range comparisons (<, <=, >, >=) never match NULL.
            return Ok(if range_spec.descending {
                IndexSeekPos::After
            } else {
                IndexSeekPos::Before
            });
        }

        if let Some((low_val, inclusive)) = self.range_low {
            let cmp = col_val.sqlite_cmp_collation(low_val, range_spec.collation);
            let below = cmp == Ordering::Less || (!inclusive && cmp == Ordering::Equal);
            if below {
                return Ok(if range_spec.descending {
                    IndexSeekPos::After
                } else {
                    IndexSeekPos::Before
                });
            }
        }

        if let Some((high_val, inclusive)) = self.range_high {
            let cmp = col_val.sqlite_cmp_collation(high_val, range_spec.collation);
            let above = cmp == Ordering::Greater || (!inclusive && cmp == Ordering::Equal);
            if above {
                return Ok(if range_spec.descending {
                    IndexSeekPos::Before
                } else {
                    IndexSeekPos::After
                });
            }
        }

        Ok(IndexSeekPos::InRange)
    }
}

/// Checks via [`BorrowedRecord`] whether any of the leading `key_len` columns of
/// an encoded SQLite index record is `NULL`, without allocating owned [`Value`]s.
///
/// # Errors
/// Returns [`RecordError`] if the record header, serial types, or bounds are malformed.
pub fn record_has_null_prefix(
    record_bytes: &[u8],
    key_len: usize,
    scratch: &mut RecordScratch,
) -> Result<bool, RecordError> {
    let rec = scratch.parse(record_bytes, Some(key_len))?;
    for col in 0..key_len {
        match rec.get_column(col)? {
            Some(ValueRef::Null) => return Ok(true),
            Some(_) => {}
            None => return Ok(false),
        }
    }
    Ok(false)
}

// A single-byte header length >= 3 and a single-byte first serial type
// imply another header field. As in extend_to(Some(1)), the trailing
// fields are deliberately left uninspected. Short or unusual records
// always go through the checked decoder.
#[inline]
fn leading_integer(bytes: &[u8]) -> Option<i64> {
    let [header @ 3..=127, serial, ..] = bytes else {
        return None;
    };
    let data = bytes.get(usize::from(*header)..)?;
    Some(match serial {
        1 => i64::from(i8::from_be_bytes([*data.first()?])),
        2 => i64::from(i16::from_be_bytes(data.get(..2)?.try_into().ok()?)),
        8 => 0,
        9 => 1,
        _ => return None,
    })
}

#[inline]
fn compare_record_prefix(
    target: &[Value],
    bytes: &[u8],
    specs: &[IndexColumnSpec],
    scratch: &mut RecordScratch,
) -> Result<Ordering, RecordError> {
    if let ([Value::Integer(key)], Some(spec)) = (target, specs.first())
        && let Some(value) = leading_integer(bytes)
    {
        return Ok(if spec.descending {
            value.cmp(key)
        } else {
            key.cmp(&value)
        });
    }
    compare_borrowed_columns(
        target.iter().map(Value::as_ref),
        bytes,
        specs,
        true,
        scratch,
    )
}

fn compare_valuerefs_with_borrowed_record(
    target: &[ValueRef<'_>],
    record_bytes: &[u8],
    specs: &[IndexColumnSpec],
    prefix_only: bool,
    scratch: &mut RecordScratch,
) -> Result<Ordering, RecordError> {
    compare_borrowed_columns(
        target.iter().copied(),
        record_bytes,
        specs,
        prefix_only,
        scratch,
    )
}

fn compare_borrowed_columns<'a>(
    target: impl ExactSizeIterator<Item = ValueRef<'a>>,
    record_bytes: &[u8],
    specs: &[IndexColumnSpec],
    prefix_only: bool,
    scratch: &mut RecordScratch,
) -> Result<Ordering, RecordError> {
    scratch.parse(record_bytes, Some(0))?;
    let cmp_len = if prefix_only {
        target.len().min(specs.len())
    } else {
        target.len()
    };

    for (col, target_val) in target.take(cmp_len).enumerate() {
        let rec = scratch.extend_to(record_bytes, Some(col + 1))?;
        let Some(cell_val) = rec.get_column(col)? else {
            return Ok(Ordering::Greater);
        };
        let spec = specs.get(col).copied().unwrap_or_default();
        let mut ord = target_val.sqlite_cmp_collation(cell_val, spec.collation);
        if spec.descending {
            ord = ord.reverse();
        }
        if ord != Ordering::Equal {
            return Ok(ord);
        }
    }

    if prefix_only {
        return Ok(Ordering::Equal);
    }

    let rec = scratch.extend_to(record_bytes, Some(cmp_len + 1))?;
    if rec.get_column(cmp_len)?.is_some() {
        Ok(Ordering::Less)
    } else {
        Ok(Ordering::Equal)
    }
}

fn compare_record_columns(
    target: &[Value],
    record_bytes: &[u8],
    specs: &[IndexColumnSpec],
    prefix_only: bool,
) -> Result<Ordering, RecordError> {
    if let (Some(Value::Integer(key)), Some(spec)) = (target.first(), specs.first())
        && let Some(value) = leading_integer(record_bytes)
        && *key != value
    {
        return Ok(if spec.descending {
            value.cmp(key)
        } else {
            key.cmp(&value)
        });
    }
    let (header_size, header_varint_size) = decode_varint(record_bytes)?;
    let header_size = usize::try_from(header_size).map_err(|_| RecordError::LengthOverflow)?;
    if header_size < header_varint_size || header_size > record_bytes.len() {
        return Err(RecordError::InvalidHeaderSize);
    }

    let mut header_cursor = header_varint_size;
    let mut payload_cursor = header_size;
    let mut col = 0_usize;
    let cmp_len = if prefix_only {
        target.len().min(specs.len())
    } else {
        target.len()
    };

    while header_cursor < header_size && col < cmp_len {
        let (serial, consumed) = decode_varint(&record_bytes[header_cursor..header_size])?;
        header_cursor += consumed;

        let cell_val = decode_value_ref(serial, record_bytes, &mut payload_cursor)?;
        let spec = specs.get(col).copied().unwrap_or_default();
        let mut ord = target[col]
            .as_ref()
            .sqlite_cmp_collation(cell_val, spec.collation);
        if spec.descending {
            ord = ord.reverse();
        }
        if ord != Ordering::Equal {
            return Ok(ord);
        }
        col += 1;
    }

    if col < cmp_len {
        if payload_cursor != record_bytes.len() {
            return Err(RecordError::TrailingBytes);
        }
        return Ok(Ordering::Greater);
    }

    if header_cursor == header_size {
        if payload_cursor != record_bytes.len() {
            return Err(RecordError::TrailingBytes);
        }
        return Ok(Ordering::Equal);
    }

    Ok(if prefix_only {
        Ordering::Equal
    } else {
        Ordering::Less
    })
}

/// Reusable scratch buffer for [`BorrowedRecord`] header column descriptors.
///
/// Scanning loops can reuse a single [`RecordScratch`] across every visited row
/// so lazy column access performs zero per-row header allocations.
#[derive(Debug, Default, Clone)]
pub struct RecordScratch {
    columns: Vec<(u64, usize)>,
    header_cursor: usize,
    header_size: usize,
    payload_cursor: usize,
    complete: bool,
}

impl RecordScratch {
    /// Creates an empty [`RecordScratch`].
    #[must_use]
    pub const fn new() -> Self {
        Self {
            columns: Vec::new(),
            header_cursor: 0,
            header_size: 0,
            payload_cursor: 0,
            complete: false,
        }
    }

    /// Initializes this scratch buffer from `input` and parses up to `max_cols` header columns
    /// (`None` parses the entire header and verifies trailing payload bounds).
    ///
    /// # Errors
    /// Returns [`RecordError`] if the header varints, serial types, or inspected payload bounds
    /// are malformed.
    pub fn parse<'buf>(
        &mut self,
        input: &'buf [u8],
        max_cols: Option<usize>,
    ) -> Result<BorrowedRecord<'buf, '_>, RecordError> {
        self.columns.clear();
        let (header_size, header_varint_size) = decode_varint(input)?;
        let header_size = usize::try_from(header_size).map_err(|_| RecordError::LengthOverflow)?;
        if header_size < header_varint_size || header_size > input.len() {
            return Err(RecordError::InvalidHeaderSize);
        }
        self.header_cursor = header_varint_size;
        self.header_size = header_size;
        self.payload_cursor = header_size;
        self.complete = false;
        self.extend_to(input, max_cols)?;
        Ok(BorrowedRecord {
            input,
            columns: &self.columns,
            complete: self.complete,
        })
    }

    /// Resumes parsing header descriptors up to `max_cols` (`None` parses to the end of header)
    /// without re-parsing previously parsed columns.
    ///
    /// # Errors
    /// Returns [`RecordError`] if newly parsed header varints or payload bounds are malformed.
    pub fn extend_to<'buf>(
        &mut self,
        input: &'buf [u8],
        max_cols: Option<usize>,
    ) -> Result<BorrowedRecord<'buf, '_>, RecordError> {
        while !self.complete
            && self.header_cursor < self.header_size
            && max_cols.is_none_or(|limit| self.columns.len() < limit)
        {
            let (serial, consumed) = decode_varint(&input[self.header_cursor..self.header_size])?;
            self.header_cursor += consumed;
            let val_len = serial_value_len(serial)?;
            let end = self
                .payload_cursor
                .checked_add(val_len)
                .ok_or(RecordError::LengthOverflow)?;
            if end > input.len() {
                return Err(RecordError::UnexpectedEof);
            }
            self.columns.push((serial, self.payload_cursor));
            self.payload_cursor = end;
        }
        if !self.complete && self.header_cursor == self.header_size {
            if self.payload_cursor != input.len() {
                return Err(RecordError::TrailingBytes);
            }
            self.complete = true;
        }
        Ok(BorrowedRecord {
            input,
            columns: &self.columns,
            complete: self.complete,
        })
    }
}

/// Decodes a single column `col_idx` directly from a SQLite record buffer without allocating
/// header descriptor storage. Returns `Ok(None)` when the record has fewer than `col_idx + 1`
/// columns (truncated tail for `ALTER TABLE ADD COLUMN` defaults).
///
/// # Errors
/// Returns [`RecordError`] if header varints, serial types, payload bounds, or UTF-8 text are malformed.
#[inline]
pub fn read_single_column_ref(
    input: &[u8],
    col_idx: usize,
) -> Result<Option<ValueRef<'_>>, RecordError> {
    // Most numeric scans have a short header of single-byte serial types.
    // Validate the data prefix and fall through for any other representation.
    if let Some(&size @ 1..=127) = input.first()
        && let Some(header) = input.get(1..usize::from(size))
        && let Some(&serial @ 0..=9) = header.get(col_idx)
    {
        const WIDTH: [usize; 10] = [0, 1, 2, 3, 4, 6, 8, 8, 0, 0];
        let mut cursor = usize::from(size);
        for &ty in &header[..col_idx] {
            let Some(width) = WIDTH.get(usize::from(ty)) else {
                return read_general_column(input, col_idx);
            };
            cursor += width;
        }
        if cursor + WIDTH[usize::from(serial)] > input.len() {
            return Err(RecordError::UnexpectedEof);
        }
        return decode_value_ref(u64::from(serial), input, &mut cursor).map(Some);
    }
    read_general_column(input, col_idx)
}
fn read_general_column(input: &[u8], col_idx: usize) -> Result<Option<ValueRef<'_>>, RecordError> {
    let (header_size, header_varint_size) = decode_varint(input)?;
    let header_size = usize::try_from(header_size).map_err(|_| RecordError::LengthOverflow)?;
    if header_size < header_varint_size || header_size > input.len() {
        return Err(RecordError::InvalidHeaderSize);
    }
    let mut header_cursor = header_varint_size;
    let mut payload_cursor = header_size;

    for idx in 0..=col_idx {
        if header_cursor >= header_size {
            if payload_cursor != input.len() {
                return Err(RecordError::TrailingBytes);
            }
            return Ok(None);
        }
        let (serial, consumed) = decode_varint(&input[header_cursor..header_size])?;
        header_cursor += consumed;
        let val_len = serial_value_len(serial)?;
        let end = payload_cursor
            .checked_add(val_len)
            .ok_or(RecordError::LengthOverflow)?;
        if end > input.len() {
            return Err(RecordError::UnexpectedEof);
        }
        if idx == col_idx {
            let mut cursor = payload_cursor;
            return decode_value_ref(serial, input, &mut cursor).map(Some);
        }
        payload_cursor = end;
    }
    Ok(None)
}

/// Borrowed view over a SQLite record buffer with lazy per-column [`ValueRef`] decoding.
#[derive(Debug, Clone, Copy)]
pub struct BorrowedRecord<'buf, 'scratch> {
    input: &'buf [u8],
    columns: &'scratch [(u64, usize)],
    complete: bool,
}

impl<'buf> BorrowedRecord<'buf, '_> {
    /// Returns the number of columns parsed into the header descriptor slice.
    #[must_use]
    pub const fn parsed_column_count(&self) -> usize {
        self.columns.len()
    }

    /// Returns `true` when the entire record header has been parsed.
    #[must_use]
    pub const fn is_complete(&self) -> bool {
        self.complete
    }

    /// Lazily decodes column `col_idx` directly into a borrowed [`ValueRef`].
    ///
    /// Returns `Ok(None)` when the full header was parsed and `col_idx >= parsed_column_count()`
    /// (allowing table readers to distinguish a truncated short-record tail from an explicit
    /// stored `NULL`).
    ///
    /// # Errors
    /// Returns [`RecordError`] if the payload bytes or UTF-8 text are malformed, or if `col_idx`
    /// lies beyond a partially parsed header prefix.
    pub fn get_column(&self, col_idx: usize) -> Result<Option<ValueRef<'buf>>, RecordError> {
        if let Some(&(serial, offset)) = self.columns.get(col_idx) {
            let mut cursor = offset;
            return decode_value_ref(serial, self.input, &mut cursor).map(Some);
        }
        if self.complete {
            Ok(None)
        } else {
            Err(RecordError::InvalidHeaderSize)
        }
    }

    /// Lazily decodes column `col_idx` directly into a borrowed [`ValueRef`].
    ///
    /// If the full header was parsed and `col_idx >= parsed_column_count()`, returns
    /// [`ValueRef::Null`] (matching SQLite's short-record `NULL` / schema-tail semantics).
    ///
    /// # Errors
    /// Returns [`RecordError`] if the payload bytes or UTF-8 text are malformed, or if `col_idx`
    /// lies beyond a partially parsed header prefix.
    pub fn column(&self, col_idx: usize) -> Result<ValueRef<'buf>, RecordError> {
        self.get_column(col_idx)
            .map(|maybe| maybe.unwrap_or(ValueRef::Null))
    }
}

/// Byte length of a record field, excluding its serial type.
/// # Errors
/// Returns an error for reserved types or lengths that cannot fit in memory.
pub fn serial_value_len(serial: u64) -> Result<usize, RecordError> {
    match serial {
        0 | 8 | 9 => Ok(0),
        1 => Ok(1),
        2 => Ok(2),
        3 => Ok(3),
        4 => Ok(4),
        5 => Ok(6),
        6 | 7 => Ok(8),
        10 | 11 => Err(RecordError::ReservedSerialType(serial)),
        value => {
            let len = (value - 12 - (value & 1)) / 2;
            match usize::try_from(len) {
                Ok(n) => Ok(n),
                Err(_) => Err(RecordError::LengthOverflow),
            }
        }
    }
}

fn decode_value(serial: u64, input: &[u8], cursor: &mut usize) -> Result<Value, RecordError> {
    decode_value_ref(serial, input, cursor).map(ValueRef::to_owned)
}

/// Decodes a single SQLite record value at `cursor` into a borrowed [`ValueRef`].
///
/// # Errors
/// Returns [`RecordError`] if `serial` is reserved, `input` ends early, or `TEXT` is not valid UTF-8.
pub fn decode_value_ref<'a>(
    serial: u64,
    input: &'a [u8],
    cursor: &mut usize,
) -> Result<ValueRef<'a>, RecordError> {
    match serial {
        0 => Ok(ValueRef::Null),

        1 => Ok(ValueRef::Integer(read_signed(input, cursor, 1)?)),
        2 => Ok(ValueRef::Integer(read_signed(input, cursor, 2)?)),
        3 => Ok(ValueRef::Integer(read_signed(input, cursor, 3)?)),
        4 => Ok(ValueRef::Integer(read_signed(input, cursor, 4)?)),
        5 => Ok(ValueRef::Integer(read_signed(input, cursor, 6)?)),
        6 => Ok(ValueRef::Integer(read_signed(input, cursor, 8)?)),

        7 => {
            let bytes = take(input, cursor, 8)?;
            let array: [u8; 8] = bytes.try_into().map_err(|_| RecordError::UnexpectedEof)?;
            let val = f64::from_be_bytes(array);
            if val.is_nan() {
                Ok(ValueRef::Null)
            } else {
                Ok(ValueRef::Real(val))
            }
        }

        8 => Ok(ValueRef::Integer(0)),
        9 => Ok(ValueRef::Integer(1)),

        10 | 11 => Err(RecordError::ReservedSerialType(serial)),

        value if value >= 12 => {
            let is_text = value % 2 == 1;

            let length = if is_text {
                (value - 13) / 2
            } else {
                (value - 12) / 2
            };

            let length = usize::try_from(length).map_err(|_| RecordError::LengthOverflow)?;

            let bytes = take(input, cursor, length)?;

            if is_text {
                let text = std::str::from_utf8(bytes).map_err(|_| RecordError::InvalidUtf8)?;

                Ok(ValueRef::Text(text))
            } else {
                Ok(ValueRef::Blob(bytes))
            }
        }

        _ => Err(RecordError::ReservedSerialType(serial)),
    }
}

fn take<'a>(input: &'a [u8], cursor: &mut usize, length: usize) -> Result<&'a [u8], RecordError> {
    let end = cursor
        .checked_add(length)
        .ok_or(RecordError::LengthOverflow)?;

    let bytes = input.get(*cursor..end).ok_or(RecordError::UnexpectedEof)?;

    *cursor = end;

    Ok(bytes)
}

fn read_signed(input: &[u8], cursor: &mut usize, width: usize) -> Result<i64, RecordError> {
    let bytes = take(input, cursor, width)?;

    let mut value = 0_u64;

    for byte in bytes {
        value = (value << 8) | u64::from(*byte);
    }

    let bits = width * 8;

    if bits < 64 && value & (1_u64 << (bits - 1)) != 0 {
        value |= u64::MAX << bits;
    }

    Ok(value.cast_signed())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn small_integer_prefix_matches_general_decoder() {
        let mut scratch = RecordScratch::new();
        for descending in [false, true] {
            let specs = [IndexColumnSpec {
                descending,
                ..Default::default()
            }];
            for n in [
                -32769, -32768, -129, -128, -1, 0, 1, 2, 127, 128, 32767, 32768,
            ] {
                let record = encode_record(&[Value::Integer(n), Value::Integer(99)]).unwrap();
                for key in [n - 1, n, n + 1] {
                    let expected = compare_index_valuerefs_to_record_prefix(
                        &[ValueRef::Integer(key)],
                        &record,
                        &specs,
                        &mut scratch,
                    );
                    assert_eq!(
                        compare_record_prefix(
                            &[Value::Integer(key)],
                            &record,
                            &specs,
                            &mut scratch
                        ),
                        expected
                    );
                }
            }
        }
        let specs = [IndexColumnSpec::default()];
        for bad in [
            &[3, 2, 1, 0][..],
            &[3, 1, 1],
            &[4, 8, 9],
            &[2, 8, 0],
            &[3, 10, 8],
        ] {
            assert!(
                compare_record_prefix(&[Value::Integer(1)], bad, &specs, &mut scratch).is_err()
            );
        }
    }

    #[test]
    fn leading_integer_range_preserves_direction_and_mixed_bounds() {
        let lower = IndexRangeBound {
            value: Value::Real(-129.0),
            inclusive: false,
        };
        let upper = IndexRangeBound {
            value: Value::Integer(128),
            inclusive: true,
        };
        let mut scratch = RecordScratch::new();
        for descending in [false, true] {
            let specs = [IndexColumnSpec {
                descending,
                ..Default::default()
            }];
            let cmp = IndexSeekComparator::new(&specs, &[], Some(&lower), Some(&upper));
            for n in [-129, -128, 0, 1, 127, 128, 129] {
                let bytes = encode_record(&[Value::Integer(n), Value::Integer(42)]).unwrap();
                let expected = if (-128..=128).contains(&n) {
                    IndexSeekPos::InRange
                } else if (n <= -129) != descending {
                    IndexSeekPos::Before
                } else {
                    IndexSeekPos::After
                };
                assert_eq!(cmp.classify_record(&bytes, &mut scratch), Ok(expected));
            }
            assert!(cmp.classify_record(&[3, 2, 1, 0], &mut scratch).is_err());
        }
    }

    #[test]
    fn integer_equality_then_range_resumes_current_record() {
        let specs = [IndexColumnSpec::default(); 2];
        let prefix = [Value::Integer(5)];
        let lower = IndexRangeBound {
            value: Value::Integer(500),
            inclusive: true,
        };
        let cmp = IndexSeekComparator::new(&specs, &prefix, Some(&lower), None);
        let mut scratch = RecordScratch::new();
        for (n, expected) in [
            (499, IndexSeekPos::Before),
            (500, IndexSeekPos::InRange),
            (0, IndexSeekPos::Before),
            (99999, IndexSeekPos::InRange),
        ] {
            let bytes =
                encode_record(&[Value::Integer(5), Value::Integer(n), Value::Integer(42)]).unwrap();
            assert_eq!(cmp.classify_record(&bytes, &mut scratch), Ok(expected));
        }
    }

    #[test]
    fn varint_round_trips() {
        let values = [
            0,
            1,
            127,
            128,
            16_383,
            16_384,
            1_000_000,
            0x00FF_FFFF_FFFF_FFFF,
            0x0100_0000_0000_0000,
            i64::MAX.cast_unsigned(),
            (-20_i64).cast_unsigned(),
            u64::MAX,
        ];

        for value in values {
            let encoded = encode_varint(value);
            let (decoded, consumed) = decode_varint(&encoded).unwrap();

            assert_eq!(decoded, value);
            assert_eq!(consumed, encoded.len());
        }
    }

    #[test]
    fn integer_serial_types_are_correct() {
        assert_eq!(serial_type(&Value::Null).unwrap(), 0);
        assert_eq!(serial_type(&Value::Integer(0)).unwrap(), 8);
        assert_eq!(serial_type(&Value::Integer(1)).unwrap(), 9);
        assert_eq!(serial_type(&Value::Integer(100)).unwrap(), 1);
        assert_eq!(serial_type(&Value::Integer(30_000)).unwrap(), 2);
        assert_eq!(serial_type(&Value::Integer(2_000_000)).unwrap(), 3);
        assert_eq!(serial_type(&Value::Integer(1_i64 << 40)).unwrap(), 5);
    }

    #[test]
    fn record_round_trip_all_storage_classes() {
        let values = vec![
            Value::Null,
            Value::Integer(0),
            Value::Integer(1),
            Value::Integer(-100),
            Value::Integer(30_000),
            Value::Integer(2_000_000),
            Value::Integer(1_i64 << 40),
            Value::Real(std::f64::consts::PI),
            Value::Text("SQLite Rust".into()),
            Value::Blob(vec![0, 1, 2, 255]),
        ];

        let encoded = encode_record(&values).unwrap();
        let decoded = decode_record(&encoded).unwrap();

        assert_eq!(decoded, values);
    }

    #[test]
    fn empty_record_round_trips() {
        let encoded = encode_record(&[]).unwrap();
        assert_eq!(decode_record(&encoded).unwrap(), Vec::<Value>::new());
    }

    #[test]
    fn malformed_record_is_rejected() {
        assert_eq!(decode_record(&[]), Err(RecordError::UnexpectedEof));
    }

    #[test]
    fn text_and_blob_serial_types_are_correct() {
        assert_eq!(serial_type(&Value::Blob(vec![1, 2])).unwrap(), 16);
        assert_eq!(serial_type(&Value::Text("ab".into())).unwrap(), 17);
    }

    #[test]
    fn matches_sqlite_reference_record_bytes() {
        use crate::Value;

        let values = [
            Value::Null,
            Value::Integer(0),
            Value::Integer(1),
            Value::Real(1.5),
            Value::Text("SQLite".to_owned()),
        ];

        let actual = encode_record(&values).expect("record encoding should succeed");

        let expected = [
            0x06, 0x00, 0x08, 0x09, 0x07, 0x19, 0x3F, 0xF8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x53, 0x51, 0x4C, 0x69, 0x74, 0x65,
        ];

        assert_eq!(actual, expected);
    }

    #[test]
    fn record_comparator_matches_decoded_index_key_semantics() {
        use crate::{Collation, compare_index_keys};

        let specs = [
            IndexColumnSpec {
                collation: Collation::NoCase,
                descending: true,
            },
            IndexColumnSpec {
                collation: Collation::Rtrim,
                descending: false,
            },
            IndexColumnSpec {
                collation: Collation::Binary,
                descending: false,
            },
        ];

        let samples = vec![
            vec![
                Value::Null,
                Value::Text("abc".into()),
                Value::Integer(1),
                Value::Integer(10),
            ],
            vec![
                Value::Null,
                Value::Text("abc   ".into()),
                Value::Integer(1),
                Value::Integer(20),
            ],
            vec![
                Value::Integer(9_007_199_254_740_993),
                Value::Text("x".into()),
                Value::Blob(vec![1, 2]),
                Value::Integer(1),
            ],
            vec![
                Value::Real(9_007_199_254_740_992.0),
                Value::Text("x".into()),
                Value::Blob(vec![1, 2]),
                Value::Integer(2),
            ],
            vec![
                Value::Text("alpha ".into()),
                Value::Text("Beta  ".into()),
                Value::Integer(5),
                Value::Integer(3),
            ],
            vec![
                Value::Text("ALPHA ".into()),
                Value::Text("Beta".into()),
                Value::Integer(5),
                Value::Integer(4),
            ],
        ];

        for left in &samples {
            for right in &samples {
                let encoded_right = encode_record(right).expect("encode record");
                let expected = compare_index_keys(left, right, &specs);
                let actual =
                    compare_index_values_to_record(left, &encoded_right, &specs).expect("compare");
                assert_eq!(actual, expected, "mismatch for {left:?} vs {right:?}");

                let expected_prefix =
                    compare_index_keys(&left[..specs.len()], &right[..specs.len()], &specs);
                let actual_prefix = compare_index_values_to_record_prefix(
                    &left[..specs.len()],
                    &encoded_right,
                    &specs,
                )
                .expect("prefix compare");
                assert_eq!(
                    actual_prefix, expected_prefix,
                    "prefix mismatch for {left:?} vs {right:?}"
                );
            }
        }
    }

    #[test]
    fn encode_record_into_handles_varint_header_rollover_and_buffer_reuse() {
        // 126 columns of NULL (serial type 0 = 1 byte each):
        // header_body_len = 126 => header_size = 126 + 1 = 127 (1-byte varint 0x7F).
        let cols_126 = vec![Value::Null; 126];
        let mut buf = vec![0xFF; 32];
        encode_record_into(&cols_126, &mut buf).expect("encode 126 cols");
        assert_eq!(buf.len(), 127);
        assert_eq!(buf[0], 0x7F);
        assert_eq!(decode_record(&buf).expect("decode 126"), cols_126);

        // 127 columns of NULL (header_body_len = 127):
        // 127 + 1 = 128 forces a 2-byte header-size varint, so header_size becomes 127 + 2 = 129 (0x81 0x01).
        let cols_127 = vec![Value::Null; 127];
        encode_record_into(&cols_127, &mut buf).expect("encode 127 cols");
        assert_eq!(buf.len(), 129);
        assert_eq!(&buf[0..2], &[0x81, 0x01]);
        assert_eq!(decode_record(&buf).expect("decode 127"), cols_127);

        // Reuse the same buffer with mixed payload types and verify round-trip + equality with encode_record.
        let mixed = vec![
            Value::Null,
            Value::Integer(0),
            Value::Integer(1),
            Value::Integer(-42),
            Value::Integer(i64::MAX),
            Value::Real(3.25),
            Value::Text("hello".to_owned()),
            Value::Blob(vec![1, 2, 3, 4]),
        ];
        encode_record_into(&mixed, &mut buf).expect("encode mixed");
        assert_eq!(buf, encode_record(&mixed).expect("wrapper"));
        assert_eq!(decode_record(&buf).expect("decode mixed"), mixed);
    }

    #[test]
    fn borrowed_record_scratch_supports_prefix_short_records_and_malformed_bounds() {
        let mut scratch = RecordScratch::new();
        let row = vec![
            Value::Null,
            Value::Integer(42),
            Value::Text("wide_col".to_owned()),
            Value::Blob(vec![1, 2, 3, 4]),
        ];
        let encoded = encode_record(&row).expect("encode");

        // Partial prefix stops at column 2 without parsing trailing columns.
        {
            let partial = scratch.parse(&encoded, Some(2)).expect("partial parse");
            assert_eq!(partial.parsed_column_count(), 2);
            assert!(!partial.is_complete());
            assert_eq!(partial.column(0).unwrap(), ValueRef::Null);
            assert_eq!(partial.column(1).unwrap(), ValueRef::Integer(42));
            assert_eq!(partial.column(2), Err(RecordError::InvalidHeaderSize));
        }

        // Extend parses remaining columns cleanly using the same scratch buffer.
        let extended = scratch.extend_to(&encoded, Some(4)).expect("extend parse");
        assert!(extended.is_complete());
        assert_eq!(extended.column(2).unwrap(), ValueRef::Text("wide_col"));
        assert_eq!(extended.column(3).unwrap(), ValueRef::Blob(&[1, 2, 3, 4]));
        // Short-record tail beyond schema-stored columns returns Null when header is complete.
        assert_eq!(extended.column(4).unwrap(), ValueRef::Null);

        // Malformed cases: bad header size, reserved serial types 10/11, truncated payload,
        // invalid UTF-8, trailing bytes.
        assert_eq!(
            scratch.parse(&[0x00], None).unwrap_err(),
            RecordError::InvalidHeaderSize
        );
        assert_eq!(
            scratch.parse(&[0x02, 10], None).unwrap_err(),
            RecordError::ReservedSerialType(10)
        );
        assert_eq!(
            scratch.parse(&[0x02, 11], None).unwrap_err(),
            RecordError::ReservedSerialType(11)
        );
        assert_eq!(
            scratch.parse(&[0x02, 4, 0x00], None).unwrap_err(),
            RecordError::UnexpectedEof
        );
        let bad_utf8 = [0x02, 17, 0xFF, 0xFE];
        let parsed_bad = scratch.parse(&bad_utf8, None).expect("header valid");
        assert_eq!(parsed_bad.column(0), Err(RecordError::InvalidUtf8));

        let mut trailing = encoded.clone();
        trailing.push(0x99);
        assert_eq!(
            scratch.parse(&trailing, None).unwrap_err(),
            RecordError::TrailingBytes
        );
    }

    #[test]
    fn borrowed_record_index_comparators_match_sqlite_semantics() {
        use crate::Collation;

        let specs = [
            IndexColumnSpec {
                collation: Collation::NoCase,
                descending: true,
            },
            IndexColumnSpec {
                collation: Collation::Rtrim,
                descending: false,
            },
        ];
        let mut lhs_scratch = RecordScratch::new();
        let mut rhs_scratch = RecordScratch::new();

        // Key cols equal under NoCase/Rtrim, trailing rowid at col 2 MUST compare ASC.
        let r_a = encode_record(&[
            Value::Text("alpha".into()),
            Value::Text("tag  ".into()),
            Value::Integer(10),
        ])
        .unwrap();
        let r_b = encode_record(&[
            Value::Text("ALPHA".into()),
            Value::Text("tag".into()),
            Value::Integer(25),
        ])
        .unwrap();

        assert_eq!(
            compare_index_records(
                &r_a,
                &r_b,
                &specs,
                false,
                &mut lhs_scratch,
                &mut rhs_scratch
            )
            .unwrap(),
            Ordering::Less
        );
        assert_eq!(
            compare_index_records(&r_a, &r_b, &specs, true, &mut lhs_scratch, &mut rhs_scratch)
                .unwrap(),
            Ordering::Equal
        );

        let refs = [
            ValueRef::Text("ALPHA"),
            ValueRef::Text("tag "),
            ValueRef::Integer(10),
        ];
        assert_eq!(
            compare_index_valuerefs_to_record(&refs, &r_b, &specs, &mut rhs_scratch).unwrap(),
            Ordering::Less
        );
        assert_eq!(
            compare_index_valuerefs_to_record_prefix(&refs[..2], &r_b, &specs, &mut rhs_scratch,)
                .unwrap(),
            Ordering::Equal
        );

        // INTEGER vs REAL precision boundary (2^53 vs 2^53 + 1) and NULL prefix check.
        let p53 = 9_007_199_254_740_992_i64;
        let rec_p53_int = encode_record(&[Value::Integer(p53), Value::Integer(1)]).unwrap();
        let rec_p53_plus1 = encode_record(&[Value::Integer(p53 + 1), Value::Integer(2)]).unwrap();
        let ref_p53_real = [
            ValueRef::Real(9_007_199_254_740_992.0_f64),
            ValueRef::Integer(1),
        ];
        let one_col = [IndexColumnSpec::default()];
        assert_eq!(
            compare_index_valuerefs_to_record(
                &ref_p53_real,
                &rec_p53_int,
                &one_col,
                &mut rhs_scratch
            )
            .unwrap(),
            Ordering::Equal
        );
        assert_eq!(
            compare_index_valuerefs_to_record(
                &ref_p53_real,
                &rec_p53_plus1,
                &one_col,
                &mut rhs_scratch,
            )
            .unwrap(),
            Ordering::Less
        );

        let with_null =
            encode_record(&[Value::Text("k".into()), Value::Null, Value::Integer(1)]).unwrap();
        assert!(record_has_null_prefix(&with_null, 2, &mut lhs_scratch).unwrap());
        assert!(!record_has_null_prefix(&r_a, 2, &mut lhs_scratch).unwrap());
    }

    #[test]
    fn nan_serial_type_7_decodes_to_null_and_seek_comparator_bounds_are_checked() {
        // Serial type 7 with IEEE-754 quiet NaN must decode as NULL.
        let mut nan_record = vec![2_u8, 7_u8];
        nan_record.extend_from_slice(&f64::NAN.to_be_bytes());
        assert_eq!(decode_record(&nan_record).unwrap(), vec![Value::Null]);

        let mut scratch = RecordScratch::new();
        let borrowed = scratch.parse(&nan_record, Some(1)).unwrap();
        assert_eq!(borrowed.get_column(0).unwrap(), Some(ValueRef::Null));

        // IndexSeekComparator::classify_base_range must return ColumnOutOfBounds when eq_prefix >= specs.len().
        let specs = [IndexColumnSpec::default()];
        let eq_refs = [Value::Integer(1)];
        let low = ValueRef::Integer(0);
        let cmp = IndexSeekComparator {
            specs: &specs,
            eq_prefix: &eq_refs,
            range_low: Some((low, true)),
            range_high: None,
            resume_after: None,
        };
        let rec = encode_record(&[Value::Integer(1), Value::Integer(2)]).unwrap();
        assert_eq!(
            cmp.classify_record(&rec, &mut scratch),
            Err(RecordError::ColumnOutOfBounds {
                column: 1,
                column_count: 1,
            })
        );

        // compare_index_values_to_record_prefix and compare_index_valuerefs_to_record_prefix
        // must both stop at specs.len() when target.len() > specs.len().
        let target_vals = [Value::Integer(1), Value::Integer(999)];
        let target_refs = [ValueRef::Integer(1), ValueRef::Integer(999)];
        assert_eq!(
            compare_index_values_to_record_prefix(&target_vals, &rec, &specs).unwrap(),
            Ordering::Equal
        );
        assert_eq!(
            compare_index_valuerefs_to_record_prefix(&target_refs, &rec, &specs, &mut scratch)
                .unwrap(),
            Ordering::Equal
        );
    }
}

#[test]
fn signed_64_bit_integer_round_trips() {
    let values = vec![
        Value::Integer(i64::MIN),
        Value::Integer(i64::MAX),
        Value::Integer(-1),
        Value::Integer(0),
        Value::Integer(1),
    ];

    let encoded = encode_record(&values).unwrap();
    let decoded = decode_record(&encoded).unwrap();

    assert_eq!(decoded, values);
}
