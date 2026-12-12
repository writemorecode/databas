use std::ops::Range;

use zerocopy::{FromBytes, Immutable, KnownLayout, Unaligned};

use crate::{PAGE_SIZE, PageId, SlotId};

use super::{
    CellCorruption, PageError, PageResult,
    format::{self, CellPrefix, MIN_INLINE_OVERFLOW_PAYLOAD_BYTES, USABLE_SPACE_END},
};

pub(super) struct CellHeader {
    pub payload_len: usize,
    pub first_overflow_page_id: Option<PageId>,
    pub inline_range: Range<usize>,
}

pub(super) fn read_prefix<T: FromBytes + KnownLayout + Immutable + Unaligned>(
    bytes: &[u8; PAGE_SIZE],
    slot_index: SlotId,
    offset: usize,
) -> PageResult<&T> {
    bytes
        .get(offset..USABLE_SPACE_END)
        .and_then(|region| T::ref_from_prefix(region).ok())
        .map(|(header, _)| header)
        .ok_or(PageError::CorruptCell { slot_index, kind: CellCorruption::LengthTooSmall })
}

impl CellHeader {
    pub fn decode(prefix: &CellPrefix, slot_index: SlotId, start: usize) -> PageResult<Self> {
        let payload_len = usize::from(prefix.payload_len.get());
        let first_overflow_page_id = prefix.first_overflow_page_id();
        let invalid_length =
            || PageError::CorruptCell { slot_index, kind: CellCorruption::LengthOutOfBounds };
        let inline_len = format::inline_payload_len(payload_len, first_overflow_page_id)
            .ok_or_else(invalid_length)?;
        if start + inline_len > USABLE_SPACE_END
            || (first_overflow_page_id.is_some() && inline_len < MIN_INLINE_OVERFLOW_PAYLOAD_BYTES)
        {
            return Err(invalid_length());
        }
        Ok(Self { payload_len, first_overflow_page_id, inline_range: start..start + inline_len })
    }
}
