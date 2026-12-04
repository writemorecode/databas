use std::ops::Range;

use crate::{PAGE_SIZE, PageId, SlotId};

use super::{
    CellCorruption, PageError, PageResult,
    format::{self, CELL_LENGTH_SIZE, MIN_INLINE_OVERFLOW_PAYLOAD_BYTES, USABLE_SPACE_END},
};

pub(super) struct CellHeader {
    pub payload_len: usize,
    pub first_overflow_page_id: Option<PageId>,
    pub inline_range: Range<usize>,
}

impl CellHeader {
    pub fn decode(
        bytes: &[u8; PAGE_SIZE],
        slot_index: SlotId,
        offset: usize,
        prefix_len: usize,
    ) -> PageResult<Self> {
        let start = offset + prefix_len;
        if start > USABLE_SPACE_END {
            return Err(PageError::CorruptCell {
                slot_index,
                kind: CellCorruption::LengthTooSmall,
            });
        }

        let payload_len = usize::from(format::read_u16(bytes, offset));
        let first_overflow_page_id = format::read_optional_u64(bytes, offset + CELL_LENGTH_SIZE);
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
