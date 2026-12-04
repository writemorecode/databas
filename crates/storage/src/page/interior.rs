use std::ops::Range;

use crate::{PAGE_SIZE, PageId, SlotId};

use super::{
    CellCorruption, PageError, PageResult,
    cell::CellHeader,
    core::{Interior, Page, PageAccess, PageAccessMut},
    format::{
        self, CELL_LENGTH_SIZE, CELL_OVERFLOW_PAGE_ID_SIZE, INTERIOR_CELL_PREFIX_SIZE,
        RIGHTMOST_CHILD_OFFSET,
    },
};

const PAGE_ID_SIZE: usize = 8;
const FIRST_OVERFLOW_PAGE_ID_OFFSET: usize = CELL_LENGTH_SIZE;
const LEFT_CHILD_OFFSET: usize = FIRST_OVERFLOW_PAGE_ID_OFFSET + CELL_OVERFLOW_PAGE_ID_SIZE;
const KEY_LENGTH_OFFSET: usize = LEFT_CHILD_OFFSET + PAGE_ID_SIZE;

pub struct InteriorCell {
    pub left_child: PageId,
    pub key_len: usize,
    pub first_overflow_page_id: Option<PageId>,
    pub inline_range: Range<usize>,
}

impl InteriorCell {
    fn decode(bytes: &[u8; PAGE_SIZE], slot: SlotId, offset: usize) -> PageResult<Self> {
        let header = CellHeader::decode(bytes, slot, offset, INTERIOR_CELL_PREFIX_SIZE)?;
        let key_len = format::read_u16(bytes, offset + KEY_LENGTH_OFFSET) as usize;
        if key_len != header.payload_len {
            return Err(PageError::CorruptCell {
                slot_index: slot,
                kind: CellCorruption::LengthOutOfBounds,
            });
        }
        Ok(Self {
            left_child: format::read_u64(bytes, offset + LEFT_CHILD_OFFSET),
            key_len,
            first_overflow_page_id: header.first_overflow_page_id,
            inline_range: header.inline_range,
        })
    }
}

pub(super) fn cell_len_at(
    bytes: &[u8; PAGE_SIZE],
    slot: SlotId,
    offset: usize,
) -> PageResult<usize> {
    Ok(InteriorCell::decode(bytes, slot, offset)?.inline_range.end - offset)
}

pub fn write_cell_with_payload(
    bytes: &mut [u8; PAGE_SIZE],
    cell_offset: usize,
    left_child: PageId,
    key_len: u16,
    first_overflow_page_id: Option<PageId>,
    inline_payload: &[u8],
) {
    format::write_u16(bytes, cell_offset, key_len);
    format::write_optional_u64(
        bytes,
        cell_offset + FIRST_OVERFLOW_PAGE_ID_OFFSET,
        first_overflow_page_id,
    );
    format::write_u64(bytes, cell_offset + LEFT_CHILD_OFFSET, left_child);
    format::write_u16(bytes, cell_offset + KEY_LENGTH_OFFSET, key_len);
    let payload_start = cell_offset + INTERIOR_CELL_PREFIX_SIZE;
    bytes[payload_start..payload_start + inline_payload.len()].copy_from_slice(inline_payload);
}

impl<A> Page<A, Interior>
where
    A: PageAccess,
{
    /// Returns the page id stored in the rightmost-child header field.
    pub(crate) fn rightmost_child(&self) -> PageId {
        format::read_u64(self.bytes(), RIGHTMOST_CHILD_OFFSET)
    }

    pub(crate) fn cell(&self, slot: SlotId) -> PageResult<InteriorCell> {
        InteriorCell::decode(self.bytes(), slot, usize::from(self.slot_offset(slot)?))
    }
}

impl<A> Page<A, Interior>
where
    A: PageAccessMut,
{
    /// Updates the page id stored in the rightmost-child header field.
    pub(crate) fn set_rightmost_child(&mut self, page_id: PageId) {
        format::write_u64(self.bytes_mut(), RIGHTMOST_CHILD_OFFSET, page_id);
    }

    pub(crate) fn set_left_child(&mut self, slot: SlotId, child: PageId) -> PageResult<()> {
        let offset = usize::from(self.slot_offset(slot)?);
        InteriorCell::decode(self.bytes(), slot, offset)?;
        format::write_u64(self.bytes_mut(), offset + LEFT_CHILD_OFFSET, child);
        Ok(())
    }

    /// Inserts an interior cell whose separator key may continue in an overflow chain.
    pub(crate) fn insert_payload_at(
        &mut self,
        slot_index: SlotId,
        left_child: PageId,
        key_len: usize,
        first_overflow_page_id: Option<PageId>,
        inline_payload: &[u8],
    ) -> PageResult<SlotId> {
        let encoded_key_len = u16::try_from(key_len).map_err(|_out_of_range| {
            PageError::CellTooLarge { len: key_len, max: u16::MAX as usize }
        })?;
        let Some(expected_inline_len) = format::inline_payload_len(key_len, first_overflow_page_id)
        else {
            return Err(PageError::CellTooLarge { len: key_len, max: u16::MAX as usize });
        };
        if inline_payload.len() != expected_inline_len {
            return Err(PageError::CellTooLarge {
                len: INTERIOR_CELL_PREFIX_SIZE + inline_payload.len(),
                max: INTERIOR_CELL_PREFIX_SIZE + expected_inline_len,
            });
        }
        if slot_index > self.slot_count() {
            return Err(PageError::InvalidSlotIndex { slot_index, slot_count: self.slot_count() });
        }

        let cell_len = INTERIOR_CELL_PREFIX_SIZE + inline_payload.len();
        let cell_offset = self.reserve_space_for_insert(cell_len)?;
        write_cell_with_payload(
            self.bytes_mut(),
            cell_offset as usize,
            left_child,
            encoded_key_len,
            first_overflow_page_id,
            inline_payload,
        );
        self.insert_slot(slot_index, cell_offset)?;
        self.debug_assert_valid();
        Ok(slot_index)
    }
}
