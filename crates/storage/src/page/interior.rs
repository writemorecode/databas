use std::ops::Range;

use zerocopy::byteorder::little_endian::{U16, U64};

use crate::disk_format;
use crate::{PAGE_SIZE, PageId, SlotId};

use super::{
    CellCorruption, PageError, PageResult,
    cell::{CellHeader, read_prefix},
    core::{Interior, Page, PageAccess, PageAccessMut},
    format::{self, CellPrefix, INTERIOR_CELL_PREFIX_SIZE, InteriorCellPrefix, InteriorPageHeader},
};

pub struct InteriorCell {
    pub left_child: PageId,
    pub key_len: usize,
    pub first_overflow_page_id: Option<PageId>,
    pub inline_range: Range<usize>,
}

impl InteriorCell {
    fn decode(bytes: &[u8; PAGE_SIZE], slot: SlotId, offset: usize) -> PageResult<Self> {
        let prefix: &InteriorCellPrefix = read_prefix(bytes, slot, offset)?;
        let header = CellHeader::decode(&prefix.cell, slot, offset + INTERIOR_CELL_PREFIX_SIZE)?;
        let key_len = usize::from(prefix.key_len.get());
        if key_len != header.payload_len {
            return Err(PageError::CorruptCell {
                slot_index: slot,
                kind: CellCorruption::LengthOutOfBounds,
            });
        }
        Ok(Self {
            left_child: prefix.left_child.get(),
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
    *disk_format::expect_prefix_mut(&mut bytes[cell_offset..]) = InteriorCellPrefix {
        cell: CellPrefix::new(key_len, first_overflow_page_id),
        left_child: U64::new(left_child),
        key_len: U16::new(key_len),
    };
    let payload_start = cell_offset + INTERIOR_CELL_PREFIX_SIZE;
    bytes[payload_start..payload_start + inline_payload.len()].copy_from_slice(inline_payload);
}

impl<A> Page<A, Interior>
where
    A: PageAccess,
{
    /// Returns the page id stored in the rightmost-child header field.
    pub(crate) fn rightmost_child(&self) -> PageId {
        disk_format::expect_prefix::<InteriorPageHeader>(self.bytes()).rightmost_child.get()
    }

    pub(crate) fn cell(&self, slot: SlotId) -> PageResult<InteriorCell> {
        InteriorCell::decode(self.bytes(), slot, usize::from(self.slot_offset(slot)?))
    }
}

impl<A> Page<A, Interior>
where
    A: PageAccessMut,
{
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
