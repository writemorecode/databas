use std::ops::Range;

use crate::{PAGE_SIZE, PageId, SlotId};

use super::{
    CellCorruption, PageError, PageResult,
    cell::CellHeader,
    core::{Leaf, Page, PageAccess, PageAccessMut},
    format::{self, CELL_LENGTH_SIZE, CELL_OVERFLOW_PAGE_ID_SIZE, LEAF_CELL_PREFIX_SIZE},
};

const KEY_LENGTH_SIZE: usize = 2;
const FIRST_OVERFLOW_PAGE_ID_OFFSET: usize = CELL_LENGTH_SIZE;
const KEY_LENGTH_OFFSET: usize = FIRST_OVERFLOW_PAGE_ID_OFFSET + CELL_OVERFLOW_PAGE_ID_SIZE;
const VALUE_LENGTH_OFFSET: usize = KEY_LENGTH_OFFSET + KEY_LENGTH_SIZE;

pub struct LeafCell {
    pub key_len: usize,
    pub value_len: usize,
    pub first_overflow_page_id: Option<PageId>,
    pub inline_range: Range<usize>,
}

impl LeafCell {
    fn decode(bytes: &[u8; PAGE_SIZE], slot: SlotId, offset: usize) -> PageResult<Self> {
        let header = CellHeader::decode(bytes, slot, offset, LEAF_CELL_PREFIX_SIZE)?;
        let key_len = format::read_u16(bytes, offset + KEY_LENGTH_OFFSET) as usize;
        let value_len = format::read_u16(bytes, offset + VALUE_LENGTH_OFFSET) as usize;
        if key_len + value_len != header.payload_len {
            return Err(PageError::CorruptCell {
                slot_index: slot,
                kind: CellCorruption::LengthOutOfBounds,
            });
        }
        Ok(Self {
            key_len,
            value_len,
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
    Ok(LeafCell::decode(bytes, slot, offset)?.inline_range.end - offset)
}

pub fn write_cell_with_payload(
    bytes: &mut [u8; PAGE_SIZE],
    cell_offset: usize,
    payload_len: u16,
    key_len: u16,
    value_len: u16,
    first_overflow_page_id: Option<PageId>,
    inline_payload: &[u8],
) {
    format::write_u16(bytes, cell_offset, payload_len);
    format::write_optional_u64(
        bytes,
        cell_offset + FIRST_OVERFLOW_PAGE_ID_OFFSET,
        first_overflow_page_id,
    );
    format::write_u16(bytes, cell_offset + KEY_LENGTH_OFFSET, key_len);
    format::write_u16(bytes, cell_offset + VALUE_LENGTH_OFFSET, value_len);
    let payload_start = cell_offset + LEAF_CELL_PREFIX_SIZE;
    bytes[payload_start..payload_start + inline_payload.len()].copy_from_slice(inline_payload);
}

/// Validates raw leaf payload lengths and returns their encoded representations.
fn validate_payload_parts(
    key_len: usize,
    value_len: usize,
    first_overflow_page_id: Option<PageId>,
    inline_payload: &[u8],
) -> PageResult<(u16, u16, u16)> {
    let payload_len = key_len
        .checked_add(value_len)
        .ok_or(PageError::CellTooLarge { len: usize::MAX, max: u16::MAX as usize })?;
    let encoded_key_len = u16::try_from(key_len).map_err(|_out_of_range| {
        PageError::CellTooLarge { len: payload_len, max: u16::MAX as usize }
    })?;
    let encoded_value_len = u16::try_from(value_len).map_err(|_out_of_range| {
        PageError::CellTooLarge { len: payload_len, max: u16::MAX as usize }
    })?;
    let encoded_payload_len = u16::try_from(payload_len).map_err(|_out_of_range| {
        PageError::CellTooLarge { len: payload_len, max: u16::MAX as usize }
    })?;
    let Some(expected_inline_len) = format::inline_payload_len(payload_len, first_overflow_page_id)
    else {
        return Err(PageError::CellTooLarge { len: payload_len, max: u16::MAX as usize });
    };
    if inline_payload.len() != expected_inline_len {
        return Err(PageError::CellTooLarge {
            len: LEAF_CELL_PREFIX_SIZE + inline_payload.len(),
            max: LEAF_CELL_PREFIX_SIZE + expected_inline_len,
        });
    }
    Ok((encoded_payload_len, encoded_key_len, encoded_value_len))
}

impl<A> Page<A, Leaf>
where
    A: PageAccess,
{
    pub(crate) fn cell(&self, slot: SlotId) -> PageResult<LeafCell> {
        LeafCell::decode(self.bytes(), slot, usize::from(self.slot_offset(slot)?))
    }
}

impl<A> Page<A, Leaf>
where
    A: PageAccessMut,
{
    /// Inserts a leaf cell whose logical payload may continue in an overflow chain.
    pub(crate) fn insert_payload_at(
        &mut self,
        slot_index: SlotId,
        key_len: usize,
        value_len: usize,
        first_overflow_page_id: Option<PageId>,
        inline_payload: &[u8],
    ) -> PageResult<SlotId> {
        let (payload_len, key_len, value_len) =
            validate_payload_parts(key_len, value_len, first_overflow_page_id, inline_payload)?;
        if slot_index > self.slot_count() {
            return Err(PageError::InvalidSlotIndex { slot_index, slot_count: self.slot_count() });
        }

        let cell_len = LEAF_CELL_PREFIX_SIZE + inline_payload.len();
        let cell_offset = self.reserve_space_for_insert(cell_len)?;
        write_cell_with_payload(
            self.bytes_mut(),
            cell_offset as usize,
            payload_len,
            key_len,
            value_len,
            first_overflow_page_id,
            inline_payload,
        );
        self.insert_slot(slot_index, cell_offset)?;
        self.debug_assert_valid();
        Ok(slot_index)
    }

    /// Rewrites an existing leaf cell payload without changing its slot order.
    pub(crate) fn update_payload_at(
        &mut self,
        slot_index: SlotId,
        key_len: usize,
        value_len: usize,
        first_overflow_page_id: Option<PageId>,
        inline_payload: &[u8],
    ) -> PageResult<SlotId> {
        let (payload_len, encoded_key_len, encoded_value_len) =
            validate_payload_parts(key_len, value_len, first_overflow_page_id, inline_payload)?;
        self.validate_slot_index(slot_index)?;

        let cell_len = LEAF_CELL_PREFIX_SIZE + inline_payload.len();
        let old_len = self.cell_len(slot_index)?;
        if old_len == cell_len {
            let old_offset = self.slot_offset(slot_index)?;
            write_cell_with_payload(
                self.bytes_mut(),
                old_offset as usize,
                payload_len,
                encoded_key_len,
                encoded_value_len,
                first_overflow_page_id,
                inline_payload,
            );
            self.debug_assert_valid();
            return Ok(slot_index);
        }

        let available = self.total_reclaimable_space()? + old_len;
        if available < cell_len {
            return Err(PageError::PageFull { needed: cell_len, available });
        }

        let old_offset = self.slot_offset(slot_index)?;
        self.remove_slot(slot_index)?;
        self.reclaim_space(old_offset, old_len)?;
        self.insert_payload_at(
            slot_index,
            key_len,
            value_len,
            first_overflow_page_id,
            inline_payload,
        )
    }

    /// Deletes a slot already resolved by the caller, including keys in overflow.
    pub(crate) fn delete_at(&mut self, slot_index: SlotId) -> PageResult<SlotId> {
        let cell_offset = self.slot_offset(slot_index)?;
        let cell_len = self.cell_len(slot_index)?;
        self.remove_slot(slot_index)?;
        // Do we need to reclaim space after every cell delete?
        self.reclaim_space(cell_offset, cell_len)?;
        self.debug_assert_valid();
        Ok(slot_index)
    }
}
