//! Fixed layouts and helpers for the on-page binary format.
//!
//! The page layout consists of a small header, a slot directory that grows
//! upward from the header, a packed cell-content region that grows downward
//! from the end of usable space, and a CRC32 footer owned by the disk layer.

use std::mem::offset_of;

use zerocopy::byteorder::little_endian::{U16, U64};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

use crate::disk_format;
use crate::types::{PAGE_CONTENT_END, PAGE_CONTENT_END_U16};
use crate::{PAGE_SIZE, PageId, SlotId};

/// Current on-disk page format version.
pub const FORMAT_VERSION: u8 = 6;
/// Exclusive end offset of the usable region within a page buffer.
pub const USABLE_SPACE_END: usize = PAGE_CONTENT_END;
/// Exclusive end offset of the usable region within a page buffer.
pub const USABLE_SPACE_END_U16: u16 = PAGE_CONTENT_END_U16;
/// Width in bytes of a single slot directory entry.
pub const SLOT_ENTRY_SIZE: usize = size_of::<U16>();
/// Width in bytes of the length prefix at the start of every cell.
pub const CELL_LENGTH_SIZE: usize = size_of::<U16>();
/// Fixed-size prefix of a raw leaf cell before its inline payload.
pub const LEAF_CELL_PREFIX_SIZE: usize = size_of::<LeafCellPrefix>();
/// Fixed-size prefix of a raw interior cell before its inline payload.
pub const INTERIOR_CELL_PREFIX_SIZE: usize = size_of::<InteriorCellPrefix>();
/// Sentinel page id stored when a cell has no overflow chain.
pub const NO_OVERFLOW_PAGE_ID: PageId = PageId::MAX;
/// Minimum number of logical payload bytes an overflow cell must keep inline.
pub const MIN_INLINE_OVERFLOW_PAYLOAD_BYTES: usize = 64;
/// Maximum number of logical payload bytes an overflow cell may keep inline.
pub const MAX_INLINE_OVERFLOW_PAYLOAD_BYTES: usize = 512;
/// Width in bytes of a freeblock header: next freeblock plus total span size.
pub const FREEBLOCK_HEADER_SIZE: usize = size_of::<FreeblockHeader>();
/// Maximum fragmented free bytes permitted on a page before defragmentation.
pub const MAX_FRAGMENTED_FREE_BYTES: u16 = 60;

/// Shared by leaf, interior, and overflow pages. The slot and free-space
/// fields are reserved (zero) on overflow pages.
#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
pub struct PageHeader {
    pub kind: u8,
    pub version: u8,
    pub slot_count: U16,
    pub content_start: U16,
    first_freeblock: U16,
    pub fragmented_free_bytes: U16,
    prev_page_id: U64,
    next_page_id: U64,
}

impl PageHeader {
    pub(super) fn new(kind: PageKind) -> Self {
        Self {
            kind: kind as u8,
            version: FORMAT_VERSION,
            slot_count: U16::new(0),
            content_start: U16::new(USABLE_SPACE_END_U16),
            first_freeblock: U16::new(u16::MAX),
            fragmented_free_bytes: U16::new(0),
            prev_page_id: U64::new(PageId::MAX),
            next_page_id: U64::new(PageId::MAX),
        }
    }

    pub fn new_overflow(kind: u8) -> Self {
        Self {
            kind,
            version: FORMAT_VERSION,
            slot_count: U16::new(0),
            content_start: U16::new(0),
            first_freeblock: U16::new(0),
            fragmented_free_bytes: U16::new(0),
            prev_page_id: U64::new(PageId::MAX),
            next_page_id: U64::new(PageId::MAX),
        }
    }

    pub fn view(bytes: &[u8; PAGE_SIZE]) -> &Self {
        disk_format::prefix(bytes)
    }

    pub fn view_mut(bytes: &mut [u8; PAGE_SIZE]) -> &mut Self {
        disk_format::prefix_mut(bytes)
    }

    pub fn has_zero_slot_metadata(&self) -> bool {
        self.slot_count.get() == 0
            && self.content_start.get() == 0
            && self.first_freeblock.get() == 0
            && self.fragmented_free_bytes.get() == 0
    }

    pub fn first_freeblock(&self) -> Option<u16> {
        decode_freeblock_link(self.first_freeblock.get())
    }

    pub(super) fn set_first_freeblock(&mut self, offset: Option<u16>) {
        self.first_freeblock.set(offset.unwrap_or(u16::MAX));
    }

    pub fn prev_page_id(&self) -> Option<PageId> {
        decode_page_link(self.prev_page_id.get())
    }

    pub fn next_page_id(&self) -> Option<PageId> {
        decode_page_link(self.next_page_id.get())
    }

    pub fn set_prev_page_id(&mut self, page_id: Option<PageId>) {
        self.prev_page_id.set(page_id.unwrap_or(PageId::MAX));
    }

    pub fn set_next_page_id(&mut self, page_id: Option<PageId>) {
        self.next_page_id.set(page_id.unwrap_or(PageId::MAX));
    }
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
pub(super) struct InteriorPageHeader {
    shared: PageHeader,
    pub rightmost_child: U64,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
pub(super) struct CellPrefix {
    pub payload_len: U16,
    overflow: U64,
}

impl CellPrefix {
    pub fn new(payload_len: u16, overflow: Option<PageId>) -> Self {
        Self {
            payload_len: U16::new(payload_len),
            overflow: U64::new(overflow.unwrap_or(NO_OVERFLOW_PAGE_ID)),
        }
    }

    pub fn first_overflow_page_id(&self) -> Option<PageId> {
        decode_page_link(self.overflow.get())
    }
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
pub(super) struct LeafCellPrefix {
    pub cell: CellPrefix,
    pub key_len: U16,
    pub value_len: U16,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
pub(super) struct InteriorCellPrefix {
    pub cell: CellPrefix,
    pub left_child: U64,
    pub key_len: U16,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
pub(super) struct FreeblockHeader {
    next: U16,
    pub size: U16,
}

impl FreeblockHeader {
    pub fn new(size: u16, next: Option<u16>) -> Self {
        Self { next: U16::new(next.unwrap_or(u16::MAX)), size: U16::new(size) }
    }

    pub fn next(&self) -> Option<u16> {
        decode_freeblock_link(self.next.get())
    }

    pub fn set_next(&mut self, next: Option<u16>) {
        self.next.set(next.unwrap_or(u16::MAX));
    }
}

pub const LEAF_HEADER_SIZE: usize = size_of::<PageHeader>();
const INTERIOR_HEADER_SIZE: usize = size_of::<InteriorPageHeader>();
const _: () = {
    assert!(LEAF_HEADER_SIZE == 26);
    assert!(offset_of!(PageHeader, kind) == 0);
    assert!(offset_of!(PageHeader, version) == 1);
    assert!(offset_of!(PageHeader, slot_count) == 2);
    assert!(offset_of!(PageHeader, content_start) == 4);
    assert!(offset_of!(PageHeader, first_freeblock) == 6);
    assert!(offset_of!(PageHeader, fragmented_free_bytes) == 8);
    assert!(offset_of!(PageHeader, prev_page_id) == 10);
    assert!(offset_of!(PageHeader, next_page_id) == 18);
    assert!(INTERIOR_HEADER_SIZE == 34);
    assert!(offset_of!(InteriorPageHeader, rightmost_child) == 26);
    assert!(offset_of!(CellPrefix, payload_len) == 0);
    assert!(offset_of!(CellPrefix, overflow) == 2);
    assert!(LEAF_CELL_PREFIX_SIZE == 14);
    assert!(offset_of!(LeafCellPrefix, key_len) == 10);
    assert!(offset_of!(LeafCellPrefix, value_len) == 12);
    assert!(INTERIOR_CELL_PREFIX_SIZE == 20);
    assert!(offset_of!(InteriorCellPrefix, left_child) == 10);
    assert!(offset_of!(InteriorCellPrefix, key_len) == 18);
    assert!(FREEBLOCK_HEADER_SIZE == 4);
    assert!(offset_of!(FreeblockHeader, size) == 2);
};

/// Encoded page kind tag stored in the page header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PageKind {
    /// A raw leaf page containing byte keys and byte values.
    RawLeaf = 1,
    /// A raw interior page containing separator byte keys and child pointers.
    RawInterior = 2,
}

impl PageKind {
    /// Decodes a raw page-kind tag.
    pub(crate) fn from_raw(raw: u8) -> Option<Self> {
        match raw {
            1 => Some(Self::RawLeaf),
            2 => Some(Self::RawInterior),
            _ => None,
        }
    }

    pub(crate) const fn header_size(self) -> usize {
        match self {
            Self::RawLeaf => LEAF_HEADER_SIZE,
            Self::RawInterior => INTERIOR_HEADER_SIZE,
        }
    }
}

pub fn inline_payload_len(
    payload_len: usize,
    first_overflow_page_id: Option<PageId>,
) -> Option<usize> {
    match first_overflow_page_id {
        None => Some(payload_len),
        Some(_) if payload_len > MAX_INLINE_OVERFLOW_PAYLOAD_BYTES => {
            Some(MAX_INLINE_OVERFLOW_PAYLOAD_BYTES)
        }
        Some(_) => None,
    }
}

fn decode_freeblock_link(offset: u16) -> Option<u16> {
    (offset != u16::MAX).then_some(offset)
}

fn decode_page_link(page_id: PageId) -> Option<PageId> {
    (page_id != PageId::MAX).then_some(page_id)
}

pub(super) fn read_slot(bytes: &[u8; PAGE_SIZE], offset: usize) -> u16 {
    disk_format::prefix::<U16>(&bytes[offset..]).get()
}

pub(super) fn write_slot(bytes: &mut [u8; PAGE_SIZE], offset: usize, cell_offset: u16) {
    disk_format::prefix_mut::<U16>(&mut bytes[offset..]).set(cell_offset);
}

/// Reads a little-endian `u64` from `bytes` at `offset`.
pub fn read_u64(bytes: &[u8; PAGE_SIZE], offset: usize) -> u64 {
    let mut value = [0; size_of::<u64>()];
    value.copy_from_slice(&bytes[offset..offset + size_of::<u64>()]);
    u64::from_le_bytes(value)
}

/// Writes a little-endian `u64` into `bytes` at `offset`.
pub fn write_u64(bytes: &mut [u8; PAGE_SIZE], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

/// Returns the byte offset of `slot_index` within a slot directory.
pub const fn slot_entry_offset(header_size: usize, slot_index: SlotId) -> usize {
    header_size + (slot_index as usize * SLOT_ENTRY_SIZE)
}
