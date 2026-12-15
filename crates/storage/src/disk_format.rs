//! Shared physical page layout and helpers for borrowing on-disk layouts.
//! These casts establish only the layout; format owners validate the contents.

use std::mem::offset_of;

use zerocopy::byteorder::little_endian::{U32, U64};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

pub const PAGE_SIZE_U16: u16 = 4096;
pub const PAGE_SIZE: usize = PAGE_SIZE_U16 as usize;
/// Exclusive end of page contents, before the shared recovery metadata and CRC.
pub const PAGE_CONTENT_END: usize = PAGE_SIZE - size_of::<PageTrailer>();
#[allow(clippy::cast_possible_truncation, reason = "PAGE_CONTENT_END is less than PAGE_SIZE_U16")]
pub const PAGE_CONTENT_END_U16: u16 = PAGE_CONTENT_END as u16;

/// Fixed trailer shared by data pages, allocation bitmaps and page zero.
/// The disk layer owns the checksum; in-memory page images keep it zero.
#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
pub struct PageTrailer {
    pub incarnation: U64,
    pub lsn: U64,
    pub checksum: U32,
}

const _: () = {
    assert!(size_of::<PageTrailer>() == 20);
    assert!(offset_of!(PageTrailer, lsn) == 8);
    assert!(PageTrailer::CHECKSUM_OFFSET == 4092);
};

impl PageTrailer {
    pub const CHECKSUM_OFFSET: usize = PAGE_CONTENT_END + offset_of!(Self, checksum);

    pub fn view(bytes: &[u8; PAGE_SIZE]) -> &Self {
        expect_prefix(&bytes[PAGE_CONTENT_END..])
    }

    pub fn view_mut(bytes: &mut [u8; PAGE_SIZE]) -> &mut Self {
        expect_prefix_mut(&mut bytes[PAGE_CONTENT_END..])
    }
}

/// Borrow a fixed-size layout from a region whose length is already known.
/// For untrusted lengths, use `FromBytes::ref_from_prefix` instead.
///
/// # Panics
/// Panics if `bytes` is shorter than `size_of::<T>()`.
#[track_caller]
#[allow(clippy::expect_used, reason = "callers guarantee the region has room for T")]
pub fn expect_prefix<T: FromBytes + KnownLayout + Immutable + Unaligned>(bytes: &[u8]) -> &T {
    T::ref_from_prefix(bytes).expect("fixed layout fits in the supplied region").0
}

/// Mutably borrow a fixed-size layout from a region whose length is already known.
/// For untrusted lengths, use `FromBytes::mut_from_prefix` instead.
///
/// # Panics
/// Panics if `bytes` is shorter than `size_of::<T>()`.
#[track_caller]
#[allow(clippy::expect_used, reason = "callers guarantee the region has room for T")]
pub fn expect_prefix_mut<T: FromBytes + IntoBytes + KnownLayout + Unaligned>(
    bytes: &mut [u8],
) -> &mut T {
    T::mut_from_prefix(bytes).expect("fixed layout fits in the supplied region").0
}
