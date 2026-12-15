//! Recovery metadata is independent of page contents and survives a rebuild.

use std::mem::offset_of;

use zerocopy::byteorder::little_endian::{U32, U64};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

use crate::disk_format;
use crate::error::{
    CorruptionComponent, CorruptionError, CorruptionKind, StorageError, StorageResult,
};
use crate::page::{RawInterior, RawLeaf, Write, format};
use crate::types::PAGE_CONTENT_END;
use crate::{Lsn, PAGE_SIZE, PageId};

/// Fixed trailer shared by data pages, allocation bitmaps and page zero.
/// The disk layer owns the checksum; in-memory page images keep it zero.
#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
pub struct PageTrailer {
    incarnation: U64,
    lsn: U64,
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
        disk_format::expect_prefix(&bytes[PAGE_CONTENT_END..])
    }

    pub fn view_mut(bytes: &mut [u8; PAGE_SIZE]) -> &mut Self {
        disk_format::expect_prefix_mut(&mut bytes[PAGE_CONTENT_END..])
    }
}

/// Data-page incarnations are their PageInit LSN. Zero is reserved for
/// fixed-address metadata pages and uninitialized file space.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PageRecovery {
    pub incarnation: Lsn,
    pub lsn: Lsn,
}

impl PageRecovery {
    pub fn read(bytes: &[u8; PAGE_SIZE]) -> Self {
        let trailer = PageTrailer::view(bytes);
        Self { incarnation: trailer.incarnation.get(), lsn: trailer.lsn.get() }
    }

    pub fn live_incarnation(self, page: PageId) -> StorageResult<std::num::NonZeroU64> {
        std::num::NonZeroU64::new(self.incarnation)
            .filter(|incarnation| incarnation.get() <= self.lsn)
            .ok_or(StorageError::Corruption(CorruptionError {
                component: CorruptionComponent::DiskPage,
                page_id: Some(page),
                kind: CorruptionKind::InvalidPageRecovery {
                    incarnation: self.incarnation,
                    lsn: self.lsn,
                },
            }))
    }

    pub fn write(self, bytes: &mut [u8; PAGE_SIZE]) {
        let trailer = PageTrailer::view_mut(bytes);
        trailer.incarnation.set(self.incarnation);
        trailer.lsn.set(self.lsn);
    }

    pub fn stamp_lsn(bytes: &mut [u8; PAGE_SIZE], lsn: Lsn) {
        PageTrailer::view_mut(bytes).lsn.set(lsn);
    }

    pub fn require_incarnation(self, page_id: PageId, expected: Lsn) -> StorageResult<()> {
        if self.incarnation != expected {
            return Err(StorageError::Corruption(CorruptionError {
                component: CorruptionComponent::DiskPage,
                page_id: Some(page_id),
                kind: CorruptionKind::UnexpectedPageIncarnation {
                    expected,
                    actual: self.incarnation,
                },
            }));
        }
        Ok(())
    }
}

/// Format of a new data page. Its initial contents are derived, not logged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum PageInitKind {
    Leaf = 1,
    Interior = 2,
    Overflow = 3,
}

impl PageInitKind {
    pub fn from_tag(tag: u8) -> Option<Self> {
        match tag {
            1 => Some(Self::Leaf),
            2 => Some(Self::Interior),
            3 => Some(Self::Overflow),
            _ => None,
        }
    }

    pub fn image(self, lsn: Lsn) -> [u8; PAGE_SIZE] {
        let mut bytes = [0; PAGE_SIZE];
        match self {
            Self::Leaf => {
                let _ = RawLeaf::<Write<'_>>::initialize(&mut bytes);
            }
            Self::Interior => {
                let _ = RawInterior::<Write<'_>>::initialize(&mut bytes);
            }
            Self::Overflow => crate::overflow::initialize(&mut bytes),
        }
        PageRecovery { incarnation: lsn, lsn }.write(&mut bytes);
        bytes
    }
}

impl From<format::PageKind> for PageInitKind {
    fn from(kind: format::PageKind) -> Self {
        match kind {
            format::PageKind::RawLeaf => Self::Leaf,
            format::PageKind::RawInterior => Self::Interior,
        }
    }
}
