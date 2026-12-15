use std::mem::offset_of;

use zerocopy::byteorder::little_endian::U16;
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

use crate::disk_format;
use crate::error::{
    CorruptionComponent, CorruptionError, CorruptionKind, StorageError, StorageResult,
};
use crate::page_allocator::BITMAP_OFFSET;
use crate::{PAGE_SIZE, PAGE_SIZE_U16, PageId};

pub const DATABASE_HEADER_PAGE_ID: PageId = 0;

const MAGIC: &[u8; 8] = b"DATABAS\0";
// Version 15 requires identity-bound WAL segments, including checkpoint replacements.
pub const FORMAT_VERSION: u16 = 15;

/// Fixed-format database file header stored before the first bitmap on page 0.
#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
pub struct DatabaseHeader {
    magic: [u8; 8],
    version: U16,
    page_size: U16,
    reserved: [u8; 4],
}

const _: () = {
    assert!(size_of::<DatabaseHeader>() == BITMAP_OFFSET);
    assert!(offset_of!(DatabaseHeader, version) == 8);
    assert!(offset_of!(DatabaseHeader, page_size) == 10);
    assert!(offset_of!(DatabaseHeader, reserved) == 12);
};

impl DatabaseHeader {
    pub(crate) fn encode_page() -> [u8; PAGE_SIZE] {
        let mut page = [0u8; PAGE_SIZE];
        *disk_format::expect_prefix_mut(&mut page) = Self {
            magic: *MAGIC,
            version: U16::new(FORMAT_VERSION),
            page_size: U16::new(PAGE_SIZE_U16),
            reserved: [0; 4],
        };
        page[BITMAP_OFFSET] = 1;
        page
    }

    pub(crate) fn validate_page(page: &[u8; PAGE_SIZE]) -> StorageResult<()> {
        let header: &Self = disk_format::expect_prefix(page);
        if &header.magic != MAGIC {
            return Err(corrupt_header(CorruptionKind::InvalidDatabaseMagic {
                expected: *MAGIC,
                actual: header.magic,
            }));
        }

        let version = header.version.get();
        if version != FORMAT_VERSION {
            return Err(corrupt_header(CorruptionKind::UnsupportedDatabaseVersion {
                expected: FORMAT_VERSION,
                actual: version,
            }));
        }

        let page_size = usize::from(header.page_size.get());
        if page_size != PAGE_SIZE {
            return Err(corrupt_header(CorruptionKind::InvalidDatabasePageSize {
                expected: PAGE_SIZE,
                actual: page_size,
            }));
        }

        if header.reserved != [0; 4] {
            return Err(corrupt_header(CorruptionKind::DatabaseHeaderReservedBytesNotZero));
        }

        Ok(())
    }
}

pub fn missing_header() -> StorageError {
    corrupt_header(CorruptionKind::MissingDatabaseHeader)
}

fn corrupt_header(kind: CorruptionKind) -> StorageError {
    StorageError::Corruption(CorruptionError {
        component: CorruptionComponent::DatabaseFile,
        page_id: Some(DATABASE_HEADER_PAGE_ID),
        kind,
    })
}
