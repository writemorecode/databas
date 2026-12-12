/// Identifier of a page in the database file.
pub type PageId = u64;
pub type SlotId = u16;
/// Monotonic identifier of a physical transaction.
pub type TxnId = u64;
/// Log sequence number.
pub type Lsn = u64;
pub const PAGE_SIZE_U16: u16 = 4096;
pub const PAGE_SIZE: usize = PAGE_SIZE_U16 as usize;
/// Exclusive end of page contents, before the shared recovery trailer and CRC.
pub const PAGE_CONTENT_END: usize = PAGE_SIZE - size_of::<crate::page_recovery::PageTrailer>();
#[allow(clippy::cast_possible_truncation, reason = "PAGE_CONTENT_END is less than PAGE_SIZE_U16")]
pub const PAGE_CONTENT_END_U16: u16 = PAGE_CONTENT_END as u16;

/// Progress of a WAL checkpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CheckpointOutcome {
    /// All captured history was reclaimed.
    Completed,
    /// Active transactions, busy pages, or newer records retain history.
    Partial,
}

/// Address of a persistent tree root. Opening a tree checks its liveness.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct TreeId(PageId);

impl TryFrom<PageId> for TreeId {
    type Error = crate::error::StorageError;

    fn try_from(page_id: PageId) -> Result<Self, Self::Error> {
        crate::disk_manager::page_end(page_id)?;
        if crate::page_allocator::PageAllocator::is_metadata(page_id) {
            return Err(crate::disk_manager::DiskManagerError::InvalidPageId { page_id }.into());
        }
        Ok(Self(page_id))
    }
}

impl From<TreeId> for PageId {
    fn from(root: TreeId) -> Self {
        root.0
    }
}
