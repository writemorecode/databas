//! Persistent extent bitmaps. One set bit reserves one physical page.
//!
//! Page zero embeds the first bitmap after its database header. Every subsequent
//! extent starts with a bitmap page. Bitmap changes use logical WAL records,
//! rather than shared full-page undo images, so transactions changing different
//! bits never undo one another. Uncommitted frees remain reserved.

use std::collections::BTreeSet;

use crate::disk_manager::{DiskManagerError, PageFile};
use crate::error::StorageResult;
use crate::log_manager::LogManager;
use crate::{Lsn, PAGE_SIZE, PageId};

mod bitmap;

use bitmap::AllocationBitmap;
pub use bitmap::BITMAP_OFFSET;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Allocation {
    Reserved,
    Free,
}

impl Allocation {
    pub fn from_allocated(allocated: bool) -> Self {
        if allocated { Self::Reserved } else { Self::Free }
    }

    pub fn is_reserved(self) -> bool {
        self == Self::Reserved
    }

    /// PageInit publishes its reservation immediately. A compensation that
    /// restores a reservation only cancels our pending free. Never publish
    /// Reserved again at outcome: a later structural action in another
    /// transaction can already have removed and freed this page.
    pub fn defer_free(self, pending: &mut BTreeSet<PageId>, page: PageId) {
        match self {
            Self::Free => {
                pending.insert(page);
            }
            Self::Reserved => {
                pending.remove(&page);
            }
        }
    }

    pub fn inverse(self) -> Self {
        Self::from_allocated(!self.is_reserved())
    }
}

pub struct PageAllocator {
    bitmap: AllocationBitmap,
    dirty: BTreeSet<PageId>,
    next_candidate: PageId,
}

impl PageAllocator {
    pub(crate) async fn load(disk: &mut PageFile) -> StorageResult<Self> {
        let mut bitmap = AllocationBitmap::new();
        for page_id in AllocationBitmap::metadata_page_ids(disk.page_count()) {
            let mut bytes = [0; PAGE_SIZE];
            let result = disk.read_page(page_id, &mut bytes).await;
            let trailing_bitmap = page_id != 0 && disk.page_count() == page_id + 1;
            if trailing_bitmap && matches!(result, Err(DiskManagerError::ChecksumMismatch { .. })) {
                // An interrupted extension can leave an uninitialized trailing
                // bitmap. Do not replace a valid one or reset its page LSN.
                bytes = AllocationBitmap::empty_page(page_id);
                disk.write_page(page_id, &bytes).await?;
                disk.sync().await?;
            } else {
                result?;
            }
            bitmap.push_page(page_id, bytes)?;
        }
        Ok(Self { bitmap, dirty: BTreeSet::new(), next_candidate: 0 })
    }

    /// Validate the physical extent only after WAL has repaired allocations.
    /// A bitmap sector can reach disk before an unsynced file extension does.
    pub(crate) fn validate_bounds(&self, page_count: u64) -> StorageResult<()> {
        self.bitmap.validate_bounds(page_count)
    }

    pub(crate) fn is_metadata(page_id: PageId) -> bool {
        AllocationBitmap::is_metadata(page_id)
    }

    pub(crate) fn is_allocated(&self, page_id: PageId) -> bool {
        self.bitmap.is_allocated(page_id)
    }

    /// Select a free page, extending the file and initializing metadata if needed.
    /// Selection does not reserve it until its WAL append succeeds. The caller
    /// holds the allocation latch throughout selection, logging, and reservation.
    pub(crate) async fn candidate(&mut self, disk: &mut PageFile) -> StorageResult<PageId> {
        let page_id = if let Some(page_id) = self.bitmap.first_free_from(self.next_candidate) {
            if page_id == disk.page_count() {
                disk.new_page(&[0; PAGE_SIZE]).await?;
            }
            page_id
        } else {
            self.ensure_page(disk, self.bitmap.next_metadata_page_id()).await?;
            disk.new_page(&[0; PAGE_SIZE]).await?
        };
        self.next_candidate = page_id;
        Ok(page_id)
    }

    /// Recovery may need to recreate an extent lost with an unsynced extension.
    pub(crate) async fn ensure_page(
        &mut self,
        disk: &mut PageFile,
        page_id: PageId,
    ) -> StorageResult<()> {
        // Check impossible extents before iterating over metadata pages.
        crate::disk_manager::page_end(page_id)?;
        while !self.bitmap.contains_page(page_id) {
            let metadata_id = self.bitmap.next_metadata_page_id();
            let bytes = AllocationBitmap::empty_page(metadata_id);
            if metadata_id == disk.page_count() {
                disk.new_page(&bytes).await?;
            } else {
                disk.ensure_page_exists(metadata_id).await?;
                disk.write_page(metadata_id, &bytes).await?;
            }
            // Publish valid extent metadata before any data page can be logged.
            disk.sync().await?;
            self.bitmap.push_page(metadata_id, bytes)?;
        }
        disk.ensure_page_exists(page_id).await?;
        Ok(())
    }

    pub(crate) fn bitmap_lsn(&self, page_id: PageId) -> Lsn {
        self.bitmap.page_lsn(page_id)
    }

    pub(crate) fn set_allocation(&mut self, page_id: PageId, state: Allocation, lsn: Lsn) {
        let allocated = state.is_reserved();
        debug_assert!(self.bitmap_lsn(page_id) <= lsn);
        if self.bitmap.is_allocated(page_id) != allocated {
            self.bitmap.set_allocated(page_id, allocated, lsn);
            self.dirty.insert(AllocationBitmap::metadata_page_id(page_id));
        }
        if allocated {
            if page_id == self.next_candidate {
                self.next_candidate += 1;
            }
        } else {
            self.next_candidate = self.next_candidate.min(page_id);
        }
    }

    /// Force the bit transitions before staging any dirty bitmap. Doublewrite
    /// protects the bitmap baseline, so no full-page WAL repair image is needed.
    pub(crate) async fn flush(
        &mut self,
        disk: &mut PageFile,
        log: &mut LogManager,
    ) -> StorageResult<()> {
        log.flush_all().await?;
        if !self.dirty.is_empty() {
            for &page_id in &self.dirty {
                disk.write_page(page_id, self.bitmap.page(page_id)).await?;
            }
            // Keep dirty state on sync failure so an explicit retry writes again.
            disk.sync().await?;
            self.dirty.clear();
        }
        Ok(())
    }
}
