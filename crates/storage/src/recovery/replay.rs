//! Repeat physical history before handing pages to logical or physical undo.

use std::collections::{BTreeSet, HashMap};

use crate::disk_manager::PageFile;
use crate::error::{
    CorruptionComponent, CorruptionError, CorruptionKind, StorageError, StorageResult,
};
use crate::log_manager::{LogManagerError, LogRecordKind as Kind, RecoveryLogRecord};
use crate::page_allocator::{Allocation, PageAllocator};
use crate::page_recovery::PageRecovery;
use crate::{Lsn, PageId, TxnId};

use super::data::DataRedo;

/// Allocations reserve bits at PageInit. Frees and allocation CLRs change only
/// the pending state until Commit/Rollback, exactly as during normal execution.
/// Applying them earlier would make a persisted bitmap LSN unsafe for redo.
#[derive(Default)]
pub(super) struct AllocationReplay {
    pending: HashMap<TxnId, BTreeSet<PageId>>,
}

impl AllocationReplay {
    pub(super) fn take_pending(&mut self, txn_id: TxnId) -> BTreeSet<PageId> {
        self.pending.remove(&txn_id).unwrap_or_default()
    }

    fn request(&mut self, txn_id: TxnId, page_id: PageId, state: Allocation) {
        state.defer_free(self.pending.entry(txn_id).or_default(), page_id);
    }

    async fn publish(
        &mut self,
        disk: &mut PageFile,
        allocator: &mut PageAllocator,
        txn_id: TxnId,
        lsn: Lsn,
    ) -> StorageResult<()> {
        if let Some(changes) = self.pending.remove(&txn_id) {
            for page_id in changes {
                set_allocation(disk, allocator, page_id, Allocation::Free, lsn).await?;
            }
        }
        Ok(())
    }
}

/// Repeat retained history, including losers and CLRs, subject to each
/// verified page's redo watermark.
pub(super) async fn redo(
    records: &[RecoveryLogRecord],
    redo_from: Lsn,
    disk: &mut PageFile,
    allocator: &mut PageAllocator,
) -> StorageResult<AllocationReplay> {
    let mut allocations = AllocationReplay::default();
    let mut data = DataRedo::new(records);
    for record in records {
        match &record.kind {
            Kind::PageUpdate { page_id, incarnation, before_lsn, redo, undo }
                if record.lsn >= redo_from =>
            {
                let target = PageRecovery { incarnation: *incarnation, lsn: record.lsn };
                data.replay(disk, *page_id, target, Some((*before_lsn, undo)), |image| {
                    redo.apply(image)
                })
                .await?;
            }
            Kind::PageCompensation { page_id, incarnation, redo, .. }
                if record.lsn >= redo_from =>
            {
                let target = PageRecovery { incarnation: *incarnation, lsn: record.lsn };
                data.replay(disk, *page_id, target, None, |image| {
                    Ok(redo.apply(image).map_err(LogManagerError::from)?)
                })
                .await?;
            }
            Kind::PageInit { page_id, kind } => {
                set_allocation(disk, allocator, *page_id, Allocation::Reserved, record.lsn).await?;
                allocations.request(record.txn_id, *page_id, Allocation::Reserved);
                if record.lsn >= redo_from {
                    data.initialize(disk, *page_id, record.lsn, *kind).await?;
                }
            }
            Kind::PageDealloc { page_id } => {
                allocations.request(record.txn_id, *page_id, Allocation::Free)
            }
            Kind::AllocationCompensation { page_id, allocated, .. } => {
                allocations.request(
                    record.txn_id,
                    *page_id,
                    Allocation::from_allocated(*allocated),
                );
            }
            Kind::Commit | Kind::Rollback => {
                allocations.publish(disk, allocator, record.txn_id, record.lsn).await?;
            }
            Kind::PageUpdate { .. }
            | Kind::PageCompensation { .. }
            | Kind::Begin
            | Kind::LogicalEdit { .. }
            | Kind::SkipUndo { .. } => {}
        }
    }
    Ok(allocations)
}

async fn set_allocation(
    disk: &mut PageFile,
    allocator: &mut PageAllocator,
    page_id: PageId,
    state: Allocation,
    lsn: Lsn,
) -> StorageResult<()> {
    if PageAllocator::is_metadata(page_id) || (!state.is_reserved() && page_id >= disk.page_count())
    {
        return Err(StorageError::Corruption(CorruptionError {
            component: CorruptionComponent::DatabaseFile,
            page_id: Some(page_id),
            kind: CorruptionKind::InvalidAllocationBitmap,
        }));
    }
    if state.is_reserved() {
        allocator.ensure_page(disk, page_id).await?;
    }
    // Several different bits on one bitmap can share the outcome LSN. Equal
    // LSNs are safe to reapply because the transitions set absolute states.
    if allocator.bitmap_lsn(page_id) <= lsn {
        allocator.set_allocation(page_id, state, lsn);
    }
    Ok(())
}
