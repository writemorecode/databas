//! Repeat durable history, then hand reconstructed loser transactions to the
//! same cache-backed undo path used by live rollback. No cursor is exposed
//! until all losers are compensated and the recovered pages are durable.

use crate::Lsn;
use crate::disk_manager::PageFile;
use crate::error::StorageResult;
use crate::log_manager::{LogManager, RecoveryLogRecord, RecoveryLogScan};
use crate::page_allocator::PageAllocator;
use crate::transaction_manager::TransactionManager;

mod analysis;
mod data;
mod replay;

pub struct Restart {
    pub log: LogManager,
    pub allocator: PageAllocator,
    pub transactions: TransactionManager,
    pub needs_checkpoint: bool,
}

pub async fn repeat_history(
    mut log: LogManager,
    RecoveryLogScan { records, max_txn_id, redo_from, .. }: RecoveryLogScan,
    disk: &mut PageFile,
) -> StorageResult<Restart> {
    let analysis = analysis::Analysis::new(&records)?;
    let mut transactions = TransactionManager::new(max_txn_id);
    let needs_checkpoint = !records.is_empty();
    if needs_checkpoint {
        // The surviving prefix can contain records not yet forced by the last
        // process. Protect the home writes and any newly generated compensation.
        log.flush_all().await?;
    }
    let mut allocator = PageAllocator::load(disk).await?;
    if needs_checkpoint {
        let mut allocations = replay::redo(&records, redo_from, disk, &mut allocator).await?;
        analysis.restore_losers(&mut transactions, |id| allocations.take_pending(id))?;
    } else {
        allocator.validate_bounds(disk.page_count())?;
    }
    Ok(Restart { log, allocator, transactions, needs_checkpoint })
}

// Retained records have contiguous implicit LSNs. Validate the computed index
// before following a transaction link or trusting a home-page stamp.
fn record_at(records: &[RecoveryLogRecord], lsn: Lsn) -> Option<&RecoveryLogRecord> {
    let index = usize::try_from(lsn.checked_sub(records.first()?.lsn)?).ok()?;
    records.get(index).filter(|record| record.lsn == lsn)
}
