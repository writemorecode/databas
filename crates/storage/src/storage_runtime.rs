use crate::disk_manager::DiskManager;
use crate::error::{InternalError, StorageError, StorageResult};
use crate::log_manager::{LogManager, Lsn, RecoveryLogScan, TxnId};
use crate::logical_undo::LogicalUndo;
use crate::page_allocator::PageAllocator;
use crate::page_operation::LeafOperation;
use crate::page_recovery::PageInitKind;
use crate::recovery::{Restart, repeat_history};
use crate::transaction_manager::{
    ActionBoundary, CompletedTransaction, Outcome, TransactionManager, TransactionSavepoint,
    UndoStep,
};
use crate::{CheckpointOutcome, PAGE_SIZE, PageId};
use std::sync::{Mutex, MutexGuard};

struct Journal {
    log: LogManager,
    transactions: TransactionManager,
}

/// Shared files and transaction state used by restart and the live pager.
pub struct StorageRuntime {
    checkpoint: Mutex<()>,
    disk: Mutex<DiskManager>,
    journal: Mutex<Journal>,
    allocator: Mutex<PageAllocator>,
}

impl StorageRuntime {
    pub(crate) fn new(
        mut disk: DiskManager,
        log: LogManager,
        scan: RecoveryLogScan,
    ) -> StorageResult<(Self, bool)> {
        let Restart { log, allocator, transactions, needs_checkpoint } =
            repeat_history(log, scan, &mut disk)?;
        Ok((
            Self {
                checkpoint: Mutex::new(()),
                allocator: Mutex::new(allocator),
                disk: Mutex::new(disk),
                journal: Mutex::new(Journal { log, transactions }),
            },
            needs_checkpoint,
        ))
    }

    pub(crate) fn validate_allocation_bounds(&self) -> StorageResult<()> {
        let allocator = Self::lock(&self.allocator, "page allocator")?;
        let disk = Self::lock(&self.disk, "disk manager")?;
        allocator.validate_bounds(disk.page_count())
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn simulation_allocated_pages(&self) -> StorageResult<Vec<PageId>> {
        let allocator = Self::lock(&self.allocator, "page allocator")?;
        let disk = Self::lock(&self.disk, "disk manager")?;
        Ok((1..disk.page_count())
            .filter(|&id| !PageAllocator::is_metadata(id) && allocator.is_allocated(id))
            .collect())
    }

    fn lock<'a, T>(mutex: &'a Mutex<T>, lock: &'static str) -> StorageResult<MutexGuard<'a, T>> {
        mutex.lock().map_err(|_poisoned| {
            StorageError::Internal(InternalError::SynchronizationPoisoned { lock })
        })
    }

    fn journal(&self) -> StorageResult<MutexGuard<'_, Journal>> {
        Self::lock(&self.journal, "storage journal")
    }

    pub(crate) fn new_page(
        &self,
        txn_id: TxnId,
        kind: PageInitKind,
    ) -> StorageResult<(PageId, Lsn)> {
        let mut journal = self.journal()?;
        let Journal { transactions, log } = &mut *journal;
        transactions.validate_transaction_write(txn_id)?;
        let mut allocator = Self::lock(&self.allocator, "page allocator")?;
        let mut disk = Self::lock(&self.disk, "disk manager")?;
        let page_id = allocator.candidate(&mut disk)?;
        let lsn = transactions.record_page_init(log, txn_id, page_id, kind)?;
        allocator.set_allocated(page_id, true, lsn);
        Ok((page_id, lsn))
    }

    pub(crate) fn dealloc_page(&self, txn_id: TxnId, page_id: PageId) -> StorageResult<()> {
        let mut journal = self.journal()?;
        let Journal { transactions, log } = &mut *journal;
        let allocator = Self::lock(&self.allocator, "page allocator")?;
        if PageAllocator::is_metadata(page_id)
            || !allocator.is_allocated(page_id)
            || transactions.page_pending_dealloc(page_id)
        {
            return Err(StorageError::Internal(InternalError::InvariantViolation(
                crate::error::InvariantViolation::InvalidPageDeallocation { page_id },
            )));
        }
        transactions.record_page_dealloc(log, txn_id, page_id)
    }

    pub(crate) fn page_is_live(&self, page_id: PageId) -> StorageResult<bool> {
        let journal = self.journal()?;
        let allocator = Self::lock(&self.allocator, "page allocator")?;
        Ok(!PageAllocator::is_metadata(page_id)
            && allocator.is_allocated(page_id)
            && !journal.transactions.page_pending_dealloc(page_id))
    }

    // Lock order: pager, journal, allocator, disk. Never enter the pager
    // while holding the journal, allocator, or disk guard.
    pub(crate) fn flush_allocations(&self) -> StorageResult<()> {
        let Journal { transactions, log } = &mut *self.journal()?;
        transactions.validate_can_append()?;
        let mut allocator = Self::lock(&self.allocator, "page allocator")?;
        let mut disk = Self::lock(&self.disk, "disk manager")?;
        allocator.flush(&mut disk, log)
    }

    pub(crate) fn read_page(
        &self,
        page_id: PageId,
        buf: &mut [u8; PAGE_SIZE],
    ) -> StorageResult<()> {
        Ok(Self::lock(&self.disk, "disk manager")?.read_page(page_id, buf)?)
    }

    pub(crate) fn write_page(&self, page_id: PageId, buf: &[u8; PAGE_SIZE]) -> StorageResult<()> {
        Ok(Self::lock(&self.disk, "disk manager")?.write_page(page_id, buf)?)
    }

    pub(crate) fn sync_database_file(&self) -> StorageResult<()> {
        Ok(Self::lock(&self.disk, "disk manager")?.sync()?)
    }

    pub(crate) fn flush_wal_through(&self, lsn: Lsn) -> StorageResult<()> {
        self.journal()?.log.flush_through(lsn)?;
        Ok(())
    }

    pub(crate) fn checkpoint<F>(&self, flush_cache: F) -> StorageResult<CheckpointOutcome>
    where
        F: FnOnce() -> StorageResult<Option<Lsn>>,
    {
        // Serialize the whole checkpoint, including cache flushing and WAL publication.
        let _checkpoint = Self::lock(&self.checkpoint, "checkpoint serialization")?;
        // Any write logged after this capture is at or above the horizon.
        // Earlier writes are already durable, still in the cache, or have a
        // pending CLR install. Capture the latter before scanning the cache.
        // Preserve all undo for transactions already alive independently.
        let (undo_from, mut redo_from) = {
            let Journal { transactions, log } = &mut *self.journal()?;
            let horizon = log.next_lsn()?;
            (
                transactions.oldest_begin_lsn().unwrap_or(horizon),
                transactions.oldest_pending_restore_lsn().unwrap_or(horizon),
            )
        };
        // No transaction/log latch is held while entering the page cache.
        let deferred = flush_cache()?;
        if let Some(oldest) = deferred {
            redo_from = redo_from.min(oldest);
        }
        let retain_from = undo_from.min(redo_from);
        self.flush_allocations()?;
        self.sync_database_file()?;
        // Publication serializes with WAL appends, not
        // transaction lifetimes. Never acquire cache latches in this section.
        if self.journal()?.log.reclaim_prefix(retain_from, redo_from)? == 0 && deferred.is_none() {
            Ok(CheckpointOutcome::Completed)
        } else {
            Ok(CheckpointOutcome::Partial)
        }
    }

    pub(crate) fn begin_transaction(&self) -> StorageResult<TxnId> {
        let mut journal = self.journal()?;
        let Journal { transactions, log } = &mut *journal;
        transactions.begin(log)
    }

    pub(crate) fn record_page_update(
        &self,
        txn_id: TxnId,
        page_id: PageId,
        before: &[u8; PAGE_SIZE],
        after: [u8; PAGE_SIZE],
        leaf_redo: Option<LeafOperation>,
        install: impl FnOnce(Lsn, [u8; PAGE_SIZE]),
    ) -> StorageResult<()> {
        let mut journal = self.journal()?;
        let Journal { transactions, log } = &mut *journal;
        let lsn =
            transactions.record_page_update(log, txn_id, page_id, before, &after, leaf_redo)?;
        // A checkpoint that captures this LSN must also see the dirty frame.
        install(lsn, after);
        Ok(())
    }

    pub(crate) fn record_transaction_failure(&self, txn_id: TxnId) -> StorageResult<()> {
        self.journal()?.transactions.record_failure(txn_id);
        Ok(())
    }

    pub(crate) fn validate_transaction_write(&self, txn_id: TxnId) -> StorageResult<()> {
        self.journal()?.transactions.validate_transaction_write(txn_id)
    }

    pub(crate) fn commit_transaction(&self, txn_id: TxnId) -> StorageResult<()> {
        self.finish_transaction(txn_id, Outcome::Commit)
    }

    pub(crate) fn finish_rollback(&self, txn_id: TxnId) -> StorageResult<()> {
        self.finish_transaction(txn_id, Outcome::Rollback)
    }

    fn finish_transaction(&self, txn_id: TxnId, outcome: Outcome) -> StorageResult<()> {
        let mut journal = self.journal()?;
        let Journal { transactions, log } = &mut *journal;
        let mut allocator = Self::lock(&self.allocator, "page allocator")?;
        let CompletedTransaction { lsn, allocation_states } =
            transactions.finish_outcome(log, txn_id, outcome)?;
        for (id, allocated) in allocation_states {
            allocator.set_allocated(id, allocated, lsn);
        }
        Ok(())
    }

    pub(crate) fn transaction_status(&self, id: TxnId) -> StorageResult<crate::TransactionStatus> {
        Ok(self.journal()?.transactions.status(id))
    }

    pub(crate) fn require_readable_transaction(&self, id: TxnId) -> StorageResult<()> {
        self.journal()?.transactions.require_readable(id)
    }

    pub(crate) fn validate_savepoint(&self, mark: TransactionSavepoint) -> StorageResult<()> {
        self.journal()?.transactions.validate_savepoint(mark)
    }

    pub(crate) fn mutation_boundary(&self, id: TxnId) -> StorageResult<TransactionSavepoint> {
        self.journal()?.transactions.mutation_boundary(id)
    }

    pub(crate) fn mark_failed_prefix(&self, mark: TransactionSavepoint) -> StorageResult<()> {
        self.journal()?.transactions.mark_failed_prefix(mark)
    }

    pub(crate) fn abandon_transaction(&self, id: TxnId) -> StorageResult<()> {
        self.journal()?.transactions.abandon(id);
        Ok(())
    }

    pub(crate) fn has_surviving_root(
        &self,
        txn_id: TxnId,
        incarnation: Lsn,
    ) -> StorageResult<bool> {
        self.journal()?.transactions.has_surviving_root(txn_id, incarnation)
    }

    pub(crate) fn begin_action(&self, txn_id: TxnId) -> StorageResult<ActionBoundary> {
        self.journal()?.transactions.begin_action(txn_id)
    }

    pub(crate) fn complete_action(
        &self,
        txn_id: TxnId,
        boundary: ActionBoundary,
        inverse: Option<LogicalUndo>,
    ) -> StorageResult<()> {
        let mut journal = self.journal()?;
        let Journal { transactions, log } = &mut *journal;
        transactions.complete_action(log, txn_id, boundary, inverse)
    }

    pub(crate) fn start_abort(&self, txn_id: TxnId) -> StorageResult<()> {
        self.journal()?.transactions.start_abort(txn_id)
    }

    pub(crate) fn loser_heads(&self) -> StorageResult<std::collections::BinaryHeap<(Lsn, TxnId)>> {
        Ok(self.journal()?.transactions.loser_heads())
    }

    pub(crate) fn undo_head(&self, txn_id: TxnId) -> StorageResult<Lsn> {
        self.journal()?.transactions.undo_head(txn_id)
    }

    pub(crate) fn prepare_undo(
        &self,
        txn_id: TxnId,
        savepoint: Option<TransactionSavepoint>,
    ) -> StorageResult<UndoStep> {
        let mut journal = self.journal()?;
        let Journal { transactions, log } = &mut *journal;
        transactions.prepare_undo(log, txn_id, savepoint)
    }

    pub(crate) fn finish_page_undo(&self, txn_id: TxnId) -> StorageResult<()> {
        self.journal()?.transactions.finish_page_undo(txn_id)
    }

    pub(crate) fn finish_logical_undo(
        &self,
        txn_id: TxnId,
        boundary: ActionBoundary,
        completed: bool,
    ) -> StorageResult<()> {
        let mut journal = self.journal()?;
        let Journal { transactions, log } = &mut *journal;
        transactions.finish_logical_undo(log, txn_id, boundary, completed)
    }

    pub(crate) fn flush_transaction_wal(&self, txn_id: TxnId) -> StorageResult<()> {
        let mut journal = self.journal()?;
        let lsn = journal.transactions.wal_head(txn_id)?;
        Ok(journal.log.flush_through(lsn)?)
    }
}
