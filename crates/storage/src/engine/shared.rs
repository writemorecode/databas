//! Shared journal, allocator, and protected page file.

use std::sync::{Mutex, MutexGuard};

use crate::{
    Lsn, PageId, TxnId,
    disk_manager::PageFile,
    error::{InternalError, InvariantViolation, StorageError, StorageResult},
    log_manager::LogManager,
    page_allocator::{Allocation, PageAllocator},
    page_recovery::PageInitKind,
    transaction_manager::{CompletedTransaction, Outcome, TransactionManager},
};

pub struct Journal {
    pub transactions: TransactionManager,
    pub log: LogManager,
}

// Callers acquire pager latches first, then journal, allocator and disk.
pub struct Shared {
    pub checkpoint: Mutex<()>,
    disk: Mutex<PageFile>,
    journal: Mutex<Journal>,
    allocator: Mutex<PageAllocator>,
}

impl Shared {
    pub fn new(
        disk: PageFile,
        allocator: PageAllocator,
        transactions: TransactionManager,
        log: LogManager,
    ) -> Self {
        Self {
            checkpoint: Mutex::new(()),
            disk: Mutex::new(disk),
            journal: Mutex::new(Journal { log, transactions }),
            allocator: Mutex::new(allocator),
        }
    }

    pub fn disk(&self) -> StorageResult<MutexGuard<'_, PageFile>> {
        lock(&self.disk, "page file")
    }

    fn allocator(&self) -> StorageResult<MutexGuard<'_, PageAllocator>> {
        lock(&self.allocator, "page allocator")
    }

    pub fn journal(&self) -> StorageResult<MutexGuard<'_, Journal>> {
        lock(&self.journal, "storage journal")
    }

    pub fn validate_allocation_bounds(&self) -> StorageResult<()> {
        let allocator = self.allocator()?;
        let disk = self.disk()?;
        allocator.validate_bounds(disk.page_count())
    }

    #[cfg(feature = "simulation")]
    pub fn simulation_allocated_pages(&self) -> StorageResult<Vec<PageId>> {
        let allocator = self.allocator()?;
        let disk = self.disk()?;
        Ok((1..disk.page_count())
            .filter(|&id| !PageAllocator::is_metadata(id) && allocator.is_allocated(id))
            .collect())
    }

    pub fn new_page(&self, txn_id: TxnId, kind: PageInitKind) -> StorageResult<(PageId, Lsn)> {
        let mut journal = self.journal()?;
        let Journal { transactions, log } = &mut *journal;
        transactions.validate_transaction_write(txn_id)?;
        let mut allocator = self.allocator()?;
        let mut disk = self.disk()?;
        let page_id = allocator.candidate(&mut disk)?;
        let lsn = transactions.record_page_init(log, txn_id, page_id, kind)?;
        allocator.set_allocation(page_id, Allocation::Reserved, lsn);
        Ok((page_id, lsn))
    }

    pub fn dealloc_page(&self, txn_id: TxnId, page_id: PageId) -> StorageResult<()> {
        let mut journal = self.journal()?;
        let Journal { transactions, log } = &mut *journal;
        let allocator = self.allocator()?;
        if PageAllocator::is_metadata(page_id)
            || !allocator.is_allocated(page_id)
            || transactions.page_pending_dealloc(page_id)
        {
            return Err(StorageError::Internal(InternalError::InvariantViolation(
                InvariantViolation::InvalidPageDeallocation { page_id },
            )));
        }
        transactions.record_page_dealloc(log, txn_id, page_id)
    }

    pub fn page_is_live(&self, page_id: PageId) -> StorageResult<bool> {
        let journal = self.journal()?;
        journal.transactions.require_open()?;
        let allocator = self.allocator()?;
        Ok(!PageAllocator::is_metadata(page_id)
            && allocator.is_allocated(page_id)
            && !journal.transactions.page_pending_dealloc(page_id))
    }

    // Lock order: pager, journal, allocator, disk. Never enter the pager
    // while holding the journal, allocator, or disk guard.
    pub fn flush_allocations(&self) -> StorageResult<()> {
        let Journal { transactions, log } = &mut *self.journal()?;
        transactions.validate_can_append()?;
        let mut allocator = self.allocator()?;
        let mut disk = self.disk()?;
        allocator.flush(&mut disk, log)
    }

    pub fn finish(&self, txn_id: TxnId, outcome: Outcome) -> StorageResult<()> {
        let mut journal = self.journal()?;
        let Journal { transactions, log } = &mut *journal;
        let mut allocator = self.allocator()?;
        let CompletedTransaction { lsn, allocation_states } =
            transactions.finish_outcome(log, txn_id, outcome)?;
        for (id, allocated) in allocation_states {
            allocator.set_allocation(id, allocated, lsn);
        }
        Ok(())
    }
}

pub fn lock<'a, T>(mutex: &'a Mutex<T>, lock: &'static str) -> StorageResult<MutexGuard<'a, T>> {
    mutex.lock().map_err(|_poisoned| {
        StorageError::Internal(InternalError::SynchronizationPoisoned { lock })
    })
}
