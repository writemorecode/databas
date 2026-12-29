//! Shared journal, allocator, and protected page file.

use super::lease::{Lease, Owner};
use std::collections::HashMap;
use std::sync::{
    Arc, Mutex, MutexGuard,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::{
    Lsn, PageId, TxnId,
    disk_manager::PageFile,
    error::{InternalError, InvariantViolation, StorageError, StorageResult},
    log_manager::LogManager,
    page_allocator::{Allocation, PageAllocator},
    page_recovery::PageInitKind,
    transaction_manager::{CompletedTransaction, Outcome, TransactionManager},
};

pub type Transactions<'a> = MutexGuard<'a, TransactionManager>;

/// A short atomic append/install section. Never wait for the writer while
/// holding the transaction latch. Reads don't need writer admission.
pub struct Journal<'a> {
    pub transactions: Transactions<'a>,
    pub log: Lease<'a, LogManager>,
}

/// Serializes a complete operation, including traversal and overflow I/O. If
/// an edit or inverse fails partway, only its owner's undo may use the tree
/// until compensation finishes. Never wait here with a pager or journal guard.
#[derive(Default)]
pub struct TreeLatch {
    gate: RwLock<Option<TxnId>>,
    poisoned: AtomicBool,
}

// Tokio locks do not poison on panic. Preserve the old write latch's
// fail-closed behavior even if a statement catches an application panic.
pub struct TreeWrite<'a> {
    latch: &'a TreeLatch,
    guard: RwLockWriteGuard<'a, Option<TxnId>>,
}
impl std::ops::Deref for TreeWrite<'_> {
    type Target = Option<TxnId>;
    fn deref(&self) -> &Self::Target {
        &self.guard
    }
}
impl std::ops::DerefMut for TreeWrite<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.guard
    }
}
impl Drop for TreeWrite<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.latch.poisoned.store(true, Ordering::Release);
        }
    }
}

impl TreeLatch {
    fn check(&self) -> StorageResult<()> {
        if self.poisoned.load(Ordering::Acquire) {
            return Err(StorageError::Internal(InternalError::SynchronizationPoisoned {
                lock: "tree operation",
            }));
        }
        Ok(())
    }

    fn unfinished(txn_id: TxnId) -> StorageError {
        StorageError::Internal(InternalError::InvariantViolation(
            InvariantViolation::UnfinishedTreeAction { txn_id },
        ))
    }

    pub async fn read(&self) -> StorageResult<RwLockReadGuard<'_, Option<TxnId>>> {
        let guard = self.gate.read().await;
        self.check()?;
        if let Some(owner) = *guard {
            return Err(Self::unfinished(owner));
        }
        Ok(guard)
    }

    pub async fn write(&self, undo: Option<TxnId>) -> StorageResult<TreeWrite<'_>> {
        let guard = self.gate.write().await;
        self.check()?;
        if let Some(owner) = *guard
            && Some(owner) != undo
        {
            return Err(Self::unfinished(owner));
        }
        Ok(TreeWrite { latch: self, guard })
    }
}

// Operation ownership, in order: tree, cache transition, WAL writer, allocator,
// page writer. Only these asynchronous leases can span I/O. Physical
// metadata/frame latches are innermost and never span lease acquisition.
pub struct Shared {
    pub checkpoint: Owner<()>,
    trees: Mutex<HashMap<PageId, Arc<TreeLatch>>>,
    disk: Owner<PageFile>,
    writer: Owner<LogManager>,
    transactions: Mutex<TransactionManager>,
    allocator: Owner<PageAllocator>,
}

impl Shared {
    pub fn new(
        disk: PageFile,
        allocator: PageAllocator,
        transactions: TransactionManager,
        log: LogManager,
    ) -> Self {
        Self {
            checkpoint: Owner::new((), "checkpoint"),
            trees: Mutex::default(),
            disk: Owner::new(disk, "page file"),
            writer: Owner::new(log, "WAL writer"),
            transactions: Mutex::new(transactions),
            allocator: Owner::new(allocator, "allocator"),
        }
    }

    pub fn tree_latch(&self, root: PageId) -> StorageResult<Arc<TreeLatch>> {
        Ok(Arc::clone(lock(&self.trees, "tree registry")?.entry(root).or_default()))
    }

    pub async fn disk(&self) -> StorageResult<Lease<'_, PageFile>> {
        self.disk.acquire().await
    }

    async fn allocator(&self) -> StorageResult<Lease<'_, PageAllocator>> {
        self.allocator.acquire().await
    }

    pub fn transactions(&self) -> StorageResult<Transactions<'_>> {
        lock(&self.transactions, "transaction state")
    }

    pub async fn writer(&self) -> StorageResult<Lease<'_, LogManager>> {
        let mut writer = self.writer.acquire().await?;
        writer.spill_if_full().await?;
        Ok(writer)
    }

    pub async fn journal(&self) -> StorageResult<Journal<'_>> {
        let log = self.writer().await?;
        Ok(Journal { transactions: self.transactions()?, log })
    }

    pub async fn validate_allocation_bounds(&self) -> StorageResult<()> {
        let allocator = self.allocator().await?;
        let disk = self.disk().await?;
        allocator.validate_bounds(disk.page_count())
    }

    pub async fn new_page(
        &self,
        txn_id: TxnId,
        kind: PageInitKind,
    ) -> StorageResult<(PageId, Lsn)> {
        let mut writer = self.writer().await?;
        self.transactions()?.validate_transaction_write(txn_id)?;
        let mut allocator = self.allocator().await?;
        let mut disk = self.disk().await?;
        let page_id = allocator.candidate(&mut disk).await?;
        let lsn = self.transactions()?.record_page_init(&mut writer, txn_id, page_id, kind)?;
        allocator.set_allocation(page_id, Allocation::Reserved, lsn);
        Ok((page_id, lsn))
    }

    pub async fn dealloc_page(&self, txn_id: TxnId, page_id: PageId) -> StorageResult<()> {
        let mut log = self.writer().await?;
        let allocator = self.allocator().await?;
        let mut transactions = self.transactions()?;
        if PageAllocator::is_metadata(page_id)
            || !allocator.is_allocated(page_id)
            || transactions.page_pending_dealloc(page_id)
        {
            return Err(StorageError::Internal(InternalError::InvariantViolation(
                InvariantViolation::InvalidPageDeallocation { page_id },
            )));
        }
        transactions.record_page_dealloc(&mut log, txn_id, page_id)
    }

    pub async fn page_is_live(&self, page_id: PageId) -> StorageResult<bool> {
        let allocator = self.allocator().await?;
        let transactions = self.transactions()?;
        transactions.require_open()?;
        Ok(!PageAllocator::is_metadata(page_id)
            && allocator.is_allocated(page_id)
            && !transactions.page_pending_dealloc(page_id))
    }

    // Lock order: pager, journal, allocator, disk. Never enter the pager
    // while holding the journal, allocator, or disk guard.
    pub async fn flush_allocations(&self) -> StorageResult<()> {
        let mut log = self.writer().await?;
        self.transactions()?.validate_can_append()?;
        let mut allocator = self.allocator().await?;
        let mut disk = self.disk().await?;
        allocator.flush(&mut disk, &mut log).await
    }

    pub async fn finish(&self, txn_id: TxnId, outcome: Outcome) -> StorageResult<()> {
        // Keep only append ordering across the durability barrier. Readers
        // can still inspect live pages and other transactions. Later
        // appenders cannot overtake the allocation changes of this outcome.
        let mut log = self.writer().await?;
        let lsn = self.transactions()?.prepare_outcome(&mut log, txn_id, outcome)?;
        log.flush_through(lsn).await?;
        let mut allocator = self.allocator().await?;
        let CompletedTransaction { lsn, pending_frees } =
            self.transactions()?.complete_outcome(&log, txn_id)?;
        for id in pending_frees {
            allocator.set_allocation(id, Allocation::Free, lsn);
        }
        Ok(())
    }
}

pub fn lock<'a, T>(mutex: &'a Mutex<T>, lock: &'static str) -> StorageResult<MutexGuard<'a, T>> {
    mutex.lock().map_err(|_poisoned| {
        StorageError::Internal(InternalError::SynchronizationPoisoned { lock })
    })
}
