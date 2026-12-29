use std::path::Path;

use crate::catalog::Catalog;
use crate::lock_manager::LockManager;
use crate::row_ids::RowIds;
use crate::storage::Storage;
use crate::{
    ActiveTransaction, CheckpointOutcome, IndexSchema, LockMode, RelationalError, RelationalResult,
    Statement, TableId, TableLockStats, TableSchema,
};

/// Open handle for one database file.
pub struct Database {
    pub(crate) storage: Storage,
    pub(crate) locks: LockManager,
    pub(crate) row_ids: RowIds,
}

/// Whether a unit of work requires exclusive catalog access.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StatementTransactionMode {
    Ordinary,
    Ddl,
}

impl Database {
    /// Creates a database. Fails if the file already exists.
    pub async fn create(path: impl AsRef<Path>) -> RelationalResult<Self> {
        Self::from_storage(Storage::create(path).await?).await
    }

    /// Creates an isolated, volatile database with no files on disk.
    pub async fn in_memory() -> RelationalResult<Self> {
        Self::from_storage(Storage::in_memory().await?).await
    }

    /// Recovers and opens an existing database.
    pub async fn open(path: impl AsRef<Path>) -> RelationalResult<Self> {
        Self::from_storage(Storage::open(path).await?).await
    }

    /// Opens an existing database or creates one at a new path.
    pub async fn open_or_create(path: impl AsRef<Path>) -> RelationalResult<Self> {
        Self::from_storage(Storage::open_or_create(path).await?).await
    }

    /// Initialize the catalog over a configured storage device.
    pub async fn from_storage(storage: Storage) -> RelationalResult<Self> {
        Catalog::initialize(&storage).await?;
        Ok(Self { storage, locks: LockManager::default(), row_ids: RowIds::default() })
    }

    /// Flushes dirty pages. An active page pin can prevent a consistent flush.
    pub async fn flush(&self) -> RelationalResult<()> {
        Ok(self.storage.flush().await?)
    }

    /// Flushes pages and reclaims a safe WAL prefix while transactions continue.
    /// Busy pages are deferred, and active transactions retain undo history.
    pub async fn checkpoint(&self) -> RelationalResult<CheckpointOutcome> {
        Ok(self.storage.checkpoint().await?)
    }

    /// Permanently disables new lock requests and wakes pending waits.
    pub fn stop(&self) -> RelationalResult<()> {
        Ok(self.locks.stop()?)
    }

    /// Snapshot across all transactions, including tasks sharing a thread.
    pub fn has_lock_waiters(&self) -> RelationalResult<bool> {
        Ok(self.locks.has_waiters()?)
    }

    /// Snapshot of whether this thread is queued for a logical lock on this database.
    pub fn is_waiting_for_lock(&self, thread: std::thread::ThreadId) -> RelationalResult<bool> {
        Ok(self.locks.is_waiting(thread)?)
    }

    /// Enables logical lock wait instrumentation for this handle, clearing any previous totals.
    /// Requests already waiting are not sampled in the new interval.
    pub fn start_table_lock_stats(&self) -> RelationalResult<()> {
        Ok(self.locks.start_stats()?)
    }

    /// Disables instrumentation and returns totals since the last start, ordered by
    /// table ID, resource kind, requested mode, and fresh before upgrade. Only completed waits
    /// and immediate deadlock rejections are counted, not uncontended acquisitions,
    /// canceled requests, or requests still waiting when this is called.
    pub fn take_table_lock_stats(&self) -> RelationalResult<Vec<TableLockStats>> {
        Ok(self.locks.take_stats()?)
    }

    /// Reads catalog metadata for planning without acquiring a table lock.
    /// Use the statement's lookup methods for a catalog stable under DDL.
    pub async fn table_schema_by_name(&self, name: &str) -> RelationalResult<TableSchema> {
        Ok(Catalog::new(&self.storage).table(name).await?.schema)
    }

    /// Returns secondary indexes for a table ID in catalog order.
    pub async fn index_schemas_for_table(
        &self,
        table: &TableSchema,
    ) -> RelationalResult<Vec<IndexSchema>> {
        Ok(Catalog::new(&self.storage)
            .table_indexes(table.table_id)
            .await?
            .into_iter()
            .map(|index| index.schema)
            .collect())
    }

    /// Begins a transaction whose locks survive until commit or full rollback.
    /// DDL admission fails while any other transaction is active.
    pub async fn begin(
        &self,
        mode: StatementTransactionMode,
    ) -> RelationalResult<ActiveTransaction<'_>> {
        let mut transaction = self.storage.begin().await?;
        if let Err(error) =
            self.locks.begin(transaction.id(), mode == StatementTransactionMode::Ddl)
        {
            transaction.rollback().await?;
            return Err(error.into());
        }
        Ok(ActiveTransaction::new(self, transaction))
    }

    /// Executes and commits a single statement. Errors roll back the transaction;
    /// a cleanup failure is returned in preference to the original error.
    pub async fn transact<T, E: From<RelationalError>>(
        &self,
        mode: StatementTransactionMode,
        tables: &[(TableId, LockMode)],
        work: impl AsyncFnOnce(&mut Statement<'_>) -> Result<T, E>,
    ) -> Result<T, E> {
        let mut transaction = self.begin(mode).await?;
        let result = async {
            let output = transaction.statement(mode, tables, work).await?;
            transaction.commit().await?;
            Ok(output)
        }
        .await;
        if result.is_err() {
            transaction.close().await?;
        }
        result
    }
}
