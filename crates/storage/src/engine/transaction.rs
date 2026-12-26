use std::{
    cell::Cell,
    marker::PhantomData,
    sync::{Arc, Weak},
};

use crate::{
    Tree, TreeId, TxnId,
    btree::{TreeWriter, destroy_tree, initialize_empty_root},
    error::{InternalError, InvariantViolation, StorageError, StorageResult},
    transaction_manager::TransactionSavepoint,
};

use super::{
    Storage,
    shared::{Journal, Shared, Transactions},
};

/// A savepoint belongs to one transaction and one surviving undo prefix.
#[derive(Clone, Debug)]
pub struct Savepoint {
    owner: Weak<Shared>,
    mark: TransactionSavepoint,
}

/// The outcome or work state of a physical transaction.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TransactionStatus {
    Active,
    RollbackOnly,
    CommitPending,
    RollbackPending,
    Closed,
}

/// Owns a physical transaction. A shared statement borrow supports reading and
/// editing together. Outcome operations require an exclusive borrow.
/// Always await commit, rollback or close. Dropping an unfinished transaction
/// requires reopening the database for WAL recovery.
pub struct Transaction {
    storage: Storage,
    id: TxnId,
    can_close: bool,
    _exclusive: PhantomData<Cell<()>>,
}

impl Transaction {
    pub(super) async fn begin(storage: Storage) -> StorageResult<Self> {
        let id = {
            let Journal { transactions, log } = &mut storage.page_cache.shared().journal().await?;
            transactions.begin(log)?
        };
        Ok(Self { storage, id, can_close: true, _exclusive: PhantomData })
    }

    pub fn id(&self) -> TxnId {
        self.id
    }

    pub fn status(&self) -> StorageResult<TransactionStatus> {
        Ok(self.transactions()?.status(self.id))
    }

    pub async fn tree(&self, root: TreeId) -> StorageResult<Tree<'_>> {
        self.transactions()?.require_readable(self.id)?;
        self.storage.tree(root).await
    }

    pub async fn create_tree(&self) -> StorageResult<TreeId> {
        let boundary = self.mutation_boundary().await?;
        self.mutate(boundary, async || {
            initialize_empty_root(&self.storage.page_cache, self.id).await?.try_into()
        })
        .await
    }

    /// The caller holds exclusive logical access and removes external root
    /// references in this transaction.
    pub async fn destroy_tree(&self, root: TreeId) -> StorageResult<()> {
        self.edit(root, async || destroy_tree(&self.storage.page_cache, self.id, root.into()).await)
            .await
    }

    pub async fn insert(&self, root: TreeId, key: &[u8], value: &[u8]) -> StorageResult<()> {
        self.edit(root, async || {
            TreeWriter::new(self.storage.page_cache.clone(), root.into(), self.id)?
                .insert(key, value)
                .await
        })
        .await
    }

    pub async fn update(&self, root: TreeId, key: &[u8], value: &[u8]) -> StorageResult<()> {
        self.edit(root, async || {
            TreeWriter::new(self.storage.page_cache.clone(), root.into(), self.id)?
                .update(key, value)
                .await
        })
        .await
    }

    pub async fn delete(&self, root: TreeId, key: &[u8]) -> StorageResult<()> {
        self.edit(root, async || {
            TreeWriter::new(self.storage.page_cache.clone(), root.into(), self.id)?
                .delete(key)
                .await
        })
        .await
    }

    pub async fn savepoint(&self) -> StorageResult<Savepoint> {
        let mark = self.mutation_boundary().await?;
        Ok(Savepoint { owner: Arc::downgrade(self.storage.page_cache.shared()), mark })
    }

    pub async fn rollback_to(&mut self, mark: &Savepoint) -> StorageResult<()> {
        if mark.mark.txn_id != self.id
            || !Weak::ptr_eq(&mark.owner, &Arc::downgrade(self.storage.page_cache.shared()))
        {
            return Err(StorageError::Internal(InternalError::InvariantViolation(
                InvariantViolation::ForeignSavepoint { txn_id: self.id },
            )));
        }
        self.protect(crate::transaction_manager::rollback_to_savepoint(
            &self.storage.page_cache,
            mark.mark,
        ))
        .await
    }

    pub async fn commit(&mut self) -> StorageResult<()> {
        self.storage
            .page_cache
            .shared()
            .finish(self.id, crate::transaction_manager::Outcome::Commit)
            .await
    }

    pub async fn rollback(&mut self) -> StorageResult<()> {
        self.protect(crate::transaction_manager::rollback_transaction(
            &self.storage.page_cache,
            self.id,
        ))
        .await
    }

    /// Finish an outstanding outcome, or roll back unfinished work. A cleanup
    /// failure requires reopening the database.
    pub async fn close(&mut self) -> StorageResult<()> {
        if !self.can_close {
            return match self.status()? {
                TransactionStatus::Closed => Ok(()),
                _ => Err(StorageError::Internal(InternalError::InvariantViolation(
                    InvariantViolation::UncertainTransactionOutcome { txn_id: self.id },
                ))),
            };
        }
        self.can_close = false;
        let result = match self.status() {
            Ok(TransactionStatus::Closed) => Ok(()),
            Ok(TransactionStatus::CommitPending) => self.commit().await,
            Ok(_) => self.rollback().await,
            Err(error) => Err(error),
        };
        if result.is_err()
            && let Ok(mut transactions) = self.transactions()
        {
            transactions.abandon(self.id);
        }
        result
    }

    // A mutation boundary validates append eligibility and therefore has to
    // queue behind pending outcomes, unlike ordinary reads and status checks.
    async fn mutation_boundary(&self) -> StorageResult<TransactionSavepoint> {
        self.storage.page_cache.shared().journal().await?.transactions.mutation_boundary(self.id)
    }

    fn transactions(&self) -> StorageResult<Transactions<'_>> {
        self.storage.page_cache.shared().transactions()
    }

    async fn edit(
        &self,
        root: TreeId,
        work: impl AsyncFnOnce() -> StorageResult<()>,
    ) -> StorageResult<()> {
        let shared = self.storage.page_cache.shared();
        let latch = shared.tree_latch(root.into())?;
        let mut guard = latch.write(None).await?;
        let boundary = self.mutation_boundary().await?;
        let result = self.mutate(boundary, work).await;
        if result.is_err() && self.transactions()?.interrupt_tree(self.id, root.into())? {
            *guard = Some(self.id);
        }
        result
    }

    // An interrupted physical edit or inverse may not yet have recorded its
    // action boundary. Only restart can safely resolve the prefix. Commit is
    // different: its pending LSN is recorded before the durability wait.
    async fn protect<T>(&self, work: impl Future<Output = T>) -> T {
        crate::cancellation::on_cancel(work, || self.abandon()).await
    }

    fn abandon(&self) {
        if let Ok(mut transactions) = self.transactions() {
            transactions.abandon(self.id);
        }
    }

    async fn mutate<T>(
        &self,
        boundary: TransactionSavepoint,
        work: impl AsyncFnOnce() -> StorageResult<T>,
    ) -> StorageResult<T> {
        self.protect(work()).await.inspect_err(|_| {
            if let Ok(mut transactions) = self.transactions() {
                let _ = transactions.mark_failed_prefix(boundary);
            }
        })
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        // Drop cannot perform asynchronous undo. Never silently release a
        // live transaction's logical ownership or report it committed.
        self.abandon();
    }
}
