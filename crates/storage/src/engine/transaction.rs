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
    shared::{Journal, Shared},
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
pub struct Transaction {
    storage: Storage,
    id: TxnId,
    cleanup_on_drop: bool,
    _exclusive: PhantomData<Cell<()>>,
}

impl Transaction {
    pub(super) fn begin(storage: Storage) -> StorageResult<Self> {
        let id = {
            let Journal { transactions, log } = &mut *storage.page_cache.shared().journal()?;
            transactions.begin(log)?
        };
        Ok(Self { storage, id, cleanup_on_drop: true, _exclusive: PhantomData })
    }

    pub fn id(&self) -> TxnId {
        self.id
    }

    pub fn status(&self) -> StorageResult<TransactionStatus> {
        Ok(self.journal()?.transactions.status(self.id))
    }

    pub fn tree(&self, root: TreeId) -> StorageResult<Tree<'_>> {
        self.journal()?.transactions.require_readable(self.id)?;
        self.storage.tree(root)
    }

    pub fn create_tree(&self) -> StorageResult<TreeId> {
        let boundary = self.journal()?.transactions.mutation_boundary(self.id)?;
        self.mutate(boundary, || {
            initialize_empty_root(&self.storage.page_cache, self.id)?.try_into()
        })
    }

    /// The caller holds exclusive logical access and removes external root
    /// references in this transaction.
    pub fn destroy_tree(&self, root: TreeId) -> StorageResult<()> {
        self.edit(root, || destroy_tree(&self.storage.page_cache, self.id, root.into()))
    }

    pub fn insert(&self, root: TreeId, key: &[u8], value: &[u8]) -> StorageResult<()> {
        self.edit(root, || {
            TreeWriter::new(self.storage.page_cache.clone(), root.into(), self.id)?
                .insert(key, value)
        })
    }

    pub fn update(&self, root: TreeId, key: &[u8], value: &[u8]) -> StorageResult<()> {
        self.edit(root, || {
            TreeWriter::new(self.storage.page_cache.clone(), root.into(), self.id)?
                .update(key, value)
        })
    }

    pub fn delete(&self, root: TreeId, key: &[u8]) -> StorageResult<()> {
        self.edit(root, || {
            TreeWriter::new(self.storage.page_cache.clone(), root.into(), self.id)?.delete(key)
        })
    }

    pub fn savepoint(&self) -> StorageResult<Savepoint> {
        let mark = self.journal()?.transactions.mutation_boundary(self.id)?;
        Ok(Savepoint { owner: Arc::downgrade(self.storage.page_cache.shared()), mark })
    }

    pub fn rollback_to(&mut self, mark: &Savepoint) -> StorageResult<()> {
        if mark.mark.txn_id != self.id
            || !Weak::ptr_eq(&mark.owner, &Arc::downgrade(self.storage.page_cache.shared()))
        {
            return Err(StorageError::Internal(InternalError::InvariantViolation(
                InvariantViolation::ForeignSavepoint { txn_id: self.id },
            )));
        }
        crate::transaction_manager::rollback_to_savepoint(&self.storage.page_cache, mark.mark)
    }

    pub fn commit(&mut self) -> StorageResult<()> {
        self.storage
            .page_cache
            .shared()
            .finish(self.id, crate::transaction_manager::Outcome::Commit)
    }

    pub fn rollback(&mut self) -> StorageResult<()> {
        crate::transaction_manager::rollback_transaction(&self.storage.page_cache, self.id)
    }

    /// Finish an outstanding outcome, or roll back unfinished work. A cleanup
    /// failure requires reopening the database.
    pub fn close(&mut self) -> StorageResult<()> {
        if !self.cleanup_on_drop {
            return match self.status()? {
                TransactionStatus::Closed => Ok(()),
                _ => Err(StorageError::Internal(InternalError::InvariantViolation(
                    InvariantViolation::UncertainTransactionOutcome { txn_id: self.id },
                ))),
            };
        }
        self.cleanup_on_drop = false;
        let result = match self.status() {
            Ok(TransactionStatus::Closed) => Ok(()),
            Ok(TransactionStatus::CommitPending) => self.commit(),
            Ok(_) => self.rollback(),
            Err(error) => Err(error),
        };
        if result.is_err()
            && let Ok(mut journal) = self.journal()
        {
            journal.transactions.abandon(self.id);
        }
        result
    }

    fn journal(&self) -> StorageResult<std::sync::MutexGuard<'_, Journal>> {
        self.storage.page_cache.shared().journal()
    }

    fn edit(&self, root: TreeId, work: impl FnOnce() -> StorageResult<()>) -> StorageResult<()> {
        let shared = self.storage.page_cache.shared();
        let latch = shared.tree_latch(root.into())?;
        let mut guard = latch.write(None)?;
        let boundary = self.journal()?.transactions.mutation_boundary(self.id)?;
        let result = self.mutate(boundary, work);
        if result.is_err() && self.journal()?.transactions.interrupt_tree(self.id, root.into())? {
            *guard = Some(self.id);
        }
        result
    }

    fn mutate<T>(
        &self,
        boundary: TransactionSavepoint,
        work: impl FnOnce() -> StorageResult<T>,
    ) -> StorageResult<T> {
        work().inspect_err(|_| {
            if let Ok(mut journal) = self.journal() {
                let _ = journal.transactions.mark_failed_prefix(boundary);
            }
        })
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if self.cleanup_on_drop {
            let _ = self.close();
        }
    }
}
