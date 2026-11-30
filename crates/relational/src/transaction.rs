//! Transaction lifetime, statement atomicity, and lock admission.

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use crate::error::{InternalError, InvariantViolation};
use crate::storage::{TransactionSavepoint, error::StorageResult};
use crate::{
    Database, LockMode, RelationalError, RelationalResult, Statement, StatementTransactionMode,
    TableId, TxnId,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Active,
    RollbackOnly,
    Closed,
}

/// Owns physical transaction state and table locks. Drop attempts rollback;
/// use [`Self::close`] to observe cleanup failures.
pub struct ActiveTransaction<'db> {
    database: &'db Database,
    id: TxnId,
    state: State,
}

impl<'db> ActiveTransaction<'db> {
    pub(crate) fn new(database: &'db Database, id: TxnId) -> Self {
        Self { database, id, state: State::Active }
    }

    /// Returns the database handle that owns this transaction.
    pub fn database(&self) -> &'db Database {
        self.database
    }

    pub fn id(&self) -> TxnId {
        self.id
    }

    pub fn is_active(&self) -> bool {
        self.state != State::Closed
    }

    /// Runs atomic work inside this transaction. Propagate operation errors from
    /// the callback: an error or unwinding panic restores its savepoint. Failed
    /// restoration requires full rollback.
    ///
    /// Declare the tables and modes an ordinary statement will access. Duplicate
    /// requests use the strongest mode, and locks are acquired in table ID order.
    /// DDL requires the transaction to be alone and grants access to all tables
    /// (system catalogs remain read-only). Its admission failure leaves active
    /// work intact; table-lock acquisition failure aborts the transaction.
    /// Locks and the DDL gate are held through commit or full rollback.
    ///
    /// Owned rows may leave the callback, but live scans cannot:
    /// ```compile_fail
    /// use databas_relational::{ActiveTransaction, RelationalResult, ScanDirection,
    ///     StatementTransactionMode as Mode, LockMode, TableSchema};
    /// fn read(tx: &mut ActiveTransaction<'_>, table: &TableSchema) -> RelationalResult<()> {
    ///     let scan = tx.statement(Mode::Ordinary, &[(table.table_id.into(), LockMode::Shared)],
    ///         |statement| statement.table_scan(table, Default::default(), ScanDirection::Forward))?;
    ///     tx.commit()?;
    ///     for row in scan { row?; }
    ///     Ok(())
    /// }
    /// ```
    pub fn statement<T, E: From<RelationalError>>(
        &mut self,
        mode: StatementTransactionMode,
        tables: &[(TableId, LockMode)],
        work: impl FnOnce(&mut Statement<'_>) -> Result<T, E>,
    ) -> Result<T, E> {
        self.require_usable()?;
        let ddl = mode == StatementTransactionMode::Ddl;
        if ddl {
            self.database.locks.acquire_ddl(self.id).map_err(RelationalError::from)?;
        }
        let mut access = BTreeMap::<_, LockMode>::new();
        for &(table, mode) in tables {
            access.entry(table).and_modify(|held| *held = (*held).max(mode)).or_insert(mode);
        }
        for (&table, &mode) in &access {
            if let Err(error) = self.database.locks.acquire(self.id, table, mode) {
                self.rollback()?;
                return Err(RelationalError::from(error).into());
            }
        }
        let storage = &self.database.storage;
        let savepoint = storage.statement_savepoint(self.id).map_err(RelationalError::from)?;
        let result = {
            let mut statement = Statement::new(storage, self.id, ddl, access);
            catch_unwind(AssertUnwindSafe(|| work(&mut statement)))
        };
        match result {
            Ok(Ok(output))
                if !storage.transaction_is_poisoned(self.id).map_err(RelationalError::from)? =>
            {
                Ok(output)
            }
            Ok(result) => {
                self.restore(savepoint)?;
                result.and_then(|_| Err(self.poisoned().into()))
            }
            Err(panic) => {
                let _ = self.restore(savepoint);
                resume_unwind(panic);
            }
        }
    }

    fn restore(&mut self, savepoint: TransactionSavepoint) -> RelationalResult<()> {
        self.database
            .storage
            .rollback_to_savepoint(savepoint)
            .map_err(Into::into)
            .inspect_err(|_| self.state = State::RollbackOnly)
    }

    fn require_usable(&self) -> RelationalResult<()> {
        match self.state {
            State::Active => Ok(()),
            State::RollbackOnly => Err(self.poisoned()),
            State::Closed => Err(inactive()),
        }
    }

    fn poisoned(&self) -> RelationalError {
        RelationalError::Internal(InternalError::InvariantViolation(
            InvariantViolation::TransactionPoisoned { txn_id: self.id },
        ))
    }

    pub fn commit(&mut self) -> RelationalResult<()> {
        self.require_usable()?;
        self.complete(self.database.storage.commit_transaction(self.id))
    }

    pub fn rollback(&mut self) -> RelationalResult<()> {
        if !self.is_active() {
            return Err(inactive());
        }
        self.state = State::RollbackOnly;
        self.complete(self.database.storage.rollback_transaction(self.id))
    }

    fn complete(&mut self, result: StorageResult<()>) -> RelationalResult<()> {
        if result.is_ok() || !self.database.storage.transaction_is_active(self.id)? {
            self.state = State::Closed;
            // Only release relational locks once storage no longer needs them.
            self.database.locks.finish(self.id)?;
        }
        Ok(result?)
    }

    /// Rolls back unfinished work and reports failure without retrying in Drop.
    pub fn close(mut self) -> RelationalResult<()> {
        let result = if self.is_active() { self.rollback() } else { Ok(()) };
        self.state = State::Closed;
        result
    }
}

impl Drop for ActiveTransaction<'_> {
    fn drop(&mut self) {
        if self.is_active() {
            let _ = self.rollback();
        }
    }
}

fn inactive() -> RelationalError {
    RelationalError::Internal(InternalError::InvariantViolation(
        InvariantViolation::NoActiveTransaction,
    ))
}
