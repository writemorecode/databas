//! Transaction lifetime, statement atomicity, and lock admission.

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use crate::error::{InternalError, InvariantViolation};
use crate::storage::{Savepoint, Transaction, TransactionStatus, error::StorageResult};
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
    physical: Transaction,
    state: State,
}

impl<'db> ActiveTransaction<'db> {
    pub(crate) fn new(database: &'db Database, physical: Transaction) -> Self {
        Self { database, physical, state: State::Active }
    }

    /// Returns the database handle that owns this transaction.
    pub fn database(&self) -> &'db Database {
        self.database
    }

    pub fn id(&self) -> TxnId {
        self.physical.id()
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
            self.database.locks.acquire_ddl(self.physical.id()).map_err(RelationalError::from)?;
        }
        let mut access = BTreeMap::<_, LockMode>::new();
        for &(table, mode) in tables {
            access.entry(table).and_modify(|held| *held = (*held).max(mode)).or_insert(mode);
        }
        for (&table, &mode) in &access {
            if let Err(error) = self.database.locks.acquire(self.physical.id(), table, mode) {
                self.rollback()?;
                return Err(RelationalError::from(error).into());
            }
        }
        let savepoint = self.physical.savepoint().map_err(RelationalError::from)?;
        let result = {
            let mut statement = Statement::new(&self.physical, ddl, access);
            catch_unwind(AssertUnwindSafe(|| work(&mut statement)))
        };
        match result {
            Ok(Ok(output))
                if self.physical.status().map_err(RelationalError::from)?
                    == TransactionStatus::Active =>
            {
                Ok(output)
            }
            Ok(result) => {
                self.restore(&savepoint)?;
                result.and_then(|_| Err(self.poisoned().into()))
            }
            Err(panic) => {
                let _ = self.restore(&savepoint);
                resume_unwind(panic);
            }
        }
    }

    fn restore(&mut self, savepoint: &Savepoint) -> RelationalResult<()> {
        self.physical
            .rollback_to(savepoint)
            .map_err(Into::into)
            .inspect_err(|_| self.state = State::RollbackOnly)
    }

    fn require_usable(&self) -> RelationalResult<()> {
        if self.state == State::Closed {
            return Err(inactive());
        }
        if self.state == State::RollbackOnly || self.physical.status()? != TransactionStatus::Active
        {
            return Err(self.poisoned());
        }
        Ok(())
    }

    fn poisoned(&self) -> RelationalError {
        RelationalError::Internal(InternalError::InvariantViolation(
            InvariantViolation::TransactionPoisoned { txn_id: self.physical.id() },
        ))
    }

    pub fn commit(&mut self) -> RelationalResult<()> {
        match self.state {
            State::Closed => return Err(inactive()),
            State::RollbackOnly => return Err(self.poisoned()),
            State::Active => {}
        }
        let result = self.physical.commit();
        self.complete(result)
    }

    pub fn rollback(&mut self) -> RelationalResult<()> {
        if !self.is_active() {
            return Err(inactive());
        }
        if self.physical.status()? != TransactionStatus::CommitPending {
            self.state = State::RollbackOnly;
        }
        let result = self.physical.rollback();
        self.complete(result)
    }

    fn complete(&mut self, result: StorageResult<()>) -> RelationalResult<()> {
        if result.is_ok() || self.physical.status()? == TransactionStatus::Closed {
            self.state = State::Closed;
            self.database.locks.finish(self.physical.id())?;
        }
        Ok(result?)
    }

    fn finish_on_close(&mut self) -> RelationalResult<()> {
        if !self.is_active() {
            return Ok(());
        }
        let result = self.physical.close();
        let result = self.complete(result);
        self.state = State::Closed;
        result
    }

    /// Completes cleanup and reports any storage or lock-release error.
    pub fn close(mut self) -> RelationalResult<()> {
        self.finish_on_close()
    }
}

impl Drop for ActiveTransaction<'_> {
    fn drop(&mut self) {
        let _ = self.finish_on_close();
    }
}

fn inactive() -> RelationalError {
    RelationalError::Internal(InternalError::InvariantViolation(
        InvariantViolation::NoActiveTransaction,
    ))
}
