//! Transaction lifetime, statement atomicity, and lock admission.

use std::collections::BTreeMap;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};

use crate::catalog::Catalog;
use crate::error::{InternalError, InvariantViolation};
use crate::lock_manager::{Space, Target};
use crate::storage::{Savepoint, Transaction, TransactionStatus, error::StorageResult};
use crate::{
    CatalogId, Database, LockMode, MutationAccess, RelationalError, RelationalResult, Statement,
    StatementTransactionMode, TableId, TxnId,
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Active,
    RollbackOnly,
    Closed,
}

/// Owns physical transaction state and logical locks. Drop attempts rollback;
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
    /// declarations use the strongest mode. Actual access acquires locks;
    /// use [`Statement::lock_table`] for explicit whole-table reservation.
    /// Foreign key checks do not authorize direct access to other tables.
    /// DDL requires the transaction to be alone and grants access to all tables
    /// (system catalogs remain read-only). Its admission failure leaves active
    /// work intact; lock acquisition failure aborts the transaction.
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
        self.run_statement(mode, tables, None, work)
    }

    /// Runs one ordinary statement that may read and perform only the declared
    /// kind of mutation on one table. Limited updates must use
    /// [`Statement::update_row_columns`] with declared, non-primary-key slots.
    /// Only foreign keys that this mutation can affect add shared locks; those
    /// locks do not grant the callback direct access to other tables.
    /// Atomicity and lock lifetime are the same as in [`Self::statement`].
    pub fn mutation_statement<T, E: From<RelationalError>>(
        &mut self,
        table: CatalogId,
        mutation: MutationAccess,
        work: impl FnOnce(&mut Statement<'_>) -> Result<T, E>,
    ) -> Result<T, E> {
        self.run_statement(
            StatementTransactionMode::Ordinary,
            &[(table.into(), LockMode::Exclusive)],
            Some((table, mutation)),
            work,
        )
    }

    fn run_statement<T, E: From<RelationalError>>(
        &mut self,
        mode: StatementTransactionMode,
        tables: &[(TableId, LockMode)],
        mut mutation: Option<(CatalogId, MutationAccess)>,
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
        // Registering this transaction excludes concurrent DDL, so the
        // relationships cannot change between discovery and lock admission.
        let mut requests = BTreeMap::new();
        let foreign_keys = if !ddl && access.values().any(|mode| *mode == LockMode::Exclusive) {
            let catalog = Catalog::in_transaction(&self.physical);
            let mut keys = catalog.foreign_keys()?;
            if let Some((table, MutationAccess::Update(slots))) = &mut mutation
                && keys.iter().any(|key| key.child == *table || key.parent == *table)
            {
                let schema = catalog.table_by_id(*table)?.schema;
                slots.retain(|slot| !schema.primary_key.contains(slot));
            }
            let scope = mutation.as_ref().map(|(_, access)| access);
            keys.retain(|key| {
                let (child, parent) = (key.child.into(), key.parent.into());
                let write_child = access.get(&child) == Some(&LockMode::Exclusive)
                    && scope.is_none_or(|access| access.checks_child(key));
                let write_parent = access.get(&parent) == Some(&LockMode::Exclusive)
                    && scope.is_none_or(|access| access.checks_parent(key));
                if write_child {
                    requests.entry(parent).or_insert(LockMode::Shared);
                }
                if write_parent {
                    requests.entry(child).or_insert(LockMode::Shared);
                }
                write_child || write_parent
            });
            keys
        } else {
            Vec::new()
        };
        let savepoint = self.physical.savepoint().map_err(RelationalError::from)?;
        let (result, lock_failure) = {
            let mutation = mutation.map(|(_, access)| access);
            let mut statement = Statement::new(
                &self.physical,
                &self.database.locks,
                ddl,
                access,
                mutation,
                foreign_keys,
            );
            let result = catch_unwind(AssertUnwindSafe(|| {
                for (table, mode) in requests {
                    statement.lock(Space::Primary(table), Target::All, mode)?;
                }
                work(&mut statement)
            }));
            (result, statement.lock_failure.into_inner())
        };
        if let Some(error) = lock_failure {
            let rollback = self.rollback();
            if let Err(panic) = result {
                resume_unwind(panic);
            }
            rollback?;
            return Err(RelationalError::from(error).into());
        }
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
