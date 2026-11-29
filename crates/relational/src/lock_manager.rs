//! Strict two-phase table locking. One latch protects the FIFO queues and the
//! transaction registry; no storage work runs under it. Wait-for edges are
//! derived from these queues only when a request blocks.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use thiserror::Error;

use crate::{CatalogId, TxnId};

/// Lock resource for a table and all of its secondary indexes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TableId(CatalogId);

impl From<CatalogId> for TableId {
    fn from(id: CatalogId) -> Self {
        Self(id)
    }
}

/// Access to request before running a statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LockMode {
    Shared,
    Exclusive,
}

impl LockMode {
    fn conflicts(self, other: Self) -> bool {
        self == Self::Exclusive || other == Self::Exclusive
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum LockError {
    #[error("transaction {txn_id} is not active")]
    TransactionNotActive { txn_id: TxnId },
    #[error("transaction {txn_id} is already active")]
    TransactionAlreadyActive { txn_id: TxnId },
    #[error("deadlock detected; transaction {txn_id} must roll back")]
    Deadlock { txn_id: TxnId },
    #[error("lock request for transaction {txn_id} was canceled")]
    Canceled { txn_id: TxnId },
    #[error("statement does not authorize {requested:?} access to table {table_id:?}")]
    AccessNotDeclared { table_id: TableId, requested: LockMode },
    #[error("DDL transaction {txn_id} cannot run while another transaction is active")]
    DdlBusy { txn_id: TxnId },
    #[error("lock manager mutex poisoned")]
    Poisoned,
    #[error("lock manager invariant violated: {0}")]
    Invariant(&'static str),
}

#[derive(Default)]
struct TransactionLocks {
    held: BTreeMap<TableId, LockMode>,
    waiting: Option<TableId>,
}

#[derive(Clone, Copy)]
struct Request {
    transaction: TxnId,
    mode: LockMode,
}

#[derive(Default)]
struct TableLocks {
    holders: HashMap<TxnId, LockMode>,
    queue: VecDeque<Request>,
    changed: Option<Arc<Condvar>>,
}

impl TableLocks {
    fn blockers(&self, request: Request) -> impl Iterator<Item = TxnId> + '_ {
        self.holders.iter().filter_map(move |(&id, &mode)| {
            (id != request.transaction && mode.conflicts(request.mode)).then_some(id)
        })
    }
}

#[derive(Default)]
struct State {
    transactions: HashMap<TxnId, TransactionLocks>,
    tables: HashMap<TableId, TableLocks>,
    ddl_owner: Option<TxnId>,
    stopped: bool,
}

#[derive(Default)]
pub struct LockManager(Mutex<State>);

impl LockManager {
    fn state(&self) -> Result<MutexGuard<'_, State>, LockError> {
        self.0.lock().map_err(|_poisoned| LockError::Poisoned)
    }

    pub fn begin(&self, txn_id: TxnId, ddl: bool) -> Result<(), LockError> {
        let mut state = self.state()?;
        state.check_running(txn_id)?;
        if state.transactions.contains_key(&txn_id) {
            return Err(LockError::TransactionAlreadyActive { txn_id });
        }
        if state.ddl_owner.is_some() || (ddl && !state.transactions.is_empty()) {
            return Err(LockError::DdlBusy { txn_id });
        }
        state.transactions.insert(txn_id, TransactionLocks::default());
        if ddl {
            state.ddl_owner = Some(txn_id);
        }
        Ok(())
    }

    pub fn acquire_ddl(&self, txn_id: TxnId) -> Result<(), LockError> {
        let mut state = self.state()?;
        state.check_running(txn_id)?;
        state.transaction(txn_id)?;
        if state.transactions.len() != 1 {
            return Err(LockError::DdlBusy { txn_id });
        }
        state.ddl_owner = Some(txn_id);
        Ok(())
    }

    pub fn acquire(
        &self,
        txn_id: TxnId,
        table_id: TableId,
        mode: LockMode,
    ) -> Result<(), LockError> {
        let mut state = self.state()?;
        state.check_running(txn_id)?;
        let transaction = state.transaction(txn_id)?;
        if transaction.held.get(&table_id).is_some_and(|&held| held >= mode) {
            return Ok(());
        }
        debug_assert!(transaction.waiting.is_none()); // One synchronous owner per transaction.
        let request = Request { transaction: txn_id, mode };
        let table = state.tables.entry(table_id).or_default();
        if table.queue.is_empty() && table.blockers(request).next().is_none() {
            return state.grant(table_id, request);
        }

        table.queue.push_back(request);
        let changed = Arc::clone(table.changed.get_or_insert_with(Arc::default));
        state.transaction_mut(txn_id)?.waiting = Some(table_id);
        let cycle = state.closes_cycle(txn_id);
        if !matches!(cycle, Ok(false)) {
            let removed = state.tables.get_mut(&table_id).and_then(|table| table.queue.pop_back());
            debug_assert_eq!(removed.map(|request| request.transaction), Some(txn_id));
            state.transaction_mut(txn_id)?.waiting = None;
            cycle?;
            return Err(LockError::Deadlock { txn_id });
        }

        loop {
            state = changed.wait(state).map_err(|_poisoned| LockError::Poisoned)?;
            state.check_running(txn_id)?;
            if state.transaction(txn_id)?.waiting.is_none() {
                return Ok(());
            }
        }
    }

    /// Called only after physical commit or full rollback has completed. Only
    /// the transaction's owner can finalize; it cannot also be waiting here.
    pub fn finish(&self, txn_id: TxnId) -> Result<(), LockError> {
        let mut state = self.state()?;
        let transaction =
            state.transactions.remove(&txn_id).ok_or(LockError::TransactionNotActive { txn_id })?;
        debug_assert!(transaction.waiting.is_none() || state.stopped);
        if state.ddl_owner == Some(txn_id) {
            state.ddl_owner = None;
        }
        for table_id in transaction.held.into_keys() {
            let removed =
                state.tables.get_mut(&table_id).and_then(|table| table.holders.remove(&txn_id));
            if removed.is_none() {
                return Err(LockError::Invariant("transaction lock missing from table owners"));
            }
            state.handoff(table_id)?;
        }
        Ok(())
    }

    pub fn stop(&self) -> Result<(), LockError> {
        let mut state = self.state()?;
        state.stopped = true;
        for table in state.tables.values_mut() {
            table.queue.clear();
            if let Some(changed) = table.changed.take() {
                changed.notify_all();
            }
        }
        for txn in state.transactions.values_mut() {
            txn.waiting = None;
        }
        Ok(())
    }
}

impl State {
    fn check_running(&self, txn_id: TxnId) -> Result<(), LockError> {
        if self.stopped { Err(LockError::Canceled { txn_id }) } else { Ok(()) }
    }

    fn transaction(&self, txn_id: TxnId) -> Result<&TransactionLocks, LockError> {
        self.transactions.get(&txn_id).ok_or(LockError::TransactionNotActive { txn_id })
    }

    fn transaction_mut(&mut self, txn_id: TxnId) -> Result<&mut TransactionLocks, LockError> {
        self.transactions.get_mut(&txn_id).ok_or(LockError::TransactionNotActive { txn_id })
    }

    fn grant(&mut self, table_id: TableId, request: Request) -> Result<(), LockError> {
        let txn = self.transaction_mut(request.transaction)?;
        txn.held.insert(table_id, request.mode);
        txn.waiting = None;
        self.tables.entry(table_id).or_default().holders.insert(request.transaction, request.mode);
        Ok(())
    }

    fn handoff(&mut self, table_id: TableId) -> Result<(), LockError> {
        // Install ownership before waking the compatible FIFO prefix. A later
        // arrival cannot barge, even if the granted thread hasn't run yet.
        let mut granted = false;
        while let Some(table) = self.tables.get_mut(&table_id) {
            let next = table.queue.front().copied();
            if let Some(next) = next.filter(|&next| table.blockers(next).next().is_none()) {
                table.queue.pop_front();
                self.grant(table_id, next)?;
                granted = true;
            } else {
                if let Some(changed) = table.changed.as_ref().filter(|_| granted) {
                    changed.notify_all();
                }
                if table.holders.is_empty() && table.queue.is_empty() {
                    self.tables.remove(&table_id);
                }
                break;
            }
        }
        Ok(())
    }

    fn closes_cycle(&self, start: TxnId) -> Result<bool, LockError> {
        let mut pending = vec![start];
        let mut visited = HashSet::new();
        while let Some(id) = pending.pop() {
            if !visited.insert(id) {
                continue;
            }
            let Some(resource) = self.transaction(id)?.waiting else { continue };
            let table = self.tables.get(&resource).ok_or(LockError::Invariant(
                "waiting transaction references a missing table queue",
            ))?;
            let request = table
                .queue
                .iter()
                .find(|r| r.transaction == id)
                .copied()
                .ok_or(LockError::Invariant("waiting transaction not in its table queue"))?;
            for blocker in table.blockers(request).chain(
                table
                    .queue
                    .iter()
                    .take_while(|r| r.transaction != id)
                    .filter(|r| r.mode.conflicts(request.mode))
                    .map(|r| r.transaction),
            ) {
                if blocker == start {
                    return Ok(true);
                }
                pending.push(blocker);
            }
        }
        Ok(false)
    }
}
