//! Strict two-phase table locking. One latch protects the FIFO queues and the
//! transaction registry; no storage work runs under it. Wait-for edges are
//! derived from these queues only when a request blocks.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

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

/// Wait and deadlock totals for one table, requested mode, and acquisition kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableLockStats {
    pub table_id: TableId,
    pub requested: LockMode,
    /// A request to strengthen an already held lock, rather than acquire a new one.
    pub upgrade: bool,
    /// Requests that entered the wait loop and returned with the lock.
    pub waits: u64,
    /// Time from entering the wait loop until returning with the lock, including wakeup.
    pub total_wait: Duration,
    pub max_wait: Duration,
    /// Requests rejected by deadlock detection before sleeping; not included in waits.
    pub deadlocks: u64,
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

type LockStatsKey = (TableId, LockMode, bool);

#[derive(Default)]
struct WaitTotals {
    waits: u64,
    total_wait: Duration,
    max_wait: Duration,
    deadlocks: u64,
}

#[derive(Default)]
struct State {
    transactions: HashMap<TxnId, TransactionLocks>,
    tables: HashMap<TableId, TableLocks>,
    ddl_owner: Option<TxnId>,
    stopped: bool,
    stats: Option<BTreeMap<LockStatsKey, WaitTotals>>,
    stats_epoch: u64,
}

#[derive(Default)]
pub struct LockManager(Mutex<State>);

impl LockManager {
    fn state(&self) -> Result<MutexGuard<'_, State>, LockError> {
        self.0.lock().map_err(|_poisoned| LockError::Poisoned)
    }

    pub fn start_stats(&self) -> Result<(), LockError> {
        let mut state = self.state()?;
        state.stats_epoch = state.stats_epoch.wrapping_add(1);
        state.stats = Some(BTreeMap::new());
        Ok(())
    }

    pub fn take_stats(&self) -> Result<Vec<TableLockStats>, LockError> {
        let stats = self.state()?.stats.take();
        Ok(stats
            .into_iter()
            .flatten()
            .map(|((table_id, requested, upgrade), totals)| TableLockStats {
                table_id,
                requested,
                upgrade,
                waits: totals.waits,
                total_wait: totals.total_wait,
                max_wait: totals.max_wait,
                deadlocks: totals.deadlocks,
            })
            .collect())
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
        let held = transaction.held.get(&table_id).copied();
        if held.is_some_and(|held| held >= mode) {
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
            if let Some(stats) = &mut state.stats {
                stats.entry((table_id, mode, held.is_some())).or_default().deadlocks += 1;
            }
            return Err(LockError::Deadlock { txn_id });
        }

        let sample = state.stats.as_ref().map(|_| (state.stats_epoch, Instant::now()));
        loop {
            state = changed.wait(state).map_err(|_poisoned| LockError::Poisoned)?;
            state.check_running(txn_id)?;
            if state.transaction(txn_id)?.waiting.is_none() {
                if let Some((epoch, start)) = sample
                    && state.stats_epoch == epoch
                    && let Some(stats) = &mut state.stats
                {
                    let elapsed = start.elapsed();
                    let totals = stats.entry((table_id, mode, held.is_some())).or_default();
                    totals.waits += 1;
                    totals.total_wait = totals.total_wait.saturating_add(elapsed);
                    totals.max_wait = totals.max_wait.max(elapsed);
                }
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

#[cfg(test)]
mod tests {
    use std::sync::{Barrier, mpsc};
    use std::thread;

    use crate::{
        ColumnSchema, DataType, Database, RelationalError, RelationalResult,
        StatementTransactionMode as Mode, TupleSchema,
    };

    use super::*;

    fn create_table(db: &Database, name: &str) -> RelationalResult<TableId> {
        let table = db.transact(Mode::Ddl, &[], |statement| {
            statement.create_table(
                name,
                TupleSchema {
                    columns: vec![ColumnSchema {
                        name: "id".into(),
                        data_type: DataType::Integer,
                        nullable: false,
                        primary_key: true,
                    }],
                },
            )
        })?;
        Ok(table.table_id.into())
    }

    #[test]
    fn wait_stats_are_opt_in_and_only_include_waits_from_the_current_interval() {
        let dir = tempfile::tempdir().unwrap();
        let db = &Database::create(dir.path().join("db")).unwrap();
        let first = create_table(db, "first").unwrap();
        let second = create_table(db, "second").unwrap();
        let run = |table, mode, restart| {
            thread::scope(|scope| {
                let mut writer = db.begin(Mode::Ordinary).unwrap();
                writer
                    .statement::<_, RelationalError>(
                        Mode::Ordinary,
                        &[(table, LockMode::Exclusive)],
                        |_| Ok(()),
                    )
                    .unwrap();
                let worker = scope.spawn(move || {
                    db.transact::<_, RelationalError>(Mode::Ordinary, &[(table, mode)], |_| Ok(()))
                });
                // Observe enqueueing only to synchronize release, not to assert stats.
                let until = Instant::now() + Duration::from_secs(5);
                while !db
                    .locks
                    .state()
                    .unwrap()
                    .tables
                    .get(&table)
                    .is_some_and(|t| !t.queue.is_empty())
                {
                    if Instant::now() >= until {
                        db.stop().unwrap();
                        panic!("request never queued");
                    }
                    thread::sleep(Duration::from_millis(1));
                }
                if restart {
                    db.start_table_lock_stats().unwrap();
                }
                writer.commit().unwrap();
                worker.join().unwrap().unwrap();
            });
        };

        run(first, LockMode::Shared, false);
        assert!(db.take_table_lock_stats().unwrap().is_empty());

        db.start_table_lock_stats().unwrap();
        run(first, LockMode::Shared, true);
        assert!(db.take_table_lock_stats().unwrap().is_empty());

        db.start_table_lock_stats().unwrap();
        run(first, LockMode::Shared, false);
        run(first, LockMode::Shared, false);
        run(second, LockMode::Exclusive, false);
        let stats = db.take_table_lock_stats().unwrap();
        assert_eq!(stats.len(), 2);
        assert_eq!(
            (stats[0].table_id, stats[0].requested, stats[0].waits),
            (first, LockMode::Shared, 2)
        );
        assert_eq!(
            (stats[1].table_id, stats[1].requested, stats[1].waits),
            (second, LockMode::Exclusive, 1)
        );
        for row in &stats {
            assert!(!row.upgrade);
            assert_eq!(row.deadlocks, 0);
            assert!(row.max_wait > Duration::ZERO);
            assert!(row.total_wait >= row.max_wait);
            assert!(row.total_wait <= row.max_wait * u32::try_from(row.waits).unwrap());
        }
        assert!(db.take_table_lock_stats().unwrap().is_empty());
    }

    #[test]
    fn upgrade_deadlock_is_counted_separately_from_the_granted_wait() {
        let dir = tempfile::tempdir().unwrap();
        let db = &Database::create(dir.path().join("db")).unwrap();
        let table = create_table(db, "items").unwrap();
        db.start_table_lock_stats().unwrap();
        let ready = Barrier::new(2);
        let upgrade = || -> RelationalResult<()> {
            let prepared = (|| {
                let mut txn = db.begin(Mode::Ordinary)?;
                txn.statement::<_, RelationalError>(
                    Mode::Ordinary,
                    &[(table, LockMode::Shared)],
                    |_| Ok(()),
                )?;
                Ok::<_, RelationalError>(txn)
            })();
            ready.wait();
            let mut txn = prepared?;
            txn.statement::<_, RelationalError>(
                Mode::Ordinary,
                &[(table, LockMode::Exclusive)],
                |_| Ok(()),
            )?;
            txn.commit()
        };
        thread::scope(|scope| {
            let (send, receive) = mpsc::channel();
            for _ in 0..2 {
                let send = send.clone();
                let upgrade = &upgrade;
                scope.spawn(move || {
                    let _ = send.send(upgrade());
                });
            }
            drop(send);
            let results =
                (0..2).map(|_| receive.recv_timeout(Duration::from_secs(5))).collect::<Vec<_>>();
            if results.iter().any(Result::is_err) {
                db.stop().unwrap();
            }
            let mut deadlocks = 0;
            for result in results {
                match result.unwrap() {
                    Err(RelationalError::Lock(LockError::Deadlock { .. })) => deadlocks += 1,
                    other => other.unwrap(),
                }
            }
            assert_eq!(deadlocks, 1);
        });
        let stats = db.take_table_lock_stats().unwrap();
        let [row] = stats.as_slice() else { panic!("expected one stats row, got {stats:?}") };
        assert_eq!((row.table_id, row.requested, row.upgrade), (table, LockMode::Exclusive, true));
        assert_eq!((row.waits, row.deadlocks), (1, 1));
        assert_eq!(row.total_wait, row.max_wait);
    }
}
