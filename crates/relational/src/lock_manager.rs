//! Strict two-phase logical locking. One latch protects the FIFO queues and the
//! transaction registry; no storage work runs under it. Wait-for edges are
//! derived from these queues only when a request blocks.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

use thiserror::Error;

use crate::{CatalogId, TxnId};

/// Catalog identity shared by a table's primary, index and reference spaces.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TableId(CatalogId);

impl From<CatalogId> for TableId {
    fn from(id: CatalogId) -> Self {
        Self(id)
    }
}

/// Access declared by a statement or requested on a logical resource.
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

/// Statistics never retain individual key bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LockKind {
    Table,
    Row,
    IndexEntry,
    Range,
    Reference,
}

/// One FIFO domain per ordered key space. Only overlapping requests compete.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Space {
    Primary(TableId),
    Index(TableId, CatalogId),
    // None denotes the primary key, Some identifies a unique parent index.
    Reference(TableId, Option<CatalogId>),
}

impl Space {
    fn stats(self, target: &Target) -> (TableId, LockKind) {
        match self {
            Self::Index(table, _) => (
                table,
                if matches!(target, Target::Key(_)) {
                    LockKind::IndexEntry
                } else {
                    LockKind::Range
                },
            ),
            Self::Reference(table, _) => (table, LockKind::Reference),
            Self::Primary(table) => (
                table,
                match target {
                    Target::All => LockKind::Table,
                    Target::Key(_) => LockKind::Row,
                    Target::Range(..) => LockKind::Range,
                },
            ),
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub enum Target {
    All,
    Key(Vec<u8>),
    Range(Bound<Vec<u8>>, Bound<Vec<u8>>),
}

// Order cuts just before/after a byte string. All spans become half-open,
// including singleton keys, without inventing a successor or sentinel key.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Cut<K> {
    Min,
    At(K, Side),
    Max,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Side {
    Before,
    After,
}

impl Target {
    pub fn scan(lower: &Bound<Vec<u8>>, upper: &Bound<Vec<u8>>) -> Self {
        match (lower, upper) {
            (Unbounded, Unbounded) => Self::All,
            (Included(a), Included(b)) if a == b => Self::Key(a.clone()),
            _ => Self::Range(lower.clone(), upper.clone()),
        }
    }

    fn span(&self) -> (Cut<&[u8]>, Cut<&[u8]>) {
        use Side::{After, Before};
        match self {
            Self::All => (Cut::Min, Cut::Max),
            Self::Key(k) => (Cut::At(k, Before), Cut::At(k, After)),
            Self::Range(lower, upper) => (
                match lower {
                    Unbounded => Cut::Min,
                    Included(k) => Cut::At(k, Before),
                    Excluded(k) => Cut::At(k, After),
                },
                match upper {
                    Unbounded => Cut::Max,
                    Included(k) => Cut::At(k, After),
                    Excluded(k) => Cut::At(k, Before),
                },
            ),
        }
    }

    fn overlaps(&self, other: &Self) -> bool {
        let (a, b) = self.span();
        let (c, d) = other.span();
        a < d && c < b
    }
}

/// Wait and deadlock totals for one table, resource, mode, and acquisition kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TableLockStats {
    pub table_id: TableId,
    pub resource: LockKind,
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
    // Handoff order must not depend on a randomized hash seed.
    held: BTreeSet<Space>,
    waiting: Option<(Space, std::thread::ThreadId)>,
}

#[derive(Clone)]
struct Request {
    transaction: TxnId,
    mode: LockMode,
    target: Target,
}

impl Cut<&[u8]> {
    fn owned(self) -> Cut<Vec<u8>> {
        match self {
            Cut::Min => Cut::Min,
            Cut::At(key, side) => Cut::At(key.to_vec(), side),
            Cut::Max => Cut::Max,
        }
    }
}

impl Cut<Vec<u8>> {
    fn borrowed(&self) -> Cut<&[u8]> {
        match self {
            Cut::Min => Cut::Min,
            Cut::At(key, side) => Cut::At(key, *side),
            Cut::Max => Cut::Max,
        }
    }
}

/// A disjoint interval B-tree for one owner and mode. Locks are released
/// together, so we can merge touching spans without tracking multiplicity.
/// Ends then increase strictly with starts: one predecessor search suffices
/// for either coverage or overlap, without subtree maximum annotations.
#[derive(Default)]
struct IntervalTree(BTreeMap<Cut<Vec<u8>>, Cut<Vec<u8>>>);

impl IntervalTree {
    fn covers(&self, target: &Target) -> bool {
        if self.0.is_empty() {
            return false;
        }
        let (start, end) = target.span();
        self.0.range(..=start.owned()).next_back().is_some_and(|(_, hi)| hi.borrowed() >= end)
    }

    fn overlaps(&self, target: &Target) -> bool {
        if self.0.is_empty() {
            return false;
        }
        let (start, end) = target.span();
        self.0.range(..end.owned()).next_back().is_some_and(|(_, hi)| hi.borrowed() > start)
    }

    fn insert(&mut self, target: &Target) {
        let (start, end) = target.span();
        let (mut start, mut end) = (start.owned(), end.owned());
        // Walk backwards from the last possible neighbour. Each removed
        // interval is charged to its original insertion.
        while let Some((lo, hi)) = self.0.range(..=&end).next_back() {
            if *hi < start {
                break;
            }
            let lo = lo.clone();
            if let Some(hi) = self.0.remove(&lo) {
                start = start.min(lo);
                end = end.max(hi);
            }
        }
        self.0.insert(start, end);
    }
}

// Group ownership by transaction so cleanup need only visit its key spaces.
#[derive(Default)]
struct Held {
    all: Option<LockMode>,
    keys: BTreeMap<Vec<u8>, LockMode>,
    shared: IntervalTree,
    exclusive: IntervalTree,
}

impl Held {
    fn covering(&self, target: &Target) -> Option<LockMode> {
        let mut mode = self.all;
        if let Target::Key(key) = target {
            mode = mode.max(self.keys.get(key).copied());
        }
        if mode == Some(LockMode::Exclusive) || self.exclusive.covers(target) {
            Some(LockMode::Exclusive)
        } else if mode.is_some() || self.shared.covers(target) {
            Some(LockMode::Shared)
        } else {
            None
        }
    }

    fn conflicts(&self, request: &Request) -> bool {
        let conflicts = |mode: &LockMode| mode.conflicts(request.mode);
        if self.all.as_ref().is_some_and(conflicts)
            || self.exclusive.overlaps(&request.target)
            || (request.mode == LockMode::Exclusive && self.shared.overlaps(&request.target))
        {
            return true;
        }
        match &request.target {
            Target::All => self.keys.values().any(conflicts),
            Target::Key(key) => self.keys.get(key).is_some_and(conflicts),
            Target::Range(lower, upper) => self
                .keys
                .range::<Vec<u8>, _>((lower.as_ref(), upper.as_ref()))
                .any(|(_, mode)| conflicts(mode)),
        }
    }

    fn grant(&mut self, target: Target, mode: LockMode) {
        match target {
            Target::All => self.all = Some(mode),
            Target::Range(..) => match mode {
                LockMode::Shared => self.shared.insert(&target),
                LockMode::Exclusive => self.exclusive.insert(&target),
            },
            Target::Key(key) => {
                self.keys.insert(key, mode);
            }
        }
    }
}

#[derive(Default)]
struct ResourceLocks {
    holders: HashMap<TxnId, Held>,
    queue: VecDeque<Request>,
    changed: Option<Arc<Notify>>,
}

impl ResourceLocks {
    // Admission, handoff and cycle detection must use exactly the same edges.
    fn blockers<'a>(&'a self, request: &'a Request) -> impl Iterator<Item = TxnId> + 'a {
        self.holders
            .iter()
            .filter_map(move |(&id, held)| {
                (id != request.transaction && held.conflicts(request)).then_some(id)
            })
            .chain(
                self.queue
                    .iter()
                    .take_while(|r| r.transaction != request.transaction)
                    .filter(|r| {
                        r.mode.conflicts(request.mode) && r.target.overlaps(&request.target)
                    })
                    .map(|r| r.transaction),
            )
    }
}

type LockStatsKey = (TableId, LockKind, LockMode, bool);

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
    resources: HashMap<Space, ResourceLocks>,
    ddl_owner: Option<TxnId>,
    stopped: bool,
    stats: Option<BTreeMap<LockStatsKey, WaitTotals>>,
    stats_epoch: u64,
}

#[derive(Default)]
pub struct LockManager(Mutex<State>);

// Cancellation before handoff must remove the request from both the FIFO
// and wait graph. After handoff the lock belongs to the transaction.
struct Queued<'a> {
    locks: &'a LockManager,
    id: TxnId,
    space: Space,
}
impl Drop for Queued<'_> {
    fn drop(&mut self) {
        let Ok(mut state) = self.locks.state() else {
            return;
        };
        let Ok(tx) = state.transaction_mut(self.id) else {
            return;
        };
        if tx.waiting.take().is_none() {
            return;
        }
        if let Some(table) = state.resources.get_mut(&self.space) {
            table.queue.retain(|r| r.transaction != self.id);
        }
        if state.handoff(self.space).is_err() {
            drop(state);
            let _ = self.locks.stop();
        }
    }
}
impl LockManager {
    fn state(&self) -> Result<MutexGuard<'_, State>, LockError> {
        self.0.lock().map_err(|_poisoned| LockError::Poisoned)
    }

    pub fn has_waiters(&self) -> Result<bool, LockError> {
        Ok(self.state()?.transactions.values().any(|txn| txn.waiting.is_some()))
    }

    pub fn is_waiting(&self, thread: std::thread::ThreadId) -> Result<bool, LockError> {
        Ok(self
            .state()?
            .transactions
            .values()
            .any(|txn| txn.waiting.is_some_and(|(_, waiter)| waiter == thread)))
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
            .map(|((table_id, resource, requested, upgrade), totals)| TableLockStats {
                table_id,
                resource,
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

    pub fn owns_ddl(&self, txn_id: TxnId) -> Result<bool, LockError> {
        Ok(self.state()?.ddl_owner == Some(txn_id))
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

    pub async fn request(
        &self,
        txn_id: TxnId,
        space: Space,
        target: Target,
        mode: LockMode,
    ) -> Result<(), LockError> {
        let (changed, table_id, resource, upgrade, sample) = {
            let mut state = self.state()?;
            state.check_running(txn_id)?;
            let transaction = state.transaction(txn_id)?;
            if transaction.waiting.is_some() {
                return Err(LockError::Invariant("overlapping lock requests in one transaction"));
            }
            // Reject inverted/equal-exclusive bounds before BTreeMap::range.
            let (start, end) = target.span();
            if start >= end {
                return Ok(());
            }
            let (table_id, resource) = space.stats(&target);
            let table = state.resources.entry(space).or_default();
            let held = table.holders.get(&txn_id).and_then(|held| held.covering(&target));
            if held.is_some_and(|held| held >= mode) {
                return Ok(());
            }
            let request = Request { transaction: txn_id, mode, target };
            if table.blockers(&request).next().is_none() {
                return state.grant(space, request);
            }

            table.queue.push_back(request);
            let changed = Arc::clone(table.changed.get_or_insert_with(Arc::default));
            state.transaction_mut(txn_id)?.waiting = Some((space, std::thread::current().id()));
            let cycle = state.closes_cycle(txn_id);
            if !matches!(cycle, Ok(false)) {
                let removed =
                    state.resources.get_mut(&space).and_then(|table| table.queue.pop_back());
                debug_assert_eq!(removed.map(|request| request.transaction), Some(txn_id));
                state.transaction_mut(txn_id)?.waiting = None;
                cycle?;
                if let Some(stats) = &mut state.stats {
                    stats
                        .entry((table_id, resource, mode, held.is_some()))
                        .or_default()
                        .deadlocks += 1;
                }
                return Err(LockError::Deadlock { txn_id });
            }

            let sample = state.stats.as_ref().map(|_| (state.stats_epoch, Instant::now()));
            (changed, table_id, resource, held.is_some(), sample)
        };
        let _queued = Queued { locks: self, id: txn_id, space };
        loop {
            let granted = {
                let mut state = self.state()?;
                state.check_running(txn_id)?;
                if state.transaction(txn_id)?.waiting.is_none() {
                    if let Some((epoch, start)) = sample
                        && state.stats_epoch == epoch
                        && let Some(stats) = &mut state.stats
                    {
                        let elapsed = start.elapsed();
                        let totals = stats.entry((table_id, resource, mode, upgrade)).or_default();
                        totals.waits += 1;
                        totals.total_wait = totals.total_wait.saturating_add(elapsed);
                        totals.max_wait = totals.max_wait.max(elapsed);
                    }
                    return Ok(());
                }
                // Register under the same mutex used for handoff.
                changed.notified()
            };
            granted.await;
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
        for space in transaction.held {
            let removed =
                state.resources.get_mut(&space).and_then(|table| table.holders.remove(&txn_id));
            if removed.is_none() {
                return Err(LockError::Invariant("transaction lock missing from resource owners"));
            }
            state.handoff(space)?;
        }
        Ok(())
    }

    pub fn stop(&self) -> Result<(), LockError> {
        let mut state = self.state()?;
        state.stopped = true;
        for table in state.resources.values_mut() {
            table.queue.clear();
            if let Some(changed) = table.changed.take() {
                changed.notify_waiters();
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

    fn grant(&mut self, space: Space, request: Request) -> Result<(), LockError> {
        let txn = self.transaction_mut(request.transaction)?;
        txn.held.insert(space);
        txn.waiting = None;
        self.resources
            .entry(space)
            .or_default()
            .holders
            .entry(request.transaction)
            .or_default()
            .grant(request.target, request.mode);
        Ok(())
    }

    fn handoff(&mut self, space: Space) -> Result<(), LockError> {
        // Grant before wakeup; a blocked key cannot stall unrelated keys.
        let mut granted = false;
        let mut i = 0;
        while let Some(table) = self.resources.get_mut(&space) {
            let Some(next) = table.queue.get(i) else {
                if let Some(changed) = table.changed.as_ref().filter(|_| granted) {
                    changed.notify_waiters();
                }
                if table.holders.is_empty() && table.queue.is_empty() {
                    self.resources.remove(&space);
                }
                break;
            };
            if table.blockers(next).next().is_some() {
                i += 1;
                continue;
            }
            let request = table.queue.remove(i).ok_or(LockError::Invariant("missing waiter"))?;
            self.grant(space, request)?;
            granted = true;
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
            let Some((resource, _)) = self.transaction(id)?.waiting else { continue };
            let table = self.resources.get(&resource).ok_or(LockError::Invariant(
                "waiting transaction references a missing resource queue",
            ))?;
            let request = table
                .queue
                .iter()
                .find(|r| r.transaction == id)
                .ok_or(LockError::Invariant("waiting transaction not in its resource queue"))?;
            for blocker in table.blockers(request) {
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

    #[test]
    fn interval_tree_merges_touching_ranges_but_preserves_gaps_and_modes() {
        let mut held = Held::default();
        let middle = Target::Key(vec![2]);
        let left = Target::Range(Unbounded, Excluded(vec![2]));
        let right = Target::Range(Excluded(vec![2]), Unbounded);
        held.grant(right, LockMode::Shared);
        held.grant(left, LockMode::Shared);
        assert_eq!(held.covering(&middle), None);
        assert!(!held.shared.overlaps(&middle));
        assert!(held.shared.overlaps(&Target::All));
        held.grant(Target::Range(Included(vec![1]), Included(vec![3])), LockMode::Exclusive);
        assert_eq!(held.covering(&middle), Some(LockMode::Exclusive));
        assert_eq!(held.covering(&Target::All), None);
        assert!(!held.conflicts(&Request {
            transaction: 2,
            mode: LockMode::Shared,
            target: Target::Range(Unbounded, Excluded(vec![1])),
        }));
        held.grant(Target::Range(Included(vec![2]), Excluded(vec![4])), LockMode::Shared);
        assert_eq!(held.shared.0.len(), 1);
        assert_eq!(held.covering(&Target::All), Some(LockMode::Shared));
        assert_eq!(held.covering(&middle), Some(LockMode::Exclusive));
        assert!(held.conflicts(&Request {
            transaction: 2,
            mode: LockMode::Shared,
            target: middle
        }));
    }

    fn create_table(db: &Database, name: &str) -> RelationalResult<TableId> {
        let table = futures::executor::block_on(db.transact(Mode::Ddl, &[], async |statement| {
            statement
                .create_table(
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
                .await
        }))?;
        Ok(table.table_id.into())
    }

    #[test]
    fn wait_stats_are_opt_in_and_only_include_waits_from_the_current_interval() {
        let dir = tempfile::tempdir().unwrap();
        let db = &futures::executor::block_on(Database::create(dir.path().join("db"))).unwrap();
        let first = create_table(db, "first").unwrap();
        let second = create_table(db, "second").unwrap();
        let run = |table, mode, restart| {
            thread::scope(|scope| {
                let mut writer = futures::executor::block_on(db.begin(Mode::Ordinary)).unwrap();
                futures::executor::block_on(writer.statement::<_, RelationalError>(
                    Mode::Ordinary,
                    &[(table, LockMode::Exclusive)],
                    async |s| s.lock_table(table).await,
                ))
                .unwrap();
                let worker = scope.spawn(move || {
                    futures::executor::block_on(db.transact::<_, RelationalError>(
                        Mode::Ordinary,
                        &[(table, mode)],
                        async |s| s.lock_table(table).await,
                    ))
                });
                // Observe enqueueing only to synchronize release, not to assert stats.
                let until = Instant::now() + Duration::from_secs(5);
                while !db
                    .locks
                    .state()
                    .unwrap()
                    .resources
                    .get(&Space::Primary(table))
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
                futures::executor::block_on(writer.commit()).unwrap();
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
        let db = &futures::executor::block_on(Database::create(dir.path().join("db"))).unwrap();
        let table = create_table(db, "items").unwrap();
        db.start_table_lock_stats().unwrap();
        let ready = Barrier::new(2);
        let upgrade = || -> RelationalResult<()> {
            let prepared = (|| {
                let mut txn = futures::executor::block_on(db.begin(Mode::Ordinary))?;
                futures::executor::block_on(txn.statement::<_, RelationalError>(
                    Mode::Ordinary,
                    &[(table, LockMode::Shared)],
                    async |s| s.lock_table(table).await,
                ))?;
                Ok::<_, RelationalError>(txn)
            })();
            ready.wait();
            let mut txn = prepared?;
            futures::executor::block_on(txn.statement::<_, RelationalError>(
                Mode::Ordinary,
                &[(table, LockMode::Exclusive)],
                async |s| s.lock_table(table).await,
            ))?;
            futures::executor::block_on(txn.commit())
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
