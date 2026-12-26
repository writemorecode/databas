//! WAL-backed transactions with restartable physical and logical undo.
//!
//! An open action uses ordinary physical undo. Its completion record either
//! replaces that work with one logical inverse or skips it altogether. A
//! logical inverse runs as another physical action until a CLR completes it.
//! Live rollback and restart walk the same undo stack and log before installing
//! page compensation. Pending installation is a checkpoint dependency.

mod undo;

pub use undo::{rollback_to_savepoint, rollback_transaction, undo_restart_losers};

use std::collections::{BTreeSet, HashMap};

use crate::error::{InternalError, InvariantViolation, StorageError, StorageResult};
use crate::log_manager::{
    LogManager, LogRecordKind as Kind, Lsn, RecoveryLogRecord, TxnId, ZERO_LSN,
};
use crate::logical_undo::LogicalUndo;
use crate::page_allocator::Allocation;
use crate::page_operation::{LeafOperation, PageOperation};
use crate::page_patch::PagePatch;
use crate::page_recovery::{PageInitKind, PageRecovery};
use crate::{PAGE_SIZE, PageId, TransactionStatus};

#[derive(Debug, Clone)]
struct UndoEntry {
    lsn: Lsn,
    prev_lsn: Lsn,
    kind: UndoKind,
}

#[derive(Debug, Clone)]
enum UndoKind {
    Page { page_id: PageId, incarnation: Lsn, undo: PagePatch },
    Allocation { page_id: PageId, state: Allocation },
    Logical(LogicalUndo),
}

/// A logged compensation to install in the page cache.
#[derive(Debug, Clone)]
pub struct PageRestore {
    pub(crate) page_id: PageId,
    pub(crate) incarnation: Lsn,
    pub(crate) patch: PagePatch,
    pub(crate) wal_flush_lsn: Lsn,
}

/// Work that must run without holding the transaction/WAL latches.
pub enum UndoStep {
    Done,
    ReleaseTree(PageId),
    Allocation,
    Page(PageRestore),
    Logical { inverse: LogicalUndo, boundary: ActionBoundary },
}

/// Captures both the undo stack and the actual WAL predecessor. The latter
/// may be a CLR, which is not itself on the stack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ActionBoundary {
    undo_len: usize,
    predecessor: Lsn,
}

/// Transaction-scoped boundary for statement rollback.
#[derive(Debug, Clone, Copy)]
pub struct TransactionSavepoint {
    pub(crate) txn_id: TxnId,
    undo_len: usize,
    marker: Lsn,
}

#[derive(Debug)]
pub struct TransactionManager {
    max_txn_id: TxnId,
    transactions: HashMap<TxnId, ActiveTransaction>,
    unflushed_outcome: Option<PendingOutcome>,
    abandoned: Option<TxnId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    Commit,
    Rollback,
}

pub struct CompletedTransaction {
    pub(crate) lsn: Lsn,
    pub(crate) pending_frees: BTreeSet<PageId>,
}

#[derive(Debug, Clone, Copy)]
struct PendingOutcome {
    txn_id: TxnId,
    outcome: Outcome,
    lsn: Lsn,
}

#[derive(Debug)]
enum UndoProgress {
    Idle,
    Installing(PageRestore),
    WritingInverse,
    FailedInverse,
}

#[derive(Debug)]
struct ActiveTransaction {
    begin_lsn: Lsn,
    head: Lsn,
    undo: Vec<UndoEntry>,
    // Only frees wait for a durable outcome, not reservations.
    pending_frees: BTreeSet<PageId>,
    poisoned: bool,
    progress: UndoProgress,
    open_action: Option<ActionBoundary>,
    interrupted_root: Option<PageId>,
}

impl ActiveTransaction {
    fn new(begin_lsn: Lsn, pending_frees: BTreeSet<PageId>) -> Self {
        Self {
            begin_lsn,
            head: begin_lsn,
            undo: Vec::new(),
            pending_frees,
            poisoned: false,
            progress: UndoProgress::Idle,
            open_action: None,
            interrupted_root: None,
        }
    }
    fn append(&mut self, log: &mut LogManager, txn_id: TxnId, kind: &Kind) -> StorageResult<Lsn> {
        let lsn = log.append_record(txn_id, self.head, kind)?;
        self.head = lsn;
        Ok(lsn)
    }
}

impl TransactionManager {
    pub(crate) fn new(max_txn_id: TxnId) -> Self {
        Self { max_txn_id, transactions: HashMap::new(), unflushed_outcome: None, abandoned: None }
    }

    pub(crate) fn oldest_begin_lsn(&self) -> Option<Lsn> {
        self.transactions.values().map(|transaction| transaction.begin_lsn).min()
    }

    pub(crate) fn oldest_pending_restore_lsn(&self) -> Option<Lsn> {
        self.transactions
            .values()
            .filter_map(|txn| match &txn.progress {
                UndoProgress::Installing(restore) => Some(restore.wal_flush_lsn),
                _ => None,
            })
            .min()
    }

    pub(crate) fn restore_loser(
        &mut self,
        txn_id: TxnId,
        begin_lsn: Lsn,
        head: Lsn,
        pending: BTreeSet<PageId>,
        chain: Vec<(&RecoveryLogRecord, Lsn)>,
    ) {
        let mut active = ActiveTransaction::new(begin_lsn, pending);
        active.poisoned = true;
        active.head = head;
        for (record, prev_lsn) in chain.into_iter().rev() {
            let kind = match &record.kind {
                Kind::PageInit { page_id, .. } => {
                    UndoKind::Allocation { page_id: *page_id, state: Allocation::Reserved }
                }
                Kind::PageDealloc { page_id } => {
                    UndoKind::Allocation { page_id: *page_id, state: Allocation::Free }
                }
                Kind::PageUpdate { page_id, incarnation, undo, .. } => UndoKind::Page {
                    page_id: *page_id,
                    incarnation: *incarnation,
                    undo: undo.clone(),
                },
                Kind::LogicalEdit { undo, .. } => UndoKind::Logical(undo.clone()),
                _ => continue,
            };
            active.undo.push(UndoEntry { lsn: record.lsn, prev_lsn, kind });
        }
        self.transactions.insert(txn_id, active);
    }

    pub(crate) fn loser_heads(&self) -> std::collections::BinaryHeap<(Lsn, TxnId)> {
        self.transactions
            .iter()
            .map(|(&id, active)| {
                (active.undo.last().map_or(active.begin_lsn, |entry| entry.lsn), id)
            })
            .collect()
    }

    pub(crate) fn wal_head(&self, txn_id: TxnId) -> StorageResult<Lsn> {
        Ok(self.transaction(txn_id)?.head)
    }

    pub(crate) fn undo_head(&self, txn_id: TxnId) -> StorageResult<Lsn> {
        let active = self.transaction(txn_id)?;
        Ok(active.undo.last().map_or(active.begin_lsn, |entry| entry.lsn))
    }

    pub(crate) fn require_open(&self) -> StorageResult<()> {
        if let Some(txn_id) = self.abandoned {
            return Err(invariant(InvariantViolation::UncertainTransactionOutcome { txn_id }));
        }
        Ok(())
    }

    /// Block newer changes while an uncertain outcome can still advance a bitmap LSN.
    pub(crate) fn validate_can_append(&self) -> StorageResult<()> {
        self.require_open()?;
        if let Some(PendingOutcome { txn_id, .. }) = self.unflushed_outcome {
            return Err(invariant(InvariantViolation::UncertainTransactionOutcome { txn_id }));
        }
        Ok(())
    }

    pub(crate) fn begin(&mut self, log: &mut LogManager) -> StorageResult<TxnId> {
        self.validate_can_append()?;
        let txn_id = self
            .max_txn_id
            .checked_add(1)
            .ok_or_else(|| invariant(InvariantViolation::TransactionIdExhausted))?;
        let begin_lsn = log.append_record(txn_id, ZERO_LSN, &Kind::Begin)?;
        self.max_txn_id = txn_id;
        self.transactions.insert(txn_id, ActiveTransaction::new(begin_lsn, BTreeSet::new()));
        Ok(txn_id)
    }

    pub(crate) fn page_pending_dealloc(&self, page_id: PageId) -> bool {
        self.transactions.values().any(|active| active.pending_frees.contains(&page_id))
    }

    pub(crate) fn record_page_init(
        &mut self,
        log: &mut LogManager,
        txn_id: TxnId,
        page_id: PageId,
        kind: PageInitKind,
    ) -> StorageResult<Lsn> {
        self.record_allocation_change(log, txn_id, page_id, Some(kind))
    }

    pub(crate) fn record_page_dealloc(
        &mut self,
        log: &mut LogManager,
        txn_id: TxnId,
        page_id: PageId,
    ) -> StorageResult<()> {
        self.record_allocation_change(log, txn_id, page_id, None).map(|_| ())
    }

    fn record_allocation_change(
        &mut self,
        log: &mut LogManager,
        txn_id: TxnId,
        page_id: PageId,
        init: Option<PageInitKind>,
    ) -> StorageResult<Lsn> {
        self.validate_transaction_write(txn_id)?;
        let prev_lsn = self.transaction(txn_id)?.head;
        let kind = match init {
            Some(kind) => Kind::PageInit { page_id, kind },
            None => Kind::PageDealloc { page_id },
        };
        let state = Allocation::from_allocated(init.is_some());
        let lsn = self
            .active_mut(txn_id)?
            .append(log, txn_id, &kind)
            .inspect_err(|_| self.record_failure(txn_id))?;
        let active = self.transactions.get_mut(&txn_id).ok_or_else(no_active_transaction)?;
        active.undo.push(UndoEntry {
            lsn,
            prev_lsn,
            kind: UndoKind::Allocation { page_id, state },
        });
        state.defer_free(&mut active.pending_frees, page_id);
        Ok(lsn)
    }

    pub(crate) fn record_page_update(
        &mut self,
        log: &mut LogManager,
        txn_id: TxnId,
        page_id: PageId,
        before: &[u8; PAGE_SIZE],
        after: &[u8; PAGE_SIZE],
        leaf_redo: Option<LeafOperation>,
    ) -> StorageResult<Lsn> {
        self.validate_transaction_write(txn_id)?;
        let result = (|| {
            let prev_lsn = self.transaction(txn_id)?.head;
            let PageRecovery { incarnation, lsn: before_lsn } = PageRecovery::read(before);
            debug_assert!(incarnation != 0 && incarnation <= before_lsn);
            let (patch, undo) = PagePatch::between(before, after);
            let redo = leaf_redo.map_or(PageOperation::Patch(patch), PageOperation::Leaf);
            #[cfg(debug_assertions)]
            {
                // Physical undo depends on redo reproducing the exact layout,
                // including slot offsets and freeblocks, not just the same rows.
                let mut replayed = *before;
                debug_assert!(redo.apply(&mut replayed).is_ok());
                debug_assert!(replayed == *after);
                debug_assert!(undo.apply(&mut replayed).is_ok());
                debug_assert!(replayed == *before);
            }
            let record = Kind::PageUpdate { page_id, incarnation, before_lsn, redo, undo };
            let lsn = self.active_mut(txn_id)?.append(log, txn_id, &record)?;
            let Kind::PageUpdate { undo, .. } = record else {
                return Err(invariant(InvariantViolation::WalLog {
                    message: "missing page undo".into(),
                }));
            };
            let active = self.transactions.get_mut(&txn_id).ok_or_else(no_active_transaction)?;
            active.undo.push(UndoEntry {
                lsn,
                prev_lsn,
                kind: UndoKind::Page { page_id, incarnation, undo },
            });
            Ok(lsn)
        })();
        result.inspect_err(|_| self.record_failure(txn_id))
    }

    pub(crate) fn record_failure(&mut self, txn_id: TxnId) {
        if let Some(active) = self.transactions.get_mut(&txn_id) {
            active.poisoned = true;
            if matches!(active.progress, UndoProgress::WritingInverse) {
                active.progress = UndoProgress::FailedInverse;
            }
        }
    }

    pub(crate) fn validate_transaction_write(&self, txn_id: TxnId) -> StorageResult<()> {
        self.validate_can_append()?;
        let active = self.transaction(txn_id)?;
        if active.poisoned && !matches!(active.progress, UndoProgress::WritingInverse) {
            return Err(invariant(InvariantViolation::TransactionPoisoned { txn_id }));
        }
        Ok(())
    }

    pub(crate) fn statement_savepoint(&self, txn_id: TxnId) -> StorageResult<TransactionSavepoint> {
        let active = self.transaction(txn_id)?;
        let marker = active.undo.last().map_or(active.begin_lsn, |entry| entry.lsn);
        Ok(TransactionSavepoint { txn_id, undo_len: active.undo.len(), marker })
    }

    pub(crate) fn validate_savepoint(&self, mark: TransactionSavepoint) -> StorageResult<()> {
        self.validate_can_append()?;
        let txn_id = mark.txn_id;
        let active = self.transaction(txn_id)?;
        let undo_len = mark.undo_len;
        let marker = match undo_len.checked_sub(1) {
            Some(index) => active.undo.get(index).map(|entry| entry.lsn),
            None => Some(active.begin_lsn),
        };
        if Some(mark.marker) != marker {
            return Err(invariant(InvariantViolation::InvalidTransactionSavepoint {
                txn_id,
                undo_len,
                active_undo_len: active.undo.len(),
            }));
        }
        Ok(())
    }

    pub(crate) fn mutation_boundary(&self, txn_id: TxnId) -> StorageResult<TransactionSavepoint> {
        self.validate_transaction_write(txn_id)?;
        if self.transaction(txn_id)?.open_action.is_some() {
            return Err(invariant(InvariantViolation::UnfinishedTreeAction { txn_id }));
        }
        self.statement_savepoint(txn_id)
    }

    pub(crate) fn mark_failed_prefix(&mut self, mark: TransactionSavepoint) -> StorageResult<()> {
        let active = self.active_mut(mark.txn_id)?;
        if active.open_action.is_none() && active.undo.len() > mark.undo_len {
            active.open_action =
                Some(ActionBoundary { undo_len: mark.undo_len, predecessor: mark.marker });
        }
        Ok(())
    }

    // A failed operation may have opened an action but only reserved private
    // pages. Only edits to pages or pending frees need to exclude other users.
    pub(crate) fn interrupt_tree(&mut self, txn_id: TxnId, root: PageId) -> StorageResult<bool> {
        let active = self.active_mut(txn_id)?;
        let Some(boundary) = active.open_action else { return Ok(false) };
        if active.interrupted_root.is_some()
            || !active.undo[boundary.undo_len..].iter().any(|entry| {
                matches!(
                    entry.kind,
                    UndoKind::Page { .. } | UndoKind::Allocation { state: Allocation::Free, .. }
                )
            })
        {
            return Ok(false);
        }
        active.interrupted_root = Some(root);
        Ok(true)
    }

    pub(crate) fn status(&self, txn_id: TxnId) -> TransactionStatus {
        if let Some(state) = self.pending_outcome(txn_id) {
            return match state.outcome {
                Outcome::Commit => TransactionStatus::CommitPending,
                Outcome::Rollback => TransactionStatus::RollbackPending,
            };
        }
        match self.transactions.get(&txn_id) {
            Some(active)
                if active.poisoned
                    || active.open_action.is_some()
                    || !matches!(active.progress, UndoProgress::Idle) =>
            {
                TransactionStatus::RollbackOnly
            }
            Some(_) => TransactionStatus::Active,
            None => TransactionStatus::Closed,
        }
    }

    pub(crate) fn require_readable(&self, txn_id: TxnId) -> StorageResult<()> {
        self.require_open()?;
        self.transaction(txn_id)?;
        if self.status(txn_id) != TransactionStatus::Active {
            return Err(invariant(InvariantViolation::TransactionPoisoned { txn_id }));
        }
        Ok(())
    }

    pub(crate) fn abandon(&mut self, txn_id: TxnId) {
        if self.transactions.contains_key(&txn_id) {
            self.abandoned = Some(txn_id);
        }
    }

    /// Trees created by this transaction remain entirely physically undoable.
    /// There is no surviving owner for pages from a retained split on such a tree.
    pub(crate) fn has_surviving_root(
        &self,
        txn_id: TxnId,
        incarnation: Lsn,
    ) -> StorageResult<bool> {
        let active = self.transaction(txn_id)?;
        // A caller can start a physical transaction before a different
        // transaction creates and commits this tree. Only our own root's
        // PageInit is on our undo stack; a later LSN alone is insufficient.
        Ok(incarnation < active.begin_lsn
            || active.undo.binary_search_by_key(&incarnation, |entry| entry.lsn).is_err())
    }

    pub(crate) fn begin_action(&mut self, txn_id: TxnId) -> StorageResult<ActionBoundary> {
        self.validate_transaction_write(txn_id)?;
        let active = self.active_mut(txn_id)?;
        if active.open_action.is_some() {
            return Err(invariant(InvariantViolation::UnfinishedTreeAction { txn_id }));
        }
        let boundary = ActionBoundary { undo_len: active.undo.len(), predecessor: active.head };
        active.open_action = Some(boundary);
        Ok(boundary)
    }

    pub(crate) fn complete_action(
        &mut self,
        log: &mut LogManager,
        txn_id: TxnId,
        boundary: ActionBoundary,
        inverse: Option<LogicalUndo>,
    ) -> StorageResult<()> {
        self.validate_transaction_write(txn_id)?;
        let active = self.active_mut(txn_id)?;
        if active.open_action != Some(boundary) {
            return Err(invariant(InvariantViolation::UnfinishedTreeAction { txn_id }));
        }
        if active.head == boundary.predecessor {
            active.open_action = None;
            return Ok(());
        }
        let kind = match inverse {
            Some(undo) => Kind::LogicalEdit { undo, undo_next_lsn: boundary.predecessor },
            None => Kind::SkipUndo { undo_next_lsn: boundary.predecessor },
        };
        let lsn = self
            .active_mut(txn_id)?
            .append(log, txn_id, &kind)
            .inspect_err(|_| self.record_failure(txn_id))?;
        let active = self.active_mut(txn_id)?;
        active.undo.truncate(boundary.undo_len);
        active.open_action = None;
        if let Kind::LogicalEdit { undo, .. } = kind {
            active.undo.push(UndoEntry {
                lsn,
                prev_lsn: boundary.predecessor,
                kind: UndoKind::Logical(undo),
            });
        }
        Ok(())
    }

    pub(crate) fn start_abort(&mut self, txn_id: TxnId) -> StorageResult<()> {
        self.active_mut(txn_id)?.poisoned = true;
        Ok(())
    }

    /// Append one CLR in undo order. A page CLR remains a pending redo
    /// dependency and stays on the undo stack until its cache install succeeds.
    pub(crate) fn prepare_undo(
        &mut self,
        log: &mut LogManager,
        txn_id: TxnId,
        savepoint: Option<TransactionSavepoint>,
    ) -> StorageResult<UndoStep> {
        if let Some(mark) = savepoint {
            self.validate_savepoint(mark)?;
        }
        self.transaction(txn_id)?;
        match self.pending_outcome(txn_id).map(|pending| pending.outcome) {
            Some(Outcome::Commit) => {
                return Err(invariant(InvariantViolation::TransactionPoisoned { txn_id }));
            }
            Some(Outcome::Rollback) if savepoint.is_none() => return Ok(UndoStep::Done),
            _ => {}
        }
        self.validate_can_append()?;
        let undo_len = savepoint.map_or(0, |savepoint| savepoint.undo_len);
        let active = self.active_mut(txn_id)?;
        if active.open_action.is_some_and(|boundary| active.undo.len() <= boundary.undo_len) {
            active.open_action = None;
            // Do not carry a quarantine into an older inverse: another
            // transaction may be unwinding the same trees in reverse order.
            if let Some(root) = active.interrupted_root.take() {
                return Ok(UndoStep::ReleaseTree(root));
            }
        }
        if undo_len == active.undo.len() {
            return Ok(UndoStep::Done);
        }
        if let UndoProgress::Installing(restore) = &active.progress {
            return Ok(UndoStep::Page(restore.clone()));
        }
        let Some(entry) = active.undo.last() else { return Ok(UndoStep::Done) };
        let next = entry.prev_lsn;
        match &entry.kind {
            UndoKind::Page { page_id, incarnation, undo } => {
                let (page_id, incarnation) = (*page_id, *incarnation);
                let record = Kind::PageCompensation {
                    page_id,
                    incarnation,
                    redo: undo.clone(),
                    undo_next_lsn: next,
                };
                let lsn = active.append(log, txn_id, &record)?;
                let Kind::PageCompensation { redo, .. } = record else {
                    return Err(invariant(InvariantViolation::WalLog {
                        message: "missing compensation redo".into(),
                    }));
                };
                let restore = PageRestore { page_id, incarnation, patch: redo, wal_flush_lsn: lsn };
                active.progress = UndoProgress::Installing(restore.clone());
                Ok(UndoStep::Page(restore))
            }
            UndoKind::Allocation { page_id, state } => {
                let (page_id, state) = (*page_id, state.inverse());
                active.append(
                    log,
                    txn_id,
                    &Kind::AllocationCompensation {
                        page_id,
                        allocated: state.is_reserved(),
                        undo_next_lsn: next,
                    },
                )?;
                state.defer_free(&mut active.pending_frees, page_id);
                active.undo.pop();
                Ok(UndoStep::Allocation)
            }
            UndoKind::Logical(inverse) => {
                active.progress = UndoProgress::WritingInverse;
                Ok(UndoStep::Logical {
                    inverse: inverse.clone(),
                    boundary: ActionBoundary {
                        undo_len: active.undo.len(),
                        predecessor: active.head,
                    },
                })
            }
        }
    }

    pub(crate) fn finish_page_undo(&mut self, txn_id: TxnId) -> StorageResult<()> {
        let active = self.active_mut(txn_id)?;
        debug_assert!(matches!(active.progress, UndoProgress::Installing(_)));
        active.progress = UndoProgress::Idle;
        active.undo.pop();
        Ok(())
    }

    pub(crate) fn finish_logical_undo(
        &mut self,
        log: &mut LogManager,
        txn_id: TxnId,
        boundary: ActionBoundary,
        completed: bool,
    ) -> StorageResult<()> {
        let active = self.active_mut(txn_id)?;
        let progress = std::mem::replace(&mut active.progress, UndoProgress::Idle);
        // Keep the physical prefix protected even if appending SkipUndo fails.
        active.open_action = Some(boundary);
        if !completed || !matches!(progress, UndoProgress::WritingInverse) {
            active.poisoned = true;
            return Ok(()); // The inverse's physical prefix is still undoable.
        }
        let index = boundary.undo_len - 1;
        let entry = &active.undo[index];
        debug_assert!(matches!(entry.kind, UndoKind::Logical(_)));
        let next = entry.prev_lsn;
        active
            .append(log, txn_id, &Kind::SkipUndo { undo_next_lsn: next })
            .inspect_err(|_| self.record_failure(txn_id))?;
        let active = self.active_mut(txn_id)?;
        active.undo.truncate(index);
        active.open_action = None;
        Ok(())
    }

    fn pending_outcome(&self, txn_id: TxnId) -> Option<PendingOutcome> {
        self.unflushed_outcome.filter(|pending| pending.txn_id == txn_id)
    }

    /// Append exactly once. Retain the pending state across I/O errors.
    pub(crate) fn prepare_outcome(
        &mut self,
        log: &mut LogManager,
        txn_id: TxnId,
        outcome: Outcome,
    ) -> StorageResult<Lsn> {
        let active = self.transaction(txn_id)?;
        match outcome {
            Outcome::Commit => {
                if active.open_action.is_some() || !matches!(active.progress, UndoProgress::Idle) {
                    return Err(invariant(InvariantViolation::UnfinishedTreeAction { txn_id }));
                }
            }
            Outcome::Rollback => {
                if self
                    .pending_outcome(txn_id)
                    .is_some_and(|pending| pending.outcome == Outcome::Commit)
                {
                    return Err(invariant(InvariantViolation::TransactionPoisoned { txn_id }));
                }
                debug_assert!(
                    active.undo.is_empty() && matches!(active.progress, UndoProgress::Idle)
                );
            }
        }
        let lsn = if let Some(pending) = self.unflushed_outcome {
            if pending.txn_id != txn_id || pending.outcome != outcome {
                return Err(invariant(InvariantViolation::UncertainTransactionOutcome {
                    txn_id: pending.txn_id,
                }));
            }
            pending.lsn
        } else {
            let record = match outcome {
                Outcome::Commit => {
                    self.validate_transaction_write(txn_id)?;
                    Kind::Commit
                }
                Outcome::Rollback => Kind::Rollback,
            };
            // An append error leaves the transaction rollback-only, without an
            // outcome LSN. Only a successful append can be retried as a flush.
            self.active_mut(txn_id)?.poisoned = true;
            let lsn = self.active_mut(txn_id)?.append(log, txn_id, &record)?;
            self.unflushed_outcome = Some(PendingOutcome { txn_id, outcome, lsn });
            lsn
        };
        Ok(lsn)
    }

    /// The caller still owns WAL ordering. Never publish frees based on
    /// mere write completion, or an acknowledgement for a different LSN.
    pub(crate) fn complete_outcome(
        &mut self,
        log: &LogManager,
        txn_id: TxnId,
    ) -> StorageResult<CompletedTransaction> {
        let pending = self
            .pending_outcome(txn_id)
            .filter(|pending| log.is_durable(pending.lsn))
            .ok_or_else(|| invariant(InvariantViolation::UncertainTransactionOutcome { txn_id }))?;
        let lsn = pending.lsn;
        let active = self.transactions.remove(&txn_id).ok_or_else(no_active_transaction)?;
        self.unflushed_outcome = None;
        Ok(CompletedTransaction { lsn, pending_frees: active.pending_frees })
    }

    fn active_mut(&mut self, txn_id: TxnId) -> StorageResult<&mut ActiveTransaction> {
        self.transactions.get_mut(&txn_id).ok_or_else(no_active_transaction)
    }

    fn transaction(&self, txn_id: TxnId) -> StorageResult<&ActiveTransaction> {
        if let Some(active) = self.transactions.get(&txn_id) {
            return Ok(active);
        }
        if self.transactions.len() == 1
            && let Some(&expected) = self.transactions.keys().next()
        {
            return Err(invariant(InvariantViolation::TransactionMismatch {
                expected,
                actual: txn_id,
            }));
        }
        Err(no_active_transaction())
    }
}

fn no_active_transaction() -> StorageError {
    invariant(InvariantViolation::NoActiveTransaction)
}

fn invariant(kind: InvariantViolation) -> StorageError {
    StorageError::Internal(InternalError::InvariantViolation(kind))
}
