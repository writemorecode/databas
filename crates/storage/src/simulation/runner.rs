use std::{io, path::Path};

use crate::{
    Storage, StorageOptions, TransactionStatus, TreeId,
    error::StorageError,
    filesystem::{
        FileSystem, OpenMode,
        memory::{Effect, Fault, Hit, MemoryFs, Operation},
    },
};

use super::{
    RunError, RunResult, Trace, oracle,
    workload::{self, CLIENTS, Changes, Client, Command, Contents, Rng, TREES, Transaction},
};

const DATABASE: &str = "storage.db";
const OPTIONS: StorageOptions = StorageOptions { cache_frames: 64 };

pub struct Simulation {
    rng: Rng,
    faults: Rng,
    fs: MemoryFs,
    storage: Option<Storage>,
    roots: Vec<TreeId>,
    clients: Vec<Client>,
    model: Vec<Contents>,
    pending_commit: Option<Changes>,
    recovery_cuts_left: u64,
    checkpoint_at: u64,
    writeback_at: u64,
    fault_at: u64,
    stats: Stats,
}

#[derive(Default)]
struct Stats {
    gets: u64,
    sets: u64,
    deletes: u64,
    commits: u64,
    rollbacks: u64,
    savepoint_rollbacks: u64,
    checkpoints: u64,
    partial_checkpoints: u64,
    writebacks: u64,
    short_io: u64,
    io_errors: u64,
    power_losses: u64,
    recoveries: u64,
    interrupted_commits_kept: u64,
    interrupted_commits_lost: u64,
    recovery_cuts: u64,
}

impl Simulation {
    pub fn new(seed: u64) -> RunResult<Self> {
        super::compatibility::check_incompatible_opens()?;
        super::compatibility::check_baseline_images()?;
        super::compatibility::check_malformed_pages()?;
        oracle::check_bounded_scans()?;
        super::doublewrite::sweep_repair()?;
        check_outcome_retries()?;
        check_savepoint_ownership()?;
        check_shared_leaf_undo()?;
        check_retired_split_pages()?;
        super::pager::check()?;
        super::restart::sweep_unpublished_wal()?;
        super::restart::sweep_retained_structure()?;
        super::restart::sweep_split_prefixes()?;
        super::restart::check_deep_tree_repair()?;
        let mut rng = Rng::new(seed);
        let fs = MemoryFs::default();
        let storage = open(&fs, OpenMode::CreateNew)?;
        let root = storage.write(crate::Transaction::create_tree)?;
        storage.write(|tx| tx.insert(root, b"implicit transaction", &[0x45; 5000]))?;
        storage.write(|tx| tx.update(root, b"implicit transaction", b"short value"))?;
        storage.write(|tx| tx.delete(root, b"implicit transaction"))?;
        let mut roots = vec![root];
        storage.write(|tx| {
            for _ in 1..TREES {
                roots.push(tx.create_tree()?);
            }
            Ok(())
        })?;
        storage.checkpoint()?;
        let faults = Rng::new(rng.next());
        let clients = (0..CLIENTS).map(|_| Client::new(rng.next())).collect();
        Ok(Self {
            rng,
            faults,
            fs,
            storage: Some(storage),
            roots,
            clients,
            model: vec![Contents::new(); TREES],
            pending_commit: None,
            recovery_cuts_left: 0,
            checkpoint_at: 1_500,
            writeback_at: 120,
            fault_at: 3_000,
            stats: Stats::default(),
        })
    }

    pub fn step(&mut self, event: u64, trace: &Trace) -> RunResult<()> {
        let (client_at, client) = self
            .clients
            .iter()
            .enumerate()
            .map(|(id, client)| (client.ready, id))
            .min()
            .ok_or_else(|| RunError::Mismatch("simulation has no clients".into()))?;
        let now = client_at.min(self.checkpoint_at).min(self.writeback_at).min(self.fault_at);
        if self.storage.is_none() {
            trace.event(event, now, format_args!("reopen after simulated outage"));
            return self.recover(now, trace);
        }
        if now == self.fault_at {
            self.fault_at = now + 2_500 + self.faults.below(12_000);
            if self.fs.armed() {
                trace.event(event, now, format_args!("fault still armed"));
            } else {
                let fault = self.next_fault();
                trace.event(event, now, format_args!("arm {fault:?}"));
                self.fs.arm(fault);
            }
            return Ok(());
        }
        if now == self.writeback_at {
            self.writeback_at = now + 50 + self.rng.below(250);
            trace.event(event, now, format_args!("background writeback"));
            self.fs.writeback(self.rng.next(), 1 + self.rng.index(56));
            if self.rng.chance(8) {
                self.fs.writeback_directory(Path::new(DATABASE));
            }
            self.stats.writebacks += 1;
            return Ok(());
        }

        if now == self.checkpoint_at {
            self.checkpoint_at = now + 850 + self.rng.below(2_800);
            trace.event(event, now, format_args!("checkpoint"));
            let result = self.engine()?.checkpoint().map(|outcome| {
                self.stats.checkpoints += 1;
                if outcome == crate::CheckpointOutcome::Partial {
                    self.stats.partial_checkpoints += 1;
                }
            });
            return self.complete(result.map_err(RunError::from), None, trace);
        }

        let command = self.clients[client].plan(client);
        trace.event(event, now, format_args!("client {client} {command:?}"));
        self.clients[client].ready = now + self.clients[client].delay(&command);
        let commit = matches!(command, Command::Commit).then_some(client);
        let result = self.execute_command(client, command, trace);
        self.complete(result, commit, trace)
    }

    fn next_fault(&mut self) -> Fault {
        let rng = &mut self.faults;
        let effect = match rng.below(12) {
            0..=4 => Effect::PowerLoss { after: rng.chance(2) },
            5..=7 => Effect::Short {
                operation: if rng.chance(2) { Operation::Read } else { Operation::Write },
                limit: 1 + rng.index(2_048),
            },
            8 => Effect::Error {
                operation: Operation::Read,
                kind: io::ErrorKind::Other,
                after: false,
            },
            9 => Effect::Error {
                operation: Operation::Write,
                kind: io::ErrorKind::StorageFull,
                after: false,
            },
            10 => Effect::Error {
                operation: Operation::SyncFile,
                kind: io::ErrorKind::Other,
                after: rng.chance(2),
            },
            _ => Effect::Error {
                operation: if rng.chance(2) { Operation::Rename } else { Operation::SyncDirectory },
                kind: io::ErrorKind::Other,
                after: false,
            },
        };
        let skip = match effect {
            Effect::Error { operation: Operation::Rename | Operation::SyncDirectory, .. } => 0,
            _ => rng.below(24),
        };
        Fault { skip, effect }
    }

    fn execute_command(&mut self, client: usize, command: Command, trace: &Trace) -> RunResult<()> {
        // Simulate strict key ownership without a relational dependency.
        // Skip a contended operation instead of blocking the event loop.
        // Reservations survive savepoint undo, but clients may now interleave
        // on the same leaves through splits, aborts and power losses.
        if let Command::Get { tree, key }
        | Command::Set { tree, key, .. }
        | Command::Delete { tree, key } = command
        {
            let conflict = self.clients.iter().enumerate().any(|(i, other)| {
                i != client
                    && other
                        .transaction
                        .as_ref()
                        .is_some_and(|tx| tx.reserved.contains(&(tree, key)))
            });
            let tx = transaction(&mut self.clients[client])?;
            if conflict {
                trace.note(format_args!("client {client} skipped busy key {tree}:{key}"));
                tx.remaining -= 1;
                return Ok(());
            }
            tx.reserved.insert((tree, key));
        }
        match command {
            Command::Begin { trees, remaining, read_heavy } => {
                let physical = self.engine()?.begin()?;
                self.clients[client].transaction = Some(Transaction {
                    physical,
                    trees,
                    writes: Changes::new(),
                    reserved: Default::default(),
                    savepoint: None,
                    remaining,
                    read_heavy,
                });
            }
            Command::Commit => {
                transaction(&mut self.clients[client])?.physical.commit()?;
            }
            Command::Rollback => {
                transaction(&mut self.clients[client])?.physical.rollback()?;
                self.clients[client].transaction = None;
                self.stats.rollbacks += 1;
            }
            Command::Savepoint => {
                let tx = transaction(&mut self.clients[client])?;
                tx.savepoint = Some((tx.physical.savepoint()?, tx.writes.clone()));
                tx.remaining -= 1;
            }
            Command::RollbackToSavepoint => {
                let tx = transaction(&mut self.clients[client])?;
                let (savepoint, writes) = tx
                    .savepoint
                    .take()
                    .ok_or_else(|| RunError::Mismatch("client has no savepoint".into()))?;
                tx.physical.rollback_to(&savepoint)?;
                tx.writes = writes;
                tx.remaining -= 1;
                self.stats.savepoint_rollbacks += 1;
            }
            Command::Get { tree, key } => {
                let result = self.access(client, tree, key)?;
                let tx = transaction(&mut self.clients[client])?;
                let encoded = workload::key(key);
                let expected = tx
                    .writes
                    .get(&(tree, encoded.clone()))
                    .map_or_else(|| self.model[tree].get(&encoded), Option::as_ref);
                if result.as_ref() != expected {
                    return Err(RunError::Mismatch(format!(
                        "client {client} GET tree {tree} key {key}, expected length {:?}, got {:?}",
                        expected.map(Vec::len),
                        result.as_ref().map(Vec::len),
                    )));
                }
                self.stats.gets += 1;
            }
            Command::Set { tree, key, len, token } => {
                let prior = self.access(client, tree, key)?;
                let value = workload::value(len, token);
                let key = workload::key(key);
                let tx = transaction(&mut self.clients[client])?;
                let root = self.roots[tree];
                if prior.is_some() {
                    tx.physical.update(root, &key, &value)?;
                } else {
                    tx.physical.insert(root, &key, &value)?;
                }
                tx.writes.insert((tree, key), Some(value));
                self.stats.sets += 1;
            }
            Command::Delete { tree, key } => {
                let prior = self.access(client, tree, key)?;
                let tx = transaction(&mut self.clients[client])?;
                let key = workload::key(key);
                if prior.is_some() {
                    tx.physical.delete(self.roots[tree], &key)?;
                }
                tx.writes.insert((tree, key), None);
                self.stats.deletes += 1;
            }
        }
        Ok(())
    }

    fn access(&mut self, client: usize, tree: usize, key: u64) -> RunResult<Option<Vec<u8>>> {
        let tx = transaction(&mut self.clients[client])?;
        tx.remaining -= 1;
        let encoded = workload::key(key);
        if !tx.uses(tree) {
            return Err(RunError::Mismatch(format!("transaction does not own tree {tree}")));
        }
        let result = tx.physical.tree(self.roots[tree])?.get(&encoded)?;
        Ok(result.map(|record| record.value().to_vec()))
    }

    fn engine(&self) -> RunResult<&Storage> {
        self.storage.as_ref().ok_or_else(|| RunError::Mismatch("storage is offline".into()))
    }

    fn complete(
        &mut self,
        result: RunResult<()>,
        commit: Option<usize>,
        trace: &Trace,
    ) -> RunResult<()> {
        let hit = self.take_hit(trace);
        let power_loss = hit.is_some_and(|hit| matches!(hit.effect, Effect::PowerLoss { .. }));
        let io_error = match (&result, hit.map(|hit| hit.effect)) {
            (Err(RunError::Storage(StorageError::Io(error))), Some(Effect::Error { kind, .. })) => {
                error.kind() == kind
            }
            _ => false,
        };
        if power_loss || io_error {
            if let Some(client) = commit {
                self.pending_commit = self.clients[client]
                    .transaction
                    .as_mut()
                    .map(|tx| std::mem::take(&mut tx.writes));
            }
            self.recovery_cuts_left =
                if self.faults.chance(9) { 1 + self.faults.below(3) } else { 0 };
            self.restart(power_loss);
            return Ok(());
        }
        result?;
        if let Some(client) = commit {
            let tx = self.clients[client]
                .transaction
                .take()
                .ok_or_else(|| RunError::Mismatch("committing client has no transaction".into()))?;
            oracle::apply(&mut self.model, tx.writes);
            self.stats.commits += 1;
        }
        Ok(())
    }

    fn restart(&mut self, power_loss: bool) {
        self.fs = self.fs.restart(power_loss);
        for client in &mut self.clients {
            client.transaction = None;
        }
        self.storage = None;
    }

    fn recover(&mut self, now: u64, trace: &Trace) -> RunResult<()> {
        if self.recovery_cuts_left > 0 {
            self.recovery_cuts_left -= 1;
            // Measure this restart without mutating the real device. A fixed
            // small skip only exercises opening/scanning, missing redo and undo.
            let probe = self.fs.fork_for_recovery();
            let before = probe.io_count();
            let _storage = open(&probe, OpenMode::Existing)?;
            let calls = probe.io_count() - before;
            let fault = Fault {
                skip: self.faults.below(calls),
                effect: Effect::PowerLoss { after: self.faults.chance(2) },
            };
            trace.note(format_args!("arm during recovery ({calls} calls) {fault:?}"));
            self.fs.arm(fault);
        }
        let opened = open(&self.fs, OpenMode::Existing);
        if self.take_hit(trace).is_some() {
            self.stats.recovery_cuts += 1;
            self.restart(true);
            return Ok(());
        }
        self.fs.disarm();
        self.recovery_cuts_left = 0;
        let storage = opened?;
        let pending = self.pending_commit.take();
        let ambiguous = pending.is_some();
        let kept = oracle::reconcile(&storage, &self.roots, &mut self.model, pending)?;
        if ambiguous {
            if kept {
                self.stats.interrupted_commits_kept += 1;
            } else {
                self.stats.interrupted_commits_lost += 1;
            }
        }
        self.stats.recoveries += 1;
        trace.note(format_args!("recovered {} trees", self.roots.len()));
        self.storage = Some(storage);
        for client in &mut self.clients {
            client.ready = client.ready.max(now) + client.rng.below(250);
        }
        Ok(())
    }

    fn take_hit(&mut self, trace: &Trace) -> Option<Hit> {
        let hit = self.fs.take_hit()?;
        trace.note(format_args!("I/O #{} {:?}, {:?}", hit.io, hit.operation, hit.effect));
        match hit.effect {
            Effect::PowerLoss { .. } => self.stats.power_losses += 1,
            Effect::Short { .. } => self.stats.short_io += 1,
            Effect::Error { .. } => self.stats.io_errors += 1,
        }
        Some(hit)
    }

    pub fn summary(&self) -> String {
        let s = &self.stats;
        format!(
            "{} gets, {} sets, {} deletes, {} commits, {} rollbacks, {} savepoint rollbacks, {} checkpoints ({} partial), {} writeback events, {} I/O calls, {} short I/O faults, {} I/O errors, {} power losses ({} during recovery), {} verified recoveries, {} interrupted commits visible and {} unchanged",
            s.gets,
            s.sets,
            s.deletes,
            s.commits,
            s.rollbacks,
            s.savepoint_rollbacks,
            s.checkpoints,
            s.partial_checkpoints,
            s.writebacks,
            self.fs.io_count(),
            s.short_io,
            s.io_errors,
            s.power_losses,
            s.recovery_cuts,
            s.recoveries,
            s.interrupted_commits_kept,
            s.interrupted_commits_lost,
        )
    }
}

// Report a sync error *after* the outcome reached storage. The only legal
// completion is a retry of that outcome, with no additional WAL records.
fn check_outcome_retries() -> RunResult<()> {
    for commit in [true, false] {
        let fs = MemoryFs::default();
        let storage = open(&fs, OpenMode::CreateNew)?;
        let mut txn = storage.begin()?;
        let root = txn.create_tree()?;
        let finish = |txn: &mut crate::Transaction, commit| {
            if commit { txn.commit() } else { txn.rollback() }
        };
        let last_lsn = || {
            let probe = FileSystem::Memory(fs.fork_for_recovery());
            let path = Path::new(DATABASE);
            let identity = probe.open(path, OpenMode::Existing)?.identity()?;
            crate::log_manager::read_recovery_log(&probe, path, identity)
                .map(|log| log.last_assigned_lsn)
                .map_err(StorageError::from)
        };
        fs.arm(Fault {
            skip: 0,
            effect: Effect::Error {
                operation: Operation::SyncFile,
                kind: io::ErrorKind::Other,
                after: true,
            },
        });
        if !matches!(finish(&mut txn, commit), Err(StorageError::Io(error)) if error.kind() == io::ErrorKind::Other)
            || fs.take_hit().is_none()
        {
            return Err(RunError::Mismatch("outcome sync fault did not fire".into()));
        }
        let pending = last_lsn()?;
        if txn.status()?
            != if commit {
                TransactionStatus::CommitPending
            } else {
                TransactionStatus::RollbackPending
            }
            || storage.begin().is_ok()
            || finish(&mut txn, !commit).is_ok()
        {
            return Err(RunError::Mismatch(
                "uncertain outcome did not block conflicting work".into(),
            ));
        }
        finish(&mut txn, commit)?;
        if last_lsn()? != pending
            || txn.status()? != TransactionStatus::Closed
            || storage.tree_root_is_allocated(root.into())? != commit
        {
            return Err(RunError::Mismatch(
                "outcome retry appended or finalized incorrectly".into(),
            ));
        }
    }
    Ok(())
}

// Seed 42, event 32183: a late outcome re-published a reservation that
// another transaction's retained merge had already freed. Exercise both
// publication paths, including replay from a pre-split bitmap.
fn check_retired_split_pages() -> RunResult<()> {
    let fs = MemoryFs::default();
    let storage = open(&fs, OpenMode::CreateNew)?;
    let root = storage.write(crate::Transaction::create_tree)?;
    for key in 0..32u8 {
        let mut splitter = storage.begin()?;
        splitter.insert(root, &[key], &[key; 480])?;
        if storage.simulation_allocated_pages()?.len() == 1 {
            splitter.commit()?;
            continue;
        }
        storage.write(|other| {
            for previous in 0..key {
                other.delete(root, &[previous])?;
            }
            Ok(())
        })?;
        if storage.simulation_allocated_pages()?.len() != 1 {
            return Err(RunError::Mismatch("expected split pages to be retired".into()));
        }
        splitter.commit()?;
        super::topology::verify(&storage, &[root])?;
        let reopened = open(&fs.restart(true), OpenMode::Existing)?;
        super::topology::verify(&reopened, &[root])?;
        return Ok(());
    }
    Err(RunError::Mismatch("expected leaf to split".into()))
}

// Both clients start on one leaf. The winner forces splits while the
// loser owns an overflow edit; neither savepoint nor abort may erase it.
fn check_shared_leaf_undo() -> RunResult<()> {
    let fs = MemoryFs::default();
    let storage = open(&fs, OpenMode::CreateNew)?;
    // Begin before the creator commits: the new root still survives this
    // older transaction's rollback and requires logical, not physical, undo.
    let mut loser = storage.begin()?;
    let root = storage.write(|tx| {
        let root = tx.create_tree()?;
        tx.insert(root, &[0], b"initial")?;
        Ok(root)
    })?;
    loser.update(root, &[0], &[3; 6000])?;
    let mark = loser.savepoint()?;
    loser.delete(root, &[0])?;
    storage.write(|winner| {
        for k in 1..=100u8 {
            winner.insert(root, &[k], &[k; 200])?;
        }
        Ok(())
    })?;
    loser.rollback_to(&mark)?;
    if storage.tree(root)?.get(&[0])?.is_none_or(|r| r.value() != [3; 6000]) {
        return Err(RunError::Mismatch("lost overflow value during savepoint undo".into()));
    }
    loser.rollback()?;
    let tree = storage.tree(root)?;
    if tree.get(&[0])?.is_none_or(|r| r.value() != b"initial") {
        return Err(RunError::Mismatch("lost original value during abort".into()));
    }
    for k in 1..=100u8 {
        if tree.get(&[k])?.is_none_or(|r| r.value() != [k; 200]) {
            return Err(RunError::Mismatch("rollback erased another transaction's row".into()));
        }
    }
    Ok(())
}

fn check_savepoint_ownership() -> RunResult<()> {
    let fs = MemoryFs::default();
    let storage = open(&fs, OpenMode::CreateNew)?;
    let other = open(&MemoryFs::default(), OpenMode::CreateNew)?;
    let mut txn = storage.begin()?;
    let mut unrelated = other.begin()?;
    let begin = txn.savepoint()?;
    if unrelated.id() != txn.id() || unrelated.rollback_to(&begin).is_ok() {
        return Err(RunError::Mismatch("accepted a savepoint from a different engine".into()));
    }
    unrelated.rollback()?;

    let root = txn.create_tree()?;
    let empty = txn.savepoint()?;
    txn.insert(root, b"before", b"first")?;
    let stale = txn.savepoint()?;
    txn.rollback_to(&empty)?;
    txn.insert(root, b"after", b"second")?;
    if txn.rollback_to(&stale).is_ok() || txn.status()? != TransactionStatus::Active {
        return Err(RunError::Mismatch(
            "stale savepoint was accepted or poisoned the transaction".into(),
        ));
    }
    txn.rollback_to(&empty)?;
    txn.rollback_to(&empty)?;
    txn.commit()?;

    let abandoned = storage.begin()?;
    abandoned.insert(root, b"abandoned", b"row")?;
    drop(abandoned);
    if storage.tree(root)?.get(b"abandoned")?.is_some() {
        return Err(RunError::Mismatch("abandoned transaction left changes visible".into()));
    }
    Ok(())
}

fn open(fs: &MemoryFs, mode: OpenMode) -> Result<Storage, StorageError> {
    Storage::open_in(FileSystem::Memory(fs.clone()), Path::new(DATABASE), OPTIONS, mode)
}

fn transaction(client: &mut Client) -> RunResult<&mut Transaction> {
    client
        .transaction
        .as_mut()
        .ok_or_else(|| RunError::Mismatch("client has no transaction".into()))
}
