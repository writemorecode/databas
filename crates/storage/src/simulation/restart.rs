//! Focused crash sweeps alongside the randomized workload. Cut power after
//! every recovery I/O, then check recovery from that intermediate state.

use std::{io, path::Path};

use crate::{
    PAGE_SIZE, Storage, StorageOptions, TreeId,
    disk_manager::LockedFile,
    error::{InternalError, InvariantViolation, StorageError},
    filesystem::{
        FileSystem, OpenMode,
        memory::{Effect, Fault, MemoryFs, Operation},
    },
    log_manager::{LogRecordKind, read_recovery_log},
    page::format::{PageHeader, PageKind},
    page_allocator::PageAllocator,
};

use super::{RunError, RunResult, oracle};

const DATABASE: &str = "restart.db";

// Regression for a WAL rename that reached the OS cache but whose directory
// sync failed. Found with seed 3 at event 118445.
pub(super) fn sweep_unpublished_wal() -> RunResult<()> {
    let fs = MemoryFs::default();
    let storage = open(&fs, OpenMode::CreateNew)?;
    let root = storage.write(crate::Transaction::create_tree)?;
    storage.write(|tx| tx.insert(root, b"key", b"committed"))?;
    let txn = storage.begin()?;
    txn.update(root, b"key", &[0x5c; 5000])?;
    storage.flush()?;

    fs.arm(Fault {
        skip: 0,
        effect: Effect::Error {
            operation: Operation::SyncDirectory,
            kind: io::ErrorKind::Other,
            after: false,
        },
    });
    if !matches!(storage.checkpoint(), Err(StorageError::Io(error)) if error.kind() == io::ErrorKind::Other)
        || fs.take_hit().is_none()
    {
        return Err(RunError::Mismatch(
            "checkpoint did not leave an unpublished WAL rename".into(),
        ));
    }
    let failed = fs.restart(false);
    drop(txn);
    drop(storage);
    sweep_recovery_cuts(&failed, "unpublished WAL", |_, storage| {
        let tree = storage.tree(root)?;
        let value = tree.get(b"key")?.map(|record| record.value().to_vec());
        if value.as_deref() != Some(b"committed") {
            return Err(RunError::Mismatch("lost the committed value".into()));
        }
        Ok(())
    })
}

// Each transaction edits one tree, then runs out of frames trying to
// allocate overflow storage while holding the opposite tree's leaf.
pub(super) fn check_crossed_rollbacks() -> RunResult<()> {
    let db = Storage::open_in(
        FileSystem::Memory(MemoryFs::default()),
        Path::new(DATABASE),
        StorageOptions { cache_frames: 1 },
        OpenMode::CreateNew,
    )?;
    let left = db.write(crate::Transaction::create_tree)?;
    let right = db.write(crate::Transaction::create_tree)?;
    let mut a = db.begin()?;
    let mut b = db.begin()?;
    a.insert(left, b"small", b"a")?;
    b.insert(right, b"small", b"b")?;
    for (tx, root) in [(&a, right), (&b, left)] {
        if !matches!(
            tx.insert(root, b"large", &[1; PAGE_SIZE * 3]),
            Err(StorageError::LimitExceeded(
                crate::error::LimitExceededError::CacheCapacityExhausted
            ))
        ) {
            return Err(RunError::Mismatch("expected overflow allocation to exhaust cache".into()));
        }
    }
    a.rollback()?;
    b.rollback()?;
    for root in [left, right] {
        let tree = db.tree(root)?;
        if tree.get(b"small")?.is_some() || tree.get(b"large")?.is_some() {
            return Err(RunError::Mismatch("crossed rollback left a record".into()));
        }
    }
    Ok(())
}

// Unlike the one-frame case, both splits have rewritten the original leaf
// when the second allocation fails. Each tree must stay closed until its
// owner restores that leaf, but not while it undoes its earlier insert.
pub(super) fn check_crossed_splits() -> RunResult<()> {
    let fs = MemoryFs::default();
    let db = open(&fs, OpenMode::CreateNew)?;
    let left = db.write(crate::Transaction::create_tree)?;
    let right = db.write(crate::Transaction::create_tree)?;
    let value = [0x5c; 499];
    for root in [left, right] {
        db.write(|tx| {
            for key in 1..=6 {
                tx.insert(root, &[key], &value)?;
            }
            Ok(())
        })?;
    }
    let mut a = db.begin()?;
    let mut b = db.begin()?;
    a.insert(left, &[7], &value)?;
    b.insert(right, &[7], &value)?;
    for (tx, root) in [(&a, right), (&b, left)] {
        fs.arm(Fault {
            skip: 1,
            effect: Effect::Error {
                operation: Operation::Resize,
                kind: io::ErrorKind::Other,
                after: false,
            },
        });
        if tx.insert(root, &[8], &value).is_ok() || fs.take_hit().is_none() {
            return Err(RunError::Mismatch("expected interrupted root split".into()));
        }
        if !matches!(db.validate_tree_page_formats(root.into()),
            Err(StorageError::Internal(InternalError::InvariantViolation(
                InvariantViolation::UnfinishedTreeAction { txn_id }
            ))) if txn_id == tx.id())
        {
            return Err(RunError::Mismatch("validation bypassed interrupted split".into()));
        }
    }
    if !matches!(a.rollback(), Err(StorageError::Internal(InternalError::InvariantViolation(
        InvariantViolation::UnfinishedTreeAction { txn_id }
    ))) if txn_id == b.id())
    {
        return Err(RunError::Mismatch("rollback bypassed interrupted split".into()));
    }
    db.validate_tree_page_formats(right.into())?;
    b.rollback()?;
    a.rollback()?;
    let rows =
        (1..=6).map(|key| (vec![key], value.to_vec())).collect::<super::workload::Contents>();
    oracle::reconcile(&db, &[left, right], &mut vec![rows.clone(), rows], None)?;
    Ok(())
}

// Seed 42, event 32183: a late commit could republish pages already
// retired by another transaction's merge. Cut recovery on both sides of
// the late outcome, with a durable bitmap from before the split.
pub(super) fn sweep_shared_tree() -> RunResult<()> {
    let fs = MemoryFs::default();
    let storage = open(&fs, OpenMode::CreateNew)?;
    let root = storage.write(crate::Transaction::create_tree)?;
    let value = [0x5c; 499];
    storage.write(|tx| {
        for key in 1..=7 {
            tx.insert(root, &[key], &value)?;
        }
        Ok(())
    })?;
    storage.checkpoint()?;
    check_layout(&fs, root, PageKind::RawLeaf, 1)?;

    let mut splitter = storage.begin()?;
    splitter.insert(root, &[8], &value)?;
    if storage.simulation_allocated_pages()?.len() != 3 {
        return Err(RunError::Mismatch("expected a root split".into()));
    }
    storage.write(|tx| {
        for key in 1..=7 {
            tx.delete(root, &[key])?;
        }
        Ok(())
    })?;
    let mut expected = vec![super::workload::Contents::new()];
    sweep_recovery_cuts(&fs, "shared merge before splitter commit", |_, db| {
        oracle::reconcile(db, &[root], &mut expected, None)?;
        Ok(())
    })?;
    splitter.commit()?;
    expected[0].insert(vec![8], value.to_vec());
    oracle::reconcile(&storage, &[root], &mut expected, None)?;
    sweep_recovery_cuts(&fs, "shared merge after splitter commit", |_, db| {
        oracle::reconcile(db, &[root], &mut expected, None)?;
        Ok(())
    })
}

pub(super) fn sweep_retained_structure() -> RunResult<()> {
    let fs = MemoryFs::default();
    let storage = open(&fs, OpenMode::CreateNew)?;
    let root = storage.write(crate::Transaction::create_tree)?;
    let value = [0x5c; 499];
    let mut expected = vec![(1..=6).map(|key| (vec![key], value.to_vec())).collect()];
    for key in 1..=6 {
        storage.write(|tx| tx.insert(root, &[key], &value))?;
    }
    storage.checkpoint()?;

    let mut txn = storage.begin()?;
    let savepoint = txn.savepoint()?;
    txn.insert(root, &[7], &value)?;
    let before_split = txn.savepoint()?;
    fs.arm(Fault {
        skip: 0,
        effect: Effect::Error {
            operation: Operation::Resize,
            kind: io::ErrorKind::Other,
            after: false,
        },
    });
    if txn.insert(root, &[8], &value).is_ok() || fs.take_hit().is_none() {
        return Err(RunError::Mismatch("resize fault did not interrupt the split".into()));
    }
    if !matches!(
        txn.commit(),
        Err(StorageError::Internal(InternalError::InvariantViolation(
            InvariantViolation::UnfinishedTreeAction { .. }
        )))
    ) {
        return Err(RunError::Mismatch("commit did not reject an unfinished split".into()));
    }
    txn.rollback_to(&before_split)?;
    txn.insert(root, &[8], &value)?; // Splits before inserting; moves the earlier row too.
    storage.checkpoint()?; // WAL retained for undo even though the pages are durable.
    let probe = FileSystem::Memory(fs.fork_for_recovery());
    let path = Path::new(DATABASE);
    let identity = probe
        .open(path, OpenMode::Existing)
        .and_then(|file| file.identity())
        .map_err(StorageError::from)?;
    let scan = read_recovery_log(&probe, path, identity).map_err(StorageError::from)?;
    if !scan.records.iter().any(|record| matches!(record.kind, LogRecordKind::PageUpdate { .. }))
        || scan.redo_from != scan.last_assigned_lsn + 1
    {
        return Err(RunError::Mismatch(
            "checkpoint did not separate its redo and undo horizons".into(),
        ));
    }
    check_layout(&fs, root, PageKind::RawInterior, 3)?;
    sweep_recovery_cuts(&fs, "retained split", |fs, storage| {
        oracle::reconcile(storage, &[root], &mut expected, None)?;
        check_layout(fs, root, PageKind::RawInterior, 3)
    })?;

    txn.rollback_to(&savepoint)?;
    txn.commit()?;
    storage.checkpoint()?;
    oracle::reconcile(&storage, &[root], &mut expected, None)?;
    check_layout(&fs, root, PageKind::RawInterior, 3)?;

    let mut txn = storage.begin()?;
    txn.update(root, &[6], &[0x11; 499])?;
    txn.delete(root, &[1])?; // Merges and shrinks the root without preserving old slots.
    storage.checkpoint()?;
    // Unlinked children must not be reusable while the transaction is open.
    check_layout(&fs, root, PageKind::RawLeaf, 3)?;
    sweep_recovery_cuts(&fs, "retained merge", |fs, storage| {
        oracle::reconcile(storage, &[root], &mut expected, None)?;
        check_layout(fs, root, PageKind::RawLeaf, 1)
    })?;
    txn.rollback()?;
    storage.checkpoint()?;
    oracle::reconcile(&storage, &[root], &mut expected, None)?;
    check_layout(&fs, root, PageKind::RawLeaf, 1)?;

    let mut txn = storage.begin()?;
    let newborn_root = txn.create_tree()?;
    for key in 1..=8 {
        txn.insert(newborn_root, &[key], &value)?;
    }
    storage.checkpoint()?;
    check_layout(&fs, newborn_root, PageKind::RawInterior, 4)?;
    txn.rollback()?;
    storage.checkpoint()?;
    check_layout(&fs, root, PageKind::RawLeaf, 1)
}

/// Overflow rebuilds exceed the small cache and force fragments of the open
/// split to WAL. Cut during the action, not just after its completion record.
pub(super) fn sweep_split_prefixes() -> RunResult<()> {
    let fs = MemoryFs::default();
    let storage = open(&fs, OpenMode::CreateNew)?;
    let root = storage.write(crate::Transaction::create_tree)?;
    let value = [0x53; 8000];
    let mut expected = vec![(1..=7).map(|key| (vec![key], value.to_vec())).collect()];
    for key in 1..=7 {
        storage.write(|tx| tx.insert(root, &[key], &value))?;
    }
    storage.checkpoint()?;
    check_layout(&fs, root, PageKind::RawLeaf, 15)?;

    let run_split = |fs: &MemoryFs, cut| -> RunResult<u64> {
        let storage = open(fs, OpenMode::Existing)?;
        let txn = storage.begin()?;
        let before = fs.io_count();
        if let Some(skip) = cut {
            fs.arm(Fault { skip, effect: Effect::PowerLoss { after: true } });
            let _ = txn.insert(root, &[8], &value);
            if fs.take_hit().is_none() {
                return Err(RunError::Mismatch(format!("split cut {skip} did not trigger")));
            }
        } else {
            txn.insert(root, &[8], &value)?;
        }
        Ok(fs.io_count() - before)
    };

    let calls = run_split(&fs.fork_for_recovery(), None)?;
    for cut in 0..calls {
        let device = fs.fork_for_recovery();
        run_split(&device, Some(cut))?;
        let restarted = device.restart(true);
        let mut check = || -> RunResult<()> {
            let storage = open(&restarted, OpenMode::Existing)?;
            oracle::reconcile(&storage, &[root], &mut expected, None)?;
            let (kind, reserved) = read_layout(&restarted, root)?;
            if (kind, reserved) != (PageKind::RawLeaf as u8, 15)
                && (kind, reserved) != (PageKind::RawInterior as u8, 17)
            {
                return Err(RunError::Mismatch(format!(
                    "unexpected split layout tag {kind} with {reserved} reservations"
                )));
            }
            Ok(())
        };
        check().map_err(|error| RunError::Mismatch(format!("split prefix cut {cut}: {error}")))?;
    }
    Ok(())
}

fn check_layout(fs: &MemoryFs, root: TreeId, kind: PageKind, reserved: usize) -> RunResult<()> {
    let (actual_kind, actual) = read_layout(fs, root)?;
    if actual_kind != kind as u8 || actual != reserved {
        return Err(RunError::Mismatch(format!(
            "expected {kind:?} root and {reserved} reserved pages, got tag {actual_kind} and {actual}",
        )));
    }
    Ok(())
}

fn read_layout(fs: &MemoryFs, root: TreeId) -> RunResult<(u8, usize)> {
    let fs = FileSystem::Memory(fs.fork_for_recovery());
    let path = Path::new(DATABASE);
    let mut disk = LockedFile::open(&fs, path, OpenMode::Existing)
        .map_err(StorageError::from)?
        .prepare(&fs, path)?
        .install()
        .map_err(StorageError::from)?;
    let mut page = [0; PAGE_SIZE];
    disk.read_page(root.into(), &mut page).map_err(StorageError::from)?;
    let allocator = PageAllocator::load(&mut disk)?;
    let actual = (0..disk.page_count())
        .filter(|&id| !PageAllocator::is_metadata(id) && allocator.is_allocated(id))
        .count();
    Ok((PageHeader::view(&page).kind, actual))
}

fn sweep_recovery_cuts(
    base: &MemoryFs,
    scenario: &str,
    mut verify: impl FnMut(&MemoryFs, &Storage) -> RunResult<()>,
) -> RunResult<()> {
    let probe = base.fork_for_recovery();
    let before = probe.io_count();
    drop(open(&probe, OpenMode::Existing)?);
    let recovery_calls = probe.io_count() - before;

    for skip in 0..recovery_calls {
        let fs = base.fork_for_recovery();
        fs.arm(Fault { skip, effect: Effect::PowerLoss { after: true } });
        let first = open(&fs, OpenMode::Existing);
        if fs.take_hit().is_none() {
            return Err(RunError::Mismatch(format!(
                "{scenario}: recovery cut {skip} did not trigger"
            )));
        }
        let restarted = fs.restart(true);
        drop(first);
        open(&restarted, OpenMode::Existing)
            .map_err(RunError::from)
            .and_then(|storage| verify(&restarted, &storage))
            .map_err(|error| {
                RunError::Mismatch(format!("{scenario}: restart after cut {skip}: {error}"))
            })?;
    }
    Ok(())
}

fn open(fs: &MemoryFs, mode: OpenMode) -> Result<Storage, StorageError> {
    Storage::open_in(
        FileSystem::Memory(fs.clone()),
        Path::new(DATABASE),
        StorageOptions { cache_frames: 16 },
        mode,
    )
}

pub(super) fn check_deep_tree_repair() -> RunResult<()> {
    let fs = MemoryFs::default();
    let storage = open(&fs, OpenMode::CreateNew)?;
    let root = storage.write(crate::Transaction::create_tree)?;
    let mut expected = vec![super::workload::Contents::new()];
    let keys: Vec<_> = (0u16..640)
        .map(|index| {
            let mut key = index.to_be_bytes().to_vec();
            if index % 20 != 3 {
                key.resize(850, 0x7d);
            }
            key
        })
        .collect();
    storage.write(|tx| {
        for key in &keys {
            let value = vec![0x31; 510usize.saturating_sub(key.len())];
            tx.insert(root, key, &value)?;
            expected[0].insert(key.clone(), value);
        }
        Ok(())
    })?;
    if super::topology::verify(&storage, &[root])? < 2 {
        return Err(RunError::Mismatch("deep tree has fewer than three levels".into()));
    }
    oracle::reconcile(&storage, &[root], &mut expected, None)?;
    storage.checkpoint()?;

    let mut txn = storage.begin()?;
    let (visits, _) = storage.simulation_page_visits();
    txn.delete(root, &keys[40])?;
    if storage.simulation_page_visits().0 - visits >= 150 {
        return Err(RunError::Mismatch("single-row deletion visited too many pages".into()));
    }
    txn.rollback()?;
    oracle::reconcile(&storage, &[root], &mut expected, None)?;

    let before_growth = storage.simulation_page_visits().1;
    for index in (3..keys.len()).step_by(20) {
        storage.write(|tx| tx.delete(root, &keys[index]))?;
        expected[0].remove(&keys[index]);
    }
    oracle::reconcile(&storage, &[root], &mut expected, None)?;

    if storage.simulation_page_visits().1 == before_growth {
        return Err(RunError::Mismatch(
            "deleting short maxima did not split an interior node".into(),
        ));
    }

    let loser = storage.begin()?;
    for index in (0..keys.len()).rev() {
        if expected[0].contains_key(&keys[index]) {
            loser.delete(root, &keys[index])?;
        }
    }
    storage.flush()?;
    let restarted = fs.restart(true);
    drop(loser);
    drop(storage);
    let storage = open(&restarted, OpenMode::Existing)?;
    oracle::reconcile(&storage, &[root], &mut expected, None)?;

    storage.write(|tx| {
        for key in expected[0].keys() {
            tx.delete(root, key)?;
        }
        Ok(())
    })?;
    expected[0].clear();
    oracle::reconcile(&storage, &[root], &mut expected, None)?;
    if super::topology::verify(&storage, &[root])? != 0 {
        return Err(RunError::Mismatch("empty tree did not collapse to its root".into()));
    }
    Ok(())
}
