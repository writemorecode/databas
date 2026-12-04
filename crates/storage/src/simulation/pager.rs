use std::{io, path::Path, sync::mpsc, thread, time::Duration};

use crate::{
    CheckpointOutcome, Storage, StorageOptions, Transaction, TreeId,
    error::StorageError,
    filesystem::{
        FileSystem, OpenMode,
        memory::{Effect, Fault, MemoryFs, Operation},
    },
};

use super::{RunError, RunResult};

const PATH: &str = "pager.db";
const TIMEOUT: Duration = Duration::from_secs(5);

pub(super) fn check() -> RunResult<()> {
    check_append_failure()?;
    check_tiny_restart()?;
    check_checkpoint_during_install(false)?;
    check_checkpoint_during_install(true)?;
    check_append_after_capture()
}

fn check_append_failure() -> RunResult<()> {
    let fs = MemoryFs::default();
    let storage = open(&fs, 16, OpenMode::CreateNew)?;
    let committed_root = seed(&storage)?;
    let tx = storage.begin()?;
    // A newborn tree uses physical logging, so the armed write is a page
    // append rather than the logical action's independent completion frame.
    let root = tx.create_tree()?;
    tx.insert(root, b"key", &[0x11; 480])?;
    fs.arm(Fault {
        skip: 0,
        effect: Effect::Error {
            operation: Operation::Write,
            kind: io::ErrorKind::StorageFull,
            after: false,
        },
    });
    let mut fired = false;
    for edit in 0..400 {
        let before = storage.simulation_page(root.into())?;
        let value = if edit % 2 == 0 { [0x22; 480] } else { [0x32; 480] };
        let outcome = tx.update(root, b"key", &value);
        if fs.take_hit().is_some() {
            if !matches!(outcome, Err(StorageError::Io(error)) if error.kind() == io::ErrorKind::StorageFull)
                || before != storage.simulation_page(root.into())?
            {
                return Err(mismatch("failed WAL append changed the page or lost its I/O error"));
            }
            fired = true;
            break;
        }
        outcome?;
    }
    if !fired {
        return Err(mismatch("WAL append fault did not fire"));
    }
    let cut = fs.restart(true);
    drop(tx);
    drop(storage);
    let reopened = open(&cut, 16, OpenMode::Existing)?;
    if reopened.tree_root_is_allocated(root.into())? {
        return Err(mismatch("failed WAL append leaked a newborn tree after restart"));
    }
    check_value(&reopened, committed_root, &[0x11; 480])
}

fn check_tiny_restart() -> RunResult<()> {
    let fs = MemoryFs::default();
    let storage = open(&fs, 16, OpenMode::CreateNew)?;
    let root = seed(&storage)?;
    let loser = storage.begin()?;
    loser.update(root, b"key", &[0x7d; 9000])?;
    storage.flush()?;
    let cut = fs.restart(true);
    drop(loser);
    drop(storage);

    for frames in [1, 2] {
        let storage = open(&cut.fork_for_recovery(), frames, OpenMode::Existing)?;
        check_value(&storage, root, &[0x11; 480])?;
        let result = storage.write(|tx| tx.update(root, b"key", &[0x7d; 9000]));
        if frames == 1
            && !matches!(
                result,
                Err(StorageError::LimitExceeded(
                    crate::error::LimitExceededError::CacheCapacityExhausted
                ))
            )
        {
            return Err(mismatch("a one-frame overflow edit did not report cache exhaustion"));
        }
        if frames == 1 {
            check_value(&storage, root, &[0x11; 480])?;
        } else {
            result?;
        }
    }
    Ok(())
}

fn check_checkpoint_during_install(compensation: bool) -> RunResult<()> {
    let fs = MemoryFs::default();
    let storage = open(&fs, 16, OpenMode::CreateNew)?;
    let root = seed(&storage)?;
    let pager = storage.simulation_pager();
    let pin = pager.fetch_page(root.into())?;
    let other = storage.write(Transaction::create_tree)?;
    let mut tx = storage.begin()?;
    let mark = tx.savepoint()?;
    if compensation {
        // A fresh tree edit uses physical undo with a page CLR.
        let newborn = tx.create_tree()?;
        tx.insert(newborn, b"key", b"temporary")?;
    }
    let (installed, stopped) = mpsc::channel();
    let (resume, continue_install) = mpsc::channel();
    pager.pause_next_install((installed, continue_install))?;

    thread::scope(|scope| {
        let writer = scope.spawn(move || -> RunResult<_> {
            if compensation {
                tx.rollback_to(&mark)?;
            } else {
                tx.update(root, b"key", &[0x22; 480])?;
            }
            Ok(tx)
        });
        stopped.recv_timeout(TIMEOUT).map_err(|error| mismatch(error.to_string()))?;
        let (capturing, started) = mpsc::channel();
        let storage_ref = &storage;
        let checkpoint = scope.spawn(move || {
            storage_ref.checkpoint_observed(
                || {
                    let _ = capturing.send(());
                },
                || {},
            )
        });
        started.recv_timeout(TIMEOUT).map_err(|error| mismatch(error.to_string()))?;
        let join_checkpoint =
            || checkpoint.join().map_err(|_panic| mismatch("checkpoint panicked"));
        let outcome = if compensation {
            let outcome = join_checkpoint()??;
            resume.send(()).map_err(|error| mismatch(error.to_string()))?;
            outcome
        } else {
            resume.send(()).map_err(|error| mismatch(error.to_string()))?;
            join_checkpoint()??
        };
        let mut tx = writer.join().map_err(|_panic| mismatch("writer panicked"))??;
        if outcome != CheckpointOutcome::Partial {
            return Err(mismatch("checkpoint discarded retained undo or a pinned dirty page"));
        }
        if compensation {
            tx.commit()?;
            check_value(&storage, root, &[0x11; 480])?;
        } else {
            tx.insert(other, b"key", b"other")?;
            tx.commit()?;
        }
        Ok(())
    })?;
    let cut = fs.restart(true);
    drop(pin);
    drop(storage);
    let reopened = open(&cut, 16, OpenMode::Existing)?;
    if compensation {
        check_value(&reopened, root, &[0x11; 480])
    } else {
        check_value(&reopened, root, &[0x22; 480])?;
        check_value(&reopened, other, b"other")
    }
}

fn check_append_after_capture() -> RunResult<()> {
    let fs = MemoryFs::default();
    let storage = open(&fs, 16, OpenMode::CreateNew)?;
    let root = seed(&storage)?;
    let pin = storage.simulation_pager().fetch_page(root.into())?;
    let (captured, reached) = mpsc::channel();
    let (resume, go) = mpsc::channel();
    thread::scope(|scope| {
        let storage_ref = &storage;
        let checkpoint = scope.spawn(move || {
            storage_ref.checkpoint_observed(
                || {},
                || {
                    let _ = captured.send(());
                    let _ = go.recv_timeout(TIMEOUT);
                },
            )
        });
        reached.recv_timeout(TIMEOUT).map_err(|error| mismatch(error.to_string()))?;
        storage.write(|tx| tx.update(root, b"key", &[0x22; 480]))?;
        resume.send(()).map_err(|error| mismatch(error.to_string()))?;
        if checkpoint.join().map_err(|_panic| mismatch("checkpoint panicked"))??
            != CheckpointOutcome::Partial
        {
            return Err(mismatch("checkpoint reported completion with a later pinned appender"));
        }
        Ok(())
    })?;
    let cut = fs.restart(true);
    drop(pin);
    drop(storage);
    check_value(&open(&cut, 16, OpenMode::Existing)?, root, &[0x22; 480])
}

fn seed(storage: &Storage) -> RunResult<TreeId> {
    let root = storage.write(|tx| {
        let root = tx.create_tree()?;
        tx.insert(root, b"key", &[0x11; 480])?;
        Ok(root)
    })?;
    storage.checkpoint()?;
    Ok(root)
}

fn check_value(storage: &Storage, root: TreeId, value: &[u8]) -> RunResult<()> {
    if storage.tree(root)?.get(b"key")?.is_none_or(|record| record.value() != value) {
        return Err(mismatch("recovered row differs"));
    }
    Ok(())
}

fn open(fs: &MemoryFs, frames: usize, mode: OpenMode) -> Result<Storage, StorageError> {
    Storage::open_in(
        FileSystem::Memory(fs.clone()),
        Path::new(PATH),
        StorageOptions { cache_frames: frames },
        mode,
    )
}

fn mismatch(message: impl Into<String>) -> RunError {
    RunError::Mismatch(message.into())
}
