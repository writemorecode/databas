//! Cache-backed undo shared by live transactions and restart.

use crate::{TxnId, error::StorageResult, page_cache::PageCache, storage_runtime::StorageRuntime};

use super::{TransactionSavepoint, UndoStep};

pub fn rollback_transaction(
    runtime: &StorageRuntime,
    pager: &PageCache,
    txn_id: TxnId,
) -> StorageResult<()> {
    runtime.start_abort(txn_id)?;
    while undo_one(runtime, pager, txn_id, None)? {}
    runtime.finish_rollback(txn_id)
}

pub fn rollback_to_savepoint(
    runtime: &StorageRuntime,
    pager: &PageCache,
    savepoint: TransactionSavepoint,
) -> StorageResult<()> {
    runtime.validate_savepoint(savepoint)?;
    let txn_id = savepoint.txn_id;
    while undo_one(runtime, pager, txn_id, Some(savepoint))? {}
    runtime.flush_transaction_wal(txn_id).inspect_err(|_| {
        let _ = runtime.record_transaction_failure(txn_id);
    })
}

pub fn undo_restart_losers(runtime: &StorageRuntime, pager: &PageCache) -> StorageResult<()> {
    let mut losers = runtime.loser_heads()?;
    while let Some((_, txn_id)) = losers.pop() {
        if undo_one(runtime, pager, txn_id, None)? {
            losers.push((runtime.undo_head(txn_id)?, txn_id));
        } else {
            runtime.finish_rollback(txn_id)?;
        }
    }
    Ok(())
}

fn undo_one(
    runtime: &StorageRuntime,
    pager: &PageCache,
    txn_id: TxnId,
    savepoint: Option<TransactionSavepoint>,
) -> StorageResult<bool> {
    let result = (|| {
        pager.invalidate_scans_for_rollback();
        match runtime.prepare_undo(txn_id, savepoint)? {
            UndoStep::Done => return Ok(false),
            UndoStep::Allocation => {}
            UndoStep::Page(restore) => {
                pager.restore_rollback_page(&restore)?;
                runtime.finish_page_undo(txn_id)?;
            }
            UndoStep::Logical { inverse, boundary } => {
                let result =
                    crate::btree::TreeWriter::apply_inverse(pager.clone(), txn_id, &inverse)
                        .and_then(|()| runtime.validate_transaction_write(txn_id));
                runtime.finish_logical_undo(txn_id, boundary, result.is_ok())?;
                result?;
            }
        }
        Ok(true)
    })();
    result.inspect_err(|_| {
        let _ = runtime.record_transaction_failure(txn_id);
    })
}
