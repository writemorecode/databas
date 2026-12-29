//! Cache-backed undo shared by live transactions and restart.

use crate::{TxnId, engine::shared::Journal, error::StorageResult, page_cache::PageCache};

use super::{Outcome, TransactionSavepoint, UndoStep};

pub async fn rollback_transaction(pager: &PageCache, txn_id: TxnId) -> StorageResult<()> {
    pager.shared().journal().await?.transactions.start_abort(txn_id)?;
    while Box::pin(undo_one(pager, txn_id, None)).await? {}
    pager.shared().finish(txn_id, Outcome::Rollback).await
}

pub async fn rollback_to_savepoint(
    pager: &PageCache,
    savepoint: TransactionSavepoint,
) -> StorageResult<()> {
    pager.shared().journal().await?.transactions.validate_savepoint(savepoint)?;
    let txn_id = savepoint.txn_id;
    while Box::pin(undo_one(pager, txn_id, Some(savepoint))).await? {}
    let mut writer = pager.shared().writer().await?;
    let lsn = pager.shared().transactions()?.wal_head(txn_id)?;
    if let Err(error) = writer.flush_through(lsn).await {
        pager.shared().transactions()?.record_failure(txn_id);
        return Err(error.into());
    }
    Ok(())
}

pub async fn undo_restart_losers(pager: &PageCache) -> StorageResult<()> {
    let mut losers = pager.shared().journal().await?.transactions.loser_heads();
    while let Some((_, txn_id)) = losers.pop() {
        if Box::pin(undo_one(pager, txn_id, None)).await? {
            losers.push((pager.shared().journal().await?.transactions.undo_head(txn_id)?, txn_id));
        } else {
            pager.shared().finish(txn_id, Outcome::Rollback).await?;
        }
    }
    Ok(())
}

async fn undo_one(
    pager: &PageCache,
    txn_id: TxnId,
    savepoint: Option<TransactionSavepoint>,
) -> StorageResult<bool> {
    let result = async {
        pager.invalidate_scans_for_rollback();
        let step = {
            let Journal { transactions, log } = &mut pager.shared().journal().await?;
            transactions.prepare_undo(log, txn_id, savepoint)?
        };
        match step {
            UndoStep::Done => return Ok(false),
            UndoStep::ReleaseTree(root) => {
                *pager.shared().tree_latch(root)?.write(Some(txn_id)).await? = None;
            }
            UndoStep::Allocation => {}
            UndoStep::Page(restore) => {
                pager.restore_rollback_page(&restore).await?;
                pager.shared().journal().await?.transactions.finish_page_undo(txn_id)?;
            }
            UndoStep::Logical { inverse, boundary } => {
                let shared = pager.shared();
                let latch = shared.tree_latch(inverse.root)?;
                let mut guard = latch.write(Some(txn_id)).await?;
                // A scan may have stepped between prepare_undo and taking the latch.
                pager.invalidate_scans_for_rollback();
                let result =
                    crate::btree::TreeWriter::apply_inverse(pager.clone(), txn_id, &inverse).await;
                let completion = {
                    let Journal { transactions, log } = &mut shared.journal().await?;
                    let completion =
                        transactions.finish_logical_undo(log, txn_id, boundary, result.is_ok());
                    if (result.is_err() || completion.is_err())
                        && transactions.interrupt_tree(txn_id, inverse.root)?
                    {
                        *guard = Some(txn_id);
                    }
                    completion
                };
                completion?;
                result?;
            }
        }
        Ok(true)
    }
    .await;
    result.inspect_err(|_| {
        if let Ok(mut transactions) = pager.shared().transactions() {
            transactions.record_failure(txn_id);
        }
    })
}
