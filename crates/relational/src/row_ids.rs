//! Hidden identifiers are unique, not gapless. Ordinary inserts reserve a
//! durable block independently of the user's transaction, so an abort never
//! rewinds the counter past another transaction's committed row.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use crate::catalog::TableMeta;
use crate::keys::TABLE_METADATA_KEY;
use crate::storage::Transaction;
use crate::{
    CatalogId, CorruptionComponent, CorruptionError, CorruptionKind, Database, InternalError,
    InvalidArgumentError, RelationalError, RelationalResult,
};

const BLOCK: u64 = 256;

#[derive(Default)]
struct Block {
    last: u64,
    high: u64,
}

#[derive(Default)]
pub(crate) struct RowIds(Mutex<HashMap<CatalogId, Arc<Mutex<Block>>>>);

fn poisoned<T>(_: std::sync::PoisonError<T>) -> RelationalError {
    RelationalError::Internal(InternalError::SynchronizationPoisoned { lock: "row ID allocator" })
}

impl RowIds {
    // Called under the DDL gate. A dropped table's ID and root may be reused.
    pub fn invalidate(&self) -> RelationalResult<()> {
        self.0.lock().map_err(poisoned)?.clear();
        Ok(())
    }

    pub fn allocate(
        &self,
        db: &Database,
        user: &Transaction,
        table: &TableMeta,
    ) -> RelationalResult<[u8; 8]> {
        if db.locks.owns_ddl(user.id())? {
            // A new tree may itself be uncommitted. No other user can enter
            // until the DDL transaction (including subsequent DML) ends.
            self.invalidate()?;
            return Ok(reserve(user, table, 1)?.high.to_be_bytes());
        }
        let block =
            Arc::clone(self.0.lock().map_err(poisoned)?.entry(table.schema.table_id).or_default());
        let mut block = block.lock().map_err(poisoned)?;
        if block.last == block.high {
            // Only this table's allocator mutex spans storage work. Publish
            // nothing until commit, including on an uncertain sync outcome.
            let mut tx = db.storage.begin()?;
            let reservation = reserve(&tx, table, BLOCK).and_then(|block| {
                tx.commit()?;
                Ok(block)
            });
            tx.close()?;
            *block = reservation?;
        }
        debug_assert!(block.last < block.high);
        block.last += 1;
        Ok(block.last.to_be_bytes())
    }
}

fn reserve(transaction: &Transaction, table: &TableMeta, count: u64) -> RelationalResult<Block> {
    let invalid = || {
        RelationalError::Corruption(CorruptionError {
            component: CorruptionComponent::TableRecord,
            page_id: Some(table.root.into()),
            kind: CorruptionKind::InvalidTableKeyMetadata { table: table.schema.name.clone() },
        })
    };
    let counter = transaction.tree(table.root)?.get(TABLE_METADATA_KEY)?.ok_or_else(invalid)?;
    let last = u64::from_be_bytes(counter.value().try_into().map_err(|_| invalid())?);
    if last == u64::MAX {
        return Err(RelationalError::InvalidArgument(InvalidArgumentError::RowIdsExhausted {
            table: table.schema.name.clone(),
        }));
    }
    let high = last.saturating_add(count);
    transaction.update(table.root, TABLE_METADATA_KEY, &high.to_be_bytes())?;
    Ok(Block { last, high })
}
