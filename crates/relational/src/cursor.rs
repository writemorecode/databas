//! Key encoding and ordered traversal over storage trees.

use crate::storage::Direction;
use crate::{
    CatalogId, CorruptionComponent, CorruptionError, CorruptionKind, RelationalError,
    RelationalResult, ScanDirection, TableKey, Value,
};

/// A row owns its decoded values and does not hold a storage page pin.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub locator: RowLocator,
    pub values: Vec<Value>,
}

/// Opaque identity of a stored row, valid only for the table incarnation it
/// came from. Within a table, locators compare in clustered scan order.
/// Locators for rolled-back inserts must not be used.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RowLocator {
    pub(crate) table_id: CatalogId,
    pub(crate) key: Vec<u8>,
}

pub type EncodedTableKey = [u8; size_of::<TableKey>()];

pub fn encode_table_key(key: TableKey) -> EncodedTableKey {
    (key ^ TableKey::MIN).to_be_bytes()
}

pub fn decode_table_key(key: &[u8]) -> RelationalResult<TableKey> {
    decode_key(key, CorruptionComponent::TableRecord, |actual| {
        CorruptionKind::InvalidTableKeyLength { actual }
    })
}

fn decode_key(
    bytes: &[u8],
    component: CorruptionComponent,
    invalid_length: impl FnOnce(usize) -> CorruptionKind,
) -> RelationalResult<TableKey> {
    let key: EncodedTableKey = bytes.try_into().map_err(|_wrong_length| {
        RelationalError::Corruption(CorruptionError {
            component,
            page_id: None,
            kind: invalid_length(bytes.len()),
        })
    })?;
    Ok(TableKey::from_be_bytes(key) ^ TableKey::MIN)
}

pub fn storage_direction(direction: ScanDirection) -> Direction {
    match direction {
        ScanDirection::Forward => Direction::Forward,
        ScanDirection::Reverse => Direction::Reverse,
    }
}
