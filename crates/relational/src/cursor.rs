//! Key encoding and ordered traversal over storage trees.

use std::ops::Bound;

use crate::storage::{Direction, Record};
use crate::{
    CorruptionComponent, CorruptionError, CorruptionKind, RelationalError, RelationalResult,
    ScanDirection, TableKey, Value,
};

/// A row owns its decoded values and does not hold a storage page pin.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub key: TableKey,
    pub values: Vec<Value>,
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

pub fn index_target(entry: &Record) -> RelationalResult<TableKey> {
    decode_key(entry.value(), CorruptionComponent::IndexEntry, |actual| {
        CorruptionKind::InvalidIndexTableKeyValueLength { actual }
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

pub fn append_table_key(mut index_key: Vec<u8>, key: TableKey) -> Vec<u8> {
    index_key.extend_from_slice(&encode_table_key(key));
    index_key
}

pub type KeyRange<K> = (Bound<K>, Bound<K>);

pub fn storage_direction(direction: ScanDirection) -> Direction {
    match direction {
        ScanDirection::Forward => Direction::Forward,
        ScanDirection::Reverse => Direction::Reverse,
    }
}
