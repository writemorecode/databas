//! Key encoding and ordered traversal over storage trees.

use std::ops::{Bound, RangeBounds};

use crate::storage::{Record, TreeCursor};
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
    entry.with_value(|bytes| {
        decode_key(bytes, CorruptionComponent::IndexEntry, |actual| {
            CorruptionKind::InvalidIndexTableKeyValueLength { actual }
        })
    })?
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

pub struct Scan<K> {
    cursor: TreeCursor,
    range: KeyRange<K>,
    direction: ScanDirection,
    last: Option<K>,
    epoch: u64,
}

impl<K: AsRef<[u8]> + Ord> Scan<K> {
    pub fn new(cursor: TreeCursor, range: KeyRange<K>, direction: ScanDirection) -> Self {
        let epoch = cursor.mutation_epoch();
        Self { cursor, range, direction, last: None, epoch }
    }

    /// Resume strictly after the last emitted key when a write moved slots or
    /// split/merged pages. `read_key` can reuse the previous key's buffer.
    pub fn next_record(
        &mut self,
        read_key: impl FnOnce(&Record, Option<K>) -> RelationalResult<K>,
    ) -> RelationalResult<Option<(Record, &K)>> {
        let epoch = self.cursor.mutation_epoch();
        let record = match &self.last {
            Some(last) if epoch != self.epoch => {
                seek(&mut self.cursor, self.direction, Bound::Excluded(last.as_ref()))?
            }
            Some(_) => match self.direction {
                ScanDirection::Forward => self.cursor.next_record()?,
                ScanDirection::Reverse => self.cursor.previous_record()?,
            },
            None => {
                let start = match self.direction {
                    ScanDirection::Forward => &self.range.0,
                    ScanDirection::Reverse => &self.range.1,
                };
                seek(&mut self.cursor, self.direction, start.as_ref().map(AsRef::as_ref))?
            }
        };
        let Some(record) = record else { return Ok(None) };
        let key = read_key(&record, self.last.take())?;
        if !self.range.contains(&key) {
            return Ok(None);
        }
        self.epoch = epoch;
        Ok(Some((record, self.last.insert(key))))
    }
}

fn seek(
    cursor: &mut TreeCursor,
    direction: ScanDirection,
    bound: Bound<&[u8]>,
) -> RelationalResult<Option<Record>> {
    match (direction, bound) {
        (ScanDirection::Forward, Bound::Unbounded) => cursor.seek_to_first()?,
        (ScanDirection::Forward, Bound::Included(key)) => cursor.seek_to_key(key)?,
        (ScanDirection::Forward, Bound::Excluded(key)) => cursor.seek_after_key(key)?,
        (ScanDirection::Reverse, Bound::Unbounded) => cursor.seek_to_last()?,
        (ScanDirection::Reverse, Bound::Included(key)) => cursor.seek_to_key_at_most(key)?,
        (ScanDirection::Reverse, Bound::Excluded(key)) => cursor.seek_before_key(key)?,
    };
    Ok(cursor.current()?)
}
