//! Table rows and the secondary-index entries maintained with them.

use std::borrow::Cow;
use std::ops::Bound;

use crate::catalog::{Catalog, IndexMeta, SYS_TABLES_TABLE_ID, TableCatalogRow, TableMeta};
use crate::keys::{TABLE_METADATA_KEY, is_row_key};
use crate::storage::{Direction, KeyBounds, Record};
use crate::tuple::{
    ValueRef, char_comparison_text, decode_refs, decode_row, encode_index, encode_row,
};
use crate::{
    ColumnSchema, ConstraintError, CorruptionComponent, CorruptionError, CorruptionKind, DataType,
    IndexSchema, InvalidArgumentError, RelationalError, RelationalResult, Row, RowLocator,
    TableSchema, Value,
};

pub fn decode_record(table: &TableSchema, record: &Record) -> RelationalResult<Row> {
    let key = record.key();
    if !is_row_key(table, key) {
        return Err(invalid_record(table, key, "invalid row key"));
    }
    let mut values =
        decode_row(record.value()).map_err(|e| invalid_record(table, key, e.to_string()))?;
    if table.table_id == SYS_TABLES_TABLE_ID {
        values.truncate(TableCatalogRow::VISIBLE_FIELDS);
    }
    Ok(Row { locator: RowLocator { table_id: table.table_id, key: key.to_vec() }, values })
}

pub fn index_row_key<'a>(table: &TableSchema, entry: &'a Record) -> RelationalResult<&'a [u8]> {
    let key = entry.value();
    if !is_row_key(table, key) {
        return Err(RelationalError::Corruption(CorruptionError {
            component: CorruptionComponent::IndexEntry,
            page_id: None,
            kind: CorruptionKind::InvalidIndexRowLocator,
        }));
    }
    Ok(key)
}

pub fn allocate_row_id(catalog: Catalog<'_>, table: &TableMeta) -> RelationalResult<[u8; 8]> {
    let transaction = catalog.transaction()?;
    let invalid = || {
        RelationalError::Corruption(CorruptionError {
            component: CorruptionComponent::TableRecord,
            page_id: Some(table.root.into()),
            kind: CorruptionKind::InvalidTableKeyMetadata { table: table.schema.name.clone() },
        })
    };
    let counter = transaction.tree(table.root)?.get(TABLE_METADATA_KEY)?.ok_or_else(invalid)?;
    let last = u64::from_be_bytes(counter.value().try_into().map_err(|_wrong_length| invalid())?);
    let next = last
        .checked_add(1)
        .ok_or_else(|| {
            RelationalError::InvalidArgument(InvalidArgumentError::RowIdsExhausted {
                table: table.schema.name.clone(),
            })
        })?
        .to_be_bytes();
    drop(counter);
    transaction.update(table.root, TABLE_METADATA_KEY, &next)?;
    Ok(next)
}

pub fn row_bounds(table: &TableSchema, lower: Bound<Vec<u8>>, upper: Bound<Vec<u8>>) -> KeyBounds {
    let lower = if table.primary_key.is_empty() && matches!(lower, Bound::Unbounded) {
        Bound::Excluded(TABLE_METADATA_KEY.to_vec())
    } else {
        lower
    };
    KeyBounds::new(lower, upper)
}

#[derive(Clone, Copy)]
pub enum RowChange<'a> {
    Insert(&'a [Value]),
    Update(&'a [Value]),
    Delete,
}

pub fn change_row(
    catalog: Catalog<'_>,
    table: &TableMeta,
    indexes: &[IndexMeta],
    key: &[u8],
    change: RowChange<'_>,
    mut reserve: impl FnMut(&IndexSchema, &[u8]) -> RelationalResult<()>,
) -> RelationalResult<()> {
    let transaction = catalog.transaction()?;
    let values = match change {
        RowChange::Insert(values) | RowChange::Update(values) => Some(values),
        RowChange::Delete => None,
    };
    let encoded = values.map(encode_row).transpose()?;
    // Use the current stored row, not caller-provided bytes, to remove index
    // entries. This also handles rows changed earlier in this statement.
    let old_keys = if !indexes.is_empty() && !matches!(change, RowChange::Insert(_)) {
        let old = transaction
            .tree(table.root)?
            .get(key)?
            .ok_or(RelationalError::InvalidArgument(InvalidArgumentError::KeyNotFound))?;
        let refs = record_refs(&table.schema, key, old.value())?;
        indexes
            .iter()
            .map(|index| {
                entry_key(&table.schema, &index.schema, key, refs.len(), |i| refs.get(i).copied())
            })
            .collect::<RelationalResult<Vec<_>>>()?
    } else {
        Vec::new()
    };
    let mut entries = Vec::with_capacity(indexes.len());
    for (ordinal, index) in indexes.iter().enumerate() {
        let old = old_keys.get(ordinal);
        let new = values
            .map(|values| {
                entry_key(&table.schema, &index.schema, key, values.len(), |i| {
                    values.get(i).map(ValueRef::from)
                })
            })
            .transpose()?;
        // Catalog order, then byte order within the index. The primary row
        // is already protected; reserve both sides before changing any tree.
        if old != new.as_ref() {
            let mut keys = [old, new.as_ref()];
            keys.sort_unstable();
            for entry in keys.into_iter().flatten() {
                reserve(&index.schema, entry)?;
            }
        }
        entries.push((index, old, new));
    }
    if matches!(change, RowChange::Insert(_))
        && let Some(bytes) = &encoded
    {
        transaction.insert(table.root, key, bytes)?;
    }
    for (index, old, new) in entries {
        if let Some(old) = old {
            if new.as_ref() == Some(old) {
                if transaction.tree(index.root)?.get(old)?.is_none() {
                    return Err(RelationalError::InvalidArgument(
                        InvalidArgumentError::KeyNotFound,
                    ));
                }
                continue;
            }
            transaction.delete(index.root, old)?;
        }
        if let Some(new) = new {
            transaction.insert(index.root, &new, key)?;
        }
    }
    if matches!(change, RowChange::Update(_))
        && let Some(bytes) = encoded
    {
        transaction.update(table.root, key, &bytes)?;
    } else if matches!(change, RowChange::Delete) {
        transaction.delete(table.root, key)?;
    }
    Ok(())
}

pub fn backfill(
    catalog: Catalog<'_>,
    table: &TableMeta,
    index: &IndexMeta,
) -> RelationalResult<()> {
    let bounds = row_bounds(&table.schema, Bound::Unbounded, Bound::Unbounded);
    let mut rows = catalog.read_tree(table.root)?.scan(bounds, Direction::Forward);
    let transaction = catalog.transaction()?;
    while let Some(record) = rows.next_record()? {
        let key = record.key();
        let refs = record_refs(&table.schema, key, record.value())?;
        let entry =
            entry_key(&table.schema, &index.schema, key, refs.len(), |i| refs.get(i).copied())?;
        transaction.insert(index.root, &entry, key)?;
    }
    Ok(())
}

fn record_refs<'a>(
    table: &TableSchema,
    key: &[u8],
    bytes: &'a [u8],
) -> RelationalResult<Vec<ValueRef<'a>>> {
    if !is_row_key(table, key) {
        return Err(invalid_record(table, key, "invalid row key"));
    }
    decode_refs(bytes).map_err(|e| invalid_record(table, key, e.to_string()))
}

fn entry_key<'a>(
    table: &TableSchema,
    index: &IndexSchema,
    key: &[u8],
    len: usize,
    value: impl Fn(usize) -> Option<ValueRef<'a>>,
) -> RelationalResult<Vec<u8>> {
    let mut has_null = false;
    let mut encoded = encode_index(
        index.columns.len(),
        index.columns.iter().map(|column| {
            let ordinal = column.source_column_ordinal;
            let value = value(ordinal).ok_or_else(|| {
                std::io::Error::other(format!(
                    "index {} references source column ordinal {ordinal}, but row has {len} values",
                    index.name,
                ))
            })?;
            has_null |= matches!(value, ValueRef::Null);
            Ok(value)
        }),
    )
    .map_err(|e| invalid_record(table, key, e.to_string()))?;
    // Non-NULL unique tuples use the tuple alone, letting the byte tree
    // reject a second entry atomically. The locator is always in the value.
    if !index.unique || has_null {
        encoded.extend_from_slice(key);
    }
    Ok(encoded)
}

/// Validate and coerce assignments before deriving keys or writing the row.
pub fn prepare_row<'a>(
    table: &TableSchema,
    values: &'a [Value],
) -> RelationalResult<Cow<'a, [Value]>> {
    let bad_count = || {
        RelationalError::InvalidArgument(InvalidArgumentError::TableRowValueCount {
            table: table.name.clone(),
            columns: table.row.columns.len(),
            values: values.len(),
        })
    };
    if values.len() != table.row.columns.len() {
        return Err(bad_count());
    }
    let mut prepared = Cow::Borrowed(values);
    for (i, (column, value)) in table.row.columns.iter().zip(values).enumerate() {
        if let Some(replacement) = assignment(column, value).map_err(RelationalError::Constraint)? {
            prepared.to_mut()[i] = replacement;
        }
    }
    Ok(prepared)
}

fn assignment(column: &ColumnSchema, value: &Value) -> Result<Option<Value>, ConstraintError> {
    let name = || column.name.clone();
    match (column.data_type, value) {
        (_, Value::Null) if column.nullable && !column.primary_key => Ok(None),
        (_, Value::Null) => Err(ConstraintError::NullValue { column: name() }),
        (DataType::Text, Value::String(_))
        | (DataType::Boolean, Value::Boolean(_))
        | (DataType::Integer, Value::Integer(_))
        | (DataType::Float, Value::Float(_))
        | (DataType::UnsignedInteger, Value::UnsignedInteger(_))
        | (DataType::Timestamp, Value::Timestamp(_)) => Ok(None),
        (DataType::Decimal { precision, scale }, Value::Integer(_) | Value::Decimal(_)) => {
            let decimal = match value {
                Value::Integer(value) => (*value).into(),
                Value::Decimal(value) => *value,
                _ => return Err(type_mismatch(column, value)),
            };
            let result = decimal
                .quantize(precision, scale)
                .map_err(|source| ConstraintError::DecimalAssignment { column: name(), source })?;
            Ok((!matches!(value, Value::Decimal(old) if old.scale() == scale))
                .then_some(Value::Decimal(result)))
        }
        (DataType::Timestamp, Value::String(text)) => text
            .parse()
            .map(|timestamp| Some(Value::Timestamp(timestamp)))
            .map_err(|source| ConstraintError::TimestampAssignment { column: name(), source }),
        (DataType::Char(width), Value::String(text) | Value::Char(text)) => {
            let text = if matches!(value, Value::Char(_)) {
                if text.chars().count() == usize::from(width) {
                    return Ok(None);
                }
                char_comparison_text(text)
            } else {
                text
            };
            let length = text.chars().count();
            let padding = usize::from(width)
                .checked_sub(length)
                .ok_or_else(|| ConstraintError::CharLength { column: name(), width, length })?;
            let mut padded = String::with_capacity(text.len() + padding);
            padded.push_str(text);
            padded.extend(std::iter::repeat_n(' ', padding));
            Ok(Some(Value::Char(padded)))
        }
        (DataType::Text, Value::Char(text)) => Ok(Some(Value::String(text.clone()))),
        _ => Err(type_mismatch(column, value)),
    }
}

fn type_mismatch(column: &ColumnSchema, value: &Value) -> ConstraintError {
    ConstraintError::ColumnTypeMismatch {
        column: column.name.clone(),
        expected: column.data_type,
        actual: value.type_name(),
    }
}

pub fn invalid_record(
    table: &TableSchema,
    table_key: &[u8],
    reason: impl Into<String>,
) -> RelationalError {
    RelationalError::Corruption(CorruptionError {
        component: CorruptionComponent::TableRecord,
        page_id: None,
        kind: CorruptionKind::InvalidTableRecord {
            table: table.name.clone(),
            table_key: table_key.to_vec(),
            reason: reason.into(),
        },
    })
}
