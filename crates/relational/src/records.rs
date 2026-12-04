//! Table rows and the secondary-index entries maintained with them.

use crate::catalog::{Catalog, IndexMeta, TableMeta};
use crate::cursor::{append_table_key, decode_table_key, encode_table_key};
use crate::storage::{Direction, KeyBounds, Record};
use crate::tuple::{ValueRef, decode_refs, decode_row, encode_index, encode_row};
use crate::{
    ConstraintError, CorruptionComponent, CorruptionError, CorruptionKind, DataType, IndexSchema,
    InvalidArgumentError, RelationalError, RelationalResult, Row, TableKey, TableSchema, Value,
};

pub fn decode_record(table: &TableSchema, key: TableKey, record: &Record) -> RelationalResult<Row> {
    let values =
        decode_row(record.value()).map_err(|e| invalid_record(table, key, e.to_string()))?;
    Ok(Row { key, values })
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
    key: TableKey,
    change: RowChange<'_>,
) -> RelationalResult<()> {
    let transaction = catalog.transaction()?;
    let encoded_key = encode_table_key(key);
    let values = match change {
        RowChange::Insert(values) | RowChange::Update(values) => Some(values),
        RowChange::Delete => None,
    };
    let updated = match change {
        RowChange::Insert(values) => {
            transaction.insert(table.root, &encoded_key, &encode_row(values)?)?;
            None
        }
        RowChange::Update(values) => Some(encode_row(values)?),
        RowChange::Delete => None,
    };
    // Use the current stored row, not caller-provided bytes, to remove index
    // entries. This also handles rows changed earlier in this statement.
    let old_keys = if !indexes.is_empty() && !matches!(change, RowChange::Insert(_)) {
        let old = transaction
            .tree(table.root)?
            .get(&encoded_key)?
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
    for (ordinal, index) in indexes.iter().enumerate() {
        let old = old_keys.get(ordinal);
        let new = values
            .map(|values| {
                entry_key(&table.schema, &index.schema, key, values.len(), |i| {
                    values.get(i).map(ValueRef::from)
                })
            })
            .transpose()?;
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
            transaction.insert(index.root, &new, &encoded_key)?;
        }
    }
    if let Some(bytes) = updated {
        transaction.update(table.root, &encoded_key, &bytes)?;
    } else if matches!(change, RowChange::Delete) {
        transaction.delete(table.root, &encoded_key)?;
    }
    Ok(())
}

pub fn backfill(
    catalog: Catalog<'_>,
    table: &TableMeta,
    index: &IndexMeta,
) -> RelationalResult<()> {
    let mut rows = catalog.read_tree(table.root)?.scan(KeyBounds::all(), Direction::Forward);
    let transaction = catalog.transaction()?;
    while let Some(record) = rows.next_record()? {
        let key = decode_table_key(record.key())?;
        let refs = record_refs(&table.schema, key, record.value())?;
        let entry =
            entry_key(&table.schema, &index.schema, key, refs.len(), |i| refs.get(i).copied())?;
        transaction.insert(index.root, &entry, &encode_table_key(key))?;
    }
    Ok(())
}

fn record_refs<'a>(
    table: &TableSchema,
    key: TableKey,
    bytes: &'a [u8],
) -> RelationalResult<Vec<ValueRef<'a>>> {
    decode_refs(bytes).map_err(|e| invalid_record(table, key, e.to_string()))
}

fn entry_key<'a>(
    table: &TableSchema,
    index: &IndexSchema,
    key: TableKey,
    len: usize,
    value: impl Fn(usize) -> Option<ValueRef<'a>>,
) -> RelationalResult<Vec<u8>> {
    let encoded = encode_index(
        index.columns.len(),
        index.columns.iter().map(|column| {
            let ordinal = column.source_column_ordinal;
            value(ordinal).ok_or_else(|| {
                std::io::Error::other(format!(
                    "index {} references source column ordinal {ordinal}, but row has {len} values",
                    index.name,
                ))
            })
        }),
    )
    .map_err(|e| invalid_record(table, key, e.to_string()))?;
    Ok(append_table_key(encoded, key))
}

pub fn validate_row(table: &TableSchema, values: &[Value]) -> RelationalResult<TableKey> {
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
    for (column, value) in table.row.columns.iter().zip(values) {
        let (data_type, name) = match value {
            Value::Null if column.nullable && !column.primary_key => continue,
            Value::Null => {
                return Err(RelationalError::Constraint(ConstraintError::NullValue {
                    column: column.name.clone(),
                }));
            }
            Value::String(_) => (DataType::Text, "text"),
            Value::Boolean(_) => (DataType::Boolean, "boolean"),
            Value::Integer(_) => (DataType::Integer, "integer"),
            Value::Float(_) => (DataType::Float, "float"),
            Value::UnsignedInteger(_) => (DataType::UnsignedInteger, "unsigned integer"),
        };
        if data_type != column.data_type {
            return Err(RelationalError::Constraint(ConstraintError::ColumnTypeMismatch {
                column: column.name.clone(),
                expected: column.data_type,
                actual: name,
            }));
        }
    }
    match values.first() {
        Some(Value::Integer(key)) => Ok(*key),
        Some(_) => Err(RelationalError::InvalidArgument(InvalidArgumentError::InvalidPrimaryKey {
            table: table.name.clone(),
            reason: "primary key must use INT type".into(),
        })),
        None => Err(bad_count()),
    }
}

pub fn invalid_record(
    table: &TableSchema,
    table_key: TableKey,
    reason: impl Into<String>,
) -> RelationalError {
    RelationalError::Corruption(CorruptionError {
        component: CorruptionComponent::TableRecord,
        page_id: None,
        kind: CorruptionKind::InvalidTableRecord {
            table: table.name.clone(),
            table_key,
            reason: reason.into(),
        },
    })
}
