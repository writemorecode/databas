//! Foreign keys live in an optional, read-only system table. The catalog ID
//! is reserved, but the root is allocated normally on the first FK-bearing DDL.

use std::collections::{BTreeMap, HashSet};

use super::format::CatalogError;
use super::{Catalog, TableMeta, id_exhausted, invalid_row};
use crate::cursor::encode_table_key;
use crate::storage::TreeId;
use crate::tuple::{ValueRef, encode_refs};
use crate::{
    CatalogId, ColumnSchema, DataType, InvalidArgumentError, RelationalError, RelationalResult,
    TableSchema, TupleSchema,
};

pub(super) const TABLE_ID: CatalogId = -1;
pub(super) const TABLE_NAME: &str = "sys_foreign_keys";

/// A table-level foreign key declaration, in child-to-parent column order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForeignKeyDefinition {
    pub columns: Vec<String>,
    pub parent_table: String,
    pub parent_columns: Vec<String>,
}

/// Catalog-resolved relationship. Both lists are ordered column ordinals.
pub struct ForeignKey {
    pub child: CatalogId,
    pub parent: CatalogId,
    pub child_columns: Vec<usize>,
    pub parent_columns: Vec<usize>,
}

impl ForeignKey {
    pub(crate) fn validate_parent_key(&self, parent: &TableSchema) -> RelationalResult<()> {
        if !parent_key_matches(parent, &self.parent_columns) {
            return Err(invalid_row(TABLE_NAME, CatalogError::InvalidForeignKeyColumn));
        }
        Ok(())
    }
}

struct ColumnPair {
    id: CatalogId,
    foreign_key_id: CatalogId,
    child: CatalogId,
    parent: CatalogId,
    child_column: usize,
    parent_column: usize,
}

impl ColumnPair {
    fn decode(tuple: &[ValueRef<'_>]) -> Result<Self, CatalogError> {
        let [
            ValueRef::Integer(id),
            ValueRef::Integer(foreign_key_id),
            ValueRef::Integer(child),
            ValueRef::Integer(parent),
            ValueRef::UnsignedInteger(child_column),
            ValueRef::UnsignedInteger(parent_column),
        ] = tuple
        else {
            return Err(CatalogError::InvalidForeignKeyColumn);
        };
        let ordinal = |value| {
            usize::try_from(value).map_err(|_out_of_range| CatalogError::InvalidForeignKeyColumn)
        };
        Ok(Self {
            id: *id,
            foreign_key_id: *foreign_key_id,
            child: *child,
            parent: *parent,
            child_column: ordinal(*child_column)?,
            parent_column: ordinal(*parent_column)?,
        })
    }

    fn to_bytes(&self) -> std::io::Result<Vec<u8>> {
        encode_refs(&[
            ValueRef::Integer(self.id),
            ValueRef::Integer(self.foreign_key_id),
            ValueRef::Integer(self.child),
            ValueRef::Integer(self.parent),
            ValueRef::UnsignedInteger(self.child_column as u64),
            ValueRef::UnsignedInteger(self.parent_column as u64),
        ])
    }
}

impl Catalog<'_> {
    pub(super) fn foreign_key_root(&self) -> RelationalResult<Option<TreeId>> {
        let Some(table) = self.table_entry_by_id(TABLE_ID)? else { return Ok(None) };
        if table.name != TABLE_NAME {
            return Err(invalid_row("sys_tables", CatalogError::InvalidForeignKeyCatalog));
        }
        Ok(Some(table.root_page_id.try_into()?))
    }

    pub(super) fn create_foreign_key_catalog(&self) -> RelationalResult<TableMeta> {
        let columns = [
            ("column_pair_id", DataType::Integer),
            ("foreign_key_id", DataType::Integer),
            ("child_table_id", DataType::Integer),
            ("parent_table_id", DataType::Integer),
            ("child_column_ordinal", DataType::UnsignedInteger),
            ("parent_column_ordinal", DataType::UnsignedInteger),
        ];
        let schema = TableSchema {
            table_id: TABLE_ID,
            name: TABLE_NAME.into(),
            primary_key: vec![0],
            row: TupleSchema {
                columns: columns
                    .into_iter()
                    .enumerate()
                    .map(|(ordinal, (name, data_type))| ColumnSchema {
                        name: name.into(),
                        data_type,
                        nullable: false,
                        primary_key: ordinal == 0,
                    })
                    .collect(),
            },
        };
        self.insert_table(schema)
    }

    pub fn foreign_keys(&self) -> RelationalResult<Vec<ForeignKey>> {
        let Some(root) = self.foreign_key_root()? else { return Ok(Vec::new()) };
        let pairs = self.read(root.into(), TABLE_NAME, ColumnPair::decode)?;
        let mut keys = BTreeMap::new();
        // Pair IDs increase in declaration order within each key.
        for pair in pairs {
            let key = keys.entry(pair.foreign_key_id).or_insert_with(|| ForeignKey {
                child: pair.child,
                parent: pair.parent,
                child_columns: Vec::new(),
                parent_columns: Vec::new(),
            });
            if key.child != pair.child
                || key.parent != pair.parent
                || (key.child_columns.is_empty() && pair.foreign_key_id != pair.id)
            {
                return Err(invalid_row(TABLE_NAME, CatalogError::InvalidForeignKeyColumn));
            }
            key.child_columns.push(pair.child_column);
            key.parent_columns.push(pair.parent_column);
        }
        Ok(keys.into_values().collect())
    }

    pub(super) fn insert_foreign_keys(
        &self,
        root: TreeId,
        keys: Vec<ForeignKey>,
    ) -> RelationalResult<()> {
        let mut id = self
            .read(root.into(), TABLE_NAME, ColumnPair::decode)?
            .into_iter()
            .map(|pair| pair.id)
            .max()
            .unwrap_or(0);
        let tx = self.transaction()?;
        for key in keys {
            let foreign_key_id = id.checked_add(1).ok_or_else(id_exhausted)?;
            for (child_column, parent_column) in
                key.child_columns.into_iter().zip(key.parent_columns)
            {
                id = id.checked_add(1).ok_or_else(id_exhausted)?;
                let pair = ColumnPair {
                    id,
                    foreign_key_id,
                    child: key.child,
                    parent: key.parent,
                    child_column,
                    parent_column,
                };
                tx.insert(root, &encode_table_key(id), &pair.to_bytes()?)?;
            }
        }
        Ok(())
    }

    pub(super) fn delete_foreign_keys(&self, child: CatalogId) -> RelationalResult<()> {
        let Some(root) = self.foreign_key_root()? else { return Ok(()) };
        let pairs = self.read(root.into(), TABLE_NAME, ColumnPair::decode)?;
        let tx = self.transaction()?;
        for pair in pairs.into_iter().filter(|pair| pair.child == child) {
            tx.delete(root, &encode_table_key(pair.id))?;
        }
        Ok(())
    }

    pub(super) fn resolve_foreign_key(
        &self,
        child: &TableSchema,
        definition: &ForeignKeyDefinition,
    ) -> RelationalResult<ForeignKey> {
        let invalid = |reason: &str| {
            RelationalError::InvalidArgument(InvalidArgumentError::InvalidForeignKey {
                table: child.name.clone(),
                reason: reason.into(),
            })
        };
        if definition.columns.is_empty()
            || definition.columns.len() != definition.parent_columns.len()
        {
            return Err(invalid("column lists must have the same nonzero length"));
        }
        let other;
        let parent = if definition.parent_table == child.name {
            child
        } else {
            other = self.table(&definition.parent_table)?.schema;
            &other
        };
        if super::is_system_table(parent.table_id) {
            return Err(invalid("cannot reference a system table"));
        }
        let child_columns = resolve_columns(child, &definition.columns)?;
        let parent_columns = resolve_columns(parent, &definition.parent_columns)?;
        if !parent_key_matches(parent, &parent_columns) {
            return Err(invalid("referenced columns must match the declared primary key"));
        }
        if child_columns
            .iter()
            .zip(&parent_columns)
            .any(|(&c, &p)| child.row.columns[c].data_type != parent.row.columns[p].data_type)
        {
            return Err(invalid("child and referenced columns must have matching types"));
        }
        Ok(ForeignKey {
            child: child.table_id,
            parent: parent.table_id,
            child_columns,
            parent_columns,
        })
    }
}

fn resolve_columns(table: &TableSchema, names: &[String]) -> RelationalResult<Vec<usize>> {
    let mut seen = HashSet::new();
    names
        .iter()
        .map(|name| {
            let mut matches = table.row.columns.iter().enumerate().filter(|(_, c)| c.name == *name);
            let Some((ordinal, _)) = matches.next() else {
                return Err(RelationalError::InvalidArgument(
                    InvalidArgumentError::ColumnNotFound {
                        table: table.name.clone(),
                        column: name.clone(),
                    },
                ));
            };
            if matches.next().is_some() || !seen.insert(ordinal) {
                return Err(RelationalError::InvalidArgument(
                    InvalidArgumentError::InvalidForeignKey {
                        table: table.name.clone(),
                        reason: format!("duplicate or ambiguous column {name}"),
                    },
                ));
            }
            Ok(ordinal)
        })
        .collect()
}

fn parent_key_matches(parent: &TableSchema, ordinals: &[usize]) -> bool {
    !parent.primary_key.is_empty() && parent.primary_key == ordinals
}
