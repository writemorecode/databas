//! Foreign keys live in an optional, read-only system table. The catalog ID
//! is reserved, but the root is allocated normally on the first FK-bearing DDL.

use std::collections::{BTreeMap, HashSet};

use super::format::{CatalogError, IndexCatalogRow, SYS_TABLES_ROOT_PAGE_ID, TableCatalogRow};
use super::{Catalog, IndexMeta, TableMeta, id_exhausted, invalid_row};
use crate::cursor::encode_table_key;
use crate::storage::{Storage, TreeId};
use crate::tuple::{ValueRef, encode_refs};
use crate::{
    CatalogId, ColumnSchema, ConstraintError, DataType, InvalidArgumentError, RelationalError,
    RelationalResult, TableSchema, TupleSchema,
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
    pub(crate) fn matches_primary_key(&self, parent: &TableSchema) -> bool {
        !parent.primary_key.is_empty() && parent.primary_key == self.parent_columns
    }

    pub(crate) fn matches_unique_index(&self, index: &IndexMeta) -> bool {
        index.schema.unique
            && index
                .schema
                .columns
                .iter()
                .map(|column| column.source_column_ordinal)
                .eq(self.parent_columns.iter().copied())
    }

    pub(crate) fn missing_parent_key() -> RelationalError {
        invalid_row(TABLE_NAME, CatalogError::InvalidForeignKeyColumn)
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
    pub(super) async fn mark_foreign_key_catalog(
        storage: &Storage,
        mut entry: TableCatalogRow,
    ) -> RelationalResult<()> {
        entry.foreign_key_marker = true;
        let bytes = entry.to_bytes()?;
        let mut tx = storage.begin().await?;
        tx.update(SYS_TABLES_ROOT_PAGE_ID.try_into()?, &encode_table_key(TABLE_ID), &bytes).await?;
        tx.commit().await?;
        Ok(())
    }

    pub(super) async fn foreign_key_root(&self) -> RelationalResult<Option<TreeId>> {
        self.table_entry_by_id(TABLE_ID)
            .await?
            .map(|table| Ok(table.root_page_id.try_into()?))
            .transpose()
    }

    pub(super) async fn create_foreign_key_catalog(&self) -> RelationalResult<TableMeta> {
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
        self.insert_table(schema).await
    }

    pub async fn foreign_keys(&self) -> RelationalResult<Vec<ForeignKey>> {
        let Some(root) = self.foreign_key_root().await? else { return Ok(Vec::new()) };
        let pairs = self.read(root.into(), TABLE_NAME, ColumnPair::decode).await?;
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

    pub(super) async fn insert_foreign_keys(
        &self,
        root: TreeId,
        keys: Vec<ForeignKey>,
    ) -> RelationalResult<()> {
        let mut id = self
            .read(root.into(), TABLE_NAME, ColumnPair::decode)
            .await?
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
                tx.insert(root, &encode_table_key(id), &pair.to_bytes()?).await?;
            }
        }
        Ok(())
    }

    pub(super) async fn delete_foreign_keys(&self, child: CatalogId) -> RelationalResult<()> {
        let Some(root) = self.foreign_key_root().await? else { return Ok(()) };
        let pairs = self.read(root.into(), TABLE_NAME, ColumnPair::decode).await?;
        let tx = self.transaction()?;
        for pair in pairs.into_iter().filter(|pair| pair.child == child) {
            tx.delete(root, &encode_table_key(pair.id)).await?;
        }
        Ok(())
    }

    pub(super) async fn check_drop_index(&self, dropped: &IndexCatalogRow) -> RelationalResult<()> {
        if !dropped.unique {
            return Ok(());
        }
        let keys = self.foreign_keys().await?;
        let mut inbound = keys.iter().filter(|key| key.parent == dropped.table_id).peekable();
        if inbound.peek().is_none() {
            return Ok(());
        }
        let parent = self.table_by_id(dropped.table_id).await?;
        let indexes = self.table_indexes(dropped.table_id).await?;
        let index = indexes
            .iter()
            .find(|index| index.schema.index_id == dropped.index_id)
            .ok_or_else(ForeignKey::missing_parent_key)?;
        for key in inbound {
            if key.matches_unique_index(index)
                && !key.matches_primary_key(&parent.schema)
                && !indexes.iter().any(|other| {
                    other.schema.index_id != dropped.index_id && key.matches_unique_index(other)
                })
            {
                let child = self.table_by_id(key.child).await?.schema.name;
                return Err(RelationalError::Constraint(
                    ConstraintError::ForeignKeyRequiresIndex { child, index: dropped.name.clone() },
                ));
            }
        }
        Ok(())
    }

    pub(super) async fn resolve_foreign_key(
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
            other = self.table(&definition.parent_table).await?.schema;
            &other
        };
        if super::is_system_table(parent.table_id) {
            return Err(invalid("cannot reference a system table"));
        }
        let child_columns = resolve_columns(child, &definition.columns)?;
        let parent_columns = resolve_columns(parent, &definition.parent_columns)?;
        let key = ForeignKey {
            child: child.table_id,
            parent: parent.table_id,
            child_columns,
            parent_columns,
        };
        // A self-reference declared by CREATE TABLE has only its primary key
        // available: there are no secondary indexes on the new table yet.
        if !key.matches_primary_key(parent)
            && (key.child == key.parent
                || !self
                    .table_indexes(key.parent)
                    .await?
                    .iter()
                    .any(|index| key.matches_unique_index(index)))
        {
            return Err(invalid(
                "referenced columns must match the declared primary key or a unique index",
            ));
        }
        if key
            .child_columns
            .iter()
            .zip(&key.parent_columns)
            .any(|(&c, &p)| child.row.columns[c].data_type != parent.row.columns[p].data_type)
        {
            return Err(invalid("child and referenced columns must have matching types"));
        }
        Ok(key)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Database, StatementTransactionMode as Mode, tuple::decode_refs};

    #[test]
    #[allow(clippy::panic_in_result_fn)]
    fn foreign_key_catalog_marks_first_use_and_upgrades_unmarked_entries() -> RelationalResult<()> {
        futures::executor::block_on(async {
            let dir = tempfile::tempdir()?;
            let path = dir.path().join("db");
            let db = Database::create(&path).await?;
            let root = SYS_TABLES_ROOT_PAGE_ID.try_into()?;
            let key = encode_table_key(TABLE_ID);
            assert!(db.storage.tree(root).await?.get(&key).await?.is_none());

            db.transact(Mode::Ddl, &[], async |s| {
                let id = ColumnSchema {
                    name: "id".into(),
                    data_type: DataType::Integer,
                    nullable: false,
                    primary_key: true,
                };
                s.create_table("parent", TupleSchema { columns: vec![id.clone()] }).await?;
                s.create_table_with_foreign_keys(
                    "child",
                    TupleSchema { columns: vec![id] },
                    &[ForeignKeyDefinition {
                        columns: vec!["id".into()],
                        parent_table: "parent".into(),
                        parent_columns: vec!["id".into()],
                    }],
                )
                .await?;
                Ok::<_, RelationalError>(())
            })
            .await?;
            let marker = async |db: &Database| -> RelationalResult<Vec<u8>> {
                let entry = db
                    .storage
                    .tree(root)
                    .await?
                    .get(&key)
                    .await?
                    .ok_or_else(ForeignKey::missing_parent_key)?;
                let fields = decode_refs(entry.value())?;
                // Old sys_tables decoders require every private field to be an
                // unsigned primary key ordinal, so they cannot accept this row.
                assert!(matches!(fields.as_slice(), [_, _, _, ValueRef::String(_)]));
                Ok(entry.value().to_vec())
            };
            let marked = marker(&db).await?;

            // Emulate the catalog prior to the guard, then reopen with the new engine.
            let catalog = Catalog::new(&db.storage);
            let mut entry = catalog
                .table_entry_by_id(TABLE_ID)
                .await?
                .ok_or_else(ForeignKey::missing_parent_key)?;
            entry.foreign_key_marker = false;
            let mut tx = db.storage.begin().await?;
            tx.update(root, &key, &entry.to_bytes()?).await?;
            tx.commit().await?;
            drop(tx);
            drop(db);
            let db = Database::open(&path).await?;
            assert_eq!(marker(&db).await?, marked);
            assert_eq!(Catalog::new(&db.storage).foreign_keys().await?.len(), 1);
            Ok(())
        })
    }
}
