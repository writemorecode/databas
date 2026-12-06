//! Persistent catalog access. Roots and index metadata are resolved here, never
//! supplied by callers. System catalogs keep their existing tree/tuple format.

use std::collections::HashMap;

mod format;

pub use format::is_system_table;
use format::{
    CatalogError, CatalogObjectKind, ColumnCatalogRow, IndexCatalogRow, SYS_COLUMNS_ROOT_PAGE_ID,
    SYS_INDEXES_ROOT_PAGE_ID, SYS_TABLES_ROOT_PAGE_ID, TableCatalogRow, system_table_schemas,
};

use crate::cursor::{decode_table_key, encode_table_key};
use crate::storage::{Direction, KeyBounds, Storage, Transaction, Tree, TreeId};
use crate::tuple::{ValueRef, decode_refs};
use crate::{
    CatalogId, ColumnSchema, ConstraintError, CorruptionComponent, CorruptionError, CorruptionKind,
    IndexColumnSchema, IndexSchema, InvalidArgumentError, PageId, RelationalError,
    RelationalResult, TableSchema, TupleSchema,
};

#[derive(Clone, Copy)]
pub struct Catalog<'db> {
    source: Source<'db>,
}

#[derive(Clone, Copy)]
enum Source<'db> {
    Storage(&'db Storage),
    Transaction(&'db Transaction),
}

pub struct TableMeta {
    pub schema: TableSchema,
    pub root: TreeId,
}

pub struct IndexMeta {
    pub schema: IndexSchema,
    pub root: TreeId,
}

impl<'db> Catalog<'db> {
    pub fn new(storage: &'db Storage) -> Self {
        Self { source: Source::Storage(storage) }
    }

    pub fn in_transaction(transaction: &'db Transaction) -> Self {
        Self { source: Source::Transaction(transaction) }
    }

    pub fn initialize(storage: &Storage) -> RelationalResult<()> {
        let mut allocated = 0;
        let mut missing = 0;
        for table in system_table_schemas() {
            if storage.tree_root_is_allocated(table.root_page_id)? {
                allocated += 1;
            } else if missing == 0 {
                missing = table.root_page_id;
            }
        }
        if allocated == 0 {
            let mut transaction = storage.begin()?;
            if let Err(error) = Self::seed(&transaction) {
                transaction.rollback()?;
                return Err(error);
            }
            transaction.commit()?;
        } else if missing != 0 {
            return Err(corruption(
                Some(missing),
                CorruptionKind::MissingSystemCatalogRoot { page_id: missing },
            ));
        }

        let system = [SYS_TABLES_ROOT_PAGE_ID, SYS_INDEXES_ROOT_PAGE_ID, SYS_COLUMNS_ROOT_PAGE_ID];
        for root in system {
            storage.validate_tree_page_formats(root)?;
        }
        let catalog = Catalog::new(storage);
        let mut roots = catalog
            .tables()?
            .into_iter()
            .map(|row| row.root_page_id)
            .chain(catalog.indexes()?.into_iter().map(|row| row.root_page_id))
            .collect::<Vec<_>>();
        roots.sort_unstable();
        roots.dedup();
        for root in roots.into_iter().filter(|root| !system.contains(root)) {
            storage.validate_tree_page_formats(root)?;
        }
        // Validate column tuples on demand, as with table and index schema lookup.
        Ok(())
    }

    fn seed(transaction: &Transaction) -> RelationalResult<()> {
        for table in system_table_schemas() {
            let expected = table.root_page_id;
            let actual = u64::from(transaction.create_tree()?);
            if actual != expected {
                return Err(corruption(
                    Some(actual),
                    CorruptionKind::UnexpectedSystemCatalogRoot { expected, actual },
                ));
            }
        }
        let tables = SYS_TABLES_ROOT_PAGE_ID.try_into()?;
        let columns = SYS_COLUMNS_ROOT_PAGE_ID.try_into()?;
        let mut next_column = 1;
        for table in system_table_schemas() {
            let row = TableCatalogRow {
                table_id: table.table_id,
                name: table.name.into(),
                root_page_id: table.root_page_id,
            };
            transaction.insert(tables, &encode_table_key(row.table_id), &row.to_bytes()?)?;
            for (ordinal, column) in table.columns.iter().enumerate() {
                let row = ColumnCatalogRow {
                    column_id: next_column,
                    object_kind: CatalogObjectKind::Table,
                    object_id: table.table_id,
                    ordinal: ordinal as u64,
                    name: column.name.into(),
                    data_type: column.data_type,
                    nullable: column.nullable,
                    primary_key: column.primary_key,
                    source_table_id: None,
                    source_column_ordinal: None,
                };
                transaction.insert(columns, &encode_table_key(row.column_id), &row.to_bytes()?)?;
                next_column += 1;
            }
        }
        Ok(())
    }

    pub fn transaction(&self) -> RelationalResult<&'db Transaction> {
        match self.source {
            Source::Transaction(transaction) => Ok(transaction),
            Source::Storage(_) => {
                Err(RelationalError::Internal(crate::error::InternalError::InvariantViolation(
                    crate::error::InvariantViolation::NoActiveTransaction,
                )))
            }
        }
    }

    pub fn read_tree(&self, root: TreeId) -> RelationalResult<Tree<'db>> {
        Ok(match self.source {
            Source::Transaction(transaction) => transaction.tree(root)?,
            Source::Storage(storage) => storage.tree(root)?,
        })
    }

    pub fn table(&self, name: &str) -> RelationalResult<TableMeta> {
        let table = find_table(self.tables()?, name)?;
        let mut columns: Vec<_> = self
            .columns()?
            .into_iter()
            .filter(|row| {
                row.object_kind == CatalogObjectKind::Table && row.object_id == table.table_id
            })
            .collect();
        columns.sort_by_key(|row| row.ordinal);
        Ok(TableMeta {
            schema: TableSchema {
                table_id: table.table_id,
                name: table.name,
                row: TupleSchema { columns: columns.into_iter().map(column_schema).collect() },
            },
            root: table.root_page_id.try_into()?,
        })
    }

    pub fn table_indexes(&self, table_id: CatalogId) -> RelationalResult<Vec<IndexMeta>> {
        // Legacy system indexes can be listed in sys_indexes and dropped, but
        // catalog writes have never maintained them.
        if is_system_table(table_id) {
            return Ok(Vec::new());
        }
        let mut indexes: Vec<_> =
            self.indexes()?.into_iter().filter(|row| row.table_id == table_id).collect();
        if indexes.is_empty() {
            return Ok(Vec::new());
        }
        indexes.sort_by_key(|row| row.index_id);
        let mut columns: HashMap<_, Vec<_>> =
            indexes.iter().map(|row| (row.index_id, Vec::new())).collect();
        for row in
            self.columns()?.into_iter().filter(|row| row.object_kind == CatalogObjectKind::Index)
        {
            if let Some(columns) = columns.get_mut(&row.object_id) {
                columns.push(row);
            }
        }
        indexes
            .into_iter()
            .map(|index| {
                let mut rows = columns.remove(&index.index_id).unwrap_or_default();
                rows.sort_by_key(|row| row.ordinal);
                let columns = rows
                    .into_iter()
                    .map(|row| {
                        let ordinal = row.source_column_ordinal.unwrap_or(row.ordinal);
                        let source_column_ordinal =
                            usize::try_from(ordinal).map_err(|e| invalid_row("sys_columns", e))?;
                        Ok(IndexColumnSchema { source_column_ordinal, column: column_schema(row) })
                    })
                    .collect::<RelationalResult<_>>()?;
                Ok(IndexMeta {
                    schema: IndexSchema {
                        index_id: index.index_id,
                        name: index.name,
                        table_id,
                        unique: index.unique,
                        columns,
                    },
                    root: index.root_page_id.try_into()?,
                })
            })
            .collect()
    }

    pub fn create_table(&self, name: &str, row: TupleSchema) -> RelationalResult<TableSchema> {
        validate_primary_key(name, &row)?;
        for column in &row.columns {
            let valid = match column.data_type {
                crate::DataType::Decimal { precision, scale } => {
                    crate::Decimal::valid_type(precision, scale)
                }
                crate::DataType::Char(width) => width != 0,
                _ => true,
            };
            if !valid {
                return Err(RelationalError::InvalidArgument(
                    InvalidArgumentError::InvalidColumnType {
                        column: column.name.clone(),
                        data_type: column.data_type,
                    },
                ));
            }
        }
        let tables = self.tables()?;
        if tables.iter().any(|row| row.name == name) {
            return Err(RelationalError::Constraint(ConstraintError::DuplicateTableName {
                name: name.into(),
            }));
        }
        let table_id = next_object_id(&tables, &self.indexes()?)?;
        let columns = self
            .new_columns()?
            .zip(row.columns.iter().enumerate())
            .map(|(column_id, (ordinal, column))| {
                column_row(column_id, CatalogObjectKind::Table, table_id, ordinal, column, None)
            })
            .collect::<RelationalResult<Vec<_>>>()?;
        let transaction = self.transaction()?;
        let root_page_id = transaction.create_tree()?.into();
        let entry = TableCatalogRow { table_id, name: name.into(), root_page_id };
        transaction.insert(
            SYS_TABLES_ROOT_PAGE_ID.try_into()?,
            &encode_table_key(table_id),
            &entry.to_bytes()?,
        )?;
        self.insert_columns(columns)?;
        Ok(TableSchema { table_id, name: name.into(), row })
    }

    pub fn create_index(
        &self,
        name: &str,
        table: &TableSchema,
        columns: &[&str],
    ) -> RelationalResult<IndexMeta> {
        if columns.is_empty() {
            return Err(RelationalError::InvalidArgument(InvalidArgumentError::EmptyIndexColumns));
        }
        let indexes = self.indexes()?;
        if indexes.iter().any(|row| row.name == name) {
            return Err(RelationalError::Constraint(ConstraintError::DuplicateIndexName {
                name: name.into(),
            }));
        }
        if is_system_table(table.table_id) {
            return Err(RelationalError::InvalidArgument(InvalidArgumentError::SystemTableIndex {
                name: table.name.clone(),
            }));
        }
        let index_id = next_object_id(&self.tables()?, &indexes)?;
        let columns = columns
            .iter()
            .map(|&name| {
                table
                    .row
                    .columns
                    .iter()
                    .enumerate()
                    .find(|(_, column)| column.name == name)
                    .map(|(source_column_ordinal, column)| IndexColumnSchema {
                        source_column_ordinal,
                        column: column.clone(),
                    })
                    .ok_or_else(|| {
                        RelationalError::InvalidArgument(InvalidArgumentError::ColumnNotFound {
                            table: table.name.clone(),
                            column: name.into(),
                        })
                    })
            })
            .collect::<RelationalResult<Vec<_>>>()?;
        let catalog_columns = self
            .new_columns()?
            .zip(columns.iter().enumerate())
            .map(|(column_id, (ordinal, column))| {
                column_row(
                    column_id,
                    CatalogObjectKind::Index,
                    index_id,
                    ordinal,
                    &column.column,
                    Some((table.table_id, column.source_column_ordinal)),
                )
            })
            .collect::<RelationalResult<Vec<_>>>()?;
        let transaction = self.transaction()?;
        let root = transaction.create_tree()?;
        let row = IndexCatalogRow {
            index_id,
            name: name.into(),
            table_id: table.table_id,
            root_page_id: root.into(),
            unique: false,
        };
        transaction.insert(
            SYS_INDEXES_ROOT_PAGE_ID.try_into()?,
            &encode_table_key(index_id),
            &row.to_bytes()?,
        )?;
        self.insert_columns(catalog_columns)?;
        Ok(IndexMeta {
            schema: IndexSchema {
                index_id,
                name: name.into(),
                table_id: table.table_id,
                unique: false,
                columns,
            },
            root,
        })
    }

    pub fn drop_table(&self, name: &str) -> RelationalResult<()> {
        let table = find_table(self.tables()?, name)?;
        if is_system_table(table.table_id) {
            return Err(RelationalError::InvalidArgument(InvalidArgumentError::SystemTableDrop {
                name: name.into(),
            }));
        }
        let indexes: Vec<_> =
            self.indexes()?.into_iter().filter(|row| row.table_id == table.table_id).collect();
        let index_ids: std::collections::HashSet<_> =
            indexes.iter().map(|row| row.index_id).collect();
        self.delete_columns(|row| match row.object_kind {
            CatalogObjectKind::Table => row.object_id == table.table_id,
            CatalogObjectKind::Index => index_ids.contains(&row.object_id),
        })?;
        let transaction = self.transaction()?;
        let indexes_root = SYS_INDEXES_ROOT_PAGE_ID.try_into()?;
        for index in indexes {
            transaction.destroy_tree(index.root_page_id.try_into()?)?;
            transaction.delete(indexes_root, &encode_table_key(index.index_id))?;
        }
        transaction.destroy_tree(table.root_page_id.try_into()?)?;
        transaction
            .delete(SYS_TABLES_ROOT_PAGE_ID.try_into()?, &encode_table_key(table.table_id))?;
        Ok(())
    }

    pub fn drop_index(&self, name: &str) -> RelationalResult<()> {
        let index = self.indexes()?.into_iter().find(|row| row.name == name).ok_or_else(|| {
            RelationalError::InvalidArgument(InvalidArgumentError::IndexNotFound {
                name: name.into(),
            })
        })?;
        let transaction = self.transaction()?;
        transaction.destroy_tree(index.root_page_id.try_into()?)?;
        self.delete_columns(|row| {
            row.object_kind == CatalogObjectKind::Index && row.object_id == index.index_id
        })?;
        transaction
            .delete(SYS_INDEXES_ROOT_PAGE_ID.try_into()?, &encode_table_key(index.index_id))?;
        Ok(())
    }

    fn tables(&self) -> RelationalResult<Vec<TableCatalogRow>> {
        self.read(SYS_TABLES_ROOT_PAGE_ID, "sys_tables", TableCatalogRow::decode)
    }

    fn indexes(&self) -> RelationalResult<Vec<IndexCatalogRow>> {
        self.read(SYS_INDEXES_ROOT_PAGE_ID, "sys_indexes", IndexCatalogRow::decode)
    }

    fn columns(&self) -> RelationalResult<Vec<ColumnCatalogRow>> {
        self.read(SYS_COLUMNS_ROOT_PAGE_ID, "sys_columns", ColumnCatalogRow::decode)
    }

    fn read<T>(
        &self,
        root: PageId,
        name: &'static str,
        decode: fn(&[ValueRef<'_>]) -> Result<T, CatalogError>,
    ) -> RelationalResult<Vec<T>> {
        let mut scan = self.read_tree(root.try_into()?)?.scan(KeyBounds::all(), Direction::Forward);
        let mut rows = Vec::new();
        while let Some(record) = scan.next_record()? {
            decode_table_key(record.key())?;
            let values = decode_refs(record.value()).map_err(|e| invalid_row(name, e))?;
            rows.push(decode(&values).map_err(|e| invalid_row(name, e))?);
        }
        Ok(rows)
    }

    fn new_columns(
        &self,
    ) -> RelationalResult<impl Iterator<Item = RelationalResult<CatalogId>> + use<>> {
        let max = self.columns()?.into_iter().map(|row| row.column_id).max().unwrap_or(0);
        Ok((i64::from(max) + 1..)
            .map(|id| CatalogId::try_from(id).map_err(|_outside_catalog_id_range| id_exhausted())))
    }

    fn insert_columns(&self, rows: Vec<ColumnCatalogRow>) -> RelationalResult<()> {
        let transaction = self.transaction()?;
        let root = SYS_COLUMNS_ROOT_PAGE_ID.try_into()?;
        for row in rows {
            transaction.insert(root, &encode_table_key(row.column_id), &row.to_bytes()?)?;
        }
        Ok(())
    }

    fn delete_columns(&self, filter: impl Fn(&ColumnCatalogRow) -> bool) -> RelationalResult<()> {
        let rows = self.columns()?;
        let transaction = self.transaction()?;
        let root = SYS_COLUMNS_ROOT_PAGE_ID.try_into()?;
        for row in rows.iter().filter(|row| filter(row)) {
            transaction.delete(root, &encode_table_key(row.column_id))?;
        }
        Ok(())
    }
}

fn find_table(tables: Vec<TableCatalogRow>, name: &str) -> RelationalResult<TableCatalogRow> {
    tables.into_iter().find(|row| row.name == name).ok_or_else(|| {
        RelationalError::InvalidArgument(InvalidArgumentError::TableNotFound { name: name.into() })
    })
}

fn next_object_id(
    tables: &[TableCatalogRow],
    indexes: &[IndexCatalogRow],
) -> RelationalResult<CatalogId> {
    tables
        .iter()
        .map(|row| row.table_id)
        .chain(indexes.iter().map(|row| row.index_id))
        .max()
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(id_exhausted)
}

fn id_exhausted() -> RelationalError {
    RelationalError::InvalidArgument(InvalidArgumentError::CatalogIdsExhausted)
}

fn column_schema(row: ColumnCatalogRow) -> ColumnSchema {
    ColumnSchema {
        name: row.name,
        data_type: row.data_type,
        nullable: row.nullable,
        primary_key: row.primary_key,
    }
}

fn column_row(
    id: RelationalResult<CatalogId>,
    kind: CatalogObjectKind,
    object_id: CatalogId,
    ordinal: usize,
    column: &ColumnSchema,
    source: Option<(CatalogId, usize)>,
) -> RelationalResult<ColumnCatalogRow> {
    Ok(ColumnCatalogRow {
        column_id: id?,
        object_kind: kind,
        object_id,
        ordinal: ordinal as u64,
        name: column.name.clone(),
        data_type: column.data_type,
        nullable: column.nullable,
        primary_key: column.primary_key,
        source_table_id: source.map(|(id, _)| id),
        source_column_ordinal: source.map(|(_, ordinal)| ordinal as u64),
    })
}

fn validate_primary_key(name: &str, row: &TupleSchema) -> RelationalResult<()> {
    let invalid = |reason: &str| {
        RelationalError::InvalidArgument(InvalidArgumentError::InvalidPrimaryKey {
            table: name.into(),
            reason: reason.into(),
        })
    };
    if row.columns.iter().filter(|column| column.primary_key).count() != 1 {
        return Err(invalid("tables must declare exactly one primary key"));
    }
    let primary = row
        .columns
        .first()
        .filter(|column| column.primary_key)
        .ok_or_else(|| invalid("primary key must be the first column"))?;
    if primary.data_type != crate::DataType::Integer {
        return Err(invalid("primary key must use INT type"));
    }
    if primary.nullable {
        return Err(invalid("primary key cannot be nullable"));
    }
    Ok(())
}

fn corruption(page_id: Option<PageId>, kind: CorruptionKind) -> RelationalError {
    RelationalError::Corruption(CorruptionError {
        component: CorruptionComponent::Catalog,
        page_id,
        kind,
    })
}

fn invalid_row(table: &'static str, e: impl std::error::Error) -> RelationalError {
    corruption(None, CorruptionKind::InvalidCatalogRow { table, reason: e.to_string() })
}
