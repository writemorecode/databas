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
use crate::storage::{Direction, KeyBounds, Storage, Tree, TreeCursor};
use crate::tuple::{ValueRef, decode_refs};
use crate::{
    CatalogId, ColumnSchema, ConstraintError, CorruptionComponent, CorruptionError, CorruptionKind,
    IndexColumnSchema, IndexSchema, InvalidArgumentError, PageId, RelationalError,
    RelationalResult, TableSchema, TupleSchema, TxnId,
};

#[derive(Clone, Copy)]
pub struct Catalog<'db> {
    storage: &'db Storage,
    transaction: Option<TxnId>,
}

pub struct TableMeta {
    pub schema: TableSchema,
    pub root: PageId,
}

pub struct IndexMeta {
    pub schema: IndexSchema,
    pub root: PageId,
}

impl<'db> Catalog<'db> {
    pub fn new(storage: &'db Storage, transaction: Option<TxnId>) -> Self {
        Self { storage, transaction }
    }

    pub fn initialize(&self) -> RelationalResult<()> {
        let mut allocated = 0;
        let mut missing = 0;
        for table in system_table_schemas() {
            if self.storage.tree_root_is_allocated(table.root_page_id)? {
                allocated += 1;
            } else if missing == 0 {
                missing = table.root_page_id;
            }
        }
        if allocated == 0 {
            let id = self.storage.begin_transaction()?;
            if let Err(error) = self.seed(id) {
                self.storage.rollback_transaction(id)?;
                return Err(error);
            }
            self.storage.commit_transaction(id)?;
        } else if missing != 0 {
            return Err(corruption(
                Some(missing),
                CorruptionKind::MissingSystemCatalogRoot { page_id: missing },
            ));
        }

        let system = [SYS_TABLES_ROOT_PAGE_ID, SYS_INDEXES_ROOT_PAGE_ID, SYS_COLUMNS_ROOT_PAGE_ID];
        for root in system {
            self.storage.validate_tree_page_formats(root)?;
        }
        let mut roots = self
            .tables()?
            .into_iter()
            .map(|row| row.root_page_id)
            .chain(self.indexes()?.into_iter().map(|row| row.root_page_id))
            .collect::<Vec<_>>();
        roots.sort_unstable();
        roots.dedup();
        for root in roots.into_iter().filter(|root| !system.contains(root)) {
            self.storage.validate_tree_page_formats(root)?;
        }
        // Validate column tuples on demand, as with table and index schema lookup.
        Ok(())
    }

    fn seed(&self, id: TxnId) -> RelationalResult<()> {
        for table in system_table_schemas() {
            let expected = table.root_page_id;
            let actual = self.storage.transaction_create_tree(id)?.root_page_id();
            if actual != expected {
                return Err(corruption(
                    Some(actual),
                    CorruptionKind::UnexpectedSystemCatalogRoot { expected, actual },
                ));
            }
        }
        let catalog = Self::new(self.storage, Some(id));
        let mut tables = catalog.cursor(SYS_TABLES_ROOT_PAGE_ID)?;
        let mut columns = catalog.cursor(SYS_COLUMNS_ROOT_PAGE_ID)?;
        let mut next_column = 1;
        for table in system_table_schemas() {
            let row = TableCatalogRow {
                table_id: table.table_id,
                name: table.name.into(),
                root_page_id: table.root_page_id,
            };
            tables.insert(&encode_table_key(row.table_id), &row.to_bytes()?)?;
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
                columns.insert(&encode_table_key(row.column_id), &row.to_bytes()?)?;
                next_column += 1;
            }
        }
        Ok(())
    }

    pub fn cursor(&self, root: PageId) -> RelationalResult<TreeCursor> {
        Ok(match self.transaction {
            Some(id) => self.storage.transaction_tree_cursor(id, root)?,
            None => self.storage.tree_cursor(root)?,
        })
    }

    pub fn read_tree(&self, root: PageId) -> RelationalResult<Tree<'db>> {
        Ok(self.storage.tree(root.try_into()?)?)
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
            root: table.root_page_id,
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
                    root: index.root_page_id,
                })
            })
            .collect()
    }

    pub fn create_table(
        &self,
        id: TxnId,
        name: &str,
        row: TupleSchema,
    ) -> RelationalResult<TableSchema> {
        validate_primary_key(name, &row)?;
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
        let root_page_id = self.storage.transaction_create_tree(id)?.root_page_id();
        let entry = TableCatalogRow { table_id, name: name.into(), root_page_id };
        self.cursor(SYS_TABLES_ROOT_PAGE_ID)?
            .insert(&encode_table_key(table_id), &entry.to_bytes()?)?;
        self.insert_columns(columns)?;
        Ok(TableSchema { table_id, name: name.into(), row })
    }

    pub fn create_index(
        &self,
        id: TxnId,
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
        let root = self.storage.transaction_create_tree(id)?.root_page_id();
        let row = IndexCatalogRow {
            index_id,
            name: name.into(),
            table_id: table.table_id,
            root_page_id: root,
            unique: false,
        };
        self.cursor(SYS_INDEXES_ROOT_PAGE_ID)?
            .insert(&encode_table_key(index_id), &row.to_bytes()?)?;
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

    pub fn drop_table(&self, id: TxnId, name: &str) -> RelationalResult<()> {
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
        let mut cursor = self.cursor(SYS_INDEXES_ROOT_PAGE_ID)?;
        for index in indexes {
            self.storage.transaction_destroy_tree(id, index.root_page_id)?;
            cursor.delete(&encode_table_key(index.index_id))?;
        }
        self.storage.transaction_destroy_tree(id, table.root_page_id)?;
        self.cursor(SYS_TABLES_ROOT_PAGE_ID)?.delete(&encode_table_key(table.table_id))?;
        Ok(())
    }

    pub fn drop_index(&self, id: TxnId, name: &str) -> RelationalResult<()> {
        let index = self.indexes()?.into_iter().find(|row| row.name == name).ok_or_else(|| {
            RelationalError::InvalidArgument(InvalidArgumentError::IndexNotFound {
                name: name.into(),
            })
        })?;
        self.storage.transaction_destroy_tree(id, index.root_page_id)?;
        self.delete_columns(|row| {
            row.object_kind == CatalogObjectKind::Index && row.object_id == index.index_id
        })?;
        self.cursor(SYS_INDEXES_ROOT_PAGE_ID)?.delete(&encode_table_key(index.index_id))?;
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
        let mut scan = self.read_tree(root)?.scan(KeyBounds::all(), Direction::Forward);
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
        let mut cursor = self.cursor(SYS_COLUMNS_ROOT_PAGE_ID)?;
        for row in rows {
            cursor.insert(&encode_table_key(row.column_id), &row.to_bytes()?)?;
        }
        Ok(())
    }

    fn delete_columns(&self, filter: impl Fn(&ColumnCatalogRow) -> bool) -> RelationalResult<()> {
        let rows = self.columns()?;
        let mut cursor = self.cursor(SYS_COLUMNS_ROOT_PAGE_ID)?;
        for row in rows.iter().filter(|row| filter(row)) {
            cursor.delete(&encode_table_key(row.column_id))?;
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
