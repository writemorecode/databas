//! Scoped, SQL-independent relational work. Cursors borrow a statement, but
//! neither rows nor schema descriptions borrow storage pages.

use std::cell::{OnceCell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use std::rc::Rc;

use crate::catalog::{Catalog, IndexMeta, TableMeta, is_system_table};
use crate::cursor::{Scan, decode_table_key, encode_table_key, index_target};
use crate::records::{
    RowChange, backfill, change_row, decode_record, invalid_record, validate_row,
};
use crate::storage::Storage;
use crate::{
    IndexSchema, IndexValueRange, InvalidArgumentError, LockError, LockMode, RelationalError,
    RelationalResult, Row, ScanDirection, TableId, TableKey, TableKeyBound, TableKeyRange,
    TableSchema, TupleSchema, TxnId, Value,
};

struct ResolvedTable {
    table: TableMeta,
    indexes: OnceCell<Vec<IndexMeta>>,
}

/// The work handle passed to an [`ActiveTransaction::statement`](crate::ActiveTransaction::statement)
/// callback. Row operations require declared read or write access to the table;
/// catalog changes require DDL admission. Schema descriptions are checked
/// against the current catalog before their storage trees are used.
pub struct Statement<'db> {
    catalog: Catalog<'db>,
    id: TxnId,
    ddl: bool,
    access: BTreeMap<TableId, LockMode>,
    tables: RefCell<HashMap<TableId, Rc<ResolvedTable>>>,
}

impl<'db> Statement<'db> {
    pub(crate) fn new(
        storage: &'db Storage,
        id: TxnId,
        ddl: bool,
        access: BTreeMap<TableId, LockMode>,
    ) -> Self {
        Self {
            catalog: Catalog::new(storage, Some(id)),
            id,
            ddl,
            access,
            tables: RefCell::default(),
        }
    }

    /// Looks up a table in the statement's catalog, including its own DDL.
    pub fn table_schema_by_name(&self, name: &str) -> RelationalResult<TableSchema> {
        if let Some(table) =
            self.tables.borrow().values().find(|table| table.table.schema.name == name)
        {
            return Ok(table.table.schema.clone());
        }
        Ok(self.remember(self.catalog.table(name)?).table.schema.clone())
    }

    /// Returns the table's secondary indexes in catalog ID order.
    pub fn index_schemas_for_table(
        &self,
        table: &TableSchema,
    ) -> RelationalResult<Vec<IndexSchema>> {
        let table = self.resolve(table)?;
        Ok(self.indexes(&table)?.iter().map(|index| index.schema.clone()).collect())
    }

    pub fn create_table(&mut self, name: &str, row: TupleSchema) -> RelationalResult<TableSchema> {
        self.require_ddl()?;
        self.catalog.create_table(self.id, name, row)
    }

    /// Creates a non-unique secondary index and backfills existing rows.
    pub fn create_index(
        &mut self,
        name: &str,
        table_name: &str,
        columns: &[&str],
    ) -> RelationalResult<IndexSchema> {
        self.require_ddl()?;
        let table = self.catalog.table(table_name)?;
        let index = self.catalog.create_index(self.id, name, &table.schema, columns)?;
        backfill(self.catalog, &table, &index)?;
        Ok(index.schema)
    }

    /// Drops a table and all of its secondary indexes.
    pub fn drop_table(&mut self, name: &str) -> RelationalResult<()> {
        self.require_ddl()?;
        self.catalog.drop_table(self.id, name)
    }

    pub fn drop_index(&mut self, name: &str) -> RelationalResult<()> {
        self.require_ddl()?;
        self.catalog.drop_index(self.id, name)
    }

    /// Streams rows in primary-key order. After a write to the scanned tree,
    /// traversal resumes strictly beyond the last emitted key.
    pub fn table_scan<'stmt>(
        &'stmt self,
        table: &TableSchema,
        range: TableKeyRange,
        direction: ScanDirection,
    ) -> RelationalResult<impl Iterator<Item = RelationalResult<Row>> + use<'stmt, 'db>> {
        let table = self.authorize(table, LockMode::Shared)?;
        let cursor = self.catalog.cursor(table.table.root)?;
        let bounds = (table_bound(range.lower), table_bound(range.upper));
        let mut scan = Scan::new(cursor, bounds, direction);
        Ok(scan_rows(move || {
            let Some((record, key)) = scan.next_record(|record, _| {
                record.with_key(|key| {
                    let key = decode_table_key(key)?;
                    Ok(encode_table_key(key))
                })?
            })?
            else {
                return Ok(None);
            };
            decode_record(&table.table.schema, decode_table_key(key)?, &record).map(Some)
        }))
    }

    /// Streams rows in secondary-index order, with primary key as the tiebreaker.
    /// Bounded scans require a single-column index.
    pub fn index_scan<'stmt>(
        &'stmt self,
        table: &TableSchema,
        index: &IndexSchema,
        range: &IndexValueRange,
        direction: ScanDirection,
    ) -> RelationalResult<impl Iterator<Item = RelationalResult<Row>> + use<'stmt, 'db>> {
        let table = self.authorize(table, LockMode::Shared)?;
        let index = self
            .indexes(&table)?
            .iter()
            .find(|candidate| candidate.schema == *index)
            .ok_or_else(|| schema_mismatch(&index.name))?;
        if index.schema.columns.len() != 1 && (range.lower.is_some() || range.upper.is_some()) {
            return Err(RelationalError::InvalidArgument(
                InvalidArgumentError::BoundedCompositeIndexScan { name: index.schema.name.clone() },
            ));
        }
        let mut scan = Scan::new(self.catalog.cursor(index.root)?, range.encode()?, direction);
        let mut cursor = self.catalog.cursor(table.table.root)?;
        Ok(scan_rows(move || {
            let Some((entry, _)) = scan.next_record(|entry, previous| {
                let mut key = previous.unwrap_or_default();
                entry.with_key(|bytes| {
                    key.clear();
                    key.extend_from_slice(bytes);
                })?;
                Ok(key)
            })?
            else {
                return Ok(None);
            };
            let key = index_target(&entry)?;
            let record = cursor.get(&encode_table_key(key))?.ok_or_else(|| {
                invalid_record(&table.table.schema, key, "index entry references missing table row")
            })?;
            decode_record(&table.table.schema, key, &record).map(Some)
        }))
    }

    /// Inserts a row. The first value is its explicit integer primary key.
    pub fn insert(&self, table: &TableSchema, values: &[Value]) -> RelationalResult<()> {
        let table = self.authorize(table, LockMode::Exclusive)?;
        let key = validate_row(&table.table.schema, values)?;
        change_row(
            self.catalog,
            &table.table,
            self.indexes(&table)?,
            key,
            RowChange::Insert(values),
        )
    }

    /// Replaces the row with `key`. Its primary key cannot change.
    pub fn update(
        &self,
        table: &TableSchema,
        key: TableKey,
        values: &[Value],
    ) -> RelationalResult<()> {
        let table = self.authorize(table, LockMode::Exclusive)?;
        let schema = &table.table.schema;
        if validate_row(schema, values)? != key {
            return Err(RelationalError::InvalidArgument(InvalidArgumentError::PrimaryKeyUpdate {
                table: schema.name.clone(),
                column: schema.row.columns[0].name.clone(),
            }));
        }
        change_row(
            self.catalog,
            &table.table,
            self.indexes(&table)?,
            key,
            RowChange::Update(values),
        )
    }

    pub fn delete(&self, table: &TableSchema, key: TableKey) -> RelationalResult<()> {
        let table = self.authorize(table, LockMode::Exclusive)?;
        change_row(self.catalog, &table.table, self.indexes(&table)?, key, RowChange::Delete)
    }

    fn require_ddl(&mut self) -> RelationalResult<()> {
        if !self.ddl {
            return Err(RelationalError::InvalidArgument(InvalidArgumentError::DdlRequired));
        }
        // DDL can replace a catalog object, including one whose ID was reused.
        self.tables.get_mut().clear();
        Ok(())
    }

    fn resolve(&self, schema: &TableSchema) -> RelationalResult<Rc<ResolvedTable>> {
        if let Some(table) = self.tables.borrow().get(&schema.table_id.into()) {
            return if table.table.schema == *schema {
                Ok(Rc::clone(table))
            } else {
                Err(schema_mismatch(&schema.name))
            };
        }
        let table = self.catalog.table(&schema.name)?;
        if table.schema != *schema {
            return Err(schema_mismatch(&schema.name));
        }
        Ok(self.remember(table))
    }

    fn remember(&self, table: TableMeta) -> Rc<ResolvedTable> {
        let id = table.schema.table_id.into();
        let table = Rc::new(ResolvedTable { table, indexes: OnceCell::new() });
        self.tables.borrow_mut().insert(id, Rc::clone(&table));
        table
    }

    fn authorize(
        &self,
        schema: &TableSchema,
        mode: LockMode,
    ) -> RelationalResult<Rc<ResolvedTable>> {
        let table = self.resolve(schema)?;
        if mode == LockMode::Exclusive && is_system_table(schema.table_id) {
            return Err(RelationalError::InvalidArgument(InvalidArgumentError::SystemTableWrite {
                name: schema.name.clone(),
            }));
        }
        let table_id = schema.table_id.into();
        if !self.ddl && self.access.get(&table_id).is_none_or(|&held| held < mode) {
            return Err(LockError::AccessNotDeclared { table_id, requested: mode }.into());
        }
        Ok(table)
    }

    fn indexes<'t>(&self, table: &'t ResolvedTable) -> RelationalResult<&'t [IndexMeta]> {
        if let Some(indexes) = table.indexes.get() {
            return Ok(indexes);
        }
        Ok(table.indexes.get_or_init({
            let indexes = self.catalog.table_indexes(table.table.schema.table_id)?;
            move || indexes
        }))
    }
}

fn table_bound(bound: Option<TableKeyBound>) -> Bound<crate::cursor::EncodedTableKey> {
    match bound {
        Some(TableKeyBound::Inclusive(key)) => Bound::Included(encode_table_key(key)),
        Some(TableKeyBound::Exclusive(key)) => Bound::Excluded(encode_table_key(key)),
        None => Bound::Unbounded,
    }
}

fn scan_rows(
    mut next: impl FnMut() -> RelationalResult<Option<Row>>,
) -> impl Iterator<Item = RelationalResult<Row>> {
    let mut done = false;
    std::iter::from_fn(move || {
        if done {
            return None;
        }
        match next() {
            Ok(Some(row)) => Some(Ok(row)),
            Ok(None) => {
                done = true;
                None
            }
            Err(error) => {
                done = true;
                Some(Err(error))
            }
        }
    })
}

fn schema_mismatch(name: &str) -> RelationalError {
    RelationalError::InvalidArgument(InvalidArgumentError::SchemaMismatch { name: name.into() })
}
