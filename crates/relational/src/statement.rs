//! Scoped, SQL-independent relational work. Cursors borrow a statement, but
//! neither rows nor schema descriptions borrow storage pages.

use futures::{
    StreamExt,
    stream::{self, LocalBoxStream},
};
use std::cell::{OnceCell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use std::rc::Rc;
pub type RowStream<'a> = LocalBoxStream<'a, RelationalResult<Row>>;

use crate::Database;
use crate::catalog::{Catalog, ForeignKey, IndexMeta, TableMeta, is_system_table};
use crate::cursor::{encode_table_key, storage_direction};
use crate::keys::{KeyRange, declared_key, is_row_key};
use crate::lock_manager::{Space, Target};
use crate::records::{
    RowChange, backfill, change_row, decode_record, index_row_key, invalid_record, prepare_row,
    row_bounds,
};
use crate::storage::{KeyBounds, Transaction};
use crate::{
    ForeignKeyDefinition, IndexSchema, IndexTupleRange, IndexValueRange, InvalidArgumentError,
    LockError, LockMode, RelationalError, RelationalResult, Row, RowLocator, ScanDirection,
    TableId, TableKey, TableKeyBound, TableKeyRange, TableSchema, TupleSchema, Value,
};

mod foreign_keys;

/// The only writes permitted inside a mutation statement. Update columns are
/// zero-based row ordinals; primary key columns are never writable on update.
#[derive(Debug)]
pub enum MutationAccess {
    Insert,
    Update(Vec<usize>),
    Delete,
}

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
    database: &'db Database,
    pub(crate) lock_failure: OnceCell<LockError>,
    ddl: bool,
    access: BTreeMap<TableId, LockMode>,
    mutation: Option<MutationAccess>,
    foreign_keys: OnceCell<Vec<ForeignKey>>,
    tables: RefCell<HashMap<TableId, Rc<ResolvedTable>>>,
}

impl<'db> Statement<'db> {
    pub(crate) fn new(
        transaction: &'db Transaction,
        database: &'db Database,
        ddl: bool,
        access: BTreeMap<TableId, LockMode>,
        mutation: Option<MutationAccess>,
        foreign_keys: Vec<ForeignKey>,
    ) -> Self {
        Self {
            catalog: Catalog::in_transaction(transaction),
            database,
            lock_failure: OnceCell::new(),
            ddl,
            access,
            mutation,
            foreign_keys: if ddl { OnceCell::new() } else { OnceCell::from(foreign_keys) },
            tables: RefCell::default(),
        }
    }

    async fn lock(&self, space: Space, target: Target, mode: LockMode) -> RelationalResult<()> {
        if self.ddl {
            return Ok(());
        }
        if let Some(error) = self.lock_failure.get() {
            return Err(error.clone().into());
        }
        let id = self.catalog.transaction()?.id();
        self.database.locks.request(id, space, target, mode).await.map_err(|error| {
            // The callback can catch errors or convert them to an opaque type.
            // Never let a deadlock victim proceed or commit earlier statements.
            self.lock_failure.get_or_init(|| error.clone());
            error.into()
        })
    }

    /// Explicitly reserve the entire primary key space in the declared mode.
    /// A declaration alone only authorizes access; it does not reserve rows.
    pub async fn lock_table(&self, table: TableId) -> RelationalResult<()> {
        let mode = self
            .access
            .get(&table)
            .copied()
            .ok_or(LockError::AccessNotDeclared { table_id: table, requested: LockMode::Shared })?;
        self.lock(Space::Primary(table), Target::All, mode).await
    }

    /// Looks up a table in the statement's catalog, including its own DDL.
    pub async fn table_schema_by_name(&self, name: &str) -> RelationalResult<TableSchema> {
        if let Some(table) =
            self.tables.borrow().values().find(|table| table.table.schema.name == name)
        {
            return Ok(table.table.schema.clone());
        }
        Ok(self.remember(self.catalog.table(name).await?).table.schema.clone())
    }

    /// Returns the table's secondary indexes in catalog ID order.
    pub async fn index_schemas_for_table(
        &self,
        table: &TableSchema,
    ) -> RelationalResult<Vec<IndexSchema>> {
        let table = self.resolve(table).await?;
        Ok(self.indexes(&table).await?.iter().map(|index| index.schema.clone()).collect())
    }

    /// Creates a table, taking any flagged primary-key columns in row order.
    /// With no declared key, the engine allocates a hidden row ID per insert.
    pub async fn create_table(
        &mut self,
        name: &str,
        row: TupleSchema,
    ) -> RelationalResult<TableSchema> {
        self.create_table_with_keys(name, row, None, &[]).await
    }

    /// Creates a table with immediate foreign keys and no explicit key order.
    pub async fn create_table_with_foreign_keys(
        &mut self,
        name: &str,
        row: TupleSchema,
        foreign_keys: &[ForeignKeyDefinition],
    ) -> RelationalResult<TableSchema> {
        self.create_table_with_keys(name, row, None, foreign_keys).await
    }

    /// Creates a table with an explicit, ordered primary key. The row schema
    /// must not also mark any columns as primary keys.
    pub async fn create_table_with_primary_key(
        &mut self,
        name: &str,
        row: TupleSchema,
        key_columns: &[&str],
    ) -> RelationalResult<TableSchema> {
        self.create_table_with_keys(name, row, Some(key_columns), &[]).await
    }

    /// Creates a table with an optional explicit primary key order and immediate
    /// foreign keys. With no explicit order, takes flagged columns in row order.
    /// References are resolved under the DDL gate, including self-references.
    pub async fn create_table_with_keys(
        &mut self,
        name: &str,
        row: TupleSchema,
        key_columns: Option<&[&str]>,
        foreign_keys: &[ForeignKeyDefinition],
    ) -> RelationalResult<TableSchema> {
        self.require_ddl()?;
        self.catalog.create_table(name, row, key_columns, foreign_keys).await
    }

    /// Creates a non-unique secondary index and backfills existing rows.
    pub async fn create_index(
        &mut self,
        name: &str,
        table_name: &str,
        columns: &[&str],
    ) -> RelationalResult<IndexSchema> {
        self.create_secondary_index(name, table_name, columns, false).await
    }

    /// Creates a unique secondary index and backfills existing rows. Tuples
    /// containing any NULL are distinct for uniqueness purposes.
    pub async fn create_unique_index(
        &mut self,
        name: &str,
        table_name: &str,
        columns: &[&str],
    ) -> RelationalResult<IndexSchema> {
        self.create_secondary_index(name, table_name, columns, true).await
    }

    async fn create_secondary_index(
        &mut self,
        name: &str,
        table_name: &str,
        columns: &[&str],
        unique: bool,
    ) -> RelationalResult<IndexSchema> {
        self.require_ddl()?;
        let table = self.catalog.table(table_name).await?;
        let index = self.catalog.create_index(name, &table.schema, columns, unique).await?;
        backfill(self.catalog, &table, &index).await?;
        Ok(index.schema)
    }

    /// Drops a table and all of its secondary indexes.
    pub async fn drop_table(&mut self, name: &str) -> RelationalResult<()> {
        self.require_ddl()?;
        self.catalog.drop_table(name).await
    }

    pub async fn drop_index(&mut self, name: &str) -> RelationalResult<()> {
        self.require_ddl()?;
        self.catalog.drop_index(name).await
    }

    /// Streams rows in primary-key (or hidden row ID) order. Nonempty bounds
    /// require a single INT primary key. After a write to the scanned tree,
    /// traversal resumes strictly beyond the last emitted key.
    pub async fn table_scan<'stmt>(
        &'stmt self,
        table: &TableSchema,
        range: TableKeyRange,
        direction: ScanDirection,
    ) -> RelationalResult<RowStream<'stmt>> {
        let table = self.authorize(table, LockMode::Shared).await?;
        if range.lower.is_some() || range.upper.is_some() {
            require_integer_key(&table.table.schema)?;
        }
        self.scan_table(
            table,
            (!range.is_empty()).then(|| (table_bound(range.lower), table_bound(range.upper))),
            direction,
        )
        .await
    }

    /// Streams rows directly from the clustered tree, bounding leading primary-key
    /// columns in declaration order. Use `table_scan` for bounded single-INT scans.
    pub async fn table_tuple_scan<'stmt>(
        &'stmt self,
        table: &TableSchema,
        range: &IndexTupleRange,
        direction: ScanDirection,
    ) -> RelationalResult<RowStream<'stmt>> {
        let table = self.authorize(table, LockMode::Shared).await?;
        let schema = &table.table.schema;
        let arity = schema.primary_key.len();
        let bound_columns = range.bound_columns();
        if bound_columns > arity {
            return Err(RelationalError::InvalidArgument(
                InvalidArgumentError::PrimaryRangeArity { table: schema.name.clone(), arity },
            ));
        }
        if bound_columns != 0 && schema.integer_primary_key().is_some() {
            return Err(RelationalError::InvalidArgument(
                InvalidArgumentError::InvalidPrimaryKey {
                    table: schema.name.clone(),
                    reason: "use table_scan for single INT key bounds".into(),
                },
            ));
        }
        let mut bounds = range.encode(arity)?;
        // Unlike non-unique secondary entries, a complete primary key has
        // no locator suffix. Use the same point identity as the writer.
        if arity != 0
            && range.equality.len() == arity
            && let Some((Bound::Included(lower), upper)) = &mut bounds
        {
            *upper = Bound::Included(lower.clone());
        }
        self.scan_table(table, bounds, direction).await
    }

    fn scan_mode(&self) -> LockMode {
        // The executor materializes mutation inputs before evaluating SET.
        // Reserve them for writing before returning even the first value.
        if self.mutation.is_some() { LockMode::Exclusive } else { LockMode::Shared }
    }

    async fn write_key(&self, table: &TableSchema, key: &[u8]) -> RelationalResult<()> {
        self.lock(
            Space::Primary(table.table_id.into()),
            Target::Key(key.to_vec()),
            LockMode::Exclusive,
        )
        .await
    }

    async fn scan_table(
        &self,
        table: Rc<ResolvedTable>,
        range: Option<KeyRange>,
        direction: ScanDirection,
    ) -> RelationalResult<RowStream<'_>> {
        let mut scan = if let Some((lower, upper)) = range {
            let target = Target::scan(&lower, &upper);
            self.lock(Space::Primary(table.table.schema.table_id.into()), target, self.scan_mode())
                .await?;
            let bounds = row_bounds(&table.table.schema, lower, upper);
            Some(
                self.catalog
                    .read_tree(table.table.root)
                    .await?
                    .scan(bounds, storage_direction(direction)),
            )
        } else {
            None
        };
        Ok(scan_rows(async move || {
            let Some(scan) = &mut scan else { return Ok(None) };
            let Some(record) = scan.next_record().await? else { return Ok(None) };
            decode_record(&table.table.schema, &record).map(Some)
        }))
    }

    /// Streams rows in secondary-index order, optionally bounding its first column.
    /// See [`Self::index_tuple_scan`] for bound types and tie ordering.
    pub async fn index_scan<'stmt>(
        &'stmt self,
        table: &TableSchema,
        index: &IndexSchema,
        range: &IndexValueRange,
        direction: ScanDirection,
    ) -> RelationalResult<RowStream<'stmt>> {
        self.index_tuple_scan(
            table,
            index,
            &IndexTupleRange { equality: Vec::new(), next: range.clone() },
            direction,
        )
        .await
    }

    /// Streams rows in index tuple order, with the row locator as the tiebreaker.
    /// Bounds use the indexed value family (`Value::Char` for CHAR,
    /// `Value::Decimal` for DECIMAL). Decimal bounds are compared at their
    /// exact value, not rounded to fit the column. Bounds are independent of
    /// direction; reverse scans also reverse ties.
    /// A live scan can see changes to the index. Collect mutation targets
    /// before writing if those writes could move entries within the scan.
    pub async fn index_tuple_scan<'stmt>(
        &'stmt self,
        table: &TableSchema,
        index: &IndexSchema,
        range: &IndexTupleRange,
        direction: ScanDirection,
    ) -> RelationalResult<RowStream<'stmt>> {
        let table = self.authorize(table, LockMode::Shared).await?;
        let index = self
            .indexes(&table)
            .await?
            .iter()
            .find(|candidate| candidate.schema == *index)
            .ok_or_else(|| schema_mismatch(&index.name))?;
        let arity = index.schema.columns.len();
        if range.bound_columns() > arity {
            return Err(RelationalError::InvalidArgument(InvalidArgumentError::IndexRangeArity {
                name: index.schema.name.clone(),
                arity,
            }));
        }
        let mut trees = if let Some((lower, upper)) = range.encode(arity)? {
            let mut target = Target::scan(&lower, &upper);
            if index.schema.unique
                && range.equality.len() == arity
                && !range.equality.contains(&Value::Null)
                && let Bound::Included(key) = &lower
            {
                target = Target::Key(key.clone());
            }
            self.lock(
                Space::Index(index.schema.table_id.into(), index.schema.index_id),
                target,
                self.scan_mode(),
            )
            .await?;
            let scan = self
                .catalog
                .read_tree(index.root)
                .await?
                .scan(KeyBounds::new(lower, upper), storage_direction(direction));
            Some((scan, self.catalog.read_tree(table.table.root).await?))
        } else {
            None
        };
        Ok(scan_rows(async move || {
            let Some((scan, tree)) = &mut trees else { return Ok(None) };
            let Some(entry) = scan.next_record().await? else { return Ok(None) };
            let key = index_row_key(&table.table.schema, &entry)?;
            // Membership is stable under the index lock, but non-indexed
            // columns can change. Fetch the row only after acquiring its lock.
            self.lock(
                Space::Primary(table.table.schema.table_id.into()),
                Target::Key(key.to_vec()),
                self.scan_mode(),
            )
            .await?;
            let record = tree.get(key).await?.ok_or_else(|| {
                invalid_record(&table.table.schema, key, "index entry references missing table row")
            })?;
            decode_record(&table.table.schema, &record).map(Some)
        }))
    }

    /// Inserts using the declared primary key or a hidden, potentially nonconsecutive ID.
    pub async fn insert(&self, table: &TableSchema, values: &[Value]) -> RelationalResult<()> {
        let table = self
            .authorize_mutation(table, |access| matches!(access, MutationAccess::Insert))
            .await?;
        let schema = &table.table.schema;
        let values = prepare_row(schema, values)?;
        let key = if schema.primary_key.is_empty() {
            self.database
                .row_ids
                .allocate(self.database, self.catalog.transaction()?, &table.table)
                .await?
                .to_vec()
        } else {
            declared_key(schema, &values)?
        };
        self.change_row(&table, &key, RowChange::Insert(&values)).await
    }

    /// Replaces a row in a table with a single INT primary key.
    pub async fn update(
        &self,
        table: &TableSchema,
        key: TableKey,
        values: &[Value],
    ) -> RelationalResult<()> {
        self.update_row(table, &integer_locator(table, key)?, values).await
    }

    /// Deletes a row from a table with a single INT primary key.
    pub async fn delete(&self, table: &TableSchema, key: TableKey) -> RelationalResult<()> {
        self.delete_row(table, &integer_locator(table, key)?).await
    }

    /// Replaces a row found by a scan. Its row ID or declared key cannot change.
    /// A mutation statement with limited update access must use
    /// [`Self::update_row_columns`] instead.
    pub async fn update_row(
        &self,
        table: &TableSchema,
        locator: &RowLocator,
        values: &[Value],
    ) -> RelationalResult<()> {
        let table = self.authorize_mutation(table, |_| false).await?;
        let key = locator_key(&table.table.schema, locator)?;
        self.replace_row(&table, key, values).await
    }

    /// Sets only the specified columns, taking all other values from the
    /// current stored row. A mutation statement must have declared each slot.
    pub async fn update_row_columns(
        &self,
        table: &TableSchema,
        locator: &RowLocator,
        assignments: &[(usize, Value)],
    ) -> RelationalResult<()> {
        let table = self
            .authorize_mutation(table, |access| match access {
                MutationAccess::Update(slots) => assignments
                    .iter()
                    .all(|(slot, _)| slots.contains(slot) && !table.primary_key.contains(slot)),
                _ => false,
            })
            .await?;
        let schema = &table.table.schema;
        let key = locator_key(schema, locator)?;
        self.write_key(schema, key).await?;
        let mut row = self.read_row(&table, key).await?;
        for (slot, value) in assignments {
            let target = row.values.get_mut(*slot).ok_or_else(|| write_not_declared(schema))?;
            *target = value.clone();
        }
        self.replace_row(&table, key, &row.values).await
    }

    async fn read_row(&self, table: &ResolvedTable, key: &[u8]) -> RelationalResult<Row> {
        let record = self
            .catalog
            .read_tree(table.table.root)
            .await?
            .get(key)
            .await?
            .ok_or(RelationalError::InvalidArgument(InvalidArgumentError::KeyNotFound))?;
        decode_record(&table.table.schema, &record)
    }

    async fn replace_row(
        &self,
        table: &ResolvedTable,
        key: &[u8],
        values: &[Value],
    ) -> RelationalResult<()> {
        let schema = &table.table.schema;
        self.write_key(schema, key).await?;
        let values = prepare_row(schema, values)?;
        if !schema.primary_key.is_empty() && declared_key(schema, &values)? != key {
            let slot = if let [slot] = schema.primary_key.as_slice() {
                *slot
            } else {
                let old = self.read_row(table, key).await?;
                schema
                    .primary_key
                    .iter()
                    .copied()
                    .find(|&slot| old.values.get(slot) != values.get(slot))
                    .unwrap_or(schema.primary_key[0])
            };
            return Err(RelationalError::InvalidArgument(InvalidArgumentError::PrimaryKeyUpdate {
                table: schema.name.clone(),
                column: schema.row.columns[slot].name.clone(),
            }));
        }
        self.change_row(table, key, RowChange::Update(&values)).await
    }

    /// Deletes a row found by a scan.
    pub async fn delete_row(
        &self,
        table: &TableSchema,
        locator: &RowLocator,
    ) -> RelationalResult<()> {
        let table = self
            .authorize_mutation(table, |access| matches!(access, MutationAccess::Delete))
            .await?;
        let key = locator_key(&table.table.schema, locator)?;
        self.change_row(&table, key, RowChange::Delete).await
    }

    async fn change_row(
        &self,
        table: &ResolvedTable,
        key: &[u8],
        change: RowChange<'_>,
    ) -> RelationalResult<()> {
        self.write_key(&table.table.schema, key).await?;
        self.check_foreign_keys(table, key, change).await?;
        change_row(
            self.catalog,
            &table.table,
            self.indexes(table).await?,
            key,
            change,
            async |index, entry| {
                self.lock(
                    Space::Index(index.table_id.into(), index.index_id),
                    Target::Key(entry.to_vec()),
                    LockMode::Exclusive,
                )
                .await
            },
        )
        .await
    }

    fn require_ddl(&mut self) -> RelationalResult<()> {
        if !self.ddl {
            return Err(RelationalError::InvalidArgument(InvalidArgumentError::DdlRequired));
        }
        // DDL can replace a catalog object, including one whose ID was reused.
        self.database.row_ids.invalidate()?;
        self.tables.get_mut().clear();
        self.foreign_keys.take();
        Ok(())
    }

    async fn resolve(&self, schema: &TableSchema) -> RelationalResult<Rc<ResolvedTable>> {
        if let Some(table) = self.tables.borrow().get(&schema.table_id.into()) {
            return if table.table.schema == *schema {
                Ok(Rc::clone(table))
            } else {
                Err(schema_mismatch(&schema.name))
            };
        }
        let table = self.catalog.table(&schema.name).await?;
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

    async fn authorize(
        &self,
        schema: &TableSchema,
        mode: LockMode,
    ) -> RelationalResult<Rc<ResolvedTable>> {
        let table = self.resolve(schema).await?;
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

    async fn authorize_mutation(
        &self,
        schema: &TableSchema,
        allows: impl FnOnce(&MutationAccess) -> bool,
    ) -> RelationalResult<Rc<ResolvedTable>> {
        let table = self.authorize(schema, LockMode::Exclusive).await?;
        if self.mutation.as_ref().is_some_and(|access| !allows(access)) {
            return Err(write_not_declared(schema));
        }
        Ok(table)
    }

    async fn indexes<'t>(&self, table: &'t ResolvedTable) -> RelationalResult<&'t [IndexMeta]> {
        if let Some(indexes) = table.indexes.get() {
            return Ok(indexes);
        }
        Ok(table.indexes.get_or_init({
            let indexes = self.catalog.table_indexes(table.table.schema.table_id).await?;
            move || indexes
        }))
    }
}

fn write_not_declared(table: &TableSchema) -> RelationalError {
    LockError::AccessNotDeclared { table_id: table.table_id.into(), requested: LockMode::Exclusive }
        .into()
}

fn require_integer_key(table: &TableSchema) -> RelationalResult<()> {
    if table.integer_primary_key().is_none() {
        return Err(RelationalError::InvalidArgument(
            InvalidArgumentError::IntegerPrimaryKeyRequired { table: table.name.clone() },
        ));
    }
    Ok(())
}

fn integer_locator(table: &TableSchema, key: TableKey) -> RelationalResult<RowLocator> {
    require_integer_key(table)?;
    Ok(RowLocator { table_id: table.table_id, key: encode_table_key(key).to_vec() })
}

fn locator_key<'a>(table: &TableSchema, locator: &'a RowLocator) -> RelationalResult<&'a [u8]> {
    if locator.table_id != table.table_id || !is_row_key(table, &locator.key) {
        return Err(RelationalError::InvalidArgument(InvalidArgumentError::RowLocatorMismatch {
            table: table.name.clone(),
        }));
    }
    Ok(&locator.key)
}

fn table_bound(bound: Option<TableKeyBound>) -> Bound<Vec<u8>> {
    match bound {
        Some(TableKeyBound::Inclusive(key)) => Bound::Included(encode_table_key(key).to_vec()),
        Some(TableKeyBound::Exclusive(key)) => Bound::Excluded(encode_table_key(key).to_vec()),
        None => Bound::Unbounded,
    }
}

fn scan_rows<'a>(next: impl AsyncFnMut() -> RelationalResult<Option<Row>> + 'a) -> RowStream<'a> {
    stream::unfold(Some(next), async |state| {
        let mut next = state?;
        match next().await {
            Ok(Some(row)) => Some((Ok(row), Some(next))),
            Ok(None) => None,
            Err(error) => Some((Err(error), None)),
        }
    })
    .boxed_local()
}

fn schema_mismatch(name: &str) -> RelationalError {
    RelationalError::InvalidArgument(InvalidArgumentError::SchemaMismatch { name: name.into() })
}
