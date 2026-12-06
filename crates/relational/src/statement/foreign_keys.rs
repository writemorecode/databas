//! Immediate foreign key checks over the same physical transaction as the write.

use std::ops::Bound;
use std::rc::Rc;

use super::{ResolvedTable, Statement};
use crate::catalog::{Catalog, ForeignKey, TableMeta};
use crate::records::{RowChange, decode_record, invalid_record, row_bounds};
use crate::storage::Direction;
use crate::{
    CatalogId, ConstraintError, InvalidArgumentError, RelationalError, RelationalResult, Value,
};

impl Statement<'_> {
    pub(super) fn check_foreign_keys(
        &self,
        table: &TableMeta,
        row_key: &[u8],
        change: RowChange<'_>,
    ) -> RelationalResult<()> {
        let keys = self.foreign_keys()?;
        let id = table.schema.table_id;
        let replacement = match change {
            RowChange::Insert(values) | RowChange::Update(values) => Some(values),
            RowChange::Delete => None,
        };
        if let Some(values) = replacement {
            // MATCH SIMPLE: any NULL component makes this child row exempt.
            for key in keys.iter().filter(|key| key.child == id) {
                let needle = tuple(table, row_key, values, &key.child_columns)?;
                if needle.contains(&&Value::Null) {
                    continue;
                }
                let parent = self.related_table(key.parent)?;
                let same_table = key.parent == id;
                // The proposed row can satisfy its own reference. On update,
                // its old version in the tree cannot satisfy that reference.
                if same_table
                    && tuple_matches(table, row_key, values, &key.parent_columns, &needle)?
                {
                    continue;
                }
                let exclude =
                    (same_table && matches!(change, RowChange::Update(_))).then_some(row_key);
                if !tuple_exists(
                    self.catalog,
                    &parent.table,
                    &key.parent_columns,
                    &needle,
                    exclude,
                )? {
                    return Err(RelationalError::Constraint(
                        ConstraintError::ForeignKeyMissingParent {
                            child: table.schema.name.clone(),
                            parent: parent.table.schema.name.clone(),
                        },
                    ));
                }
            }
        }
        if matches!(change, RowChange::Insert(_)) {
            return Ok(());
        }
        let mut inbound = keys.iter().filter(|key| key.parent == id).peekable();
        if inbound.peek().is_none() {
            return Ok(());
        }
        let old = self
            .catalog
            .read_tree(table.root)?
            .get(row_key)?
            .ok_or(RelationalError::InvalidArgument(InvalidArgumentError::KeyNotFound))?;
        let old = decode_record(&table.schema, &old)?;
        for key in inbound {
            let needle = tuple(table, row_key, &old.values, &key.parent_columns)?;
            if needle.contains(&&Value::Null) {
                continue;
            }
            if let Some(values) = replacement
                && tuple_matches(table, row_key, values, &key.parent_columns, &needle)?
            {
                continue;
            }
            let child = self.related_table(key.child)?;
            // On a self-reference, the old row going away is not a dependent.
            // A replacement row's new reference was checked above.
            let exclude = (key.child == id).then_some(row_key);
            if tuple_exists(self.catalog, &child.table, &key.child_columns, &needle, exclude)? {
                return Err(RelationalError::Constraint(ConstraintError::ForeignKeyReferenced {
                    child: child.table.schema.name.clone(),
                    parent: table.schema.name.clone(),
                }));
            }
        }
        Ok(())
    }

    fn foreign_keys(&self) -> RelationalResult<&[ForeignKey]> {
        if let Some(keys) = self.foreign_keys.get() {
            return Ok(keys);
        }
        // Ordinary statements load their relationships at lock admission. A
        // DDL statement owns the catalog gate and can also see its own DDL.
        debug_assert!(self.ddl);
        let keys = self.catalog.foreign_keys()?;
        Ok(self.foreign_keys.get_or_init(|| keys))
    }

    fn related_table(&self, id: CatalogId) -> RelationalResult<Rc<ResolvedTable>> {
        if let Some(table) = self.tables.borrow().get(&id.into()) {
            return Ok(Rc::clone(table));
        }
        Ok(self.remember(self.catalog.table_by_id(id)?))
    }
}

/// The FK-specific probe seam: replace the scan with a primary or secondary
/// tuple lookup when an access path supports these ordinals. This also probes
/// non-indexed child columns for RESTRICT, so keep the scan fallback.
fn tuple_exists(
    catalog: Catalog<'_>,
    table: &TableMeta,
    columns: &[usize],
    needle: &[&Value],
    exclude: Option<&[u8]>,
) -> RelationalResult<bool> {
    let bounds = row_bounds(&table.schema, Bound::Unbounded, Bound::Unbounded);
    let mut scan = catalog.read_tree(table.root)?.scan(bounds, Direction::Forward);
    while let Some(record) = scan.next_record()? {
        let key = record.key();
        if exclude == Some(key) {
            continue;
        }
        let row = decode_record(&table.schema, &record)?;
        if tuple_matches(table, key, &row.values, columns, needle)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn tuple<'a>(
    table: &TableMeta,
    key: &[u8],
    values: &'a [Value],
    columns: &[usize],
) -> RelationalResult<Vec<&'a Value>> {
    columns.iter().map(|&ordinal| column(table, key, values, ordinal)).collect()
}

fn tuple_matches(
    table: &TableMeta,
    key: &[u8],
    values: &[Value],
    columns: &[usize],
    needle: &[&Value],
) -> RelationalResult<bool> {
    for (&ordinal, &expected) in columns.iter().zip(needle) {
        if column(table, key, values, ordinal)? != expected {
            return Ok(false);
        }
    }
    Ok(true)
}

fn column<'a>(
    table: &TableMeta,
    key: &[u8],
    values: &'a [Value],
    ordinal: usize,
) -> RelationalResult<&'a Value> {
    values.get(ordinal).ok_or_else(|| {
        invalid_record(
            &table.schema,
            key,
            format!("foreign key column ordinal {ordinal} is missing"),
        )
    })
}
