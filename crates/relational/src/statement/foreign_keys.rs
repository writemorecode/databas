//! Immediate foreign key checks over the same physical transaction as the write.

use std::ops::Bound;
use std::rc::Rc;

use super::{MutationAccess, ResolvedTable, Statement};
use crate::catalog::{ForeignKey, TableMeta};
use crate::keys::{encode_declared_key, prefix_bound};
use crate::lock_manager::{Space, Target};
use crate::records::{RowChange, decode_record, index_row_key, invalid_record, row_bounds};
use crate::storage::{Direction, KeyBounds};
use crate::tuple::{ValueRef, encode_index};
use crate::{CatalogId, ConstraintError, RelationalError, RelationalResult, Value};
use crate::{LockMode, Row};

impl MutationAccess {
    pub(crate) fn checks_child(&self, key: &ForeignKey) -> bool {
        match self {
            Self::Insert => true,
            Self::Update(slots) => key.child_columns.iter().any(|slot| slots.contains(slot)),
            Self::Delete => false,
        }
    }

    pub(crate) fn checks_parent(&self, key: &ForeignKey) -> bool {
        match self {
            Self::Insert => false,
            Self::Update(slots) => key.parent_columns.iter().any(|slot| slots.contains(slot)),
            Self::Delete => true,
        }
    }
}

impl Statement<'_> {
    pub(super) async fn check_foreign_keys(
        &self,
        table: &ResolvedTable,
        row_key: &[u8],
        change: RowChange<'_>,
    ) -> RelationalResult<()> {
        let keys = self.foreign_keys().await?;
        let id = table.table.schema.table_id;
        let replacement = match change {
            RowChange::Insert(values) | RowChange::Update(values) => Some(values),
            RowChange::Delete => None,
        };
        if !keys.iter().any(|key| key.child == id || key.parent == id) {
            return Ok(());
        }
        let old = if matches!(change, RowChange::Insert(_)) {
            None
        } else {
            Some(self.read_row(table, row_key).await?)
        };
        self.lock_references(table, row_key, old.as_ref(), replacement, keys).await?;
        if let Some(values) = replacement {
            // MATCH SIMPLE: any NULL component makes this child row exempt.
            for key in keys.iter().filter(|key| self.checks_child(key, id)) {
                let needle = tuple(&table.table, row_key, values, &key.child_columns)?;
                if needle.contains(&&Value::Null) {
                    continue;
                }
                let parent = self.related_table(key.parent).await?;
                let proposed = (key.parent == id).then_some((row_key, values));
                if !self.parent_exists(&parent, key, &needle, proposed).await? {
                    return Err(RelationalError::Constraint(
                        ConstraintError::ForeignKeyMissingParent {
                            child: table.table.schema.name.clone(),
                            parent: parent.table.schema.name.clone(),
                        },
                    ));
                }
            }
        }
        if let Some(old) = &old {
            self.check_parent_change(table, row_key, old, replacement, keys).await?;
        }
        Ok(())
    }

    // This protects the *relationship*, not the parent payload. Parent
    // existence changes take X; child membership changes take S on both old
    // and new values. Even an unchanged child tuple can move in a supporting
    // index when a suffix changes. Hold S in that case too, so a parent probe
    // cannot mistake an in-flight removal for absence. Unrelated parent
    // updates need no reference lock.
    async fn lock_references(
        &self,
        table: &ResolvedTable,
        row_key: &[u8],
        old: Option<&Row>,
        replacement: Option<&[Value]>,
        keys: &[ForeignKey],
    ) -> RelationalResult<()> {
        let id = table.table.schema.table_id;
        for key in keys {
            for (applies, columns, mode) in [
                (key.parent == id, &key.parent_columns, LockMode::Exclusive),
                (key.child == id, &key.child_columns, LockMode::Shared),
            ] {
                if !applies {
                    continue;
                }
                let encode = |values: &[Value]| -> RelationalResult<Option<Vec<u8>>> {
                    let fields = tuple(&table.table, row_key, values, columns)?;
                    if fields.contains(&&Value::Null) {
                        return Ok(None);
                    }
                    Ok(Some(encode_index(
                        fields.len(),
                        fields.into_iter().map(|value| Ok(ValueRef::from(value))),
                    )?))
                };
                let before = old.map(|row| encode(&row.values)).transpose()?.flatten();
                let after = replacement.map(encode).transpose()?.flatten();
                if before == after && (mode == LockMode::Exclusive || before.is_none()) {
                    continue;
                }
                let parent = self.related_table(key.parent).await?;
                let index = if key.matches_primary_key(&parent.table.schema) {
                    None
                } else {
                    Some(self.unique_parent_index(&parent, key).await?.schema.index_id)
                };
                let space = Space::Reference(key.parent.into(), index);
                let mut values = [before, after];
                values.sort_unstable();
                if values[0] == values[1] {
                    values[1] = None;
                }
                for value in values.into_iter().flatten() {
                    self.lock(space, Target::Key(value), mode).await?;
                }
            }
        }
        Ok(())
    }

    async fn check_parent_change(
        &self,
        parent: &ResolvedTable,
        row_key: &[u8],
        old: &Row,
        replacement: Option<&[Value]>,
        keys: &[ForeignKey],
    ) -> RelationalResult<()> {
        let table = &parent.table;
        let id = table.schema.table_id;
        let mut inbound = keys
            .iter()
            .filter(|key| {
                // A declared primary key cannot change on update.
                key.parent == id
                    && self.mutation.as_ref().is_none_or(|access| access.checks_parent(key))
                    && !(replacement.is_some() && key.matches_primary_key(&table.schema))
            })
            .peekable();
        if inbound.peek().is_none() {
            return Ok(());
        }
        for key in inbound {
            if !key.matches_primary_key(&table.schema) {
                self.unique_parent_index(parent, key).await?;
            }
            let needle = tuple(table, row_key, &old.values, &key.parent_columns)?;
            // No child can reference a parent tuple with a NULL component.
            if needle.contains(&&Value::Null) {
                continue;
            }
            if let Some(values) = replacement
                && tuple_matches(table, row_key, values, &key.parent_columns, &needle)?
            {
                continue;
            }
            let child = self.related_table(key.child).await?;
            // Ignore the old version of this row only if it is being deleted
            // or its replacement was checked as a child. Otherwise its child
            // tuple is unchanged and can still reference the old parent key.
            let exclude = (key.child == id
                && (replacement.is_none() || self.checks_child(key, id)))
            .then_some(row_key);
            if self.child_exists(&child, &key.child_columns, &needle, exclude).await? {
                return Err(RelationalError::Constraint(ConstraintError::ForeignKeyReferenced {
                    child: child.table.schema.name.clone(),
                    parent: table.schema.name.clone(),
                }));
            }
        }
        Ok(())
    }

    fn checks_child(&self, key: &ForeignKey, id: CatalogId) -> bool {
        key.child == id && self.mutation.as_ref().is_none_or(|access| access.checks_child(key))
    }

    async fn foreign_keys(&self) -> RelationalResult<&[ForeignKey]> {
        if let Some(keys) = self.foreign_keys.get() {
            return Ok(keys);
        }
        // Ordinary statements load their relationships at lock admission. A
        // DDL statement owns the catalog gate and can also see its own DDL.
        debug_assert!(self.ddl);
        let keys = self.catalog.foreign_keys().await?;
        Ok(self.foreign_keys.get_or_init(|| keys))
    }

    async fn related_table(&self, id: CatalogId) -> RelationalResult<Rc<ResolvedTable>> {
        if let Some(table) = self.tables.borrow().get(&id.into()) {
            return Ok(Rc::clone(table));
        }
        Ok(self.remember(self.catalog.table_by_id(id).await?))
    }

    async fn unique_parent_index<'t>(
        &self,
        parent: &'t ResolvedTable,
        key: &ForeignKey,
    ) -> RelationalResult<&'t crate::catalog::IndexMeta> {
        self.indexes(parent)
            .await?
            .iter()
            .find(|index| key.matches_unique_index(index))
            .ok_or_else(ForeignKey::missing_parent_key)
    }

    async fn parent_exists(
        &self,
        parent: &ResolvedTable,
        key: &ForeignKey,
        needle: &[&Value],
        proposed: Option<(&[u8], &[Value])>,
    ) -> RelationalResult<bool> {
        let table = &parent.table;
        let primary = key.matches_primary_key(&table.schema);
        let unique =
            if primary { None } else { Some(self.unique_parent_index(parent, key).await?) };
        if let Some((row_key, values)) = proposed
            && tuple_matches(table, row_key, values, &key.parent_columns, needle)?
        {
            return Ok(true);
        }
        // On a self-update the stored row cannot satisfy the outgoing check
        // if its proposed parent tuple did not match.
        let exclude = proposed.map(|(row_key, _)| row_key);
        let fields = needle.iter().map(|&value| ValueRef::from(value));
        if let Some(index) = unique {
            // A non-NULL unique tuple has no locator suffix.
            let encoded = encode_index(needle.len(), fields.map(Ok))?;
            let Some(entry) = self.catalog.read_tree(index.root).await?.get(&encoded).await? else {
                return Ok(false);
            };
            return Ok(exclude != Some(index_row_key(&table.schema, &entry)?));
        }
        let encoded = encode_declared_key(fields)?;
        Ok(exclude != Some(encoded.as_slice())
            && self.catalog.read_tree(table.root).await?.get(&encoded).await?.is_some())
    }

    async fn child_exists(
        &self,
        child: &ResolvedTable,
        columns: &[usize],
        needle: &[&Value],
        exclude: Option<&[u8]>,
    ) -> RelationalResult<bool> {
        let table = &child.table;
        let primary = &table.schema.primary_key;
        if let Some(values) = prefix_values(primary.iter().copied(), columns, needle) {
            let tree = self.catalog.read_tree(table.root).await?;
            if values.len() == primary.len() {
                let encoded = encode_declared_key(values.into_iter().map(ValueRef::from))?;
                return Ok(
                    exclude != Some(encoded.as_slice()) && tree.get(&encoded).await?.is_some()
                );
            }
            let mut scan =
                tree.scan(tuple_prefix_bounds(primary.len(), &values)?, Direction::Forward);
            while let Some(record) = scan.next_record().await? {
                if exclude != Some(record.key()) {
                    return Ok(true);
                }
            }
            return Ok(false);
        }
        for index in self.indexes(child).await? {
            let ordinals = index.schema.columns.iter().map(|column| column.source_column_ordinal);
            if let Some(values) = prefix_values(ordinals, columns, needle) {
                let bounds = tuple_prefix_bounds(index.schema.columns.len(), &values)?;
                let mut scan =
                    self.catalog.read_tree(index.root).await?.scan(bounds, Direction::Forward);
                while let Some(entry) = scan.next_record().await? {
                    if exclude != Some(index_row_key(&table.schema, &entry)?) {
                        return Ok(true);
                    }
                }
                return Ok(false);
            }
        }
        // No index covers the child tuple as a leading prefix.
        let bounds = row_bounds(&table.schema, Bound::Unbounded, Bound::Unbounded);
        let mut scan = self.catalog.read_tree(table.root).await?.scan(bounds, Direction::Forward);
        while let Some(record) = scan.next_record().await? {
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
}

/// The leading key columns must cover the whole child tuple; their order may
/// differ from that of the foreign key. Other columns must come after them.
fn prefix_values<'a>(
    key_columns: impl Iterator<Item = usize>,
    columns: &[usize],
    needle: &[&'a Value],
) -> Option<Vec<&'a Value>> {
    let prefix: Vec<_> = key_columns.take(columns.len()).collect();
    let mut values = vec![None; columns.len()];
    for (&column, &value) in columns.iter().zip(needle) {
        values[prefix.iter().position(|&slot| slot == column)?] = Some(value);
    }
    values.into_iter().collect()
}

fn tuple_prefix_bounds(arity: usize, values: &[&Value]) -> RelationalResult<KeyBounds> {
    let prefix = encode_index(arity, values.iter().map(|&value| Ok(ValueRef::from(value))))?;
    Ok(KeyBounds::new(
        prefix_bound(prefix.clone(), true, true)?,
        prefix_bound(prefix, true, false)?,
    ))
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
