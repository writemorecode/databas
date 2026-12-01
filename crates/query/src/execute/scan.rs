//! Open a row stream without retaining access-path metadata or scan bounds.

use super::Result;
use crate::plan::Access;
use crate::relational::{
    IndexSchema, IndexValueRange, ScanDirection, Statement, TableKeyRange, TableSchema, Value,
};
use crate::sql_parser::parser::stmt::select::Ordering;

#[derive(Clone, Copy)]
pub(super) enum Bounds<'a> {
    Table(TableKeyRange),
    Index(&'a IndexSchema, &'a IndexValueRange),
}

pub(super) fn open_access<'stmt, 'db>(
    statement: &'stmt Statement<'db>,
    table: &TableSchema,
    access: &Access,
) -> Result<impl Iterator<Item = Result<Vec<Value>>> + use<'stmt, 'db>> {
    let (bounds, direction) = match access {
        Access::Full => (Bounds::Table(TableKeyRange::unbounded()), &Ordering::Ascending),
        Access::Primary { range, direction } => (Bounds::Table(*range), direction),
        Access::Secondary { index, range, direction, .. } => {
            (Bounds::Index(index, range), direction)
        }
    };
    let direction = match direction {
        Ordering::Ascending => ScanDirection::Forward,
        Ordering::Descending => ScanDirection::Reverse,
    };
    open(statement, table, bounds, direction)
}

pub(super) fn open<'stmt, 'db>(
    statement: &'stmt Statement<'db>,
    table: &TableSchema,
    bounds: Bounds<'_>,
    direction: ScanDirection,
) -> Result<impl Iterator<Item = Result<Vec<Value>>> + use<'stmt, 'db>> {
    enum Cursor<T, I> {
        Table(T),
        Index(I),
    }
    let mut cursor = match bounds {
        Bounds::Table(range) => Cursor::Table(statement.table_scan(table, range, direction)?),
        Bounds::Index(index, range) => {
            Cursor::Index(statement.index_scan(table, index, range, direction)?)
        }
    };
    Ok(std::iter::from_fn(move || {
        match &mut cursor {
            Cursor::Table(rows) => rows.next(),
            Cursor::Index(rows) => rows.next(),
        }
        .map(|row| Ok(row?.values))
    }))
}
