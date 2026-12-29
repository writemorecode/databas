//! Open a row stream without retaining access-path metadata or scan bounds.

use super::Result;
use crate::plan::Access;
use crate::relational::{
    IndexSchema, IndexTupleRange, Row, ScanDirection, Statement, TableKeyRange, TableSchema,
};
use crate::sql_parser::parser::stmt::select::Ordering;
use futures::{StreamExt, stream::LocalBoxStream};

#[derive(Clone, Copy)]
pub(super) enum Bounds<'a> {
    Table(TableKeyRange),
    PrimaryTuple(&'a IndexTupleRange),
    Index(&'a IndexSchema, &'a IndexTupleRange),
}

pub(super) async fn open_access<'stmt>(
    statement: &'stmt Statement<'_>,
    table: &TableSchema,
    access: &Access,
) -> Result<LocalBoxStream<'stmt, Result<Row>>> {
    let (bounds, direction) = match access {
        Access::Full => (Bounds::Table(TableKeyRange::unbounded()), &Ordering::Ascending),
        Access::Primary { range, direction } => (Bounds::Table(*range), direction),
        Access::PrimaryTuple { range, direction } => (Bounds::PrimaryTuple(range), direction),
        Access::Secondary { index, range, direction, .. } => {
            (Bounds::Index(index, range), direction)
        }
    };
    let direction = match direction {
        Ordering::Ascending => ScanDirection::Forward,
        Ordering::Descending => ScanDirection::Reverse,
    };
    open(statement, table, bounds, direction).await
}

pub(super) async fn open<'stmt>(
    statement: &'stmt Statement<'_>,
    table: &TableSchema,
    bounds: Bounds<'_>,
    direction: ScanDirection,
) -> Result<LocalBoxStream<'stmt, Result<Row>>> {
    let cursor = match bounds {
        Bounds::Table(range) => statement.table_scan(table, range, direction).await?,
        Bounds::PrimaryTuple(range) => statement.table_tuple_scan(table, range, direction).await?,
        Bounds::Index(index, range) => {
            statement.index_tuple_scan(table, index, range, direction).await?
        }
    };
    Ok(cursor.map(|row| row.map_err(Into::into)).boxed_local())
}
