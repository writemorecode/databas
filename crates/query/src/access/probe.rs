//! Select an inner scan probe without changing which ON expressions can fail.

use std::ops::Range;

use super::{has_primary_key, indexes_column, key_comparison, visit_conjuncts};
use crate::PlannerError;
use crate::expression::{Column, Expr, index_accepts_type, value_type};
use crate::plan::{JoinAccess, KeyComparison, Probe};
use crate::relational::{DataType, Database, TableSchema, Value};
use crate::sql_parser::parser::op::Op;

pub fn join_access(
    database: &Database,
    table: &TableSchema,
    start: usize,
    predicate: Option<&Expr>,
) -> Result<JoinAccess, PlannerError> {
    let Some(predicate) = predicate else { return Ok(JoinAccess::Full) };
    let inner = start..start + table.row.columns.len();
    let mut candidates = Vec::new();
    visit_conjuncts(predicate, &mut |expr| collect_guard(expr, &inner, &mut candidates));
    if candidates.is_empty() {
        return Ok(JoinAccess::Full);
    }

    // Prefer equality, and the primary key over a secondary index for the
    // same kind of bound. An integer primary-key equality needs no catalog scan.
    let primary = candidates
        .iter()
        .filter(|guard| guard.column.slot == start && has_primary_key(table))
        .max_by_key(|guard| guard.kind.is_equality());
    if let Some(guard) = primary
        && guard.kind.is_equality()
    {
        return Ok(JoinAccess::Primary(guard.probe(&inner)));
    }

    let indexes = database.index_schemas_for_table(table)?;
    let secondary = candidates
        .iter()
        .filter_map(|guard| {
            let index = indexes
                .iter()
                .find(|index| indexes_column(index, table, guard.column.slot - start))?;
            Some((index, guard))
        })
        .max_by_key(|(_, guard)| guard.kind.is_equality());
    if let Some((index, guard)) = secondary
        && (guard.kind.is_equality() || primary.is_none())
    {
        Ok(JoinAccess::Secondary { index: index.clone(), probe: guard.probe(&inner) })
    } else if let Some(guard) = primary {
        Ok(JoinAccess::Primary(guard.probe(&inner)))
    } else {
        Ok(JoinAccess::Full)
    }
}

// A probe skips pairs where its comparison would be false. Earlier AND
// terms must therefore be boolean and infallible even for skipped pairs.
// A nullable comparison cannot itself be a bound: UNKNOWN must still
// evaluate subsequent terms, which may fail.
fn collect_guard<'a>(expr: &'a Expr, inner: &Range<usize>, out: &mut Vec<Guard<'a>>) -> bool {
    let Expr::Binary { left, op, right } = expr else { return false };
    let Some((left, left_type)) = Operand::bind(left) else { return false };
    let Some((right, right_type)) = Operand::bind(right) else { return false };
    if !(index_accepts_type(left_type, right_type) || index_accepts_type(right_type, left_type))
        || (key_comparison(*op, false).is_none() && *op != Op::NotEquals)
    {
        return false;
    }
    let (column, key, key_type, reversed) =
        match (left.inner_column(inner), right.inner_column(inner)) {
            (Some(column), None) => (column, right, right_type, false),
            (None, Some(column)) => (column, left, left_type, true),
            _ => return true,
        };
    if let Some(kind) = key_comparison(*op, reversed)
        && index_accepts_type(column.data_type, key_type)
    {
        out.push(Guard { column, key, kind });
    }
    true
}

struct Guard<'a> {
    column: &'a Column,
    key: Operand<'a>,
    kind: KeyComparison,
}

impl Guard<'_> {
    fn probe(&self, inner: &Range<usize>) -> Probe {
        let key = match self.key {
            Operand::Column(column) => {
                let mut column = column.clone();
                // The probe runs before the inner slots are inserted.
                if column.slot >= inner.end {
                    column.slot -= inner.len();
                }
                Expr::Column(column)
            }
            Operand::Literal(value) => Expr::Literal(value.clone()),
        };
        Probe { column: self.column.clone(), key, kind: self.kind }
    }
}

#[derive(Clone, Copy)]
enum Operand<'a> {
    Column(&'a Column),
    Literal(&'a Value),
}

impl<'a> Operand<'a> {
    fn bind(expr: &'a Expr) -> Option<(Self, DataType)> {
        match expr {
            Expr::Column(column) if !column.nullable => {
                Some((Self::Column(column), column.data_type))
            }
            Expr::Literal(value) => value_type(value).map(|kind| (Self::Literal(value), kind)),
            _ => None,
        }
    }

    fn inner_column(self, inner: &Range<usize>) -> Option<&'a Column> {
        match self {
            Self::Column(column) if inner.contains(&column.slot) => Some(column),
            _ => None,
        }
    }
}
