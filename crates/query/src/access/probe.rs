//! Select a right-hand probe without changing which ON expressions can fail.

use super::{has_primary_key, indexes_column, key_comparison, visit_conjuncts};
use crate::PlannerError;
use crate::expression::{Column, Expr, value_type};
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
    let mut candidates = Vec::new();
    visit_conjuncts(predicate, &mut |expr| collect_guard(expr, start, &mut candidates));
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
        return Ok(JoinAccess::Primary(guard.probe()));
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
        Ok(JoinAccess::Secondary { index: index.clone(), probe: guard.probe() })
    } else if let Some(guard) = primary {
        Ok(JoinAccess::Primary(guard.probe()))
    } else {
        Ok(JoinAccess::Full)
    }
}

// A probe skips pairs where its comparison would be false. Earlier AND
// terms must therefore be boolean and infallible even for skipped pairs.
// In particular, this engine's mixed NULL comparisons can report errors.
fn collect_guard<'a>(expr: &'a Expr, start: usize, out: &mut Vec<Guard<'a>>) -> bool {
    let Expr::Binary { left, op, right } = expr else { return false };
    let Some((left, left_type)) = Operand::bind(left) else { return false };
    let Some((right, right_type)) = Operand::bind(right) else { return false };
    if left_type != right_type || (key_comparison(*op, false).is_none() && *op != Op::NotEquals) {
        return false;
    }
    let (column, key, reversed) = match (left.inner_column(start), right.inner_column(start)) {
        (Some(column), None) => (column, right, false),
        (None, Some(column)) => (column, left, true),
        _ => return true,
    };
    if let Some(kind) = key_comparison(*op, reversed) {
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
    fn probe(&self) -> Probe {
        let key = match self.key {
            Operand::Column(column) => Expr::Column(column.clone()),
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

    fn inner_column(self, start: usize) -> Option<&'a Column> {
        match self {
            Self::Column(column) if column.slot >= start => Some(column),
            _ => None,
        }
    }
}
