//! Select an inner scan probe without changing which ON expressions can fail.

use std::ops::Range;

use super::{
    Comparison, IndexPrefix, index_ordinals, index_prefix, key_comparison, primary_tuple_ordinals,
    visit_conjuncts,
};
use crate::PlannerError;
use crate::expression::{Column, Expr, index_accepts_type, value_type};
use crate::plan::{JoinAccess, Probe, TupleProbe};
use crate::relational::{DataType, Database, TableSchema, Value};
use crate::sql_parser::parser::op::Op;

pub async fn join_access(
    database: &Database,
    table: &TableSchema,
    start: usize,
    predicate: Option<&Expr>,
) -> Result<JoinAccess, PlannerError> {
    let Some(predicate) = predicate else { return Ok(JoinAccess::Full) };
    let inner = start..start + table.row.columns.len();
    let mut candidates = Vec::new();
    let infallible =
        visit_conjuncts(predicate, &mut |expr| collect_guard(expr, &inner, &mut candidates));
    // Probing the first SQL table as the inner would reorder pairs. Do not
    // swap the join inputs if that can change the order of ON errors.
    if candidates.is_empty() || (start == 0 && !infallible) {
        return Ok(JoinAccess::Full);
    }

    // Full primary-key equality needs no catalog scan. A clustered probe
    // also preserves inner row order when the remaining ON predicate can fail.
    let integer = table.integer_primary_key().and_then(|slot| {
        candidates
            .iter()
            .filter(|guard| guard.column.slot == start + slot)
            .max_by_key(|guard| guard.kind.is_equality())
    });
    if let Some(guard) = integer
        && guard.kind.is_equality()
    {
        return Ok(JoinAccess::Primary(guard.probe(&inner)));
    }
    let primary = primary_tuple_ordinals(table)
        .map(|keys| index_prefix(keys, start, &candidates))
        .filter(|prefix| prefix.score() != (0, false));
    let primary = match primary {
        Some(prefix) if prefix.equality.len() == table.primary_key.len() || !infallible => {
            return Ok(JoinAccess::PrimaryTuple(prefix.probe(&inner)));
        }
        primary => primary,
    };
    let primary_score = primary.as_ref().map_or_else(|| (0, integer.is_some()), IndexPrefix::score);

    let indexes = database.index_schemas_for_table(table).await?;
    let secondary = indexes
        .into_iter()
        .map(|index| {
            let prefix = index_prefix(index_ordinals(&index), start, &candidates);
            (index, prefix)
        })
        .filter(|(_, prefix)| prefix.score() > primary_score)
        .max_by_key(|(_, prefix)| prefix.score());
    if let Some((index, prefix)) = secondary {
        Ok(JoinAccess::Secondary { index, probe: prefix.probe(&inner) })
    } else if let Some(prefix) = primary {
        Ok(JoinAccess::PrimaryTuple(prefix.probe(&inner)))
    } else if let Some(guard) = integer {
        Ok(JoinAccess::Primary(guard.probe(&inner)))
    } else {
        Ok(JoinAccess::Full)
    }
}

/// Complete a clustered tuple lookup with leading WHERE guards, leaving both
/// filters in place. WHERE cannot contribute bounds unless all of ON is safe.
pub(super) fn tuple_lookup_after_on(
    table: &TableSchema,
    start: usize,
    on: Option<&Expr>,
    predicate: &Expr,
) -> Option<JoinAccess> {
    let keys = primary_tuple_ordinals(table)?;
    let inner = start..start + table.row.columns.len();
    let mut candidates = Vec::new();
    let mut collect = |expr| collect_guard(expr, &inner, &mut candidates);
    if on.is_some_and(|on| !visit_conjuncts(on, &mut collect)) {
        return None;
    }
    visit_conjuncts(predicate, &mut collect);
    let prefix = index_prefix(keys, start, &candidates);
    (prefix.equality.len() == table.primary_key.len())
        .then(|| JoinAccess::PrimaryTuple(prefix.probe(&inner)))
}

// A probe skips pairs where its comparison would be false. Earlier AND
// terms must therefore be boolean and infallible even for skipped pairs.
// A nullable comparison cannot itself be a bound: UNKNOWN must still
// evaluate subsequent terms, which may fail.
fn collect_guard<'a>(
    expr: &'a Expr,
    inner: &Range<usize>,
    out: &mut Vec<Comparison<'a, Operand<'a>>>,
) -> bool {
    let Some((op, (left, left_type), (right, right_type))) = comparison_operands(expr) else {
        return false;
    };
    let (column, key, key_type, reversed) =
        match (left.inner_column(inner), right.inner_column(inner)) {
            (Some(column), None) => (column, right, right_type, false),
            (None, Some(column)) => (column, left, left_type, true),
            _ => return true,
        };
    if let Some(kind) = key_comparison(op, reversed)
        && index_accepts_type(column.data_type, key_type)
    {
        out.push(Comparison { column, value: key, kind });
    }
    true
}

pub(super) fn infallible_comparison(expr: &Expr) -> bool {
    comparison_operands(expr).is_some()
}

type TypedOperand<'a> = (Operand<'a>, DataType);

fn comparison_operands(expr: &Expr) -> Option<(Op, TypedOperand<'_>, TypedOperand<'_>)> {
    let Expr::Binary { left, op, right } = expr else { return None };
    let left = Operand::bind(left)?;
    let right = Operand::bind(right)?;
    ((key_comparison(*op, false).is_some() || *op == Op::NotEquals)
        && (index_accepts_type(left.1, right.1) || index_accepts_type(right.1, left.1)))
    .then_some((*op, left, right))
}

impl IndexPrefix<&Comparison<'_, Operand<'_>>> {
    fn probe(self, inner: &Range<usize>) -> TupleProbe {
        let probes = |guards: Vec<&Comparison<'_, Operand<'_>>>| {
            guards.into_iter().map(|guard| guard.probe(inner)).collect()
        };
        TupleProbe { equality: probes(self.equality), next: probes(self.next) }
    }
}

impl Comparison<'_, Operand<'_>> {
    fn probe(&self, inner: &Range<usize>) -> Probe {
        let key = match self.value {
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
