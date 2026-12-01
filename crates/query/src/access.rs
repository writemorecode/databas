//! Scan selection. Bounds may only skip rows when earlier conjuncts cannot fail.

use crate::PlannerError;
use crate::expression::{Column, Expr};
use crate::plan::{Access, SortTerm, TableFilter};
use crate::relational::{
    DataType, Database, IndexSchema, IndexValueRange, TableKeyBound, TableKeyRange, TableSchema,
    Value,
};
use crate::sql_parser::parser::op::Op;
use crate::sql_parser::parser::stmt::select::Ordering;

pub struct ScanChoice {
    pub access: Access,
    pub predicate: Option<Expr>,
    pub ordered: bool,
}

pub fn select_access(
    database: &Database,
    table: &TableSchema,
    predicate: Option<Expr>,
    order: Option<&SortTerm>,
) -> Result<Option<ScanChoice>, PlannerError> {
    let Some(TableFilter { range, predicate }) = table_filter(table, predicate) else {
        return Ok(None);
    };
    let primary_order = order.filter(|term| term.column.slot == 0 && has_primary_key(table));
    if range.lower.is_some() || range.upper.is_some() {
        let singleton = matches!((range.lower, range.upper),
            (Some(TableKeyBound::Inclusive(a)), Some(TableKeyBound::Inclusive(b))) if a == b);
        let direction = primary_order.map_or(Ordering::Ascending, |term| term.direction.clone());
        let ordered = primary_order.is_some() || (order.is_some() && singleton);
        let access = Access::Primary { range, direction };
        return Ok(Some(ScanChoice { access, predicate, ordered }));
    }

    let indexes = if predicate.is_some() || (order.is_some() && primary_order.is_none()) {
        database.index_schemas_for_table(table)?
    } else {
        Vec::new()
    };
    let ordered_index = order.and_then(|term| {
        nonnullable(table, &term.column)
            .then(|| indexes.iter().find(|index| indexes_column(index, table, &term.column)))
            .flatten()
            .map(|index| (index, term))
    });
    if let Some(filter) = &predicate
        && !indexes.is_empty()
    {
        let mut prefix = Vec::new();
        comparison_prefix(table, filter, &mut prefix);
        let bounded_ordered = ordered_index.and_then(|(index, term)| {
            index_range(&prefix, &term.column).map(|range| (index, &term.column, range))
        });
        let bounded = bounded_ordered.or_else(|| {
            let (index, column) = prefix.iter().find_map(|comparison| {
                let column = comparison.column;
                indexes
                    .iter()
                    .find(|index| indexes_column(index, table, column))
                    .map(|index| (index, column))
            })?;
            Some((index, column, index_range(&prefix, column)?))
        });
        if let Some((index, column, range)) = bounded {
            let order = order.filter(|term| term.column.slot == column.slot);
            let direction = order.map_or(Ordering::Ascending, |term| term.direction.clone());
            let access = secondary(index, column, range, direction);
            return Ok(Some(ScanChoice { access, predicate, ordered: order.is_some() }));
        }
    }

    // Do not discard a bounded path just to avoid a sort. Use an unbounded
    // ordered scan only after looking for predicate bounds.
    let (access, ordered) = if let Some(term) = primary_order {
        (Access::Primary { range, direction: term.direction.clone() }, true)
    } else if let Some((index, term)) = ordered_index {
        (secondary(index, &term.column, IndexValueRange::default(), term.direction.clone()), true)
    } else {
        (Access::Full, false)
    };
    Ok(Some(ScanChoice { access, predicate, ordered }))
}

fn secondary(
    index: &IndexSchema,
    column: &Column,
    range: IndexValueRange,
    direction: Ordering,
) -> Access {
    Access::Secondary { index: index.clone(), column: column.to_string(), range, direction }
}

fn indexes_column(index: &IndexSchema, table: &TableSchema, column: &Column) -> bool {
    matches!(index.columns.as_slice(), [key] if key.source_column_ordinal == column.slot)
        && index.table_id == table.table_id
}

fn nonnullable(table: &TableSchema, column: &Column) -> bool {
    table.row.columns.get(column.slot).is_some_and(|schema| !schema.nullable)
}

fn has_primary_key(table: &TableSchema) -> bool {
    table
        .row
        .columns
        .first()
        .is_some_and(|key| key.primary_key && key.data_type == DataType::Integer)
}

pub fn table_filter(table: &TableSchema, predicate: Option<Expr>) -> Option<TableFilter> {
    match predicate {
        Some(Expr::Literal(Value::Boolean(false))) => None,
        None | Some(Expr::Literal(Value::Boolean(true))) => {
            Some(TableFilter { range: TableKeyRange::unbounded(), predicate: None })
        }
        Some(predicate) if has_primary_key(table) => {
            let (range, predicate) = primary_prefix(predicate);
            (!range.is_empty()).then_some(TableFilter { range, predicate })
        }
        predicate => Some(TableFilter { range: TableKeyRange::unbounded(), predicate }),
    }
}

// Consume only the leading primary-key comparisons. Leaving the rest of
// the tree in evaluation order preserves short-circuiting and errors.
fn primary_prefix(expr: Expr) -> (TableKeyRange, Option<Expr>) {
    match expr {
        Expr::Binary { left, op: Op::And, right } => {
            let (range, residual) = primary_prefix(*left);
            if let Some(left) = residual {
                return (range, Some(Expr::Binary { left: Box::new(left), op: Op::And, right }));
            }
            let (other, residual) = primary_prefix(*right);
            let exclusive = |bound| matches!(bound, TableKeyBound::Exclusive(_));
            let lower = [range.lower, other.lower]
                .into_iter()
                .flatten()
                .max_by_key(|bound| (bound.value(), exclusive(*bound)));
            let upper = [range.upper, other.upper]
                .into_iter()
                .flatten()
                .min_by_key(|bound| (bound.value(), !exclusive(*bound)));
            (TableKeyRange { lower, upper }, residual)
        }
        expr => {
            if let Some(Comparison { column, value: Value::Integer(key), kind }) = comparison(&expr)
                && column.slot == 0
            {
                let cut = |inclusive| {
                    if inclusive {
                        TableKeyBound::Inclusive(*key)
                    } else {
                        TableKeyBound::Exclusive(*key)
                    }
                };
                let (lower, upper) = match kind {
                    Kind::Equal => (Some(cut(true)), Some(cut(true))),
                    Kind::Lower(inclusive) => (Some(cut(inclusive)), None),
                    Kind::Upper(inclusive) => (None, Some(cut(inclusive))),
                };
                return (TableKeyRange { lower, upper }, None);
            }
            (TableKeyRange::unbounded(), Some(expr))
        }
    }
}

// Unlike a primary-key scan, a secondary scan retains the original predicate
// as a residual. Stop collecting bounds at the first potentially failing
// comparison (nullable columns can fail even on a type-matched literal).
fn comparison_prefix<'a>(
    table: &TableSchema,
    expr: &'a Expr,
    out: &mut Vec<Comparison<'a>>,
) -> bool {
    if let Expr::Binary { left, op: Op::And, right } = expr {
        return comparison_prefix(table, left, out) && comparison_prefix(table, right, out);
    }
    if let Some(comparison) = comparison(expr)
        && nonnullable(table, comparison.column)
    {
        out.push(comparison);
        true
    } else {
        false
    }
}

fn index_range(prefix: &[Comparison<'_>], column: &Column) -> Option<IndexValueRange> {
    let mut range = None;
    for comparison in prefix.iter().filter(|part| part.column.slot == column.slot) {
        let range = range.get_or_insert_with(IndexValueRange::default);
        let value = comparison.value;
        match comparison.kind {
            Kind::Equal => {
                range.intersect_lower(value.clone(), true).ok()?;
                range.intersect_upper(value.clone(), true).ok()?;
            }
            Kind::Lower(inclusive) => range.intersect_lower(value.clone(), inclusive).ok()?,
            Kind::Upper(inclusive) => range.intersect_upper(value.clone(), inclusive).ok()?,
        }
    }
    range
}

struct Comparison<'a> {
    column: &'a Column,
    value: &'a Value,
    kind: Kind,
}

enum Kind {
    Equal,
    Lower(bool),
    Upper(bool),
}

fn comparison(expr: &Expr) -> Option<Comparison<'_>> {
    let Expr::Binary { left, op, right } = expr else { return None };
    let (column, value, reversed) = match (&**left, &**right) {
        (Expr::Column(column), Expr::Literal(value)) => (column, value, false),
        (Expr::Literal(value), Expr::Column(column)) => (column, value, true),
        _ => return None,
    };
    if crate::expression::value_type(value) != Some(column.data_type) {
        return None;
    }
    let kind = match (op, reversed) {
        (Op::EqualsEquals, _) => Kind::Equal,
        (Op::GreaterThan, false) | (Op::LessThan, true) => Kind::Lower(false),
        (Op::GreaterThanOrEqual, false) | (Op::LessThanOrEqual, true) => Kind::Lower(true),
        (Op::LessThan, false) | (Op::GreaterThan, true) => Kind::Upper(false),
        (Op::LessThanOrEqual, false) | (Op::GreaterThanOrEqual, true) => Kind::Upper(true),
        _ => return None,
    };
    Some(Comparison { column, value, kind })
}
