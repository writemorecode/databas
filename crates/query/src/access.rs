//! Scan selection. Bounds may only skip rows when earlier conjuncts cannot fail.

use std::borrow::Cow;

use crate::PlannerError;
use crate::expression::{Column, Expr, index_key};
use crate::plan::{Access, KeyComparison, MutationInput, SortTerm};
use crate::relational::{
    Database, IndexSchema, IndexTupleRange, IndexValueRange, TableKeyBound, TableKeyRange,
    TableSchema, Value,
};
use crate::sql_parser::parser::op::Op;
use crate::sql_parser::parser::stmt::select::Ordering;

mod probe;

pub use probe::join_access;

pub struct ScanChoice {
    pub access: Access,
    pub predicate: Option<Expr>,
    pub ordered: bool,
}

pub fn select_access(
    database: &Database,
    table: &TableSchema,
    predicate: Option<Expr>,
    order: &[SortTerm],
) -> Result<Option<ScanChoice>, PlannerError> {
    let Some((range, predicate)) = primary_filter(table, predicate) else {
        return Ok(None);
    };
    let primary_order = order
        .first()
        .filter(|_| has_primary_key(table) && order.iter().all(|term| term.column.slot == 0));
    if range.lower.is_some() || range.upper.is_some() {
        let singleton = matches!((range.lower, range.upper),
            (Some(TableKeyBound::Inclusive(a)), Some(TableKeyBound::Inclusive(b))) if a == b);
        let direction = primary_order.map_or(Ordering::Ascending, |term| term.direction.clone());
        let ordered = primary_order.is_some() || (!order.is_empty() && singleton);
        let access = Access::Primary { range, direction };
        return Ok(Some(ScanChoice { access, predicate, ordered }));
    }

    let mut guards = Vec::new();
    let infallible = predicate.as_ref().is_none_or(|filter| {
        visit_conjuncts(filter, &mut |expr| {
            // A nullable comparison can be UNKNOWN, which does not short-circuit AND.
            let Some(guard) = comparison(expr).filter(|guard| !guard.column.nullable) else {
                return false;
            };
            guards.push(guard);
            true
        })
    });
    // Keep an explicit sort if a residual can fail. The sort consumes all
    // predicate results, including errors in rows beyond the output LIMIT.
    let index_order = if infallible { order } else { &[] };
    let mut best = None;
    if !guards.is_empty() || (!index_order.is_empty() && primary_order.is_none()) {
        for index in database.index_schemas_for_table(table)? {
            let prefix = index_prefix(index_ordinals(&index), 0, &guards);
            let bounded = !prefix.equality.is_empty() || !prefix.next.is_empty();
            let direction =
                index_direction(index_ordinals(&index), prefix.equality.len(), index_order);
            if !bounded && (direction.is_none() || primary_order.is_some()) {
                continue;
            }
            // Prefer a bounded path over an unbounded ordered scan, then
            // use sort coverage and the usable prefix as tie breakers.
            let score = (bounded, direction.is_some(), prefix.score());
            if best.as_ref().is_none_or(|(current, _, _)| score > *current)
                && let Some(range) = literal_range(prefix)
            {
                let ordered = direction.is_some();
                let direction = direction.unwrap_or(Ordering::Ascending);
                best = Some((score, Access::Secondary { index, range, direction }, ordered));
            }
        }
    }
    let (access, ordered) = if let Some((_, access, ordered)) = best {
        (access, ordered)
    } else if let Some(term) = primary_order {
        (Access::Primary { range, direction: term.direction.clone() }, true)
    } else {
        (Access::Full, false)
    };
    Ok(Some(ScanChoice { access, predicate, ordered }))
}

fn index_ordinals(index: &IndexSchema) -> impl Iterator<Item = usize> + Clone {
    index.columns.iter().map(|key| key.source_column_ordinal)
}

fn index_direction(
    keys: impl Iterator<Item = usize> + Clone,
    fixed: usize,
    order: &[SortTerm],
) -> Option<Ordering> {
    let prefix = keys.clone().take(fixed);
    let mut terms =
        order.iter().filter(|term| !prefix.clone().any(|slot| slot == term.column.slot));
    let Some(first) = terms.next() else {
        // If every ORDER BY column is fixed, all rows tie.
        return order.first().map(|term| term.direction.clone());
    };
    let mut suffix = keys.skip(fixed);
    std::iter::once(first)
        .chain(terms)
        .all(|term| {
            // Nullable index keys do not use SQL's NULLS-first ascending order.
            term.direction == first.direction
                && !term.column.nullable
                && suffix.next() == Some(term.column.slot)
        })
        .then(|| first.direction.clone())
}

fn has_primary_key(table: &TableSchema) -> bool {
    table.integer_primary_key() == Some(0)
}

pub fn mutation_input(
    database: &Database,
    table: &TableSchema,
    predicate: Option<Expr>,
) -> Result<Option<MutationInput>, PlannerError> {
    Ok(select_access(database, table, predicate, &[])?
        .map(|ScanChoice { access, predicate, .. }| MutationInput { access, predicate }))
}

fn primary_filter(
    table: &TableSchema,
    predicate: Option<Expr>,
) -> Option<(TableKeyRange, Option<Expr>)> {
    match predicate {
        Some(Expr::Literal(Value::Boolean(false))) => None,
        None | Some(Expr::Literal(Value::Boolean(true))) => {
            Some((TableKeyRange::unbounded(), None))
        }
        Some(predicate) if has_primary_key(table) => {
            let (range, predicate) = primary_prefix(predicate);
            (!range.is_empty()).then_some((range, predicate))
        }
        predicate => Some((TableKeyRange::unbounded(), predicate)),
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
            if let Some(Comparison { column, value, kind }) = comparison(&expr)
                && column.slot == 0
                && let Value::Integer(key) = value.as_ref()
            {
                return (kind.table_range(*key), None);
            }
            (TableKeyRange::unbounded(), Some(expr))
        }
    }
}

// Visit AND terms in evaluation order. Only use later terms as bounds if
// the consumer can prove earlier terms cannot fail.
fn visit_conjuncts<'a>(expr: &'a Expr, visit: &mut impl FnMut(&'a Expr) -> bool) -> bool {
    match expr {
        Expr::Binary { left, op: Op::And, right } => {
            visit_conjuncts(left, visit) && visit_conjuncts(right, visit)
        }
        expr => visit(expr),
    }
}

struct IndexPrefix<T> {
    equality: Vec<T>,
    next: Vec<T>,
}

impl<T> IndexPrefix<T> {
    fn score(&self) -> (usize, bool) {
        (self.equality.len(), !self.next.is_empty())
    }
}

// Only consecutive leading key columns can constrain the scan. Use one
// equality per column; unconsumed terms (including contradictory terms) are
// still checked by the original predicate in its original evaluation order.
fn index_prefix<'g, 'a, K>(
    ordinals: impl IntoIterator<Item = usize>,
    start: usize,
    guards: &'g [Comparison<'a, K>],
) -> IndexPrefix<&'g Comparison<'a, K>> {
    let mut prefix = IndexPrefix { equality: Vec::new(), next: Vec::new() };
    for ordinal in ordinals {
        let slot = start + ordinal;
        let mut terms = guards.iter().filter(|part| part.column.slot == slot);
        if let Some(equal) = terms.clone().find(|part| part.kind.is_equality()) {
            prefix.equality.push(equal);
        } else {
            prefix.next.extend(&mut terms);
            break;
        }
    }
    prefix
}

fn literal_range(prefix: IndexPrefix<&Comparison<'_>>) -> Option<IndexTupleRange> {
    let mut next = IndexValueRange::default();
    for part in prefix.next {
        part.kind.constrain_next(&mut next, part.value.as_ref().clone()).ok()?;
    }
    let equality = prefix.equality.into_iter().map(|part| part.value.as_ref().clone()).collect();
    Some(IndexTupleRange { equality, next })
}

struct Comparison<'a, K = Cow<'a, Value>> {
    column: &'a Column,
    value: K,
    kind: KeyComparison,
}

fn key_comparison(op: Op, reversed: bool) -> Option<KeyComparison> {
    Some(match (op, reversed) {
        (Op::EqualsEquals, _) => KeyComparison::Equal,
        (Op::GreaterThan, false) | (Op::LessThan, true) => KeyComparison::Lower(false),
        (Op::GreaterThanOrEqual, false) | (Op::LessThanOrEqual, true) => KeyComparison::Lower(true),
        (Op::LessThan, false) | (Op::GreaterThan, true) => KeyComparison::Upper(false),
        (Op::LessThanOrEqual, false) | (Op::GreaterThanOrEqual, true) => KeyComparison::Upper(true),
        _ => return None,
    })
}

fn comparison(expr: &Expr) -> Option<Comparison<'_>> {
    let Expr::Binary { left, op, right } = expr else { return None };
    let (column, value, reversed) = match (&**left, &**right) {
        (Expr::Column(column), Expr::Literal(value)) => (column, value, false),
        (Expr::Literal(value), Expr::Column(column)) => (column, value, true),
        _ => return None,
    };
    let kind = key_comparison(*op, reversed)?;
    let value = index_key(column.data_type, Cow::Borrowed(value))?;
    Some(Comparison { column, value, kind })
}
