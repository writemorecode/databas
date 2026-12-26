//! Bound the original left table of a single inner join without moving filters.

use super::probe::{infallible_comparison, tuple_lookup_after_on};
use super::{ScanChoice, comparison, select_access, visit_conjuncts};
use crate::PlannerError;
use crate::expression::Expr;
use crate::plan::{Access, Join, JoinAccess};
use crate::relational::{Database, TableKeyBound, TableSchema};
use crate::sql_parser::parser::op::Op;

pub async fn bound_join_outer(
    database: &Database,
    table: &TableSchema,
    join: &mut Join,
    predicate: Option<&Expr>,
) -> Result<Access, PlannerError> {
    let Some(predicate) = predicate else { return Ok(Access::Full) };
    if join.predicate.as_ref().is_some_and(|on| !visit_conjuncts(on, &mut infallible_comparison)) {
        return Ok(Access::Full);
    }

    // Only copy comparisons that can be used as outer bounds. Skipping a
    // pair must not hide an error in ON or in an earlier term of WHERE.
    let width = table.row.columns.len();
    let mut bounds = None;
    visit_conjuncts(predicate, &mut |expr| {
        if !infallible_comparison(expr) {
            return false;
        }
        if comparison(expr).is_some_and(|guard| guard.column.slot < width) {
            let term = expr.clone();
            bounds = Some(match bounds.take() {
                None => term,
                Some(left) => {
                    Expr::Binary { left: Box::new(left), op: Op::And, right: Box::new(term) }
                }
            });
        }
        true
    });
    let Some(bounds) = bounds else { return Ok(Access::Full) };
    let Some(ScanChoice { access, .. }) = select_access(database, table, Some(bounds), &[]).await?
    else {
        return Ok(Access::Full);
    };
    // Keep clustered order: a secondary scan could reorder WHERE and
    // projection errors, or change which rows a streaming LIMIT consumes.
    let singleton = match &access {
        Access::Primary { range, .. } => matches!((range.lower, range.upper),
            (Some(TableKeyBound::Inclusive(lo)), Some(TableKeyBound::Inclusive(hi))) if lo == hi),
        Access::PrimaryTuple { range, .. } => range.equality.len() == table.primary_key.len(),
        _ => return Ok(Access::Full),
    };
    // Prefer two point lookups to swapping and scanning the right table.
    // At most one pair can survive these bounds, so retaining SQL input
    // order here cannot reorder any surviving WHERE or projection errors.
    if singleton
        && matches!(join.access, JoinAccess::Full)
        && let Some(probe) =
            tuple_lookup_after_on(&join.table, width, join.predicate.as_ref(), predicate)
    {
        join.access = probe;
    }
    Ok(access)
}
