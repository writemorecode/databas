//! Group validation and lowering to key/aggregate slots; scalar binding stays unchanged.

use super::{Relation, bind_expr, bind_projection};
use crate::PlannerError;
use crate::expression::{Column, Expr};
use crate::plan::SortTerm;
use crate::plan::{Aggregate, Aggregation};
use crate::relational::{DataType, Decimal, MAX_DECIMAL_PRECISION, Value};
use crate::sql_parser::parser::expr::AggregateFunctionKind;
use crate::sql_parser::parser::expr::Expression;
use crate::sql_parser::parser::op::Op;
use crate::sql_parser::parser::stmt::select::SelectQuery;

pub(super) fn contains(expr: &Expression<'_>) -> bool {
    match expr {
        Expression::AggregateFunction(_) => true,
        Expression::UnaryOp((_, expr)) => contains(expr),
        Expression::BinaryOp((left, _, right)) => contains(left) || contains(right),
        _ => false,
    }
}

pub(super) fn bind(
    query: &SelectQuery<'_>,
    scope: &[Relation<'_>],
    params: &[Value],
    sort: &mut [SortTerm],
) -> Result<(Aggregation, Vec<Expr>, Vec<String>), PlannerError> {
    let mut aggregation = Aggregation {
        keys: query
            .group_by
            .iter()
            .map(|expr| bind_expr(expr, scope, params))
            .collect::<Result<_, _>>()?,
        aggregates: Vec::new(),
    };
    // Expand wildcards using normal name binding, then validate every expanded column.
    let mut projection = Vec::new();
    let mut labels = Vec::new();
    for expr in &query.columns.0 {
        if matches!(expr, Expression::Wildcard) {
            for expr in bind_projection(std::slice::from_ref(expr), scope, params)? {
                labels.push(expr.label());
                projection.push(lower_scalar(expr, &aggregation.keys)?);
            }
        } else {
            let lowered = lower(expr, scope, params, &mut aggregation)?;
            // Preserve ordinary bound labels, including table qualification in expressions.
            labels.push(label(expr, scope, params)?);
            projection.push(lowered);
        }
    }
    for term in sort {
        let expr = Expr::Column(term.column.clone());
        let slot =
            aggregation.keys.iter().position(|key| key == &expr).ok_or_else(|| {
                PlannerError::UngroupedExpression { expression: expr.to_string() }
            })?;
        term.column.slot = slot;
        term.column.qualifier = "group".to_owned();
    }
    aggregation.keys = aggregation.keys.into_iter().map(Expr::fold).collect();
    Ok((aggregation, projection, labels))
}

fn label(
    expr: &Expression<'_>,
    scope: &[Relation<'_>],
    params: &[Value],
) -> Result<String, PlannerError> {
    Ok(match expr {
        Expression::AggregateFunction(agg) => {
            let argument = if matches!(*agg.expr, Expression::Wildcard) {
                "*".to_owned()
            } else {
                bind_expr(&agg.expr, scope, params)?.to_string()
            };
            format!("{}({}{argument})", agg.kind, if agg.distinct { "DISTINCT " } else { "" })
        }
        Expression::UnaryOp((op @ (Op::IsNull | Op::IsNotNull), expr)) => {
            format!("({} {op})", operand_label(expr, scope, params)?)
        }
        Expression::UnaryOp((op, expr)) => format!("{op}{}", operand_label(expr, scope, params)?),
        Expression::BinaryOp((left, op, right)) => {
            format!(
                "({} {op} {})",
                operand_label(left, scope, params)?,
                operand_label(right, scope, params)?
            )
        }
        _ => bind_expr(expr, scope, params)?.label(),
    })
}

fn operand_label(
    expr: &Expression<'_>,
    scope: &[Relation<'_>],
    params: &[Value],
) -> Result<String, PlannerError> {
    if contains(expr) {
        label(expr, scope, params)
    } else {
        Ok(bind_expr(expr, scope, params)?.to_string())
    }
}

fn lower(
    expr: &Expression<'_>,
    scope: &[Relation<'_>],
    params: &[Value],
    aggregation: &mut Aggregation,
) -> Result<Expr, PlannerError> {
    if !contains(expr) {
        return lower_scalar(bind_expr(expr, scope, params)?, &aggregation.keys);
    }
    Ok(match expr {
        Expression::AggregateFunction(agg) => {
            if contains(&agg.expr) {
                return Err(PlannerError::InvalidAggregate {
                    message: "nested aggregates are not allowed".to_owned(),
                });
            }
            if agg.distinct && agg.kind != AggregateFunctionKind::Count {
                return Err(PlannerError::InvalidAggregate {
                    message: "DISTINCT is supported only for COUNT(expr)".to_owned(),
                });
            }
            let wildcard = matches!(*agg.expr, Expression::Wildcard);
            if wildcard && (agg.kind != AggregateFunctionKind::Count || agg.distinct) {
                return Err(PlannerError::InvalidAggregate {
                    message: "only COUNT(*) accepts a wildcard".to_owned(),
                });
            }
            let argument =
                if wildcard { None } else { Some(bind_expr(&agg.expr, scope, params)?.fold()) };
            let input_type = argument.as_ref().and_then(Expr::data_type);
            let data_type = match (agg.kind, input_type) {
                (AggregateFunctionKind::Count, _) => DataType::Integer,
                (
                    AggregateFunctionKind::Sum | AggregateFunctionKind::Avg,
                    Some(DataType::Decimal { scale, .. }),
                ) => {
                    let scale = if agg.kind == AggregateFunctionKind::Avg {
                        scale.max(Decimal::MIN_DIVISION_SCALE)
                    } else {
                        scale
                    };
                    DataType::Decimal { precision: MAX_DECIMAL_PRECISION, scale }
                }
                (AggregateFunctionKind::Avg | AggregateFunctionKind::StdDev, _) => DataType::Float,
                (_, input_type) => input_type.unwrap_or(DataType::Integer),
            };
            let slot = aggregation.keys.len() + aggregation.aggregates.len();
            aggregation.aggregates.push(Aggregate {
                kind: agg.kind,
                argument,
                distinct: agg.distinct,
            });
            slot_expr(slot, expr.to_string(), data_type)
        }
        Expression::UnaryOp((op, expr)) => {
            Expr::Unary { op: *op, expr: Box::new(lower(expr, scope, params, aggregation)?) }
        }
        Expression::BinaryOp((left, op, right)) => Expr::Binary {
            left: Box::new(lower(left, scope, params, aggregation)?),
            op: *op,
            right: Box::new(lower(right, scope, params, aggregation)?),
        },
        _ => return lower_scalar(bind_expr(expr, scope, params)?, &aggregation.keys),
    })
}

fn lower_scalar(expr: Expr, keys: &[Expr]) -> Result<Expr, PlannerError> {
    if let Some(slot) = keys.iter().position(|key| key == &expr) {
        return Ok(slot_expr(slot, expr.label(), expr.data_type().unwrap_or(DataType::Integer)));
    }
    Ok(match expr {
        Expr::Literal(_) | Expr::Parameter { .. } => expr,
        Expr::Unary { op, expr } => Expr::Unary { op, expr: Box::new(lower_scalar(*expr, keys)?) },
        Expr::Binary { left, op, right } => Expr::Binary {
            left: Box::new(lower_scalar(*left, keys)?),
            op,
            right: Box::new(lower_scalar(*right, keys)?),
        },
        Expr::Column(_) => {
            return Err(PlannerError::UngroupedExpression { expression: expr.to_string() });
        }
    })
}

fn slot_expr(slot: usize, name: String, data_type: DataType) -> Expr {
    Expr::Column(Column { slot, qualifier: "group".to_owned(), name, data_type, nullable: true })
}
