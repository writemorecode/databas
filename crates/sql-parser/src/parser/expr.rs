use std::fmt::Display;

use crate::lexer::token_kind::NumberKind;
use crate::parser::Op;

#[derive(Debug, PartialEq)]
pub enum Literal<'a> {
    String(&'a str),
    Number(NumberKind<'a>),
    Float(&'a str),
    Timestamp(&'a str),
    Boolean(bool),
    Null,
}

#[derive(Debug, PartialEq, Copy, Clone)]
pub enum AggregateFunctionKind {
    Sum,
    Count,
    Avg,
    StdDev,
    Min,
    Max,
}

#[derive(Debug, PartialEq)]
pub struct AggregateFunction<'a> {
    pub kind: AggregateFunctionKind,
    pub expr: Box<Expression<'a>>,
    pub distinct: bool,
}

#[derive(Debug, PartialEq, Copy, Clone)]
pub struct ColumnReference<'a> {
    pub table: Option<&'a str>,
    pub column: &'a str,
}

#[derive(Debug, PartialEq)]
pub enum Expression<'a> {
    Literal(Literal<'a>),
    /// A one-based position in the parameter list for the SQL request.
    Parameter(std::num::NonZeroUsize),
    ColumnReference(ColumnReference<'a>),
    UnaryOp((Op, Box<Expression<'a>>)),
    BinaryOp((Box<Expression<'a>>, Op, Box<Expression<'a>>)),
    Wildcard,
    AggregateFunction(AggregateFunction<'a>),
}

impl From<i32> for Expression<'_> {
    fn from(value: i32) -> Self {
        Expression::Literal(Literal::Number(NumberKind::Integer(value)))
    }
}

impl From<bool> for Expression<'_> {
    fn from(value: bool) -> Self {
        Expression::Literal(Literal::Boolean(value))
    }
}

impl Display for Expression<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.fmt_with_parent_op(f, None, ChildSide::Left)
    }
}

#[derive(Copy, Clone)]
enum ChildSide {
    Left,
    Right,
}

#[cfg(test)]
impl<'a> Expression<'a> {
    pub(crate) const fn column(column: &'a str) -> Self {
        Self::ColumnReference(ColumnReference { table: None, column })
    }

    pub(crate) const fn qualified_column(table: &'a str, column: &'a str) -> Self {
        Self::ColumnReference(ColumnReference { table: Some(table), column })
    }
}

impl Expression<'_> {
    fn fmt_with_parent_op(
        &self,
        f: &mut std::fmt::Formatter<'_>,
        parent_op: Option<Op>,
        side: ChildSide,
    ) -> std::fmt::Result {
        let binding_power = |op: Op| {
            if op.is_null_test() {
                Op::NULL_TEST_BINDING_POWER
            } else {
                op.infix_binding_power().map(|(left, _)| left).unwrap_or(5)
            }
        };
        let needs_parens = parent_op.is_some_and(|parent| match self {
            Expression::BinaryOp((_, op, _)) => {
                let child = binding_power(*op);
                let parent = binding_power(parent);
                child < parent || (matches!(side, ChildSide::Right) && child == parent)
            }
            Expression::UnaryOp((Op::Not, _)) => {
                matches!(side, ChildSide::Left) && binding_power(parent) > 5
            }
            Expression::UnaryOp((op, _)) if op.is_null_test() => {
                binding_power(parent) > Op::NULL_TEST_BINDING_POWER
            }
            _ => false,
        });

        if needs_parens {
            write!(f, "(")?;
        }

        match self {
            Expression::Literal(literal) => write!(f, "{}", literal),
            Expression::Parameter(index) => write!(f, "${index}"),
            Expression::ColumnReference(reference) => match reference.table {
                Some(table) => write!(f, "{}.{}", table, reference.column),
                None => write!(f, "{}", reference.column),
            },
            Expression::UnaryOp((op, expr)) if op.is_null_test() => {
                expr.fmt_with_parent_op(f, Some(*op), ChildSide::Left)?;
                write!(f, " {op}")
            }
            Expression::UnaryOp((op, expr)) => {
                write!(f, "{}", op)?;
                if matches!(**expr, Expression::BinaryOp(_))
                    || (*op == Op::Sub && matches!(**expr, Expression::UnaryOp(_)))
                {
                    write!(f, "({})", expr)
                } else {
                    write!(f, "{}", expr)
                }
            }
            Expression::BinaryOp((left, op, right)) => {
                left.fmt_with_parent_op(f, Some(*op), ChildSide::Left)?;
                write!(f, " {} ", op)?;
                right.fmt_with_parent_op(f, Some(*op), ChildSide::Right)
            }
            Expression::Wildcard => write!(f, "*"),
            Expression::AggregateFunction(agg) => write!(f, "{}", agg),
        }?;

        if needs_parens {
            write!(f, ")")?;
        }

        Ok(())
    }
}

impl Display for AggregateFunctionKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            AggregateFunctionKind::Sum => write!(f, "SUM"),
            AggregateFunctionKind::Count => write!(f, "COUNT"),
            AggregateFunctionKind::Avg => write!(f, "AVG"),
            AggregateFunctionKind::StdDev => write!(f, "STDDEV"),
            AggregateFunctionKind::Min => write!(f, "MIN"),
            AggregateFunctionKind::Max => write!(f, "MAX"),
        }
    }
}

impl Display for AggregateFunction<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}({}{})", self.kind, if self.distinct { "DISTINCT " } else { "" }, self.expr)
    }
}

impl Display for Literal<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Literal::String(s) | Literal::Float(s) | Literal::Timestamp(s) => {
                match self {
                    Literal::Float(_) => write!(f, "FLOAT ")?,
                    Literal::Timestamp(_) => write!(f, "TIMESTAMP ")?,
                    _ => {}
                }
                let quote = if s.contains('"') && !s.contains('\'') { '\'' } else { '"' };
                write!(f, "{quote}{s}{quote}")
            }
            Literal::Number(n) => write!(f, "{}", n),
            Literal::Boolean(b) => write!(f, "{}", b),
            Literal::Null => write!(f, "NULL"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::Parser;
    use crate::parser::stmt::{
        Statement::{self},
        lists::ExpressionList,
        select::{SelectQuery, TableReference},
    };

    #[test]
    fn parses_and_displays_qualified_column_reference() {
        let expression = Parser::new("users.email").expr().unwrap();

        assert_eq!(expression, Expression::qualified_column("users", "email"));
        assert_eq!(expression.to_string(), "users.email");
    }

    #[test]
    fn test_all_aggregate_functions() {
        let sql = "SELECT COUNT(*), SUM(price), AVG(price), STDDEV(price), MAX(price), MIN(price) FROM products;";
        let mut parser = Parser::new(sql);
        let query = parser.stmt();

        let expected_query = Statement::Select(SelectQuery {
            distinct: false,
            group_by: vec![],
            table: Some(TableReference { name: "products", alias: None }),
            joins: vec![],
            columns: ExpressionList(vec![
                Expression::AggregateFunction(AggregateFunction {
                    kind: AggregateFunctionKind::Count,
                    distinct: false,
                    expr: Box::new(Expression::Wildcard),
                }),
                Expression::AggregateFunction(AggregateFunction {
                    kind: AggregateFunctionKind::Sum,
                    distinct: false,
                    expr: Box::new(Expression::column("price")),
                }),
                Expression::AggregateFunction(AggregateFunction {
                    kind: AggregateFunctionKind::Avg,
                    distinct: false,
                    expr: Box::new(Expression::column("price")),
                }),
                Expression::AggregateFunction(AggregateFunction {
                    kind: AggregateFunctionKind::StdDev,
                    distinct: false,
                    expr: Box::new(Expression::column("price")),
                }),
                Expression::AggregateFunction(AggregateFunction {
                    kind: AggregateFunctionKind::Max,
                    distinct: false,
                    expr: Box::new(Expression::column("price")),
                }),
                Expression::AggregateFunction(AggregateFunction {
                    kind: AggregateFunctionKind::Min,
                    distinct: false,
                    expr: Box::new(Expression::column("price")),
                }),
            ]),
            where_clause: None,
            order_by: None,
            limit: None,
            offset: None,
        });
        assert_eq!(query, Ok(expected_query));

        // Test that the struct format works correctly
        let test_agg = AggregateFunction {
            distinct: false,
            kind: AggregateFunctionKind::Sum,
            expr: Box::new(Expression::column("price")),
        };
        assert_eq!(format!("{}", test_agg), "SUM(price)");
    }

    #[test]
    fn aggregate_functions_display_with_their_argument() {
        let cases = [
            (AggregateFunctionKind::Count, Expression::Wildcard, "COUNT(*)"),
            (AggregateFunctionKind::Avg, Expression::column("salary"), "AVG(salary)"),
            (AggregateFunctionKind::Max, Expression::column("salary"), "MAX(salary)"),
            (AggregateFunctionKind::Min, Expression::column("salary"), "MIN(salary)"),
            (AggregateFunctionKind::StdDev, Expression::column("salary"), "STDDEV(salary)"),
        ];

        for (kind, expr, expected) in cases {
            let aggregate = AggregateFunction { kind, distinct: false, expr: Box::new(expr) };

            assert_eq!(aggregate.to_string(), expected);
        }
    }
}
