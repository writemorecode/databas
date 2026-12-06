use thiserror::Error;

use crate::relational::{DecimalError, RelationalError, TimestampError, Value};
use crate::sql_parser::parser::op::Op;

/// The phase in which a statement failed before returning output.
#[derive(Debug, Error)]
pub enum QueryError {
    #[error(transparent)]
    Planning(#[from] PlannerError),
    #[error(transparent)]
    Execution(#[from] ExecutorError),
    #[error(transparent)]
    Transaction(#[from] RelationalError),
}

/// Catalog binding, statement validation, and scan selection failures.
#[derive(Debug, Error)]
pub enum PlannerError {
    #[error("table not found: {name}")]
    TableNotFound { name: String },
    #[error("table not in scope: {table}")]
    TableNotInScope { table: String },
    #[error("column {column} not found")]
    ColumnNotFound { column: String },
    #[error("column {column} is ambiguous")]
    AmbiguousColumn { column: String },
    #[error("duplicate table qualifier: {qualifier}")]
    DuplicateTableQualifier { qualifier: String },
    #[error("query has {joins} joins, but at most {max} are allowed")]
    TooManyJoins { joins: usize, max: usize },
    #[error("duplicate insert column: {column}")]
    DuplicateInsertColumn { column: String },
    #[error("duplicate update column: {column}")]
    DuplicateUpdateColumn { column: String },
    #[error("duplicate index column: {column}")]
    DuplicateIndexColumn { column: String },
    #[error("cannot update primary key column: {column}")]
    PrimaryKeyUpdate { column: String },
    #[error("insert row has {values} values for {columns} columns")]
    InsertColumnValueCount { columns: usize, values: usize },
    #[error("ORDER BY requires at least one term, got {terms}")]
    OrderByTermCount { terms: usize },
    #[error("unsupported statement: {statement}")]
    UnsupportedStatement { statement: String },
    #[error("no value supplied for parameter ${index}")]
    UnboundParameter { index: usize },
    #[error("numeric literal {literal}: {source}")]
    DecimalLiteral {
        literal: String,
        #[source]
        source: DecimalError,
    },
    #[error("invalid or out-of-range FLOAT literal {literal:?}")]
    FloatLiteral { literal: String },
    #[error("invalid TIMESTAMP literal {literal:?}: {source}")]
    TimestampLiteral {
        literal: String,
        #[source]
        source: TimestampError,
    },
    #[error("unsupported expression: {expression}")]
    UnsupportedExpression { expression: String },
    #[error("aggregate function {function} is not allowed in this expression")]
    AggregateNotAllowed { function: String },
    #[error("invalid aggregate: {message}")]
    InvalidAggregate { message: String },
    #[error("expression must appear in GROUP BY or be aggregated: {expression}")]
    UngroupedExpression { expression: String },
    #[error("ORDER BY column must appear in SELECT DISTINCT projection: {column}")]
    DistinctOrder { column: String },
    #[error("wildcard is only supported in SELECT projection")]
    UnsupportedWildcardPosition,
    #[error("wildcard projection requires a FROM table")]
    WildcardRequiresTable,
    #[error("storage error: {0}")]
    Storage(#[from] RelationalError),
}

/// Scalar and relational failures encountered while running a query or mutation.
#[derive(Debug, Error)]
pub enum ExecutorError {
    #[error("storage error: {0}")]
    Storage(#[from] RelationalError),
    #[error("column {column} ordinal {ordinal} is out of bounds for tuple with {len} values")]
    ColumnOrdinalOutOfBounds { column: String, ordinal: usize, len: usize },
    #[error("filter predicate evaluated to non-boolean value: {value:?}")]
    NonBooleanPredicate { value: Value },
    #[error("unsupported unary expression: {op} {value:?}")]
    UnsupportedUnary { op: Op, value: Value },
    #[error("unsupported binary expression: {left:?} {op} {right:?}")]
    UnsupportedBinary { left: Value, op: Op, right: Value },
    #[error(
        "type mismatch in comparison {left:?} {op} {right:?}: expected right operand to be {expected}, got {actual}"
    )]
    ComparisonTypeMismatch {
        left: Value,
        op: Op,
        right: Value,
        expected: &'static str,
        actual: &'static str,
    },
    #[error("{op} expected a boolean operand, got {value:?}")]
    NonBooleanLogicalOperand { op: Op, value: Value },
    #[error("integer overflow while evaluating operator {op}")]
    IntegerOverflow { op: Op },
    #[error("division by zero")]
    DivisionByZero,
    #[error("{source} while evaluating operator {op}")]
    DecimalArithmetic {
        op: Op,
        #[source]
        source: DecimalError,
    },
    #[error("{function} requires a numeric value, got {value:?}")]
    AggregateType { function: String, value: Value },
    #[error("numeric overflow in {function}")]
    AggregateOverflow { function: String },
    #[error("{function} cannot combine values of different types")]
    AggregateMixedTypes { function: String },
}
