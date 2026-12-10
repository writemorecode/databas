//! Slot-bound expressions shared by compilation, EXPLAIN, and execution.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::fmt;

use crate::ExecutorError;
use crate::relational::{
    DataType, Decimal, DecimalError, MAX_DECIMAL_PRECISION, Value, char_comparison_text,
};
use crate::sql_parser::parser::op::Op;

#[derive(Clone, PartialEq)]
pub struct Column {
    pub slot: usize,
    pub qualifier: String,
    pub name: String,
    pub data_type: DataType,
    pub nullable: bool,
}

impl Column {
    pub fn read<'a>(&self, row: &'a [Value]) -> Result<&'a Value, ExecutorError> {
        row.get(self.slot).ok_or_else(|| ExecutorError::ColumnOrdinalOutOfBounds {
            column: self.to_string(),
            ordinal: self.slot,
            len: row.len(),
        })
    }
}

impl fmt::Display for Column {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.qualifier, self.name)
    }
}

#[derive(Clone, PartialEq)]
pub enum Expr {
    Literal(Value),
    // Retain the placeholder in result labels, then fold to a typed literal
    // before access-path selection or execution.
    Parameter { index: usize, value: Value },
    Column(Column),
    Unary { op: Op, expr: Box<Expr> },
    Binary { left: Box<Expr>, op: Op, right: Box<Expr> },
}

impl Expr {
    pub fn label(&self) -> String {
        match self {
            Self::Column(column) => column.name.clone(),
            _ => self.to_string(),
        }
    }

    pub(crate) fn data_type(&self) -> Option<DataType> {
        match self {
            Self::Literal(value) | Self::Parameter { value, .. } => value_type(value),
            Self::Column(column) => Some(column.data_type),
            Self::Unary { op: Op::Not | Op::IsNull | Op::IsNotNull, .. } => Some(DataType::Boolean),
            Self::Unary { expr, .. } => expr.data_type(),
            Self::Binary { op: op @ (Op::Add | Op::Sub | Op::Mul | Op::Div), left, right } => {
                arithmetic_type(*op, left.data_type(), right.data_type())
            }
            Self::Binary { op: Op::Not, left, .. } => left.data_type(),
            Self::Binary { .. } => Some(DataType::Boolean),
        }
    }

    // Failed folds remain expressions: errors must surface only if execution
    // reaches them (e.g. not on an empty input or behind a short circuit).
    pub fn fold(self) -> Self {
        match self {
            Self::Parameter { value, .. } => Self::Literal(value),
            Self::Unary { op, mut expr } => {
                *expr = expr.fold();
                if let Self::Literal(value) = &*expr
                    && let Ok(value) = unary(op, value)
                {
                    return Self::Literal(value);
                }
                if op == Op::Not {
                    match *expr {
                        Self::Unary { op: Op::Not, expr }
                            if expr.data_type() == Some(DataType::Boolean) =>
                        {
                            return *expr;
                        }
                        Self::Binary { left, op, right } => {
                            if let Some(op) = negated_comparison(op, &left, &right) {
                                return Self::Binary { left, op, right };
                            }
                            *expr = Self::Binary { left, op, right };
                        }
                        _ => {}
                    }
                }
                Self::Unary { op, expr }
            }
            Self::Binary { mut left, op, mut right } => {
                *left = left.fold();
                *right = right.fold();
                if let (Self::Literal(a), Self::Literal(b)) = (&*left, &*right)
                    && let Ok(value) = binary(a, op, || Ok(Cow::Borrowed(b)))
                {
                    return Self::Literal(value);
                }
                match (&*left, op, &*right) {
                    (Self::Literal(Value::Boolean(false)), Op::And, _) => *left,
                    (Self::Literal(Value::Boolean(true)), Op::Or, _) => *left,
                    (Self::Literal(Value::Boolean(true)), Op::And, _)
                    | (Self::Literal(Value::Boolean(false)), Op::Or, _)
                        if right.data_type() == Some(DataType::Boolean) =>
                    {
                        *right
                    }
                    (_, Op::And, Self::Literal(Value::Boolean(true)))
                    | (_, Op::Or, Self::Literal(Value::Boolean(false)))
                        if left.data_type() == Some(DataType::Boolean) =>
                    {
                        *left
                    }
                    _ => Self::Binary { left, op, right },
                }
            }
            _ => self,
        }
    }

    pub fn eval<'a>(&'a self, row: &'a [Value]) -> Result<Cow<'a, Value>, ExecutorError> {
        match self {
            Self::Literal(value) | Self::Parameter { value, .. } => Ok(Cow::Borrowed(value)),
            Self::Column(column) => column.read(row).map(Cow::Borrowed),
            Self::Unary { op, expr } => unary(*op, expr.eval(row)?.as_ref()).map(Cow::Owned),
            Self::Binary { left, op, right } => {
                binary(left.eval(row)?.as_ref(), *op, || right.eval(row)).map(Cow::Owned)
            }
        }
    }
}

impl fmt::Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Literal(value) => write!(f, "{value}"),
            Self::Parameter { index, .. } => write!(f, "${index}"),
            Self::Column(column) => write!(f, "{column}"),
            Self::Unary { op: op @ (Op::IsNull | Op::IsNotNull), expr } => {
                write!(f, "({expr} {op})")
            }
            Self::Unary { op, expr } => write!(f, "{op}{expr}"),
            Self::Binary { left, op, right } => write!(f, "({left} {op} {right})"),
        }
    }
}

fn arithmetic_type(op: Op, left: Option<DataType>, right: Option<DataType>) -> Option<DataType> {
    let (a, b) = match (left, right) {
        (Some(DataType::Decimal { scale: a, .. }), Some(DataType::Decimal { scale: b, .. })) => {
            (a, b)
        }
        (Some(DataType::Decimal { scale, .. }), Some(DataType::Integer))
        | (Some(DataType::Integer), Some(DataType::Decimal { scale, .. })) => (scale, 0),
        _ => return left,
    };
    let scale = match op {
        Op::Mul => a + b,
        Op::Div => a.max(b).max(Decimal::MIN_DIVISION_SCALE),
        _ => a.max(b),
    };
    Decimal::valid_type(MAX_DECIMAL_PRECISION, scale)
        .then_some(DataType::Decimal { precision: MAX_DECIMAL_PRECISION, scale })
}

fn negated_comparison(op: Op, left: &Expr, right: &Expr) -> Option<Op> {
    match op {
        Op::EqualsEquals => Some(Op::NotEquals),
        Op::NotEquals => Some(Op::EqualsEquals),
        // Unordered floats do not obey NOT (a < b) == (a >= b).
        _ if [left, right].iter().any(|expr| expr.data_type() == Some(DataType::Float)) => None,
        Op::LessThan => Some(Op::GreaterThanOrEqual),
        Op::LessThanOrEqual => Some(Op::GreaterThan),
        Op::GreaterThan => Some(Op::LessThanOrEqual),
        Op::GreaterThanOrEqual => Some(Op::LessThan),
        _ => None,
    }
}

fn unary(op: Op, value: &Value) -> Result<Value, ExecutorError> {
    match (op, value) {
        (Op::IsNull, value) => Ok(Value::Boolean(matches!(value, Value::Null))),
        (Op::IsNotNull, value) => Ok(Value::Boolean(!matches!(value, Value::Null))),
        (Op::Not | Op::Sub, Value::Null) => Ok(Value::Null),
        (Op::Not, Value::Boolean(value)) => Ok(Value::Boolean(!value)),
        (Op::Sub, Value::Integer(value)) => {
            value.checked_neg().map(Value::Integer).ok_or(ExecutorError::IntegerOverflow { op })
        }
        (Op::Sub, Value::Float(value)) => Ok(Value::Float(-value)),
        (Op::Sub, Value::Decimal(value)) => Ok(Value::Decimal(-*value)),
        _ => Err(ExecutorError::UnsupportedUnary { op, value: value.clone() }),
    }
}

fn binary<'a>(
    left: &Value,
    op: Op,
    right: impl FnOnce() -> Result<Cow<'a, Value>, ExecutorError>,
) -> Result<Value, ExecutorError> {
    if matches!(op, Op::And | Op::Or) {
        let boolean = |value: &Value| match value {
            Value::Boolean(value) => Ok(Some(*value)),
            Value::Null => Ok(None),
            value => Err(ExecutorError::NonBooleanLogicalOperand { op, value: value.clone() }),
        };
        let decisive = op == Op::Or;
        let left = boolean(left)?;
        if left == Some(decisive) {
            return Ok(Value::Boolean(decisive));
        }
        let right = boolean(right()?.as_ref())?;
        return Ok(match (left, right) {
            (_, Some(value)) if value == decisive => Value::Boolean(decisive),
            (Some(_), Some(_)) => Value::Boolean(!decisive),
            _ => Value::Null,
        });
    }
    let right = right()?;
    if matches!(left, Value::Null) || matches!(right.as_ref(), Value::Null) {
        return Ok(Value::Null);
    }
    match op {
        Op::EqualsEquals
        | Op::NotEquals
        | Op::LessThan
        | Op::GreaterThan
        | Op::LessThanOrEqual
        | Op::GreaterThanOrEqual => {
            let order = compare_non_null(left, &right);
            // An unordered FLOAT comparison (NaN result of arithmetic) is
            // valid, unlike a comparison between unrelated types.
            if order.is_none()
                && !matches!((left, right.as_ref()), (Value::Float(_), Value::Float(_)))
            {
                return Err(ExecutorError::ComparisonTypeMismatch {
                    expected: left.type_name(),
                    actual: right.type_name(),
                    left: left.clone(),
                    op,
                    right: right.into_owned(),
                });
            }
            Ok(Value::Boolean(match op {
                Op::EqualsEquals => order == Some(Ordering::Equal),
                Op::NotEquals => order != Some(Ordering::Equal),
                Op::LessThan => order == Some(Ordering::Less),
                Op::GreaterThan => order == Some(Ordering::Greater),
                Op::LessThanOrEqual => matches!(order, Some(Ordering::Less | Ordering::Equal)),
                _ => matches!(order, Some(Ordering::Greater | Ordering::Equal)),
            }))
        }
        _ => arithmetic(left, op, &right),
    }
}

fn arithmetic(left: &Value, op: Op, right: &Value) -> Result<Value, ExecutorError> {
    match (left, op, right) {
        (Value::Integer(_), Op::Div, Value::Integer(0))
        | (Value::Float(_), Op::Div, Value::Float(0.0)) => Err(ExecutorError::DivisionByZero),
        (Value::Integer(a), Op::Add | Op::Sub | Op::Mul | Op::Div, Value::Integer(b)) => {
            let value = match op {
                Op::Add => a.checked_add(*b),
                Op::Sub => a.checked_sub(*b),
                Op::Mul => a.checked_mul(*b),
                _ => a.checked_div(*b),
            };
            value.map(Value::Integer).ok_or(ExecutorError::IntegerOverflow { op })
        }
        (Value::Float(a), Op::Add | Op::Sub | Op::Mul | Op::Div, Value::Float(b)) => {
            Ok(Value::Float(match op {
                Op::Add => a + b,
                Op::Sub => a - b,
                Op::Mul => a * b,
                _ => a / b,
            }))
        }
        (
            Value::Decimal(_) | Value::Integer(_),
            Op::Add | Op::Sub | Op::Mul | Op::Div,
            Value::Decimal(_) | Value::Integer(_),
        ) if let Some((a, b)) = exact_pair(left, right) => {
            let result = match op {
                Op::Add => a.checked_add(b),
                Op::Sub => a.checked_sub(b),
                Op::Mul => a.checked_mul(b),
                _ => a.checked_div(b),
            };
            result.map(Value::Decimal).map_err(|source| match source {
                DecimalError::DivisionByZero => ExecutorError::DivisionByZero,
                source => ExecutorError::DecimalArithmetic { op, source },
            })
        }
        _ => Err(ExecutorError::UnsupportedBinary { left: left.clone(), op, right: right.clone() }),
    }
}

fn exact_pair(left: &Value, right: &Value) -> Option<(Decimal, Decimal)> {
    match (left, right) {
        (Value::Decimal(a), Value::Decimal(b)) => Some((*a, *b)),
        (Value::Decimal(a), Value::Integer(b)) => Some((*a, (*b).into())),
        (Value::Integer(a), Value::Decimal(b)) => Some(((*a).into(), *b)),
        _ => None,
    }
}

fn compare_non_null(left: &Value, right: &Value) -> Option<Ordering> {
    match (left, right) {
        (Value::String(a), Value::String(b)) => Some(a.cmp(b)),
        (Value::Boolean(a), Value::Boolean(b)) => Some(a.cmp(b)),
        (Value::Integer(a), Value::Integer(b)) => Some(a.cmp(b)),
        (Value::Float(a), Value::Float(b)) => a.partial_cmp(b),
        (Value::UnsignedInteger(a), Value::UnsignedInteger(b)) => Some(a.cmp(b)),
        (Value::Timestamp(a), Value::Timestamp(b)) => Some(a.cmp(b)),
        (Value::Char(a), Value::Char(b) | Value::String(b))
        | (Value::String(a), Value::Char(b)) => {
            Some(char_comparison_text(a).cmp(char_comparison_text(b)))
        }
        _ => exact_pair(left, right).map(|(a, b)| a.cmp(&b)),
    }
}

pub fn sort_compare(left: &Value, right: &Value) -> Ordering {
    match (left, right) {
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Less,
        (_, Value::Null) => Ordering::Greater,
        // Tuple decoding rejects NaN. Partial comparison keeps -0.0 and
        // 0.0 equal. Keep a total order even for mixed types in damaged data.
        _ => left
            .type_name()
            .cmp(right.type_name())
            .then_with(|| compare_non_null(left, right).unwrap_or(Ordering::Equal)),
    }
}

pub fn value_type(value: &Value) -> Option<DataType> {
    match value {
        Value::Null => None,
        Value::Integer(_) => Some(DataType::Integer),
        Value::Float(_) => Some(DataType::Float),
        Value::String(_) => Some(DataType::Text),
        Value::Boolean(_) => Some(DataType::Boolean),
        Value::UnsignedInteger(_) => Some(DataType::UnsignedInteger),
        Value::Decimal(value) => {
            Some(DataType::Decimal { precision: MAX_DECIMAL_PRECISION, scale: value.scale() })
        }
        Value::Timestamp(_) => Some(DataType::Timestamp),
        Value::Char(text) => {
            Some(DataType::Char(u16::try_from(text.chars().count()).unwrap_or(u16::MAX)))
        }
    }
}

/// Whether a probe can order this operand in the indexed column's key space
/// without rounding or changing comparison semantics.
pub fn index_accepts_type(column: DataType, operand: DataType) -> bool {
    column == operand
        || matches!(
            (column, operand),
            (DataType::Decimal { .. }, DataType::Decimal { .. } | DataType::Integer)
                | (DataType::Char(_), DataType::Char(_) | DataType::Text)
        )
}

pub fn index_key(column: DataType, value: Cow<'_, Value>) -> Option<Cow<'_, Value>> {
    if !value_type(&value).is_some_and(|operand| index_accepts_type(column, operand)) {
        return None;
    }
    match (column, value.as_ref()) {
        (DataType::Decimal { .. }, Value::Integer(value)) => {
            Some(Cow::Owned(Value::Decimal((*value).into())))
        }
        (DataType::Char(_), Value::String(text)) => Some(Cow::Owned(Value::Char(text.clone()))),
        (_, Value::Float(value)) if value.is_nan() => None,
        _ => Some(value),
    }
}
