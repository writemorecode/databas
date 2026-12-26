//! Blocking aggregation over the existing filtered/joined row stream.

use std::collections::{BTreeMap, BTreeSet};

use super::{Result, key::Key};
use crate::ExecutorError;
use crate::expression::sort_compare;
use crate::plan::{Aggregate, Aggregation};
use crate::relational::{Decimal, Value};
use crate::sql_parser::parser::expr::AggregateFunctionKind as Kind;

pub(super) async fn apply(
    rows: impl futures::Stream<Item = Result<Vec<Value>>>,
    plan: &Aggregation,
) -> Result<Vec<Vec<Value>>> {
    let mut lookup = BTreeMap::new();
    let mut groups = Vec::new();
    // A global aggregate always has one group, including on an empty input.
    if plan.keys.is_empty() {
        lookup.insert(Key(Vec::new()), 0);
        groups.push((Vec::new(), states(plan)));
    }
    use futures::StreamExt;
    futures::pin_mut!(rows);
    while let Some(row) = rows.next().await {
        let row = row?;
        let key = plan
            .keys
            .iter()
            .map(|expr| Ok(expr.eval(&row)?.into_owned()))
            .collect::<Result<Vec<_>>>()?;
        let next = groups.len();
        let index = *lookup.entry(Key(key.clone())).or_insert_with(|| {
            groups.push((key, states(plan)));
            next
        });
        for (aggregate, state) in plan.aggregates.iter().zip(&mut groups[index].1) {
            let value = aggregate
                .argument
                .as_ref()
                .map(|expr| expr.eval(&row).map(std::borrow::Cow::into_owned))
                .transpose()?
                .unwrap_or(Value::Integer(1));
            state.push(aggregate, value)?;
        }
    }
    groups
        .into_iter()
        .map(|(mut key, states)| {
            for (aggregate, state) in plan.aggregates.iter().zip(states) {
                key.push(state.finish(aggregate)?);
            }
            Ok(key)
        })
        .collect()
}

fn states(plan: &Aggregation) -> Vec<State> {
    plan.aggregates
        .iter()
        .map(|agg| State {
            seen: agg.distinct.then(BTreeSet::new),
            count: 0,
            total: None,
            extreme: None,
            mean: 0.0,
            m2: 0.0,
        })
        .collect()
}

struct State {
    seen: Option<BTreeSet<Key>>,
    count: u64,
    total: Option<NumericTotal>,
    extreme: Option<Value>,
    mean: f64,
    m2: f64,
}

impl State {
    fn push(&mut self, aggregate: &Aggregate, value: Value) -> Result<()> {
        let kind = aggregate.kind;
        if matches!(value, Value::Null) {
            return Ok(());
        }
        if let Some(seen) = &mut self.seen
            && !seen.insert(Key(vec![value.clone()]))
        {
            return Ok(());
        }
        self.count = self.count.checked_add(1).ok_or_else(|| overflow(kind))?;
        match kind {
            Kind::Min | Kind::Max => {
                if let Some(extreme) = &self.extreme {
                    if extreme.type_name() != value.type_name() {
                        return Err(ExecutorError::AggregateMixedTypes {
                            function: kind.to_string(),
                        });
                    }
                    let order = sort_compare(&value, extreme);
                    if (kind == Kind::Min && order.is_lt()) || (kind == Kind::Max && order.is_gt())
                    {
                        self.extreme = Some(value);
                    }
                } else {
                    self.extreme = Some(value);
                }
            }
            Kind::Sum | Kind::Avg => {
                let total = NumericTotal::from_value(&value, kind)?;
                match &mut self.total {
                    Some(current) => current.add(total, kind)?,
                    None => self.total = Some(total),
                }
            }
            Kind::StdDev => {
                let numeric = NumericTotal::from_value(&value, kind)?.approximate();
                let delta = numeric - self.mean;
                self.mean += delta / self.count as f64;
                self.m2 += delta * (numeric - self.mean);
            }
            Kind::Count => {}
        }
        Ok(())
    }

    fn finish(self, aggregate: &Aggregate) -> Result<Value> {
        let kind = aggregate.kind;
        Ok(match kind {
            Kind::Count => Value::Integer(self.count.try_into().map_err(|_error| overflow(kind))?),
            Kind::Sum => match self.total {
                Some(total) => total.sum()?,
                None => Value::Null,
            },
            Kind::Avg => match self.total {
                Some(total) => total.average(self.count)?,
                None => Value::Null,
            },
            Kind::Min | Kind::Max => self.extreme.unwrap_or(Value::Null),
            // STDDEV means sample standard deviation (n - 1), like STDDEV_SAMP.
            Kind::StdDev if self.count < 2 => Value::Null,
            Kind::StdDev => {
                // Clamp rounding noise, but do not turn a NaN from non-finite
                // inputs into a misleading zero deviation.
                let m2 = if self.m2 < 0.0 { 0.0 } else { self.m2 };
                float_value((m2 / (self.count - 1) as f64).sqrt())
            }
        })
    }
}

/// Exact sums use wide coefficients; floating sums round to f32 only on output.
enum NumericTotal {
    Integer(i128),
    Unsigned(u128),
    Float(f64),
    Decimal(DecimalTotal),
}

impl NumericTotal {
    fn from_value(value: &Value, kind: Kind) -> Result<Self> {
        match value {
            Value::Integer(value) => Ok(Self::Integer(i128::from(*value))),
            Value::UnsignedInteger(value) => Ok(Self::Unsigned(u128::from(*value))),
            Value::Float(value) => Ok(Self::Float(f64::from(*value))),
            Value::Decimal(value) => Ok(Self::Decimal(DecimalTotal {
                coefficient: i128::from(value.coefficient()),
                scale: value.scale(),
            })),
            _ => Err(ExecutorError::AggregateType {
                function: kind.to_string(),
                value: value.clone(),
            }),
        }
    }

    fn add(&mut self, other: Self, kind: Kind) -> Result<()> {
        match (self, other) {
            (Self::Integer(a), Self::Integer(b)) => {
                *a = a.checked_add(b).ok_or_else(|| overflow(kind))?
            }
            (Self::Unsigned(a), Self::Unsigned(b)) => {
                *a = a.checked_add(b).ok_or_else(|| overflow(kind))?
            }
            (Self::Float(a), Self::Float(b)) => *a += b,
            (Self::Decimal(a), Self::Decimal(b)) => a.add(b, kind)?,
            _ => return Err(ExecutorError::AggregateMixedTypes { function: kind.to_string() }),
        }
        Ok(())
    }

    // Only the approximate STDDEV path converts Decimal to floating point.
    fn approximate(self) -> f64 {
        match self {
            Self::Integer(value) => value as f64,
            Self::Unsigned(value) => value as f64,
            Self::Float(value) => value,
            Self::Decimal(value) => value.coefficient as f64 / 10_f64.powi(i32::from(value.scale)),
        }
    }

    fn sum(self) -> Result<Value> {
        Ok(match self {
            Self::Integer(value) => {
                Value::Integer(value.try_into().map_err(|_error| overflow(Kind::Sum))?)
            }
            Self::Unsigned(value) => {
                Value::UnsignedInteger(value.try_into().map_err(|_error| overflow(Kind::Sum))?)
            }
            Self::Float(value) => float_value(value),
            Self::Decimal(total) => {
                return decimal_value(total.coefficient, total.scale, Kind::Sum);
            }
        })
    }

    fn average(self, count: u64) -> Result<Value> {
        let numeric = match self {
            Self::Decimal(total) => return total.average(count),
            numeric => numeric.approximate(),
        };
        Ok(float_value(numeric / count as f64))
    }
}

/// The exact total at the greatest non-null input scale seen so far. The
/// accumulator can exceed Decimal's 18-digit result limit before finalization.
#[derive(Clone, Copy)]
struct DecimalTotal {
    coefficient: i128,
    scale: u8,
}

impl DecimalTotal {
    fn add(&mut self, other: Self, kind: Kind) -> Result<()> {
        let scale = self.scale.max(other.scale);
        let at_scale = |total: &Self| {
            total.coefficient.checked_mul(10_i128.pow(u32::from(scale - total.scale)))
        };
        let coefficient = at_scale(self)
            .zip(at_scale(&other))
            .and_then(|(a, b)| a.checked_add(b))
            .ok_or_else(|| overflow(kind))?;
        *self = Self { coefficient, scale };
        Ok(())
    }

    fn average(self, count: u64) -> Result<Value> {
        let scale = self.scale.max(Decimal::MIN_DIVISION_SCALE);
        // A total exists only after a non-null input, so count is positive.
        let divisor = i128::from(count);
        let mut quotient = self.coefficient / divisor;
        let mut remainder = self.coefficient % divisor;
        // Extend the quotient without scaling the wide total before division.
        // The signed remainder is bounded by the u64 divisor, even after * 10.
        for _ in self.scale..scale {
            remainder *= 10;
            quotient = quotient
                .checked_mul(10)
                .and_then(|value| value.checked_add(remainder / divisor))
                .ok_or_else(|| overflow(Kind::Avg))?;
            remainder %= divisor;
        }
        if remainder.abs() * 2 >= divisor {
            quotient =
                quotient.checked_add(remainder.signum()).ok_or_else(|| overflow(Kind::Avg))?;
        }
        decimal_value(quotient, scale, Kind::Avg)
    }
}

fn decimal_value(coefficient: i128, scale: u8, kind: Kind) -> Result<Value> {
    let coefficient = i64::try_from(coefficient).map_err(|_error| overflow(kind))?;
    Decimal::new(coefficient, scale).map(Value::Decimal).map_err(|_error| overflow(kind))
}

#[allow(clippy::cast_possible_truncation, reason = "Value::Float is f32; round once at output")]
fn float_value(value: f64) -> Value {
    Value::Float(value as f32)
}

fn overflow(kind: Kind) -> ExecutorError {
    ExecutorError::AggregateOverflow { function: kind.to_string() }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expression::{Column, Expr};
    use crate::relational::DataType;

    fn decimal(text: &str) -> Value {
        Value::Decimal(text.parse().unwrap())
    }

    fn argument() -> Expr {
        Expr::Column(Column {
            slot: 0,
            qualifier: "input".to_owned(),
            name: "amount".to_owned(),
            data_type: DataType::Decimal { precision: 18, scale: 2 },
            nullable: true,
        })
    }

    #[test]
    fn decimal_aggregates_align_input_scales_without_float_conversion() {
        let plan = Aggregation {
            keys: Vec::new(),
            aggregates: [Kind::Sum, Kind::Avg, Kind::Count, Kind::Min, Kind::Max]
                .into_iter()
                .map(|kind| Aggregate {
                    kind,
                    argument: Some(argument()),
                    distinct: kind == Kind::Count,
                })
                .collect(),
        };
        let input =
            [decimal("0.1"), decimal("0.10"), decimal("0.20"), decimal("-0.30"), Value::Null];
        let rows = futures::executor::block_on(apply(
            futures::stream::iter(input.into_iter().map(|value| Ok(vec![value]))),
            &plan,
        ))
        .unwrap();
        assert_eq!(
            rows,
            [vec![
                decimal("0.10"),
                decimal("0.025000"),
                Value::Integer(3),
                decimal("-0.30"),
                decimal("0.20"),
            ]]
        );
        assert!(matches!(rows[0][0], Value::Decimal(value) if value.scale() == 2));
        assert!(matches!(rows[0][1], Value::Decimal(value) if value.scale() == 6));
    }

    #[test]
    fn grouping_coalesces_scale_equivalent_decimal_keys_and_nulls() {
        let plan = Aggregation {
            keys: vec![argument()],
            aggregates: vec![Aggregate { kind: Kind::Count, argument: None, distinct: false }],
        };
        let input = [decimal("0.1"), decimal("0.10"), decimal("0.20"), Value::Null, Value::Null];
        assert_eq!(
            futures::executor::block_on(apply(
                futures::stream::iter(input.into_iter().map(|value| Ok(vec![value]))),
                &plan
            ))
            .unwrap(),
            [
                vec![decimal("0.1"), Value::Integer(2)],
                vec![decimal("0.20"), Value::Integer(1)],
                vec![Value::Null, Value::Integer(2)],
            ]
        );
    }
}
