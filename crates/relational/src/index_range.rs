//! Logical index ranges and their persisted-key encoding.
use std::fmt;
use std::ops::Bound;

use crate::keys::{KeyRange, prefix_bound};
use crate::tuple::{ValueRef, encode_index};
use crate::{RelationalResult, Value};

/// Inclusive or exclusive logical bound on a tuple key component.
#[derive(Debug, Clone, PartialEq)]
pub enum IndexValueBound {
    Inclusive(Value),
    Exclusive(Value),
}

impl fmt::Display for IndexValueBound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Inclusive(value) => write!(f, "{value} inclusive"),
            Self::Exclusive(value) => write!(f, "{value} exclusive"),
        }
    }
}

/// Logical bounds on one index key component.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct IndexValueRange {
    pub lower: Option<IndexValueBound>,
    pub upper: Option<IndexValueBound>,
}

impl fmt::Display for IndexValueRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match (&self.lower, &self.upper) {
            (None, None) => write!(f, "unbounded"),
            (Some(lower), None) => write!(f, "lower={lower}"),
            (None, Some(upper)) => write!(f, "upper={upper}"),
            (Some(lower), Some(upper)) => write!(f, "lower={lower} upper={upper}"),
        }
    }
}

impl IndexValueBound {
    fn value(&self) -> &Value {
        match self {
            Self::Inclusive(value) | Self::Exclusive(value) => value,
        }
    }
}

impl IndexValueRange {
    /// Intersects a lower bound using the index's persisted ordering.
    pub fn intersect_lower(&mut self, value: Value, inclusive: bool) -> RelationalResult<()> {
        intersect(&mut self.lower, value, inclusive, true)
    }

    /// Intersects an upper bound using the index's persisted ordering.
    pub fn intersect_upper(&mut self, value: Value, inclusive: bool) -> RelationalResult<()> {
        intersect(&mut self.upper, value, inclusive, false)
    }
}

/// Equality on leading key columns, optionally followed by bounds on the
/// very next column. Used by secondary indexes and tuple-encoded primary keys.
/// With full-key equality, `next` must be unbounded. Values use persisted key
/// ordering, including NULL, rather than SQL comparisons.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct IndexTupleRange {
    pub equality: Vec<Value>,
    pub next: IndexValueRange,
}

impl IndexTupleRange {
    pub(crate) fn bound_columns(&self) -> usize {
        self.equality.len() + usize::from(self.next.lower.is_some() || self.next.upper.is_some())
    }

    pub(crate) fn encode(&self, arity: usize) -> RelationalResult<Option<KeyRange>> {
        let bound = |next: Option<&IndexValueBound>, lower| {
            if next.is_none() && self.equality.is_empty() {
                return Ok(Bound::Unbounded);
            }
            // Use the full arity even when encoding only leading fields.
            let fields = self.equality.iter().chain(next.map(IndexValueBound::value));
            let prefix = encode_index(arity, fields.map(|v| Ok(ValueRef::from(v))))?;
            let inclusive = !matches!(next, Some(IndexValueBound::Exclusive(_)));
            prefix_bound(prefix, inclusive, lower)
        };
        let lower = bound(self.next.lower.as_ref(), true)?;
        let upper = bound(self.next.upper.as_ref(), false)?;
        if matches!((&lower, &upper), (Bound::Included(lower), Bound::Excluded(upper)) if lower >= upper)
        {
            return Ok(None);
        }
        Ok(Some((lower, upper)))
    }
}

fn intersect(
    bound: &mut Option<IndexValueBound>,
    value: Value,
    inclusive: bool,
    lower: bool,
) -> RelationalResult<()> {
    let candidate = if inclusive {
        IndexValueBound::Inclusive(value)
    } else {
        IndexValueBound::Exclusive(value)
    };
    let key =
        |bound: &IndexValueBound| encode_index(1, [Ok(ValueRef::from(bound.value()))].into_iter());
    let candidate_key = key(&candidate)?;
    let current_key = bound.as_ref().map(key).transpose()?;
    if current_key.is_none_or(|current| {
        (if lower { candidate_key > current } else { candidate_key < current })
            || (candidate_key == current && !inclusive)
    }) {
        *bound = Some(candidate);
    }
    Ok(())
}
