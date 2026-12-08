//! Logical index ranges and their persisted-key encoding.
use std::fmt;
use std::ops::Bound;

use crate::keys::{KeyRange, prefix_bound};
use crate::tuple::{ValueRef, encode_index};
use crate::{RelationalResult, Value};

/// Inclusive or exclusive logical bound for a secondary-index scan.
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

/// Logical range over a secondary index. Bounds require a single-column index.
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
    fn key(&self) -> RelationalResult<(Vec<u8>, bool)> {
        let (value, inclusive) = match self {
            Self::Inclusive(value) => (value, true),
            Self::Exclusive(value) => (value, false),
        };
        let prefix = encode_index(1, std::iter::once(Ok(ValueRef::from(value))))?;
        Ok((prefix, inclusive))
    }

    fn encode(bound: Option<&Self>, lower: bool) -> RelationalResult<Bound<Vec<u8>>> {
        let Some(bound) = bound else { return Ok(Bound::Unbounded) };
        let (prefix, inclusive) = bound.key()?;
        prefix_bound(prefix, inclusive, lower)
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

    pub(crate) fn encode(&self) -> RelationalResult<KeyRange> {
        Ok((
            IndexValueBound::encode(self.lower.as_ref(), true)?,
            IndexValueBound::encode(self.upper.as_ref(), false)?,
        ))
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
    let (key, _) = candidate.key()?;
    let current = bound.as_ref().map(IndexValueBound::key).transpose()?;
    if current.is_none_or(|(other, _)| {
        (if lower { key > other } else { key < other }) || (key == other && !inclusive)
    }) {
        *bound = Some(candidate);
    }
    Ok(())
}
