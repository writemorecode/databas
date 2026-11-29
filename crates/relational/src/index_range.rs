//! Logical index ranges and their persisted-key encoding.
use std::fmt;
use std::ops::Bound;

use crate::cursor::{KeyRange, append_table_key};
use crate::tuple::{ValueRef, encode_index};
use crate::{RelationalResult, TableKey, Value};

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
    fn key(&self, lower: bool) -> RelationalResult<(Vec<u8>, bool)> {
        let (value, inclusive) = match self {
            Self::Inclusive(value) => (value, true),
            Self::Exclusive(value) => (value, false),
        };
        let prefix = encode_index(1, std::iter::once(Ok(ValueRef::from(value))))?;
        let key = if lower == inclusive { TableKey::MIN } else { TableKey::MAX };
        Ok((append_table_key(prefix, key), inclusive))
    }

    fn encode(bound: Option<&Self>, lower: bool) -> RelationalResult<Bound<Vec<u8>>> {
        let Some(bound) = bound else { return Ok(Bound::Unbounded) };
        let (key, inclusive) = bound.key(lower)?;
        Ok(if inclusive { Bound::Included(key) } else { Bound::Excluded(key) })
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

    pub(crate) fn encode(&self) -> RelationalResult<KeyRange<Vec<u8>>> {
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
    let (key, _) = candidate.key(lower)?;
    let current = bound.as_ref().map(|current| current.key(lower)).transpose()?;
    if current.is_none_or(|(other, _)| {
        (if lower { key > other } else { key < other }) || (key == other && !inclusive)
    }) {
        *bound = Some(candidate);
    }
    Ok(())
}
