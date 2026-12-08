//! SQL set keys: NULLs and signed zero compare equal, unlike predicate semantics.
//! Keep this ordering local: it must not change scalar comparisons or index access.

use std::cmp::Ordering;

use crate::relational::Value;

#[derive(Clone)]
pub(super) struct Key(pub Vec<Value>);

impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Key {}
impl PartialOrd for Key {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Key {
    fn cmp(&self, other: &Self) -> Ordering {
        self.0
            .iter()
            .zip(&other.0)
            .map(|(a, b)| compare(a, b))
            .find(|order| *order != Ordering::Equal)
            .unwrap_or_else(|| self.0.len().cmp(&other.0.len()))
    }
}

fn compare(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        // Treat all NaNs as a single set value and place them after finite values.
        (Value::Float(a), Value::Float(b)) => match (a.is_nan(), b.is_nan()) {
            (true, true) => Ordering::Equal,
            (true, false) => Ordering::Greater,
            (false, true) => Ordering::Less,
            _ => a.partial_cmp(b).unwrap_or(Ordering::Equal),
        },
        // Sort by type family first, then use the scalar order within each
        // family (including scale-independent Decimal and unpadded CHAR).
        _ => crate::expression::sort_compare(a, b),
    }
}
