//! Lazy left-deep nested loops. Each stage holds only the current left row
//! and its right cursor; LIMIT can stop without opening the remaining scans.

use super::{Result, filter, scan};
use crate::expression::value_type;
use crate::plan::{Join, JoinAccess, Probe};
use crate::relational::{ScanDirection, Statement, TableKeyRange, Value};

type Rows<'a> = Box<dyn Iterator<Item = Result<Vec<Value>>> + 'a>;

pub(super) fn apply<'a>(
    statement: &'a Statement<'_>,
    base: impl Iterator<Item = Result<Vec<Value>>> + 'a,
    joins: &'a [Join],
) -> Rows<'a> {
    let mut rows: Rows<'_> = Box::new(base);
    for join in joins {
        rows = Box::new(filter(
            nested_loop(statement, rows, join),
            join.predicate.as_ref(),
            Vec::as_slice,
        ));
    }
    rows
}

fn nested_loop<'a>(
    statement: &'a Statement<'_>,
    outer: Rows<'a>,
    join: &'a Join,
) -> impl Iterator<Item = Result<Vec<Value>>> + 'a {
    outer.flat_map(move |left| {
        let joined = left.and_then(|left| {
            let inner = open_inner(statement, join, &left)?;
            Ok(inner.map(move |right| {
                let mut row = right?;
                // Allocate once for the concatenation and move the inner values.
                let mut joined = Vec::with_capacity(left.len() + row.len());
                if join.prepend_inner {
                    joined.append(&mut row);
                    joined.extend_from_slice(&left);
                } else {
                    joined.extend_from_slice(&left);
                    joined.append(&mut row);
                }
                Ok(joined)
            }))
        });
        let (rows, error) = match joined {
            Ok(rows) => (Some(rows), None),
            Err(error) => (None, Some(Err(error))),
        };
        rows.into_iter().flatten().chain(error)
    })
}

fn open_inner<'stmt, 'db>(
    statement: &'stmt Statement<'db>,
    join: &Join,
    left: &[Value],
) -> Result<impl Iterator<Item = Result<Vec<Value>>> + use<'stmt, 'db>> {
    let direction = ScanDirection::Forward;
    let table = &join.table;
    match &join.access {
        JoinAccess::Primary(probe) => {
            if let Some(Value::Integer(key)) = probe_key(probe, left).as_deref() {
                let bounds = scan::Bounds::Table(probe.kind.table_range(*key));
                return scan::open(statement, table, bounds, direction);
            }
        }
        JoinAccess::Secondary { index, probe } => {
            if let Some(key) = probe_key(probe, left) {
                let range = probe.kind.index_range(&key);
                return scan::open(statement, table, scan::Bounds::Index(index, &range), direction);
            }
        }
        JoinAccess::Full => {}
    }
    scan::open(statement, table, scan::Bounds::Table(TableKeyRange::unbounded()), direction)
}

fn probe_key<'a>(probe: &'a Probe, left: &'a [Value]) -> Option<std::borrow::Cow<'a, Value>> {
    // If a probe key cannot be read or encoded, let the original ON expression
    // handle it in evaluation order (and only if there are candidate pairs).
    match probe.key.eval(left) {
        Ok(value)
            if value_type(&value) == Some(probe.column.data_type)
                && !matches!(value.as_ref(), Value::Float(value) if value.is_nan()) =>
        {
            Some(value)
        }
        _ => None,
    }
}
