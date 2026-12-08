//! Lazy left-deep nested loops. Each stage holds only the current left row
//! and its right cursor; LIMIT can stop without opening the remaining scans.

use std::borrow::Cow;

use super::{Result, filter, scan};
use crate::expression::index_key;
use crate::plan::{Join, JoinAccess, Probe, TupleProbe};
use crate::relational::{
    IndexTupleRange, IndexValueRange, Row, ScanDirection, Statement, TableKeyRange, Value,
};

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
                let mut row = right?.values;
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
) -> Result<impl Iterator<Item = Result<Row>> + use<'stmt, 'db>> {
    let direction = ScanDirection::Forward;
    let table = &join.table;
    match &join.access {
        JoinAccess::Primary(probe) => {
            if let Some(Value::Integer(key)) = probe_key(probe, left).as_deref() {
                let bounds = scan::Bounds::Table(probe.kind.table_range(*key));
                return scan::open(statement, table, bounds, direction);
            }
        }
        JoinAccess::PrimaryTuple(probe) => {
            if let Some(range) = probe_range(probe, left) {
                return scan::open(statement, table, scan::Bounds::PrimaryTuple(&range), direction);
            }
        }
        JoinAccess::Secondary { index, probe } => {
            if let Some(range) = probe_range(probe, left) {
                return scan::open(statement, table, scan::Bounds::Index(index, &range), direction);
            }
        }
        JoinAccess::Full => {}
    }
    scan::open(statement, table, scan::Bounds::Table(TableKeyRange::unbounded()), direction)
}

fn probe_range(probe: &TupleProbe, left: &[Value]) -> Option<IndexTupleRange> {
    let equality = probe
        .equality
        .iter()
        .map(|part| probe_key(part, left).map(Cow::into_owned))
        .collect::<Option<Vec<_>>>()?;
    let mut next = IndexValueRange::default();
    for part in &probe.next {
        part.kind.constrain_next(&mut next, probe_key(part, left)?.into_owned()).ok()?;
    }
    Some(IndexTupleRange { equality, next })
}

fn probe_key<'a>(probe: &'a Probe, left: &'a [Value]) -> Option<Cow<'a, Value>> {
    // If a probe key cannot be read or encoded, let the original ON expression
    // handle it in evaluation order (and only if there are candidate pairs).
    index_key(probe.column.data_type, probe.key.eval(left).ok()?)
}
