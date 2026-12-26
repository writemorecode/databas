//! Lazy left-deep nested loops. Each stage holds only the current left row
//! and its right cursor; LIMIT can stop without opening the remaining scans.

use futures::{
    Stream, StreamExt,
    stream::{self, LocalBoxStream},
};
use std::borrow::Cow;

use super::{Result, filter, scan};
use crate::expression::index_key;
use crate::plan::{Join, JoinAccess, Probe, TupleProbe};
use crate::relational::{
    IndexTupleRange, IndexValueRange, Row, ScanDirection, Statement, TableKeyRange, Value,
};

type Rows<'a> = LocalBoxStream<'a, Result<Vec<Value>>>;

pub(super) fn apply<'a>(
    statement: &'a Statement<'_>,
    base: impl Stream<Item = Result<Vec<Value>>> + 'a,
    joins: &'a [Join],
) -> Rows<'a> {
    let mut rows: Rows<'_> = base.boxed_local();
    for join in joins {
        rows = filter(nested_loop(statement, rows, join), join.predicate.as_ref(), Vec::as_slice)
            .boxed_local();
    }
    rows
}

fn nested_loop<'a>(
    statement: &'a Statement<'_>,
    outer: Rows<'a>,
    join: &'a Join,
) -> impl Stream<Item = Result<Vec<Value>>> + 'a {
    outer
        .then(move |left| async move {
            let left = match left {
                Ok(row) => row,
                Err(error) => return stream::iter([Err(error)]).boxed_local(),
            };
            let inner = match open_inner(statement, join, &left).await {
                Ok(rows) => rows,
                Err(error) => return stream::iter([Err(error)]).boxed_local(),
            };
            inner
                .map(move |right| {
                    let mut row = right?.values;
                    let mut joined = Vec::with_capacity(left.len() + row.len());
                    if join.prepend_inner {
                        joined.append(&mut row);
                        joined.extend_from_slice(&left);
                    } else {
                        joined.extend_from_slice(&left);
                        joined.append(&mut row);
                    }
                    Ok(joined)
                })
                .boxed_local()
        })
        .flatten()
}

async fn open_inner<'stmt>(
    statement: &'stmt Statement<'_>,
    join: &Join,
    left: &[Value],
) -> Result<LocalBoxStream<'stmt, Result<Row>>> {
    let direction = ScanDirection::Forward;
    let table = &join.table;
    match &join.access {
        JoinAccess::Primary(probe) => {
            if let Some(Value::Integer(key)) = probe_key(probe, left).as_deref() {
                let bounds = scan::Bounds::Table(probe.kind.table_range(*key));
                return scan::open(statement, table, bounds, direction).await;
            }
        }
        JoinAccess::PrimaryTuple(probe) => {
            if let Some(range) = probe_range(probe, left) {
                return scan::open(statement, table, scan::Bounds::PrimaryTuple(&range), direction)
                    .await;
            }
        }
        JoinAccess::Secondary { index, probe } => {
            if let Some(range) = probe_range(probe, left) {
                return scan::open(statement, table, scan::Bounds::Index(index, &range), direction)
                    .await;
            }
        }
        JoinAccess::Full => {}
    }
    scan::open(statement, table, scan::Bounds::Table(TableKeyRange::unbounded()), direction).await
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
