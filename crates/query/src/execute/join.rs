//! Lazy left-deep nested loops. Each stage holds only the current left row
//! and its right cursor; LIMIT can stop without opening the remaining scans.

use super::{Result, filter, scan};
use crate::plan::Join;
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
            let inner = scan::open(
                statement,
                &join.table,
                scan::Bounds::Table(TableKeyRange::unbounded()),
                ScanDirection::Forward,
            )?;
            Ok(inner.map(move |right| {
                let mut row = right?;
                // Allocate once for the concatenation and move the inner values.
                let mut joined = Vec::with_capacity(left.len() + row.len());
                joined.extend_from_slice(&left);
                joined.append(&mut row);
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
