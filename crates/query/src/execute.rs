//! Execute a compiled statement within its relational savepoint and lock scope.

use std::cmp::Ordering as Cmp;

use crate::expression::{Expr, sort_compare};
use crate::plan::{Access, Mutation, Plan, SchemaChange, Select, SortTerm, Source, TableFilter};
use crate::relational::{Row, ScanDirection, Statement, TableSchema, Value};
use crate::sql_parser::parser::stmt::select::Ordering;
use crate::{ExecutorError, QueryOutput};

type Result<T> = std::result::Result<T, ExecutorError>;

pub fn run(plan: Plan, statement: &mut Statement<'_>) -> Result<QueryOutput> {
    match plan {
        Plan::Select(query) => select(query, statement),
        Plan::Explain(text) => Ok(QueryOutput::Explain(text)),
        Plan::Insert { table, columns, rows } => {
            let count = rows.len() as u64;
            let mut values = vec![Value::Null; table.row.columns.len()];
            for row in rows {
                for (&slot, value) in columns.iter().zip(row) {
                    values[slot] = value;
                }
                statement.insert(&table, &values)?;
            }
            Ok(QueryOutput::RowsAffected(count))
        }
        Plan::Mutate { table, input, mutation } => {
            mutate(&table, input.as_ref(), mutation, statement)
        }
        Plan::Schema(change) => {
            match change {
                SchemaChange::CreateTable { name, schema } => {
                    statement.create_table(&name, schema)?;
                }
                SchemaChange::CreateIndex { name, table, columns } => {
                    let columns = columns.iter().map(String::as_str).collect::<Vec<_>>();
                    statement.create_index(&name, &table, &columns)?;
                }
                SchemaChange::DropTable(name) => statement.drop_table(&name)?,
                SchemaChange::DropIndex(name) => statement.drop_index(&name)?,
            }
            Ok(QueryOutput::SchemaAffected)
        }
    }
}

fn select(query: Select, statement: &Statement<'_>) -> Result<QueryOutput> {
    let rows = match &query.source {
        Source::Empty => Vec::new(),
        Source::OneRow => select_rows(std::iter::once(Ok(Vec::new())), &query)?,
        Source::Scan { table, access } => match access {
            Access::Full => {
                let rows =
                    statement.table_scan(table, Default::default(), ScanDirection::Forward)?;
                select_rows(rows.map(values), &query)?
            }
            Access::Primary { range, direction } => {
                let rows = statement.table_scan(table, *range, scan_direction(direction))?;
                select_rows(rows.map(values), &query)?
            }
            Access::Secondary { index, range, direction, .. } => {
                let rows = statement.index_scan(table, index, range, scan_direction(direction))?;
                select_rows(rows.map(values), &query)?
            }
        },
    };
    Ok(QueryOutput::Rows { columns: query.columns, rows })
}

fn values(row: crate::relational::RelationalResult<Row>) -> Result<Vec<Value>> {
    Ok(row?.values)
}

fn select_rows(
    rows: impl Iterator<Item = Result<Vec<Value>>>,
    query: &Select,
) -> Result<Vec<Result<Vec<Value>>>> {
    let rows = filter(rows, query.predicate.as_ref(), Vec::as_slice);
    if query.sort.is_empty() {
        Ok(project_window(rows, query))
    } else {
        // A sort must consume its input, including errors, before returning
        // any rows. Projection errors, by contrast, stay in the output stream.
        let mut sorted = Vec::new();
        for row in rows {
            let row = row?;
            for term in &query.sort {
                term.column.read(&row)?;
            }
            sorted.push(row);
        }
        sorted.sort_unstable_by(|a, b| compare_rows(a, b, &query.sort));
        Ok(project_window(sorted.into_iter().map(Ok), query))
    }
}

fn compare_rows(a: &[Value], b: &[Value], terms: &[SortTerm]) -> Cmp {
    for term in terms {
        // Every sort slot was checked while buffering the input.
        let slot = term.column.slot;
        let order = sort_compare(&a[slot], &b[slot]);
        if order != Cmp::Equal {
            return match term.direction {
                Ordering::Ascending => order,
                Ordering::Descending => order.reverse(),
            };
        }
    }
    Cmp::Equal
}

fn project_window(
    rows: impl Iterator<Item = Result<Vec<Value>>>,
    query: &Select,
) -> Vec<Result<Vec<Value>>> {
    let mut rows = rows.map(|row| {
        let row = row?;
        match &query.projection {
            Some(expressions) => {
                expressions.iter().map(|expr| Ok(expr.eval(&row)?.into_owned())).collect()
            }
            None => Ok(row),
        }
    });
    // OFFSET must not hide a failure, even in a discarded row. Such a failure
    // consumes one offset slot and one slot of the output limit.
    let mut offset = query.offset;
    let rows = std::iter::from_fn(move || {
        while offset > 0 {
            offset -= 1;
            let row = rows.next()?;
            if row.is_err() {
                return Some(row);
            }
        }
        rows.next()
    });
    rows.take(query.limit.map_or(usize::MAX, |limit| limit as usize)).collect()
}

fn filter<'a, T: 'a>(
    rows: impl Iterator<Item = Result<T>> + 'a,
    predicate: Option<&'a Expr>,
    slots: impl Fn(&T) -> &[Value] + 'a,
) -> impl Iterator<Item = Result<T>> + 'a {
    rows.filter_map(move |row| {
        let Some(predicate) = predicate else { return Some(row) };
        let row = match row {
            Ok(row) => row,
            Err(error) => return Some(Err(error)),
        };
        match predicate.eval(slots(&row)) {
            Ok(value) => match value.as_ref() {
                Value::Boolean(true) => Some(Ok(row)),
                Value::Boolean(false) => None,
                _ => Some(Err(ExecutorError::NonBooleanPredicate { value: value.into_owned() })),
            },
            Err(error) => Some(Err(error)),
        }
    })
}

fn mutate(
    table: &TableSchema,
    input: Option<&TableFilter>,
    mutation: Mutation,
    statement: &Statement<'_>,
) -> Result<QueryOutput> {
    let Some(input) = input else { return Ok(QueryOutput::RowsAffected(0)) };
    let rows = statement.table_scan(table, input.range, ScanDirection::Forward)?;
    let rows =
        filter(rows.map(|row| row.map_err(ExecutorError::from)), input.predicate.as_ref(), |row| {
            &row.values
        });
    // Release the scan before writing. Retain row errors in scan order so a
    // later predicate failure does not mask an earlier mutation error.
    let count = match mutation {
        Mutation::Delete => {
            let keys = rows.map(|row| row.map(|row| row.key)).collect::<Vec<_>>();
            let count = keys.len();
            for key in keys {
                statement.delete(table, key?)?;
            }
            count
        }
        Mutation::Update(assignments) => {
            let rows = rows.collect::<Vec<_>>();
            let count = rows.len();
            let mut replacements = Vec::with_capacity(assignments.len());
            for row in rows {
                let Row { key, mut values } = row?;
                // Every assignment reads the original row, not the result of
                // an earlier assignment in this SET list.
                for assignment in &assignments {
                    let value = assignment.expression.eval(&values)?.into_owned();
                    let column = &assignment.column;
                    if column.slot >= values.len() {
                        return Err(ExecutorError::ColumnOrdinalOutOfBounds {
                            column: column.name.clone(),
                            ordinal: column.slot,
                            len: values.len(),
                        });
                    }
                    replacements.push(value);
                }
                for (assignment, value) in assignments.iter().zip(replacements.drain(..)) {
                    values[assignment.column.slot] = value;
                }
                statement.update(table, key, &values)?;
            }
            count
        }
    };
    Ok(QueryOutput::RowsAffected(count as u64))
}

fn scan_direction(direction: &Ordering) -> ScanDirection {
    match direction {
        Ordering::Ascending => ScanDirection::Forward,
        Ordering::Descending => ScanDirection::Reverse,
    }
}
