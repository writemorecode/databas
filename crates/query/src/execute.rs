//! Execute a compiled statement within its relational savepoint and lock scope.

use futures::{Stream, StreamExt, future, stream};
use std::cmp::Ordering as Cmp;

use crate::expression::{Expr, sort_compare};
use crate::plan::{Access, Mutation, MutationInput, Plan, SchemaChange, Select, SortTerm, Source};
use crate::relational::{Row, Statement, TableSchema, Value};
use crate::sql_parser::parser::stmt::select::Ordering;
use crate::{ExecutorError, QueryOutput};

mod aggregate;
mod join;
mod key;
mod scan;

type Result<T> = std::result::Result<T, ExecutorError>;

pub async fn run(plan: Plan, statement: &mut Statement<'_>) -> Result<QueryOutput> {
    match plan {
        Plan::Select(query) => select(query, statement).await,
        Plan::Explain(text) => Ok(QueryOutput::Explain(text)),
        Plan::Insert { table, columns, rows } => {
            let count = rows.len() as u64;
            let mut values = vec![Value::Null; table.row.columns.len()];
            for row in rows {
                for (&slot, value) in columns.iter().zip(row) {
                    values[slot] = value;
                }
                statement.insert(&table, &values).await?;
            }
            Ok(QueryOutput::RowsAffected(count))
        }
        Plan::Mutate { table, input, mutation } => {
            mutate(&table, input.as_ref(), mutation, statement).await
        }
        Plan::Schema(change) => {
            match change {
                SchemaChange::CreateTable { name, schema, primary_key, foreign_keys } => {
                    let columns = primary_key
                        .as_ref()
                        .map(|columns| columns.iter().map(String::as_str).collect::<Vec<_>>());
                    statement
                        .create_table_with_keys(&name, schema, columns.as_deref(), &foreign_keys)
                        .await?;
                }
                SchemaChange::CreateIndex { name, table, columns, unique } => {
                    let columns = columns.iter().map(String::as_str).collect::<Vec<_>>();
                    if unique {
                        statement.create_unique_index(&name, &table, &columns).await?;
                    } else {
                        statement.create_index(&name, &table, &columns).await?;
                    }
                }
                SchemaChange::DropTable(name) => statement.drop_table(&name).await?,
                SchemaChange::DropIndex(name) => statement.drop_index(&name).await?,
            }
            Ok(QueryOutput::SchemaAffected)
        }
    }
}

async fn select(query: Select, statement: &Statement<'_>) -> Result<QueryOutput> {
    let rows = match &query.source {
        Source::Empty => select_rows(stream::empty(), &query).await?,
        Source::OneRow => select_rows(stream::iter([Ok(Vec::new())]), &query).await?,
        Source::From { table, access, joins } => {
            let rows =
                scan::open_access(statement, table, access).await?.map(|row| Ok(row?.values));
            if joins.is_empty() {
                select_rows(rows, &query).await?
            } else {
                select_rows(join::apply(statement, rows, joins), &query).await?
            }
        }
    };
    Ok(QueryOutput::Rows { columns: query.columns, rows })
}

async fn select_rows(
    rows: impl Stream<Item = Result<Vec<Value>>>,
    query: &Select,
) -> Result<Vec<Result<Vec<Value>>>> {
    let rows = filter(rows, query.predicate.as_ref(), Vec::as_slice);
    if let Some(aggregation) = &query.aggregation {
        let rows = aggregate::apply(rows, aggregation).await?;
        order_project(stream::iter(rows.into_iter().map(Ok)), query).await
    } else {
        order_project(rows, query).await
    }
}

async fn order_project(
    rows: impl Stream<Item = Result<Vec<Value>>>,
    query: &Select,
) -> Result<Vec<Result<Vec<Value>>>> {
    if query.sort.is_empty() {
        Ok(project_window(rows, query).await)
    } else {
        // A sort must consume its input, including errors, before returning
        // any rows. Projection errors, by contrast, stay in the output stream.
        let mut sorted = Vec::new();
        futures::pin_mut!(rows);
        while let Some(row) = rows.next().await {
            let row = row?;
            for term in &query.sort {
                term.column.read(&row)?;
            }
            sorted.push(row);
        }
        sorted.sort_unstable_by(|a, b| compare_rows(a, b, &query.sort));
        Ok(project_window(stream::iter(sorted.into_iter().map(Ok)), query).await)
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

async fn project_window(
    rows: impl Stream<Item = Result<Vec<Value>>>,
    query: &Select,
) -> Vec<Result<Vec<Value>>> {
    let mut seen = std::collections::BTreeSet::new();
    let mut offset = query.offset;
    let limit = query.limit.map_or(usize::MAX, |limit| limit as usize);
    let mut output = Vec::new();
    futures::pin_mut!(rows);
    while output.len() < limit {
        let Some(row) = rows.next().await else { break };
        let row = row.and_then(|row| match &query.projection {
            Some(expressions) => {
                expressions.iter().map(|expr| Ok(expr.eval(&row)?.into_owned())).collect()
            }
            None => Ok(row),
        });
        if query.distinct
            && let Ok(row) = &row
            && !seen.insert(key::Key(row.clone()))
        {
            continue;
        }
        // OFFSET discards values, not errors. A skipped error also uses a limit slot.
        if offset > 0 {
            offset -= 1;
            if row.is_ok() {
                continue;
            }
        }
        output.push(row);
    }
    output
}

fn filter<'a, T: 'a>(
    rows: impl Stream<Item = Result<T>> + 'a,
    predicate: Option<&'a Expr>,
    slots: impl Fn(&T) -> &[Value] + 'a,
) -> impl Stream<Item = Result<T>> + 'a {
    rows.map(move |row| {
        let Some(predicate) = predicate else { return Some(row) };
        let row = match row {
            Ok(row) => row,
            Err(error) => return Some(Err(error)),
        };
        match predicate.eval(slots(&row)) {
            Ok(value) => match value.as_ref() {
                Value::Boolean(true) => Some(Ok(row)),
                Value::Boolean(false) | Value::Null => None,
                _ => Some(Err(ExecutorError::NonBooleanPredicate { value: value.into_owned() })),
            },
            Err(error) => Some(Err(error)),
        }
    })
    .filter_map(future::ready)
}

async fn mutate(
    table: &TableSchema,
    input: Option<&MutationInput>,
    mutation: Mutation,
    statement: &Statement<'_>,
) -> Result<QueryOutput> {
    let Some(input) = input else { return Ok(QueryOutput::RowsAffected(0)) };
    let mut candidates =
        scan::open_access(statement, table, &input.access).await?.collect::<Vec<_>>().await;
    if matches!(input.access, Access::Secondary { .. }) {
        candidates.sort_unstable_by(|a, b| match (a, b) {
            (Ok(a), Ok(b)) => a.locator.cmp(&b.locator),
            (Ok(_), Err(_)) => Cmp::Less,
            (Err(_), Ok(_)) => Cmp::Greater,
            (Err(_), Err(_)) => Cmp::Equal,
        });
    }
    let rows = filter(stream::iter(candidates), input.predicate.as_ref(), |row| &row.values);
    // Release the scan before writing. Retain row errors in primary-key order
    // so a later predicate failure does not mask an earlier mutation error.
    let count = match mutation {
        Mutation::Delete => {
            let locators = rows.map(|row| row.map(|row| row.locator)).collect::<Vec<_>>().await;
            let count = locators.len();
            for locator in locators {
                statement.delete_row(table, &locator?).await?;
            }
            count
        }
        Mutation::Update(assignments) => {
            let rows = rows.collect::<Vec<_>>().await;
            let count = rows.len();
            let mut replacements = Vec::with_capacity(assignments.len());
            for row in rows {
                let Row { locator, values } = row?;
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
                    replacements.push((column.slot, value));
                }
                statement.update_row_columns(table, &locator, &replacements).await?;
                replacements.clear();
            }
            count
        }
    };
    Ok(QueryOutput::RowsAffected(count as u64))
}
