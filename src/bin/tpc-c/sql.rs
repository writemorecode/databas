use databas::query::QueryOutput;
use databas::relational::{Decimal, Value};
use databas::session::{Session, SessionOutput};

use super::{BenchError, Result};

pub fn execute(session: &mut Session<'_>, sql: &str, params: &[Value]) -> Result<()> {
    let output = session
        .execute_sql_with_params(sql, params)
        .map_err(|error| BenchError::new(format!("{error}\nSQL: {sql}")))?;
    if let SessionOutput::Statement(QueryOutput::Rows { rows, .. }) = output {
        for row in rows {
            row.map_err(|error| BenchError::new(format!("{error}\nSQL: {sql}")))?;
        }
    }
    Ok(())
}

pub fn money(cents: i64) -> Result<Value> {
    Decimal::new(cents, 2).map(Value::Decimal).map_err(|error| BenchError::new(error.to_string()))
}

/// Positional parameters keep even the loader on the ordinary SQL path.
pub fn insert_batch(
    session: &mut Session<'_>,
    table_and_columns: &str,
    width: usize,
    flat_values: &[Value],
) -> Result<()> {
    if flat_values.is_empty() {
        return Ok(());
    }
    if width == 0 || !flat_values.len().is_multiple_of(width) {
        return Err(BenchError::new(format!("invalid INSERT batch for {table_and_columns}")));
    }
    let row = format!("({}?)", "?,".repeat(width - 1));
    let mut statement = format!("INSERT INTO {table_and_columns} VALUES ");
    for i in 0..flat_values.len() / width {
        if i != 0 {
            statement.push(',');
        }
        statement.push_str(&row);
    }
    statement.push(';');
    execute(session, &statement, flat_values)
}
