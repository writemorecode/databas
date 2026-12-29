use std::time::{SystemTime, UNIX_EPOCH};

use databas::error::DatabaseError;
use databas::query::{ExecutorError, QueryOutput};
use databas::relational::error::RelationalError;
use databas::relational::{Decimal, LockError, Timestamp, Value};
use databas::session::{Session, SessionError, SessionOutput};

use super::{BenchError, ErrorKind, Outcome, Result};

fn error_at(error: &DatabaseError<'_>, sql: &str) -> BenchError {
    let kind = match error {
        DatabaseError::Storage(RelationalError::Lock(LockError::Deadlock { .. }))
        | DatabaseError::Executor(ExecutorError::Storage(RelationalError::Lock(
            LockError::Deadlock { .. },
        ))) => ErrorKind::Deadlock,
        DatabaseError::Session(SessionError::NoActiveTransaction) => ErrorKind::Inactive,
        _ => ErrorKind::Other,
    };
    BenchError { kind, message: format!("{error}\nSQL: {sql}") }
}

fn issue(session: &mut Session<'_>, sql: &str, params: &[Value]) -> Result<SessionOutput> {
    futures::executor::block_on(session.execute_sql_with_params(sql, params))
        .map_err(|error| error_at(&error, sql))
}

pub fn execute(session: &mut Session<'_>, sql: &str, params: &[Value]) -> Result<()> {
    if let SessionOutput::Statement(QueryOutput::Rows { rows, .. }) = issue(session, sql, params)? {
        for row in rows {
            row.map_err(|error| error_at(&DatabaseError::Executor(error), sql))?;
        }
    }
    Ok(())
}

pub fn rows(session: &mut Session<'_>, sql: &str, params: &[Value]) -> Result<Vec<Vec<Value>>> {
    let SessionOutput::Statement(QueryOutput::Rows { rows, .. }) = issue(session, sql, params)?
    else {
        return Err(BenchError::new(format!("expected rows from {sql}")));
    };
    rows.into_iter()
        .map(|row| row.map_err(|error| error_at(&DatabaseError::Executor(error), sql)))
        .collect()
}

pub fn transaction(
    session: &mut Session<'_>,
    work: impl FnOnce(&mut Session<'_>) -> Result<Outcome>,
) -> Result<Outcome> {
    execute(session, "BEGIN;", &[])?;
    let result = work(session).and_then(|outcome| {
        let command =
            if matches!(outcome, Outcome::ExpectedRollback) { "ROLLBACK;" } else { "COMMIT;" };
        execute(session, command, &[])?;
        Ok(outcome)
    });
    if result.is_err()
        && let Err(cleanup) = execute(session, "ROLLBACK;", &[])
        && cleanup.kind != ErrorKind::Inactive
    {
        return Err(BenchError::new(format!("failed to clean up aborted transaction: {cleanup}")));
    }
    result
}

pub fn now() -> Result<Value> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|error| BenchError::new(error.to_string()))?;
    let seconds =
        i64::try_from(elapsed.as_secs()).map_err(|error| BenchError::new(error.to_string()))?;
    Timestamp::from_unix_seconds(seconds)
        .map(Value::Timestamp)
        .map_err(|error| BenchError::new(error.to_string()))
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
