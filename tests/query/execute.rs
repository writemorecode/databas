use std::collections::BTreeMap;
use std::path::Path;

use databas::error::DatabaseError;
use databas::query::QueryOutput;
use databas::relational::{Database, LockError, RelationalError, Value};
use databas::session::{Session, SessionOutput};
use similar::TextDiff;

use crate::fixture::{Action, Case, Expected, SqlResult};

pub fn run(path: &Path, case: &Case<'_>) -> Result<(), String> {
    let dir =
        tempfile::tempdir().map_err(|error| format!("creating temporary directory: {error}"))?;
    let database = Database::create(dir.path().join("query.db"))
        .map_err(|error| format!("creating temporary database: {error}"))?;
    let mut sessions = BTreeMap::new();
    let mut saved = BTreeMap::new();

    let mut result = case.steps.iter().try_for_each(|step| {
        let result = match &step.action {
            Action::Sql { session, sql, params, result } => {
                let session = sessions.entry(*session).or_insert_with(|| Session::new(&database));
                let output = match params {
                    Some(params) => session.execute_sql_with_params(sql, params),
                    None => session.execute_sql(sql),
                };
                match result {
                    SqlResult::Expect(expected) => compare(expected, output.as_ref()),
                    SqlResult::Save(name) => output
                        .map(|output| {
                            saved.insert(*name, output);
                        })
                        .map_err(|error| format!("saving result {name}: {}", render_error(&error))),
                }
                .map_err(|error| match params {
                    Some(params) => {
                        let values = params.iter().map(render_value).collect::<Vec<_>>().join(", ");
                        format!("{sql}\nparams: [{values}]\n{error}")
                    }
                    None => format!("{sql}\n{error}"),
                })
            }
            Action::Check { name, expected } => saved
                .remove(name)
                .ok_or_else(|| format!("no saved result named {name}"))
                .and_then(|output| compare(expected, Ok(&output))),
            Action::Stop => database.stop().map_err(|error| error.to_string()),
        };
        result.map_err(|error| format!("{}:{}\n{error}", path.display(), step.line))
    });

    for (name, session) in sessions {
        let closed = session.close().map_err(|error| format!("closing session {name}: {error}"));
        result = result.and(closed);
    }
    result
}

fn compare(
    expected: &Expected,
    output: Result<&SessionOutput, &DatabaseError<'_>>,
) -> Result<(), String> {
    let expected = match expected {
        Expected::Success if successful(output) => return Ok(()),
        Expected::Success => "ok",
        Expected::Exact(text) => text,
    };
    let actual = match output {
        Ok(output) => render_output(output),
        Err(error) => render_error(error),
    };
    if expected == actual {
        return Ok(());
    }

    let expected = format!("{expected}\n");
    let actual = format!("{actual}\n");
    let diff = TextDiff::from_lines(&expected, &actual)
        .unified_diff()
        .header("expected", "actual")
        .to_string();
    Err(diff)
}

fn successful(output: Result<&SessionOutput, &DatabaseError<'_>>) -> bool {
    match output {
        Ok(SessionOutput::Statement(QueryOutput::Rows { rows, .. })) => {
            rows.iter().all(Result::is_ok)
        }
        other => other.is_ok(),
    }
}

fn render_output(output: &SessionOutput) -> String {
    match output {
        SessionOutput::CommandOk => "command".to_owned(),
        SessionOutput::Statement(QueryOutput::SchemaAffected) => "schema".to_owned(),
        SessionOutput::Statement(QueryOutput::RowsAffected(count)) => format!("affected {count}"),
        SessionOutput::Statement(QueryOutput::Explain(plan)) => {
            format!("plan\n{}", plan.trim_end_matches('\n'))
        }
        SessionOutput::Statement(QueryOutput::Rows { columns, rows }) => {
            let mut lines = vec!["rows".to_owned(), format!("{columns:?}")];
            lines.extend(rows.iter().map(|row| match row {
                Ok(values) => {
                    let values = values.iter().map(render_value).collect::<Vec<_>>().join(", ");
                    format!("[{values}]")
                }
                Err(error) => format!("error: {error}"),
            }));
            lines.join("\n")
        }
    }
}

fn render_value(value: &Value) -> String {
    match value {
        Value::Null => "null".to_owned(),
        Value::String(value) => format!("{value:?}"),
        Value::Boolean(value) => value.to_string(),
        Value::Integer(value) => value.to_string(),
        Value::Float(value) => format!("{value:?}"),
        Value::UnsignedInteger(value) => format!("{value}u"),
        Value::Decimal(value) => format!("{value}d"),
        Value::Timestamp(value) => format!("TIMESTAMP '{value}'"),
        Value::Char(value) => format!("CHAR {value:?}"),
    }
}

fn render_error(error: &DatabaseError<'_>) -> String {
    let kind = match error {
        DatabaseError::Parser(_) => "parse error",
        DatabaseError::Planner(_) => "planning error",
        DatabaseError::Executor(_) => "execution error",
        DatabaseError::Storage(RelationalError::Lock(LockError::Canceled { .. })) => {
            return "transaction error\nlock request was canceled".to_owned();
        }
        DatabaseError::Storage(RelationalError::Lock(LockError::DdlBusy { .. })) => {
            return "transaction error\nDDL cannot run while another transaction is active"
                .to_owned();
        }
        DatabaseError::Storage(_) => "transaction error",
        DatabaseError::Session(_) => "session error",
        DatabaseError::Parameters(_) => "parameter error",
        DatabaseError::Io(_) => "io error",
    };
    format!("{kind}\n{error}")
}
