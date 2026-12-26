use std::collections::BTreeMap;
use std::path::Path;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use databas::error::DatabaseError;
use databas::query::QueryOutput;
use databas::relational::{Database, LockError, RelationalError, Value};
use databas::session::{QueryExecutor, Session, SessionOutput};
use similar::TextDiff;

use crate::fixture::{Action, Case, Expected, SqlResult};

const TIMEOUT: Duration = Duration::from_secs(10);

fn await_lock(
    is_waiting_for_lock: impl Fn(thread::ThreadId) -> Result<bool, RelationalError>,
    worker: &thread::ScopedJoinHandle<'_, ()>,
) -> Result<bool, String> {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if is_waiting_for_lock(worker.thread().id()).map_err(|e| e.to_string())? {
            return Ok(true);
        }
        if worker.is_finished() {
            return Ok(false);
        }
        if Instant::now() >= deadline {
            return Err("timed out waiting for a lock request".into());
        }
        thread::sleep(Duration::from_millis(1));
    }
}

pub fn run(path: &Path, case: &Case<'_>, disk: bool) -> Result<(), String> {
    let dir;
    let database = if disk {
        dir = tempfile::tempdir()
            .map_err(|error| format!("creating temporary directory: {error}"))?;
        futures::executor::block_on(Database::create(dir.path().join("query.db")))
    } else {
        futures::executor::block_on(Database::in_memory())
    }
    .map_err(|error| format!("creating database: {error}"))?;
    run_steps(
        path,
        case,
        || Session::new(&database),
        || database.stop(),
        |id| database.is_waiting_for_lock(id),
    )
}

fn run_steps<E: QueryExecutor + Send>(
    path: &Path,
    case: &Case<'_>,
    connect: impl Fn() -> E,
    stop: impl Fn() -> Result<(), RelationalError>,
    is_waiting_for_lock: impl Fn(thread::ThreadId) -> Result<bool, RelationalError>,
) -> Result<(), String> {
    let mut sessions = BTreeMap::new();
    let mut saved = BTreeMap::new();

    // Even an ordinary statement can hang if a regression locks too much.
    let concurrent = case
        .steps
        .iter()
        .any(|step| matches!(step.action, Action::Sql { session, .. } if session != "main"));
    let mut result = thread::scope(|scope| {
        let mut pending = BTreeMap::new();
        let result = case.steps.iter().try_for_each(|step| {
            let mut run = || match &step.action {
                Action::Sql { session: name, sql, params, result } => {
                    let mut session = sessions.remove(name).unwrap_or_else(&connect);
                    let execute = move || {
                        let output = futures::executor::block_on(
                            session.execute(sql, params.as_deref().unwrap_or_default()),
                        );
                        (session, output)
                    };
                    let (session, output) = if concurrent || matches!(result, SqlResult::Wait) {
                        let (send, receive) = mpsc::channel();
                        let worker = scope.spawn(move || {
                            let _ = send.send(execute());
                        });
                        if matches!(result, SqlResult::Wait)
                            && await_lock(&is_waiting_for_lock, &worker)
                                .map_err(|e| format!("{name}: {sql}\n{e}"))?
                        {
                            pending.insert(*name, receive);
                            return Ok(());
                        }
                        receive.recv_timeout(TIMEOUT).map_err(|e| format!("{name}: {sql}\n{e}"))?
                    } else {
                        execute()
                    };
                    sessions.insert(*name, session);
                    match result {
                        SqlResult::Wait => {
                            let actual = output.as_ref().map_or_else(render_error, render_output);
                            Err(format!("expected {name} to wait, got {actual}"))
                        }
                        SqlResult::Expect(expected) => compare(expected, output.as_ref()),
                        SqlResult::Save(name) => output
                            .map(|output| {
                                saved.insert(*name, output);
                            })
                            .map_err(|error| {
                                format!("saving result {name}: {}", render_error(&error))
                            }),
                    }
                    .map_err(|error| match params {
                        Some(params) => {
                            let values =
                                params.iter().map(render_value).collect::<Vec<_>>().join(", ");
                            format!("{sql}\nparams: [{values}]\n{error}")
                        }
                        None => format!("{sql}\n{error}"),
                    })
                }
                Action::Resume { session: name, expected } => {
                    let (session, output) = pending
                        .remove(name)
                        .ok_or_else(|| format!("no pending SQL for {name}"))?
                        .recv_timeout(TIMEOUT)
                        .map_err(|e| format!("resuming {name}: {e}"))?;
                    sessions.insert(*name, session);
                    compare(expected, output.as_ref())
                }
                Action::Check { name, expected } => saved
                    .remove(name)
                    .ok_or_else(|| format!("no saved result named {name}"))
                    .and_then(|output| compare(expected, Ok(&output))),
                Action::Stop => stop().map_err(|error| error.to_string()),
            };
            run().map_err(|error| format!("{}:{}\n{error}", path.display(), step.line))
        });
        if result.is_err() {
            // Wake blocked workers before the scope joins them.
            let _ = stop();
        }
        result
    });

    for (name, session) in sessions {
        let closed = futures::executor::block_on(session.close())
            .map_err(|error| format!("closing session {name}: {error}"));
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
        DatabaseError::Storage(RelationalError::Lock(LockError::Deadlock { .. })) => {
            return "transaction error\ndeadlock detected".to_owned();
        }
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
