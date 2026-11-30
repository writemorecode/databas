//! SQL session execution and transaction policy.
//!
//! A session is the top-level SQL execution context for one database handle. It
//! dispatches parsed SQL items, keeps explicit transaction state, and preserves
//! the implicit transaction behavior for standalone statements. Read scans use
//! shared table locks; mutations acquire or upgrade to exclusive locks before
//! execution. All locks remain transaction-owned until commit or rollback.

use thiserror::Error;

use crate::error::DatabaseError;
use crate::query::{self, QueryOutput};
use crate::relational::{ActiveTransaction, Database, RelationalError, StatementTransactionMode};
use crate::sql_parser::error::{SQLError, SQLErrorKind};
use crate::sql_parser::parser::stmt::Statement;
use crate::sql_parser::parser::{Command, Parser, SqlItem};

/// Errors raised by session-level transaction control.
#[derive(Debug, Error)]
pub enum SessionError {
    /// `BEGIN` was executed while the session already had an explicit
    /// transaction open.
    #[error("transaction {txn_id} is already active")]
    TransactionAlreadyActive { txn_id: u64 },
    /// `COMMIT` or `ROLLBACK` was executed without an explicit transaction.
    #[error("no active transaction")]
    NoActiveTransaction,
}

/// The result of the last SQL item in a request.
#[derive(Debug)]
pub enum SessionOutput {
    Statement(QueryOutput),
    CommandOk,
}

impl std::fmt::Display for SessionOutput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Statement(output) => output.fmt(f),
            Self::CommandOk => f.write_str("Command executed."),
        }
    }
}

/// SQL execution context for a single database handle.
pub struct Session<'db> {
    database: &'db Database,
    active_txn: Option<ActiveTransaction<'db>>,
}

impl<'db> Session<'db> {
    /// Creates a new session over `database`.
    pub fn new(database: &'db Database) -> Self {
        Self { database, active_txn: None }
    }

    /// Closes this session, rolling back any open explicit transaction.
    ///
    /// Unlike the best-effort `Drop` fallback, this reports cleanup failures.
    /// A failed rollback is not silently retried during destruction.
    ///
    /// # Errors
    ///
    /// Returns a storage error if rollback cannot complete. Server callers
    /// must treat a failed cleanup as fatal rather than reuse the database.
    pub fn close(mut self) -> Result<(), RelationalError> {
        if let Some(transaction) = self.active_txn.take() {
            transaction.close()?;
        }
        Ok(())
    }

    /// Whether this session has an explicit transaction open.
    pub(crate) fn has_active_transaction(&self) -> bool {
        self.active_txn.is_some()
    }

    /// Parses and executes all SQL items in order, returning the final result.
    /// Earlier row results are drained so their errors are not silently lost.
    pub fn execute_sql<'sql>(
        &mut self,
        sql: &'sql str,
    ) -> Result<SessionOutput, DatabaseError<'sql>> {
        // Parse the whole request before executing any item, so malformed trailing
        // SQL cannot leave a partially executed transaction behind.
        let items = Parser::new(sql).collect::<Result<Vec<_>, _>>()?;
        let mut items = items.into_iter();
        let Some(first) = items.next() else {
            return Err(SQLError::new(SQLErrorKind::UnexpectedEnd, sql.len()).into());
        };

        let mut output = self.execute_item(first)?;
        for item in items {
            if let SessionOutput::Statement(QueryOutput::Rows { rows, .. }) = output {
                for row in rows {
                    row?;
                }
            }
            output = self.execute_item(item)?;
        }
        Ok(output)
    }

    /// Executes one parsed SQL item.
    fn execute_item<'sql>(
        &mut self,
        item: SqlItem<'sql>,
    ) -> Result<SessionOutput, DatabaseError<'sql>> {
        match item {
            SqlItem::Statement(statement) => {
                self.execute_statement(&statement).map(SessionOutput::Statement)
            }
            SqlItem::Command(command) => self.execute_command(command),
        }
    }

    fn execute_statement<'sql>(
        &mut self,
        statement: &Statement<'sql>,
    ) -> Result<QueryOutput, DatabaseError<'sql>> {
        let output = if let Some(transaction) = self.active_txn.as_mut() {
            let result = query::execute_in(transaction, statement);
            if !transaction.is_active() {
                self.active_txn = None;
            }
            result
        } else {
            query::execute(self.database, statement)
        };
        Ok(output?)
    }

    fn execute_command<'sql>(
        &mut self,
        command: Command,
    ) -> Result<SessionOutput, DatabaseError<'sql>> {
        match command {
            Command::Begin => self.begin_transaction()?,
            Command::Commit => self.commit_transaction()?,
            Command::Rollback => self.rollback_transaction()?,
        }
        Ok(SessionOutput::CommandOk)
    }

    fn begin_transaction(&mut self) -> Result<(), DatabaseError<'static>> {
        if let Some(transaction) = &self.active_txn {
            return Err(SessionError::TransactionAlreadyActive { txn_id: transaction.id() }.into());
        }
        self.active_txn = Some(self.database.begin(StatementTransactionMode::Ordinary)?);
        Ok(())
    }
    fn commit_transaction(&mut self) -> Result<(), DatabaseError<'static>> {
        let transaction = self.active_txn.as_mut().ok_or(SessionError::NoActiveTransaction)?;
        let result = transaction.commit();
        if !transaction.is_active() {
            self.active_txn = None;
        }
        Ok(result?)
    }
    fn rollback_transaction(&mut self) -> Result<(), DatabaseError<'static>> {
        let transaction = self.active_txn.as_mut().ok_or(SessionError::NoActiveTransaction)?;
        let result = transaction.rollback();
        if !transaction.is_active() {
            self.active_txn = None;
        }
        Ok(result?)
    }
}
