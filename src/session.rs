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
use crate::relational::{
    ActiveTransaction, Database, RelationalError, StatementTransactionMode, Value,
};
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

/// A mismatch between SQL placeholders and the request's parameter list.
#[derive(Debug, Error)]
pub enum ParameterError {
    #[error("expected {expected} parameter values, got {actual}")]
    CountMismatch { expected: usize, actual: usize },
    #[error("parameter positions must be contiguous: ${index} is not referenced")]
    MissingPosition { index: usize },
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

/// A stateful SQL connection. Requests share transaction state until closed.
#[allow(async_fn_in_trait)]
pub trait QueryExecutor {
    /// Executes a request with positional parameters (empty for plain SQL).
    async fn execute<'sql>(
        &mut self,
        sql: &'sql str,
        params: &[Value],
    ) -> Result<SessionOutput, DatabaseError<'sql>>;

    /// Rolls back any remaining explicit transaction and reports cleanup errors.
    async fn close(self) -> Result<(), RelationalError>;
}

// Disk and memory databases share the same SQL and transaction semantics.
impl QueryExecutor for Session<'_> {
    async fn execute<'sql>(
        &mut self,
        sql: &'sql str,
        params: &[Value],
    ) -> Result<SessionOutput, DatabaseError<'sql>> {
        self.execute_sql_with_params(sql, params).await
    }

    async fn close(self) -> Result<(), RelationalError> {
        Session::close(self).await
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
    /// Await this before dropping a session with an active transaction.
    /// A failed rollback is not silently retried during destruction.
    ///
    /// # Errors
    ///
    /// Returns a storage error if rollback cannot complete. Server callers
    /// must treat a failed cleanup as fatal rather than reuse the database.
    pub async fn close(mut self) -> Result<(), RelationalError> {
        if let Some(transaction) = self.active_txn.take() {
            transaction.close().await?;
        }
        Ok(())
    }

    /// Whether this session has an explicit transaction open.
    pub(crate) fn has_active_transaction(&self) -> bool {
        self.active_txn.is_some()
    }

    /// Parses and executes all SQL items in order, returning the final result.
    /// Earlier row results are drained so their errors are not silently lost.
    pub async fn execute_sql<'sql>(
        &mut self,
        sql: &'sql str,
    ) -> Result<SessionOutput, DatabaseError<'sql>> {
        self.execute_sql_with_params(sql, &[]).await
    }

    /// Executes SQL with typed values for positional placeholders in expressions.
    ///
    /// `$1` refers to `params[0]` and can be repeated or used out of order.
    /// Each `?` takes the next position after the highest one seen so far.
    /// Positions are shared by all statements in the request, without gaps.
    /// The entire request is parsed and its parameter shape checked before any
    /// item runs. Other errors retain the ordinary statement transaction policy.
    pub async fn execute_sql_with_params<'sql>(
        &mut self,
        sql: &'sql str,
        params: &[Value],
    ) -> Result<SessionOutput, DatabaseError<'sql>> {
        let mut parser = Parser::new(sql);
        let items = parser.by_ref().collect::<Result<Vec<_>, _>>()?;
        let mut items = items.into_iter();
        let Some(first) = items.next() else {
            return Err(SQLError::new(SQLErrorKind::UnexpectedEnd, sql.len()).into());
        };

        if let Some(index) = parser.first_missing_parameter() {
            return Err(ParameterError::MissingPosition { index }.into());
        }
        let expected = parser.parameter_count();
        if params.len() != expected {
            return Err(ParameterError::CountMismatch { expected, actual: params.len() }.into());
        }

        let mut output = self.execute_item(first, params).await?;
        for item in items {
            if let SessionOutput::Statement(QueryOutput::Rows { rows, .. }) = output {
                for row in rows {
                    row?;
                }
            }
            output = self.execute_item(item, params).await?;
        }
        Ok(output)
    }

    /// Executes one parsed SQL item.
    async fn execute_item<'sql>(
        &mut self,
        item: SqlItem<'sql>,
        params: &[Value],
    ) -> Result<SessionOutput, DatabaseError<'sql>> {
        match item {
            SqlItem::Statement(statement) => {
                self.execute_statement(&statement, params).await.map(SessionOutput::Statement)
            }
            SqlItem::Command(command) => self.execute_command(command).await,
        }
    }

    async fn execute_statement<'sql>(
        &mut self,
        statement: &Statement<'sql>,
        params: &[Value],
    ) -> Result<QueryOutput, DatabaseError<'sql>> {
        let output = if let Some(transaction) = self.active_txn.as_mut() {
            let result = query::execute_in_with_params(transaction, statement, params).await;
            if !transaction.is_active() {
                self.active_txn = None;
            }
            result
        } else {
            query::execute_with_params(self.database, statement, params).await
        };
        Ok(output?)
    }

    async fn execute_command<'sql>(
        &mut self,
        command: Command,
    ) -> Result<SessionOutput, DatabaseError<'sql>> {
        match command {
            Command::Begin => self.begin_transaction().await?,
            Command::Commit => self.commit_transaction().await?,
            Command::Rollback => self.rollback_transaction().await?,
        }
        Ok(SessionOutput::CommandOk)
    }

    async fn begin_transaction(&mut self) -> Result<(), DatabaseError<'static>> {
        if let Some(transaction) = &self.active_txn {
            return Err(SessionError::TransactionAlreadyActive { txn_id: transaction.id() }.into());
        }
        self.active_txn = Some(self.database.begin(StatementTransactionMode::Ordinary).await?);
        Ok(())
    }
    async fn commit_transaction(&mut self) -> Result<(), DatabaseError<'static>> {
        let transaction = self.active_txn.as_mut().ok_or(SessionError::NoActiveTransaction)?;
        let result = transaction.commit().await;
        if !transaction.is_active() {
            self.active_txn = None;
        }
        Ok(result?)
    }
    async fn rollback_transaction(&mut self) -> Result<(), DatabaseError<'static>> {
        let transaction = self.active_txn.as_mut().ok_or(SessionError::NoActiveTransaction)?;
        let result = transaction.rollback().await;
        if !transaction.is_active() {
            self.active_txn = None;
        }
        Ok(result?)
    }
}
