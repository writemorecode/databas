//! Execute parsed SQL statements over a relational database.
//!
//! The crate binds names, chooses access paths, acquires the required locks,
//! and runs the statement. Callers own SQL parsing and transaction commands.

use databas_relational as relational;
use databas_sql_parser as sql_parser;

use relational::{ActiveTransaction, Database, Value};
use sql_parser::parser::stmt::Statement;

mod access;
mod bind;
mod error;
mod execute;
mod explain;
mod expression;
mod plan;

pub use error::{ExecutorError, PlannerError, QueryError};

/// The owned result of one SQL statement.
#[derive(Debug)]
pub enum QueryOutput {
    /// A description of the plan; its input statement was not executed.
    Explain(String),
    /// Materialized results, including the column names of an empty result.
    ///
    /// Each row can carry its own execution error. An operation that cannot
    /// begin producing rows (e.g. a failed sort) returns a [`QueryError`]
    /// instead. The result itself retains no storage pins or locks.
    Rows {
        columns: Vec<String>,
        rows: Vec<Result<Vec<Value>, ExecutorError>>,
    },
    RowsAffected(u64),
    SchemaAffected,
}

impl std::fmt::Display for QueryOutput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Explain(plan) => f.write_str(plan),
            Self::Rows { .. } => f.write_str("Query returned rows."),
            Self::RowsAffected(count) => write!(f, "{count} rows affected."),
            Self::SchemaAffected => f.write_str("Schema affected."),
        }
    }
}

/// Executes one statement in an implicit transaction that ends before return.
/// A failed mutation rolls back all its changes.
pub async fn execute(
    database: &Database,
    statement: &Statement<'_>,
) -> Result<QueryOutput, QueryError> {
    execute_with_params(database, statement, &[]).await
}

/// Executes one statement with typed values indexed by its parameter positions.
/// The SQL request owner is responsible for validating the complete parameter list.
pub async fn execute_with_params(
    database: &Database,
    statement: &Statement<'_>,
    params: &[Value],
) -> Result<QueryOutput, QueryError> {
    let plan = bind::compile(database, statement, params).await?;
    let mut transaction = database.begin(plan.mode()).await?;
    let result = async {
        let output = execute_plan(&mut transaction, plan).await?;
        transaction.commit().await?;
        Ok(output)
    }
    .await;
    if result.is_err() {
        transaction.close().await?;
    }
    result
}

/// Executes one statement inside an existing transaction. A failed mutation
/// rolls back to the statement savepoint. Locks are transaction-owned; an
/// admission failure can abort the transaction (see [`ActiveTransaction::statement`]).
pub async fn execute_in(
    transaction: &mut ActiveTransaction<'_>,
    statement: &Statement<'_>,
) -> Result<QueryOutput, QueryError> {
    execute_in_with_params(transaction, statement, &[]).await
}

/// Executes one statement with typed values inside an existing transaction.
/// The SQL request owner is responsible for validating the complete parameter list.
pub async fn execute_in_with_params(
    transaction: &mut ActiveTransaction<'_>,
    statement: &Statement<'_>,
    params: &[Value],
) -> Result<QueryOutput, QueryError> {
    let plan = bind::compile(transaction.database(), statement, params).await?;
    execute_plan(transaction, plan).await
}

async fn execute_plan(
    transaction: &mut ActiveTransaction<'_>,
    plan: plan::Plan,
) -> Result<QueryOutput, QueryError> {
    if let Some((table, mutation)) = plan.mutation_access() {
        transaction
            .mutation_statement(table, mutation, async |access| {
                Ok(execute::run(plan, access).await?)
            })
            .await
    } else {
        transaction
            .statement(plan.mode(), &plan.access(), async |access| {
                Ok(execute::run(plan, access).await?)
            })
            .await
    }
}
