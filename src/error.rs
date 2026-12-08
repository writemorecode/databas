use std::io;

use thiserror::Error;

use crate::query::{ExecutorError, PlannerError, QueryError};
use crate::relational::error::RelationalError;
use crate::session::{ParameterError, SessionError};
use crate::sql_parser::error::SQLError;

#[derive(Debug, Error)]
pub enum DatabaseError<'a> {
    #[error("{0}")]
    Parser(SQLError<'a>),
    #[error(transparent)]
    Storage(#[from] RelationalError),
    #[error(transparent)]
    Planner(#[from] PlannerError),
    #[error(transparent)]
    Executor(#[from] ExecutorError),
    #[error(transparent)]
    Session(#[from] SessionError),
    #[error(transparent)]
    Parameters(#[from] ParameterError),
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl From<QueryError> for DatabaseError<'_> {
    fn from(error: QueryError) -> Self {
        match error {
            QueryError::Planning(error) => Self::Planner(error),
            QueryError::Execution(error) => Self::Executor(error),
            QueryError::Transaction(error) => Self::Storage(error),
        }
    }
}

impl<'a> From<SQLError<'a>> for DatabaseError<'a> {
    fn from(error: SQLError<'a>) -> Self {
        Self::Parser(error)
    }
}
