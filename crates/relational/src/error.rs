//! Errors exposed by the database facade.

use std::collections::TryReserveError;
use thiserror::Error;

use crate::lock_manager::LockError;

mod corruption;

pub use crate::storage::error::{InternalError, InvariantViolation, LimitExceededError};
pub use corruption::{CorruptionComponent, CorruptionError, CorruptionKind};

/// Errors returned by relational operations.
#[derive(Debug, Error)]
pub enum RelationalError {
    #[error(transparent)]
    Storage(crate::storage::error::StorageError),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("corruption: {0}")]
    Corruption(#[source] CorruptionError),
    #[error("constraint violation: {0}")]
    Constraint(#[source] ConstraintError),
    #[error("invalid argument: {0}")]
    InvalidArgument(#[source] InvalidArgumentError),
    #[error("limit exceeded: {0}")]
    LimitExceeded(#[source] LimitExceededError),
    #[error("lock error: {0}")]
    Lock(#[from] LockError),
    #[error("internal error: {0}")]
    Internal(#[source] InternalError),
}

/// Result type returned by storage and relational operations.
pub type RelationalResult<T> = Result<T, RelationalError>;

/// Constraint violation caused by data or schema changes.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ConstraintError {
    #[error("duplicate key")]
    DuplicateKey,
    #[error("duplicate table name: {name}")]
    DuplicateTableName { name: String },
    #[error("duplicate index name: {name}")]
    DuplicateIndexName { name: String },
    #[error("column {column} does not accept NULL values")]
    NullValue { column: String },
    #[error("column {column} expects {expected:?}, got {actual}")]
    ColumnTypeMismatch { column: String, expected: crate::DataType, actual: &'static str },
    #[error("column {column}: {source}")]
    DecimalAssignment {
        column: String,
        #[source]
        source: crate::DecimalError,
    },
    #[error("column {column}: {source}")]
    TimestampAssignment {
        column: String,
        #[source]
        source: crate::TimestampError,
    },
    #[error("column {column} accepts at most {width} characters, got {length}")]
    CharLength { column: String, width: u16, length: usize },
    #[error("foreign key on {child} references missing row in {parent}")]
    ForeignKeyMissingParent { child: String, parent: String },
    #[error("foreign key on {child} still references {parent}")]
    ForeignKeyReferenced { child: String, parent: String },
    #[error("foreign key on {child} requires unique index {index}")]
    ForeignKeyRequiresIndex { child: String, index: String },
}

/// Invalid argument supplied to a storage or relational operation.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum InvalidArgumentError {
    #[error("cannot drop system table: {name}")]
    SystemTableDrop { name: String },
    #[error("cannot write to system table: {name}")]
    SystemTableWrite { name: String },
    #[error("cannot create an index on system table: {name}")]
    SystemTableIndex { name: String },
    #[error("schema does not match the catalog object: {name}")]
    SchemaMismatch { name: String },
    #[error("schema changes require a DDL statement")]
    DdlRequired,
    #[error("key not found")]
    KeyNotFound,
    #[error("row ID space exhausted on table {table}")]
    RowIdsExhausted { table: String },
    #[error("tables must declare at least one column")]
    EmptyTableColumns,
    #[error("table does not have a single INT primary key: {table}")]
    IntegerPrimaryKeyRequired { table: String },
    #[error("row locator does not belong to table {table}")]
    RowLocatorMismatch { table: String },
    #[error("catalog identifier space exhausted")]
    CatalogIdsExhausted,
    #[error("table not found: {name}")]
    TableNotFound { name: String },
    #[error("index not found: {name}")]
    IndexNotFound { name: String },
    #[error("column {column} not found in table {table}")]
    ColumnNotFound { table: String, column: String },
    #[error("index column list cannot be empty")]
    EmptyIndexColumns,
    #[error("scan bounds exceed the {arity} key columns of index {name}")]
    IndexRangeArity { name: String, arity: usize },
    #[error("scan bounds exceed the {arity} primary-key columns of table {table}")]
    PrimaryRangeArity { table: String, arity: usize },
    #[error("table {table} row has {values} values for {columns} columns")]
    TableRowValueCount { table: String, columns: usize, values: usize },
    #[error("invalid type {data_type:?} for column {column}")]
    InvalidColumnType { column: String, data_type: crate::DataType },
    #[error("invalid primary key for table {table}: {reason}")]
    InvalidPrimaryKey { table: String, reason: String },
    #[error("invalid foreign key for table {table}: {reason}")]
    InvalidForeignKey { table: String, reason: String },
    #[error("reserved system table name: {name}")]
    ReservedTableName { name: String },
    #[error("cannot update primary key column {column} on table {table}")]
    PrimaryKeyUpdate { table: String, column: String },
}

/// Allocation failure encountered while constructing or decoding a tuple.
#[derive(Debug, Error)]
pub enum TupleAllocationError {
    #[error("failed to allocate {value_count} tuple value slots: {source}")]
    Values {
        value_count: usize,
        #[source]
        source: TryReserveError,
    },
}

impl RelationalError {
    /// Whether the database must be taken out of service after this failure.
    pub fn is_fatal(&self) -> bool {
        match self {
            Self::Storage(error) => error.is_fatal(),
            Self::Io(_) | Self::Corruption(_) | Self::Internal(_) => true,
            Self::Lock(LockError::Poisoned | LockError::Invariant(_)) => true,
            _ => false,
        }
    }
}

impl From<crate::storage::error::StorageError> for RelationalError {
    fn from(error: crate::storage::error::StorageError) -> Self {
        use crate::storage::error::{InvalidArgumentError as A, StorageError as E};
        match error {
            E::Io(error) => Self::Io(error),
            E::Constraint(_) => Self::Constraint(ConstraintError::DuplicateKey),
            E::InvalidArgument(A::KeyNotFound) => {
                Self::InvalidArgument(InvalidArgumentError::KeyNotFound)
            }
            E::LimitExceeded(error) => Self::LimitExceeded(error),
            E::Internal(error) => Self::Internal(error),
            error => Self::Storage(error),
        }
    }
}
