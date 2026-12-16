//! SQL-independent catalog and transactional access to tables and indexes.
//!
//! Use [`Database::transact`] for one atomic statement or [`Database::begin`]
//! to group multiple statements. [`Statement`] returns decoded, owned rows;
//! encoded tuples, storage cursors, and lock queues are implementation details.
//!
//! ```no_run
//! use databas_relational::{
//!     ColumnSchema, DataType, Database, LockMode, RelationalError, ScanDirection,
//!     StatementTransactionMode as Mode, TupleSchema, Value,
//! };
//!
//! let db = Database::open_or_create("example.db")?;
//! let table = db.transact(Mode::Ddl, &[], |s| {
//!     s.create_table("items", TupleSchema { columns: vec![ColumnSchema {
//!         name: "id".into(), data_type: DataType::Integer,
//!         nullable: false, primary_key: true,
//!     }] })
//! })?;
//! let access = [(table.table_id.into(), LockMode::Exclusive)];
//! let rows = db.transact(Mode::Ordinary, &access, |s| {
//!     s.insert(&table, &[Value::Integer(7)])?;
//!     s.table_scan(&table, Default::default(), ScanDirection::Forward)?.collect::<Result<Vec<_>, _>>()
//! })?;
//! assert_eq!(rows[0].values, [Value::Integer(7)]);
//! # Ok::<(), RelationalError>(())
//! ```

mod catalog;
mod cursor;
mod database;
mod decimal;
pub mod error;
mod index_range;
mod keys;
mod lock_manager;
mod records;
mod row_ids;
mod schema;
mod statement;
mod timestamp;
mod transaction;
mod tuple;
mod types;

use databas_storage as storage;

pub use catalog::ForeignKeyDefinition;
pub use cursor::{Row, RowLocator};
pub use database::{Database, StatementTransactionMode};
pub use decimal::{Decimal, DecimalError, MAX_DECIMAL_PRECISION};
pub use error::{
    ConstraintError, CorruptionComponent, CorruptionError, CorruptionKind, InternalError,
    InvalidArgumentError, LimitExceededError, RelationalError, RelationalResult,
};
pub use index_range::{IndexTupleRange, IndexValueBound, IndexValueRange};
pub use lock_manager::{LockError, LockKind, LockMode, TableId, TableLockStats};
pub use schema::{
    ColumnSchema, DataType, IndexColumnSchema, IndexSchema, TableSchema, TupleSchema,
};
pub use statement::{MutationAccess, Statement};
pub use storage::{CheckpointOutcome, PageId, TxnId};
pub use timestamp::{Timestamp, TimestampError};
pub use transaction::ActiveTransaction;
pub use tuple::{Value, char_comparison_text};
pub use types::{CatalogId, ScanDirection, TableKey, TableKeyBound, TableKeyRange};
