//! Compatibility facade. Implementations live in the relational and storage layers.
pub use crate::relational::{
    CatalogId, CheckpointOutcome, ColumnSchema, ConstraintError, CorruptionComponent,
    CorruptionError, CorruptionKind, DataType, Database, Decimal, DecimalError, IndexColumnSchema,
    IndexSchema, InternalError, InvalidArgumentError, LimitExceededError, LockError, LockMode,
    PageId, RelationalError, RelationalResult, Row, RowLocator, TableId, TableKey, TableKeyBound,
    TableKeyRange, TableSchema, Timestamp, TimestampError, TupleSchema, TxnId, Value, error,
};
