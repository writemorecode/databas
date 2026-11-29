//! Compatibility facade. Implementations live in the relational and storage layers.
pub use crate::relational::{
    CatalogId, CheckpointOutcome, ColumnSchema, ConstraintError, CorruptionComponent,
    CorruptionError, CorruptionKind, DataType, Database, IndexColumnSchema, IndexSchema,
    InternalError, InvalidArgumentError, LimitExceededError, LockError, LockMode, PageId,
    RelationalError, RelationalResult, Row, TableId, TableKey, TableKeyBound, TableKeyRange,
    TableSchema, TupleSchema, TxnId, Value, error,
};
