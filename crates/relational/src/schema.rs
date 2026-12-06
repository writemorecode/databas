//! Logical schema descriptions independent of the persisted catalog format.

use crate::CatalogId;

/// Logical column type recorded in the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DataType {
    /// Signed 32-bit integer value.
    Integer,
    /// Floating-point value.
    Float,
    /// Exact base-ten value with declared precision and fractional scale.
    Decimal { precision: u8, scale: u8 },
    /// Gregorian date and time at whole-second precision, without a time zone.
    Timestamp,
    /// UTF-8 text padded with spaces to the given number of Unicode scalar values.
    Char(u16),
    /// UTF-8 text value.
    Text,
    /// Boolean value.
    Boolean,
    /// Unsigned 64-bit integer value used for internal identifiers.
    UnsignedInteger,
}

/// Schema metadata for one table or index column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnSchema {
    /// Column name.
    pub name: String,
    /// Logical type stored for values in this column.
    pub data_type: DataType,
    /// Whether this column accepts `NULL` values.
    pub nullable: bool,
    /// Whether this column participates in the object's primary key.
    pub primary_key: bool,
}

/// Ordered schema for one row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TupleSchema {
    /// Columns in tuple field order.
    pub columns: Vec<ColumnSchema>,
}

/// Catalog description of a table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSchema {
    /// Stable id for this table object in `sys_tables`.
    pub table_id: CatalogId,
    /// Table name.
    pub name: String,
    /// Schema of table rows stored in the tree values.
    pub row: TupleSchema,
    /// Primary-key column ordinals in declaration order. Empty means the
    /// engine supplies a hidden row ID rather than a declared key.
    pub primary_key: Vec<usize>,
}

impl TableSchema {
    /// The column of a declared single-INT primary key, if any.
    pub fn integer_primary_key(&self) -> Option<usize> {
        match self.primary_key.as_slice() {
            [slot]
                if self
                    .row
                    .columns
                    .get(*slot)
                    .is_some_and(|c| c.data_type == DataType::Integer) =>
            {
                Some(*slot)
            }
            _ => None,
        }
    }
}

/// One column of a secondary-index key and its source table column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexColumnSchema {
    /// Ordinal of the source column in the indexed table schema.
    pub source_column_ordinal: usize,
    /// Column metadata copied into the index key schema.
    pub column: ColumnSchema,
}

/// Catalog description of a secondary index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexSchema {
    /// Stable id for this index object in `sys_indexes`.
    pub index_id: CatalogId,
    /// Index name.
    pub name: String,
    /// Table object id that this index belongs to.
    pub table_id: CatalogId,
    /// Whether duplicate key tuples without NULL components are rejected.
    pub unique: bool,
    /// Ordered key columns stored in the index.
    pub columns: Vec<IndexColumnSchema>,
}
