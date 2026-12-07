//! Internal schema catalog definitions and bootstrap helpers.

use std::fmt;

use super::foreign_keys;
use crate::tuple::{ValueRef, encode_refs};
use crate::{CatalogId, DataType, Decimal, PageId};

// Keep the existing type tags and sys_columns shape. Parameterized types
// have their own non-overlapping 16-bit families.
const DECIMAL_FAMILY: i32 = 0x1_0000;
const CHAR_FAMILY: i32 = 0x2_0000;

/// Root page id of the `sys_tables` catalog table.
pub const SYS_TABLES_ROOT_PAGE_ID: PageId = 1;
/// Root page id of the `sys_indexes` catalog table.
pub const SYS_INDEXES_ROOT_PAGE_ID: PageId = 2;
/// Root page id of the `sys_columns` catalog table.
pub const SYS_COLUMNS_ROOT_PAGE_ID: PageId = 3;

/// Stable object id assigned to the `sys_tables` catalog table.
pub const SYS_TABLES_TABLE_ID: CatalogId = 1;
/// Stable object id assigned to the `sys_indexes` catalog table.
pub const SYS_INDEXES_TABLE_ID: CatalogId = 2;
/// Stable object id assigned to the `sys_columns` catalog table.
pub const SYS_COLUMNS_TABLE_ID: CatalogId = 3;

const SYS_TABLES_NAME: &str = "sys_tables";
const SYS_INDEXES_NAME: &str = "sys_indexes";
const SYS_COLUMNS_NAME: &str = "sys_columns";

// Only the reserved FK catalog row carries this field. Pre-FK engines
// decode all table entries at open and reject a non-ordinal trailing field.
const FOREIGN_KEY_MARKER: &str = "requires_foreign_keys";

/// Kind of schema object described by a row in `sys_columns`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogObjectKind {
    /// A table row schema.
    Table,
    /// A secondary-index key schema.
    Index,
}

impl CatalogObjectKind {
    /// Returns the integer tag stored in `sys_columns.object_kind`.
    pub fn catalog_tag(self) -> i32 {
        match self {
            Self::Table => 1,
            Self::Index => 2,
        }
    }

    /// Decodes an integer tag stored in `sys_columns.object_kind`.
    pub fn from_catalog_tag(tag: i32) -> Result<Self, CatalogError> {
        match tag {
            1 => Ok(Self::Table),
            2 => Ok(Self::Index),
            _ => Err(CatalogError::UnknownObjectKind { actual: tag }),
        }
    }
}

impl DataType {
    /// Returns the integer tag stored in `sys_columns.data_type`.
    fn catalog_tag(self) -> i32 {
        match self {
            Self::Integer => 1,
            Self::Float => 2,
            Self::Text => 3,
            Self::Boolean => 4,
            Self::UnsignedInteger => 5,
            Self::Timestamp => 6,
            Self::Decimal { precision, scale } => {
                DECIMAL_FAMILY | (i32::from(precision) << 8) | i32::from(scale)
            }
            Self::Char(width) => CHAR_FAMILY | i32::from(width),
        }
    }

    /// Decodes an integer tag stored in `sys_columns.data_type`.
    fn from_catalog_tag(tag: i32) -> Result<Self, CatalogError> {
        match tag {
            1 => Ok(Self::Integer),
            2 => Ok(Self::Float),
            3 => Ok(Self::Text),
            4 => Ok(Self::Boolean),
            5 => Ok(Self::UnsignedInteger),
            6 => Ok(Self::Timestamp),
            _ => {
                let [_, _, hi, lo] = tag.to_be_bytes();
                match tag & !0xffff {
                    DECIMAL_FAMILY if Decimal::valid_type(hi, lo) => {
                        Ok(Self::Decimal { precision: hi, scale: lo })
                    }
                    CHAR_FAMILY if hi != 0 || lo != 0 => {
                        Ok(Self::Char(u16::from_be_bytes([hi, lo])))
                    }
                    _ => Err(CatalogError::InvalidDataType { actual: tag }),
                }
            }
        }
    }
}

/// Decoded row from `sys_tables`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableCatalogRow {
    /// Stable table object id.
    pub table_id: CatalogId,
    /// Table name.
    pub name: String,
    /// Root page id of the table B+-tree.
    pub root_page_id: PageId,
    /// Private trailing fields for composite-key order. Legacy tuples omit them.
    pub primary_key_order: Vec<usize>,
    /// Whether the reserved FK catalog row carries the old-writer guard.
    pub foreign_key_marker: bool,
}

/// Decoded row from `sys_indexes`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexCatalogRow {
    /// Stable index object id.
    pub index_id: CatalogId,
    /// Index name.
    pub name: String,
    /// Table object id that this index belongs to.
    pub table_id: CatalogId,
    /// Root page id of the index B+-tree.
    pub root_page_id: PageId,
    /// Whether duplicate key tuples are rejected.
    pub unique: bool,
}

/// Decoded row from `sys_columns`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnCatalogRow {
    /// Stable catalog id for this column record.
    pub column_id: CatalogId,
    /// Kind of object whose tuple schema owns this column.
    pub object_kind: CatalogObjectKind,
    /// Object id from `sys_tables` or `sys_indexes`.
    pub object_id: CatalogId,
    /// Zero-based position of the column in its tuple schema.
    pub ordinal: u64,
    /// Column name.
    pub name: String,
    /// Logical data type.
    pub data_type: DataType,
    /// Whether this column accepts `NULL` values.
    pub nullable: bool,
    /// Whether this column participates in the object's primary key.
    pub primary_key: bool,
    /// Source table id for index columns, or `None` for table columns.
    pub source_table_id: Option<CatalogId>,
    /// Source table column ordinal for index columns, or `None` for table columns.
    pub source_column_ordinal: Option<u64>,
}

/// Borrowed column schema used to define built-in system tables.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SystemColumnSchema {
    /// Column name.
    pub name: &'static str,
    /// Logical data type.
    pub data_type: DataType,
    /// Whether this column accepts `NULL` values.
    pub nullable: bool,
    /// Whether this column participates in the object's primary key.
    pub primary_key: bool,
}

/// Borrowed tuple schema used to define built-in system tables.
pub struct SystemTableSchema {
    pub table_id: CatalogId,
    pub name: &'static str,
    pub root_page_id: PageId,
    pub columns: &'static [SystemColumnSchema],
}

/// Errors raised while decoding or constructing catalog metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogError {
    /// A catalog tuple had the wrong number of fields.
    InvalidFieldCount { expected: usize, actual: usize },
    /// A catalog tuple field had an unexpected value type.
    InvalidFieldType { index: usize, expected: &'static str },
    /// A `sys_columns.data_type` tag is not recognized.
    InvalidDataType { actual: i32 },
    /// A `sys_columns.object_kind` tag is not recognized.
    UnknownObjectKind { actual: i32 },
    /// A foreign key column pair does not match the catalog format.
    InvalidForeignKeyColumn,
    /// The reserved foreign key catalog ID has an unexpected table entry.
    InvalidForeignKeyCatalog,
}

impl fmt::Display for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidFieldCount { expected, actual } => {
                write!(f, "invalid catalog field count: expected {expected}, got {actual}")
            }
            Self::InvalidFieldType { index, expected } => {
                write!(f, "invalid catalog field {index}: expected {expected}")
            }
            Self::InvalidDataType { actual } => write!(f, "invalid catalog data type {actual}"),
            Self::UnknownObjectKind { actual } => {
                write!(f, "invalid catalog object kind {actual}")
            }
            Self::InvalidForeignKeyColumn => write!(f, "invalid foreign key column pair"),
            Self::InvalidForeignKeyCatalog => write!(f, "invalid foreign key catalog entry"),
        }
    }
}

impl std::error::Error for CatalogError {}

impl TableCatalogRow {
    /// Number of fields visible to queries against `sys_tables`.
    pub const VISIBLE_FIELDS: usize = 3;

    /// Serializes this catalog row without cloning its name.
    pub fn to_bytes(&self) -> std::io::Result<Vec<u8>> {
        let values = [
            ValueRef::Integer(self.table_id),
            ValueRef::String(&self.name),
            ValueRef::UnsignedInteger(self.root_page_id),
        ];
        if self.foreign_key_marker {
            let [id, name, root] = values;
            return encode_refs(&[id, name, root, ValueRef::String(FOREIGN_KEY_MARKER)]);
        }
        if self.primary_key_order.is_empty() {
            return encode_refs(&values);
        }
        let mut values = values.to_vec();
        values.extend(
            self.primary_key_order.iter().map(|&slot| ValueRef::UnsignedInteger(slot as u64)),
        );
        encode_refs(&values)
    }

    /// Decodes a `sys_tables` storage tuple with optional private fields.
    pub fn decode(tuple: &[ValueRef<'_>]) -> Result<Self, CatalogError> {
        let table_id = expect_integer(tuple, 0)?;
        let name = expect_string(tuple, 1)?.to_owned();
        let root_page_id = expect_unsigned(tuple, 2)?;
        if table_id == foreign_keys::TABLE_ID {
            if name != foreign_keys::TABLE_NAME {
                return Err(CatalogError::InvalidForeignKeyCatalog);
            }
            let foreign_key_marker = match &tuple[Self::VISIBLE_FIELDS..] {
                [] => false, // Unmarked catalogs from the initial FK implementation.
                [ValueRef::String(FOREIGN_KEY_MARKER)] => true,
                _ => return Err(CatalogError::InvalidForeignKeyCatalog),
            };
            return Ok(Self {
                table_id,
                name,
                root_page_id,
                primary_key_order: Vec::new(),
                foreign_key_marker,
            });
        }
        Ok(Self {
            table_id,
            name,
            root_page_id,
            primary_key_order: (Self::VISIBLE_FIELDS..tuple.len())
                .map(|index| {
                    usize::try_from(expect_unsigned(tuple, index)?).map_err(|_out_of_range| {
                        CatalogError::InvalidFieldType { index, expected: "column ordinal" }
                    })
                })
                .collect::<Result<_, _>>()?,
            foreign_key_marker: false,
        })
    }
}

impl IndexCatalogRow {
    /// Serializes this catalog row without cloning its name.
    pub fn to_bytes(&self) -> std::io::Result<Vec<u8>> {
        let values = [
            ValueRef::Integer(self.index_id),
            ValueRef::String(&self.name),
            ValueRef::Integer(self.table_id),
            ValueRef::UnsignedInteger(self.root_page_id),
            ValueRef::Boolean(self.unique),
        ];
        encode_refs(&values)
    }

    /// Decodes a `sys_indexes` storage tuple.
    pub fn decode(tuple: &[ValueRef<'_>]) -> Result<Self, CatalogError> {
        expect_field_count(tuple, 5)?;
        Ok(Self {
            index_id: expect_integer(tuple, 0)?,
            name: expect_string(tuple, 1)?.to_owned(),
            table_id: expect_integer(tuple, 2)?,
            root_page_id: expect_unsigned(tuple, 3)?,
            unique: expect_bool(tuple, 4)?,
        })
    }
}

impl ColumnCatalogRow {
    /// Serializes this catalog row without cloning its name.
    pub fn to_bytes(&self) -> std::io::Result<Vec<u8>> {
        let values = [
            ValueRef::Integer(self.column_id),
            ValueRef::Integer(self.object_kind.catalog_tag()),
            ValueRef::Integer(self.object_id),
            ValueRef::UnsignedInteger(self.ordinal),
            ValueRef::String(&self.name),
            ValueRef::Integer(self.data_type.catalog_tag()),
            ValueRef::Boolean(self.nullable),
            ValueRef::Boolean(self.primary_key),
            optional_integer_ref(self.source_table_id),
            optional_unsigned_ref(self.source_column_ordinal),
        ];
        encode_refs(&values)
    }

    /// Decodes a `sys_columns` storage tuple.
    pub fn decode(tuple: &[ValueRef<'_>]) -> Result<Self, CatalogError> {
        expect_field_count(tuple, 10)?;
        Ok(Self {
            column_id: expect_integer(tuple, 0)?,
            object_kind: CatalogObjectKind::from_catalog_tag(expect_integer(tuple, 1)?)?,
            object_id: expect_integer(tuple, 2)?,
            ordinal: expect_unsigned(tuple, 3)?,
            name: expect_string(tuple, 4)?.to_owned(),
            data_type: DataType::from_catalog_tag(expect_integer(tuple, 5)?)?,
            nullable: expect_bool(tuple, 6)?,
            primary_key: expect_bool(tuple, 7)?,
            source_table_id: expect_optional_integer(tuple, 8)?,
            source_column_ordinal: expect_optional_unsigned(tuple, 9)?,
        })
    }
}

static SYS_TABLES_COLUMNS: &[SystemColumnSchema] = &[
    column("table_id", DataType::Integer, false, true),
    column("name", DataType::Text, false, false),
    column("root_page_id", DataType::UnsignedInteger, false, false),
];

static SYS_INDEXES_COLUMNS: &[SystemColumnSchema] = &[
    column("index_id", DataType::Integer, false, true),
    column("name", DataType::Text, false, false),
    column("table_id", DataType::Integer, false, false),
    column("root_page_id", DataType::UnsignedInteger, false, false),
    column("unique", DataType::Boolean, false, false),
];

static SYS_COLUMNS_COLUMNS: &[SystemColumnSchema] = &[
    column("column_id", DataType::Integer, false, true),
    column("object_kind", DataType::Integer, false, false),
    column("object_id", DataType::Integer, false, false),
    column("ordinal", DataType::UnsignedInteger, false, false),
    column("name", DataType::Text, false, false),
    column("data_type", DataType::Integer, false, false),
    column("nullable", DataType::Boolean, false, false),
    column("primary_key", DataType::Boolean, false, false),
    column("source_table_id", DataType::Integer, true, false),
    column("source_column_ordinal", DataType::UnsignedInteger, true, false),
];

/// Fixed schemas of all built-in system catalog tables.
pub static SYSTEM_TABLE_SCHEMAS: &[SystemTableSchema] = &[
    SystemTableSchema {
        table_id: SYS_TABLES_TABLE_ID,
        name: SYS_TABLES_NAME,
        root_page_id: SYS_TABLES_ROOT_PAGE_ID,
        columns: SYS_TABLES_COLUMNS,
    },
    SystemTableSchema {
        table_id: SYS_INDEXES_TABLE_ID,
        name: SYS_INDEXES_NAME,
        root_page_id: SYS_INDEXES_ROOT_PAGE_ID,
        columns: SYS_INDEXES_COLUMNS,
    },
    SystemTableSchema {
        table_id: SYS_COLUMNS_TABLE_ID,
        name: SYS_COLUMNS_NAME,
        root_page_id: SYS_COLUMNS_ROOT_PAGE_ID,
        columns: SYS_COLUMNS_COLUMNS,
    },
];

/// Returns the fixed schemas of all built-in system catalog tables.
pub fn system_table_schemas() -> &'static [SystemTableSchema] {
    SYSTEM_TABLE_SCHEMAS
}

pub fn is_system_table(table_id: CatalogId) -> bool {
    system_table_schemas().iter().any(|schema| schema.table_id == table_id)
}

const fn column(
    name: &'static str,
    data_type: DataType,
    nullable: bool,
    primary_key: bool,
) -> SystemColumnSchema {
    SystemColumnSchema { name, data_type, nullable, primary_key }
}

fn optional_unsigned_ref(value: Option<u64>) -> ValueRef<'static> {
    value.map(ValueRef::UnsignedInteger).unwrap_or(ValueRef::Null)
}

fn optional_integer_ref(value: Option<i32>) -> ValueRef<'static> {
    value.map(ValueRef::Integer).unwrap_or(ValueRef::Null)
}

fn expect_field_count(tuple: &[ValueRef<'_>], expected: usize) -> Result<(), CatalogError> {
    let actual = tuple.len();
    if actual == expected {
        Ok(())
    } else {
        Err(CatalogError::InvalidFieldCount { expected, actual })
    }
}

fn expect_value<'a>(tuple: &[ValueRef<'a>], index: usize) -> Result<ValueRef<'a>, CatalogError> {
    tuple
        .get(index)
        .copied()
        .ok_or(CatalogError::InvalidFieldCount { expected: index + 1, actual: tuple.len() })
}

fn expect_string<'a>(tuple: &[ValueRef<'a>], index: usize) -> Result<&'a str, CatalogError> {
    match expect_value(tuple, index)? {
        ValueRef::String(value) => Ok(value),
        _ => Err(CatalogError::InvalidFieldType { index, expected: "text" }),
    }
}

fn expect_bool(tuple: &[ValueRef<'_>], index: usize) -> Result<bool, CatalogError> {
    match expect_value(tuple, index)? {
        ValueRef::Boolean(value) => Ok(value),
        _ => Err(CatalogError::InvalidFieldType { index, expected: "boolean" }),
    }
}

fn expect_integer(tuple: &[ValueRef<'_>], index: usize) -> Result<i32, CatalogError> {
    match expect_value(tuple, index)? {
        ValueRef::Integer(value) => Ok(value),
        _ => Err(CatalogError::InvalidFieldType { index, expected: "integer" }),
    }
}

fn expect_unsigned(tuple: &[ValueRef<'_>], index: usize) -> Result<u64, CatalogError> {
    match expect_value(tuple, index)? {
        ValueRef::UnsignedInteger(value) => Ok(value),
        _ => Err(CatalogError::InvalidFieldType { index, expected: "unsigned integer" }),
    }
}

fn expect_optional_integer(
    tuple: &[ValueRef<'_>],
    index: usize,
) -> Result<Option<i32>, CatalogError> {
    match expect_value(tuple, index)? {
        ValueRef::Null => Ok(None),
        ValueRef::Integer(value) => Ok(Some(value)),
        _ => Err(CatalogError::InvalidFieldType { index, expected: "nullable integer" }),
    }
}

fn expect_optional_unsigned(
    tuple: &[ValueRef<'_>],
    index: usize,
) -> Result<Option<u64>, CatalogError> {
    match expect_value(tuple, index)? {
        ValueRef::Null => Ok(None),
        ValueRef::UnsignedInteger(value) => Ok(Some(value)),
        _ => Err(CatalogError::InvalidFieldType { index, expected: "nullable unsigned integer" }),
    }
}
