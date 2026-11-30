//! Compiled statements. A SELECT is one pipeline, not a graph of operators.

use crate::expression::{Column, Expr};
use crate::relational::{
    IndexSchema, IndexValueRange, LockMode, StatementTransactionMode, TableId, TableKeyRange,
    TableSchema, TupleSchema, Value,
};
use crate::sql_parser::parser::stmt::select::Ordering;

#[allow(
    clippy::large_enum_variant,
    reason = "one stack value per statement avoids boxing its plan"
)]
pub enum Plan {
    Select(Select),
    Insert { table: TableSchema, columns: Vec<usize>, rows: Vec<Vec<Value>> },
    Mutate { table: TableSchema, input: Option<TableFilter>, mutation: Mutation },
    Schema(SchemaChange),
    Explain(String),
}

impl Plan {
    pub fn mode(&self) -> StatementTransactionMode {
        match self {
            Self::Schema(_) => StatementTransactionMode::Ddl,
            _ => StatementTransactionMode::Ordinary,
        }
    }

    // Executable statements access at most one table. EXPLAIN and pruned
    // SELECTs do not open scans; mutations still lock their target exclusively.
    pub fn lock(&self) -> Option<(TableId, LockMode)> {
        let (table, mode) = match self {
            Self::Select(Select { source: Source::Scan { table, .. }, .. }) => {
                (table, LockMode::Shared)
            }
            Self::Insert { table, .. } | Self::Mutate { table, .. } => (table, LockMode::Exclusive),
            _ => return None,
        };
        Some((table.table_id.into(), mode))
    }
}

pub struct Select {
    pub columns: Vec<String>,
    pub source: Source,
    pub predicate: Option<Expr>,
    pub sort: Vec<SortTerm>,
    pub projection: Option<Vec<Expr>>,
    pub offset: u32,
    pub limit: Option<u32>,
}

#[allow(clippy::large_enum_variant, reason = "keep scan metadata inline in the statement plan")]
pub enum Source {
    Empty,
    OneRow,
    Scan { table: TableSchema, access: Access },
}

pub enum Access {
    Full,
    Primary { range: TableKeyRange, direction: Ordering },
    Secondary { index: IndexSchema, column: String, range: IndexValueRange, direction: Ordering },
}

/// Mutation targets can only come from the table's own key order, never
/// from a secondary index that the mutation could change.
pub struct TableFilter {
    pub range: TableKeyRange,
    pub predicate: Option<Expr>,
}

pub enum Mutation {
    Update(Vec<Assignment>),
    Delete,
}

pub struct Assignment {
    pub column: Column,
    pub expression: Expr,
}

pub struct SortTerm {
    pub column: Column,
    pub direction: Ordering,
}

pub enum SchemaChange {
    CreateTable { name: String, schema: TupleSchema },
    CreateIndex { name: String, table: String, columns: Vec<String> },
    DropTable(String),
    DropIndex(String),
}
