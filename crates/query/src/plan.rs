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

    // Admission sorts and deduplicates these requests (including self-joins).
    pub fn locks(&self) -> Vec<(TableId, LockMode)> {
        match self {
            Self::Select(Select { source: Source::From { table, joins, .. }, .. }) => {
                std::iter::once(table)
                    .chain(joins.iter().map(|join| &join.table))
                    .map(|table| (table.table_id.into(), LockMode::Shared))
                    .collect()
            }
            Self::Insert { table, .. } | Self::Mutate { table, .. } => {
                vec![(table.table_id.into(), LockMode::Exclusive)]
            }
            _ => Vec::new(),
        }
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
    From { table: TableSchema, access: Access, joins: Vec<Join> },
}

/// One inner join appends its table's columns to the accumulated left row.
/// The ON predicate uses slots in that concatenated row.
pub struct Join {
    pub table: TableSchema,
    pub qualifier: String,
    pub predicate: Option<Expr>,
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
