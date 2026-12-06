//! Compiled statements. A SELECT is one pipeline, not a graph of operators.

use crate::expression::{Column, Expr};
use crate::relational::{
    IndexSchema, IndexValueBound, IndexValueRange, LockMode, StatementTransactionMode, TableId,
    TableKey, TableKeyBound, TableKeyRange, TableSchema, TupleSchema, Value,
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

/// One inner join concatenates the two rows in SQL column order. The ON
/// predicate uses slots in that concatenated row, not physical scan order.
pub struct Join {
    pub table: TableSchema,
    pub qualifier: String,
    pub prepend_inner: bool,
    pub access: JoinAccess,
    pub predicate: Option<Expr>,
}

pub enum JoinAccess {
    Full,
    Primary(Probe),
    Secondary { index: IndexSchema, probe: Probe },
}

/// Restrict the inner scan by comparing its column to a value known before
/// the scan opens. `key` uses slots in the physical outer row; the original
/// ON predicate is still evaluated in SQL column order.
pub struct Probe {
    pub column: Column,
    pub key: Expr,
    pub kind: KeyComparison,
}

#[derive(Clone, Copy)]
pub enum KeyComparison {
    Equal,
    Lower(bool),
    Upper(bool),
}

impl KeyComparison {
    pub fn is_equality(self) -> bool {
        matches!(self, Self::Equal)
    }

    pub fn table_range(self, key: TableKey) -> TableKeyRange {
        let (lower, upper) = self.bounds(|inclusive| {
            if inclusive { TableKeyBound::Inclusive(key) } else { TableKeyBound::Exclusive(key) }
        });
        TableKeyRange { lower, upper }
    }

    pub fn index_range(self, value: &Value) -> IndexValueRange {
        let (lower, upper) = self.bounds(|inclusive| {
            if inclusive {
                IndexValueBound::Inclusive(value.clone())
            } else {
                IndexValueBound::Exclusive(value.clone())
            }
        });
        IndexValueRange { lower, upper }
    }

    fn bounds<B>(self, bound: impl Fn(bool) -> B) -> (Option<B>, Option<B>) {
        match self {
            Self::Equal => (Some(bound(true)), Some(bound(true))),
            Self::Lower(inclusive) => (Some(bound(inclusive)), None),
            Self::Upper(inclusive) => (None, Some(bound(inclusive))),
        }
    }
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
    CreateTable { name: String, schema: TupleSchema, primary_key: Option<Vec<String>> },
    CreateIndex { name: String, table: String, columns: Vec<String>, unique: bool },
    DropTable(String),
    DropIndex(String),
}
