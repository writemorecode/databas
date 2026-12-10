//! Compiled statements. A SELECT is one pipeline, not a graph of operators.

use crate::expression::{Column, Expr};
use crate::relational::{
    CatalogId, ForeignKeyDefinition, IndexSchema, IndexTupleRange, IndexValueRange, LockMode,
    MutationAccess, RelationalResult, StatementTransactionMode, TableId, TableKey, TableKeyBound,
    TableKeyRange, TableSchema, TupleSchema, Value,
};
use crate::sql_parser::parser::stmt::select::Ordering;

#[allow(
    clippy::large_enum_variant,
    reason = "one stack value per statement avoids boxing its plan"
)]
pub enum Plan {
    Select(Select),
    Insert { table: TableSchema, columns: Vec<usize>, rows: Vec<Vec<Value>> },
    Mutate { table: TableSchema, input: Option<MutationInput>, mutation: Mutation },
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
            _ => Vec::new(),
        }
    }

    pub fn mutation_access(&self) -> Option<(CatalogId, MutationAccess)> {
        match self {
            Self::Insert { table, .. } => Some((table.table_id, MutationAccess::Insert)),
            Self::Mutate { table, mutation, .. } => {
                let access = match mutation {
                    Mutation::Delete => MutationAccess::Delete,
                    Mutation::Update(assignments) => MutationAccess::Update(
                        assignments.iter().map(|assignment| assignment.column.slot).collect(),
                    ),
                };
                Some((table.table_id, access))
            }
            _ => None,
        }
    }
}

pub struct Select {
    pub columns: Vec<String>,
    pub source: Source,
    pub predicate: Option<Expr>,
    pub aggregation: Option<Aggregation>,
    pub distinct: bool,
    pub sort: Vec<SortTerm>,
    pub projection: Option<Vec<Expr>>,
    pub offset: u32,
    pub limit: Option<u32>,
}

/// Consumes filtered rows and produces key slots followed by aggregate slots.
pub struct Aggregation {
    pub keys: Vec<Expr>,
    pub aggregates: Vec<Aggregate>,
}

pub struct Aggregate {
    pub kind: crate::sql_parser::parser::expr::AggregateFunctionKind,
    /// None denotes COUNT(*), never an unevaluated wildcard.
    pub argument: Option<Expr>,
    pub distinct: bool,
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
    PrimaryTuple(TupleProbe),
    Secondary { index: IndexSchema, probe: TupleProbe },
}

/// The equality prefix and bounds on the following key column, evaluated
/// anew against each outer row.
pub struct TupleProbe {
    pub equality: Vec<Probe>,
    pub next: Vec<Probe>,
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

    pub fn constrain_next(self, range: &mut IndexValueRange, value: Value) -> RelationalResult<()> {
        match self {
            Self::Equal => {
                range.intersect_lower(value.clone(), true)?;
                range.intersect_upper(value, true)
            }
            Self::Lower(inclusive) => range.intersect_lower(value, inclusive),
            Self::Upper(inclusive) => range.intersect_upper(value, inclusive),
        }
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
    PrimaryTuple { range: IndexTupleRange, direction: Ordering },
    Secondary { index: IndexSchema, range: IndexTupleRange, direction: Ordering },
}

/// The executor snapshots the matches before modifying any row or index.
pub struct MutationInput {
    pub access: Access,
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
    CreateTable {
        name: String,
        schema: TupleSchema,
        primary_key: Option<Vec<String>>,
        foreign_keys: Vec<ForeignKeyDefinition>,
    },
    CreateIndex {
        name: String,
        table: String,
        columns: Vec<String>,
        unique: bool,
    },
    DropTable(String),
    DropIndex(String),
}
