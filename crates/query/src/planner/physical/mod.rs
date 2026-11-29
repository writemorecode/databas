//! Executable plan representation and physical operator selection.

use std::{collections::BTreeMap, fmt};

use crate::relational::{
    IndexSchema, LockMode, StatementTransactionMode, TableId, TableKeyRange, TableSchema,
    TupleSchema,
};
use crate::sql_parser::parser::stmt::select::Ordering;

use super::{BoundColumn, ExecExpr, NodeId, PlanSchema, RelationId, SortTerm, UpdateAssignment};

mod access_path;
mod planner;

pub(super) use planner::PhysicalPlanner;

/// Executable physical plan stored in a contiguous arena.
///
/// Nodes refer to their inputs by [`NodeId`], avoiding one allocation and
/// deallocation per operator. The root is always the last node added.
#[derive(Debug, Clone, PartialEq)]
pub struct PhysicalPlan {
    nodes: Vec<PhysicalPlanNode>,
    root: NodeId,
    output_schema: Option<PlanSchema>,
}

impl PhysicalPlan {
    /// Creates a plan containing a single root node without output metadata.
    #[cfg(test)]
    pub(crate) fn new(root: PhysicalPlanNode) -> Self {
        Self { nodes: vec![root], root: NodeId::new(0), output_schema: None }
    }

    /// Returns the root node.
    pub fn root(&self) -> &PhysicalPlanNode {
        self.node(self.root)
    }

    /// Returns a node by arena ID.
    fn node(&self, id: NodeId) -> &PhysicalPlanNode {
        &self.nodes[id.index()]
    }

    /// Iterates over all nodes in arena order.
    pub fn iter(&self) -> impl Iterator<Item = &PhysicalPlanNode> {
        self.nodes.iter()
    }

    /// Returns the admission mode needed to execute the plan.
    pub fn transaction_mode(&self) -> StatementTransactionMode {
        use PhysicalPlanNode::{CreateIndex, CreateTable, DropIndex, DropTable};
        match self.root() {
            CreateTable { .. } | CreateIndex { .. } | DropTable { .. } | DropIndex { .. } => {
                StatementTransactionMode::Ddl
            }
            _ => StatementTransactionMode::Ordinary,
        }
    }

    /// Returns the strongest access required per table, in table ID order.
    /// EXPLAIN never executes its input. Catalog-only DDL uses the DDL gate.
    pub fn table_locks(&self) -> Vec<(TableId, LockMode)> {
        if matches!(self.root(), PhysicalPlanNode::Explain { .. }) {
            return Vec::new();
        }
        let mut locks = BTreeMap::<_, LockMode>::new();
        for node in self.iter() {
            use PhysicalPlanNode::*;
            let (table, mode) = match node {
                InsertValues { table, .. } | Update { table, .. } | Delete { table, .. } => {
                    (table, LockMode::Exclusive)
                }
                FullTableScan { table, .. } | PrimaryKeyRangeScan { table, .. } => {
                    (table, LockMode::Shared)
                }
                SecondaryIndexScan { scan } => (&scan.table, LockMode::Shared),
                _ => continue,
            };
            locks
                .entry(table.table_id.into())
                .and_modify(|held| *held = (*held).max(mode))
                .or_insert(mode);
        }
        locks.into_iter().collect()
    }

    pub(crate) fn from_parts(
        nodes: Vec<PhysicalPlanNode>,
        root: NodeId,
        output_schema: Option<PlanSchema>,
    ) -> Self {
        debug_assert!(root.index() < nodes.len());
        Self { nodes, root, output_schema }
    }

    pub(crate) fn into_parts(self) -> (Vec<PhysicalPlanNode>, NodeId, Option<PlanSchema>) {
        (self.nodes, self.root, self.output_schema)
    }

    pub(crate) fn display_node(&self, id: NodeId) -> impl fmt::Display + '_ {
        PhysicalPlanDisplay { plan: self, root: id }
    }
}

struct PhysicalPlanDisplay<'a> {
    plan: &'a PhysicalPlan,
    root: NodeId,
}

impl fmt::Display for PhysicalPlanDisplay<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        format_physical_plan(self.plan, self.root, f, "", true, true)
    }
}

/// One operator in a [`PhysicalPlan`] arena.
#[allow(
    clippy::large_enum_variant,
    reason = "physical operators are stored inline in the plan arena by design"
)]
#[derive(Debug, Clone, PartialEq)]
pub enum PhysicalPlanNode {
    /// Resolve and drop a table and its indexes under the database-wide DDL gate.
    DropTable { name: String },
    /// Resolve and drop a secondary index under the database-wide DDL gate.
    DropIndex { name: String },
    /// Return the formatted input plan without executing it.
    Explain {
        /// Plan to describe.
        input: NodeId,
    },
    /// Execute a catalog table creation.
    CreateTable {
        /// Table name to create.
        name: String,
        /// Row schema for the new table.
        schema: TupleSchema,
    },
    /// Execute a catalog secondary-index creation.
    CreateIndex {
        /// Index name to create.
        name: String,
        /// Table whose rows the index covers.
        table: TableSchema,
        /// Bound table columns that form the index key.
        columns: Vec<BoundColumn>,
    },
    /// Produce literal rows.
    Values {
        /// Planned expressions for each literal row.
        rows: Vec<Vec<ExecExpr>>,
    },
    /// Insert literal values into bound table columns.
    InsertValues {
        /// Target table.
        table: TableSchema,
        /// Target columns in value order.
        columns: Vec<BoundColumn>,
        /// Literal value rows to insert.
        values: Vec<Vec<ExecExpr>>,
    },
    /// Update rows from a table selected by an input operator.
    Update {
        /// Query-local identity of the target table occurrence.
        relation: RelationId,
        /// Target table.
        table: TableSchema,
        /// Bound column assignments.
        assignments: Vec<UpdateAssignment>,
        /// Row-producing operator that yields target table records.
        input: NodeId,
    },
    /// Delete rows from a table selected by an input operator.
    Delete {
        /// Query-local identity of the target table occurrence.
        relation: RelationId,
        /// Target table.
        table: TableSchema,
        /// Row-producing operator that yields target table records.
        input: NodeId,
    },
    /// Produce exactly one empty row.
    ///
    /// This is the row source for `SELECT` statements without a `FROM` clause.
    OneRow,
    /// Produce no rows.
    Empty,
    /// Scan all rows from a table.
    FullTableScan {
        /// Query-local identity of the scanned table occurrence.
        relation: RelationId,
        /// Table to scan.
        table: TableSchema,
    },
    /// Scan rows from a table whose primary key falls in a given range.
    ///
    /// The planner emits this for compatible comparisons against the first
    /// integer primary-key column or to provide primary-key order. Any remaining
    /// `WHERE` predicate is applied by a surrounding [`PhysicalPlanNode::Filter`].
    PrimaryKeyRangeScan {
        /// Query-local identity of the scanned table occurrence.
        relation: RelationId,
        /// Table to scan.
        table: TableSchema,
        /// Primary-key range to scan.
        range: TableKeyRange,
        /// Traversal direction in primary-key order.
        direction: Ordering,
    },
    /// Scan rows from a table through a secondary-index key range.
    ///
    /// This is selected for predicates or ordering on a compatible single-column
    /// secondary index. A surrounding [`PhysicalPlanNode::Filter`] applies the
    /// original predicate when present.
    SecondaryIndexScan {
        /// Scan metadata and key bounds.
        scan: SecondaryIndexScanPlan,
    },
    /// Filter rows from an input physical operator.
    Filter {
        /// Input operator.
        input: NodeId,
        /// Predicate evaluated for each input row.
        predicate: ExecExpr,
    },
    /// Sort rows from an input physical operator.
    Sort {
        /// Input operator.
        input: NodeId,
        /// Sort keys in priority order.
        terms: Vec<SortTerm>,
    },
    /// Evaluate expressions for each input row.
    Project {
        /// Input operator.
        input: NodeId,
        /// Output expressions in result-column order.
        expressions: Vec<ExecExpr>,
    },
    /// Skip input rows before producing output.
    Offset {
        /// Input operator.
        input: NodeId,
        /// Number of rows to skip.
        offset: u32,
    },
    /// Stop after producing a bounded number of rows.
    Limit {
        /// Input operator.
        input: NodeId,
        /// Maximum number of rows to emit.
        limit: u32,
    },
}

/// Metadata needed to scan a table through a secondary index.
///
/// Carries a logical value range. The relational layer encodes its bounds when
/// opening the scan, keeping physical index layout out of query planning.
#[derive(Debug, Clone, PartialEq)]
pub struct SecondaryIndexScanPlan {
    /// Query-local identity of the scanned table occurrence.
    pub(crate) relation: RelationId,
    /// Table to fetch rows from.
    pub table: TableSchema,
    /// Secondary index to scan.
    pub(crate) index: IndexSchema,
    /// Bound table column matched by the index lookup.
    pub(crate) column: BoundColumn,
    /// Human-readable indexed value range.
    pub(crate) value_range: IndexValueRange,
    /// Traversal direction in index-key order.
    pub(crate) direction: Ordering,
}

impl PartialEq<PhysicalPlanNode> for PhysicalPlan {
    fn eq(&self, other: &PhysicalPlanNode) -> bool {
        self.nodes.len() == 1 && self.root() == other
    }
}

impl PartialEq<PhysicalPlan> for PhysicalPlanNode {
    fn eq(&self, other: &PhysicalPlan) -> bool {
        other == self
    }
}

impl fmt::Display for PhysicalPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        format_physical_plan(self, self.root, f, "", true, true)
    }
}

fn format_physical_plan(
    plan: &PhysicalPlan,
    node_id: NodeId,
    f: &mut fmt::Formatter<'_>,
    prefix: &str,
    is_last: bool,
    is_root: bool,
) -> fmt::Result {
    let node = plan.node(node_id);
    if !is_root {
        write!(f, "\n{}{} ", prefix, if is_last { "`-" } else { "|-" })?;
    }
    write!(f, "{}", physical_plan_label(node))?;

    if let Some(input) = physical_plan_input(node) {
        let child_prefix = if is_root {
            String::new()
        } else {
            format!("{}{}", prefix, if is_last { "   " } else { "|  " })
        };
        format_physical_plan(plan, input, f, &child_prefix, true, false)?;
    }
    Ok(())
}

fn physical_plan_input(plan: &PhysicalPlanNode) -> Option<NodeId> {
    match plan {
        PhysicalPlanNode::Explain { input }
        | PhysicalPlanNode::Update { input, .. }
        | PhysicalPlanNode::Delete { input, .. }
        | PhysicalPlanNode::Filter { input, .. }
        | PhysicalPlanNode::Sort { input, .. }
        | PhysicalPlanNode::Project { input, .. }
        | PhysicalPlanNode::Offset { input, .. }
        | PhysicalPlanNode::Limit { input, .. } => Some(*input),
        _ => None,
    }
}

fn physical_plan_label(plan: &PhysicalPlanNode) -> String {
    match plan {
        PhysicalPlanNode::Explain { .. } => "Explain".to_owned(),
        PhysicalPlanNode::DropTable { name } => format!("DropTable table={name}"),
        PhysicalPlanNode::DropIndex { name } => format!("DropIndex index={name}"),
        PhysicalPlanNode::CreateTable { name, .. } => format!("CreateTable table={name}"),
        PhysicalPlanNode::CreateIndex { name, table, columns } => format!(
            "CreateIndex index={name} table={} columns=[{}]",
            table.name,
            display_list(columns)
        ),
        PhysicalPlanNode::Values { rows } => format!("Values rows={}", rows.len()),
        PhysicalPlanNode::InsertValues { table, columns, values } => format!(
            "InsertValues table={} columns=[{}] rows={}",
            table.name,
            display_list(columns),
            values.len()
        ),
        PhysicalPlanNode::Update { table, assignments, .. } => {
            format!("Update table={} assignments=[{}]", table.name, display_list(assignments))
        }
        PhysicalPlanNode::Delete { table, .. } => format!("Delete table={}", table.name),
        PhysicalPlanNode::OneRow => "OneRow".to_owned(),
        PhysicalPlanNode::Empty => "Empty".to_owned(),
        PhysicalPlanNode::FullTableScan { table, .. } => {
            format!("FullTableScan table={}", table.name)
        }
        PhysicalPlanNode::PrimaryKeyRangeScan { table, range, direction, .. } => {
            format!(
                "PrimaryKeyRangeScan table={} range=[{range}] direction={direction}",
                table.name
            )
        }
        PhysicalPlanNode::SecondaryIndexScan { scan } => format!(
            "SecondaryIndexScan table={} index={} column={} range=[{}] direction={}",
            scan.table.name, scan.index.name, scan.column, scan.value_range, scan.direction
        ),
        PhysicalPlanNode::Filter { predicate, .. } => format!("Filter predicate={predicate}"),
        PhysicalPlanNode::Sort { terms, .. } => format!("Sort terms=[{}]", display_list(terms)),
        PhysicalPlanNode::Project { expressions, .. } => {
            format!("Project expressions=[{}]", display_list(expressions))
        }
        PhysicalPlanNode::Offset { offset, .. } => format!("Offset offset={offset}"),
        PhysicalPlanNode::Limit { limit, .. } => format!("Limit limit={limit}"),
    }
}

fn display_list<T: fmt::Display>(values: &[T]) -> String {
    values.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
}

pub use crate::relational::{IndexValueBound, IndexValueRange};
