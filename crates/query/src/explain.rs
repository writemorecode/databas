//! Render the compiled pipeline as a chain of operators for SQL EXPLAIN.

use std::fmt::{self, Display};

use crate::plan::{
    Access, Assignment, Join, JoinAccess, KeyComparison, Mutation, Plan, Probe, SortTerm, Source,
};
use crate::relational::{IndexSchema, IndexTupleRange, TableKeyRange, TableSchema};
use crate::sql_parser::parser::stmt::select::Ordering;

pub fn describe(plan: &Plan) -> String {
    Pipeline(plan).to_string()
}

struct Pipeline<'a>(&'a Plan);

impl Display for Pipeline<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut depth = 0;
        let mut line = |text: fmt::Arguments<'_>| {
            if depth > 0 {
                write!(f, "\n{:width$}`- ", "", width = (depth - 1) * 3)?;
            }
            depth += 1;
            f.write_fmt(text)
        };
        match self.0 {
            Plan::Select(query) => {
                if let Some(limit) = query.limit {
                    line(format_args!("Limit limit={limit}"))?;
                }
                if query.offset != 0 {
                    line(format_args!("Offset offset={}", query.offset))?;
                }
                if query.distinct {
                    line(format_args!("Distinct"))?;
                }
                if let Some(projection) = &query.projection {
                    line(format_args!("Project expressions=[{}]", List(projection)))?;
                }
                if !query.sort.is_empty() {
                    line(format_args!("Sort terms=[{}]", List(&query.sort)))?;
                }
                if let Some(aggregation) = &query.aggregation {
                    line(format_args!(
                        "Aggregate keys=[{}] functions=[{}]",
                        List(&aggregation.keys),
                        List(&aggregation.aggregates)
                    ))?;
                }
                if let Some(predicate) = &query.predicate {
                    line(format_args!("Filter predicate={predicate}"))?;
                }
                match &query.source {
                    Source::Empty => line(format_args!("Empty")),
                    Source::OneRow => line(format_args!("OneRow")),
                    Source::From { table, access, joins } => {
                        for join in joins.iter().rev() {
                            line(format_args!("{}", NestedLoop(join)))?;
                        }
                        line(format_args!("{}", Scan(table, access)))
                    }
                }
            }
            Plan::Mutate { table, input, mutation } => {
                let name = &table.name;
                match mutation {
                    Mutation::Update(assignments) => line(format_args!(
                        "Update table={name} assignments=[{}]",
                        List(assignments)
                    ))?,
                    Mutation::Delete => line(format_args!("Delete table={name}"))?,
                }
                let Some(input) = input else { return line(format_args!("Empty")) };
                if let Some(predicate) = &input.predicate {
                    line(format_args!("Filter predicate={predicate}"))?;
                }
                line(format_args!("{}", Scan(table, &input.access)))
            }
            // Binding only calls describe for SELECT, UPDATE and DELETE.
            _ => Err(fmt::Error),
        }
    }
}

struct NestedLoop<'a>(&'a Join);

impl Display for NestedLoop<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let join = self.0;
        write!(
            f,
            "NestedLoopJoin type=inner table={} qualifier={}",
            join.table.name, join.qualifier
        )?;
        match &join.access {
            JoinAccess::Full => f.write_str(" inner=FullTableScan")?,
            JoinAccess::Primary(probe) => {
                let name = if probe.kind.is_equality() {
                    "PrimaryKeyLookup"
                } else {
                    "PrimaryKeyRangeScan"
                };
                write!(f, " inner={name} probe=[{probe}]")?;
            }
            JoinAccess::PrimaryTuple(probe) => {
                let name = primary_tuple_name(probe.equality.len(), &join.table);
                write!(
                    f,
                    " inner={name} columns=[{}] prefix=[{}] next=[{}]",
                    PrimaryColumns(&join.table),
                    List(&probe.equality),
                    List(&probe.next)
                )?;
            }
            JoinAccess::Secondary { index, probe } => {
                let name = if probe.equality.len() == index.columns.len() {
                    "SecondaryIndexLookup"
                } else {
                    "SecondaryIndexScan"
                };
                write!(
                    f,
                    " inner={name} index={} prefix=[{}] next=[{}]",
                    index.name,
                    List(&probe.equality),
                    List(&probe.next)
                )?;
            }
        }
        if let Some(predicate) = &join.predicate {
            write!(f, " on={predicate}")?;
        }
        Ok(())
    }
}

impl Display for Probe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let op = match self.kind {
            KeyComparison::Equal => "==",
            KeyComparison::Lower(false) => ">",
            KeyComparison::Lower(true) => ">=",
            KeyComparison::Upper(false) => "<",
            KeyComparison::Upper(true) => "<=",
        };
        write!(f, "{} {op} {}", self.column, self.key)
    }
}

struct Scan<'a>(&'a TableSchema, &'a Access);

impl Display for Scan<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self(table, access) = self;
        let name = table.name.as_str();
        match access {
            Access::Full => write!(f, "FullTableScan table={name}"),
            Access::Primary { range, direction } => Primary(name, range, direction).fmt(f),
            Access::PrimaryTuple { range, direction } => write!(
                f,
                "{} table={name} columns=[{}] prefix=[{}] next=[{}] direction={direction}",
                primary_tuple_name(range.equality.len(), table),
                PrimaryColumns(table),
                List(&range.equality),
                range.next
            ),
            Access::Secondary { index, range, direction } => {
                Secondary(name, index, range, direction).fmt(f)
            }
        }
    }
}

fn primary_tuple_name(equality: usize, table: &TableSchema) -> &'static str {
    if equality == table.primary_key.len() { "PrimaryKeyLookup" } else { "PrimaryKeyRangeScan" }
}

struct PrimaryColumns<'a>(&'a TableSchema);

impl Display for PrimaryColumns<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let table = self.0;
        write_list(f, table.primary_key.iter().map(|&slot| table.row.columns[slot].name.as_str()))
    }
}

struct Primary<'a>(&'a str, &'a TableKeyRange, &'a Ordering);

impl Display for Primary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self(table, range, direction) = self;
        write!(f, "PrimaryKeyRangeScan table={table} range=[{range}] direction={direction}")
    }
}

struct Secondary<'a>(&'a str, &'a IndexSchema, &'a IndexTupleRange, &'a Ordering);

impl Display for Secondary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self(table, index, range, direction) = self;
        let name = if range.equality.len() == index.columns.len() {
            "SecondaryIndexLookup"
        } else {
            "SecondaryIndexScan"
        };
        write!(f, "{name} table={table} index={} columns=[", index.name)?;
        write_list(f, index.columns.iter().map(|key| key.column.name.as_str()))?;
        write!(
            f,
            "] prefix=[{}] next=[{}] direction={direction}",
            List(&range.equality),
            range.next
        )
    }
}

struct List<'a, T>(&'a [T]);

impl<T: Display> Display for List<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write_list(f, self.0)
    }
}

fn write_list(
    f: &mut fmt::Formatter<'_>,
    items: impl IntoIterator<Item = impl Display>,
) -> fmt::Result {
    for (i, item) in items.into_iter().enumerate() {
        if i != 0 {
            f.write_str(", ")?;
        }
        item.fmt(f)?;
    }
    Ok(())
}

impl Display for crate::plan::Aggregate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({}", self.kind, if self.distinct { "DISTINCT " } else { "" })?;
        match &self.argument {
            Some(argument) => write!(f, "{argument}")?,
            None => f.write_str("*")?,
        }
        f.write_str(")")
    }
}

impl Display for Assignment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} = {}", self.column, self.expression)
    }
}

impl Display for SortTerm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {}", self.column, self.direction)
    }
}
