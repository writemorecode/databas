//! Render the compiled pipeline as a chain of operators for SQL EXPLAIN.

use std::fmt::{self, Display};

use crate::plan::{
    Access, Assignment, Join, JoinAccess, KeyComparison, Mutation, Plan, Probe, SortTerm, Source,
};
use crate::relational::TableKeyRange;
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
                if let Some(projection) = &query.projection {
                    line(format_args!("Project expressions=[{}]", List(projection)))?;
                }
                if !query.sort.is_empty() {
                    line(format_args!("Sort terms=[{}]", List(&query.sort)))?;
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
                        match access {
                            Access::Full => {
                                line(format_args!("FullTableScan table={}", table.name))
                            }
                            Access::Primary { range, direction } => {
                                line(format_args!("{}", Primary(&table.name, range, direction)))
                            }
                            Access::Secondary { index, column, range, direction } => {
                                line(format_args!(
                                    "SecondaryIndexScan table={} index={} column={column} range=[{range}] direction={direction}",
                                    table.name, index.name,
                                ))
                            }
                        }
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
                if input.range == TableKeyRange::unbounded() {
                    line(format_args!("FullTableScan table={name}"))
                } else {
                    line(format_args!("{}", Primary(name, &input.range, &Ordering::Ascending)))
                }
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
            JoinAccess::Secondary { index, probe } => {
                let name = if probe.kind.is_equality() {
                    "SecondaryIndexLookup"
                } else {
                    "SecondaryIndexScan"
                };
                write!(f, " inner={name} index={} probe=[{probe}]", index.name)?;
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

struct Primary<'a>(&'a str, &'a TableKeyRange, &'a Ordering);

impl Display for Primary<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self(table, range, direction) = self;
        write!(f, "PrimaryKeyRangeScan table={table} range=[{range}] direction={direction}")
    }
}

struct List<'a, T>(&'a [T]);

impl<T: Display> Display for List<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, item) in self.0.iter().enumerate() {
            if i != 0 {
                f.write_str(", ")?;
            }
            item.fmt(f)?;
        }
        Ok(())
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
