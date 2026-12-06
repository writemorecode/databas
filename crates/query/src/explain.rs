//! Render the compiled pipeline as a chain of operators for SQL EXPLAIN.

use std::fmt::{self, Display};

use crate::plan::{
    Access, Assignment, Join, JoinAccess, KeyComparison, Mutation, Plan, Probe, SortTerm, Source,
};
use crate::relational::{IndexSchema, IndexTupleRange, TableKeyRange};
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
                        line(format_args!("{}", Scan(&table.name, access)))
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
                line(format_args!("{}", Scan(name, &input.access)))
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

struct Scan<'a>(&'a str, &'a Access);

impl Display for Scan<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self(table, access) = self;
        match access {
            Access::Full => write!(f, "FullTableScan table={table}"),
            Access::Primary { range, direction } => Primary(table, range, direction).fmt(f),
            Access::Secondary { index, range, direction } => {
                Secondary(table, index, range, direction).fmt(f)
            }
        }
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
        for (i, key) in index.columns.iter().enumerate() {
            if i != 0 {
                f.write_str(", ")?;
            }
            f.write_str(&key.column.name)?;
        }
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
