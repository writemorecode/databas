//! Bind SQL names to row slots and compile each statement into its execution shape.

use std::collections::HashSet;

use crate::PlannerError;
use crate::access::{ScanChoice, join_access, select_access, table_filter};
use crate::expression::{Column, Expr};
use crate::plan::{
    Access, Assignment, Join, JoinAccess, Mutation, Plan, SchemaChange, Select, SortTerm, Source,
};
use crate::relational::{
    ColumnSchema, DataType, Database, InvalidArgumentError, RelationalError, TableSchema,
    TupleSchema, Value,
};
use crate::sql_parser::NumberKind;
use crate::sql_parser::parser::expr::{ColumnReference, Expression, Literal};
use crate::sql_parser::parser::op::Op;
use crate::sql_parser::parser::stmt::Statement;
use crate::sql_parser::parser::stmt::create_table::{ColumnConstraint, ColumnType};
use crate::sql_parser::parser::stmt::select::{Ordering, SelectQuery};

const MAX_JOINS: usize = 10;

pub fn compile(
    database: &Database,
    statement: &Statement<'_>,
    params: &[Value],
) -> Result<Plan, PlannerError> {
    match statement {
        Statement::Select(query) => select(database, query, params).map(Plan::Select),
        Statement::Explain(inner) => {
            if !matches!(
                **inner,
                Statement::Select(_) | Statement::Update(_) | Statement::Delete(_)
            ) {
                return Err(PlannerError::UnsupportedStatement { statement: inner.to_string() });
            }
            Ok(Plan::Explain(crate::explain::describe(&compile(database, inner, params)?)))
        }
        Statement::CreateTable(query) => Ok(Plan::Schema(SchemaChange::CreateTable {
            name: query.table_name.to_owned(),
            schema: TupleSchema {
                columns: query
                    .columns
                    .iter()
                    .map(|column| ColumnSchema {
                        name: column.name.to_owned(),
                        data_type: match column.column_type {
                            ColumnType::Int => DataType::Integer,
                            ColumnType::Float => DataType::Float,
                            ColumnType::Text => DataType::Text,
                        },
                        nullable: column.constraints.contains(&ColumnConstraint::Nullable),
                        primary_key: column.constraints.contains(&ColumnConstraint::PrimaryKey),
                    })
                    .collect(),
            },
        })),
        Statement::CreateIndex(query) => {
            let table = lookup_table(database, query.table_name)?;
            let columns = distinct_columns(&table, &query.columns.0, |column| {
                PlannerError::DuplicateIndexColumn { column }
            })?
            .into_iter()
            .map(|slot| table.row.columns[slot].name.clone())
            .collect();
            Ok(Plan::Schema(SchemaChange::CreateIndex {
                name: query.index_name.to_owned(),
                table: table.name,
                columns,
            }))
        }
        // DROP target resolution is performed under the DDL gate.
        Statement::DropTable { name } => {
            Ok(Plan::Schema(SchemaChange::DropTable((*name).to_owned())))
        }
        Statement::DropIndex { name } => {
            Ok(Plan::Schema(SchemaChange::DropIndex((*name).to_owned())))
        }
        Statement::Insert(query) => {
            let table = lookup_table(database, query.table)?;
            let columns = distinct_columns(&table, &query.columns.0, |column| {
                PlannerError::DuplicateInsertColumn { column }
            })?;
            let rows = query
                .values
                .0
                .iter()
                .map(|row| {
                    if row.0.len() != columns.len() {
                        return Err(PlannerError::InsertColumnValueCount {
                            columns: columns.len(),
                            values: row.0.len(),
                        });
                    }
                    row.0.iter().map(|expr| insert_value(expr, params)).collect()
                })
                .collect::<Result<_, _>>()?;
            Ok(Plan::Insert { table, columns, rows })
        }
        Statement::Update(query) => {
            let table = lookup_table(database, query.table)?;
            let scope = [Relation::base(&table, &table.name)];
            let mut seen = HashSet::new();
            let assignments = query
                .assignments
                .0
                .iter()
                .map(|assignment| {
                    let name = assignment.column;
                    if !seen.insert(name) {
                        return Err(PlannerError::DuplicateUpdateColumn {
                            column: name.to_owned(),
                        });
                    }
                    let slot = column_slot(&table, name)?;
                    if table.row.columns[slot].primary_key {
                        return Err(PlannerError::PrimaryKeyUpdate { column: name.to_owned() });
                    }
                    Ok(Assignment {
                        column: scope[0].column(slot, &table.row.columns[slot]),
                        expression: bind_expr(&assignment.expression, &scope, params)?.fold(),
                    })
                })
                .collect::<Result<_, _>>()?;
            let predicate = bind_filter(query.where_clause.as_ref(), &scope, params)?;
            let input = table_filter(&table, predicate);
            Ok(Plan::Mutate { table, input, mutation: Mutation::Update(assignments) })
        }
        Statement::Delete(query) => {
            let table = lookup_table(database, query.table)?;
            let scope = [Relation::base(&table, &table.name)];
            let predicate = bind_filter(query.where_clause.as_ref(), &scope, params)?;
            let input = table_filter(&table, predicate);
            Ok(Plan::Mutate { table, input, mutation: Mutation::Delete })
        }
    }
}

fn select(
    database: &Database,
    query: &SelectQuery<'_>,
    params: &[Value],
) -> Result<Select, PlannerError> {
    let joins = query.joins.len();
    if joins > MAX_JOINS {
        return Err(PlannerError::TooManyJoins { joins, max: MAX_JOINS });
    }

    let base =
        query.table.as_ref().map(|reference| lookup_table(database, reference.name)).transpose()?;
    let joined = query
        .joins
        .iter()
        .map(|join| lookup_table(database, join.table.name))
        .collect::<Result<Vec<_>, _>>()?;
    let mut scope = Vec::with_capacity(joined.len() + usize::from(base.is_some()));
    if let Some((table, reference)) = base.as_ref().zip(query.table.as_ref()) {
        scope.push(Relation::base(table, reference.qualifier()));
    }

    // Bind each ON clause against just the relations visible at that join.
    let mut conditions = Vec::with_capacity(joined.len());
    let mut width = base.as_ref().map_or(0, |table| table.row.columns.len());
    let mut empty = query.limit == Some(0);
    for (join, table) in query.joins.iter().zip(&joined) {
        let qualifier = join.table.qualifier();
        if scope.iter().any(|source| source.qualifier == qualifier) {
            return Err(PlannerError::DuplicateTableQualifier { qualifier: qualifier.to_owned() });
        }
        scope.push(Relation { table, qualifier, start: width });
        let condition = bind_filter(Some(&join.condition), &scope, params)?;
        empty |= condition.as_ref().is_some_and(is_false);
        conditions.push((width, condition));
        width += table.row.columns.len();
    }
    let predicate = bind_filter(query.where_clause.as_ref(), &scope, params)?;
    empty |= predicate.as_ref().is_some_and(is_false);
    let mut sort = bind_order(query, &scope)?;
    let projection = bind_projection(&query.columns.0, &scope, params)?;
    let columns = projection.iter().map(Expr::label).collect();
    if empty {
        return Ok(Select::empty(columns));
    }
    let (source, predicate, ordered) = if let Some(mut table) = base {
        let mut joins = joined
            .into_iter()
            .zip(query.joins.iter().zip(conditions))
            .map(|(table, (join, (start, predicate)))| {
                let access = join_access(database, &table, start, predicate.as_ref())?;
                Ok(Join {
                    table,
                    qualifier: join.table.qualifier().to_owned(),
                    prepend_inner: false,
                    access,
                    predicate,
                })
            })
            .collect::<Result<Vec<_>, PlannerError>>()?;
        // WHERE belongs after all ON predicates: moving it to the outer scan
        // could skip errors that would otherwise be evaluated by a join.
        if let Some(first) = joins.first_mut() {
            // Only the first pair has a single table on both sides. If the
            // right table has no probe, try using the left table as the inner.
            if matches!(first.access, JoinAccess::Full)
                && let Some(reference) = &query.table
            {
                let access = join_access(database, &table, 0, first.predicate.as_ref())?;
                if !matches!(access, JoinAccess::Full) {
                    std::mem::swap(&mut table, &mut first.table);
                    first.qualifier = reference.qualifier().to_owned();
                    first.access = access;
                    first.prepend_inner = true;
                }
            }
            (Source::From { table, access: Access::Full, joins }, predicate, false)
        } else {
            let order = match sort.as_slice() {
                [term] => Some(term),
                _ => None,
            };
            let Some(ScanChoice { access, predicate, ordered }) =
                select_access(database, &table, predicate, order)?
            else {
                return Ok(Select::empty(columns));
            };
            (Source::From { table, access, joins }, predicate, ordered)
        }
    } else {
        (Source::OneRow, predicate, false)
    };
    if ordered {
        sort.clear();
    }
    let identity = projection.len() == width
        && projection
            .iter()
            .enumerate()
            .all(|(slot, expr)| matches!(expr, Expr::Column(column) if column.slot == slot));
    let projection = (!identity).then(|| projection.into_iter().map(Expr::fold).collect());
    Ok(Select {
        columns,
        source,
        predicate,
        sort,
        projection,
        offset: query.offset.unwrap_or(0),
        limit: query.limit,
    })
}

impl Select {
    fn empty(columns: Vec<String>) -> Self {
        Self {
            columns,
            source: Source::Empty,
            predicate: None,
            sort: Vec::new(),
            projection: None,
            offset: 0,
            limit: None,
        }
    }
}

fn is_false(expr: &Expr) -> bool {
    matches!(expr, Expr::Literal(Value::Boolean(false)))
}

fn bind_filter(
    expr: Option<&Expression<'_>>,
    scope: &[Relation<'_>],
    params: &[Value],
) -> Result<Option<Expr>, PlannerError> {
    let predicate = expr.map(|expr| bind_expr(expr, scope, params).map(Expr::fold)).transpose()?;
    Ok(predicate.filter(|expr| !matches!(expr, Expr::Literal(Value::Boolean(true)))))
}

fn bind_order(
    query: &SelectQuery<'_>,
    scope: &[Relation<'_>],
) -> Result<Vec<SortTerm>, PlannerError> {
    let Some(order) = &query.order_by else { return Ok(Vec::new()) };
    if order.terms.is_empty() {
        return Err(PlannerError::OrderByTermCount { terms: 0 });
    }
    order
        .terms
        .iter()
        .map(|term| {
            Ok(SortTerm {
                column: bind_reference(&term.column, scope)?,
                direction: term.order.clone().unwrap_or(Ordering::Ascending),
            })
        })
        .collect()
}

fn bind_projection(
    expressions: &[Expression<'_>],
    scope: &[Relation<'_>],
    params: &[Value],
) -> Result<Vec<Expr>, PlannerError> {
    let mut projection = Vec::with_capacity(expressions.len());
    for expr in expressions {
        if matches!(expr, Expression::Wildcard) {
            if scope.is_empty() {
                return Err(PlannerError::WildcardRequiresTable);
            }
            for source in scope {
                projection.extend(
                    source
                        .table
                        .row
                        .columns
                        .iter()
                        .enumerate()
                        .map(|(slot, schema)| Expr::Column(source.column(slot, schema))),
                );
            }
        } else {
            projection.push(bind_expr(expr, scope, params)?);
        }
    }
    Ok(projection)
}

fn bind_expr(
    expr: &Expression<'_>,
    scope: &[Relation<'_>],
    params: &[Value],
) -> Result<Expr, PlannerError> {
    match expr {
        Expression::Literal(literal) => Ok(Expr::Literal(literal_value(literal))),
        Expression::Parameter(index) => {
            let index = index.get();
            let value = params.get(index - 1).ok_or(PlannerError::UnboundParameter { index })?;
            Ok(Expr::Parameter { index, value: value.clone() })
        }
        Expression::ColumnReference(reference) => {
            bind_reference(reference, scope).map(Expr::Column)
        }
        Expression::UnaryOp((op, expr)) => {
            Ok(Expr::Unary { op: *op, expr: Box::new(bind_expr(expr, scope, params)?) })
        }
        Expression::BinaryOp((left, op, right)) => Ok(Expr::Binary {
            left: Box::new(bind_expr(left, scope, params)?),
            op: *op,
            right: Box::new(bind_expr(right, scope, params)?),
        }),
        _ => Err(unsupported_expr(expr)),
    }
}

struct Relation<'a> {
    table: &'a TableSchema,
    qualifier: &'a str,
    start: usize,
}

impl<'a> Relation<'a> {
    fn base(table: &'a TableSchema, qualifier: &'a str) -> Self {
        Self { table, qualifier, start: 0 }
    }

    fn column(&self, slot: usize, schema: &ColumnSchema) -> Column {
        Column {
            slot: self.start + slot,
            qualifier: self.qualifier.to_owned(),
            name: schema.name.clone(),
            data_type: schema.data_type,
            nullable: schema.nullable,
        }
    }
}

fn bind_reference(
    reference: &ColumnReference<'_>,
    scope: &[Relation<'_>],
) -> Result<Column, PlannerError> {
    let name = reference.column;
    if let Some(qualifier) = reference.table {
        let source = scope
            .iter()
            .find(|source| source.qualifier == qualifier)
            .ok_or_else(|| PlannerError::TableNotInScope { table: qualifier.to_owned() })?;
        return find_column(source.table, name)
            .map(|(slot, schema)| source.column(slot, schema))
            .ok_or_else(|| column_not_found(name));
    }
    let mut found = scope.iter().filter_map(|source| {
        find_column(source.table, name).map(|(slot, schema)| (source, slot, schema))
    });
    let (source, slot, schema) = found.next().ok_or_else(|| column_not_found(name))?;
    if found.next().is_some() {
        return Err(PlannerError::AmbiguousColumn { column: name.to_owned() });
    }
    Ok(source.column(slot, schema))
}

fn distinct_columns(
    table: &TableSchema,
    names: &[&str],
    duplicate: impl Fn(String) -> PlannerError,
) -> Result<Vec<usize>, PlannerError> {
    let mut seen = HashSet::with_capacity(names.len());
    names
        .iter()
        .map(|&name| {
            if !seen.insert(name) {
                return Err(duplicate(name.to_owned()));
            }
            column_slot(table, name)
        })
        .collect()
}

fn column_slot(table: &TableSchema, name: &str) -> Result<usize, PlannerError> {
    find_column(table, name).map(|(slot, _)| slot).ok_or_else(|| column_not_found(name))
}

fn find_column<'a>(table: &'a TableSchema, name: &str) -> Option<(usize, &'a ColumnSchema)> {
    table.row.columns.iter().enumerate().find(|(_, schema)| schema.name == name)
}

fn column_not_found(column: &str) -> PlannerError {
    PlannerError::ColumnNotFound { column: column.to_owned() }
}

fn lookup_table(database: &Database, name: &str) -> Result<TableSchema, PlannerError> {
    database.table_schema_by_name(name).map_err(|error| match error {
        RelationalError::InvalidArgument(InvalidArgumentError::TableNotFound { name }) => {
            PlannerError::TableNotFound { name }
        }
        other => PlannerError::Storage(other),
    })
}

fn literal_value(literal: &Literal<'_>) -> Value {
    match literal {
        Literal::String(value) => Value::String((*value).to_owned()),
        Literal::Number(NumberKind::Integer(value)) => Value::Integer(*value),
        Literal::Number(NumberKind::Float(value)) => Value::Float(*value),
        Literal::Boolean(value) => Value::Boolean(*value),
        Literal::Null => Value::Null,
    }
}

fn insert_value(expr: &Expression<'_>, params: &[Value]) -> Result<Value, PlannerError> {
    // INSERT accepts scalar inputs, including the parser's unary-minus form
    // for signed numeric literals (and likewise for bound numeric parameters).
    let scalar = match expr {
        Expression::Literal(_) | Expression::Parameter(_) => true,
        Expression::UnaryOp((Op::Sub, operand)) => {
            matches!(**operand, Expression::Literal(Literal::Number(_)) | Expression::Parameter(_))
        }
        _ => false,
    };
    if scalar && let Expr::Literal(value) = bind_expr(expr, &[], params)?.fold() {
        return Ok(value);
    }
    Err(unsupported_expr(expr))
}

fn unsupported_expr(expr: &Expression<'_>) -> PlannerError {
    match expr {
        Expression::AggregateFunction(aggregate) => {
            PlannerError::UnsupportedAggregate { function: aggregate.kind.to_string() }
        }
        Expression::Wildcard => PlannerError::UnsupportedWildcardPosition,
        _ => PlannerError::UnsupportedExpression { expression: expr.to_string() },
    }
}
