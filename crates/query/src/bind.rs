//! Bind SQL names to row slots and compile each statement into its execution shape.

use std::collections::HashSet;

use crate::PlannerError;
use crate::access::{ScanChoice, bound_join_outer, join_access, mutation_input, select_access};
use crate::expression::{Column, Expr, value_type};
use crate::plan::{
    Access, Assignment, Join, JoinAccess, Mutation, Plan, SchemaChange, Select, SortTerm, Source,
};
use crate::relational::{
    ColumnSchema, DataType, Database, ForeignKeyDefinition, InvalidArgumentError, RelationalError,
    TableSchema, TupleSchema, Value,
};
use crate::sql_parser::NumberKind;
use crate::sql_parser::parser::expr::{ColumnReference, Expression, Literal};
use crate::sql_parser::parser::op::Op;
use crate::sql_parser::parser::stmt::Statement;
use crate::sql_parser::parser::stmt::create_table::{ColumnConstraint, ColumnType};
use crate::sql_parser::parser::stmt::select::{Ordering, SelectQuery};

mod aggregate;

const MAX_JOINS: usize = 10;

pub async fn compile(
    database: &Database,
    statement: &Statement<'_>,
    params: &[Value],
) -> Result<Plan, PlannerError> {
    match statement {
        Statement::Select(query) => select(database, query, params).await.map(Plan::Select),
        Statement::Explain(inner) => {
            if !matches!(
                **inner,
                Statement::Select(_) | Statement::Update(_) | Statement::Delete(_)
            ) {
                return Err(PlannerError::UnsupportedStatement { statement: inner.to_string() });
            }
            Ok(Plan::Explain(crate::explain::describe(
                &Box::pin(compile(database, inner, params)).await?,
            )))
        }
        Statement::CreateTable(query) => Ok(Plan::Schema(SchemaChange::CreateTable {
            name: query.table_name.to_owned(),
            primary_key: query
                .primary_key
                .as_ref()
                .map(|key| key.0.iter().map(|&name| name.to_owned()).collect()),
            foreign_keys: query
                .foreign_keys
                .iter()
                .map(|key| ForeignKeyDefinition {
                    columns: key.columns.0.iter().map(|&name| name.to_owned()).collect(),
                    parent_table: key.parent_table.to_owned(),
                    parent_columns: key
                        .parent_columns
                        .0
                        .iter()
                        .map(|&name| name.to_owned())
                        .collect(),
                })
                .collect(),
            schema: TupleSchema {
                columns: query
                    .columns
                    .iter()
                    .map(|column| ColumnSchema {
                        name: column.name.to_owned(),
                        data_type: match column.column_type {
                            ColumnType::Int => DataType::Integer,
                            ColumnType::Float => DataType::Float,
                            ColumnType::Decimal { precision, scale } => {
                                DataType::Decimal { precision, scale }
                            }
                            ColumnType::Timestamp => DataType::Timestamp,
                            ColumnType::Char(width) => DataType::Char(width),
                            ColumnType::Text => DataType::Text,
                        },
                        nullable: column.constraints.contains(&ColumnConstraint::Nullable),
                        primary_key: column.constraints.contains(&ColumnConstraint::PrimaryKey),
                    })
                    .collect(),
            },
        })),
        Statement::CreateIndex(query) => {
            let table = lookup_table(database, query.table_name).await?;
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
                unique: query.unique,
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
            let table = lookup_table(database, query.table).await?;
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
                    row.0
                        .iter()
                        .zip(&columns)
                        .map(|(expr, &slot)| {
                            insert_value(expr, table.row.columns[slot].data_type, params)
                        })
                        .collect()
                })
                .collect::<Result<_, _>>()?;
            Ok(Plan::Insert { table, columns, rows })
        }
        Statement::Update(query) => {
            let table = lookup_table(database, query.table).await?;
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
                    let column = scope[0].column(slot, &table.row.columns[slot]);
                    let hint = (column.data_type == DataType::Float).then_some(DataType::Float);
                    Ok(Assignment {
                        column,
                        expression: bind_expr_as(&assignment.expression, &scope, hint, params)?
                            .fold(),
                    })
                })
                .collect::<Result<_, _>>()?;
            let predicate = bind_filter(query.where_clause.as_ref(), &scope, params)?;
            let input = mutation_input(database, &table, predicate).await?;
            Ok(Plan::Mutate { table, input, mutation: Mutation::Update(assignments) })
        }
        Statement::Delete(query) => {
            let table = lookup_table(database, query.table).await?;
            let scope = [Relation::base(&table, &table.name)];
            let predicate = bind_filter(query.where_clause.as_ref(), &scope, params)?;
            let input = mutation_input(database, &table, predicate).await?;
            Ok(Plan::Mutate { table, input, mutation: Mutation::Delete })
        }
    }
}

async fn select(
    database: &Database,
    query: &SelectQuery<'_>,
    params: &[Value],
) -> Result<Select, PlannerError> {
    let joins = query.joins.len();
    if joins > MAX_JOINS {
        return Err(PlannerError::TooManyJoins { joins, max: MAX_JOINS });
    }

    let base = match &query.table {
        Some(reference) => Some(lookup_table(database, reference.name).await?),
        None => None,
    };
    let mut joined = Vec::with_capacity(joins);
    for join in &query.joins {
        joined.push(lookup_table(database, join.table.name).await?);
    }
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
    let grouped = !query.group_by.is_empty() || query.columns.0.iter().any(aggregate::contains);
    let (aggregation, projection, columns) = if grouped {
        let (aggregation, projection, columns) = aggregate::bind(query, &scope, params, &mut sort)?;
        (Some(aggregation), projection, columns)
    } else {
        let projection = bind_projection(&query.columns.0, &scope, params)?;
        let columns = projection.iter().map(Expr::label).collect();
        (None, projection, columns)
    };
    if query.distinct {
        for term in &sort {
            if !projection
                .iter()
                .any(|expr| matches!(expr, Expr::Column(column) if column.slot == term.column.slot))
            {
                return Err(PlannerError::DistinctOrder { column: term.column.to_string() });
            }
        }
    }
    if query.limit == Some(0) || (empty && !grouped) {
        return Ok(Select::empty(columns));
    }
    let (source, predicate, ordered) = if empty {
        (Source::Empty, None, false)
    } else if let Some(mut table) = base {
        let mut joins = Vec::with_capacity(joined.len());
        for (table, (join, (start, predicate))) in
            joined.into_iter().zip(query.joins.iter().zip(conditions))
        {
            let access = join_access(database, &table, start, predicate.as_ref()).await?;
            joins.push(Join {
                table,
                qualifier: join.table.qualifier().to_owned(),
                prepend_inner: false,
                access,
                predicate,
            });
        }
        let mut outer_access = match joins.as_mut_slice() {
            [join] => bound_join_outer(database, &table, join, predicate.as_ref()).await?,
            _ => Access::Full,
        };
        if let Some(first) = joins.first_mut() {
            // Only the first pair has a single table on both sides. If the
            // right table has no probe, try using the left table as the inner.
            if matches!(first.access, JoinAccess::Full)
                && let Some(reference) = &query.table
            {
                let access = join_access(database, &table, 0, first.predicate.as_ref()).await?;
                if !matches!(access, JoinAccess::Full) {
                    std::mem::swap(&mut table, &mut first.table);
                    first.qualifier = reference.qualifier().to_owned();
                    first.access = access;
                    first.prepend_inner = true;
                    // Bounds were built for slots on the original left table.
                    outer_access = Access::Full;
                }
            }
            (Source::From { table, access: outer_access, joins }, predicate, false)
        } else {
            let order = if grouped { &[][..] } else { sort.as_slice() };
            match select_access(database, &table, predicate, order).await? {
                Some(ScanChoice { access, predicate, ordered }) => {
                    (Source::From { table, access, joins }, predicate, ordered)
                }
                None if !grouped => return Ok(Select::empty(columns)),
                None => (Source::Empty, None, false),
            }
        }
    } else {
        (Source::OneRow, predicate, false)
    };
    if ordered {
        sort.clear();
    }
    let identity = !grouped
        && projection.len() == width
        && projection
            .iter()
            .enumerate()
            .all(|(slot, expr)| matches!(expr, Expr::Column(column) if column.slot == slot));
    let projection = (!identity).then(|| projection.into_iter().map(Expr::fold).collect());
    Ok(Select {
        columns,
        source,
        predicate,
        aggregation,
        distinct: query.distinct,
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
            aggregation: None,
            distinct: false,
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
    bind_expr_as(expr, scope, None, params)
}

fn bind_expr_as(
    expr: &Expression<'_>,
    scope: &[Relation<'_>],
    hint: Option<DataType>,
    params: &[Value],
) -> Result<Expr, PlannerError> {
    match expr {
        Expression::Literal(literal) => literal_value(literal, hint).map(Expr::Literal),
        Expression::Parameter(index) => {
            let index = index.get();
            let value = params.get(index - 1).ok_or(PlannerError::UnboundParameter { index })?;
            Ok(Expr::Parameter { index, value: value.clone() })
        }
        Expression::ColumnReference(reference) => {
            bind_reference(reference, scope).map(Expr::Column)
        }
        Expression::UnaryOp((op, expr)) => {
            let hint = hint.filter(|ty| *op == Op::Sub && *ty == DataType::Float);
            Ok(Expr::Unary { op: *op, expr: Box::new(bind_expr_as(expr, scope, hint, params)?) })
        }
        Expression::BinaryOp((left, op, right)) => {
            let arithmetic = is_arithmetic(*op);
            let comparison = matches!(
                op,
                Op::EqualsEquals
                    | Op::NotEquals
                    | Op::LessThan
                    | Op::LessThanOrEqual
                    | Op::GreaterThan
                    | Op::GreaterThanOrEqual
            );
            let operand_hint = |operand: &Expression<'_>, peer: &Expression<'_>| match operand {
                Expression::Literal(Literal::String(_)) if comparison => {
                    literal_hint(peer, scope, params).filter(|ty| *ty == DataType::Timestamp)
                }
                Expression::Literal(Literal::Number(NumberKind::Decimal(_)))
                | Expression::UnaryOp((Op::Sub, _))
                | Expression::BinaryOp((_, Op::Add | Op::Sub | Op::Mul | Op::Div, _))
                    if arithmetic || comparison =>
                {
                    if arithmetic && hint == Some(DataType::Float) {
                        hint
                    } else {
                        literal_hint(peer, scope, params).filter(|ty| *ty == DataType::Float)
                    }
                }
                _ => None,
            };
            Ok(Expr::Binary {
                left: Box::new(bind_expr_as(left, scope, operand_hint(left, right), params)?),
                op: *op,
                right: Box::new(bind_expr_as(right, scope, operand_hint(right, left), params)?),
            })
        }
        _ => Err(unsupported_expr(expr)),
    }
}

fn is_arithmetic(op: Op) -> bool {
    matches!(op, Op::Add | Op::Sub | Op::Mul | Op::Div)
}

// Bare numeric text defaults to exact DECIMAL. A FLOAT operand (or FLOAT
// assignment target) can instead ask the binder to parse the literal as FLOAT.
// Typed values themselves are never implicitly converted between these families.
fn literal_hint(
    expr: &Expression<'_>,
    scope: &[Relation<'_>],
    params: &[Value],
) -> Option<DataType> {
    match expr {
        Expression::Parameter(index) => params.get(index.get() - 1).and_then(value_type),
        Expression::ColumnReference(reference) => {
            bind_reference(reference, scope).ok().map(|column| column.data_type)
        }
        Expression::Literal(Literal::Float(_)) => Some(DataType::Float),
        Expression::Literal(Literal::Timestamp(_)) => Some(DataType::Timestamp),
        Expression::UnaryOp((Op::Sub, inner)) => {
            literal_hint(inner, scope, params).filter(|ty| *ty == DataType::Float)
        }
        Expression::BinaryOp((left, op, right)) if is_arithmetic(*op) => [left, right]
            .into_iter()
            .any(|expr| literal_hint(expr, scope, params) == Some(DataType::Float))
            .then_some(DataType::Float),
        _ => None,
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

async fn lookup_table(database: &Database, name: &str) -> Result<TableSchema, PlannerError> {
    database.table_schema_by_name(name).await.map_err(|error| match error {
        RelationalError::InvalidArgument(InvalidArgumentError::TableNotFound { name }) => {
            PlannerError::TableNotFound { name }
        }
        other => PlannerError::Storage(other),
    })
}

fn literal_value(literal: &Literal<'_>, hint: Option<DataType>) -> Result<Value, PlannerError> {
    let float = |text: &str| {
        text.parse::<f32>()
            .ok()
            .filter(|value| value.is_finite())
            .map(Value::Float)
            .ok_or_else(|| PlannerError::FloatLiteral { literal: text.to_owned() })
    };
    match literal {
        Literal::String(text) if hint == Some(DataType::Timestamp) => timestamp_literal(text),
        Literal::String(value) => Ok(Value::String((*value).to_owned())),
        Literal::Number(NumberKind::Integer(value)) => Ok(Value::Integer(*value)),
        Literal::Number(NumberKind::Decimal(text)) if hint == Some(DataType::Float) => float(text),
        Literal::Number(NumberKind::Decimal(text)) => text
            .parse()
            .map(Value::Decimal)
            .map_err(|source| PlannerError::DecimalLiteral { literal: (*text).to_owned(), source }),
        Literal::Float(text) => float(text),
        Literal::Timestamp(text) => timestamp_literal(text),
        Literal::Boolean(value) => Ok(Value::Boolean(*value)),
        Literal::Null => Ok(Value::Null),
    }
}

fn timestamp_literal(text: &str) -> Result<Value, PlannerError> {
    text.parse()
        .map(Value::Timestamp)
        .map_err(|source| PlannerError::TimestampLiteral { literal: text.to_owned(), source })
}

fn insert_value(
    expr: &Expression<'_>,
    target: DataType,
    params: &[Value],
) -> Result<Value, PlannerError> {
    let hint = (target == DataType::Float).then_some(DataType::Float);
    // INSERT accepts literals and parameters, including their signed numeric forms.
    let scalar = match expr {
        Expression::Literal(_) | Expression::Parameter(_) => true,
        Expression::UnaryOp((Op::Sub, operand)) => matches!(
            **operand,
            Expression::Literal(Literal::Number(_) | Literal::Float(_)) | Expression::Parameter(_)
        ),
        _ => false,
    };
    if scalar && let Expr::Literal(value) = bind_expr_as(expr, &[], hint, params)?.fold() {
        return Ok(value);
    }
    Err(unsupported_expr(expr))
}

fn unsupported_expr(expr: &Expression<'_>) -> PlannerError {
    match expr {
        Expression::AggregateFunction(aggregate) => {
            PlannerError::AggregateNotAllowed { function: aggregate.kind.to_string() }
        }
        Expression::Wildcard => PlannerError::UnsupportedWildcardPosition,
        _ => PlannerError::UnsupportedExpression { expression: expr.to_string() },
    }
}
