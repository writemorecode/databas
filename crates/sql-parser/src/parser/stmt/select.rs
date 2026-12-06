use std::fmt::Display;

use crate::{
    error::{SQLError, SQLErrorKind},
    lexer::{
        token::Token,
        token_kind::{Keyword, TokenKind},
    },
    parser::{
        Parser,
        expr::{ColumnReference, Expression},
        stmt::lists::ExpressionList,
    },
};
#[derive(Debug, PartialEq, Clone)]
pub enum Ordering {
    Ascending,
    Descending,
}

impl Display for Ordering {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Ordering::Ascending => write!(f, "ASC"),
            Ordering::Descending => write!(f, "DESC"),
        }
    }
}

#[derive(Debug, PartialEq, Clone, Copy)]
pub enum JoinType {
    Inner,
}

impl Display for JoinType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JoinType::Inner => write!(f, "INNER"),
        }
    }
}

#[derive(Debug, PartialEq)]
pub struct TableReference<'a> {
    pub name: &'a str,
    pub(crate) alias: Option<&'a str>,
}

impl TableReference<'_> {
    pub fn qualifier(&self) -> &str {
        self.alias.unwrap_or(self.name)
    }
}

impl Display for TableReference<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.name)?;
        if let Some(alias) = self.alias {
            write!(f, " AS {}", alias)?;
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq)]
pub struct Join<'a> {
    pub join_type: JoinType,
    pub table: TableReference<'a>,
    pub condition: Box<Expression<'a>>,
}

impl Display for Join<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} JOIN {} ON {}", self.join_type, self.table, self.condition)
    }
}

#[derive(Debug, PartialEq)]
pub struct OrderByTerm<'a> {
    pub column: ColumnReference<'a>,
    pub order: Option<Ordering>,
}

impl Display for OrderByTerm<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if let Some(table) = self.column.table {
            write!(f, "{}.", table)?;
        }
        write!(f, "{}", self.column.column)?;

        if let Some(ref order) = self.order {
            write!(f, " {}", order)?;
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq)]
pub struct OrderBy<'a> {
    pub terms: Vec<OrderByTerm<'a>>,
}

impl<'a> Parser<'a> {
    fn parse_order_by(&mut self) -> Result<Option<OrderBy<'a>>, SQLError<'a>> {
        let Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Order), .. })) = self.lexer.peek()
        else {
            return Ok(None);
        };
        self.lexer.next();
        self.lexer.expect_token(TokenKind::Keyword(Keyword::By))?;
        let terms = self.parse_comma_separated_list(super::super::Parser::parse_order_by_term)?;

        Ok(Some(OrderBy { terms }))
    }

    fn parse_order_by_term(&mut self) -> Result<OrderByTerm<'a>, SQLError<'a>> {
        let column = self.parse_identifier()?;
        let column = self.parse_column_reference(column)?;
        let order = match self.lexer.peek() {
            Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Asc), .. })) => {
                self.lexer.next();
                Some(Ordering::Ascending)
            }
            Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Desc), .. })) => {
                self.lexer.next();
                Some(Ordering::Descending)
            }
            _ => None,
        };

        Ok(OrderByTerm { column, order })
    }
}

impl Display for OrderBy<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let terms = self.terms.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ");
        write!(f, "{terms}")
    }
}
#[derive(Debug, Default, PartialEq)]
pub struct SelectQuery<'a> {
    pub columns: ExpressionList<'a>,
    pub distinct: bool,
    pub group_by: Vec<Expression<'a>>,
    pub table: Option<TableReference<'a>>,
    pub joins: Vec<Join<'a>>,
    pub where_clause: Option<Expression<'a>>,
    pub order_by: Option<OrderBy<'a>>,
    pub limit: Option<u32>,
    pub offset: Option<u32>,
}

impl Display for SelectQuery<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SELECT {}{}", if self.distinct { "DISTINCT " } else { "" }, self.columns)?;

        if let Some(table) = &self.table {
            write!(f, " FROM {}", table)?;
            for join in &self.joins {
                write!(f, " {}", join)?;
            }
        }
        if let Some(ref where_clause) = self.where_clause {
            write!(f, " WHERE {}", where_clause)?;
        }

        if !self.group_by.is_empty() {
            write!(
                f,
                " GROUP BY {}",
                self.group_by.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
            )?;
        }

        if let Some(ref order_by_clause) = self.order_by {
            write!(f, " ORDER BY {}", order_by_clause)?;
        }

        if let Some(ref limit) = self.limit {
            write!(f, " LIMIT {}", limit)?;
        }

        if let Some(ref offset) = self.offset {
            write!(f, " OFFSET {}", offset)?;
        }

        write!(f, ";")
    }
}

impl<'a> Parser<'a> {
    pub(crate) fn parse_select_query(&mut self) -> Result<SelectQuery<'a>, SQLError<'a>> {
        let distinct = matches!(
            self.lexer.peek(),
            Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Distinct), .. }))
        );
        if distinct {
            self.lexer.next();
        }
        let columns = match self.parse_expression_list() {
            Err(SQLError { kind: SQLErrorKind::UnexpectedEnd, pos }) => {
                return Err(SQLError { kind: SQLErrorKind::ExpectedExpression, pos });
            }
            Ok(cols) => cols,
            Err(err) => return Err(err),
        };

        let table = if let Some(Ok(Token { kind: TokenKind::Keyword(Keyword::From), .. })) =
            self.lexer.peek()
        {
            self.lexer.next();
            Some(self.parse_table_reference()?)
        } else {
            None
        };

        let joins = if table.is_some() { self.parse_joins()? } else { Vec::new() };

        let where_clause =
            if let Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Where), .. })) =
                self.lexer.peek()
            {
                self.lexer.next();
                Some(self.expr_bp(0)?)
            } else {
                None
            };

        let group_by = if matches!(
            self.lexer.peek(),
            Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Group), .. }))
        ) {
            self.lexer.next();
            self.lexer.expect_token(TokenKind::Keyword(Keyword::By))?;
            self.parse_expression_list()?.0
        } else {
            Vec::new()
        };
        let order_by = self.parse_order_by()?;

        let limit = if let Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Limit), .. })) =
            self.lexer.peek()
        {
            self.lexer.next();
            self.parse_non_negative_integer()?
        } else {
            None
        };

        let offset = if let Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Offset), .. })) =
            self.lexer.peek()
        {
            self.lexer.next();
            self.parse_non_negative_integer()?
        } else {
            None
        };

        self.lexer.expect_token(TokenKind::Semicolon).map_err(|err| match err {
            SQLError { kind: SQLErrorKind::UnexpectedEnd, pos } => {
                SQLError { kind: SQLErrorKind::ExpectedCommaOrSemicolon, pos }
            }
            err => err,
        })?;

        Ok(SelectQuery {
            columns,
            distinct,
            group_by,
            table,
            joins,
            where_clause,
            order_by,
            limit,
            offset,
        })
    }

    fn parse_joins(&mut self) -> Result<Vec<Join<'a>>, SQLError<'a>> {
        let mut joins = Vec::new();

        loop {
            let join_type = match self.lexer.peek() {
                Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Join), .. })) => {
                    self.lexer.next();
                    JoinType::Inner
                }
                Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Inner), .. })) => {
                    self.lexer.next();
                    self.lexer.expect_token(TokenKind::Keyword(Keyword::Join))?;
                    JoinType::Inner
                }
                _ => break,
            };

            let table = self.parse_table_reference()?;
            self.lexer.expect_token(TokenKind::Keyword(Keyword::On))?;

            let condition = self.expr_bp(0)?;

            joins.push(Join { join_type, table, condition: Box::new(condition) });
        }

        Ok(joins)
    }

    fn parse_table_reference(&mut self) -> Result<TableReference<'a>, SQLError<'a>> {
        let name = self.parse_identifier()?;
        let alias = if let Some(Ok(Token { kind: TokenKind::Keyword(Keyword::As), .. })) =
            self.lexer.peek()
        {
            self.lexer.next();
            Some(self.parse_identifier()?)
        } else {
            None
        };
        Ok(TableReference { name, alias })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        error::{SQLError, SQLErrorKind},
        lexer::token_kind::{Keyword, TokenKind},
        parser::{Parser, op::Op, stmt::Statement::Select},
    };

    #[test]
    fn test_parse_select_query() {
        let s = "SELECT abc, def, ghi;";
        let mut parser = Parser::new(s);
        let expected_query = SelectQuery {
            distinct: false,
            group_by: vec![],
            columns: ExpressionList(vec![
                Expression::column("abc"),
                Expression::column("def"),
                Expression::column("ghi"),
            ]),
            table: None,
            joins: vec![],
            where_clause: None,
            order_by: None,
            limit: None,
            offset: None,
        };
        let expected = Select(expected_query);
        assert_eq!(Ok(expected), parser.stmt());
    }

    #[test]
    fn test_parse_select_query_with_from_table() {
        let s = "SELECT abc, def, ghi FROM big_table;";
        let mut parser = Parser::new(s);
        let expected_query = SelectQuery {
            distinct: false,
            group_by: vec![],
            columns: ExpressionList(vec![
                Expression::column("abc"),
                Expression::column("def"),
                Expression::column("ghi"),
            ]),
            table: Some(TableReference { name: "big_table", alias: None }),
            joins: vec![],
            where_clause: None,
            order_by: None,
            limit: None,
            offset: None,
        };
        let expected = Select(expected_query);
        assert_eq!(Ok(expected), parser.stmt());
    }

    #[test]
    fn test_parse_select_query_with_aliased_table_references() {
        let sql =
            "SELECT c.id, o.total FROM customers AS c JOIN orders AS o ON c.id == o.customer_id;";
        let mut parser = Parser::new(sql);
        let expected_query = SelectQuery {
            distinct: false,
            group_by: vec![],
            columns: ExpressionList(vec![
                Expression::qualified_column("c", "id"),
                Expression::qualified_column("o", "total"),
            ]),
            table: Some(TableReference { name: "customers", alias: Some("c") }),
            joins: vec![Join {
                join_type: JoinType::Inner,
                table: TableReference { name: "orders", alias: Some("o") },
                condition: Box::new(Expression::BinaryOp((
                    Box::new(Expression::qualified_column("c", "id")),
                    Op::EqualsEquals,
                    Box::new(Expression::qualified_column("o", "customer_id")),
                ))),
            }],
            where_clause: None,
            order_by: None,
            limit: None,
            offset: None,
        };

        let parsed = parser.stmt();
        assert_eq!(Ok(Select(expected_query)), parsed);
    }

    #[test]
    fn test_parse_select_query_with_from_table_and_where_clause() {
        let s = "SELECT abc, def, ghi FROM some_table WHERE abc < def;";
        let mut parser = Parser::new(s);
        let expected_query = SelectQuery {
            distinct: false,
            group_by: vec![],
            columns: ExpressionList(vec![
                Expression::column("abc"),
                Expression::column("def"),
                Expression::column("ghi"),
            ]),
            table: Some(TableReference { name: "some_table", alias: None }),
            joins: vec![],
            where_clause: Some(Expression::BinaryOp((
                Box::new(Expression::column("abc")),
                Op::LessThan,
                Box::new(Expression::column("def")),
            ))),
            order_by: None,
            limit: None,
            offset: None,
        };
        let expected = Select(expected_query);
        assert_eq!(Ok(expected), parser.stmt());
    }

    #[test]
    fn test_parse_select_query_with_multiple_joins() {
        let s = "SELECT users.id, orders.total, products.name FROM users JOIN orders ON users.id == orders.user_id INNER JOIN products ON orders.product_id == products.id;";
        let mut parser = Parser::new(s);
        let expected_query = SelectQuery {
            distinct: false,
            group_by: vec![],
            columns: ExpressionList(vec![
                Expression::qualified_column("users", "id"),
                Expression::qualified_column("orders", "total"),
                Expression::qualified_column("products", "name"),
            ]),
            table: Some(TableReference { name: "users", alias: None }),
            joins: vec![
                Join {
                    join_type: JoinType::Inner,
                    table: TableReference { name: "orders", alias: None },
                    condition: Box::new(Expression::BinaryOp((
                        Box::new(Expression::qualified_column("users", "id")),
                        Op::EqualsEquals,
                        Box::new(Expression::qualified_column("orders", "user_id")),
                    ))),
                },
                Join {
                    join_type: JoinType::Inner,
                    table: TableReference { name: "products", alias: None },
                    condition: Box::new(Expression::BinaryOp((
                        Box::new(Expression::qualified_column("orders", "product_id")),
                        Op::EqualsEquals,
                        Box::new(Expression::qualified_column("products", "id")),
                    ))),
                },
            ],
            where_clause: None,
            order_by: None,
            limit: None,
            offset: None,
        };

        assert_eq!(Ok(Select(expected_query)), parser.stmt());
    }

    #[test]
    fn test_parse_select_query_without_from() {
        let s = "SELECT 3 WHERE 1;";
        let mut parser = Parser::new(s);
        let expected_query = SelectQuery {
            distinct: false,
            group_by: vec![],
            columns: ExpressionList(vec![Expression::from(3)]),
            table: None,
            joins: vec![],
            where_clause: Some(Expression::from(1)),
            order_by: None,
            limit: None,
            offset: None,
        };
        let expected = Select(expected_query);
        assert_eq!(Ok(expected), parser.stmt());
    }

    #[test]
    fn test_parse_invalid_select_query() {
        let s = "SELECT";
        let mut parser = Parser::new(s);
        let expected = Err(SQLError::new(SQLErrorKind::ExpectedExpression, 6));
        assert_eq!(expected, parser.stmt());

        let s = "SELECT 1";
        let mut parser = Parser::new(s);
        let expected = Err(SQLError::new(SQLErrorKind::ExpectedCommaOrSemicolon, 8));
        assert_eq!(expected, parser.stmt());

        let s = "SELECT 1,";
        let mut parser = Parser::new(s);
        let expected = Err(SQLError::new(SQLErrorKind::ExpectedExpression, 9));
        assert_eq!(expected, parser.stmt());
    }

    #[test]
    fn test_parse_select_query_with_order_by() {
        let s = "SELECT foo FROM bar WHERE baz ORDER BY qax, quux DESC;";
        let mut parser = Parser::new(s);
        let expected_query = SelectQuery {
            distinct: false,
            group_by: vec![],
            columns: ExpressionList(vec![Expression::column("foo")]),
            table: Some(TableReference { name: "bar", alias: None }),
            joins: vec![],
            where_clause: Some(Expression::column("baz")),
            order_by: Some(OrderBy {
                terms: vec![
                    OrderByTerm {
                        column: ColumnReference { table: None, column: "qax" },
                        order: None,
                    },
                    OrderByTerm {
                        column: ColumnReference { table: None, column: "quux" },
                        order: Some(Ordering::Descending),
                    },
                ],
            }),
            limit: None,
            offset: None,
        };
        let expected = Select(expected_query);
        assert_eq!(Ok(expected), parser.stmt());

        let s = "SELECT foo FROM bar WHERE baz ORDER BY qax ASC;";
        let mut parser = Parser::new(s);
        let expected_query = SelectQuery {
            distinct: false,
            group_by: vec![],
            columns: ExpressionList(vec![Expression::column("foo")]),
            table: Some(TableReference { name: "bar", alias: None }),
            joins: vec![],
            where_clause: Some(Expression::column("baz")),
            order_by: Some(OrderBy {
                terms: vec![OrderByTerm {
                    column: ColumnReference { table: None, column: "qax" },
                    order: Some(Ordering::Ascending),
                }],
            }),
            limit: None,
            offset: None,
        };
        let expected = Select(expected_query);
        assert_eq!(Ok(expected), parser.stmt());
    }

    #[test]
    fn test_parse_select_query_rejects_order_by_expression() {
        let s = "SELECT foo FROM bar ORDER BY qax + 1 ASC;";
        let mut parser = Parser::new(s);
        assert!(parser.stmt().is_err());
    }

    #[test]
    fn test_parse_select_query_with_limit() {
        let s = "SELECT foo FROM bar LIMIT 5;";
        let mut parser = Parser::new(s);
        let expected_query = SelectQuery {
            distinct: false,
            group_by: vec![],
            columns: ExpressionList(vec![Expression::column("foo")]),
            table: Some(TableReference { name: "bar", alias: None }),
            joins: vec![],
            where_clause: None,
            order_by: None,
            limit: Some(5),
            offset: None,
        };
        let expected = Select(expected_query);
        assert_eq!(Ok(expected), parser.stmt());

        let s = "SELECT foo FROM bar WHERE baz ORDER BY qux LIMIT 10;";
        let mut parser = Parser::new(s);
        let expected_query = SelectQuery {
            distinct: false,
            group_by: vec![],
            columns: ExpressionList(vec![Expression::column("foo")]),
            table: Some(TableReference { name: "bar", alias: None }),
            joins: vec![],
            where_clause: Some(Expression::column("baz")),
            order_by: Some(OrderBy {
                terms: vec![OrderByTerm {
                    column: ColumnReference { table: None, column: "qux" },
                    order: None,
                }],
            }),
            limit: Some(10),
            offset: None,
        };
        let expected = Select(expected_query);
        assert_eq!(Ok(expected), parser.stmt());

        let s = "SELECT foo LIMIT -1;";
        let mut parser = Parser::new(s);
        let expected = SQLError::new(SQLErrorKind::ExpectedNonNegativeInteger { got: -1 }, 17);
        assert_eq!(Err(expected), parser.stmt());
    }

    #[test]
    fn test_parse_select_query_with_offset() {
        let s = "SELECT foo FROM bar OFFSET 5;";
        let mut parser = Parser::new(s);
        let expected_query = SelectQuery {
            distinct: false,
            group_by: vec![],
            columns: ExpressionList(vec![Expression::column("foo")]),
            table: Some(TableReference { name: "bar", alias: None }),
            joins: vec![],
            where_clause: None,
            order_by: None,
            limit: None,
            offset: Some(5),
        };
        let expected = Select(expected_query);
        assert_eq!(Ok(expected), parser.stmt());

        let s = "SELECT foo FROM bar LIMIT 10 OFFSET 5;";
        let mut parser = Parser::new(s);
        let expected_query = SelectQuery {
            distinct: false,
            group_by: vec![],
            columns: ExpressionList(vec![Expression::column("foo")]),
            table: Some(TableReference { name: "bar", alias: None }),
            joins: vec![],
            where_clause: None,
            order_by: None,
            limit: Some(10),
            offset: Some(5),
        };
        let expected = Select(expected_query);
        assert_eq!(Ok(expected), parser.stmt());
    }

    #[test]
    fn test_parse_select_with_invalid_table_name() {
        let s = "SELECT col FROM table;";
        let mut parser = Parser::new(s);
        let got = parser.stmt();
        let expected = SQLError {
            kind: SQLErrorKind::ExpectedIdentifier { got: TokenKind::Keyword(Keyword::Table) },
            pos: 21,
        };
        assert_eq!(Err(expected), got);
    }
}
