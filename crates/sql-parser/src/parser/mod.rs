pub mod expr;
pub mod op;
pub mod stmt;

use std::{collections::HashSet, fmt::Display, num::NonZeroUsize};

use expr::{AggregateFunction, AggregateFunctionKind, ColumnReference, Expression, Literal};
use op::Op;
use stmt::Statement;
use stmt::lists::{ExpressionList, IdentifierList};

use crate::error::{SQLError, SQLErrorKind};
use crate::lexer::Lexer;
use crate::lexer::token::Token;
use crate::lexer::token_kind::{Aggregate, Keyword, NumberKind, TokenKind};

#[derive(Debug)]
pub struct Parser<'a> {
    lexer: Lexer<'a>,
    parameter_count: usize,
    parameters: HashSet<NonZeroUsize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Command {
    Begin,
    Commit,
    Rollback,
}

impl Display for Command {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Command::Begin => write!(f, "BEGIN;"),
            Command::Commit => write!(f, "COMMIT;"),
            Command::Rollback => write!(f, "ROLLBACK;"),
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum SqlItem<'a> {
    Statement(Statement<'a>),
    Command(Command),
}

impl Display for SqlItem<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SqlItem::Statement(statement) => statement.fmt(f),
            SqlItem::Command(command) => command.fmt(f),
        }
    }
}

impl<'a> Iterator for Parser<'a> {
    type Item = Result<SqlItem<'a>, SQLError<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        self.lexer.peek()?;
        Some(self.item())
    }
}

impl<'a> Parser<'a> {
    pub fn new(source: &'a str) -> Self {
        Self { lexer: Lexer::new(source), parameter_count: 0, parameters: HashSet::new() }
    }

    /// Highest parameter position encountered so far (zero if there are none).
    pub fn parameter_count(&self) -> usize {
        self.parameter_count
    }

    /// First unreferenced position below the highest parameter, if any.
    /// Call after parsing the full request to allow out-of-order references.
    pub fn first_missing_parameter(&self) -> Option<usize> {
        if self.parameters.len() == self.parameter_count {
            return None;
        }
        // A gap must occur by the position after the number of unique references.
        (1..=self.parameters.len() + 1)
            .find(|&index| NonZeroUsize::new(index).is_some_and(|p| !self.parameters.contains(&p)))
    }

    fn parse_parameter(&mut self, token: Token<'a>) -> Result<Expression<'a>, SQLError<'a>> {
        let index = match token.kind {
            TokenKind::NumberedParameter(index) => Some(index),
            // Anonymous placeholders follow the highest position seen so far.
            _ => self.parameter_count.checked_add(1).and_then(NonZeroUsize::new),
        }
        .ok_or(SQLError::new(SQLErrorKind::InvalidParameterIndex, token.offset))?;
        self.parameter_count = self.parameter_count.max(index.get());
        self.parameters.insert(index);
        Ok(Expression::Parameter(index))
    }

    fn parse_non_negative_integer(&mut self) -> Result<Option<u32>, SQLError<'a>> {
        let tok = self
            .lexer
            .next()
            .ok_or(SQLError { kind: SQLErrorKind::UnexpectedEnd, pos: self.lexer.position })??;
        match tok.kind {
            TokenKind::Number(NumberKind::Integer(num)) => Ok(num.try_into().ok()),
            TokenKind::Minus => {
                if let Some(Ok(Token {
                    kind: TokenKind::Number(NumberKind::Integer(num)), ..
                })) = self.lexer.next()
                {
                    Err(SQLError::new(
                        SQLErrorKind::ExpectedNonNegativeInteger { got: -num },
                        tok.offset,
                    ))
                } else {
                    Err(SQLError::new(SQLErrorKind::Other(TokenKind::Minus), tok.offset))
                }
            }
            other => Err(SQLError::new(SQLErrorKind::ExpectedInteger { got: other }, tok.offset)),
        }
    }

    fn parse_comma_separated_list_in_parenthesis<T>(
        &mut self,
        mut parse_item: impl FnMut(&mut Self) -> Result<T, SQLError<'a>>,
    ) -> Result<Vec<T>, SQLError<'a>>
    where
        T: 'a,
    {
        self.parse_comma_separated_list(|p| {
            p.lexer.expect_token(TokenKind::LeftParen)?;
            let item = parse_item(p)?;
            p.lexer.expect_token(TokenKind::RightParen)?;
            Ok(item)
        })
    }

    fn parse_comma_separated_list<T>(
        &mut self,
        mut parse_item: impl FnMut(&mut Self) -> Result<T, SQLError<'a>>,
    ) -> Result<Vec<T>, SQLError<'a>>
    where
        T: 'a,
    {
        let mut list = vec![parse_item(self)?];
        while let Some(Ok(Token { kind: TokenKind::Comma, .. })) = self.lexer.peek() {
            self.lexer.next();
            list.push(parse_item(self)?);
        }
        Ok(list)
    }

    fn parse_expression_list(&mut self) -> Result<ExpressionList<'a>, SQLError<'a>> {
        Ok(ExpressionList(self.parse_comma_separated_list(|p| p.expr_bp(0))?))
    }

    fn parse_identifier_list(&mut self) -> Result<IdentifierList<'a>, SQLError<'a>> {
        Ok(IdentifierList(self.parse_comma_separated_list(Parser::parse_identifier)?))
    }

    fn parse_identifier(&mut self) -> Result<&'a str, SQLError<'a>> {
        self.lexer
            .next()
            .ok_or(SQLError { kind: SQLErrorKind::UnexpectedEnd, pos: self.lexer.position })
            .and_then(|tok| {
                tok.map(|tok| match tok.kind {
                    TokenKind::Identifier(id) => Ok(id),
                    other => Err(SQLError::new(
                        SQLErrorKind::ExpectedIdentifier { got: other },
                        self.lexer.position,
                    )),
                })
            })?
    }

    fn parse_column_reference(
        &mut self,
        table_or_column: &'a str,
    ) -> Result<ColumnReference<'a>, SQLError<'a>> {
        if let Some(Ok(Token { kind: TokenKind::Dot, .. })) = self.lexer.peek() {
            self.lexer.next();
            Ok(ColumnReference { table: Some(table_or_column), column: self.parse_identifier()? })
        } else {
            Ok(ColumnReference { table: None, column: table_or_column })
        }
    }

    pub fn item(&mut self) -> Result<SqlItem<'a>, SQLError<'a>> {
        let token = self
            .lexer
            .next()
            .ok_or(SQLError { kind: SQLErrorKind::UnexpectedEnd, pos: self.lexer.position })??;
        match token.kind {
            TokenKind::Keyword(Keyword::Begin) => {
                Ok(SqlItem::Command(self.parse_command(Command::Begin)?))
            }
            TokenKind::Keyword(Keyword::Commit) => {
                Ok(SqlItem::Command(self.parse_command(Command::Commit)?))
            }
            TokenKind::Keyword(Keyword::Rollback) => {
                Ok(SqlItem::Command(self.parse_command(Command::Rollback)?))
            }
            _ => self.parse_statement_from_token(token).map(SqlItem::Statement),
        }
    }

    pub fn stmt(&mut self) -> Result<Statement<'a>, SQLError<'a>> {
        let token = self
            .lexer
            .next()
            .ok_or(SQLError { kind: SQLErrorKind::UnexpectedEnd, pos: self.lexer.position })??;
        self.parse_statement_from_token(token)
    }

    fn parse_statement_from_token(
        &mut self,
        token: Token<'a>,
    ) -> Result<Statement<'a>, SQLError<'a>> {
        match token.kind {
            TokenKind::Keyword(Keyword::Explain) => Ok(Statement::Explain(Box::new(self.stmt()?))),
            TokenKind::Keyword(Keyword::Select) => {
                Ok(Statement::Select(self.parse_select_query()?))
            }
            TokenKind::Keyword(Keyword::Update) => {
                Ok(Statement::Update(self.parse_update_query()?))
            }
            TokenKind::Keyword(Keyword::Delete) => {
                Ok(Statement::Delete(self.parse_delete_query()?))
            }
            TokenKind::Keyword(Keyword::Insert) => {
                Ok(Statement::Insert(self.parse_insert_query()?))
            }
            TokenKind::Keyword(Keyword::Create) => self.parse_create_query(),
            TokenKind::Keyword(Keyword::Drop) => self.parse_drop_query(),
            other => Err(SQLError::new(SQLErrorKind::Other(other), token.offset)),
        }
    }

    fn parse_command(&mut self, command: Command) -> Result<Command, SQLError<'a>> {
        self.lexer.expect_token(TokenKind::Semicolon)?;
        Ok(command)
    }

    fn parse_drop_query(&mut self) -> Result<Statement<'a>, SQLError<'a>> {
        let token = self
            .lexer
            .next()
            .ok_or(SQLError::new(SQLErrorKind::UnexpectedEnd, self.lexer.position))??;
        let is_table = match token.kind {
            TokenKind::Keyword(Keyword::Table) => true,
            TokenKind::Keyword(Keyword::Index) => false,
            other => return Err(SQLError::new(SQLErrorKind::Other(other), token.offset)),
        };
        let name = self.parse_identifier()?;
        self.lexer.expect_token(TokenKind::Semicolon)?;
        Ok(if is_table { Statement::DropTable { name } } else { Statement::DropIndex { name } })
    }

    fn parse_create_query(&mut self) -> Result<Statement<'a>, SQLError<'a>> {
        let token = self
            .lexer
            .next()
            .ok_or(SQLError { kind: SQLErrorKind::UnexpectedEnd, pos: self.lexer.position })??;
        match token.kind {
            TokenKind::Keyword(Keyword::Table) => {
                Ok(Statement::CreateTable(self.parse_create_table_query()?))
            }
            TokenKind::Keyword(Keyword::Index) => {
                Ok(Statement::CreateIndex(self.parse_create_index_query(false)?))
            }
            // Contextual so the existing sys_indexes.unique column is still an identifier.
            TokenKind::Identifier(word) if word.eq_ignore_ascii_case("UNIQUE") => {
                self.lexer.expect_token(TokenKind::Keyword(Keyword::Index))?;
                Ok(Statement::CreateIndex(self.parse_create_index_query(true)?))
            }
            other => Err(SQLError::new(SQLErrorKind::Other(other), token.offset)),
        }
    }

    fn parse_unary_op(&mut self, tok: Token<'a>) -> Result<Expression<'a>, SQLError<'a>> {
        let op: Op = tok.try_into()?;
        let ((), r_bp) = op.prefix_binding_power().ok_or(SQLError::new(
            SQLErrorKind::InvalidPrefixOperator { op: tok.kind },
            tok.offset,
        ))?;
        // Keep -2147483648 an INT even though its unsigned magnitude was
        // classified as a decimal token. Fractional spellings are distinct.
        if op == Op::Sub
            && let Some(Ok(Token {
                kind: TokenKind::Number(NumberKind::Decimal(spelling)), ..
            })) = self.lexer.peek().copied()
            && spelling.parse() == Ok(i32::MIN.unsigned_abs())
        {
            self.lexer.next();
            return Ok(Expression::Literal(Literal::Number(NumberKind::Integer(i32::MIN))));
        }
        let rhs = self.expr_bp(r_bp)?;
        Ok(Expression::UnaryOp((op, Box::new(rhs))))
    }

    #[cfg(test)]
    fn expr(mut self) -> Result<Expression<'a>, SQLError<'a>> {
        self.expr_bp(0)
    }

    fn expr_bp(&mut self, min_bp: u8) -> Result<Expression<'a>, SQLError<'a>> {
        let token = self
            .lexer
            .next()
            .ok_or(SQLError { kind: SQLErrorKind::UnexpectedEnd, pos: self.lexer.position })??;
        let mut lhs = match token.kind {
            TokenKind::String(lit) => Expression::Literal(Literal::String(lit)),
            TokenKind::Number(num) => Expression::Literal(Literal::Number(num)),
            TokenKind::AnonymousParameter | TokenKind::NumberedParameter(_) => {
                self.parse_parameter(token)?
            }
            TokenKind::Keyword(Keyword::True) => Expression::Literal(Literal::Boolean(true)),
            TokenKind::Keyword(Keyword::False) => Expression::Literal(Literal::Boolean(false)),
            TokenKind::Keyword(Keyword::Null) => Expression::Literal(Literal::Null),
            TokenKind::Keyword(Keyword::Float | Keyword::Timestamp) => {
                let Some(next) = self.lexer.next() else {
                    return Err(SQLError::new(SQLErrorKind::UnexpectedEnd, self.lexer.position));
                };
                let next = next?;
                let TokenKind::String(text) = next.kind else {
                    return Err(SQLError::new(SQLErrorKind::Other(next.kind), next.offset));
                };
                Expression::Literal(if token.kind == TokenKind::Keyword(Keyword::Float) {
                    Literal::Float(text)
                } else {
                    Literal::Timestamp(text)
                })
            }
            TokenKind::Identifier(id) => {
                Expression::ColumnReference(self.parse_column_reference(id)?)
            }
            TokenKind::Asterisk => Expression::Wildcard,
            TokenKind::LeftParen => {
                let lhs = self.expr_bp(0).map_err(|error| match error.kind {
                    SQLErrorKind::UnexpectedEnd => {
                        SQLError::new(SQLErrorKind::UnclosedParenthesis, token.offset)
                    }
                    _ => error,
                })?;
                self.lexer.expect_token(TokenKind::RightParen)?;
                lhs
            }
            TokenKind::Minus | TokenKind::Keyword(Keyword::Not) => self.parse_unary_op(token)?,
            TokenKind::Keyword(Keyword::Aggregate(agg)) => self.parse_aggregate_function(agg)?,
            other => {
                return Err(SQLError::new(SQLErrorKind::Other(other), token.offset));
            }
        };

        while let Some(Ok(token)) = self.lexer.peek() {
            if {
                matches!(
                    token.kind,
                    TokenKind::Comma
                        | TokenKind::RightParen
                        | TokenKind::Semicolon
                        | TokenKind::Keyword(
                            Keyword::From
                                | Keyword::Where
                                | Keyword::Join
                                | Keyword::Inner
                                | Keyword::Group
                                | Keyword::Order
                                | Keyword::Desc
                                | Keyword::Asc
                                | Keyword::Limit
                                | Keyword::Offset,
                        ),
                )
            } {
                break;
            }
            if token.kind == TokenKind::Keyword(Keyword::Is) {
                if Op::NULL_TEST_BINDING_POWER < min_bp {
                    break;
                }
                self.lexer.next();
                let op = if self.lexer.peek().is_some_and(|token| {
                    matches!(token, Ok(Token { kind: TokenKind::Keyword(Keyword::Not), .. }))
                }) {
                    self.lexer.next();
                    Op::IsNotNull
                } else {
                    Op::IsNull
                };
                self.lexer.expect_token(TokenKind::Keyword(Keyword::Null))?;
                lhs = Expression::UnaryOp((op, Box::new(lhs)));
                continue;
            }
            let op = Op::try_from(*token)?;
            let (l_bp, r_bp) = op.infix_binding_power().ok_or(SQLError::new(
                SQLErrorKind::InvalidOperator { op: token.kind },
                token.offset,
            ))?;
            if l_bp < min_bp {
                break;
            }
            self.lexer.next();
            let rhs = self.expr_bp(r_bp)?;
            lhs = Expression::BinaryOp((Box::new(lhs), op, Box::new(rhs)));
        }
        Ok(lhs)
    }

    fn parse_aggregate_function(&mut self, agg: Aggregate) -> Result<Expression<'a>, SQLError<'a>> {
        self.lexer.expect_token(TokenKind::LeftParen)?;
        let distinct = matches!(
            self.lexer.peek(),
            Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Distinct), .. }))
        );
        if distinct {
            self.lexer.next();
        }
        let expr = self.expr_bp(0)?;
        self.lexer.expect_token(TokenKind::RightParen)?;
        let kind = match agg {
            Aggregate::Count => AggregateFunctionKind::Count,
            Aggregate::Sum => AggregateFunctionKind::Sum,
            Aggregate::Avg => AggregateFunctionKind::Avg,
            Aggregate::StdDev => AggregateFunctionKind::StdDev,
            Aggregate::Min => AggregateFunctionKind::Min,
            Aggregate::Max => AggregateFunctionKind::Max,
        };
        Ok(Expression::AggregateFunction(AggregateFunction {
            kind,
            distinct,
            expr: Box::new(expr),
        }))
    }
}

#[cfg(test)]
mod parser_tests {
    use super::*;
    use crate::{
        error::{SQLError, SQLErrorKind},
        lexer::token_kind::TokenKind,
    };

    #[test]
    fn test_parse_plus_exp() {
        let s = "12 + 34";
        let parser = Parser::new(s);
        let expected = {
            let a = Box::new(Expression::from(12));
            let b = Box::new(Expression::from(34));
            Expression::BinaryOp((a, Op::Add, b))
        };
        assert_eq!(Ok(expected), parser.expr())
    }

    #[test]
    fn test_parse_mul_and_plus_exp() {
        let s = "12 + 34 * 56";
        let parser = Parser::new(s);
        let expected = {
            let a = Box::new(Expression::from(12));
            let b = Box::new(Expression::from(34));
            let c = Box::new(Expression::from(56));
            Expression::BinaryOp((a, Op::Add, Box::new(Expression::BinaryOp((b, Op::Mul, c)))))
        };

        assert_eq!(Ok(expected), parser.expr())
    }

    #[test]
    fn test_parse_mul_and_plus_exp_with_parens() {
        let s = "12 + (34 * 56)";
        let parser = Parser::new(s);
        let expected = {
            let a = Box::new(Expression::from(12));
            let b = Box::new(Expression::from(34));
            let c = Box::new(Expression::from(56));
            Expression::BinaryOp((a, Op::Add, Box::new(Expression::BinaryOp((b, Op::Mul, c)))))
        };
        assert_eq!(Ok(expected), parser.expr())
    }

    #[test]
    fn test_parse_not_exp() {
        let s = "not true";
        let parser = Parser::new(s);
        let expected = {
            let a = Box::new(Expression::from(true));
            Expression::UnaryOp((Op::Not, a))
        };
        assert_eq!(Ok(expected), parser.expr());

        let s = "not false";
        let parser = Parser::new(s);
        let expected = {
            let a = Box::new(Expression::from(false));
            Expression::UnaryOp((Op::Not, a))
        };
        assert_eq!(Ok(expected), parser.expr());

        let s = "not (a AND (b != c))";
        let parser = Parser::new(s);
        let expected = {
            let a = Box::new(Expression::column("a"));
            let b = Box::new(Expression::column("b"));
            let c = Box::new(Expression::column("c"));
            let d = Box::new(Expression::BinaryOp((b, Op::NotEquals, c)));
            let e = Box::new(Expression::BinaryOp((a, Op::And, d)));
            Expression::UnaryOp((Op::Not, e))
        };
        assert_eq!(Ok(expected), parser.expr());
    }

    #[test]
    fn test_negative_exp() {
        let s = "-12";
        let parser = Parser::new(s);
        let expected = {
            let a = Box::new(Expression::from(12));
            Expression::UnaryOp((Op::Sub, a))
        };
        assert_eq!(Ok(expected), parser.expr());
    }

    #[test]
    fn test_invalid_operator() {
        let s = "operand invalid_operator";
        let parser = Parser::new(s);
        let expected_err = SQLError::new(
            SQLErrorKind::InvalidOperator { op: TokenKind::Identifier("invalid_operator") },
            8,
        );
        assert_eq!(Err(expected_err), parser.expr());
    }

    #[test]
    fn test_parenthesized_expression_preserves_inner_error() {
        let parser = Parser::new("(operand invalid_operator)");
        let expected_err = SQLError::new(
            SQLErrorKind::InvalidOperator { op: TokenKind::Identifier("invalid_operator") },
            9,
        );

        assert_eq!(Err(expected_err), parser.expr());
    }

    #[test]
    fn test_unclosed_parenthesized_expression_maps_unexpected_end() {
        let parser = Parser::new("(operand +");
        let expected_err = SQLError::new(SQLErrorKind::UnclosedParenthesis, 0);

        assert_eq!(Err(expected_err), parser.expr());
    }

    #[test]
    fn test_parse_inequality_operators() {
        let s = "12 < 34";
        let parser = Parser::new(s);
        let expected = {
            let a = Box::new(Expression::from(12));
            let b = Box::new(Expression::from(34));
            Expression::BinaryOp((a, Op::LessThan, b))
        };
        assert_eq!(Ok(expected), parser.expr());

        let s = "12 <= 34";
        let parser = Parser::new(s);
        let expected = {
            let a = Box::new(Expression::from(12));
            let b = Box::new(Expression::from(34));
            Expression::BinaryOp((a, Op::LessThanOrEqual, b))
        };
        assert_eq!(Ok(expected), parser.expr());

        let s = "12 > 34";
        let parser = Parser::new(s);
        let expected = {
            let a = Box::new(Expression::from(12));
            let b = Box::new(Expression::from(34));
            Expression::BinaryOp((a, Op::GreaterThan, b))
        };
        assert_eq!(Ok(expected), parser.expr());

        let s = "12 >= 34";
        let parser = Parser::new(s);
        let expected = {
            let a = Box::new(Expression::from(12));
            let b = Box::new(Expression::from(34));
            Expression::BinaryOp((a, Op::GreaterThanOrEqual, b))
        };
        assert_eq!(Ok(expected), parser.expr());
    }

    #[test]
    fn test_parse_non_negative_integer() {
        let mut parser = Parser::new("123");
        assert_eq!(parser.parse_non_negative_integer(), Ok(Some(123)));

        let mut parser = Parser::new("-123");
        assert_eq!(
            parser.parse_non_negative_integer(),
            Err(SQLError { kind: SQLErrorKind::ExpectedNonNegativeInteger { got: -123 }, pos: 0 })
        );

        let mut parser = Parser::new("abc");
        assert_eq!(
            parser.parse_non_negative_integer(),
            Err(SQLError {
                kind: SQLErrorKind::ExpectedInteger { got: TokenKind::Identifier("abc") },
                pos: 0
            })
        );
    }
}
