use std::fmt::Display;

use super::lists::IdentifierList;

use crate::{
    error::{SQLError, SQLErrorKind},
    lexer::{
        token::Token,
        token_kind::{Keyword, NumberKind, TokenKind},
    },
    parser::Parser,
};

#[derive(Debug, PartialEq)]
pub enum ColumnType {
    Int,
    Float,
    Decimal { precision: u8, scale: u8 },
    Timestamp,
    Char(u16),
    Text,
}

impl Display for ColumnType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ColumnType::Int => write!(f, "INT"),
            ColumnType::Float => write!(f, "FLOAT"),
            ColumnType::Decimal { precision, scale } => write!(f, "DECIMAL({precision}, {scale})"),
            ColumnType::Timestamp => write!(f, "TIMESTAMP"),
            ColumnType::Char(width) => write!(f, "CHAR({width})"),
            ColumnType::Text => write!(f, "TEXT"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ColumnConstraint {
    PrimaryKey,
    Nullable,
}

impl Display for ColumnConstraint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ColumnConstraint::PrimaryKey => write!(f, "PRIMARY KEY"),
            ColumnConstraint::Nullable => write!(f, "NULLABLE"),
        }
    }
}

#[derive(Debug, PartialEq)]
pub struct Column<'a> {
    pub name: &'a str,
    pub column_type: ColumnType,
    pub constraints: Vec<ColumnConstraint>,
}

impl Display for Column<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} {}", self.name, self.column_type)?;
        if let Some(constraint) = self.constraints.first() {
            write!(f, " {}", constraint)?;
            for constraint in self.constraints.iter().skip(1) {
                write!(f, " {}", constraint)?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq)]
pub struct ForeignKey<'a> {
    pub columns: IdentifierList<'a>,
    pub parent_table: &'a str,
    pub parent_columns: IdentifierList<'a>,
}

impl Display for ForeignKey<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "FOREIGN KEY ({}) REFERENCES {} ({})",
            self.columns, self.parent_table, self.parent_columns
        )
    }
}

#[derive(Debug, PartialEq)]
pub struct CreateTableQuery<'a> {
    pub table_name: &'a str,
    pub columns: Vec<Column<'a>>,
    /// A table-level declaration, in key order. Inline keys stay on columns.
    pub primary_key: Option<IdentifierList<'a>>,
    pub foreign_keys: Vec<ForeignKey<'a>>,
}

impl Display for CreateTableQuery<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CREATE TABLE {} (", self.table_name)?;

        let mut column_iter = self.columns.iter();
        if let Some(first_col) = column_iter.next() {
            write!(f, "{}", first_col)?;
            for col in column_iter {
                write!(f, ", {}", col)?;
            }
        }

        if let Some(key) = &self.primary_key {
            write!(f, ", PRIMARY KEY ({key})")?;
        }
        for foreign_key in &self.foreign_keys {
            write!(f, ", {foreign_key}")?;
        }
        write!(f, ");")
    }
}

enum TableElement<'a> {
    Column(Column<'a>),
    PrimaryKey(IdentifierList<'a>),
    ForeignKey(ForeignKey<'a>),
}

impl<'a> Parser<'a> {
    pub(crate) fn parse_create_table_query(
        &mut self,
    ) -> Result<CreateTableQuery<'a>, SQLError<'a>> {
        let table_name = self.parse_identifier()?;

        self.lexer.expect_token(TokenKind::LeftParen)?;

        let mut columns = Vec::new();
        let mut primary_key = None;
        let mut foreign_keys = Vec::new();
        for element in self.parse_comma_separated_list(Self::parse_table_element)? {
            match element {
                TableElement::Column(column) => columns.push(column),
                TableElement::PrimaryKey(key) => {
                    if primary_key.replace(key).is_some() {
                        return Err(invalid_key(
                            "multiple primary key declarations",
                            self.lexer.position,
                        ));
                    }
                }
                TableElement::ForeignKey(key) => foreign_keys.push(key),
            }
        }
        if columns.is_empty() {
            return Err(invalid_key("expected table columns", self.lexer.position));
        }
        validate_primary_key(&columns, primary_key.is_some(), self.lexer.position)?;

        self.lexer.expect_token(TokenKind::RightParen)?;
        self.lexer.expect_token(TokenKind::Semicolon)?;

        Ok(CreateTableQuery { table_name, columns, primary_key, foreign_keys })
    }

    fn parse_table_element(&mut self) -> Result<TableElement<'a>, SQLError<'a>> {
        let primary = match self.lexer.peek() {
            Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Primary), .. })) => true,
            Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Foreign), .. })) => false,
            _ => return self.parse_column_definition().map(TableElement::Column),
        };
        self.lexer.next();
        self.lexer.expect_token(TokenKind::Keyword(Keyword::Key))?;
        let columns = self.parse_key_columns()?;
        if primary {
            return Ok(TableElement::PrimaryKey(columns));
        }
        self.lexer.expect_token(TokenKind::Keyword(Keyword::References))?;
        let parent_table = self.parse_identifier()?;
        let parent_columns = self.parse_key_columns()?;
        Ok(TableElement::ForeignKey(ForeignKey { columns, parent_table, parent_columns }))
    }

    fn parse_key_columns(&mut self) -> Result<IdentifierList<'a>, SQLError<'a>> {
        self.lexer.expect_token(TokenKind::LeftParen)?;
        let columns = self.parse_identifier_list()?;
        self.lexer.expect_token(TokenKind::RightParen)?;
        Ok(columns)
    }

    fn parse_column_definition(&mut self) -> Result<Column<'a>, SQLError<'a>> {
        let name = self.parse_identifier()?;

        let column_type = match self.lexer.next() {
            Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Int), .. })) => ColumnType::Int,
            Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Float), .. })) => ColumnType::Float,
            Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Timestamp), .. })) => {
                ColumnType::Timestamp
            }
            Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Decimal), .. })) => {
                self.lexer.expect_token(TokenKind::LeftParen)?;
                let precision = self.parse_type_argument()?;
                self.lexer.expect_token(TokenKind::Comma)?;
                let scale = self.parse_type_argument()?;
                self.lexer.expect_token(TokenKind::RightParen)?;
                ColumnType::Decimal { precision, scale }
            }
            Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Char), .. })) => {
                self.lexer.expect_token(TokenKind::LeftParen)?;
                let width = self.parse_type_argument()?;
                self.lexer.expect_token(TokenKind::RightParen)?;
                ColumnType::Char(width)
            }
            Some(Ok(Token { kind: TokenKind::Keyword(Keyword::Text), .. })) => ColumnType::Text,
            Some(Ok(Token { kind, offset })) => {
                return Err(SQLError::new(SQLErrorKind::InvalidDataType { got: kind }, offset));
            }
            Some(Err(e)) => return Err(e),
            None => {
                return Err(SQLError::new(SQLErrorKind::UnexpectedEnd, self.lexer.position));
            }
        };

        let mut constraints = Vec::new();
        while let Some(Ok(token)) = self.lexer.peek() {
            match &token.kind {
                TokenKind::Keyword(Keyword::Primary) => {
                    self.lexer.next();
                    self.lexer.expect_token(TokenKind::Keyword(Keyword::Key))?;
                    constraints.push(ColumnConstraint::PrimaryKey);
                }
                TokenKind::Keyword(Keyword::Nullable) => {
                    self.lexer.next();
                    constraints.push(ColumnConstraint::Nullable);
                }
                _ => break,
            }
        }

        Ok(Column { name, column_type, constraints })
    }

    fn parse_type_argument<T: TryFrom<i32>>(&mut self) -> Result<T, SQLError<'a>> {
        let token = self
            .lexer
            .next()
            .ok_or(SQLError::new(SQLErrorKind::UnexpectedEnd, self.lexer.position))??;
        let TokenKind::Number(NumberKind::Integer(value)) = token.kind else {
            return Err(SQLError::new(
                SQLErrorKind::ExpectedInteger { got: token.kind },
                token.offset,
            ));
        };
        T::try_from(value).map_err(|_out_of_range| {
            SQLError::new(SQLErrorKind::TypeArgumentOutOfRange { value }, token.offset)
        })
    }
}

fn invalid_key(reason: &'static str, pos: usize) -> SQLError<'static> {
    SQLError::new(SQLErrorKind::InvalidPrimaryKey { reason }, pos)
}

fn validate_primary_key<'a>(
    columns: &[Column<'a>],
    table_key: bool,
    pos: usize,
) -> Result<(), SQLError<'a>> {
    let mut declared = table_key;
    for column in columns {
        for constraint in &column.constraints {
            if *constraint != ColumnConstraint::PrimaryKey {
                continue;
            }
            if declared {
                return Err(invalid_key("multiple primary key declarations", pos));
            }
            if column.constraints.contains(&ColumnConstraint::Nullable) {
                return Err(invalid_key("primary key cannot be nullable", pos));
            }
            declared = true;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        error::{SQLError, SQLErrorKind},
        lexer::token_kind::TokenKind,
        parser::{Parser, stmt::Statement::CreateTable},
    };

    #[test]
    fn test_parse_simple_create_table() {
        let s = "CREATE TABLE users (id INT PRIMARY KEY, name TEXT, age INT);";
        let mut parser = Parser::new(s);

        let expected_query = CreateTableQuery {
            table_name: "users",
            primary_key: None,
            foreign_keys: vec![],
            columns: vec![
                Column {
                    name: "id",
                    column_type: ColumnType::Int,
                    constraints: Vec::from([ColumnConstraint::PrimaryKey]),
                },
                Column { name: "name", column_type: ColumnType::Text, constraints: Vec::new() },
                Column { name: "age", column_type: ColumnType::Int, constraints: Vec::new() },
            ],
        };

        let expected = CreateTable(expected_query);
        assert_eq!(Ok(expected), parser.stmt());
    }

    #[test]
    fn test_parse_create_table_with_all_types() {
        let s = "CREATE TABLE products (id INT PRIMARY KEY, name TEXT, price FLOAT);";
        let mut parser = Parser::new(s);

        let expected_query = CreateTableQuery {
            table_name: "products",
            primary_key: None,
            foreign_keys: vec![],
            columns: vec![
                Column {
                    name: "id",
                    column_type: ColumnType::Int,
                    constraints: Vec::from([ColumnConstraint::PrimaryKey]),
                },
                Column { name: "name", column_type: ColumnType::Text, constraints: Vec::new() },
                Column { name: "price", column_type: ColumnType::Float, constraints: Vec::new() },
            ],
        };

        let expected = CreateTable(expected_query);
        assert_eq!(Ok(expected), parser.stmt());
    }

    #[test]
    fn test_parse_create_table_with_single_column() {
        let s = "CREATE TABLE single_column (id INT PRIMARY KEY);";
        let mut parser = Parser::new(s);

        let expected_query = CreateTableQuery {
            table_name: "single_column",
            primary_key: None,
            foreign_keys: vec![],
            columns: vec![Column {
                name: "id",
                column_type: ColumnType::Int,
                constraints: Vec::from([ColumnConstraint::PrimaryKey]),
            }],
        };

        let expected = CreateTable(expected_query);
        assert_eq!(Ok(expected), parser.stmt());
    }

    #[test]
    fn test_parse_create_table_invalid_column_type() {
        let s = "CREATE TABLE invalid (id INVALID_TYPE);";
        let mut parser = Parser::new(s);

        let err = SQLError {
            kind: SQLErrorKind::InvalidDataType { got: TokenKind::Identifier("INVALID_TYPE") },
            pos: 25,
        };

        assert_eq!(Err(err), parser.stmt());
    }

    #[test]
    fn test_create_table_with_missing_table_name() {
        let s = "CREATE TABLE (id INT PRIMARY KEY);";
        let mut parser = Parser::new(s);

        let err = SQLError {
            kind: SQLErrorKind::ExpectedIdentifier { got: TokenKind::LeftParen },
            pos: 14,
        };

        assert_eq!(Err(err), parser.stmt());
    }

    #[test]
    fn test_create_table_with_primary_key_constraint() {
        let s = "CREATE TABLE users (id INT PRIMARY KEY, name TEXT);";
        let mut parser = Parser::new(s);

        let expected_query = CreateTableQuery {
            table_name: "users",
            primary_key: None,
            columns: vec![
                Column {
                    name: "id",
                    column_type: ColumnType::Int,
                    constraints: Vec::from([ColumnConstraint::PrimaryKey]),
                },
                Column { name: "name", column_type: ColumnType::Text, constraints: Vec::new() },
            ],
            foreign_keys: vec![],
        };

        let expected = CreateTable(expected_query);
        assert_eq!(Ok(expected), parser.stmt());
    }

    #[test]
    fn test_create_table_with_nullable_constraint() {
        let s = "CREATE TABLE users (id INT PRIMARY KEY, name TEXT NULLABLE);";
        let mut parser = Parser::new(s);

        let expected_query = CreateTableQuery {
            table_name: "users",
            primary_key: None,
            columns: vec![
                Column {
                    name: "id",
                    column_type: ColumnType::Int,
                    constraints: Vec::from([ColumnConstraint::PrimaryKey]),
                },
                Column {
                    name: "name",
                    column_type: ColumnType::Text,
                    constraints: Vec::from_iter(vec![ColumnConstraint::Nullable]),
                },
            ],
            foreign_keys: vec![],
        };

        let expected = CreateTable(expected_query);
        assert_eq!(Ok(expected), parser.stmt());
    }

    #[test]
    fn test_columns_not_nullable_by_default() {
        let s = "CREATE TABLE test (a INT PRIMARY KEY);";
        let mut parser = Parser::new(s);

        let expected_query = CreateTableQuery {
            table_name: "test",
            primary_key: None,
            foreign_keys: vec![],
            columns: vec![Column {
                name: "a",
                column_type: ColumnType::Int,
                constraints: Vec::from([ColumnConstraint::PrimaryKey]),
            }],
        };

        let expected = CreateTable(expected_query);
        assert_eq!(Ok(expected), parser.stmt());
    }

    #[test]
    fn create_table_accepts_no_primary_key() {
        let sql = "CREATE TABLE users (id INT, name TEXT);";
        assert_eq!(Parser::new(sql).stmt().unwrap().to_string(), sql);
    }

    #[test]
    fn create_table_rejects_multiple_primary_keys() {
        let mut parser =
            Parser::new("CREATE TABLE users (id INT PRIMARY KEY, other INT PRIMARY KEY);");

        assert!(matches!(
            parser.stmt(),
            Err(SQLError { kind: SQLErrorKind::InvalidPrimaryKey { .. }, .. })
        ));
    }

    #[test]
    fn create_table_preserves_composite_key_order() {
        let sql = "CREATE TABLE users (id INT, name TEXT, PRIMARY KEY (name, id));";
        let statement = Parser::new(sql).stmt().unwrap();
        assert_eq!(statement.to_string(), sql);
        assert!(matches!(statement, CreateTable(query)
            if query.primary_key == Some(IdentifierList(vec!["name", "id"]))));
    }

    #[test]
    fn create_table_rejects_mixed_key_declarations() {
        let sql = "CREATE TABLE users (name TEXT, id INT PRIMARY KEY, PRIMARY KEY (name, id));";
        assert!(matches!(
            Parser::new(sql).stmt(),
            Err(SQLError { kind: SQLErrorKind::InvalidPrimaryKey { .. }, .. })
        ));
    }

    #[test]
    fn create_table_rejects_nullable_primary_key() {
        let mut parser = Parser::new("CREATE TABLE users (id INT PRIMARY KEY NULLABLE);");

        assert!(matches!(
            parser.stmt(),
            Err(SQLError { kind: SQLErrorKind::InvalidPrimaryKey { .. }, .. })
        ));
    }
}
