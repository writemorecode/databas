use std::fmt::Display;

#[derive(Copy, Clone, Debug, PartialEq)]
pub enum NumberKind<'a> {
    Integer(i32),
    /// A fractional literal or integer outside i32. Keep its exact spelling
    /// until binding determines the target type.
    Decimal(&'a str),
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum TokenKind<'a> {
    String(&'a str),
    Identifier(&'a str),
    Keyword(Keyword),
    Number(NumberKind<'a>),
    AnonymousParameter,
    NumberedParameter(std::num::NonZeroUsize),
    LeftParen,
    RightParen,
    Plus,
    Minus,
    Equals,
    NotEquals,
    EqualsEquals,
    LessThan,
    GreaterThan,
    LessThanOrEqual,
    GreaterThanOrEqual,
    Asterisk,
    Comma,
    Dot,
    Semicolon,
    Slash,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Keyword {
    Explain,
    Select,
    Distinct,
    Group,
    From,
    As,
    Where,
    Inner,
    Join,
    Order,
    By,
    Asc,
    Desc,
    True,
    False,
    And,
    Or,
    Not,
    Is,
    Null,
    Limit,
    Offset,
    Update,
    Set,
    Delete,
    Insert,
    Into,
    Values,
    Create,
    Drop,
    Table,
    Index,
    On,
    Int,
    Float,
    Decimal,
    Timestamp,
    Char,
    Text,
    Aggregate(Aggregate),
    Primary,
    Key,
    Foreign,
    References,
    Nullable,
    Begin,
    Commit,
    Rollback,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Aggregate {
    Sum,
    Avg,
    StdDev,
    Min,
    Max,
    Count,
}

impl Display for Keyword {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Keyword::Explain => write!(f, "EXPLAIN"),
            Keyword::Select => write!(f, "SELECT"),
            Keyword::Distinct => write!(f, "DISTINCT"),
            Keyword::Group => write!(f, "GROUP"),
            Keyword::From => write!(f, "FROM"),
            Keyword::As => write!(f, "AS"),
            Keyword::Where => write!(f, "WHERE"),
            Keyword::Inner => write!(f, "INNER"),
            Keyword::Join => write!(f, "JOIN"),
            Keyword::Order => write!(f, "ORDER"),
            Keyword::By => write!(f, "BY"),
            Keyword::Asc => write!(f, "ASC"),
            Keyword::Desc => write!(f, "DESC"),
            Keyword::And => write!(f, "AND"),
            Keyword::Or => write!(f, "OR"),
            Keyword::True => write!(f, "TRUE"),
            Keyword::False => write!(f, "FALSE"),
            Keyword::Not => write!(f, "NOT"),
            Keyword::Is => write!(f, "IS"),
            Keyword::Null => write!(f, "NULL"),
            Keyword::Limit => write!(f, "LIMIT"),
            Keyword::Offset => write!(f, "OFFSET"),
            Keyword::Update => write!(f, "UPDATE"),
            Keyword::Set => write!(f, "SET"),
            Keyword::Delete => write!(f, "DELETE"),
            Keyword::Insert => write!(f, "INSERT"),
            Keyword::Into => write!(f, "INTO"),
            Keyword::Values => write!(f, "VALUES"),
            Keyword::Create => write!(f, "CREATE"),
            Keyword::Drop => write!(f, "DROP"),
            Keyword::Table => write!(f, "TABLE"),
            Keyword::Index => write!(f, "INDEX"),
            Keyword::On => write!(f, "ON"),
            Keyword::Int => write!(f, "INT"),
            Keyword::Float => write!(f, "FLOAT"),
            Keyword::Decimal => write!(f, "DECIMAL"),
            Keyword::Timestamp => write!(f, "TIMESTAMP"),
            Keyword::Char => write!(f, "CHAR"),
            Keyword::Text => write!(f, "TEXT"),
            Keyword::Aggregate(aggregate) => match aggregate {
                Aggregate::Sum => write!(f, "SUM"),
                Aggregate::Avg => write!(f, "AVG"),
                Aggregate::StdDev => write!(f, "STDDEV"),
                Aggregate::Min => write!(f, "MIN"),
                Aggregate::Max => write!(f, "MAX"),
                Aggregate::Count => write!(f, "COUNT"),
            },
            Keyword::Primary => write!(f, "PRIMARY"),
            Keyword::Key => write!(f, "KEY"),
            Keyword::Foreign => write!(f, "FOREIGN"),
            Keyword::References => write!(f, "REFERENCES"),
            Keyword::Nullable => write!(f, "NULLABLE"),
            Keyword::Begin => write!(f, "BEGIN"),
            Keyword::Commit => write!(f, "COMMIT"),
            Keyword::Rollback => write!(f, "ROLLBACK"),
        }
    }
}

impl Display for TokenKind<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TokenKind::String(s) => write!(f, "STRING ('{s}')"),
            TokenKind::Number(NumberKind::Integer(n)) => write!(f, "INTEGER ({n})"),
            TokenKind::Number(NumberKind::Decimal(n)) => write!(f, "NUMBER ({n})"),
            TokenKind::Identifier(id) => write!(f, "IDENT ('{id}')"),
            TokenKind::Keyword(keyword) => keyword.fmt(f),
            TokenKind::LeftParen => write!(f, "LP"),
            TokenKind::RightParen => write!(f, "RP"),
            TokenKind::Plus => write!(f, "PLUS"),
            TokenKind::Minus => write!(f, "MINUS"),
            TokenKind::AnonymousParameter => write!(f, "?"),
            TokenKind::NumberedParameter(index) => write!(f, "${index}"),
            TokenKind::Equals => write!(f, "EQ"),
            TokenKind::NotEquals => write!(f, "NEQ"),
            TokenKind::EqualsEquals => write!(f, "EQEQ"),
            TokenKind::LessThan => write!(f, "LT"),
            TokenKind::GreaterThan => write!(f, "GT"),
            TokenKind::LessThanOrEqual => write!(f, "LTEQ"),
            TokenKind::GreaterThanOrEqual => write!(f, "GTEQ"),
            TokenKind::Asterisk => write!(f, "ASTERISK"),
            TokenKind::Comma => write!(f, "COMMA"),
            TokenKind::Dot => write!(f, "DOT"),
            TokenKind::Semicolon => write!(f, "SEMICOLON"),
            TokenKind::Slash => write!(f, "SLASH"),
        }
    }
}

impl<'a> From<&'a str> for TokenKind<'a> {
    fn from(value: &'a str) -> Self {
        keyword_from_str(value).map_or(TokenKind::Identifier(value), TokenKind::Keyword)
    }
}

fn keyword_from_str(value: &str) -> Option<Keyword> {
    match value.len() {
        2 if value.eq_ignore_ascii_case("AS") => Some(Keyword::As),
        2 if value.eq_ignore_ascii_case("BY") => Some(Keyword::By),
        2 if value.eq_ignore_ascii_case("IS") => Some(Keyword::Is),
        2 if value.eq_ignore_ascii_case("ON") => Some(Keyword::On),
        2 if value.eq_ignore_ascii_case("OR") => Some(Keyword::Or),
        3 if value.eq_ignore_ascii_case("AND") => Some(Keyword::And),
        3 if value.eq_ignore_ascii_case("ASC") => Some(Keyword::Asc),
        3 if value.eq_ignore_ascii_case("AVG") => Some(Keyword::Aggregate(Aggregate::Avg)),
        3 if value.eq_ignore_ascii_case("INT") => Some(Keyword::Int),
        3 if value.eq_ignore_ascii_case("KEY") => Some(Keyword::Key),
        3 if value.eq_ignore_ascii_case("MAX") => Some(Keyword::Aggregate(Aggregate::Max)),
        3 if value.eq_ignore_ascii_case("MIN") => Some(Keyword::Aggregate(Aggregate::Min)),
        3 if value.eq_ignore_ascii_case("NOT") => Some(Keyword::Not),
        3 if value.eq_ignore_ascii_case("SET") => Some(Keyword::Set),
        3 if value.eq_ignore_ascii_case("SUM") => Some(Keyword::Aggregate(Aggregate::Sum)),
        4 if value.eq_ignore_ascii_case("CHAR") => Some(Keyword::Char),
        4 if value.eq_ignore_ascii_case("DESC") => Some(Keyword::Desc),
        4 if value.eq_ignore_ascii_case("DROP") => Some(Keyword::Drop),
        4 if value.eq_ignore_ascii_case("FROM") => Some(Keyword::From),
        5 if value.eq_ignore_ascii_case("INNER") => Some(Keyword::Inner),
        4 if value.eq_ignore_ascii_case("JOIN") => Some(Keyword::Join),
        4 if value.eq_ignore_ascii_case("INTO") => Some(Keyword::Into),
        4 if value.eq_ignore_ascii_case("NULL") => Some(Keyword::Null),
        4 if value.eq_ignore_ascii_case("TEXT") => Some(Keyword::Text),
        4 if value.eq_ignore_ascii_case("TRUE") => Some(Keyword::True),
        5 if value.eq_ignore_ascii_case("BEGIN") => Some(Keyword::Begin),
        8 if value.eq_ignore_ascii_case("DISTINCT") => Some(Keyword::Distinct),
        5 if value.eq_ignore_ascii_case("GROUP") => Some(Keyword::Group),
        5 if value.eq_ignore_ascii_case("COUNT") => Some(Keyword::Aggregate(Aggregate::Count)),
        5 if value.eq_ignore_ascii_case("FALSE") => Some(Keyword::False),
        5 if value.eq_ignore_ascii_case("FLOAT") => Some(Keyword::Float),
        5 if value.eq_ignore_ascii_case("INDEX") => Some(Keyword::Index),
        5 if value.eq_ignore_ascii_case("LIMIT") => Some(Keyword::Limit),
        5 if value.eq_ignore_ascii_case("ORDER") => Some(Keyword::Order),
        5 if value.eq_ignore_ascii_case("TABLE") => Some(Keyword::Table),
        5 if value.eq_ignore_ascii_case("WHERE") => Some(Keyword::Where),
        6 if value.eq_ignore_ascii_case("COMMIT") => Some(Keyword::Commit),
        6 if value.eq_ignore_ascii_case("CREATE") => Some(Keyword::Create),
        6 if value.eq_ignore_ascii_case("DELETE") => Some(Keyword::Delete),
        6 if value.eq_ignore_ascii_case("INSERT") => Some(Keyword::Insert),
        6 if value.eq_ignore_ascii_case("OFFSET") => Some(Keyword::Offset),
        6 if value.eq_ignore_ascii_case("SELECT") => Some(Keyword::Select),
        6 if value.eq_ignore_ascii_case("STDDEV") => Some(Keyword::Aggregate(Aggregate::StdDev)),
        6 if value.eq_ignore_ascii_case("UPDATE") => Some(Keyword::Update),
        6 if value.eq_ignore_ascii_case("VALUES") => Some(Keyword::Values),
        7 if value.eq_ignore_ascii_case("DECIMAL") => Some(Keyword::Decimal),
        7 if value.eq_ignore_ascii_case("EXPLAIN") => Some(Keyword::Explain),
        7 if value.eq_ignore_ascii_case("PRIMARY") => Some(Keyword::Primary),
        7 if value.eq_ignore_ascii_case("FOREIGN") => Some(Keyword::Foreign),
        8 if value.eq_ignore_ascii_case("NULLABLE") => Some(Keyword::Nullable),
        8 if value.eq_ignore_ascii_case("ROLLBACK") => Some(Keyword::Rollback),
        9 if value.eq_ignore_ascii_case("TIMESTAMP") => Some(Keyword::Timestamp),
        10 if value.eq_ignore_ascii_case("REFERENCES") => Some(Keyword::References),
        _ => None,
    }
}

impl Display for NumberKind<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NumberKind::Integer(value) => write!(f, "{}", value),
            NumberKind::Decimal(value) => f.write_str(value),
        }
    }
}
