use std::fmt::Display;

use crate::error::{SQLError, SQLErrorKind};
use crate::lexer::token::Token;
use crate::lexer::token_kind::{Keyword, TokenKind};

impl<'a> TryFrom<Token<'a>> for Op {
    type Error = SQLError<'a>;

    fn try_from(token: Token<'a>) -> Result<Self, Self::Error> {
        let op = match token.kind {
            TokenKind::Keyword(Keyword::And) => Op::And,
            TokenKind::Keyword(Keyword::Or) => Op::Or,
            TokenKind::Keyword(Keyword::Not) => Op::Not,
            TokenKind::Plus => Op::Add,
            TokenKind::Minus => Op::Sub,
            TokenKind::Asterisk => Op::Mul,
            TokenKind::Slash => Op::Div,
            TokenKind::Equals | TokenKind::EqualsEquals => Op::EqualsEquals,
            TokenKind::NotEquals => Op::NotEquals,
            TokenKind::LessThan => Op::LessThan,
            TokenKind::GreaterThan => Op::GreaterThan,
            TokenKind::LessThanOrEqual => Op::LessThanOrEqual,
            TokenKind::GreaterThanOrEqual => Op::GreaterThanOrEqual,
            _ => {
                return Err(SQLError::new(
                    SQLErrorKind::InvalidOperator { op: token.kind },
                    token.offset,
                ));
            }
        };
        Ok(op)
    }
}

#[derive(Debug, PartialEq, Copy, Clone)]
pub enum Op {
    And,
    Or,
    NotEquals,
    EqualsEquals,
    LessThan,
    GreaterThan,
    LessThanOrEqual,
    GreaterThanOrEqual,
    Not,
    IsNull,
    IsNotNull,
    Add,
    Sub,
    Mul,
    Div,
}

impl Display for Op {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Op::And => write!(f, "AND"),
            Op::Or => write!(f, "OR"),
            Op::Not => write!(f, "NOT "),
            Op::IsNull => write!(f, "IS NULL"),
            Op::IsNotNull => write!(f, "IS NOT NULL"),
            Op::Add => write!(f, "+"),
            Op::Sub => write!(f, "-"),
            Op::Mul => write!(f, "*"),
            Op::Div => write!(f, "/"),
            Op::NotEquals => write!(f, "!="),
            Op::EqualsEquals => write!(f, "=="),
            Op::LessThan => write!(f, "<"),
            Op::GreaterThan => write!(f, ">"),
            Op::LessThanOrEqual => write!(f, "<="),
            Op::GreaterThanOrEqual => write!(f, ">="),
        }
    }
}

impl Op {
    pub(crate) fn prefix_binding_power(&self) -> Option<((), u8)> {
        let res = match self {
            Op::Not => ((), 5),
            Op::Sub => ((), 12),
            _ => return None,
        };
        Some(res)
    }

    pub(crate) const NULL_TEST_BINDING_POWER: u8 = 6;

    pub(crate) fn is_null_test(self) -> bool {
        matches!(self, Self::IsNull | Self::IsNotNull)
    }

    pub(crate) fn infix_binding_power(&self) -> Option<(u8, u8)> {
        let res = match self {
            Op::Or => (1, 2),
            Op::And => (3, 4),
            Op::NotEquals
            | Op::EqualsEquals
            | Op::LessThan
            | Op::GreaterThan
            | Op::LessThanOrEqual
            | Op::GreaterThanOrEqual => (7, 8),
            Op::Add | Op::Sub => (9, 10),
            Op::Mul | Op::Div => (11, 12),
            _ => return None,
        };
        Some(res)
    }
}
