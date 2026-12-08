//! Count-prefixed tuples of tagged values. The count is little-endian; each
//! row field has a one-byte tag, a big-endian u32 length, and a payload.
//! Index keys reuse the numeric encodings and use terminated text fields.

use std::io;

use crate::error::TupleAllocationError;
use crate::{Decimal, Timestamp};

const STRING: u8 = 1;
const BOOLEAN: u8 = 2;
const INTEGER: u8 = 3;
const FLOAT: u8 = 4;
const NULL: u8 = 5;
const UNSIGNED_INTEGER: u8 = 6;
const DECIMAL: u8 = 7;
const TIMESTAMP: u8 = 8;
const CHAR: u8 = 9;

#[derive(Clone, Copy)]
enum Encoding {
    Row,
    IndexKey,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    String(String),
    Boolean(bool),
    Integer(i32),
    Float(f32),
    UnsignedInteger(u64),
    Decimal(Decimal),
    Timestamp(Timestamp),
    /// Fixed-width text, including its trailing pad spaces.
    Char(String),
}

impl Value {
    /// Type family name for diagnostics, independent of a column declaration.
    pub fn type_name(&self) -> &'static str {
        match self {
            Self::Null => "NULL",
            Self::String(_) => "text",
            Self::Boolean(_) => "boolean",
            Self::Integer(_) => "integer",
            Self::Float(_) => "float",
            Self::UnsignedInteger(_) => "unsigned integer",
            Self::Decimal(_) => "decimal",
            Self::Timestamp(_) => "timestamp",
            Self::Char(_) => "char",
        }
    }
}

impl std::fmt::Display for Value {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Null => write!(f, "NULL"),
            Self::String(v) => write!(f, "{v}"),
            Self::Boolean(v) => write!(f, "{v}"),
            Self::Integer(v) => write!(f, "{v}"),
            Self::Float(v) => write!(f, "{v}"),
            Self::UnsignedInteger(v) => write!(f, "{v}"),
            Self::Decimal(v) => write!(f, "{v}"),
            Self::Timestamp(v) => write!(f, "{v}"),
            Self::Char(v) => write!(f, "{v}"),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ValueRef<'a> {
    Null,
    String(&'a str),
    Boolean(bool),
    Integer(i32),
    Float(f32),
    UnsignedInteger(u64),
    Decimal(Decimal),
    Timestamp(Timestamp),
    Char(&'a str),
}

impl<'a> From<&'a Value> for ValueRef<'a> {
    fn from(value: &'a Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::String(v) => Self::String(v),
            Value::Boolean(v) => Self::Boolean(*v),
            Value::Integer(v) => Self::Integer(*v),
            Value::Float(v) => Self::Float(*v),
            Value::UnsignedInteger(v) => Self::UnsignedInteger(*v),
            Value::Decimal(v) => Self::Decimal(*v),
            Value::Timestamp(v) => Self::Timestamp(*v),
            Value::Char(v) => Self::Char(v),
        }
    }
}

impl From<ValueRef<'_>> for Value {
    fn from(value: ValueRef<'_>) -> Self {
        match value {
            ValueRef::Null => Self::Null,
            ValueRef::String(v) => Self::String(v.to_owned()),
            ValueRef::Boolean(v) => Self::Boolean(v),
            ValueRef::Integer(v) => Self::Integer(v),
            ValueRef::Float(v) => Self::Float(v),
            ValueRef::UnsignedInteger(v) => Self::UnsignedInteger(v),
            ValueRef::Decimal(v) => Self::Decimal(v),
            ValueRef::Timestamp(v) => Self::Timestamp(v),
            ValueRef::Char(v) => Self::Char(v.to_owned()),
        }
    }
}

pub fn encode_row(values: &[Value]) -> io::Result<Vec<u8>> {
    encode(values.iter().map(ValueRef::from), values.len(), Encoding::Row)
}

pub fn encode_refs(values: &[ValueRef<'_>]) -> io::Result<Vec<u8>> {
    encode(values.iter().copied(), values.len(), Encoding::Row)
}

pub fn encode_index<'a>(
    count: usize,
    values: impl Iterator<Item = io::Result<ValueRef<'a>>>,
) -> io::Result<Vec<u8>> {
    encode_fields(values, count, Encoding::IndexKey)
}

pub fn decode_row(bytes: &[u8]) -> io::Result<Vec<Value>> {
    decode_values(bytes, Value::from)
}

pub fn decode_refs(bytes: &[u8]) -> io::Result<Vec<ValueRef<'_>>> {
    decode_values(bytes, |value| value)
}

fn decode_values<'a, T>(
    bytes: &'a [u8],
    convert: impl Fn(ValueRef<'a>) -> T,
) -> io::Result<Vec<T>> {
    let mut input = bytes;
    let count = u32::from_le_bytes(take_array(&mut input)?) as usize;
    // Every field needs at least a tag and length, even NULL.
    if count > input.len() / 5 {
        return Err(eof());
    }
    let mut values = Vec::new();
    values.try_reserve_exact(count).map_err(|source| {
        io::Error::new(
            io::ErrorKind::OutOfMemory,
            TupleAllocationError::Values { value_count: count, source },
        )
    })?;
    for _ in 0..count {
        let [tag] = take_array(&mut input)?;
        let len = u32::from_be_bytes(take_array(&mut input)?) as usize;
        values.push(convert(decode(tag, take(&mut input, len)?)?));
    }
    if !input.is_empty() {
        return Err(invalid("trailing bytes after tuple"));
    }
    Ok(values)
}

fn take_array<const N: usize>(input: &mut &[u8]) -> io::Result<[u8; N]> {
    take(input, N)?.try_into().map_err(|_wrong_length| eof())
}

fn take<'a>(input: &mut &'a [u8], len: usize) -> io::Result<&'a [u8]> {
    if len > input.len() {
        return Err(eof());
    }
    let (head, tail) = input.split_at(len);
    *input = tail;
    Ok(head)
}

fn eof() -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, "truncated tuple")
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn decode(tag: u8, payload: &[u8]) -> io::Result<ValueRef<'_>> {
    match (tag, payload) {
        (NULL, []) => Ok(ValueRef::Null),
        (STRING | CHAR, bytes) => std::str::from_utf8(bytes)
            .map(if tag == CHAR { ValueRef::Char } else { ValueRef::String })
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e)),
        (BOOLEAN, [0]) => Ok(ValueRef::Boolean(false)),
        (BOOLEAN, [1]) => Ok(ValueRef::Boolean(true)),
        (INTEGER, [a, b, c, d]) => Ok(ValueRef::Integer(
            (u32::from_be_bytes([*a, *b, *c, *d]) ^ 0x8000_0000).cast_signed(),
        )),
        (FLOAT, [a, b, c, d]) => {
            let ordered = u32::from_be_bytes([*a, *b, *c, *d]);
            let bits = if ordered & 0x8000_0000 == 0 { !ordered } else { ordered ^ 0x8000_0000 };
            let value = f32::from_bits(bits);
            if value.is_nan() {
                return Err(invalid("NaN tuple float"));
            }
            Ok(ValueRef::Float(if value == 0.0 { 0.0 } else { value }))
        }
        (UNSIGNED_INTEGER, [a, b, c, d, e, f, g, h]) => {
            Ok(ValueRef::UnsignedInteger(u64::from_be_bytes([*a, *b, *c, *d, *e, *f, *g, *h])))
        }
        (DECIMAL, [scale, coefficient @ ..]) if coefficient.len() == 8 => {
            let coefficient = i64::from_be_bytes(coefficient.try_into().map_err(|_len| eof())?);
            Decimal::new(coefficient, *scale)
                .map(ValueRef::Decimal)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
        }
        (TIMESTAMP, bytes) if bytes.len() == 8 => {
            let ordered = u64::from_be_bytes(bytes.try_into().map_err(|_len| eof())?);
            Timestamp::from_unix_seconds((ordered ^ (1 << 63)).cast_signed())
                .map(ValueRef::Timestamp)
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
        }
        (NULL | BOOLEAN | INTEGER | FLOAT | UNSIGNED_INTEGER | DECIMAL | TIMESTAMP, _) => {
            Err(invalid("invalid tuple value length or payload"))
        }
        _ => Err(invalid("unknown tuple value tag")),
    }
}

fn encode<'a>(
    values: impl Iterator<Item = ValueRef<'a>>,
    count: usize,
    encoding: Encoding,
) -> io::Result<Vec<u8>> {
    encode_fields(values.map(Ok), count, encoding)
}

fn encode_fields<'a>(
    values: impl Iterator<Item = io::Result<ValueRef<'a>>>,
    count: usize,
    encoding: Encoding,
) -> io::Result<Vec<u8>> {
    let count = u32::try_from(count).map_err(|_count_out_of_range| {
        io::Error::new(io::ErrorKind::InvalidInput, "too many tuple values")
    })?;
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&count.to_le_bytes());
    for value in values {
        let (tag, payload): (u8, &[u8]);
        // Fixed-size payloads live in this iteration until they are written.
        let mut fixed = [0; 16];
        match value? {
            ValueRef::Null => {
                tag = NULL;
                payload = &[];
            }
            ValueRef::String(v) if matches!(encoding, Encoding::IndexKey) => {
                encode_text_key(&mut bytes, STRING, v);
                continue;
            }
            ValueRef::Char(v) if matches!(encoding, Encoding::IndexKey) => {
                encode_text_key(&mut bytes, CHAR, char_comparison_text(v));
                continue;
            }
            ValueRef::Char(v) => {
                tag = CHAR;
                payload = v.as_bytes();
            }
            ValueRef::String(v) => {
                tag = STRING;
                payload = v.as_bytes();
            }
            ValueRef::Boolean(v) => {
                tag = BOOLEAN;
                fixed[0] = v as u8;
                payload = &fixed[..1];
            }
            ValueRef::Integer(v) => {
                tag = INTEGER;
                fixed[..4].copy_from_slice(&(v.cast_unsigned() ^ 0x8000_0000).to_be_bytes());
                payload = &fixed[..4];
            }
            ValueRef::Float(v) => {
                if v.is_nan() {
                    return Err(invalid("NaN tuple float"));
                }
                tag = FLOAT;
                let bits = if v == 0.0 { 0.0_f32.to_bits() } else { v.to_bits() };
                let ordered = if bits & 0x8000_0000 == 0 { bits ^ 0x8000_0000 } else { !bits };
                fixed[..4].copy_from_slice(&ordered.to_be_bytes());
                payload = &fixed[..4];
            }
            ValueRef::UnsignedInteger(v) => {
                tag = UNSIGNED_INTEGER;
                fixed[..8].copy_from_slice(&v.to_be_bytes());
                payload = &fixed[..8];
            }
            ValueRef::Decimal(v) => {
                tag = DECIMAL;
                if matches!(encoding, Encoding::IndexKey) {
                    fixed = (v.key_coefficient().cast_unsigned() ^ (1 << 127)).to_be_bytes();
                    payload = &fixed;
                } else {
                    fixed[0] = v.scale();
                    fixed[1..9].copy_from_slice(&v.coefficient().to_be_bytes());
                    payload = &fixed[..9];
                }
            }
            ValueRef::Timestamp(v) => {
                tag = TIMESTAMP;
                fixed[..8]
                    .copy_from_slice(&(v.unix_seconds().cast_unsigned() ^ (1 << 63)).to_be_bytes());
                payload = &fixed[..8];
            }
        }
        let len = u32::try_from(payload.len()).map_err(|_length_out_of_range| {
            io::Error::new(io::ErrorKind::InvalidInput, "tuple value too large")
        })?;
        bytes.push(tag);
        bytes.extend_from_slice(&len.to_be_bytes());
        bytes.extend_from_slice(payload);
    }
    Ok(bytes)
}

/// The comparison form of CHAR text (also applied to its TEXT operand, if any).
pub fn char_comparison_text(text: &str) -> &str {
    text.trim_end_matches(' ')
}

fn encode_text_key(bytes: &mut Vec<u8>, tag: u8, text: &str) {
    // Valid UTF-8 bytes are at most 0xf4. Shifting them preserves order and
    // leaves zero as a terminator that sorts before any byte.
    bytes.push(tag);
    bytes.extend(text.bytes().map(|byte| byte + 1));
    bytes.push(0);
}
