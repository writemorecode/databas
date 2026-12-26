//! Databas TCP wire-protocol primitives.
//!
//! The protocol uses versioned, length-prefixed frames with a 12-byte header,
//! `DBAS` magic, and a 16 MiB payload limit. This module exposes stable server
//! error codes; frame codecs remain an implementation detail shared by the
//! client and server.

use std::io::{self, Read, Write};

use thiserror::Error;

use crate::relational::{Decimal, Timestamp, Value};

const MAGIC: [u8; 4] = *b"DBAS";
const VERSION: u16 = 1;
const MAX_PAYLOAD_LEN: usize = 16 * 1024 * 1024;
pub(crate) const HEADER_LEN: usize = 12;

pub(crate) const STARTUP: u8 = 0x01;
pub(crate) const READY: u8 = 0x02;
pub(crate) const QUERY: u8 = 0x03;
// Requests the current connection's explicit transaction state (empty payload).
pub(crate) const TRANSACTION_STATUS_REQUEST: u8 = 0x04;
// u32 SQL byte length, UTF-8 SQL, then a value vector in ROW payload format.
pub(crate) const PARAMETERIZED_QUERY: u8 = 0x05;
pub(crate) const ROW: u8 = 0x10;
pub(crate) const COMPLETE: u8 = 0x11;
pub(crate) const ROW_DESCRIPTION: u8 = 0x12;
// One-byte payload: 0 = idle, 1 = in an explicit transaction.
pub(crate) const TRANSACTION_STATUS: u8 = 0x13;
pub(crate) const ERROR: u8 = 0x7f;

pub(crate) const COMPLETE_ROWS: u8 = 0x00;
pub(crate) const COMPLETE_EXPLAIN: u8 = 0x01;
pub(crate) const COMPLETE_ROWS_AFFECTED: u8 = 0x02;
pub(crate) const COMPLETE_SCHEMA_AFFECTED: u8 = 0x03;
pub(crate) const COMPLETE_COMMAND_OK: u8 = 0x04;

/// Stable error code sent by a Databas server.
///
/// Clients should make decisions using this code and treat the accompanying
/// message as a human-readable diagnostic. Unknown codes are retained so a
/// version-1 client can report codes introduced by a newer server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorCode {
    /// A frame or protocol state was invalid.
    ProtocolError,
    /// The peer uses an unsupported protocol version.
    UnsupportedProtocolVersion,
    /// The requested database name is not served by this endpoint.
    DatabaseNotFound,
    /// A request payload is invalid.
    InvalidRequest,
    /// SQL could not be parsed.
    SyntaxError,
    /// A schema or data constraint was violated.
    ConstraintViolation,
    /// An argument or referenced database object is invalid.
    InvalidArgument,
    /// A database or protocol resource limit was exceeded.
    LimitExceeded,
    /// Transaction state made the request invalid.
    TransactionError,
    /// SQL planning failed.
    PlanningError,
    /// Query execution failed.
    ExecutionError,
    /// Database storage encountered an I/O failure.
    StorageIoError,
    /// The database or WAL is corrupt.
    DatabaseCorruption,
    /// The server encountered an internal invariant failure.
    InternalError,
    /// A code unknown to this client implementation.
    Unknown(u16),
}

impl ErrorCode {
    /// Returns the numeric representation used on the wire.
    pub(crate) const fn as_u16(self) -> u16 {
        match self {
            Self::ProtocolError => 1,
            Self::UnsupportedProtocolVersion => 2,
            Self::DatabaseNotFound => 3,
            Self::InvalidRequest => 4,
            Self::SyntaxError => 100,
            Self::ConstraintViolation => 200,
            Self::InvalidArgument => 201,
            Self::LimitExceeded => 202,
            Self::TransactionError => 203,
            Self::PlanningError => 300,
            Self::ExecutionError => 400,
            Self::StorageIoError => 500,
            Self::DatabaseCorruption => 501,
            Self::InternalError => 599,
            Self::Unknown(code) => code,
        }
    }

    const fn from_u16(code: u16) -> Self {
        match code {
            1 => Self::ProtocolError,
            2 => Self::UnsupportedProtocolVersion,
            3 => Self::DatabaseNotFound,
            4 => Self::InvalidRequest,
            100 => Self::SyntaxError,
            200 => Self::ConstraintViolation,
            201 => Self::InvalidArgument,
            202 => Self::LimitExceeded,
            203 => Self::TransactionError,
            300 => Self::PlanningError,
            400 => Self::ExecutionError,
            500 => Self::StorageIoError,
            501 => Self::DatabaseCorruption,
            599 => Self::InternalError,
            other => Self::Unknown(other),
        }
    }
}

/// Validates the database name constraints shared by startup clients and servers.
pub(crate) fn validate_database_name(name: &str) -> Result<(), &'static str> {
    if name.is_empty() {
        return Err("name cannot be empty");
    }
    if name.len() > 255 {
        return Err("name cannot exceed 255 bytes");
    }
    if name.as_bytes().contains(&0) {
        return Err("name cannot contain NUL");
    }
    Ok(())
}

/// Failure while reading or writing protocol data.
#[derive(Debug, Error)]
pub enum ProtocolError {
    /// The underlying stream failed.
    #[error("protocol I/O error: {0}")]
    Io(#[from] io::Error),
    /// A frame did not begin with the Databas magic bytes.
    #[error("invalid protocol magic")]
    InvalidMagic,
    /// A peer sent a protocol version this implementation does not support.
    #[error("unsupported protocol version {0}")]
    UnsupportedVersion(u16),
    /// A frame payload exceeds the protocol limit.
    #[error("frame payload is {length} bytes; maximum is {MAX_PAYLOAD_LEN}")]
    FrameTooLarge { length: usize },
    /// A frame or message payload is malformed.
    #[error("malformed protocol message: {0}")]
    Malformed(&'static str),
    /// A text field in a message payload is not valid UTF-8.
    #[error("malformed protocol message: {context}")]
    InvalidUtf8 {
        /// Description of the malformed text field.
        context: &'static str,
        /// The underlying UTF-8 decoding failure.
        #[source]
        source: std::str::Utf8Error,
    },
    /// Memory for decoded row values could not be reserved.
    #[error("failed to allocate storage for {value_count} row values")]
    RowAllocationFailed {
        /// Number of values declared by the row payload.
        value_count: usize,
        /// The underlying allocation failure.
        #[source]
        source: std::collections::TryReserveError,
    },
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Frame {
    pub kind: u8,
    pub payload: Vec<u8>,
}

pub(crate) fn read_frame(reader: &mut impl Read) -> Result<Option<Frame>, ProtocolError> {
    let mut header = [0_u8; HEADER_LEN];
    loop {
        match reader.read(&mut header[..1]) {
            Ok(0) => return Ok(None),
            Ok(_) => break,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error.into()),
        }
    }
    reader.read_exact(&mut header[1..])?;

    let mut frame = decode_header(&header)?;
    reader.read_exact(&mut frame.payload)?;
    Ok(Some(frame))
}

pub(crate) fn decode_header(header: &[u8; HEADER_LEN]) -> Result<Frame, ProtocolError> {
    if header[..4] != MAGIC {
        return Err(ProtocolError::InvalidMagic);
    }
    let version = u16::from_be_bytes([header[4], header[5]]);
    if version != VERSION {
        return Err(ProtocolError::UnsupportedVersion(version));
    }
    if header[7] != 0 {
        return Err(ProtocolError::Malformed("frame flags must be zero"));
    }

    let length = u32::from_be_bytes([header[8], header[9], header[10], header[11]]) as usize;
    if length > MAX_PAYLOAD_LEN {
        return Err(ProtocolError::FrameTooLarge { length });
    }
    Ok(Frame { kind: header[6], payload: vec![0; length] })
}

pub(crate) fn write_frame(
    writer: &mut impl Write,
    kind: u8,
    payload: &[u8],
) -> Result<(), ProtocolError> {
    writer.write_all(&encode_header(kind, payload)?)?;
    writer.write_all(payload)?;
    Ok(())
}

pub(crate) fn encode_header(kind: u8, payload: &[u8]) -> Result<[u8; HEADER_LEN], ProtocolError> {
    if payload.len() > MAX_PAYLOAD_LEN {
        return Err(ProtocolError::FrameTooLarge { length: payload.len() });
    }
    let length = u32::try_from(payload.len())
        .map_err(|_out_of_range| ProtocolError::FrameTooLarge { length: payload.len() })?;
    let mut header = [0_u8; HEADER_LEN];
    header[..4].copy_from_slice(&MAGIC);
    header[4..6].copy_from_slice(&VERSION.to_be_bytes());
    header[6] = kind;
    header[8..12].copy_from_slice(&length.to_be_bytes());
    Ok(header)
}

pub(crate) fn encode_error(code: ErrorCode, message: &str) -> Vec<u8> {
    let mut payload = Vec::with_capacity(2 + message.len());
    payload.extend_from_slice(&code.as_u16().to_be_bytes());
    payload.extend_from_slice(message.as_bytes());
    payload
}

pub(crate) fn decode_error(payload: &[u8]) -> Result<(ErrorCode, String), ProtocolError> {
    if payload.len() < 2 {
        return Err(ProtocolError::Malformed("error response has no error code"));
    }
    let code = ErrorCode::from_u16(u16::from_be_bytes([payload[0], payload[1]]));
    let message = std::str::from_utf8(&payload[2..]).map_err(|source| {
        ProtocolError::InvalidUtf8 { context: "error message is not UTF-8", source }
    })?;
    Ok((code, message.to_owned()))
}

pub(crate) fn encode_row_description(columns: &[String]) -> Result<Vec<u8>, ProtocolError> {
    let count = u32::try_from(columns.len())
        .map_err(|_out_of_range| ProtocolError::Malformed("too many result columns"))?;
    let mut payload = Vec::new();
    payload.extend_from_slice(&count.to_be_bytes());
    for column in columns {
        let length = u32::try_from(column.len())
            .map_err(|_out_of_range| ProtocolError::Malformed("column name is too large"))?;
        payload.extend_from_slice(&length.to_be_bytes());
        payload.extend_from_slice(column.as_bytes());
    }
    Ok(payload)
}

pub(crate) fn decode_row_description(payload: &[u8]) -> Result<Vec<String>, ProtocolError> {
    let mut decoder = Decoder::new(payload);
    let count = decoder.u32()? as usize;
    if count > decoder.remaining() / size_of::<u32>() {
        return Err(ProtocolError::Malformed("column count exceeds row description payload"));
    }
    let mut columns = Vec::new();
    columns
        .try_reserve(count)
        .map_err(|source| ProtocolError::RowAllocationFailed { value_count: count, source })?;
    for _ in 0..count {
        let length = decoder.u32()? as usize;
        let bytes = decoder.bytes(length)?;
        let name = std::str::from_utf8(bytes).map_err(|source| ProtocolError::InvalidUtf8 {
            context: "column name is not UTF-8",
            source,
        })?;
        columns.push(name.to_owned());
    }
    if decoder.remaining() != 0 {
        return Err(ProtocolError::Malformed("row description has trailing bytes"));
    }
    Ok(columns)
}

pub(crate) fn encode_row(values: &[Value]) -> Result<Vec<u8>, ProtocolError> {
    let count = u32::try_from(values.len())
        .map_err(|_out_of_range| ProtocolError::Malformed("row has too many values"))?;
    let mut payload = Vec::new();
    payload.extend_from_slice(&count.to_be_bytes());
    for value in values {
        match value {
            Value::Null => payload.push(0x00),
            Value::String(text) | Value::Char(text) => {
                payload.push(if matches!(value, Value::Char(_)) { 0x08 } else { 0x01 });
                let length = u32::try_from(text.len())
                    .map_err(|_out_of_range| ProtocolError::Malformed("text value is too large"))?;
                payload.extend_from_slice(&length.to_be_bytes());
                payload.extend_from_slice(text.as_bytes());
            }
            Value::Boolean(value) => {
                payload.push(0x02);
                payload.push(u8::from(*value));
            }
            Value::Integer(value) => {
                payload.push(0x03);
                payload.extend_from_slice(&value.to_be_bytes());
            }
            Value::Float(value) => {
                if value.is_nan() {
                    return Err(ProtocolError::Malformed("NaN float value"));
                }
                payload.push(0x04);
                payload.extend_from_slice(&value.to_bits().to_be_bytes());
            }
            Value::UnsignedInteger(value) => {
                payload.push(0x05);
                payload.extend_from_slice(&value.to_be_bytes());
            }
            Value::Decimal(value) => {
                payload.push(0x06);
                payload.push(value.scale());
                payload.extend_from_slice(&value.coefficient().to_be_bytes());
            }
            Value::Timestamp(value) => {
                payload.push(0x07);
                payload.extend_from_slice(&value.unix_seconds().to_be_bytes());
            }
        }
        if payload.len() > MAX_PAYLOAD_LEN {
            return Err(ProtocolError::FrameTooLarge { length: payload.len() });
        }
    }
    Ok(payload)
}

pub(crate) fn decode_row(payload: &[u8]) -> Result<Vec<Value>, ProtocolError> {
    let mut decoder = Decoder::new(payload);
    let count = decoder.u32()? as usize;
    if count > decoder.remaining() {
        return Err(ProtocolError::Malformed("row value count exceeds payload"));
    }
    let mut values = Vec::new();
    values
        .try_reserve_exact(count)
        .map_err(|source| ProtocolError::RowAllocationFailed { value_count: count, source })?;
    for _ in 0..count {
        let tag = decoder.u8()?;
        values.push(match tag {
            0x00 => Value::Null,
            0x01 | 0x08 => {
                let length = decoder.u32()? as usize;
                let bytes = decoder.bytes(length)?;
                let value = std::str::from_utf8(bytes).map_err(|source| {
                    ProtocolError::InvalidUtf8 { context: "text value is not UTF-8", source }
                })?;
                if tag == 0x08 {
                    Value::Char(value.to_owned())
                } else {
                    Value::String(value.to_owned())
                }
            }
            0x02 => match decoder.u8()? {
                0 => Value::Boolean(false),
                1 => Value::Boolean(true),
                _ => return Err(ProtocolError::Malformed("invalid boolean value")),
            },
            0x03 => Value::Integer(i32::from_be_bytes(decoder.array()?)),
            0x04 => {
                let value = f32::from_bits(u32::from_be_bytes(decoder.array()?));
                if value.is_nan() {
                    return Err(ProtocolError::Malformed("NaN float value"));
                }
                Value::Float(value)
            }
            0x05 => Value::UnsignedInteger(u64::from_be_bytes(decoder.array()?)),
            0x06 => {
                let scale = decoder.u8()?;
                let coefficient = i64::from_be_bytes(decoder.array()?);
                Value::Decimal(
                    Decimal::new(coefficient, scale)
                        .map_err(|_overflow| ProtocolError::Malformed("decimal out of range"))?,
                )
            }
            0x07 => Value::Timestamp(
                Timestamp::from_unix_seconds(i64::from_be_bytes(decoder.array()?))
                    .map_err(|_out_of_range| ProtocolError::Malformed("timestamp out of range"))?,
            ),
            _ => return Err(ProtocolError::Malformed("unknown row value tag")),
        });
    }
    if decoder.remaining() != 0 {
        return Err(ProtocolError::Malformed("row has trailing bytes"));
    }
    Ok(values)
}

pub(crate) fn encode_parameterized_query(
    sql: &str,
    params: &[Value],
) -> Result<Vec<u8>, ProtocolError> {
    let prefix_len = size_of::<u32>().saturating_add(sql.len());
    if prefix_len > MAX_PAYLOAD_LEN {
        return Err(ProtocolError::FrameTooLarge { length: prefix_len });
    }
    let sql_len = u32::try_from(sql.len())
        .map_err(|_out_of_range| ProtocolError::FrameTooLarge { length: prefix_len })?;
    let values = encode_row(params)?;
    let length = prefix_len + values.len();
    if length > MAX_PAYLOAD_LEN {
        return Err(ProtocolError::FrameTooLarge { length });
    }
    let mut payload = Vec::with_capacity(length);
    payload.extend_from_slice(&sql_len.to_be_bytes());
    payload.extend_from_slice(sql.as_bytes());
    payload.extend_from_slice(&values);
    Ok(payload)
}

pub(crate) fn decode_parameterized_query(
    payload: &[u8],
) -> Result<(&str, Vec<Value>), ProtocolError> {
    let mut decoder = Decoder::new(payload);
    let sql_len = decoder.u32()? as usize;
    let sql = std::str::from_utf8(decoder.bytes(sql_len)?)
        .map_err(|source| ProtocolError::InvalidUtf8 { context: "query is not UTF-8", source })?;
    let params = decode_row(decoder.bytes(decoder.remaining())?)?;
    Ok((sql, params))
}

struct Decoder<'a> {
    input: &'a [u8],
    position: usize,
}

impl<'a> Decoder<'a> {
    fn new(input: &'a [u8]) -> Self {
        Self { input, position: 0 }
    }

    fn remaining(&self) -> usize {
        self.input.len() - self.position
    }

    fn bytes(&mut self, length: usize) -> Result<&'a [u8], ProtocolError> {
        let end = self
            .position
            .checked_add(length)
            .filter(|end| *end <= self.input.len())
            .ok_or(ProtocolError::Malformed("message payload is truncated"))?;
        let bytes = &self.input[self.position..end];
        self.position = end;
        Ok(bytes)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], ProtocolError> {
        let mut array = [0; N];
        array.copy_from_slice(self.bytes(N)?);
        Ok(array)
    }

    fn u8(&mut self) -> Result<u8, ProtocolError> {
        Ok(self.array::<1>()?[0])
    }

    fn u32(&mut self) -> Result<u32, ProtocolError> {
        Ok(u32::from_be_bytes(self.array()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_round_trips() {
        let mut bytes = Vec::new();
        write_frame(&mut bytes, QUERY, b"SELECT 1;").unwrap();

        assert_eq!(
            read_frame(&mut bytes.as_slice()).unwrap(),
            Some(Frame { kind: QUERY, payload: b"SELECT 1;".to_vec() })
        );
    }

    #[test]
    fn row_round_trips_all_value_types() {
        let values = vec![
            Value::Null,
            Value::String("hello".to_owned()),
            Value::Boolean(true),
            Value::Integer(-42),
            Value::Float(1.5),
            Value::UnsignedInteger(u64::MAX),
            Value::Decimal("-9999999999.90".parse().unwrap()),
            Value::Timestamp("1900-12-31 23:59:59".parse().unwrap()),
            Value::Char("é ".to_owned()),
        ];

        let encoded = encode_row(&values).unwrap();

        let decoded = decode_row(&encoded).unwrap();
        assert_eq!(decoded, values);
        assert!(matches!(decoded[6], Value::Decimal(decimal) if decimal.scale() == 2));
    }

    #[test]
    fn row_rejects_malformed_decimal_and_timestamp_payloads() {
        let mut decimal = vec![0, 0, 0, 1, 0x06, 19];
        decimal.extend_from_slice(&0_i64.to_be_bytes());
        assert!(matches!(
            decode_row(&decimal),
            Err(ProtocolError::Malformed("decimal out of range"))
        ));
        let mut timestamp = vec![0, 0, 0, 1, 0x07];
        timestamp.extend_from_slice(&i64::MAX.to_be_bytes());
        assert!(matches!(
            decode_row(&timestamp),
            Err(ProtocolError::Malformed("timestamp out of range"))
        ));
        assert!(decode_row(&timestamp[..9]).is_err());
    }

    #[test]
    fn parameterized_query_validates_sql_and_the_complete_value_vector() {
        let sql = "SELECT 'é', $1, $2;";
        let params = vec![Value::Null, Value::Integer(-42)];
        let mut payload = encode_parameterized_query(sql, &params).unwrap();
        assert_eq!(decode_parameterized_query(&payload).unwrap(), (sql, params));
        for length in 0..payload.len() {
            assert!(decode_parameterized_query(&payload[..length]).is_err());
        }
        payload.push(0);
        assert!(decode_parameterized_query(&payload).is_err());
        assert!(matches!(
            decode_parameterized_query(&[0, 0, 0, 1, 0xff, 0, 0, 0, 0]),
            Err(ProtocolError::InvalidUtf8 { .. })
        ));
    }

    #[test]
    fn unknown_error_codes_are_preserved() {
        assert_eq!(ErrorCode::from_u16(777), ErrorCode::Unknown(777));
        assert_eq!(ErrorCode::Unknown(777).as_u16(), 777);
    }

    #[test]
    fn database_name_validation_uses_byte_length_and_rejects_nul() {
        assert_eq!(validate_database_name(""), Err("name cannot be empty"));
        assert!(validate_database_name(&"a".repeat(255)).is_ok());
        assert_eq!(validate_database_name(&"a".repeat(256)), Err("name cannot exceed 255 bytes"));
        assert!(validate_database_name(&"é".repeat(127)).is_ok());
        assert_eq!(
            validate_database_name(&format!("{}é", "a".repeat(254))),
            Err("name cannot exceed 255 bytes")
        );
        assert_eq!(validate_database_name("a\0b"), Err("name cannot contain NUL"));
    }
}
