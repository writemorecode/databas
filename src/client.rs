//! Synchronous TCP client for a Databas server.
//!
//! A client owns one TCP connection and executes one query at a time. Databas
//! currently has no pipelining or concurrent-query support.

use std::{
    fmt,
    net::{TcpStream, ToSocketAddrs},
};

use thiserror::Error;

use crate::protocol;
use crate::protocol::{
    COMPLETE, COMPLETE_COMMAND_OK, COMPLETE_EXPLAIN, COMPLETE_ROWS, COMPLETE_ROWS_AFFECTED,
    COMPLETE_SCHEMA_AFFECTED, ERROR, ErrorCode, Frame, PARAMETERIZED_QUERY, QUERY, READY, ROW,
    ROW_DESCRIPTION, STARTUP, TRANSACTION_STATUS, TRANSACTION_STATUS_REQUEST,
};
use crate::relational::Value;

/// A server-reported database error.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("server error {code:?} ({}): {message}", code.as_u16())]
pub struct ServerError {
    /// Stable, machine-readable error category.
    code: ErrorCode,
    /// Human-readable diagnostic supplied by the server.
    message: String,
}

impl ServerError {
    /// Returns the stable, machine-readable category supplied by the server.
    pub const fn code(&self) -> ErrorCode {
        self.code
    }

    /// Returns the human-readable diagnostic supplied by the server.
    pub fn message(&self) -> &str {
        &self.message
    }
}

/// Errors returned by the network client.
#[derive(Debug, Error)]
pub enum ClientError {
    /// The TCP connection or wire encoding failed.
    #[error(transparent)]
    Protocol(#[from] protocol::ProtocolError),
    /// The server rejected a startup or query request.
    #[error(transparent)]
    Server(#[from] ServerError),
    /// The server sent a valid frame in an invalid protocol state.
    #[error("unexpected server message: {0}")]
    UnexpectedMessage(&'static str),
    /// An `EXPLAIN` response contained invalid UTF-8.
    #[error("unexpected server message: EXPLAIN result is not UTF-8")]
    InvalidExplainUtf8 {
        /// The underlying UTF-8 decoding failure.
        #[source]
        source: std::str::Utf8Error,
    },
    /// The database name is empty or exceeds the protocol limit.
    #[error("invalid database name: {0}")]
    InvalidDatabaseName(&'static str),
}

/// Complete result of one SQL request.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum QueryResult {
    /// Textual physical plan returned by `EXPLAIN`.
    Explain(String),
    /// Named columns and typed rows returned by a row-producing statement.
    Rows {
        /// Display names in row-value order.
        columns: Vec<String>,
        /// Materialized result rows.
        rows: Vec<Vec<Value>>,
    },
    /// Number of rows changed by a data-modification statement.
    RowsAffected(u64),
    /// A schema statement completed successfully.
    SchemaAffected,
    /// A transaction command completed successfully.
    CommandOk,
}

impl fmt::Display for QueryResult {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Explain(plan) => formatter.write_str(plan),
            Self::Rows { rows, .. } => write!(formatter, "{} rows returned.", rows.len()),
            Self::RowsAffected(count) => write!(formatter, "{count} rows affected."),
            Self::SchemaAffected => formatter.write_str("Schema affected."),
            Self::CommandOk => formatter.write_str("Command executed."),
        }
    }
}

/// One synchronous connection to a Databas server.
#[derive(Debug)]
pub struct Client {
    stream: TcpStream,
}

impl Client {
    /// Connects to `address` and selects `database_name`.
    ///
    /// The server hosts exactly one configured database in protocol version 1;
    /// a different name is rejected with [`ErrorCode::DatabaseNotFound`].
    ///
    /// # Errors
    ///
    /// Returns an error if the name is invalid, TCP connection fails, the
    /// handshake is malformed, or the server rejects the database name.
    pub fn connect(address: impl ToSocketAddrs, database_name: &str) -> Result<Self, ClientError> {
        protocol::validate_database_name(database_name)
            .map_err(ClientError::InvalidDatabaseName)?;
        let mut stream = TcpStream::connect(address).map_err(protocol::ProtocolError::from)?;
        stream.set_nodelay(true).map_err(protocol::ProtocolError::from)?;
        protocol::write_frame(&mut stream, STARTUP, database_name.as_bytes())?;

        let frame = read_required_frame(&mut stream, "server closed during startup")?;
        match frame.kind {
            READY if frame.payload.is_empty() => Ok(Self { stream }),
            READY => Err(ClientError::UnexpectedMessage("READY payload must be empty")),
            ERROR => Err(decode_server_error(&frame.payload)?.into()),
            _ => Err(ClientError::UnexpectedMessage("expected READY or ERROR during startup")),
        }
    }

    /// Returns whether this connection has an explicit transaction open.
    ///
    /// The server reports its session state, including changes from multi-item
    /// requests and requests that failed after executing some items.
    ///
    /// # Errors
    ///
    /// Returns an error if the connection fails or the response is malformed.
    pub fn has_active_transaction(&mut self) -> Result<bool, ClientError> {
        protocol::write_frame(&mut self.stream, TRANSACTION_STATUS_REQUEST, &[])?;
        let frame =
            read_required_frame(&mut self.stream, "server closed during transaction status")?;
        match (frame.kind, frame.payload.as_slice()) {
            (TRANSACTION_STATUS, [0]) => Ok(false),
            (TRANSACTION_STATUS, [1]) => Ok(true),
            (TRANSACTION_STATUS, _) => {
                Err(ClientError::UnexpectedMessage("invalid transaction status payload"))
            }
            (ERROR, payload) => Err(decode_server_error(payload)?.into()),
            _ => Err(ClientError::UnexpectedMessage("expected transaction status or ERROR")),
        }
    }

    /// Executes one or more SQL items and collects the final item's result.
    ///
    /// Earlier results in a multi-item request are discarded. Row frames for
    /// the final item are streamed by the server but collected into memory by
    /// this convenience API. Calls are strictly sequential on this connection.
    ///
    /// # Errors
    ///
    /// Returns an error if SQL execution fails, the connection is interrupted,
    /// or the server sends a malformed response. A server execution error does
    /// not close the connection, so the client may issue another query.
    pub fn execute(&mut self, sql: &str) -> Result<QueryResult, ClientError> {
        self.execute_request(QUERY, sql.as_bytes())
    }

    /// Executes SQL with typed values for `$1`, `$2`, etc. or `?` placeholders.
    /// Numbered placeholders can be repeated; `?` takes the next position after
    /// the highest one seen so far. Positions are shared across the request.
    /// Nonempty parameter lists require a server that supports parameter binding.
    pub fn execute_with_params(
        &mut self,
        sql: &str,
        params: &[Value],
    ) -> Result<QueryResult, ClientError> {
        if params.is_empty() {
            return self.execute(sql);
        }
        let payload = protocol::encode_parameterized_query(sql, params)?;
        self.execute_request(PARAMETERIZED_QUERY, &payload)
    }

    fn execute_request(&mut self, kind: u8, payload: &[u8]) -> Result<QueryResult, ClientError> {
        protocol::write_frame(&mut self.stream, kind, payload)?;
        let mut columns = None;
        let mut rows = Vec::new();

        loop {
            let frame = read_required_frame(&mut self.stream, "server closed during query")?;
            match frame.kind {
                ROW_DESCRIPTION if columns.is_none() && rows.is_empty() => {
                    columns = Some(protocol::decode_row_description(&frame.payload)?);
                }
                ROW_DESCRIPTION => {
                    return Err(ClientError::UnexpectedMessage(
                        "duplicate or late ROW_DESCRIPTION",
                    ));
                }
                ROW if columns.is_some() => rows.push(protocol::decode_row(&frame.payload)?),
                ROW => return Err(ClientError::UnexpectedMessage("ROW before ROW_DESCRIPTION")),
                COMPLETE => return decode_complete(&frame.payload, columns, rows),
                ERROR => return Err(decode_server_error(&frame.payload)?.into()),
                _ => {
                    return Err(ClientError::UnexpectedMessage(
                        "expected ROW, COMPLETE, or ERROR during query",
                    ));
                }
            }
        }
    }
}

fn read_required_frame(
    stream: &mut TcpStream,
    eof_message: &'static str,
) -> Result<Frame, ClientError> {
    protocol::read_frame(stream)?.ok_or(ClientError::UnexpectedMessage(eof_message))
}

fn decode_server_error(payload: &[u8]) -> Result<ServerError, ClientError> {
    let (code, message) = protocol::decode_error(payload)?;
    Ok(ServerError { code, message })
}

fn decode_complete(
    payload: &[u8],
    columns: Option<Vec<String>>,
    rows: Vec<Vec<Value>>,
) -> Result<QueryResult, ClientError> {
    let Some((&kind, data)) = payload.split_first() else {
        return Err(ClientError::UnexpectedMessage("COMPLETE payload is empty"));
    };
    if kind != COMPLETE_ROWS && columns.is_some() {
        return Err(ClientError::UnexpectedMessage(
            "ROW_DESCRIPTION preceded a non-row completion",
        ));
    }
    match kind {
        COMPLETE_ROWS => {
            let expected = decode_completion_count(data, "row completion count is invalid")?;
            if expected != rows.len() as u64 {
                return Err(ClientError::UnexpectedMessage("row completion count does not match"));
            }
            let columns = columns
                .ok_or(ClientError::UnexpectedMessage("row completion without ROW_DESCRIPTION"))?;
            if rows.iter().any(|row| row.len() != columns.len()) {
                return Err(ClientError::UnexpectedMessage("row width does not match columns"));
            }
            Ok(QueryResult::Rows { columns, rows })
        }
        COMPLETE_EXPLAIN => {
            let plan = std::str::from_utf8(data)
                .map_err(|source| ClientError::InvalidExplainUtf8 { source })?;
            Ok(QueryResult::Explain(plan.to_owned()))
        }
        COMPLETE_ROWS_AFFECTED => {
            let count = decode_completion_count(data, "rows-affected count is invalid")?;
            Ok(QueryResult::RowsAffected(count))
        }
        COMPLETE_SCHEMA_AFFECTED if data.is_empty() => Ok(QueryResult::SchemaAffected),
        COMPLETE_COMMAND_OK if data.is_empty() => Ok(QueryResult::CommandOk),
        COMPLETE_SCHEMA_AFFECTED | COMPLETE_COMMAND_OK => {
            Err(ClientError::UnexpectedMessage("completion payload has trailing bytes"))
        }
        _ => Err(ClientError::UnexpectedMessage("unknown completion kind")),
    }
}

fn decode_completion_count(data: &[u8], invalid_message: &'static str) -> Result<u64, ClientError> {
    let [b0, b1, b2, b3, b4, b5, b6, b7] = data else {
        return Err(ClientError::UnexpectedMessage(invalid_message));
    };
    Ok(u64::from_be_bytes([*b0, *b1, *b2, *b3, *b4, *b5, *b6, *b7]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_description_is_rejected_for_non_row_completions() {
        for completion in [
            vec![COMPLETE_EXPLAIN],
            [COMPLETE_ROWS_AFFECTED, 0, 0, 0, 0, 0, 0, 0, 0].to_vec(),
            vec![COMPLETE_SCHEMA_AFFECTED],
            vec![COMPLETE_COMMAND_OK],
        ] {
            assert!(matches!(
                decode_complete(&completion, Some(vec![]), vec![]),
                Err(ClientError::UnexpectedMessage(
                    "ROW_DESCRIPTION preceded a non-row completion"
                ))
            ));
        }
    }
}
