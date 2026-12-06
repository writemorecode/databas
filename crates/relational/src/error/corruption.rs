use std::fmt;

use thiserror::Error;

use crate::PageId;

/// Corruption detected in an encoded database component.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{}", format_corruption_error(*component, *page_id, kind))]
pub struct CorruptionError {
    /// Component whose bytes or structure were invalid.
    pub(crate) component: CorruptionComponent,
    /// Page containing the corruption, when known.
    pub(crate) page_id: Option<PageId>,
    /// Specific validation failure.
    #[source]
    pub(crate) kind: CorruptionKind,
}

/// Logical component in which corruption was detected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CorruptionComponent {
    Catalog,
    TableRecord,
    IndexEntry,
}

/// Specific malformed on-disk condition.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum CorruptionKind {
    #[error("table key has invalid length {actual}")]
    InvalidTableKeyLength { actual: usize },
    #[error("invalid row locator in index entry")]
    InvalidIndexRowLocator,
    #[error("invalid key metadata for table {table}")]
    InvalidTableKeyMetadata { table: String },
    #[error("missing system catalog root page {page_id}")]
    MissingSystemCatalogRoot { page_id: PageId },
    #[error("unexpected system catalog root page: expected {expected}, got {actual}")]
    UnexpectedSystemCatalogRoot { expected: PageId, actual: PageId },
    #[error("invalid catalog row in {table}: {reason}")]
    InvalidCatalogRow { table: &'static str, reason: String },
    #[error("invalid table record in {table} at key {table_key:02x?}: {reason}")]
    InvalidTableRecord { table: String, table_key: Vec<u8>, reason: String },
}

impl fmt::Display for CorruptionComponent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Catalog => write!(f, "catalog"),
            Self::TableRecord => write!(f, "table record"),
            Self::IndexEntry => write!(f, "index entry"),
        }
    }
}

fn format_corruption_error(
    component: CorruptionComponent,
    page_id: Option<PageId>,
    kind: &CorruptionKind,
) -> String {
    match page_id {
        Some(page_id) => format!("{component} (page {page_id}): {kind}"),
        None => format!("{component}: {kind}"),
    }
}
