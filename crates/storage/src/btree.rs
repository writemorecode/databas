//! Foundational byte-oriented B+-tree cursor.
//!
//! This module is intentionally below table and index interpretation. It works
//! only with raw byte keys and raw byte values stored in `RawLeaf` pages
//! and separator byte keys stored in `RawInterior` pages.

use std::cmp::Ordering;

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering as AtomicOrdering},
};

use crate::error::{
    CorruptionComponent, CorruptionError, CorruptionKind, StorageError, StorageResult,
};
use crate::page::format::{
    INTERIOR_CELL_PREFIX_SIZE, KIND_OFFSET, LEAF_CELL_PREFIX_SIZE,
    MAX_INLINE_OVERFLOW_PAYLOAD_BYTES, NO_OVERFLOW_PAGE_ID, PageKind,
};
use crate::page::{
    BoundResult, Interior, Leaf, PageError, RawInterior, RawLeaf, Read, SearchResult, Write,
};
use crate::page_cache::{PageCache, PinGuard};
use crate::{PAGE_SIZE, PageId, TxnId};
use crate::{overflow, page};

mod mutation;
mod payload;
mod rebalance;
mod rebalance_policy;
mod reclaim;
mod record;
mod root;
mod scan;
mod search;
mod split;

pub use record::Record;
pub use root::{initialize_empty_root, validate_tree_page_formats};
pub use scan::{Direction, KeyBounds, Scan, Tree};

/// Shared navigation over the stable physical root address.
#[derive(Clone)]
pub struct TreeReader {
    page_cache: PageCache,
    root_page_id: PageId,
    mutation_epoch: Arc<AtomicU64>,
}

pub struct TreeWriter {
    reader: TreeReader,
    txn_id: TxnId,
}

impl TreeWriter {
    pub fn new(cache: PageCache, root: PageId, txn_id: TxnId) -> StorageResult<Self> {
        Ok(Self { reader: TreeReader::new(cache, root)?, txn_id })
    }
}

impl std::ops::Deref for TreeWriter {
    type Target = TreeReader;

    fn deref(&self) -> &TreeReader {
        &self.reader
    }
}

/// Identifies which child pointer of an interior page led to a descended path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChildSlotRef {
    /// The child pointer stored in one interior cell.
    Slot(u16),
    /// The dedicated rightmost child pointer of the page.
    Rightmost,
}

/// One step of the path from the root to a target leaf page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PathFrame {
    /// Interior page traversed on the way down.
    page_id: PageId,
    /// Child reference followed from that interior page.
    child_ref: ChildSlotRef,
}

/// Split result that still needs to be inserted into an ancestor page.
#[derive(Debug, Clone)]
struct PendingSplit {
    /// Separator key promoted out of the split page.
    separator: Separator,
    /// Left child page after the split.
    left_page_id: PageId,
    /// Right child page after the split.
    right_page_id: PageId,
}

enum LeafSplitCell<'a> {
    Stored { key_len: usize, value_len: usize, inline: &'a [u8], overflow: Option<PageId> },
    New { key: &'a [u8], value: &'a [u8] },
}

/// Child pointer plus the maximum key reachable through that child.
#[derive(Debug, Clone)]
struct ChildEntry {
    page_id: PageId,
    max_key: Option<Separator>,
}

#[derive(Debug, Clone)]
enum Separator {
    Stored { inline: Box<[u8]>, len: usize, overflow: Option<PageId> },
    New(Vec<u8>),
}

impl Separator {
    fn encoded_size(&self) -> usize {
        INTERIOR_CELL_PREFIX_SIZE
            + match self {
                Self::Stored { inline, .. } => inline.len(),
                Self::New(key) => local_payload_len(key.len()),
            }
    }

    fn key(&self, cache: &PageCache, page: PageId) -> StorageResult<Vec<u8>> {
        match self {
            Self::Stored { inline, len, overflow } => {
                payload::materialize_payload(cache, page, inline, *overflow, *len)
            }
            Self::New(key) => Ok(key.clone()),
        }
    }

    fn overflow(&self) -> Option<PageId> {
        match self {
            Self::Stored { overflow, .. } => *overflow,
            Self::New(_) => None,
        }
    }
}

impl LeafSplitCell<'_> {
    fn encoded_size(&self) -> usize {
        LEAF_CELL_PREFIX_SIZE
            + match self {
                Self::Stored { inline, .. } => inline.len(),
                Self::New { key, value } => local_payload_len(key.len() + value.len()),
            }
    }

    fn key(&self, cache: &PageCache, page: PageId) -> StorageResult<Vec<u8>> {
        match self {
            Self::Stored { key_len, inline, overflow, .. } => {
                let mut key = inline[..inline.len().min(*key_len)].to_vec();
                if key.len() < *key_len {
                    let first = overflow.ok_or_else(|| {
                        payload::cell_corruption(page, CorruptionKind::CellLengthOutOfBounds)
                    })?;
                    payload::append_overflow_prefix(cache, first, &mut key, *key_len)?;
                }
                Ok(key)
            }
            Self::New { key, .. } => Ok(key.to_vec()),
        }
    }

    fn overflow(&self) -> Option<PageId> {
        match self {
            Self::Stored { overflow, .. } => *overflow,
            Self::New { .. } => None,
        }
    }
}

fn payload_uses_overflow(payload_len: usize) -> bool {
    payload_len > MAX_INLINE_OVERFLOW_PAYLOAD_BYTES
}

fn local_payload_len(payload_len: usize) -> usize {
    if payload_uses_overflow(payload_len) { MAX_INLINE_OVERFLOW_PAYLOAD_BYTES } else { payload_len }
}

pub use reclaim::destroy_tree;
