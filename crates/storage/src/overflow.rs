//! Overflow-page chain helpers for large B+-tree cell payloads.

use std::{cmp::Ordering, ops::ControlFlow};

use crate::disk_format::PAGE_CONTENT_END;
use crate::error::{
    CorruptionComponent, CorruptionError, CorruptionKind, StorageError, StorageResult,
};
use crate::page::format::{self, PageHeader};
use crate::page_cache::PageCache;
use crate::{PAGE_SIZE, PageId, TxnId};

// Overflow chains use the data-page kind/version tags and next-page field.
const KIND: u8 = 3;
pub const HEADER_SIZE: usize = size_of::<PageHeader>();
pub const OVERFLOW_PAYLOAD_SIZE: usize = PAGE_CONTENT_END - HEADER_SIZE;

pub fn initialize(bytes: &mut [u8; PAGE_SIZE]) {
    bytes.fill(0);
    *PageHeader::view_mut(bytes) = PageHeader::new_overflow(KIND);
}

/// Validate type/version before following a chain or interpreting its payload.
/// Persistent bytes have already passed checksum verification in the I/O layer.
pub fn next_page_id(page_id: PageId, bytes: &[u8; PAGE_SIZE]) -> StorageResult<Option<PageId>> {
    let error = |kind| {
        StorageError::Corruption(CorruptionError {
            component: CorruptionComponent::OverflowPage,
            page_id: Some(page_id),
            kind,
        })
    };
    let header = PageHeader::view(bytes);
    if header.kind != KIND {
        return Err(error(CorruptionKind::InvalidPageKind {
            expected: "overflow",
            actual: header.kind,
        }));
    }
    if header.version != format::FORMAT_VERSION {
        return Err(error(CorruptionKind::InvalidPageVersion {
            expected: format::FORMAT_VERSION,
            actual: header.version,
        }));
    }
    if !header.has_zero_slot_metadata() || header.prev_page_id().is_some() {
        return Err(error(CorruptionKind::InvalidOverflowHeader));
    }
    Ok(header.next_page_id())
}

enum Chain<T> {
    Complete(Option<PageId>),
    Stopped(T),
}

fn chain_error(page_id: Option<PageId>, kind: CorruptionKind) -> StorageError {
    StorageError::Corruption(CorruptionError {
        component: CorruptionComponent::OverflowPage,
        page_id,
        kind,
    })
}

async fn walk<T>(
    cache: &PageCache,
    first: PageId,
    expected: usize,
    mut visit: impl FnMut(&[u8]) -> ControlFlow<T>,
) -> StorageResult<Chain<T>> {
    let mut next = Some(first);
    let mut consumed = 0;
    while consumed < expected {
        let id = next.ok_or_else(|| {
            chain_error(None, CorruptionKind::OverflowChainTooShort { expected, actual: consumed })
        })?;
        let pin = cache.fetch_page(id).await?;
        let page = pin.read()?;
        next = next_page_id(id, page.page())?;
        let count = (expected - consumed).min(OVERFLOW_PAYLOAD_SIZE);
        if let ControlFlow::Break(value) = visit(&page.page()[HEADER_SIZE..HEADER_SIZE + count]) {
            return Ok(Chain::Stopped(value));
        }
        consumed += count;
    }
    Ok(Chain::Complete(next))
}

pub async fn append_exact(
    cache: &PageCache,
    first: PageId,
    buffer: &mut Vec<u8>,
    end: usize,
) -> StorageResult<()> {
    append(cache, first, buffer, end, true).await
}

pub async fn append_prefix(
    cache: &PageCache,
    first: PageId,
    buffer: &mut Vec<u8>,
    end: usize,
) -> StorageResult<()> {
    append(cache, first, buffer, end, false).await
}

async fn append(
    cache: &PageCache,
    first: PageId,
    buffer: &mut Vec<u8>,
    end: usize,
    exact: bool,
) -> StorageResult<()> {
    let expected = end - buffer.len();
    let result = walk(cache, first, expected, |chunk| {
        buffer.extend_from_slice(chunk);
        ControlFlow::<std::convert::Infallible>::Continue(())
    })
    .await?;
    if let Chain::Complete(Some(page)) = result
        && exact
    {
        return Err(chain_error(Some(page), CorruptionKind::OverflowChainTooLong { expected }));
    }
    Ok(())
}

pub async fn compare_tail(
    cache: &PageCache,
    first: PageId,
    mut probe: &[u8],
    remaining_key_len: usize,
) -> StorageResult<Ordering> {
    let probe_len = probe.len();
    let result = walk(cache, first, remaining_key_len, |chunk| {
        let len = probe.len().min(chunk.len());
        let ordering = chunk[..len].cmp(&probe[..len]);
        if ordering != Ordering::Equal {
            return ControlFlow::Break(ordering);
        }
        probe = &probe[len..];
        ControlFlow::Continue(())
    })
    .await?;
    match result {
        Chain::Stopped(ordering) => Ok(ordering),
        Chain::Complete(_) => Ok(remaining_key_len.cmp(&probe_len)),
    }
}

/// Writes `payload` into a newly allocated overflow chain.
pub async fn write_chain(
    page_cache: &PageCache,
    txn_id: TxnId,
    payload: &[u8],
) -> StorageResult<Option<PageId>> {
    write_chain_from_slices(page_cache, txn_id, payload, &[]).await
}

/// Writes two consecutive payload slices without concatenating them in memory.
pub async fn write_chain_from_slices(
    page_cache: &PageCache,
    txn_id: TxnId,
    mut first: &[u8],
    mut second: &[u8],
) -> StorageResult<Option<PageId>> {
    if first.is_empty() && second.is_empty() {
        return Ok(None);
    }

    let mut first_page_id = None;
    let mut previous_page_id = None;
    while !first.is_empty() || !second.is_empty() {
        let (page_id, pin) =
            page_cache.new_page(txn_id, crate::page_recovery::PageInitKind::Overflow).await?;
        pin.edit_body(txn_id, |page| {
            let mut write_offset = HEADER_SIZE;
            while write_offset < PAGE_CONTENT_END && (!first.is_empty() || !second.is_empty()) {
                let source = if !first.is_empty() { first } else { second };
                let take = source.len().min(PAGE_CONTENT_END - write_offset);
                page[write_offset..write_offset + take].copy_from_slice(&source[..take]);
                write_offset += take;
                if !first.is_empty() {
                    first = &first[take..];
                } else {
                    second = &second[take..];
                }
            }
            Ok(())
        })
        .await?;
        drop(pin);

        if first_page_id.is_none() {
            first_page_id = Some(page_id);
        }
        if let Some(previous_page_id) = previous_page_id {
            let previous_pin = page_cache.fetch_page(previous_page_id).await?;
            previous_pin
                .edit_body(txn_id, |bytes| {
                    next_page_id(previous_page_id, bytes)?;
                    PageHeader::view_mut(bytes).set_next_page_id(Some(page_id));
                    Ok(())
                })
                .await?;
        }
        previous_page_id = Some(page_id);
    }

    Ok(first_page_id)
}
