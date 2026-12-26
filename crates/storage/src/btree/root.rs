use crate::page::format::PageHeader;
use crate::page_recovery::PageInitKind;

use super::{
    CorruptionComponent, CorruptionError, CorruptionKind, PAGE_SIZE, PageCache, PageError, PageId,
    PageKind, StorageError, StorageResult, TxnId,
};

/// Allocates and initializes a brand-new empty raw root leaf page.
pub async fn initialize_empty_root(page_cache: &PageCache, txn_id: TxnId) -> StorageResult<PageId> {
    let (page_id, _pin) = page_cache.new_page(txn_id, PageInitKind::Leaf).await?;
    Ok(page_id)
}

pub(super) fn page_error_with_id(err: PageError, page_id: PageId) -> StorageError {
    let mut err = StorageError::from(err);
    if let StorageError::Corruption(corruption) = &mut err {
        corruption.page_id = Some(page_id);
    }
    err
}

pub(super) fn read_page_kind(bytes: &[u8; PAGE_SIZE], page_id: PageId) -> StorageResult<PageKind> {
    let raw_kind = PageHeader::view(bytes).kind;
    PageKind::from_raw(raw_kind).ok_or({
        StorageError::Corruption(CorruptionError {
            component: CorruptionComponent::Page,
            page_id: Some(page_id),
            kind: CorruptionKind::UnknownPageKind { actual: raw_kind },
        })
    })
}

pub(super) fn expect_page_kind(
    bytes: &[u8; PAGE_SIZE],
    page_id: PageId,
    expected: PageKind,
    expected_name: &'static str,
) -> StorageResult<()> {
    let actual = read_page_kind(bytes, page_id)?;
    if actual == expected {
        Ok(())
    } else {
        Err(StorageError::Corruption(CorruptionError {
            component: CorruptionComponent::Page,
            page_id: Some(page_id),
            kind: CorruptionKind::InvalidPageKind { expected: expected_name, actual: actual as u8 },
        }))
    }
}
