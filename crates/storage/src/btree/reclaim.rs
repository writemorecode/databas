//! Reclaim pages only after removing their owning links. Physical transactions
//! retain the bytes and reserve freed pages until the outcome is durable.

use std::collections::HashSet;

use super::payload::cell_corruption;
use super::root::{page_error_with_id, read_page_kind};
use super::{
    CorruptionKind, Interior, Leaf, PageCache, PageId, PageKind, StorageResult, TxnId, overflow,
    page,
};

pub(super) async fn reclaim_chains(
    cache: &PageCache,
    txn_id: TxnId,
    roots: Vec<PageId>,
) -> StorageResult<()> {
    let mut visited = HashSet::new();
    for root in roots {
        let mut next = Some(root);
        while let Some(id) = next {
            if !visited.insert(id) {
                return Err(super::payload::cell_corruption(
                    id,
                    crate::error::CorruptionKind::InvalidPageGraph,
                ));
            }
            let pin = cache.fetch_page(id).await?;
            next = overflow::next_page_id(id, pin.read()?.page())?;
            drop(pin);
            cache.dealloc_page(txn_id, id).await?;
        }
    }
    Ok(())
}

enum Owned {
    Node(PageId),
    Overflow { page: PageId, expected: usize, consumed: usize },
}

async fn walk(cache: &PageCache, root: PageId, mut visit: impl FnMut(PageId)) -> StorageResult<()> {
    let mut pending = vec![Owned::Node(root)];
    let mut visited = HashSet::new();
    while let Some(edge) = pending.pop() {
        let id = match edge {
            Owned::Node(id) | Owned::Overflow { page: id, .. } => id,
        };
        if !visited.insert(id) {
            return Err(cell_corruption(id, CorruptionKind::InvalidPageGraph));
        }
        let pin = cache.fetch_page(id).await?;
        let bytes = pin.read()?;
        match edge {
            Owned::Node(_) => {
                page::validate_btree_page(bytes.page())
                    .map_err(|error| page_error_with_id(error, id))?;
                match read_page_kind(bytes.page(), id)? {
                    PageKind::RawLeaf => {
                        let leaf = bytes.open::<Leaf>()?;
                        for slot in 0..leaf.slot_count() {
                            let cell = leaf.cell(slot)?;
                            if let Some(page) = cell.first_overflow_page_id {
                                let expected =
                                    cell.key_len + cell.value_len - cell.inline_range.len();
                                pending.push(Owned::Overflow { page, expected, consumed: 0 });
                            }
                        }
                    }
                    PageKind::RawInterior => {
                        let interior = bytes.open::<Interior>()?;
                        for slot in 0..interior.slot_count() {
                            let cell = interior.cell(slot)?;
                            pending.push(Owned::Node(cell.left_child));
                            if let Some(page) = cell.first_overflow_page_id {
                                let expected = cell.key_len - cell.inline_range.len();
                                pending.push(Owned::Overflow { page, expected, consumed: 0 });
                            }
                        }
                        pending.push(Owned::Node(interior.rightmost_child()));
                    }
                }
            }
            Owned::Overflow { expected, consumed, .. } => {
                let next = overflow::next_page_id(id, bytes.page())?;
                let consumed = (consumed + overflow::OVERFLOW_PAYLOAD_SIZE).min(expected);
                match (next, consumed == expected) {
                    (None, true) => {}
                    (Some(page), false) => {
                        pending.push(Owned::Overflow { page, expected, consumed })
                    }
                    (None, false) => {
                        return Err(cell_corruption(
                            id,
                            CorruptionKind::OverflowChainTooShort { expected, actual: consumed },
                        ));
                    }
                    (Some(page), true) => {
                        return Err(cell_corruption(
                            page,
                            CorruptionKind::OverflowChainTooLong { expected },
                        ));
                    }
                }
            }
        }
        visit(id);
    }
    Ok(())
}

pub async fn validate_tree_page_formats(cache: &PageCache, root: PageId) -> StorageResult<()> {
    walk(cache, root, |_| {}).await
}

/// Enumerate ownership before changing allocation state. Sibling links only
/// describe navigation.
pub async fn destroy_tree(cache: &PageCache, txn_id: TxnId, root: PageId) -> StorageResult<()> {
    let mut pages = Vec::new();
    walk(cache, root, |id| pages.push(id)).await?;
    cache.tree_mutation_epoch(root)?.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    for id in pages.into_iter().rev() {
        cache.dealloc_page(txn_id, id).await?;
    }
    Ok(())
}
