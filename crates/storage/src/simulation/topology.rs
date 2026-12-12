//! Read-only checks independent of search and separator repair.

use crate::page::{InteriorCell, LeafCell};
use std::{collections::HashSet, ops::Range};

use crate::{
    PAGE_SIZE, PageId, Storage, TreeId,
    error::StorageError,
    overflow,
    page::{
        RawInterior, RawLeaf, Read,
        format::{PageHeader, PageKind},
    },
};

use super::{RunError, RunResult};

struct Child {
    id: PageId,
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
    depth: usize,
}

#[derive(Default)]
struct Level {
    previous: Option<PageId>,
    next: Option<PageId>,
}

pub(super) fn verify(storage: &Storage, roots: &[TreeId]) -> RunResult<usize> {
    let mut owned = HashSet::new();
    let mut depth = 0;
    for &root in roots {
        depth = depth.max(verify_tree(storage, root.into(), &mut owned)?);
    }
    let mut leaked =
        storage.simulation_allocated_pages()?.into_iter().filter(|id| !owned.contains(id));
    if let Some(id) = leaked.next() {
        return Err(invalid(id, "allocated page has no owner"));
    }
    Ok(depth)
}

fn verify_tree(storage: &Storage, root: PageId, owned: &mut HashSet<PageId>) -> RunResult<usize> {
    let mut pending = vec![Child { id: root, lower: None, upper: None, depth: 0 }];
    let mut levels = Vec::<Level>::new();
    let mut leaf_depth = None;
    while let Some(Child { id, mut lower, upper, depth }) = pending.pop() {
        let bytes = claim(storage, owned, id)?;
        crate::page::validate_btree_page(&bytes).map_err(StorageError::from)?;
        let (previous, next) = match PageKind::from_raw(PageHeader::view(&bytes).kind) {
            Some(PageKind::RawLeaf) => {
                let leaf = RawLeaf::<Read<'_>>::open(&bytes).map_err(StorageError::from)?;
                if *leaf_depth.get_or_insert(depth) != depth
                    || (depth > 0 && leaf.slot_count() == 0)
                {
                    return Err(invalid(id, "inconsistent leaf depth or empty non-root leaf"));
                }
                let mut last = None;
                for slot in 0..leaf.slot_count() {
                    let LeafCell {
                        key_len,
                        value_len,
                        first_overflow_page_id: first,
                        inline_range: inline,
                    } = leaf.cell(slot).map_err(StorageError::from)?;
                    let key = read_key(
                        storage,
                        owned,
                        &bytes,
                        inline,
                        key_len,
                        key_len + value_len,
                        first,
                    )?;
                    if last.as_ref().or(lower.as_ref()).is_some_and(|last| last >= &key) {
                        return Err(invalid(
                            id,
                            "leaf keys are out of order or outside their bounds",
                        ));
                    }
                    last = Some(key);
                }
                if upper.is_some() && last != upper {
                    return Err(invalid(id, "leaf maximum differs from its separator"));
                }
                (leaf.prev_page_id(), leaf.next_page_id())
            }
            Some(PageKind::RawInterior) => {
                let interior = RawInterior::<Read<'_>>::open(&bytes).map_err(StorageError::from)?;
                let start = pending.len();
                for slot in 0..interior.slot_count() {
                    let InteriorCell {
                        left_child: child,
                        key_len,
                        first_overflow_page_id: first,
                        inline_range: inline,
                    } = interior.cell(slot).map_err(StorageError::from)?;
                    let key = read_key(storage, owned, &bytes, inline, key_len, key_len, first)?;
                    if lower.as_ref().is_some_and(|lower| lower >= &key)
                        || upper.as_ref().is_some_and(|upper| &key >= upper)
                    {
                        return Err(invalid(
                            id,
                            "separators are out of order or outside their bounds",
                        ));
                    }
                    let child_lower = lower.replace(key.clone());
                    pending.push(Child {
                        id: child,
                        lower: child_lower,
                        upper: Some(key),
                        depth: depth + 1,
                    });
                }
                pending.push(Child {
                    id: interior.rightmost_child(),
                    lower,
                    upper,
                    depth: depth + 1,
                });
                pending[start..].reverse();
                (interior.prev_page_id(), interior.next_page_id())
            }
            None => return Err(invalid(id, "unknown node kind")),
        };
        if depth == levels.len() {
            levels.push(Level::default());
        }
        let level = &mut levels[depth];
        if previous != level.previous || (level.previous.is_some() && level.next != Some(id)) {
            return Err(invalid(id, "sibling links disagree with the child order"));
        }
        *level = Level { previous: Some(id), next };
    }
    if let Some(previous) = levels.into_iter().find_map(|level| level.next.and(level.previous)) {
        return Err(invalid(previous, "last sibling has a next link"));
    }
    Ok(leaf_depth.unwrap_or_default())
}

fn claim(storage: &Storage, owned: &mut HashSet<PageId>, id: PageId) -> RunResult<[u8; PAGE_SIZE]> {
    if !owned.insert(id) {
        return Err(invalid(id, "page is shared or forms a cycle"));
    }
    Ok(storage.simulation_page(id)?)
}

fn read_key(
    storage: &Storage,
    owned: &mut HashSet<PageId>,
    bytes: &[u8; PAGE_SIZE],
    inline: Range<usize>,
    key_len: usize,
    payload_len: usize,
    mut next: Option<PageId>,
) -> RunResult<Vec<u8>> {
    let mut key = bytes[inline.start..inline.start + inline.len().min(key_len)].to_vec();
    let mut remaining = payload_len - inline.len();
    while let Some(id) = next {
        if remaining == 0 {
            return Err(invalid(id, "overflow chain is too long"));
        }
        let page = claim(storage, owned, id)?;
        let count = remaining.min(overflow::OVERFLOW_PAYLOAD_SIZE);
        let key_bytes = (key_len - key.len()).min(count);
        key.extend_from_slice(&page[overflow::HEADER_SIZE..overflow::HEADER_SIZE + key_bytes]);
        remaining -= count;
        next = overflow::next_page_id(id, &page)?;
    }
    if remaining != 0 {
        return Err(RunError::Mismatch("overflow chain is too short".into()));
    }
    Ok(key)
}

fn invalid(id: PageId, reason: &str) -> RunError {
    RunError::Mismatch(format!("page {id}: {reason}"))
}
