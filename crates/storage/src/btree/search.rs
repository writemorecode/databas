use crate::{Lsn, page_recovery::PageRecovery};
use std::ops::Bound;

use super::payload::{cell_corruption, compare_key_prefix};
use super::root::{page_error_with_id, read_page_kind};
use super::{
    AtomicOrdering, AtomicU64, ChildSlotRef, CorruptionKind, Direction, Interior, Leaf, Ordering,
    PAGE_SIZE, PageCache, PageId, PageKind, PathFrame, PinGuard, RawLeaf, Read, Record,
    SearchResult, StorageResult, TreeReader,
};

pub fn advance_mutation_epoch(epoch: &AtomicU64) {
    epoch.fetch_add(1, AtomicOrdering::Release);
}

#[derive(Clone, Copy)]
pub(super) struct Position {
    page: PageId,
    slot: u16,
}

impl TreeReader {
    /// Creates a cursor anchored at `root_page_id` in page-level state.
    pub(crate) fn new(page_cache: PageCache, root_page_id: PageId) -> StorageResult<Self> {
        let mutation_epoch = page_cache.tree_mutation_epoch(root_page_id)?;
        Ok(Self { page_cache, root_page_id, mutation_epoch })
    }

    pub(super) async fn root_recovery(&self) -> StorageResult<PageRecovery> {
        let pin = self.page_cache.fetch_page(self.root_page_id()).await?;
        let guard = pin.read()?;
        let stamp = PageRecovery::read(guard.page());
        stamp.live_incarnation(self.root_page_id())?;
        Ok(stamp)
    }

    /// Returns the root page id that anchors this tree.
    pub fn root_page_id(&self) -> PageId {
        self.root_page_id
    }

    /// Returns the current mutation epoch shared by cursors over this tree.
    pub fn mutation_epoch(&self) -> u64 {
        self.mutation_epoch.load(AtomicOrdering::Acquire)
    }

    /// Invalidates physical positions held by other cursors over this tree.
    pub(super) fn mark_tree_mutated(&self) {
        advance_mutation_epoch(&self.mutation_epoch);
    }

    pub(super) async fn record_at(
        &self,
        position: Position,
        pin: PinGuard,
    ) -> StorageResult<Record> {
        Record::from_pin(&self.page_cache, pin, position.page, position.slot).await
    }

    pub(super) async fn search_leaf_slot(
        &self,
        id: PageId,
        pin: &PinGuard,
        key: &[u8],
    ) -> StorageResult<SearchResult> {
        self.search_slots(id, pin, PageKind::RawLeaf, key).await
    }

    async fn search_slots(
        &self,
        id: PageId,
        pin: &PinGuard,
        kind: PageKind,
        key: &[u8],
    ) -> StorageResult<SearchResult> {
        let mut page = pin.read()?;
        let mut low = 0;
        let mut high = match kind {
            PageKind::RawLeaf => page.open::<Leaf>()?.slot_count(),
            PageKind::RawInterior => page.open::<Interior>()?.slot_count(),
        };
        while low < high {
            let slot = low + (high - low) / 2;
            let (len, inline, overflow) = match kind {
                PageKind::RawLeaf => {
                    let cell = page
                        .open::<Leaf>()?
                        .cell(slot)
                        .map_err(|error| page_error_with_id(error, id))?;
                    (cell.key_len, cell.inline_range, cell.first_overflow_page_id)
                }
                PageKind::RawInterior => {
                    let cell = page
                        .open::<Interior>()?
                        .cell(slot)
                        .map_err(|error| page_error_with_id(error, id))?;
                    (cell.key_len, cell.inline_range, cell.first_overflow_page_id)
                }
            };
            let prefix_len = len.min(inline.len());
            let prefix = &page.page()[inline.start..inline.start + prefix_len];
            let ordering = if let Some(result) = compare_key_prefix(id, prefix, len, key)? {
                result
            } else {
                // A prefix comparison needs only the validated overflow address
                // and key length once it leaves the frame.
                drop(page);
                let first = overflow
                    .ok_or_else(|| cell_corruption(id, CorruptionKind::CellLengthOutOfBounds))?;
                let result = crate::overflow::compare_tail(
                    &self.page_cache,
                    first,
                    &key[prefix_len..],
                    len - prefix_len,
                )
                .await?;
                page = pin.read()?;
                result
            };
            match ordering {
                Ordering::Less => low = slot + 1,
                Ordering::Greater => high = slot,
                Ordering::Equal => return Ok(SearchResult::Found(slot)),
            }
        }
        Ok(SearchResult::InsertAt(low))
    }

    async fn child_for_key(
        &self,
        id: PageId,
        pin: &PinGuard,
        key: &[u8],
    ) -> StorageResult<(PageId, ChildSlotRef)> {
        let found = self.search_slots(id, pin, PageKind::RawInterior, key).await?;
        let page = pin.read()?;
        let interior = page.open::<Interior>()?;
        match found {
            SearchResult::Found(slot) => {
                Ok((interior.cell(slot)?.left_child, ChildSlotRef::Slot(slot)))
            }
            SearchResult::InsertAt(slot) if slot < interior.slot_count() => {
                Ok((interior.cell(slot)?.left_child, ChildSlotRef::Slot(slot)))
            }
            SearchResult::InsertAt(_) => Ok((interior.rightmost_child(), ChildSlotRef::Rightmost)),
        }
    }

    fn check_root(bytes: &[u8; PAGE_SIZE], id: PageId, expected: Option<Lsn>) -> StorageResult<()> {
        if let Some(expected) = expected {
            PageRecovery::read(bytes).require_incarnation(id, expected)?;
        }
        Ok(())
    }

    /// Follows the outermost children in the scan direction until reaching a leaf.
    async fn descend_to_edge_leaf(
        &self,
        start_page_id: PageId,
        direction: Direction,
        incarnation: Lsn,
    ) -> StorageResult<PageId> {
        let mut page_id = start_page_id;
        let mut expected = Some(incarnation);

        loop {
            let pin = self.page_cache.fetch_page(page_id).await?;
            let next = {
                let page = pin.read()?;
                Self::check_root(page.page(), page_id, expected.take())?;
                match read_page_kind(page.page(), page_id)? {
                    PageKind::RawLeaf => {
                        let _ = page.open::<Leaf>()?;
                        return Ok(page_id);
                    }
                    PageKind::RawInterior => {
                        let interior = page.open::<Interior>()?;
                        match direction {
                            Direction::Forward if interior.slot_count() != 0 => {
                                interior.cell(0)?.left_child
                            }
                            _ => interior.rightmost_child(),
                        }
                    }
                }
            };
            page_id = next;
        }
    }

    async fn descend_for_key(
        &self,
        key: &[u8],
        mut expected: Option<Lsn>,
        mut on_interior: impl FnMut(PathFrame),
    ) -> StorageResult<(PageId, PinGuard)> {
        let mut page_id = self.root_page_id();
        loop {
            let pin = self.page_cache.fetch_page(page_id).await?;
            let kind = {
                let page = pin.read()?;
                Self::check_root(page.page(), page_id, expected.take())?;
                read_page_kind(page.page(), page_id)?
            };
            if kind == PageKind::RawLeaf {
                return Ok((page_id, pin));
            }
            let (child, child_ref) = self.child_for_key(page_id, &pin, key).await?;
            on_interior(PathFrame { page_id, child_ref });
            page_id = child;
        }
    }

    pub(super) async fn leaf_page_path_for_key(
        &self,
        key: &[u8],
    ) -> StorageResult<(PageId, Vec<PathFrame>)> {
        let (page_id, _, path) = self.leaf_page_pin_path_for_key(key).await?;
        Ok((page_id, path))
    }

    pub(super) async fn leaf_page_pin_path_for_key(
        &self,
        key: &[u8],
    ) -> StorageResult<(PageId, PinGuard, Vec<PathFrame>)> {
        let mut path = Vec::new();
        let (page_id, pin) = self.descend_for_key(key, None, |frame| path.push(frame)).await?;
        Ok((page_id, pin, path))
    }

    pub(super) async fn seek(
        &self,
        bound: Bound<&[u8]>,
        direction: Direction,
        incarnation: Lsn,
    ) -> StorageResult<Option<(Position, PinGuard)>> {
        let key = match bound {
            Bound::Included(key) | Bound::Excluded(key) => key,
            Bound::Unbounded => {
                let page_id =
                    self.descend_to_edge_leaf(self.root_page_id(), direction, incarnation).await?;
                return self.leaf_edge(Some(page_id), direction).await;
            }
        };
        let inclusive = matches!(bound, Bound::Included(_));
        let (page_id, pin) = self.descend_for_key(key, Some(incarnation), |_| {}).await?;
        let found = self.search_leaf_slot(page_id, &pin, key).await?;
        let (slot, sibling) = {
            let guard = pin.read()?;
            let leaf = guard.open::<Leaf>()?;
            let slot = match (direction, found) {
                (Direction::Forward, SearchResult::Found(slot)) if !inclusive => Some(slot + 1),
                (Direction::Forward, SearchResult::Found(slot) | SearchResult::InsertAt(slot)) => {
                    Some(slot)
                }
                (Direction::Reverse, SearchResult::Found(slot)) if inclusive => Some(slot),
                (Direction::Reverse, SearchResult::Found(slot) | SearchResult::InsertAt(slot)) => {
                    slot.checked_sub(1)
                }
            };
            (slot.filter(|slot| *slot < leaf.slot_count()), leaf_sibling(&leaf, direction))
        };
        if let Some(slot) = slot {
            return Ok(Some((Position { page: page_id, slot }, pin)));
        }
        drop(pin);
        self.leaf_edge(sibling, direction).await
    }

    async fn leaf_edge(
        &self,
        mut next: Option<PageId>,
        direction: Direction,
    ) -> StorageResult<Option<(Position, PinGuard)>> {
        while let Some(page_id) = next {
            let pin = self.page_cache.fetch_page(page_id).await?;
            let (slot, sibling) = {
                let page = pin.read()?;
                let leaf = page.open::<Leaf>()?;
                let slot = if leaf.slot_count() == 0 {
                    None
                } else {
                    Some(match direction {
                        Direction::Forward => 0,
                        Direction::Reverse => leaf.slot_count() - 1,
                    })
                };
                (slot, leaf_sibling(&leaf, direction))
            };
            if let Some(slot) = slot {
                return Ok(Some((Position { page: page_id, slot }, pin)));
            }
            next = sibling;
        }
        Ok(None)
    }

    pub(super) async fn step(
        &self,
        position: Position,
        direction: Direction,
    ) -> StorageResult<Option<(Position, PinGuard)>> {
        let pin = self.page_cache.fetch_page(position.page).await?;
        let (slot, sibling) = {
            let page = pin.read()?;
            let leaf = page.open::<Leaf>()?;
            let slot = match direction {
                Direction::Forward => {
                    let slot = position.slot + 1;
                    (slot < leaf.slot_count()).then_some(slot)
                }
                Direction::Reverse => position.slot.checked_sub(1),
            };
            (slot, leaf_sibling(&leaf, direction))
        };
        if let Some(slot) = slot {
            return Ok(Some((Position { page: position.page, slot }, pin)));
        }
        drop(pin);
        self.leaf_edge(sibling, direction).await
    }

    /// Searches this tree for an exact byte key.
    pub async fn get(&self, key: &[u8], incarnation: Option<Lsn>) -> StorageResult<Option<Record>> {
        let (page_id, pin) = self.descend_for_key(key, incarnation, |_| {}).await?;
        match self.search_leaf_slot(page_id, &pin, key).await? {
            SearchResult::Found(slot) => {
                Record::from_pin(&self.page_cache, pin, page_id, slot).await.map(Some)
            }
            SearchResult::InsertAt(_) => Ok(None),
        }
    }
}

fn leaf_sibling(leaf: &RawLeaf<Read<'_>>, direction: Direction) -> Option<PageId> {
    match direction {
        Direction::Forward => leaf.next_page_id(),
        Direction::Reverse => leaf.prev_page_id(),
    }
}
