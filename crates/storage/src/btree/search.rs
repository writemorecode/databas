use crate::page_recovery::PageRecovery;
use std::ops::Bound;

use super::payload::{compare_key_prefix, compare_overflow_key};
use super::root::{expect_page_kind, read_page_kind};
use super::{
    AtomicOrdering, AtomicU64, BoundResult, ChildSlotRef, Direction, Interior, Leaf, Ordering,
    PAGE_SIZE, PageCache, PageId, PageKind, PathFrame, PinGuard, RawInterior, RawLeaf, Read,
    Record, SearchResult, StorageResult, TreeReader,
};
use crate::page::{InteriorCell, LeafCell};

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

    pub(super) fn root_recovery(&self) -> StorageResult<PageRecovery> {
        let pin = self.page_cache.fetch_page(self.root_page_id())?;
        Ok(PageRecovery::read(pin.read()?.page()))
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

    pub(super) fn record_at(&self, position: Position) -> StorageResult<Record> {
        Record::new(&self.page_cache, position.page, position.slot)
    }

    pub(super) fn raw_interior_slot_count(&self, page_id: PageId) -> StorageResult<u16> {
        let pin = self.page_cache.fetch_page(page_id)?;
        let page = pin.read()?;
        let interior = page.open::<Interior>()?;
        Ok(interior.slot_count())
    }

    fn compare_leaf_key_in_page(
        &self,
        page_id: PageId,
        page_bytes: &[u8; PAGE_SIZE],
        leaf: &RawLeaf<Read<'_>>,
        slot_index: u16,
        key: &[u8],
    ) -> StorageResult<Ordering> {
        let LeafCell { key_len, first_overflow_page_id, inline_range, .. } =
            leaf.cell(slot_index)?;
        let inline_key_len = key_len.min(inline_range.len());
        let inline_key = &page_bytes[inline_range.start..inline_range.start + inline_key_len];
        if let Some(ordering) = compare_key_prefix(page_id, inline_key, key_len, key)? {
            return Ok(ordering);
        }

        compare_overflow_key(
            &self.page_cache,
            page_id,
            key,
            inline_key_len,
            first_overflow_page_id,
            key_len,
        )
    }

    pub(super) fn compare_interior_key(
        &self,
        page_id: PageId,
        slot_index: u16,
        key: &[u8],
    ) -> StorageResult<Ordering> {
        let pin = self.page_cache.fetch_page(page_id)?;
        let page = pin.read()?;
        let interior = page.open::<Interior>()?;
        self.compare_interior_key_in_page(page_id, page.page(), &interior, slot_index, key)
    }

    fn compare_interior_key_in_page(
        &self,
        page_id: PageId,
        page_bytes: &[u8; PAGE_SIZE],
        interior: &RawInterior<Read<'_>>,
        slot_index: u16,
        key: &[u8],
    ) -> StorageResult<Ordering> {
        let InteriorCell { key_len, first_overflow_page_id, inline_range, .. } =
            interior.cell(slot_index)?;
        let inline_key_len = key_len.min(inline_range.len());
        let inline_key = &page_bytes[inline_range.start..inline_range.start + inline_key_len];
        if let Some(ordering) = compare_key_prefix(page_id, inline_key, key_len, key)? {
            return Ok(ordering);
        }

        compare_overflow_key(
            &self.page_cache,
            page_id,
            key,
            inline_key_len,
            first_overflow_page_id,
            key_len,
        )
    }

    pub(super) fn search_leaf_slot(
        &self,
        page_id: PageId,
        key: &[u8],
    ) -> StorageResult<SearchResult> {
        let pin = self.page_cache.fetch_page(page_id)?;
        let page = pin.read()?;
        let leaf = page.open::<Leaf>()?;
        self.search_leaf_slot_in_page(page_id, page.page(), &leaf, key)
    }

    pub(super) fn search_leaf_slot_in_page(
        &self,
        page_id: PageId,
        page_bytes: &[u8; PAGE_SIZE],
        leaf: &RawLeaf<Read<'_>>,
        key: &[u8],
    ) -> StorageResult<SearchResult> {
        leaf.search_slots_by(|leaf, slot| {
            self.compare_leaf_key_in_page(page_id, page_bytes, leaf, slot, key)
        })
    }

    fn lower_bound_interior_slot_in_page(
        &self,
        page_id: PageId,
        page_bytes: &[u8; PAGE_SIZE],
        interior: &RawInterior<Read<'_>>,
        key: &[u8],
    ) -> StorageResult<BoundResult> {
        let mut low: u16 = 0;
        let slot_count = interior.slot_count();
        let mut high = slot_count;

        while low < high {
            let mid = low + (high - low) / 2;
            if self.compare_interior_key_in_page(page_id, page_bytes, interior, mid, key)?
                == Ordering::Less
            {
                low = mid + 1;
            } else {
                high = mid;
            }
        }

        if low == slot_count { Ok(BoundResult::PastEnd) } else { Ok(BoundResult::At(low)) }
    }

    /// Chooses the child pointer to follow for `key` from an already-open interior page.
    fn interior_child_for_key_in_page(
        &self,
        page_id: PageId,
        page_bytes: &[u8; PAGE_SIZE],
        interior: &RawInterior<Read<'_>>,
        key: &[u8],
    ) -> StorageResult<(PageId, ChildSlotRef)> {
        match self.lower_bound_interior_slot_in_page(page_id, page_bytes, interior, key)? {
            BoundResult::At(slot_index) => {
                let left_child = interior.cell(slot_index)?.left_child;
                Ok((left_child, ChildSlotRef::Slot(slot_index)))
            }
            BoundResult::PastEnd => Ok((interior.rightmost_child(), ChildSlotRef::Rightmost)),
        }
    }

    /// Follows the outermost children in the scan direction until reaching a leaf.
    fn descend_to_edge_leaf(
        &self,
        start_page_id: PageId,
        direction: Direction,
    ) -> StorageResult<PageId> {
        let mut page_id = start_page_id;

        loop {
            let pin = self.page_cache.fetch_page(page_id)?;
            let next = {
                let page = pin.read()?;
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

    fn descend_for_key(
        &self,
        key: &[u8],
        mut on_interior: impl FnMut(PathFrame),
    ) -> StorageResult<(PageId, PinGuard)> {
        let mut page_id = self.root_page_id();
        loop {
            let pin = self.page_cache.fetch_page(page_id)?;
            let child = {
                let page = pin.read()?;
                match read_page_kind(page.page(), page_id)? {
                    PageKind::RawLeaf => {
                        let _ = page.open::<Leaf>()?;
                        None
                    }
                    PageKind::RawInterior => {
                        let interior = page.open::<Interior>()?;
                        Some(self.interior_child_for_key_in_page(
                            page_id,
                            page.page(),
                            &interior,
                            key,
                        )?)
                    }
                }
            };
            let Some((child, child_ref)) = child else { return Ok((page_id, pin)) };
            on_interior(PathFrame { page_id, child_ref });
            page_id = child;
        }
    }

    pub(super) fn leaf_page_path_for_key(
        &self,
        key: &[u8],
    ) -> StorageResult<(PageId, Vec<PathFrame>)> {
        let (page_id, _, path) = self.leaf_page_pin_path_for_key(key)?;
        Ok((page_id, path))
    }

    pub(super) fn leaf_page_pin_path_for_key(
        &self,
        key: &[u8],
    ) -> StorageResult<(PageId, PinGuard, Vec<PathFrame>)> {
        let mut path = Vec::new();
        let (page_id, pin) = self.descend_for_key(key, |frame| path.push(frame))?;
        Ok((page_id, pin, path))
    }

    pub(super) fn seek(
        &self,
        bound: Bound<&[u8]>,
        direction: Direction,
    ) -> StorageResult<Option<Position>> {
        let key = match bound {
            Bound::Included(key) | Bound::Excluded(key) => key,
            Bound::Unbounded => {
                let page_id = self.descend_to_edge_leaf(self.root_page_id(), direction)?;
                return self.leaf_edge(Some(page_id), direction);
            }
        };
        let inclusive = matches!(bound, Bound::Included(_));
        let (page_id, pin) = self.descend_for_key(key, |_| {})?;
        let (slot, sibling) = {
            let guard = pin.read()?;
            let leaf = guard.open::<Leaf>()?;
            let found = self.search_leaf_slot_in_page(page_id, guard.page(), &leaf, key)?;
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
        drop(pin);
        match slot {
            Some(slot) => Ok(Some(Position { page: page_id, slot })),
            None => self.leaf_edge(sibling, direction),
        }
    }

    fn leaf_edge(
        &self,
        mut next: Option<PageId>,
        direction: Direction,
    ) -> StorageResult<Option<Position>> {
        while let Some(page_id) = next {
            let pin = self.page_cache.fetch_page(page_id)?;
            let page = pin.read()?;
            expect_page_kind(page.page(), page_id, PageKind::RawLeaf, "raw leaf")?;
            let leaf = page.open::<Leaf>()?;
            if leaf.slot_count() != 0 {
                let slot = match direction {
                    Direction::Forward => 0,
                    Direction::Reverse => leaf.slot_count() - 1,
                };
                return Ok(Some(Position { page: page_id, slot }));
            }
            next = leaf_sibling(&leaf, direction);
        }
        Ok(None)
    }

    pub(super) fn step(
        &self,
        position: Position,
        direction: Direction,
    ) -> StorageResult<Option<Position>> {
        let (slot, sibling) = {
            let pin = self.page_cache.fetch_page(position.page)?;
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
        match slot {
            Some(slot) => Ok(Some(Position { page: position.page, slot })),
            None => self.leaf_edge(sibling, direction),
        }
    }

    /// Searches this tree for an exact byte key.
    pub fn get(&self, key: &[u8]) -> StorageResult<Option<Record>> {
        let (page_id, pin) = self.descend_for_key(key, |_| {})?;
        let found = {
            let guard = pin.read()?;
            let leaf = guard.open::<Leaf>()?;
            self.search_leaf_slot_in_page(page_id, guard.page(), &leaf, key)?
        };
        drop(pin);
        match found {
            SearchResult::Found(slot) => self.record_at(Position { page: page_id, slot }).map(Some),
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
