use crate::page::LeafCell;
use std::borrow::Cow;

use crate::error::{InternalError, InvariantViolation};

use super::payload::{cell_corruption, materialize_payload};
use super::root::read_page_kind;
use super::{
    ChildEntry, ChildSlotRef, CorruptionKind, Interior, LeafSplitCell, PAGE_SIZE, PageError,
    PageId, PageKind, PathFrame, PendingSplit, PinGuard, RawInterior, RawLeaf, Read, StorageError,
    StorageResult, TreeWriter, Write, page,
};

impl TreeWriter {
    /// Bubbles one pending split up the recorded tree path until it lands.
    pub(super) fn propagate_split(
        &self,
        tree_path: &[PathFrame],
        mut pending: PendingSplit,
    ) -> StorageResult<()> {
        for &parent_frame in tree_path.iter().rev() {
            match self.insert_into_parent(parent_frame, pending)? {
                Some(next_pending) => pending = next_pending,
                None => return Ok(()),
            }
        }

        self.install_new_root(&pending)
    }

    /// Re-points the parent-side child reference after inserting a separator.
    fn update_interior_child_ref(
        interior_page: &mut RawInterior<Write<'_>>,
        child_ref: ChildSlotRef,
        inserted_slot_index: u16,
        child_page_id: PageId,
    ) -> StorageResult<()> {
        match child_ref {
            ChildSlotRef::Slot(slot_index) => {
                let updated_slot_index =
                    if inserted_slot_index <= slot_index { slot_index + 1 } else { slot_index };
                interior_page.set_left_child(updated_slot_index, child_page_id)?;
            }
            ChildSlotRef::Rightmost => {
                interior_page.set_rightmost_child(child_page_id);
            }
        }
        Ok(())
    }

    /// Inserts one promoted separator into an interior page or reports another split.
    pub(super) fn insert_into_parent(
        &self,
        parent_frame: PathFrame,
        pending: PendingSplit,
    ) -> StorageResult<Option<PendingSplit>> {
        let interior_page_guard = self.page_cache.fetch_page(parent_frame.page_id)?;
        let (insert_slot_index, has_capacity) = {
            let interior_read_guard = interior_page_guard.read()?;
            let page = interior_read_guard.open::<Interior>()?;
            let insert_slot_index = match parent_frame.child_ref {
                ChildSlotRef::Slot(slot_index) => slot_index,
                ChildSlotRef::Rightmost => page.slot_count(),
            };
            let needed =
                self.interior_cell_local_size(&pending.separator)? + page::format::SLOT_ENTRY_SIZE;
            (insert_slot_index, page.total_reclaimable_space()? >= needed)
        };

        if has_capacity {
            let (overflow, inline) = self.prepare_interior_payload(&pending.separator)?;
            interior_page_guard.edit_body(self.txn_id, |bytes| {
                let mut interior = RawInterior::<Write<'_>>::open(bytes)?;
                let inserted_slot = interior.insert_payload_at(
                    insert_slot_index,
                    pending.left_page_id,
                    pending.separator.len(),
                    overflow,
                    inline,
                )?;
                Self::update_interior_child_ref(
                    &mut interior,
                    parent_frame.child_ref,
                    inserted_slot,
                    pending.right_page_id,
                )
            })?;
            Ok(None)
        } else {
            drop(interior_page_guard);
            self.insert_with_interior_page_split(parent_frame, pending).map(Some)
        }
    }

    /// Returns whether the provided leaf cells fit into one leaf page.
    pub(super) fn leaf_cells_fit(cells: &[LeafSplitCell<'_>]) -> bool {
        let cell_bytes = cells.iter().map(LeafSplitCell::encoded_size).sum::<usize>();
        Self::leaf_cell_bytes_fit(cells.len(), cell_bytes)
    }

    pub(super) fn leaf_cell_bytes_fit(cell_count: usize, cell_bytes: usize) -> bool {
        let used_bytes = PageKind::RawLeaf.header_size()
            + cell_count * page::format::SLOT_ENTRY_SIZE
            + cell_bytes;
        used_bytes <= page::format::USABLE_SPACE_END
    }

    pub(super) fn leaf_cell_bytes_underoccupied(cell_count: usize, cell_bytes: usize) -> bool {
        let occupied_variable_bytes = cell_count * page::format::SLOT_ENTRY_SIZE + cell_bytes;
        let usable_variable_bytes =
            page::format::USABLE_SPACE_END - PageKind::RawLeaf.header_size();
        occupied_variable_bytes * 2 < usable_variable_bytes
    }

    /// Chooses the leaf split point with the smallest byte imbalance.
    fn choose_leaf_split_index(cells: &[LeafSplitCell<'_>]) -> StorageResult<usize> {
        debug_assert!(cells.len() >= 2, "leaf splits need at least two cells");

        let total_cell_len = cells.iter().map(LeafSplitCell::encoded_size).sum::<usize>();
        let mut left_cell_len = 0;
        let mut best = None;

        for split_index in 1..cells.len() {
            left_cell_len += cells[split_index - 1].encoded_size();
            let right_cell_len = total_cell_len - left_cell_len;
            if !Self::leaf_cell_bytes_fit(split_index, left_cell_len)
                || !Self::leaf_cell_bytes_fit(cells.len() - split_index, right_cell_len)
            {
                continue;
            }

            let imbalance = left_cell_len.abs_diff(right_cell_len);
            let is_better = match best {
                Some((best_imbalance, best_left_cell_len, _)) => {
                    imbalance < best_imbalance
                        || (imbalance == best_imbalance && left_cell_len > best_left_cell_len)
                }
                None => true,
            };

            if is_better {
                best = Some((imbalance, left_cell_len, split_index));
            }
        }

        match best {
            Some((_, _, split_index)) => Ok(split_index),
            None => Err(PageError::PageFull {
                needed: total_cell_len,
                available: total_cell_len.saturating_sub(1),
            }
            .into()),
        }
    }

    /// Reads all leaf cells from a stable page snapshot.
    fn read_leaf_cells_from_snapshot<'a>(
        &self,
        leaf_page_id: PageId,
        leaf_snapshot_bytes: &'a [u8; PAGE_SIZE],
        leaf_snapshot: &RawLeaf<Read<'_>>,
    ) -> StorageResult<Vec<LeafSplitCell<'a>>> {
        let mut cells = Vec::with_capacity(leaf_snapshot.slot_count() as usize);
        for slot_index in 0..leaf_snapshot.slot_count() {
            let LeafCell { key_len, value_len, first_overflow_page_id, inline_range } =
                leaf_snapshot.cell(slot_index)?;
            let inline_payload = &leaf_snapshot_bytes[inline_range];
            let cell = match first_overflow_page_id {
                None => {
                    if inline_payload.len() != key_len + value_len {
                        return Err(cell_corruption(
                            leaf_page_id,
                            CorruptionKind::CellLengthOutOfBounds,
                        ));
                    }
                    let (key, value) = inline_payload.split_at(key_len);
                    LeafSplitCell::borrowed(key, value)
                }
                Some(_) => {
                    let mut payload = materialize_payload(
                        &self.page_cache,
                        leaf_page_id,
                        inline_payload,
                        first_overflow_page_id,
                        key_len + value_len,
                    )?;
                    if payload.len() < key_len {
                        return Err(cell_corruption(
                            leaf_page_id,
                            CorruptionKind::CellLengthOutOfBounds,
                        ));
                    }
                    let value = payload.split_off(key_len);
                    LeafSplitCell::owned(payload, value)
                }
            };
            cells.push(cell);
        }
        Ok(cells)
    }

    fn snapshot_leaf_cells<'a>(
        &self,
        page_id: PageId,
        snapshot_bytes: &'a mut [u8; PAGE_SIZE],
    ) -> StorageResult<Vec<LeafSplitCell<'a>>> {
        let pin = self.page_cache.fetch_page(page_id)?;
        {
            let page = pin.read()?;
            *snapshot_bytes = *page.page();
        }
        drop(pin);

        let snapshot = RawLeaf::<Read<'_>>::open(snapshot_bytes)?;
        self.read_leaf_cells_from_snapshot(page_id, snapshot_bytes, &snapshot)
    }

    fn snapshot_leaf_pair_cells<'a>(
        &self,
        first_page_id: PageId,
        first_snapshot_bytes: &'a mut [u8; PAGE_SIZE],
        second_page_id: PageId,
        second_snapshot_bytes: &'a mut [u8; PAGE_SIZE],
    ) -> StorageResult<Vec<LeafSplitCell<'a>>> {
        let mut cells = self.snapshot_leaf_cells(first_page_id, first_snapshot_bytes)?;
        cells.extend(self.snapshot_leaf_cells(second_page_id, second_snapshot_bytes)?);
        Ok(cells)
    }

    pub(super) fn snapshot_leaf_pair_cells_sorted<'a>(
        &self,
        first_page_id: PageId,
        first_snapshot_bytes: &'a mut [u8; PAGE_SIZE],
        second_page_id: PageId,
        second_snapshot_bytes: &'a mut [u8; PAGE_SIZE],
    ) -> StorageResult<Vec<LeafSplitCell<'a>>> {
        let mut cells = self.snapshot_leaf_pair_cells(
            first_page_id,
            first_snapshot_bytes,
            second_page_id,
            second_snapshot_bytes,
        )?;
        Self::sort_leaf_cells(&mut cells);
        Ok(cells)
    }

    /// Rebuilds a split leaf pair from ordered materialized cells.
    fn split_leaf_cells(
        &self,
        leaf_page_id: PageId,
        leaf_pin_guard: &PinGuard,
        prev_page_id: Option<PageId>,
        next_page_id: Option<PageId>,
        cells: &[LeafSplitCell<'_>],
    ) -> StorageResult<PendingSplit> {
        let old_roots =
            super::reclaim::overflow_roots(leaf_pin_guard.read()?.page(), leaf_page_id)?;
        let split_index = Self::choose_leaf_split_index(cells)?;
        let (left_cells, right_cells) = cells.split_at(split_index);
        debug_assert!(!left_cells.is_empty() && !right_cells.is_empty());
        debug_assert!(Self::leaf_cells_fit(left_cells) && Self::leaf_cells_fit(right_cells));
        debug_assert!(
            cells.windows(2).all(|pair| pair[0].key() < pair[1].key()),
            "split cells must have strictly increasing keys"
        );

        let (right_page_id, right_page_guard) =
            self.page_cache.new_page(self.txn_id, crate::page_recovery::PageInitKind::Leaf)?;
        debug_assert_ne!(leaf_page_id, right_page_id, "split pages must be distinct");
        drop(right_page_guard);

        let mut left_page_image = [0; PAGE_SIZE];
        let mut right_page_image = [0; PAGE_SIZE];
        {
            let mut leaf_page = RawLeaf::<Write<'_>>::initialize(&mut left_page_image);
            let mut right_page = RawLeaf::<Write<'_>>::initialize(&mut right_page_image);

            leaf_page.set_prev_page_id(prev_page_id);
            leaf_page.set_next_page_id(Some(right_page_id));
            right_page.set_prev_page_id(Some(leaf_page_id));
            right_page.set_next_page_id(next_page_id);

            for cell in left_cells {
                let slot_index = leaf_page.slot_count();
                self.insert_leaf_payload_at(&mut leaf_page, slot_index, cell.key(), cell.value())?;
            }
            for cell in right_cells {
                let slot_index = right_page.slot_count();
                self.insert_leaf_payload_at(&mut right_page, slot_index, cell.key(), cell.value())?;
            }
        }

        let right_pin = self.page_cache.fetch_page(right_page_id)?;
        right_pin.replace_body(self.txn_id, &right_page_image)?;
        drop(right_pin);
        leaf_pin_guard.replace_body(self.txn_id, &left_page_image)?;
        super::reclaim::reclaim_chains(&self.page_cache, self.txn_id, old_roots)?;
        self.mark_tree_mutated();

        if let Some(next_page_id) = next_page_id {
            self.set_leaf_prev_page_id(next_page_id, Some(right_page_id))?;
        }

        let separator = left_cells
            .last()
            .ok_or(StorageError::Internal(InternalError::InvariantViolation(
                InvariantViolation::EmptyLeafSplit,
            )))?
            .key()
            .to_vec();

        Ok(PendingSplit { separator, left_page_id: leaf_page_id, right_page_id })
    }

    pub(super) fn split_existing_leaf(
        &self,
        page_id: PageId,
        pin: &PinGuard,
    ) -> StorageResult<PendingSplit> {
        let snapshot = *pin.read()?.page();
        let leaf = RawLeaf::<Read<'_>>::open(&snapshot)?;
        let cells = self.read_leaf_cells_from_snapshot(page_id, &snapshot, &leaf)?;
        self.split_leaf_cells(page_id, pin, leaf.prev_page_id(), leaf.next_page_id(), &cells)
    }

    /// Splits a full leaf page while inserting a new key/value cell.
    pub(super) fn insert_with_leaf_page_split(
        &self,
        leaf_page_id: PageId,
        leaf_pin_guard: &PinGuard,
        key: &[u8],
        value: &[u8],
    ) -> StorageResult<PendingSplit> {
        let leaf_snapshot_bytes = {
            let leaf_guard = leaf_pin_guard.read()?;
            *leaf_guard.page()
        };
        let leaf_snapshot = RawLeaf::<Read<'_>>::open(&leaf_snapshot_bytes)?;

        let prev_page_id = leaf_snapshot.prev_page_id();
        let next_page_id = leaf_snapshot.next_page_id();
        let mut cells =
            self.read_leaf_cells_from_snapshot(leaf_page_id, &leaf_snapshot_bytes, &leaf_snapshot)?;

        let idx = match cells.binary_search_by(|cell| cell.key().cmp(key)) {
            Ok(_) => return Err(PageError::DuplicateKey.into()),
            Err(insert_index) => insert_index,
        };
        cells.insert(idx, LeafSplitCell::owned(key.to_vec(), value.to_vec()));

        self.split_leaf_cells(leaf_page_id, leaf_pin_guard, prev_page_id, next_page_id, &cells)
    }

    /// Splits a full leaf page while replacing one existing cell value.
    pub(super) fn update_with_leaf_page_split(
        &self,
        leaf_page_id: PageId,
        leaf_pin_guard: &PinGuard,
        slot_index: u16,
        value: &[u8],
    ) -> StorageResult<PendingSplit> {
        let leaf_snapshot_bytes = {
            let leaf_guard = leaf_pin_guard.read()?;
            *leaf_guard.page()
        };
        let leaf_snapshot = RawLeaf::<Read<'_>>::open(&leaf_snapshot_bytes)?;

        let prev_page_id = leaf_snapshot.prev_page_id();
        let next_page_id = leaf_snapshot.next_page_id();
        let mut cells =
            self.read_leaf_cells_from_snapshot(leaf_page_id, &leaf_snapshot_bytes, &leaf_snapshot)?;
        let target = cells
            .get_mut(slot_index as usize)
            .ok_or_else(|| cell_corruption(leaf_page_id, CorruptionKind::CellLengthOutOfBounds))?;
        target.value = Cow::Owned(value.to_vec());

        self.split_leaf_cells(leaf_page_id, leaf_pin_guard, prev_page_id, next_page_id, &cells)
    }

    /// Splits a full interior page while inserting a propagated separator.
    fn insert_with_interior_page_split(
        &self,
        parent_frame: PathFrame,
        pending: PendingSplit,
    ) -> StorageResult<PendingSplit> {
        let PendingSplit { separator, left_page_id, right_page_id: incoming_right_page_id } =
            pending;
        let (prev_page_id, next_page_id) = self.read_interior_page_links(parent_frame.page_id)?;
        let mut children = self.read_interior_child_entries_from_page(parent_frame.page_id)?;
        let child_index = match parent_frame.child_ref {
            ChildSlotRef::Slot(slot_index) => slot_index as usize,
            ChildSlotRef::Rightmost => children.len() - 1,
        };
        let original_max_key = children[child_index].max_key.take();
        children[child_index] = ChildEntry { page_id: left_page_id, max_key: Some(separator) };
        children.insert(
            child_index + 1,
            ChildEntry { page_id: incoming_right_page_id, max_key: original_max_key },
        );

        let (right_page_id, right_page_guard) =
            self.page_cache.new_page(self.txn_id, crate::page_recovery::PageInitKind::Interior)?;
        drop(right_page_guard);

        let split_index = Self::choose_interior_fitting_split(&children)
            .ok_or(PageError::PageFull { needed: PAGE_SIZE + 1, available: PAGE_SIZE })?;
        let (left_children, right_children) = children.split_at(split_index);

        let propagated_separator = left_children
            .last()
            .and_then(|child| child.max_key.clone())
            .ok_or_else(|| Self::missing_child_max_key_error(parent_frame.page_id))?;

        self.rewrite_interior_page(
            parent_frame.page_id,
            left_children,
            prev_page_id,
            Some(right_page_id),
        )?;
        self.rewrite_interior_page(
            right_page_id,
            right_children,
            Some(parent_frame.page_id),
            next_page_id,
        )?;

        if let Some(next_page_id) = next_page_id {
            self.set_interior_prev_page_id(next_page_id, Some(right_page_id))?;
        }

        Ok(PendingSplit {
            separator: propagated_separator,
            left_page_id: parent_frame.page_id,
            right_page_id,
        })
    }

    /// Installs a new interior root in the existing root page after the old root split.
    pub(super) fn install_new_root(&self, pending: &PendingSplit) -> StorageResult<()> {
        let root_page_id = self.root_page_id();
        debug_assert_eq!(
            pending.left_page_id, root_page_id,
            "root split must report the old root page as its left page"
        );

        let root_pin = self.page_cache.fetch_page(root_page_id)?;
        let root_snapshot = {
            let root_guard = root_pin.read()?;
            *root_guard.page()
        };

        let left_kind = super::root::read_page_kind(&root_snapshot, root_page_id)?.into();
        let (left_page_id, left_page_pin) = self.page_cache.new_page(self.txn_id, left_kind)?;
        left_page_pin.replace_body(self.txn_id, &root_snapshot)?;
        self.relink_copied_root_left_child(left_page_id, pending.right_page_id)?;

        let mut image = [0; PAGE_SIZE];
        let mut root_page =
            RawInterior::<Write<'_>>::initialize_with_rightmost(&mut image, pending.right_page_id);
        self.insert_interior_payload_at(&mut root_page, 0, left_page_id, &pending.separator)?;
        root_pin.replace_body(self.txn_id, &image)?;
        Ok(())
    }

    fn relink_copied_root_left_child(
        &self,
        left_page_id: PageId,
        right_page_id: PageId,
    ) -> StorageResult<()> {
        let left_pin = self.page_cache.fetch_page(left_page_id)?;
        let kind = read_page_kind(left_pin.read()?.page(), left_page_id)?;
        match kind {
            PageKind::RawLeaf => self.set_leaf_prev_page_id(right_page_id, Some(left_page_id))?,
            PageKind::RawInterior => {
                self.set_interior_prev_page_id(right_page_id, Some(left_page_id))?
            }
        }
        left_pin.edit_body(self.txn_id, |bytes| {
            page::format::write_optional_u64(bytes, page::format::PREV_PAGE_ID_OFFSET, None);
            page::format::write_optional_u64(
                bytes,
                page::format::NEXT_PAGE_ID_OFFSET,
                Some(right_page_id),
            );
            Ok(())
        })?;
        Ok(())
    }
}
