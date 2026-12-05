use crate::page::LeafCell;

use crate::error::{InternalError, InvariantViolation};

use super::payload::cell_corruption;
use super::root::read_page_kind;
use super::{
    CorruptionKind, LeafSplitCell, PAGE_SIZE, PageError, PageId, PageKind, PendingSplit, PinGuard,
    RawInterior, RawLeaf, Read, Separator, StorageError, StorageResult, TreeWriter, Write, page,
};

impl TreeWriter {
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

    fn read_leaf_cells_from_snapshot(
        snapshot: &[u8; PAGE_SIZE],
    ) -> StorageResult<Vec<LeafSplitCell<'_>>> {
        let leaf = RawLeaf::<Read<'_>>::open(snapshot)?;
        (0..leaf.slot_count())
            .map(|slot| {
                let LeafCell { key_len, value_len, first_overflow_page_id, inline_range } =
                    leaf.cell(slot)?;
                Ok(LeafSplitCell::Stored {
                    key_len,
                    value_len,
                    inline: &snapshot[inline_range],
                    overflow: first_overflow_page_id,
                })
            })
            .collect()
    }

    pub(super) fn snapshot_leaf_pair_cells<'a>(
        &self,
        left: PageId,
        left_snapshot: &'a mut [u8; PAGE_SIZE],
        right: PageId,
        right_snapshot: &'a mut [u8; PAGE_SIZE],
    ) -> StorageResult<Vec<LeafSplitCell<'a>>> {
        *left_snapshot = *self.page_cache.fetch_page(left)?.read()?.page();
        *right_snapshot = *self.page_cache.fetch_page(right)?.read()?.page();
        let mut cells = Self::read_leaf_cells_from_snapshot(left_snapshot)?;
        cells.extend(Self::read_leaf_cells_from_snapshot(right_snapshot)?);
        Ok(cells)
    }

    pub(super) fn build_leaf_page(
        &self,
        cells: &[LeafSplitCell<'_>],
        previous: Option<PageId>,
        next: Option<PageId>,
    ) -> StorageResult<[u8; PAGE_SIZE]> {
        let mut image = [0; PAGE_SIZE];
        let mut leaf = RawLeaf::<Write<'_>>::initialize(&mut image);
        leaf.set_prev_page_id(previous);
        leaf.set_next_page_id(next);
        for cell in cells {
            let slot = leaf.slot_count();
            match cell {
                LeafSplitCell::Stored { key_len, value_len, inline, overflow } => {
                    leaf.insert_payload_at(slot, *key_len, *value_len, *overflow, inline)?;
                }
                LeafSplitCell::New { key, value } => {
                    self.insert_leaf_payload_at(&mut leaf, slot, key, value)?;
                }
            }
        }
        Ok(image)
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
        let split_index = Self::choose_leaf_split_index(cells)?;
        let (left_cells, right_cells) = cells.split_at(split_index);
        let separator = left_cells
            .last()
            .ok_or(StorageError::Internal(InternalError::InvariantViolation(
                InvariantViolation::EmptyLeafSplit,
            )))?
            .key(&self.page_cache, leaf_page_id)?;
        let (right_page_id, right_page_guard) =
            self.page_cache.new_page(self.txn_id, crate::page_recovery::PageInitKind::Leaf)?;
        debug_assert_ne!(leaf_page_id, right_page_id, "split pages must be distinct");
        drop(right_page_guard);

        let left_page_image =
            self.build_leaf_page(left_cells, prev_page_id, Some(right_page_id))?;
        let right_page_image =
            self.build_leaf_page(right_cells, Some(leaf_page_id), next_page_id)?;

        let right_pin = self.page_cache.fetch_page(right_page_id)?;
        right_pin.replace_body(self.txn_id, &right_page_image)?;
        drop(right_pin);
        leaf_pin_guard.replace_body(self.txn_id, &left_page_image)?;
        self.mark_tree_mutated();

        if let Some(next_page_id) = next_page_id {
            self.set_previous(next_page_id, PageKind::RawLeaf, Some(right_page_id))?;
        }

        Ok(PendingSplit {
            separator: Separator::New(separator),
            left_page_id: leaf_page_id,
            right_page_id,
        })
    }

    pub(super) fn split_existing_leaf(
        &self,
        page_id: PageId,
        pin: &PinGuard,
    ) -> StorageResult<PendingSplit> {
        let snapshot = *pin.read()?.page();
        let leaf = RawLeaf::<Read<'_>>::open(&snapshot)?;
        let cells = Self::read_leaf_cells_from_snapshot(&snapshot)?;
        self.split_leaf_cells(page_id, pin, leaf.prev_page_id(), leaf.next_page_id(), &cells)
    }

    pub(super) fn split_leaf_with_edit(
        &self,
        page_id: PageId,
        pin: &PinGuard,
        target: super::SearchResult,
        key: &[u8],
        value: &[u8],
    ) -> StorageResult<PendingSplit> {
        let snapshot = *pin.read()?.page();
        let leaf = RawLeaf::<Read<'_>>::open(&snapshot)?;
        let mut cells = Self::read_leaf_cells_from_snapshot(&snapshot)?;
        let new = LeafSplitCell::New { key, value };
        let overflow = match target {
            super::SearchResult::InsertAt(slot) => {
                cells.insert(usize::from(slot), new);
                None
            }
            super::SearchResult::Found(slot) => {
                let cell = cells.get_mut(usize::from(slot)).ok_or_else(|| {
                    cell_corruption(page_id, CorruptionKind::CellLengthOutOfBounds)
                })?;
                std::mem::replace(cell, new).overflow()
            }
        };
        let split =
            self.split_leaf_cells(page_id, pin, leaf.prev_page_id(), leaf.next_page_id(), &cells)?;
        super::reclaim::reclaim_chains(
            &self.page_cache,
            self.txn_id,
            overflow.into_iter().collect(),
        )?;
        Ok(split)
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
        self.insert_separator(&mut root_page, left_page_id, &pending.separator)?;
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
        self.set_previous(right_page_id, kind, Some(left_page_id))?;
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
