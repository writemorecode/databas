use crate::page::{LeafCell, format::PageHeader};

use crate::error::{InternalError, InvariantViolation};

use super::payload::cell_corruption;
use super::root::read_page_kind;
use super::{
    CorruptionKind, LeafSplitCell, PAGE_SIZE, PageError, PageId, PageKind, PendingSplit, PinGuard,
    RawInterior, RawLeaf, Read, Separator, StorageError, StorageResult, TreeWriter, Write,
};

impl TreeWriter {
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

    pub(super) async fn snapshot_leaf_pair_cells<'a>(
        &self,
        left: PageId,
        left_snapshot: &'a mut [u8; PAGE_SIZE],
        right: PageId,
        right_snapshot: &'a mut [u8; PAGE_SIZE],
    ) -> StorageResult<Vec<LeafSplitCell<'a>>> {
        *left_snapshot = *self.page_cache.fetch_page(left).await?.read()?.page();
        *right_snapshot = *self.page_cache.fetch_page(right).await?.read()?.page();
        let mut cells = Self::read_leaf_cells_from_snapshot(left_snapshot)?;
        cells.extend(Self::read_leaf_cells_from_snapshot(right_snapshot)?);
        Ok(cells)
    }

    pub(super) async fn build_leaf_page(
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
                    self.insert_leaf_payload_at(&mut leaf, slot, key, value).await?;
                }
            }
        }
        Ok(image)
    }

    /// Rebuilds a split leaf pair from ordered materialized cells.
    async fn split_leaf_cells(
        &self,
        leaf_page_id: PageId,
        leaf_pin_guard: &PinGuard,
        prev_page_id: Option<PageId>,
        next_page_id: Option<PageId>,
        cells: &[LeafSplitCell<'_>],
    ) -> StorageResult<PendingSplit> {
        let split_index = Self::choose_leaf_growth_split(cells).ok_or_else(|| {
            let needed = cells.iter().map(LeafSplitCell::encoded_size).sum::<usize>();
            PageError::PageFull { needed, available: needed.saturating_sub(1) }
        })?;
        let (left_cells, right_cells) = cells.split_at(split_index);
        let separator = left_cells
            .last()
            .ok_or(StorageError::Internal(InternalError::InvariantViolation(
                InvariantViolation::EmptyLeafSplit,
            )))?
            .key(&self.page_cache, leaf_page_id)
            .await?;
        let (right_page_id, right_page_guard) =
            self.page_cache.new_page(self.txn_id, crate::page_recovery::PageInitKind::Leaf).await?;
        debug_assert_ne!(leaf_page_id, right_page_id, "split pages must be distinct");
        drop(right_page_guard);

        let left_page_image =
            self.build_leaf_page(left_cells, prev_page_id, Some(right_page_id)).await?;
        let right_page_image =
            self.build_leaf_page(right_cells, Some(leaf_page_id), next_page_id).await?;

        let right_pin = self.page_cache.fetch_page(right_page_id).await?;
        right_pin.replace_body(self.txn_id, &right_page_image).await?;
        drop(right_pin);
        leaf_pin_guard.replace_body(self.txn_id, &left_page_image).await?;
        self.mark_tree_mutated();

        if let Some(next_page_id) = next_page_id {
            self.set_previous(next_page_id, PageKind::RawLeaf, Some(right_page_id)).await?;
        }

        Ok(PendingSplit {
            separator: Separator::New(separator),
            left_page_id: leaf_page_id,
            right_page_id,
        })
    }

    pub(super) async fn split_existing_leaf(
        &self,
        page_id: PageId,
        pin: &PinGuard,
    ) -> StorageResult<PendingSplit> {
        let snapshot = *pin.read()?.page();
        let leaf = RawLeaf::<Read<'_>>::open(&snapshot)?;
        let cells = Self::read_leaf_cells_from_snapshot(&snapshot)?;
        self.split_leaf_cells(page_id, pin, leaf.prev_page_id(), leaf.next_page_id(), &cells).await
    }

    pub(super) async fn split_leaf_with_edit(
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
        let split = self
            .split_leaf_cells(page_id, pin, leaf.prev_page_id(), leaf.next_page_id(), &cells)
            .await?;
        super::reclaim::reclaim_chains(
            &self.page_cache,
            self.txn_id,
            overflow.into_iter().collect(),
        )
        .await?;
        Ok(split)
    }

    /// Installs a new interior root in the existing root page after the old root split.
    pub(super) async fn install_new_root(&self, pending: &PendingSplit) -> StorageResult<()> {
        let root_page_id = self.root_page_id();
        debug_assert_eq!(
            pending.left_page_id, root_page_id,
            "root split must report the old root page as its left page"
        );

        let root_pin = self.page_cache.fetch_page(root_page_id).await?;
        let root_snapshot = {
            let root_guard = root_pin.read()?;
            *root_guard.page()
        };

        let left_kind = super::root::read_page_kind(&root_snapshot, root_page_id)?.into();
        let (left_page_id, left_page_pin) =
            self.page_cache.new_page(self.txn_id, left_kind).await?;
        left_page_pin.replace_body(self.txn_id, &root_snapshot).await?;
        self.relink_copied_root_left_child(left_page_id, pending.right_page_id).await?;

        let mut image = [0; PAGE_SIZE];
        let mut root_page =
            RawInterior::<Write<'_>>::initialize_with_rightmost(&mut image, pending.right_page_id);
        self.insert_separator(&mut root_page, left_page_id, &pending.separator).await?;
        root_pin.replace_body(self.txn_id, &image).await?;
        Ok(())
    }

    async fn relink_copied_root_left_child(
        &self,
        left_page_id: PageId,
        right_page_id: PageId,
    ) -> StorageResult<()> {
        let left_pin = self.page_cache.fetch_page(left_page_id).await?;
        let kind = read_page_kind(left_pin.read()?.page(), left_page_id)?;
        self.set_previous(right_page_id, kind, Some(left_page_id)).await?;
        left_pin
            .edit_body(self.txn_id, |bytes| {
                let header = PageHeader::view_mut(bytes);
                header.set_prev_page_id(None);
                header.set_next_page_id(Some(right_page_id));
                Ok(())
            })
            .await?;
        Ok(())
    }
}
