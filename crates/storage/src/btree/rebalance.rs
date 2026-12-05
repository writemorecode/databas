//! Sibling balancing and upward propagation of exact child maxima.

use std::collections::BTreeSet;

use crate::page::{InteriorCell, LeafCell};

use super::Separator;
use super::payload::{append_overflow_prefix, cell_corruption};
use super::root::{expect_page_kind, read_page_kind};
use super::{
    ChildEntry, ChildSlotRef, CorruptionComponent, CorruptionError, CorruptionKind, Interior, Leaf,
    LeafSplitCell, PAGE_SIZE, PageError, PageId, PageKind, PathFrame, PendingSplit, RawInterior,
    Read, StorageError, StorageResult, TreeWriter, Write, page,
};

enum Change {
    Present { maximum: Option<Vec<u8>>, rebalance: bool },
    Empty,
    Split { pages: PendingSplit, maximum: Option<Vec<u8>> },
}

#[derive(Clone, Copy)]
enum Balance {
    Merge,
    Redistribute(usize),
}

struct Pair<T> {
    left: usize,
    items: Vec<T>,
}

#[derive(Default)]
struct OverflowMoves {
    before: BTreeSet<PageId>,
    kept: BTreeSet<PageId>,
}

impl OverflowMoves {
    fn capture(&mut self, children: &[ChildEntry]) {
        self.before.extend(separator_chains(children));
    }

    fn keep_page(&mut self, children: &[ChildEntry]) {
        self.kept.extend(separator_chains(&children[..children.len().saturating_sub(1)]));
    }

    fn keep_separator(&mut self, separator: &Separator) {
        self.kept.extend(separator.overflow());
    }
}

fn separator_chains(children: &[ChildEntry]) -> impl Iterator<Item = PageId> {
    children.iter().filter_map(|child| child.max_key.as_ref()?.overflow())
}

impl TreeWriter {
    /// Returns the largest key in a leaf page, or `None` when the page is empty.
    pub(super) fn read_leaf_max_key(&self, page_id: PageId) -> StorageResult<Option<Vec<u8>>> {
        let pin = self.page_cache.fetch_page(page_id)?;
        let key = {
            let page = pin.read()?;
            let leaf = page.open::<Leaf>()?;
            let slot_count = leaf.slot_count();
            if slot_count == 0 {
                return Ok(None);
            }

            let LeafCell { key_len, first_overflow_page_id, inline_range, .. } =
                leaf.cell(slot_count - 1)?;
            let inline_payload = &page.page()[inline_range];
            let inline_key_len = key_len.min(inline_payload.len());
            let mut key = Vec::with_capacity(key_len);
            key.extend_from_slice(&inline_payload[..inline_key_len]);
            if key.len() < key_len {
                let first_overflow_page_id = first_overflow_page_id.ok_or_else(|| {
                    cell_corruption(page_id, CorruptionKind::CellLengthOutOfBounds)
                })?;
                append_overflow_prefix(
                    &self.page_cache,
                    first_overflow_page_id,
                    &mut key,
                    key_len,
                )?;
                if key.len() != key_len {
                    return Err(cell_corruption(page_id, CorruptionKind::CellLengthOutOfBounds));
                }
            }
            key
        };
        drop(pin);

        Ok(Some(key))
    }

    /// Collects ordered child entries using separator keys already stored in one interior page.
    fn read_children(&self, page_id: PageId) -> StorageResult<Vec<ChildEntry>> {
        self.read_children_with_links(page_id).map(|(children, _, _)| children)
    }

    fn read_children_with_links(
        &self,
        page_id: PageId,
    ) -> StorageResult<(Vec<ChildEntry>, Option<PageId>, Option<PageId>)> {
        let snapshot = {
            let pin = self.page_cache.fetch_page(page_id)?;
            let page = pin.read()?;
            *page.page()
        };
        let interior = RawInterior::<Read<'_>>::open(&snapshot)?;
        let mut children = Vec::with_capacity(interior.slot_count() as usize + 1);
        for slot_index in 0..interior.slot_count() {
            let InteriorCell { left_child, key_len, first_overflow_page_id, inline_range } =
                interior.cell(slot_index)?;
            let separator = Separator::Stored {
                inline: snapshot[inline_range].into(),
                len: key_len,
                overflow: first_overflow_page_id,
            };
            children.push(ChildEntry { page_id: left_child, max_key: Some(separator) });
        }
        children.push(ChildEntry { page_id: interior.rightmost_child(), max_key: None });
        Ok((children, interior.prev_page_id(), interior.next_page_id()))
    }

    /// Reinitializes an interior page from ordered `children` and sibling links.
    fn rewrite_interior_page(
        &self,
        page_id: PageId,
        children: &[ChildEntry],
        prev_page_id: Option<PageId>,
        next_page_id: Option<PageId>,
    ) -> StorageResult<()> {
        let rightmost_child = children.last().ok_or({
            StorageError::Corruption(CorruptionError {
                component: CorruptionComponent::InteriorPage,
                page_id: Some(page_id),
                kind: CorruptionKind::CellLengthOutOfBounds,
            })
        })?;
        let mut page_image = [0; PAGE_SIZE];
        {
            let mut interior = RawInterior::<Write<'_>>::initialize_with_rightmost(
                &mut page_image,
                rightmost_child.page_id,
            );
            interior.set_prev_page_id(prev_page_id);
            interior.set_next_page_id(next_page_id);
            for child in &children[..children.len() - 1] {
                let separator = child
                    .max_key
                    .as_ref()
                    .ok_or_else(|| Self::missing_child_max_key_error(page_id))?;
                self.insert_separator(&mut interior, child.page_id, separator)?;
            }
        }

        self.page_cache.fetch_page(page_id)?.replace_body(self.txn_id, &page_image)
    }

    /// Splits an existing interior page after refreshed separators no longer fit.
    fn split_existing_interior_page(
        &self,
        page_id: PageId,
        children: &[ChildEntry],
        overflow: &mut OverflowMoves,
    ) -> StorageResult<PendingSplit> {
        let (prev_page_id, next_page_id) = self.links(page_id, PageKind::RawInterior)?;
        let (right_page_id, right_page_guard) =
            self.page_cache.new_page(self.txn_id, crate::page_recovery::PageInitKind::Interior)?;
        drop(right_page_guard);

        let split_index = Self::choose_interior_fitting_split(children)
            .ok_or(PageError::PageFull { needed: PAGE_SIZE + 1, available: PAGE_SIZE })?;
        let (left_children, right_children) = children.split_at(split_index);

        let propagated_separator = left_children
            .last()
            .and_then(|child| child.max_key.clone())
            .ok_or_else(|| Self::missing_child_max_key_error(page_id))?;

        overflow.keep_page(left_children);
        overflow.keep_page(right_children);
        overflow.keep_separator(&propagated_separator);
        self.rewrite_interior_page(page_id, left_children, prev_page_id, Some(right_page_id))?;
        self.rewrite_interior_page(right_page_id, right_children, Some(page_id), next_page_id)?;

        if let Some(next_page_id) = next_page_id {
            self.set_previous(next_page_id, PageKind::RawInterior, Some(right_page_id))?;
        }

        Ok(PendingSplit { separator: propagated_separator, left_page_id: page_id, right_page_id })
    }

    pub(super) fn propagate_split(
        &self,
        path: &[PathFrame],
        split: PendingSplit,
    ) -> StorageResult<()> {
        self.repair_path(split.left_page_id, path, Change::Split { pages: split, maximum: None })
    }

    pub(super) fn repair_deleted_leaf(
        &self,
        leaf: PageId,
        path: &[PathFrame],
        removed_maximum: bool,
        empty: bool,
        rebalance: bool,
    ) -> StorageResult<()> {
        let change = if empty {
            Change::Empty
        } else {
            let maximum = if removed_maximum { self.read_leaf_max_key(leaf)? } else { None };
            Change::Present { maximum, rebalance }
        };
        self.repair_path(leaf, path, change)
    }

    /// The saved path still names each parent even after we replace one or two
    /// of its children. The next iteration consumes the change to that parent.
    fn repair_path(
        &self,
        mut child: PageId,
        path: &[PathFrame],
        mut change: Change,
    ) -> StorageResult<()> {
        let mut kind = PageKind::RawLeaf;
        for frame in path.iter().rev() {
            let parent = frame.page_id;
            let rebalance = match &change {
                Change::Present { maximum, rebalance } => {
                    let rebalance = *rebalance && self.underoccupied(child, kind)?;
                    if !rebalance {
                        if maximum.is_none() {
                            return Ok(());
                        }
                        if frame.child_ref == ChildSlotRef::Rightmost {
                            let pin = self.page_cache.fetch_page(parent)?;
                            if pin.read()?.open::<Interior>()?.rightmost_child() != child {
                                return Err(cell_corruption(
                                    parent,
                                    CorruptionKind::InvalidPageGraph,
                                ));
                            }
                            child = parent;
                            kind = PageKind::RawInterior;
                            continue;
                        }
                    }
                    rebalance
                }
                _ => false,
            };
            let (mut children, previous, next) = self.read_children_with_links(parent)?;
            let child_index = match frame.child_ref {
                ChildSlotRef::Slot(slot) => usize::from(slot),
                ChildSlotRef::Rightmost => children.len() - 1,
            };
            if children.get(child_index).is_none_or(|entry| entry.page_id != child) {
                return Err(cell_corruption(parent, CorruptionKind::InvalidPageGraph));
            }

            let rightmost = child_index + 1 == children.len();
            let mut overflow = OverflowMoves::default();
            overflow.capture(&children);
            let mut parent_maximum = None;
            let mut retired = None;
            #[cfg(feature = "simulation")]
            let incoming_split = matches!(change, Change::Split { .. });
            let rewrite = match change {
                Change::Split { pages, maximum } => {
                    let right_maximum = if rightmost {
                        parent_maximum = maximum;
                        None
                    } else {
                        maximum.map(Separator::New).or_else(|| children[child_index].max_key.take())
                    };
                    children.splice(
                        child_index..=child_index,
                        [
                            ChildEntry { page_id: child, max_key: Some(pages.separator) },
                            ChildEntry { page_id: pages.right_page_id, max_key: right_maximum },
                        ],
                    );
                    true
                }
                Change::Empty => {
                    self.unlink_page(child, kind)?;
                    children.remove(child_index);
                    if rightmost {
                        parent_maximum = children
                            .last_mut()
                            .and_then(|entry| entry.max_key.take())
                            .map(|separator| separator.key(&self.page_cache, parent))
                            .transpose()?;
                    }
                    retired = Some(child);
                    true
                }
                Change::Present { maximum, .. } => {
                    let mut rewrite = false;
                    if rightmost {
                        parent_maximum = maximum;
                    } else if let Some(maximum) = maximum {
                        children[child_index].max_key = Some(Separator::New(maximum));
                        rewrite = true;
                    }
                    if rebalance
                        && let Some(removed) =
                            self.balance_pair(&mut children, child_index, kind, &mut overflow)?
                    {
                        retired = removed;
                        rewrite = true;
                    }
                    rewrite
                }
            };
            change = if children.is_empty() {
                if parent == self.root_page_id() {
                    let image = self.build_leaf_page(&[], None, None)?;
                    self.page_cache.fetch_page(parent)?.replace_body(self.txn_id, &image)?;
                    Change::Present { maximum: None, rebalance: false }
                } else {
                    Change::Empty
                }
            } else if rewrite && !Self::interior_children_fit(&children) {
                #[cfg(feature = "simulation")]
                if !incoming_split {
                    self.page_cache.note_separator_growth();
                }
                Change::Split {
                    pages: self.split_existing_interior_page(parent, &children, &mut overflow)?,
                    maximum: parent_maximum,
                }
            } else {
                overflow.keep_page(&children);
                if rewrite {
                    self.rewrite_interior_page(parent, &children, previous, next)?;
                }
                Change::Present { maximum: parent_maximum, rebalance: retired.is_some() }
            };

            super::reclaim::reclaim_chains(
                &self.page_cache,
                self.txn_id,
                overflow.before.difference(&overflow.kept).copied().collect(),
            )?;
            if let Some(retired) = retired {
                self.page_cache.dealloc_page(self.txn_id, retired)?;
            }
            if matches!(change, Change::Present { maximum: None, rebalance: false }) {
                return Ok(());
            }
            child = parent;
            kind = PageKind::RawInterior;
        }
        match change {
            Change::Split { pages, .. } => self.install_new_root(&pages),
            _ => self.shrink_root(),
        }
    }

    fn balance_pair(
        &self,
        children: &mut Vec<ChildEntry>,
        child: usize,
        kind: PageKind,
        overflow: &mut OverflowMoves,
    ) -> StorageResult<Option<Option<PageId>>> {
        let left = child.checked_sub(1);
        let right = (child + 1 < children.len()).then_some(child);
        let (index, balance, separator) = match kind {
            PageKind::RawLeaf => {
                let mut left_snapshots = ([0; PAGE_SIZE], [0; PAGE_SIZE]);
                let mut right_snapshots = ([0; PAGE_SIZE], [0; PAGE_SIZE]);
                let load =
                    |index: usize, first, second| -> StorageResult<Pair<LeafSplitCell<'_>>> {
                        let items = self.snapshot_leaf_pair_cells(
                            children[index].page_id,
                            first,
                            children[index + 1].page_id,
                            second,
                        )?;
                        Ok(Pair { left: index, items })
                    };
                let left = left
                    .map(|i| load(i, &mut left_snapshots.0, &mut left_snapshots.1))
                    .transpose()?;
                let right = right
                    .map(|i| load(i, &mut right_snapshots.0, &mut right_snapshots.1))
                    .transpose()?;
                let Some((pair, balance)) = choose_pair(
                    left,
                    right,
                    Self::choose_leaf_rebalance_split,
                    Self::leaf_cells_fit,
                    Self::choose_leaf_fitting_split,
                ) else {
                    return Ok(None);
                };
                let separator = self.write_sibling_pair(
                    children,
                    &pair,
                    balance,
                    kind,
                    |this, page, cells, prev, next| {
                        let image = this.build_leaf_page(cells, prev, next)?;
                        this.page_cache.fetch_page(page)?.replace_body(this.txn_id, &image)
                    },
                    |this, page, cell| cell.key(&this.page_cache, page).map(Separator::New),
                )?;
                (separator.0, balance, separator.1)
            }
            PageKind::RawInterior => {
                let load = |index: usize| -> StorageResult<Pair<ChildEntry>> {
                    let mut items = self.read_children(children[index].page_id)?;
                    let boundary = items.last_mut().ok_or_else(|| {
                        Self::missing_child_max_key_error(children[index].page_id)
                    })?;
                    boundary.max_key.clone_from(&children[index].max_key);
                    items.extend(self.read_children(children[index + 1].page_id)?);
                    Ok(Pair { left: index, items })
                };
                let Some((pair, balance)) = choose_pair(
                    left.map(load).transpose()?,
                    right.map(load).transpose()?,
                    Self::choose_interior_rebalance_split,
                    Self::interior_children_fit,
                    Self::choose_interior_fitting_split,
                ) else {
                    return Ok(None);
                };
                overflow.capture(&pair.items);
                match balance {
                    Balance::Merge => overflow.keep_page(&pair.items),
                    Balance::Redistribute(split) => {
                        overflow.keep_page(&pair.items[..split]);
                        overflow.keep_page(&pair.items[split..]);
                    }
                }
                let separator = self.write_sibling_pair(
                    children,
                    &pair,
                    balance,
                    kind,
                    Self::rewrite_interior_page,
                    |_this, page, child| {
                        child.max_key.clone().ok_or_else(|| Self::missing_child_max_key_error(page))
                    },
                )?;
                (separator.0, balance, separator.1)
            }
        };
        match balance {
            Balance::Merge => {
                let right = children.remove(index + 1);
                children[index].max_key = right.max_key;
                Ok(Some(Some(right.page_id)))
            }
            Balance::Redistribute(_) => {
                children[index].max_key = separator;
                Ok(Some(None))
            }
        }
    }

    fn write_sibling_pair<T>(
        &self,
        parent: &[ChildEntry],
        pair: &Pair<T>,
        balance: Balance,
        kind: PageKind,
        write: impl Fn(&Self, PageId, &[T], Option<PageId>, Option<PageId>) -> StorageResult<()>,
        maximum: impl FnOnce(&Self, PageId, &T) -> StorageResult<Separator>,
    ) -> StorageResult<(usize, Option<Separator>)> {
        let left = parent[pair.left].page_id;
        let right = parent[pair.left + 1].page_id;
        let (prev, left_next) = self.links(left, kind)?;
        let (right_prev, next) = self.links(right, kind)?;
        if left_next != Some(right) || right_prev != Some(left) {
            return Err(cell_corruption(left, CorruptionKind::InvalidPageGraph));
        }

        let separator = match balance {
            Balance::Merge => {
                write(self, left, &pair.items, prev, next)?;
                if let Some(next) = next {
                    self.set_previous(next, kind, Some(left))?;
                }
                None
            }
            Balance::Redistribute(split) => {
                let (left_items, right_items) = pair.items.split_at(split);
                let last =
                    left_items.last().ok_or_else(|| Self::missing_child_max_key_error(left))?;
                let separator = maximum(self, left, last)?;
                write(self, left, left_items, prev, Some(right))?;
                write(self, right, right_items, Some(left), next)?;
                Some(separator)
            }
        };
        Ok((pair.left, separator))
    }

    pub(super) fn leaf_page_underoccupied(&self, leaf: PageId) -> StorageResult<bool> {
        self.underoccupied(leaf, PageKind::RawLeaf)
    }

    fn underoccupied(&self, page: PageId, kind: PageKind) -> StorageResult<bool> {
        let pin = self.page_cache.fetch_page(page)?;
        let guard = pin.read()?;
        Ok(match kind {
            PageKind::RawLeaf => guard.open::<Leaf>()?.is_underoccupied()?,
            PageKind::RawInterior => guard.open::<Interior>()?.is_underoccupied()?,
        })
    }

    fn links(&self, id: PageId, kind: PageKind) -> StorageResult<(Option<PageId>, Option<PageId>)> {
        let pin = self.page_cache.fetch_page(id)?;
        let guard = pin.read()?;
        expect_page_kind(guard.page(), id, kind, "B+-tree sibling")?;
        Ok((
            page::format::read_optional_u64(guard.page(), page::format::PREV_PAGE_ID_OFFSET),
            page::format::read_optional_u64(guard.page(), page::format::NEXT_PAGE_ID_OFFSET),
        ))
    }

    pub(super) fn set_previous(
        &self,
        page: PageId,
        kind: PageKind,
        previous: Option<PageId>,
    ) -> StorageResult<()> {
        self.set_link(page, kind, page::format::PREV_PAGE_ID_OFFSET, previous)
    }

    fn set_link(
        &self,
        id: PageId,
        kind: PageKind,
        offset: usize,
        target: Option<PageId>,
    ) -> StorageResult<()> {
        self.page_cache.fetch_page(id)?.edit_body(self.txn_id, |bytes| {
            expect_page_kind(bytes, id, kind, "B+-tree sibling")?;
            page::format::write_optional_u64(bytes, offset, target);
            Ok(())
        })
    }

    fn unlink_page(&self, id: PageId, kind: PageKind) -> StorageResult<()> {
        let (previous, next) = self.links(id, kind)?;
        if let Some(previous) = previous {
            self.set_link(previous, kind, page::format::NEXT_PAGE_ID_OFFSET, next)?;
        }
        if let Some(next) = next {
            self.set_previous(next, kind, previous)?;
        }
        Ok(())
    }

    fn shrink_root(&self) -> StorageResult<()> {
        let root = self.root_page_id();
        loop {
            let pin = self.page_cache.fetch_page(root)?;
            let child = {
                let page = pin.read()?;
                if read_page_kind(page.page(), root)? == PageKind::RawLeaf {
                    return Ok(());
                }
                let interior = page.open::<Interior>()?;
                if interior.slot_count() != 0 {
                    return Ok(());
                }
                interior.rightmost_child()
            };
            let mut image = *self.page_cache.fetch_page(child)?.read()?.page();
            page::format::write_optional_u64(&mut image, page::format::PREV_PAGE_ID_OFFSET, None);
            page::format::write_optional_u64(&mut image, page::format::NEXT_PAGE_ID_OFFSET, None);
            pin.replace_body(self.txn_id, &image)?;
            self.page_cache.dealloc_page(self.txn_id, child)?;
        }
    }
}

fn choose_pair<T>(
    left: Option<Pair<T>>,
    right: Option<Pair<T>>,
    occupy: impl Fn(&[T]) -> Option<usize>,
    fits: impl Fn(&[T]) -> bool,
    divide: impl Fn(&[T]) -> Option<usize>,
) -> Option<(Pair<T>, Balance)> {
    let occupied = |pair: &Pair<T>| occupy(&pair.items);
    let fallback = |pair: &Pair<T>| {
        if fits(&pair.items) {
            Some(Balance::Merge)
        } else {
            divide(&pair.items).map(Balance::Redistribute)
        }
    };
    if let Some(index) = left.as_ref().and_then(occupied) {
        return left.map(|pair| (pair, Balance::Redistribute(index)));
    }
    if let Some(index) = right.as_ref().and_then(occupied) {
        return right.map(|pair| (pair, Balance::Redistribute(index)));
    }
    [left, right]
        .into_iter()
        .flatten()
        .find_map(|pair| fallback(&pair).map(|balance| (pair, balance)))
}
