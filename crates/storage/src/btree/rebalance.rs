//! Sibling balancing and upward propagation of exact child maxima.

use std::collections::BTreeSet;

use crate::page::{InteriorCell, LeafCell};

use super::Separator;
use super::payload::cell_corruption;
use super::root::{expect_page_kind, read_page_kind};
use super::{
    ChildSlotRef, CorruptionKind, Interior, Leaf, PAGE_SIZE, PageError, PageId, PageKind,
    PathFrame, PendingSplit, RawInterior, Read, SeparatedChild, StorageResult, TreeWriter, Write,
    page,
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

struct Children {
    separated: Vec<SeparatedChild>,
    rightmost: PageId,
}

impl Children {
    fn child(&self, index: usize) -> Option<PageId> {
        match index.cmp(&self.separated.len()) {
            std::cmp::Ordering::Less => Some(self.separated[index].page),
            std::cmp::Ordering::Equal => Some(self.rightmost),
            std::cmp::Ordering::Greater => None,
        }
    }

    fn view(&self) -> ChildSpan<'_> {
        ChildSpan { separated: &self.separated, rightmost: self.rightmost }
    }

    fn partition(
        &self,
        at: usize,
        page: PageId,
    ) -> StorageResult<(ChildSpan<'_>, &Separator, ChildSpan<'_>)> {
        let middle =
            at.checked_sub(1).ok_or_else(|| TreeWriter::missing_child_max_key_error(page))?;
        let (left, promoted) = self
            .separated
            .split_at_checked(middle)
            .ok_or_else(|| TreeWriter::missing_child_max_key_error(page))?;
        let (boundary, right) =
            promoted.split_first().ok_or_else(|| TreeWriter::missing_child_max_key_error(page))?;
        Ok((
            ChildSpan { separated: left, rightmost: boundary.page },
            &boundary.separator,
            ChildSpan { separated: right, rightmost: self.rightmost },
        ))
    }
}

#[derive(Clone, Copy)]
struct ChildSpan<'a> {
    separated: &'a [SeparatedChild],
    rightmost: PageId,
}

struct Pair<T> {
    left: usize,
    items: T,
}

enum PairPages<T> {
    Merge(T),
    Split { left: T, right: T },
}

enum PairEdit {
    Merged { left: usize },
    Redistributed { left: usize, separator: Separator },
}

#[derive(Default)]
struct OverflowMoves {
    before: BTreeSet<PageId>,
    kept: BTreeSet<PageId>,
}

impl OverflowMoves {
    fn capture(&mut self, children: &[SeparatedChild]) {
        self.before.extend(separator_chains(children));
    }

    fn keep(&mut self, span: ChildSpan<'_>) {
        self.kept.extend(separator_chains(span.separated));
    }

    fn keep_separator(&mut self, separator: &Separator) {
        self.kept.extend(separator.overflow());
    }
}

fn separator_chains(children: &[SeparatedChild]) -> impl Iterator<Item = PageId> {
    children.iter().filter_map(|child| child.separator.overflow())
}

impl TreeWriter {
    /// Returns the largest key in a leaf page, or `None` when the page is empty.
    pub(super) fn read_leaf_max_key(&self, page_id: PageId) -> StorageResult<Option<Vec<u8>>> {
        let (mut key, len, overflow) = {
            let pin = self.page_cache.fetch_page(page_id)?;
            let page = pin.read()?;
            let leaf = page.open::<Leaf>()?;
            let Some(slot) = leaf.slot_count().checked_sub(1) else { return Ok(None) };
            let LeafCell { key_len, first_overflow_page_id, inline_range, .. } = leaf.cell(slot)?;
            let mut key = Vec::with_capacity(key_len);
            let inline_len = key_len.min(inline_range.len());
            key.extend_from_slice(
                &page.page()[inline_range.start..inline_range.start + inline_len],
            );
            (key, key_len, first_overflow_page_id)
        };
        if key.len() != len {
            let first = overflow
                .ok_or_else(|| cell_corruption(page_id, CorruptionKind::CellLengthOutOfBounds))?;
            crate::overflow::append_prefix(&self.page_cache, first, &mut key, len)?;
        }
        Ok(Some(key))
    }

    /// Collects ordered child entries using separator keys already stored in one interior page.
    fn read_children(&self, page_id: PageId) -> StorageResult<Children> {
        self.read_children_with_links(page_id).map(|(children, _, _)| children)
    }

    fn read_children_with_links(
        &self,
        page_id: PageId,
    ) -> StorageResult<(Children, Option<PageId>, Option<PageId>)> {
        let snapshot = {
            let pin = self.page_cache.fetch_page(page_id)?;
            let page = pin.read()?;
            *page.page()
        };
        let interior = RawInterior::<Read<'_>>::open(&snapshot)?;
        let mut separated = Vec::with_capacity(usize::from(interior.slot_count()));
        for slot_index in 0..interior.slot_count() {
            let InteriorCell { left_child, key_len, first_overflow_page_id, inline_range } =
                interior.cell(slot_index)?;
            let separator = Separator::Stored {
                inline: snapshot[inline_range].into(),
                len: key_len,
                overflow: first_overflow_page_id,
            };
            separated.push(SeparatedChild { page: left_child, separator });
        }
        let children = Children { separated, rightmost: interior.rightmost_child() };
        Ok((children, interior.prev_page_id(), interior.next_page_id()))
    }

    /// Reinitializes an interior page from ordered `children` and sibling links.
    fn rewrite_interior_page(
        &self,
        page_id: PageId,
        children: ChildSpan<'_>,
        prev_page_id: Option<PageId>,
        next_page_id: Option<PageId>,
    ) -> StorageResult<()> {
        let mut page_image = [0; PAGE_SIZE];
        {
            let mut interior = RawInterior::<Write<'_>>::initialize_with_rightmost(
                &mut page_image,
                children.rightmost,
            );
            interior.set_prev_page_id(prev_page_id);
            interior.set_next_page_id(next_page_id);
            for child in children.separated {
                self.insert_separator(&mut interior, child.page, &child.separator)?;
            }
        }

        self.page_cache.fetch_page(page_id)?.replace_body(self.txn_id, &page_image)
    }

    /// Splits an existing interior page after refreshed separators no longer fit.
    fn split_existing_interior_page(
        &self,
        page_id: PageId,
        children: &Children,
        overflow: &mut OverflowMoves,
    ) -> StorageResult<PendingSplit> {
        let (prev_page_id, next_page_id) = self.links(page_id, PageKind::RawInterior)?;
        let (right_page_id, right_page_guard) =
            self.page_cache.new_page(self.txn_id, crate::page_recovery::PageInitKind::Interior)?;
        drop(right_page_guard);

        let split_index = Self::choose_interior_fitting_split(&children.separated)
            .ok_or(PageError::PageFull { needed: PAGE_SIZE + 1, available: PAGE_SIZE })?;
        let (left, separator, right) = children.partition(split_index, page_id)?;
        overflow.keep(left);
        overflow.keep(right);
        overflow.keep_separator(separator);
        self.rewrite_interior_page(page_id, left, prev_page_id, Some(right_page_id))?;
        self.rewrite_interior_page(right_page_id, right, Some(page_id), next_page_id)?;

        if let Some(next_page_id) = next_page_id {
            self.set_previous(next_page_id, PageKind::RawInterior, Some(right_page_id))?;
        }

        Ok(PendingSplit { separator: separator.clone(), left_page_id: page_id, right_page_id })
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
                ChildSlotRef::Rightmost => children.separated.len(),
            };
            if children.child(child_index) != Some(child) {
                return Err(cell_corruption(parent, CorruptionKind::InvalidPageGraph));
            }

            let rightmost = child_index == children.separated.len();
            let mut overflow = OverflowMoves::default();
            overflow.capture(&children.separated);
            let mut parent_maximum = None;
            let mut retired = None;
            let mut parent_empty = false;
            #[cfg(feature = "simulation")]
            let incoming_split = matches!(change, Change::Split { .. });
            let rewrite = match change {
                Change::Split { pages, maximum } => {
                    let left = SeparatedChild { page: child, separator: pages.separator };
                    if rightmost {
                        children.separated.push(left);
                        children.rightmost = pages.right_page_id;
                        parent_maximum = maximum;
                    } else {
                        let original =
                            std::mem::replace(&mut children.separated[child_index], left);
                        children.separated.insert(
                            child_index + 1,
                            SeparatedChild {
                                page: pages.right_page_id,
                                separator: maximum.map_or(original.separator, Separator::New),
                            },
                        );
                    }
                    true
                }
                Change::Empty => {
                    self.unlink_page(child, kind)?;
                    if rightmost {
                        if let Some(entry) = children.separated.pop() {
                            children.rightmost = entry.page;
                            parent_maximum = Some(entry.separator.key(&self.page_cache, parent)?);
                        } else {
                            parent_empty = true;
                        }
                    } else {
                        children.separated.remove(child_index);
                    }
                    retired = Some(child);
                    true
                }
                Change::Present { maximum, .. } => {
                    let mut rewrite = false;
                    if rightmost {
                        parent_maximum = maximum;
                    } else if let Some(maximum) = maximum {
                        children.separated[child_index].separator = Separator::New(maximum);
                        rewrite = true;
                    }
                    if rebalance
                        && let Some(edit) =
                            self.balance_pair(&children, child_index, kind, &mut overflow)?
                    {
                        match edit {
                            PairEdit::Merged { left } => {
                                let survivor = children.separated.remove(left).page;
                                if let Some(former_right) = children.separated.get_mut(left) {
                                    retired =
                                        Some(std::mem::replace(&mut former_right.page, survivor));
                                } else {
                                    retired =
                                        Some(std::mem::replace(&mut children.rightmost, survivor));
                                }
                            }
                            PairEdit::Redistributed { left, separator } => {
                                children.separated[left].separator = separator;
                            }
                        }
                        rewrite = true;
                    }
                    rewrite
                }
            };
            change = if parent_empty {
                if parent == self.root_page_id() {
                    let image = self.build_leaf_page(&[], None, None)?;
                    self.page_cache.fetch_page(parent)?.replace_body(self.txn_id, &image)?;
                    Change::Present { maximum: None, rebalance: false }
                } else {
                    Change::Empty
                }
            } else if rewrite && !Self::interior_children_fit(&children.separated) {
                #[cfg(feature = "simulation")]
                if !incoming_split {
                    self.page_cache.note_separator_growth();
                }
                Change::Split {
                    pages: self.split_existing_interior_page(parent, &children, &mut overflow)?,
                    maximum: parent_maximum,
                }
            } else {
                overflow.keep(children.view());
                if rewrite {
                    self.rewrite_interior_page(parent, children.view(), previous, next)?;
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
        parent: &Children,
        child: usize,
        kind: PageKind,
        overflow: &mut OverflowMoves,
    ) -> StorageResult<Option<PairEdit>> {
        let left = child.checked_sub(1);
        let right = (child < parent.separated.len()).then_some(child);
        match kind {
            PageKind::RawLeaf => {
                let mut left_snapshots = ([0; PAGE_SIZE], [0; PAGE_SIZE]);
                let mut right_snapshots = ([0; PAGE_SIZE], [0; PAGE_SIZE]);
                let load = |index: usize, first, second| -> StorageResult<_> {
                    let (left, right) = sibling_ids(parent, index)?;
                    let items = self.snapshot_leaf_pair_cells(left, first, right, second)?;
                    Ok(Pair { left: index, items })
                };
                let Some((pair, balance)) = choose_pair(
                    left.map(|i| load(i, &mut left_snapshots.0, &mut left_snapshots.1))
                        .transpose()?,
                    right
                        .map(|i| load(i, &mut right_snapshots.0, &mut right_snapshots.1))
                        .transpose()?,
                    |cells| Self::choose_leaf_rebalance_split(cells),
                    |cells| Self::leaf_cells_fit(cells),
                    |cells| Self::choose_leaf_fitting_split(cells),
                ) else {
                    return Ok(None);
                };
                let (pages, edit) = match balance {
                    Balance::Merge => (
                        PairPages::Merge(pair.items.as_slice()),
                        PairEdit::Merged { left: pair.left },
                    ),
                    Balance::Redistribute(at) => {
                        let (left, right) = pair.items.split_at(at);
                        let (page, _) = sibling_ids(parent, pair.left)?;
                        let separator = left
                            .last()
                            .ok_or_else(|| Self::missing_child_max_key_error(page))?
                            .key(&self.page_cache, page)?;
                        (
                            PairPages::Split { left, right },
                            PairEdit::Redistributed {
                                left: pair.left,
                                separator: Separator::New(separator),
                            },
                        )
                    }
                };
                self.rewrite_pair(
                    parent,
                    pair.left,
                    kind,
                    pages,
                    |this, page, cells, prev, next| {
                        let image = this.build_leaf_page(cells, prev, next)?;
                        this.page_cache.fetch_page(page)?.replace_body(this.txn_id, &image)
                    },
                )?;
                Ok(Some(edit))
            }
            PageKind::RawInterior => {
                let load = |index: usize| -> StorageResult<_> {
                    let (left, right) = sibling_ids(parent, index)?;
                    let mut left = self.read_children(left)?;
                    let right = self.read_children(right)?;
                    left.separated.push(SeparatedChild {
                        page: left.rightmost,
                        separator: parent.separated[index].separator.clone(),
                    });
                    left.separated.extend(right.separated);
                    left.rightmost = right.rightmost;
                    Ok(Pair { left: index, items: left })
                };
                let Some((pair, balance)) = choose_pair(
                    left.map(load).transpose()?,
                    right.map(load).transpose()?,
                    |children: &Children| {
                        Self::choose_interior_rebalance_split(&children.separated)
                    },
                    |children| Self::interior_children_fit(&children.separated),
                    |children| Self::choose_interior_fitting_split(&children.separated),
                ) else {
                    return Ok(None);
                };
                overflow.capture(&pair.items.separated);
                let (pages, edit) = match balance {
                    Balance::Merge => {
                        let span = pair.items.view();
                        overflow.keep(span);
                        (PairPages::Merge(span), PairEdit::Merged { left: pair.left })
                    }
                    Balance::Redistribute(at) => {
                        let (page, _) = sibling_ids(parent, pair.left)?;
                        let (left, separator, right) = pair.items.partition(at, page)?;
                        overflow.keep(left);
                        overflow.keep(right);
                        (
                            PairPages::Split { left, right },
                            PairEdit::Redistributed {
                                left: pair.left,
                                separator: separator.clone(),
                            },
                        )
                    }
                };
                self.rewrite_pair(parent, pair.left, kind, pages, Self::rewrite_interior_page)?;
                Ok(Some(edit))
            }
        }
    }

    fn rewrite_pair<T>(
        &self,
        parent: &Children,
        index: usize,
        kind: PageKind,
        images: PairPages<T>,
        write: impl Fn(&Self, PageId, T, Option<PageId>, Option<PageId>) -> StorageResult<()>,
    ) -> StorageResult<()> {
        let (left_id, right_id) = sibling_ids(parent, index)?;
        let (prev, left_next) = self.links(left_id, kind)?;
        let (right_prev, next) = self.links(right_id, kind)?;
        if left_next != Some(right_id) || right_prev != Some(left_id) {
            return Err(cell_corruption(left_id, CorruptionKind::InvalidPageGraph));
        }

        match images {
            PairPages::Merge(image) => {
                write(self, left_id, image, prev, next)?;
                if let Some(next) = next {
                    self.set_previous(next, kind, Some(left_id))?;
                }
            }
            PairPages::Split { left, right } => {
                write(self, left_id, left, prev, Some(right_id))?;
                write(self, right_id, right, Some(left_id), next)?;
            }
        }
        Ok(())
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

fn sibling_ids(children: &Children, left: usize) -> StorageResult<(PageId, PageId)> {
    children
        .child(left)
        .zip(children.child(left + 1))
        .ok_or_else(|| cell_corruption(children.rightmost, CorruptionKind::InvalidPageGraph))
}

fn choose_pair<T>(
    left: Option<Pair<T>>,
    right: Option<Pair<T>>,
    occupy: impl Fn(&T) -> Option<usize>,
    fits: impl Fn(&T) -> bool,
    divide: impl Fn(&T) -> Option<usize>,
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
