//! Fit and occupancy rules shared by splits and sibling redistribution.

use std::cmp::Reverse;

use super::{ChildEntry, LeafSplitCell, PageKind, TreeWriter, page};

#[derive(Clone, Copy)]
enum Policy {
    Grow,
    Redistribute,
    Fit,
}

fn node_capacity(kind: PageKind) -> usize {
    page::format::USABLE_SPACE_END - kind.header_size()
}

fn fits(kind: PageKind, slots: usize, payload: usize) -> bool {
    slots * page::format::SLOT_ENTRY_SIZE + payload <= node_capacity(kind)
}

fn split(
    kind: PageKind,
    policy: Policy,
    cells: impl ExactSizeIterator<Item = usize> + Clone,
) -> Option<usize> {
    let count = cells.len();
    let total = cells.clone().sum::<usize>();
    let interior = kind == PageKind::RawInterior;
    let slot_adjustment = usize::from(interior);
    let mut consumed = 0;
    cells
        .take(count.saturating_sub(1))
        .enumerate()
        .filter_map(|(index, bytes)| {
            consumed += bytes;
            let at = index + 1;
            // Each interior image stores its last child in the header.
            let left = consumed - if interior { bytes } else { 0 };
            let right = total - consumed;
            let slots = [at - slot_adjustment, count - at - slot_adjustment];
            let used = [left, right];
            if slots.into_iter().zip(used).any(|(slots, cells)| {
                let bytes = slots * page::format::SLOT_ENTRY_SIZE + cells;
                bytes > node_capacity(kind)
                    || (matches!(policy, Policy::Redistribute) && bytes * 2 < node_capacity(kind))
            }) {
                return None;
            }

            let imbalance = if interior { at.abs_diff(count - at) } else { left.abs_diff(right) };
            let tie = if matches!(policy, Policy::Grow) { left } else { 0 };
            Some(((imbalance, Reverse(tie)), at))
        })
        .min_by_key(|(score, _)| *score)
        .map(|(_, index)| index)
}

fn interior_weights(
    children: &[ChildEntry],
) -> Option<impl ExactSizeIterator<Item = usize> + Clone + '_> {
    let (_, separated) = children.split_last()?;
    if separated.iter().any(|child| child.max_key.is_none()) {
        return None;
    }
    Some(children.iter().enumerate().map(move |(index, child)| {
        if index == separated.len() {
            0
        } else {
            child.max_key.as_ref().map_or(0, super::Separator::encoded_size)
        }
    }))
}

impl TreeWriter {
    pub(super) fn leaf_cells_fit(cells: &[LeafSplitCell<'_>]) -> bool {
        fits(PageKind::RawLeaf, cells.len(), cells.iter().map(LeafSplitCell::encoded_size).sum())
    }

    pub(super) fn choose_leaf_growth_split(cells: &[LeafSplitCell<'_>]) -> Option<usize> {
        split(PageKind::RawLeaf, Policy::Grow, cells.iter().map(LeafSplitCell::encoded_size))
    }

    pub(super) fn choose_leaf_rebalance_split(cells: &[LeafSplitCell<'_>]) -> Option<usize> {
        split(
            PageKind::RawLeaf,
            Policy::Redistribute,
            cells.iter().map(LeafSplitCell::encoded_size),
        )
    }

    pub(super) fn choose_leaf_fitting_split(cells: &[LeafSplitCell<'_>]) -> Option<usize> {
        split(PageKind::RawLeaf, Policy::Fit, cells.iter().map(LeafSplitCell::encoded_size))
    }

    pub(super) fn interior_children_fit(children: &[ChildEntry]) -> bool {
        interior_weights(children)
            .is_some_and(|weights| fits(PageKind::RawInterior, children.len() - 1, weights.sum()))
    }

    pub(super) fn choose_interior_rebalance_split(children: &[ChildEntry]) -> Option<usize> {
        split(PageKind::RawInterior, Policy::Redistribute, interior_weights(children)?)
    }

    pub(super) fn choose_interior_fitting_split(children: &[ChildEntry]) -> Option<usize> {
        split(PageKind::RawInterior, Policy::Fit, interior_weights(children)?)
    }
}
