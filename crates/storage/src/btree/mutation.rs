use crate::TxnId;
use crate::engine::shared::Journal;
use crate::logical_undo::{Inverse, LogicalUndo};
use crate::page_cache::PageCache;
use crate::page_operation::{LeafOperation, LeafPayload};

use super::payload::cell_corruption;
use super::{
    CorruptionComponent, CorruptionError, CorruptionKind, LEAF_CELL_PREFIX_SIZE, Leaf,
    MAX_INLINE_OVERFLOW_PAYLOAD_BYTES, PageError, PageId, PathFrame, RawInterior, RawLeaf,
    SearchResult, StorageError, StorageResult, TreeWriter, Write, local_payload_len, overflow,
    page, payload_uses_overflow,
};

#[derive(Clone, Copy)]
enum Edit<'a> {
    Insert(&'a [u8]),
    Replace(&'a [u8]),
    Delete,
}

struct Deletion {
    leaf: PageId,
    path: Vec<PathFrame>,
    empty: bool,
    removed_maximum: bool,
}

impl TreeWriter {
    async fn mutate(&self, key: &[u8], edit: Edit<'_>) -> StorageResult<()> {
        self.mark_tree_mutated();
        self.logged_edit(self.txn_id, key, edit).await
    }

    async fn logged_edit(&self, txn_id: TxnId, key: &[u8], edit: Edit<'_>) -> StorageResult<()> {
        self.page_cache
            .shared()
            .journal()
            .await?
            .transactions
            .validate_transaction_write(txn_id)?;
        let root = self.root_page_id();
        let identity = self.root_recovery().await?;
        if !self
            .page_cache
            .shared()
            .journal()
            .await?
            .transactions
            .has_surviving_root(txn_id, identity.incarnation)?
        {
            return self.apply_physical_edit(key, edit).await;
        }

        let action = match edit {
            Edit::Insert(_) => Inverse::Delete,
            Edit::Replace(_) | Edit::Delete => {
                let record = self
                    .get(key, Some(identity.incarnation))
                    .await?
                    .ok_or(PageError::KeyNotFound)?;
                let value = Box::from(record.value());
                if matches!(edit, Edit::Delete) {
                    Inverse::Insert(value)
                } else {
                    Inverse::Replace(value)
                }
            }
        };
        if let Edit::Insert(value) | Edit::Replace(value) = edit {
            self.retain_leaf_split_if_needed(txn_id, key, value, matches!(edit, Edit::Replace(_)))
                .await?;
        }
        let boundary =
            self.page_cache.shared().journal().await?.transactions.begin_action(txn_id)?;
        let leaf_to_rebalance = match edit {
            Edit::Delete => self.delete_preserving_searchability(key).await?,
            _ => {
                self.apply_physical_edit(key, edit).await?;
                None
            }
        };
        self.complete_action(
            txn_id,
            boundary,
            Some(LogicalUndo { root, incarnation: identity.incarnation, key: key.into(), action }),
        )
        .await?;
        if let Some(leaf) = leaf_to_rebalance {
            self.retain_leaf_rebalance_if_needed(txn_id, leaf).await?;
        }
        Ok(())
    }

    async fn complete_action(
        &self,
        id: TxnId,
        boundary: crate::transaction_manager::ActionBoundary,
        inverse: Option<LogicalUndo>,
    ) -> StorageResult<()> {
        let Journal { transactions, log } = &mut self.page_cache.shared().journal().await?;
        transactions.complete_action(log, id, boundary, inverse)
    }

    async fn retain_leaf_split_if_needed(
        &self,
        txn_id: TxnId,
        key: &[u8],
        value: &[u8],
        replacing: bool,
    ) -> StorageResult<()> {
        let needed = self.leaf_cell_local_size(key, value)?;
        let (page_id, pin, path) = self.leaf_page_pin_path_for_key(key).await?;
        let found = self.search_leaf_slot(page_id, &pin, key).await?;
        {
            let guard = pin.read()?;
            let leaf = guard.open::<Leaf>()?;
            let space = leaf.total_reclaimable_space()?;
            let fits = match (replacing, found) {
                (true, SearchResult::Found(slot)) => needed <= space + leaf.cell_len(slot)?,
                (false, SearchResult::InsertAt(_)) => {
                    needed + page::format::SLOT_ENTRY_SIZE <= space
                }
                (true, SearchResult::InsertAt(_)) => return Err(PageError::KeyNotFound.into()),
                (false, SearchResult::Found(_)) => return Err(PageError::DuplicateKey.into()),
            };
            if fits {
                return Ok(());
            }
        }
        let boundary =
            self.page_cache.shared().journal().await?.transactions.begin_action(txn_id)?;
        let pending = Box::pin(self.split_existing_leaf(page_id, &pin)).await?;
        drop(pin);
        self.propagate_split(&path, pending).await?;
        self.complete_action(txn_id, boundary, None).await
    }

    async fn retain_leaf_rebalance_if_needed(
        &self,
        txn_id: TxnId,
        leaf: PageId,
    ) -> StorageResult<()> {
        if !self.leaf_page_underoccupied(leaf).await? {
            return Ok(());
        }
        let anchor = self
            .read_leaf_max_key(leaf)
            .await?
            .ok_or_else(|| Self::missing_child_max_key_error(leaf))?;
        let (found, path) = self.leaf_page_path_for_key(&anchor).await?;
        if found != leaf {
            return Err(Self::missing_child_max_key_error(leaf));
        }
        let boundary =
            self.page_cache.shared().journal().await?.transactions.begin_action(txn_id)?;
        self.repair_deleted_leaf(leaf, &path, false, false, true).await?;
        self.complete_action(txn_id, boundary, None).await
    }

    pub(crate) async fn apply_inverse(
        cache: PageCache,
        txn_id: TxnId,
        inverse: &LogicalUndo,
    ) -> StorageResult<()> {
        let cursor = Self::new(cache, inverse.root, txn_id)?;
        cursor.root_recovery().await?.require_incarnation(inverse.root, inverse.incarnation)?;
        match &inverse.action {
            Inverse::Delete => {
                cursor.delete_preserving_searchability(&inverse.key).await.map(|_| ())
            }
            Inverse::Insert(value) => cursor.insert_inner(&inverse.key, value).await,
            Inverse::Replace(value) => cursor.update_inner(&inverse.key, value).await,
        }
    }

    async fn apply_physical_edit(&self, key: &[u8], edit: Edit<'_>) -> StorageResult<()> {
        match edit {
            Edit::Insert(value) => self.insert_inner(key, value).await,
            Edit::Replace(value) => self.update_inner(key, value).await,
            Edit::Delete => self.delete_inner(key).await,
        }
    }

    fn checked_payload_len(&self, payload_len: usize) -> StorageResult<()> {
        if payload_len > u16::MAX as usize {
            return Err(PageError::CellTooLarge { len: payload_len, max: u16::MAX as usize }.into());
        }
        Ok(())
    }

    fn leaf_cell_local_size(&self, key: &[u8], value: &[u8]) -> StorageResult<usize> {
        let payload_len = key.len() + value.len();
        self.checked_payload_len(payload_len)?;
        Ok(LEAF_CELL_PREFIX_SIZE + local_payload_len(payload_len))
    }

    /// Builds the local leaf payload bytes and optional overflow chain for one key/value cell.
    async fn prepare_leaf_payload(
        &self,
        key: &[u8],
        value: &[u8],
    ) -> StorageResult<(Option<PageId>, [u8; MAX_INLINE_OVERFLOW_PAYLOAD_BYTES], usize)> {
        let payload_len = key.len() + value.len();
        self.checked_payload_len(payload_len)?;
        let mut inline_payload = [0; MAX_INLINE_OVERFLOW_PAYLOAD_BYTES];

        let first_overflow_page_id = if payload_uses_overflow(payload_len) {
            if key.len() >= MAX_INLINE_OVERFLOW_PAYLOAD_BYTES {
                inline_payload.copy_from_slice(&key[..MAX_INLINE_OVERFLOW_PAYLOAD_BYTES]);
                Some(
                    overflow::write_chain_from_slices(
                        &self.page_cache,
                        self.txn_id,
                        &key[MAX_INLINE_OVERFLOW_PAYLOAD_BYTES..],
                        value,
                    )
                    .await?
                    .ok_or_else(|| {
                        cell_corruption(self.root_page_id(), CorruptionKind::CellLengthOutOfBounds)
                    })?,
                )
            } else {
                inline_payload[..key.len()].copy_from_slice(key);
                let value_prefix_len = MAX_INLINE_OVERFLOW_PAYLOAD_BYTES - key.len();
                inline_payload[key.len()..MAX_INLINE_OVERFLOW_PAYLOAD_BYTES]
                    .copy_from_slice(&value[..value_prefix_len]);
                Some(
                    overflow::write_chain(
                        &self.page_cache,
                        self.txn_id,
                        &value[value_prefix_len..],
                    )
                    .await?
                    .ok_or_else(|| {
                        cell_corruption(self.root_page_id(), CorruptionKind::CellLengthOutOfBounds)
                    })?,
                )
            }
        } else {
            inline_payload[..key.len()].copy_from_slice(key);
            inline_payload[key.len()..payload_len].copy_from_slice(value);
            None
        };
        Ok((first_overflow_page_id, inline_payload, local_payload_len(payload_len)))
    }

    pub(super) async fn insert_leaf_payload_at(
        &self,
        leaf: &mut RawLeaf<Write<'_>>,
        slot_index: u16,
        key: &[u8],
        value: &[u8],
    ) -> StorageResult<u16> {
        let (first_overflow_page_id, inline_payload, inline_payload_len) =
            self.prepare_leaf_payload(key, value).await?;
        Ok(leaf.insert_payload_at(
            slot_index,
            key.len(),
            value.len(),
            first_overflow_page_id,
            &inline_payload[..inline_payload_len],
        )?)
    }

    async fn prepare_logged_leaf_payload(
        &self,
        key: &[u8],
        value: &[u8],
    ) -> StorageResult<LeafPayload> {
        let (overflow, inline, len) = self.prepare_leaf_payload(key, value).await?;
        Ok(LeafPayload::new(key.len(), value.len(), overflow, &inline[..len])?)
    }

    pub(super) async fn insert_separator(
        &self,
        interior: &mut RawInterior<Write<'_>>,
        left_child: PageId,
        separator: &super::Separator,
    ) -> StorageResult<()> {
        let (len, inline, overflow) = match separator {
            super::Separator::Stored { inline, len, overflow } => {
                (*len, inline.as_ref(), *overflow)
            }
            super::Separator::New(key) if payload_uses_overflow(key.len()) => {
                self.checked_payload_len(key.len())?;
                let (inline, tail) = key.split_at(MAX_INLINE_OVERFLOW_PAYLOAD_BYTES);
                let overflow = overflow::write_chain(&self.page_cache, self.txn_id, tail).await?;
                (key.len(), inline, overflow)
            }
            super::Separator::New(key) => (key.len(), key.as_slice(), None),
        };
        interior.insert_payload_at(interior.slot_count(), left_child, len, overflow, inline)?;
        Ok(())
    }

    pub(super) fn missing_child_max_key_error(page_id: PageId) -> StorageError {
        StorageError::Corruption(CorruptionError {
            component: CorruptionComponent::InteriorPage,
            page_id: Some(page_id),
            kind: CorruptionKind::CellLengthOutOfBounds,
        })
    }

    /// Inserts a new raw key/value record into the tree.
    pub async fn insert(&self, key: &[u8], value: &[u8]) -> StorageResult<()> {
        self.mutate(key, Edit::Insert(value)).await
    }

    async fn insert_inner(&self, key: &[u8], value: &[u8]) -> StorageResult<()> {
        let (leaf_page_id, leaf_pin_guard, tree_path) =
            self.leaf_page_pin_path_for_key(key).await?;
        let slot_index = match self.search_leaf_slot(leaf_page_id, &leaf_pin_guard, key).await? {
            SearchResult::Found(_) => return Err(PageError::DuplicateKey.into()),
            SearchResult::InsertAt(slot_index) => slot_index,
        };
        let has_capacity = {
            let guard = leaf_pin_guard.read()?;
            let leaf = guard.open::<Leaf>()?;
            let needed = self.leaf_cell_local_size(key, value)? + page::format::SLOT_ENTRY_SIZE;
            leaf.total_reclaimable_space()? >= needed
        };
        if has_capacity {
            let cell = self.prepare_logged_leaf_payload(key, value).await?;
            leaf_pin_guard
                .apply_leaf(self.txn_id, LeafOperation::Insert { slot: slot_index, cell })
                .await?;
            self.mark_tree_mutated();
            drop(leaf_pin_guard);
            return Ok(());
        }

        let pending = Box::pin(self.split_leaf_with_edit(
            leaf_page_id,
            &leaf_pin_guard,
            SearchResult::InsertAt(slot_index),
            key,
            value,
        ))
        .await?;
        drop(leaf_pin_guard);
        self.propagate_split(&tree_path, pending).await
    }

    /// Replaces the value stored for an existing `key`.
    pub async fn update(&self, key: &[u8], value: &[u8]) -> StorageResult<()> {
        self.mutate(key, Edit::Replace(value)).await
    }

    async fn update_inner(&self, key: &[u8], value: &[u8]) -> StorageResult<()> {
        let (leaf_page_id, leaf_pin_guard, tree_path) =
            self.leaf_page_pin_path_for_key(key).await?;
        let slot_index = match self.search_leaf_slot(leaf_page_id, &leaf_pin_guard, key).await? {
            SearchResult::Found(slot_index) => slot_index,
            SearchResult::InsertAt(_) => return Err(PageError::KeyNotFound.into()),
        };
        let has_capacity = {
            let leaf_read_guard = leaf_pin_guard.read()?;
            let page = leaf_read_guard.open::<Leaf>()?;
            let old_len = page.cell_len(slot_index)?;
            let needed = self.leaf_cell_local_size(key, value)?;
            page.total_reclaimable_space()? + old_len >= needed
        };

        if has_capacity {
            let old_overflow =
                leaf_pin_guard.read()?.open::<Leaf>()?.cell(slot_index)?.first_overflow_page_id;
            let cell = self.prepare_logged_leaf_payload(key, value).await?;
            leaf_pin_guard
                .apply_leaf(self.txn_id, LeafOperation::Replace { slot: slot_index, cell })
                .await?;
            drop(leaf_pin_guard);
            super::reclaim::reclaim_chains(
                &self.page_cache,
                self.txn_id,
                old_overflow.into_iter().collect(),
            )
            .await?;
            self.mark_tree_mutated();
            return Ok(());
        }

        let pending = Box::pin(self.split_leaf_with_edit(
            leaf_page_id,
            &leaf_pin_guard,
            SearchResult::Found(slot_index),
            key,
            value,
        ))
        .await?;
        drop(leaf_pin_guard);
        self.propagate_split(&tree_path, pending).await
    }

    /// Deletes the record identified by `key`.
    pub async fn delete(&self, key: &[u8]) -> StorageResult<()> {
        self.mutate(key, Edit::Delete).await
    }

    async fn delete_inner(&self, key: &[u8]) -> StorageResult<()> {
        let deleted = self.delete_row(key).await?;
        self.repair_deleted_leaf(
            deleted.leaf,
            &deleted.path,
            deleted.removed_maximum,
            deleted.empty,
            true,
        )
        .await
    }

    async fn delete_preserving_searchability(&self, key: &[u8]) -> StorageResult<Option<PageId>> {
        let Deletion { leaf, path, empty, removed_maximum } = self.delete_row(key).await?;
        self.repair_deleted_leaf(leaf, &path, removed_maximum, empty, empty).await?;
        Ok((!empty && !path.is_empty()).then_some(leaf))
    }

    async fn delete_row(&self, key: &[u8]) -> StorageResult<Deletion> {
        let (leaf_page_id, leaf_pin_guard, tree_path) =
            self.leaf_page_pin_path_for_key(key).await?;
        let slot_index = match self.search_leaf_slot(leaf_page_id, &leaf_pin_guard, key).await? {
            SearchResult::Found(slot_index) => slot_index,
            SearchResult::InsertAt(_) => return Err(PageError::KeyNotFound.into()),
        };
        let pin = leaf_pin_guard;
        let (old_overflow, empty, removed_maximum) = {
            let page = pin.read()?;
            let leaf = page.open::<Leaf>()?;
            (
                leaf.cell(slot_index)?.first_overflow_page_id,
                leaf.slot_count() == 1,
                slot_index + 1 == leaf.slot_count(),
            )
        };
        pin.apply_leaf(self.txn_id, LeafOperation::Delete { slot: slot_index }).await?;
        drop(pin);
        self.mark_tree_mutated();
        super::reclaim::reclaim_chains(
            &self.page_cache,
            self.txn_id,
            old_overflow.into_iter().collect(),
        )
        .await?;

        Ok(Deletion { leaf: leaf_page_id, path: tree_path, empty, removed_maximum })
    }
}
