//! Shared page cache. A pin keeps a frame resident while read guards borrow its
//! bytes. Edits append to WAL before installing bytes under the frame latch.

use std::{
    collections::{HashMap, TryReserveError},
    sync::TryLockError,
};

use crate::Lsn;
use std::sync::{
    Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard,
    atomic::{AtomicU64, Ordering},
};

use thiserror::Error;

use crate::error::{InternalError, InvariantViolation, StorageError, StorageResult};
use crate::log_manager::{LogManagerError, ZERO_LSN};
use crate::logical_undo::LogicalUndo;
use crate::page::{NodeMarker, Page, PageResult, Read};
use crate::page_operation::LeafOperation;
use crate::page_recovery::{PageInitKind, PageRecovery};
use crate::storage_runtime::StorageRuntime;
use crate::transaction_manager::{ActionBoundary, PageRestore, TransactionSavepoint, UndoStep};
use crate::{PAGE_SIZE, PageId, TxnId, types::PAGE_CONTENT_END};

#[derive(Debug, Error)]
pub enum PageCacheError {
    #[error("storage runtime error: {0}")]
    Storage(Box<StorageError>),
    #[error("no evictable frame available")]
    NoEvictableFrame,
    #[error("page {page_id} is pinned")]
    PinnedPage { page_id: PageId },
    #[error("page {page_id} cannot be borrowed immutably while a mutable borrow is active")]
    PageImmutableBorrowConflict { page_id: PageId },
    #[error("page {page_id} cannot be borrowed mutably while another borrow is active")]
    PageMutableBorrowConflict { page_id: PageId },
    #[error("invalid frame count: {frame_count}")]
    InvalidFrameCount { frame_count: usize },
    #[error("failed to allocate {frame_count} page cache frames: {source}")]
    FrameAllocationFailed { frame_count: usize, source: TryReserveError },
    #[error(
        "corrupt page table entry: page {page_id} maps to invalid frame {frame_id} (frame count: {frame_count})"
    )]
    CorruptPageTableEntry { page_id: PageId, frame_id: usize, frame_count: usize },
    #[error("page {page_id} pin count overflowed")]
    PinCountOverflow { page_id: PageId },
    #[error("synchronization lock poisoned: {lock}")]
    Poisoned { lock: &'static str },
}

pub type PageCacheResult<T> = Result<T, PageCacheError>;

fn runtime_error(error: StorageError) -> PageCacheError {
    PageCacheError::Storage(Box::new(error))
}

fn mutation_txn(txn_id: Option<TxnId>) -> StorageResult<TxnId> {
    txn_id.ok_or(StorageError::Internal(InternalError::InvariantViolation(
        InvariantViolation::NoActiveTransaction,
    )))
}

fn try_read_page_data(
    data: &RwLock<FrameData>,
    page_id: PageId,
) -> PageCacheResult<RwLockReadGuard<'_, FrameData>> {
    match data.try_read() {
        Ok(page) => Ok(page),
        Err(TryLockError::WouldBlock) => {
            Err(PageCacheError::PageImmutableBorrowConflict { page_id })
        }
        Err(TryLockError::Poisoned(_poisoned)) => {
            Err(PageCacheError::Poisoned { lock: "page data" })
        }
    }
}

fn try_write_page_data(
    data: &RwLock<FrameData>,
    page_id: PageId,
) -> PageCacheResult<RwLockWriteGuard<'_, FrameData>> {
    match data.try_write() {
        Ok(page) => Ok(page),
        Err(TryLockError::WouldBlock) => Err(PageCacheError::PageMutableBorrowConflict { page_id }),
        Err(TryLockError::Poisoned(_poisoned)) => {
            Err(PageCacheError::Poisoned { lock: "page data" })
        }
    }
}

type FrameId = usize;

#[derive(Clone, Copy)]
enum DirtyState {
    Clean,
    Dirty { first_lsn: Lsn },
}

struct FrameData {
    bytes: [u8; PAGE_SIZE],
    state: DirtyState,
}

impl FrameData {
    fn install(&mut self, lsn: Lsn, mut bytes: [u8; PAGE_SIZE]) {
        PageRecovery::stamp_lsn(&mut bytes, lsn);
        self.bytes = bytes;
        let first_lsn = match self.state {
            DirtyState::Clean => lsn,
            DirtyState::Dirty { first_lsn } => first_lsn.min(lsn),
        };
        self.state = DirtyState::Dirty { first_lsn };
    }
}

struct Resident {
    page: PageId,
    pins: u32,
    referenced: bool,
}

struct CacheMeta {
    page_table: HashMap<PageId, FrameId>,
    slots: Vec<Option<Resident>>,
    hand: FrameId,
    tree_mutation_epochs: HashMap<PageId, Arc<AtomicU64>>,
}

impl CacheMeta {
    fn resident(&mut self, frame: FrameId) -> Option<&mut Resident> {
        self.slots[frame].as_mut()
    }

    fn select_victim(&mut self) -> Option<FrameId> {
        for _ in 0..self.slots.len().saturating_mul(2) {
            let frame = self.hand;
            self.hand = (self.hand + 1) % self.slots.len();
            match self.resident(frame) {
                Some(resident) if resident.pins != 0 => {}
                Some(resident) if resident.referenced => resident.referenced = false,
                _ => return Some(frame),
            }
        }
        None
    }
}

struct PageCacheInner {
    runtime: Arc<StorageRuntime>,
    meta: Mutex<CacheMeta>,
    frames: Vec<RwLock<FrameData>>,
    rollback_epoch: AtomicU64,
}

impl PageCacheInner {
    fn lock_meta(&self) -> PageCacheResult<MutexGuard<'_, CacheMeta>> {
        self.meta
            .lock()
            .map_err(|_poisoned| PageCacheError::Poisoned { lock: "page cache metadata" })
    }
}

/// Thread-safe shared handle to the page cache.
///
/// Cloning the handle shares the same cache state through [`Arc`]. The handle
/// itself does not represent a pin or a page borrow; it only provides access to
/// cache operations. Use [`PinGuard`] to keep pages resident and use
/// [`PageReadGuard`] for temporary access to the page bytes.
pub struct PageCache {
    inner: Arc<PageCacheInner>,
}

impl Clone for PageCache {
    fn clone(&self) -> Self {
        Self { inner: Arc::clone(&self.inner) }
    }
}

impl PageCache {
    /// Creates a new page cache with a fixed number of preallocated frames.
    ///
    /// Returns an error when `frame_count` is zero.
    pub(crate) fn new(runtime: Arc<StorageRuntime>, frame_count: usize) -> PageCacheResult<Self> {
        if frame_count == 0 {
            return Err(PageCacheError::InvalidFrameCount { frame_count });
        }

        let allocation_error =
            |source| PageCacheError::FrameAllocationFailed { frame_count, source };
        let mut frames = Vec::new();
        frames.try_reserve_exact(frame_count).map_err(allocation_error)?;
        frames.resize_with(frame_count, || {
            RwLock::new(FrameData { bytes: [0; PAGE_SIZE], state: DirtyState::Clean })
        });
        let mut slots = Vec::new();
        slots.try_reserve_exact(frame_count).map_err(allocation_error)?;
        slots.resize_with(frame_count, || None);

        Ok(Self {
            inner: Arc::new(PageCacheInner {
                runtime,
                meta: Mutex::new(CacheMeta {
                    page_table: HashMap::new(),
                    slots,
                    hand: 0,
                    tree_mutation_epochs: HashMap::new(),
                }),
                frames,
                rollback_epoch: AtomicU64::new(0),
            }),
        })
    }

    /// Run a raw mutation in an implicit physical transaction. An uncertain
    /// completion is not safe to retry as a fresh operation; reopen instead.
    pub(crate) fn autocommit<T>(
        &self,
        operation: impl FnOnce(TxnId) -> StorageResult<T>,
    ) -> StorageResult<T> {
        let txn_id = self.inner.runtime.begin_transaction()?;
        let result = operation(txn_id).and_then(|value| {
            self.inner.runtime.validate_transaction_write(txn_id)?;
            Ok(value)
        });
        match result {
            Ok(value) => {
                self.inner.runtime.commit_transaction(txn_id)?;
                Ok(value)
            }
            Err(error) => {
                self.rollback_transaction(txn_id)?;
                Err(error)
            }
        }
    }

    pub(crate) fn rollback_transaction(&self, txn_id: TxnId) -> StorageResult<()> {
        let runtime = &self.inner.runtime;
        runtime.start_abort(txn_id)?;
        while self.undo_one(txn_id, None)? {}
        runtime.finish_rollback(txn_id)
    }

    pub(crate) fn rollback_to_savepoint(
        &self,
        savepoint: TransactionSavepoint,
    ) -> StorageResult<()> {
        let txn_id = savepoint.txn_id;
        while self.undo_one(txn_id, Some(savepoint))? {}
        self.inner.runtime.flush_transaction_wal(txn_id).inspect_err(|_| {
            let _ = self.inner.runtime.record_transaction_failure(txn_id);
        })
    }

    pub(crate) fn undo_restart_losers(&self) -> StorageResult<()> {
        let runtime = &self.inner.runtime;
        let mut losers = runtime.loser_heads()?;
        while let Some((_, txn_id)) = losers.pop() {
            if self.undo_one(txn_id, None)? {
                losers.push((runtime.undo_head(txn_id)?, txn_id));
            } else {
                runtime.finish_rollback(txn_id)?;
            }
        }
        Ok(())
    }

    pub(crate) fn rollback_epoch(&self) -> u64 {
        self.inner.rollback_epoch.load(Ordering::Acquire)
    }

    fn undo_one(
        &self,
        txn_id: TxnId,
        savepoint: Option<TransactionSavepoint>,
    ) -> StorageResult<bool> {
        let runtime = &self.inner.runtime;
        let result = (|| {
            self.inner.rollback_epoch.fetch_add(1, Ordering::AcqRel);
            match runtime.prepare_undo(txn_id, savepoint)? {
                UndoStep::Done => return Ok(false),
                UndoStep::Allocation => {}
                UndoStep::Page(restore) => {
                    self.restore_rollback_page(&restore)?;
                    runtime.finish_page_undo(txn_id)?;
                }
                UndoStep::Logical { inverse, boundary } => {
                    let result =
                        crate::btree::TreeCursor::apply_inverse(self.clone(), txn_id, &inverse)
                            .and_then(|()| runtime.validate_transaction_write(txn_id));
                    runtime.finish_logical_undo(txn_id, boundary, result.is_ok())?;
                    result?;
                }
            }
            Ok(true)
        })();
        result.inspect_err(|_| {
            let _ = runtime.record_transaction_failure(txn_id);
        })
    }

    pub(crate) fn can_retain_structure(
        &self,
        txn_id: TxnId,
        incarnation: Lsn,
    ) -> StorageResult<bool> {
        self.inner.runtime.has_surviving_root(txn_id, incarnation)
    }

    pub(crate) fn begin_action(&self, txn_id: TxnId) -> StorageResult<ActionBoundary> {
        self.inner.runtime.begin_action(txn_id)
    }

    pub(crate) fn complete_action(
        &self,
        txn_id: TxnId,
        boundary: ActionBoundary,
        inverse: Option<LogicalUndo>,
    ) -> StorageResult<()> {
        self.inner.runtime.complete_action(txn_id, boundary, inverse)
    }

    /// Returns the mutation epoch shared by cursors over one B+-tree root.
    pub(crate) fn tree_mutation_epoch(
        &self,
        root_page_id: PageId,
    ) -> PageCacheResult<Arc<AtomicU64>> {
        let mut meta = self.inner.lock_meta()?;
        Ok(Arc::clone(
            meta.tree_mutation_epochs
                .entry(root_page_id)
                .or_insert_with(|| Arc::new(AtomicU64::new(0))),
        ))
    }

    /// Fetches an existing page into the cache and returns a pin guard.
    ///
    /// Cache hits update replacement state and increment pin count.
    /// Cache misses use CLOCK replacement and may evict a dirty page.
    pub(crate) fn fetch_page(&self, page_id: PageId) -> PageCacheResult<PinGuard> {
        self.fetch_page_impl(page_id, false)
    }

    fn fetch_page_impl(&self, page_id: PageId, restoring: bool) -> PageCacheResult<PinGuard> {
        let mut meta = self.inner.lock_meta()?;
        if !restoring && !self.inner.runtime.page_is_live(page_id).map_err(runtime_error)? {
            return Err(runtime_error(
                crate::disk_manager::DiskManagerError::InvalidPageId { page_id }.into(),
            ));
        }
        if let Some(frame_id) = Self::resident_frame_id(&meta, page_id)? {
            let invalid = corrupt_mapping(&meta, page_id, frame_id);
            let resident = meta.resident(frame_id).ok_or(invalid)?;
            resident.pins =
                resident.pins.checked_add(1).ok_or(PageCacheError::PinCountOverflow { page_id })?;
            resident.referenced = true;
            return Ok(PinGuard::new(Arc::clone(&self.inner), frame_id, page_id));
        }

        let frame_id = meta.select_victim().ok_or(PageCacheError::NoEvictableFrame)?;
        self.replace_frame(&mut meta, frame_id, page_id, None)?;
        Ok(PinGuard::new(Arc::clone(&self.inner), frame_id, page_id))
    }

    pub(crate) fn validate_transaction_write(&self, txn_id: Option<TxnId>) -> StorageResult<()> {
        self.inner.runtime.validate_transaction_write(mutation_txn(txn_id)?)
    }

    /// Allocates a new on-disk page and returns it pinned in the cache.
    ///
    /// A victim frame is selected before allocation so a full pinned cache
    /// returns `NoEvictableFrame` without growing the file.
    pub(crate) fn new_page(
        &self,
        txn_id: Option<TxnId>,
        kind: PageInitKind,
    ) -> PageCacheResult<(PageId, PinGuard)> {
        let mut meta = self.inner.lock_meta()?;
        let frame_id = meta.select_victim().ok_or(PageCacheError::NoEvictableFrame)?;
        let txn_id = mutation_txn(txn_id).map_err(runtime_error)?;
        let (page_id, init_lsn) =
            self.inner.runtime.new_page(txn_id, kind).map_err(runtime_error)?;
        // A recycled page can still be cached. Reuse its frame rather than
        // creating a second mapping that could later overwrite its new owner.
        let frame_id = Self::resident_frame_id(&meta, page_id)?.unwrap_or(frame_id);
        if meta.slots[frame_id].as_ref().is_some_and(|resident| resident.pins != 0) {
            return Err(PageCacheError::PinnedPage { page_id });
        }
        self.replace_frame(&mut meta, frame_id, page_id, Some((kind, init_lsn)))?;
        Ok((page_id, PinGuard::new(Arc::clone(&self.inner), frame_id, page_id)))
    }

    pub(crate) fn dealloc_page(
        &self,
        txn_id: Option<TxnId>,
        page_id: PageId,
    ) -> PageCacheResult<()> {
        let meta = self.inner.lock_meta()?;
        if let Some(frame_id) = Self::resident_frame_id(&meta, page_id)?
            && meta.slots[frame_id].as_ref().is_some_and(|resident| resident.pins != 0)
        {
            return Err(PageCacheError::PinnedPage { page_id });
        }
        let txn_id = mutation_txn(txn_id).map_err(runtime_error)?;
        self.inner.runtime.dealloc_page(txn_id, page_id).map_err(runtime_error)
    }

    pub(crate) fn flush_all(&self) -> PageCacheResult<()> {
        let meta = self.inner.lock_meta()?;
        for (frame, resident) in meta.slots.iter().enumerate() {
            let Some(resident) = resident else { continue };
            if resident.pins == 0 {
                self.flush_frame(frame, resident.page)?;
            } else if self.pinned_dependency(frame, resident.page)?.is_some() {
                return Err(PageCacheError::PinnedPage { page_id: resident.page });
            }
        }
        Ok(())
    }

    /// Keep the first WAL dependency of each pinned dirty frame. A latched
    /// writer can be between inspection and installation, so retain the current
    /// history conservatively if the frame cannot be inspected.
    pub(crate) fn flush_checkpoint(&self) -> PageCacheResult<Option<Lsn>> {
        let mut oldest = None;
        for frame in 0..self.inner.frames.len() {
            let meta = self.inner.lock_meta()?;
            let Some(resident) = &meta.slots[frame] else { continue };
            if resident.pins == 0 {
                self.flush_frame(frame, resident.page)?;
            } else if let Some(lsn) = self.pinned_dependency(frame, resident.page)? {
                oldest = Some(oldest.map_or(lsn, |previous: Lsn| previous.min(lsn)));
            }
        }
        Ok(oldest)
    }

    fn pinned_dependency(&self, frame: FrameId, page_id: PageId) -> PageCacheResult<Option<Lsn>> {
        match try_read_page_data(&self.inner.frames[frame], page_id) {
            Ok(data) => match data.state {
                DirtyState::Clean => Ok(None),
                DirtyState::Dirty { first_lsn } => Ok(Some(first_lsn)),
            },
            Err(PageCacheError::PageImmutableBorrowConflict { .. }) => Ok(Some(ZERO_LSN)),
            Err(error) => Err(error),
        }
    }

    fn resident_frame_id(meta: &CacheMeta, page_id: PageId) -> PageCacheResult<Option<FrameId>> {
        let Some(&frame) = meta.page_table.get(&page_id) else { return Ok(None) };
        if meta.slots.get(frame).and_then(Option::as_ref).is_none_or(|slot| slot.page != page_id) {
            return Err(corrupt_mapping(meta, page_id, frame));
        }
        Ok(Some(frame))
    }

    fn replace_frame(
        &self,
        meta: &mut CacheMeta,
        frame: FrameId,
        page_id: PageId,
        init: Option<(PageInitKind, Lsn)>,
    ) -> PageCacheResult<()> {
        let old_page = meta.slots[frame].as_ref().map(|slot| {
            debug_assert_eq!(slot.pins, 0);
            slot.page
        });
        if let Some(old_page) = old_page {
            self.flush_frame(frame, old_page)?;
        }

        let (bytes, state) = if let Some((kind, lsn)) = init {
            (kind.image(lsn), DirtyState::Dirty { first_lsn: lsn })
        } else {
            let mut bytes = [0; PAGE_SIZE];
            self.inner.runtime.read_page(page_id, &mut bytes).map_err(runtime_error)?;
            (bytes, DirtyState::Clean)
        };

        *try_write_page_data(&self.inner.frames[frame], page_id)? = FrameData { bytes, state };
        if let Some(old_page) = old_page {
            meta.page_table.remove(&old_page);
        }
        meta.page_table.insert(page_id, frame);
        meta.slots[frame] = Some(Resident { page: page_id, pins: 1, referenced: true });
        Ok(())
    }

    fn flush_frame(&self, frame: FrameId, page_id: PageId) -> PageCacheResult<()> {
        let mut data = try_write_page_data(&self.inner.frames[frame], page_id)?;
        if let DirtyState::Dirty { .. } = data.state {
            let runtime = &self.inner.runtime;
            runtime
                .flush_wal_through(PageRecovery::read(&data.bytes).lsn)
                .map_err(runtime_error)?;
            runtime.write_page(page_id, &data.bytes).map_err(runtime_error)?;
            data.state = DirtyState::Clean;
        }
        Ok(())
    }

    fn restore_rollback_page(&self, restore: &PageRestore) -> PageCacheResult<()> {
        let pin = self.fetch_page_impl(restore.page_id, true)?;
        let mut data = try_write_page_data(&self.inner.frames[pin.frame_id], restore.page_id)?;
        let current = PageRecovery::read(&data.bytes);
        current.require_incarnation(restore.page_id, restore.incarnation).map_err(runtime_error)?;
        debug_assert!(current.lsn < restore.wal_flush_lsn);
        let mut restored = data.bytes;
        restore
            .patch
            .apply(&mut restored)
            .map_err(|error| runtime_error(LogManagerError::from(error).into()))?;
        data.install(restore.wal_flush_lsn, restored);
        Ok(())
    }
}

fn corrupt_mapping(meta: &CacheMeta, page_id: PageId, frame_id: FrameId) -> PageCacheError {
    PageCacheError::CorruptPageTableEntry { page_id, frame_id, frame_count: meta.slots.len() }
}

/// Residency guard for a pinned page.
///
/// Holding a `PinGuard` increments the frame pin count and guarantees that the
/// underlying frame cannot be selected for eviction. A pin does not itself
/// expose the page bytes. Call [`PinGuard::read`] to borrow them temporarily.
///
/// Dropping the guard decrements the frame pin count.
pub struct PinGuard {
    page_cache: Arc<PageCacheInner>,
    frame_id: FrameId,
    page_id: PageId,
}

impl PinGuard {
    /// Creates a new pin guard for a specific frame.
    fn new(page_cache: Arc<PageCacheInner>, frame_id: FrameId, page_id: PageId) -> Self {
        Self { page_cache, frame_id, page_id }
    }

    /// Returns the page ID associated with this pin.
    /// Borrows the pinned page immutably.
    ///
    /// Multiple read guards may coexist for the same page, but immutable access
    /// fails while a write guard is active.
    pub(crate) fn read(&self) -> PageCacheResult<PageReadGuard<'_>> {
        let frame = &self.page_cache.frames[self.frame_id];
        let page = try_read_page_data(frame, self.page_id)?;
        Ok(PageReadGuard { page })
    }

    pub(crate) fn apply_leaf(
        &self,
        txn_id: Option<TxnId>,
        operation: LeafOperation,
    ) -> StorageResult<()> {
        self.edit(txn_id, |after| {
            operation.apply(after)?;
            Ok(Some(operation))
        })
    }

    pub(crate) fn replace_body(
        &self,
        txn_id: Option<TxnId>,
        image: &[u8; PAGE_SIZE],
    ) -> StorageResult<()> {
        self.edit_body(txn_id, |after| {
            after[..PAGE_CONTENT_END].copy_from_slice(&image[..PAGE_CONTENT_END]);
            Ok(())
        })
    }

    /// Edit scratch bytes while the destination is latched. The closure must
    /// operate only on those bytes.
    pub(crate) fn edit_body(
        &self,
        txn_id: Option<TxnId>,
        edit: impl FnOnce(&mut [u8; PAGE_SIZE]) -> StorageResult<()>,
    ) -> StorageResult<()> {
        self.edit(txn_id, |after| {
            edit(after)?;
            Ok(None)
        })
    }

    fn edit(
        &self,
        txn_id: Option<TxnId>,
        edit: impl FnOnce(&mut [u8; PAGE_SIZE]) -> StorageResult<Option<LeafOperation>>,
    ) -> StorageResult<()> {
        let txn_id = mutation_txn(txn_id)?;
        let runtime = &self.page_cache.runtime;
        runtime.validate_transaction_write(txn_id)?;
        let frame = &self.page_cache.frames[self.frame_id];
        let mut page = try_write_page_data(frame, self.page_id)?;
        let before = page.bytes;
        let mut after = before;
        let leaf_redo = edit(&mut after)?;
        if after[..PAGE_CONTENT_END] == before[..PAGE_CONTENT_END] {
            return Ok(());
        }
        after[PAGE_CONTENT_END..].copy_from_slice(&before[PAGE_CONTENT_END..]);
        runtime.record_page_update(txn_id, self.page_id, &before, after, leaf_redo, |lsn, after| {
            page.install(lsn, after)
        })
    }
}

impl Drop for PinGuard {
    /// Decrements the frame pin count when the guard leaves scope.
    fn drop(&mut self) {
        // A poisoned cache is permanently fail-closed. Retaining this pin is
        // safer than mutating cache state whose invariants may no longer hold.
        let Ok(mut meta) = self.page_cache.lock_meta() else { return };
        let Some(resident) = meta.resident(self.frame_id) else {
            debug_assert!(false, "pinned frame is vacant");
            return;
        };
        debug_assert_eq!(resident.page, self.page_id);
        debug_assert!(resident.pins > 0, "pin count underflow");
        resident.pins = resident.pins.saturating_sub(1);
    }
}

/// Immutable page-byte borrow for a pinned frame.
///
/// `PageReadGuard` owns the active immutable borrow of the page bytes. It does
/// not affect eviction on its own; the associated [`PinGuard`] must remain alive
/// for the page to stay resident. Use this guard for raw byte inspection or to
/// construct typed read-only page views.
pub struct PageReadGuard<'a> {
    page: RwLockReadGuard<'a, FrameData>,
}

impl PageReadGuard<'_> {
    /// Returns the pinned page bytes.
    pub(crate) fn page(&self) -> &[u8; PAGE_SIZE] {
        &self.page.bytes
    }

    /// Opens a typed immutable view over the page bytes.
    pub(crate) fn open<N>(&self) -> PageResult<Page<Read<'_>, N>>
    where
        N: NodeMarker,
    {
        Page::<Read<'_>, N>::open(self.page())
    }
}
