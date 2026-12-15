//! Shared page cache. A pin keeps a frame resident while read guards borrow its
//! bytes. Edits append to WAL before installing bytes under the frame latch.

use std::{collections::HashMap, sync::TryLockError};

use crate::Lsn;
use std::sync::{
    Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard,
    atomic::{AtomicU64, Ordering},
};

use crate::disk_format::PAGE_CONTENT_END;
use crate::engine::shared::{Journal, Shared, lock};
use crate::error::{
    InternalError, InvalidArgumentError, InvariantViolation, LimitExceededError, StorageError,
    StorageResult,
};
use crate::log_manager::{LogManagerError, ZERO_LSN};
use crate::page::{NodeMarker, Page, PageResult, Read};
use crate::page_operation::LeafOperation;
use crate::page_recovery::{PageInitKind, PageRecovery};
use crate::transaction_manager::PageRestore;
use crate::{PAGE_SIZE, PageId, TxnId};

fn invariant(violation: InvariantViolation) -> StorageError {
    StorageError::Internal(InternalError::InvariantViolation(violation))
}

fn data_poisoned() -> StorageError {
    StorageError::Internal(InternalError::SynchronizationPoisoned { lock: "page data" })
}

fn try_read_page_data(
    data: &RwLock<FrameData>,
    page_id: PageId,
) -> StorageResult<RwLockReadGuard<'_, FrameData>> {
    match data.try_read() {
        Ok(page) => Ok(page),
        Err(TryLockError::WouldBlock) => {
            Err(invariant(InvariantViolation::PageBorrowConflict { page_id }))
        }
        Err(TryLockError::Poisoned(_poisoned)) => Err(data_poisoned()),
    }
}

fn try_write_page_data(
    data: &RwLock<FrameData>,
    page_id: PageId,
) -> StorageResult<RwLockWriteGuard<'_, FrameData>> {
    match data.try_write() {
        Ok(page) => Ok(page),
        Err(TryLockError::WouldBlock) => {
            Err(invariant(InvariantViolation::PageBorrowConflict { page_id }))
        }
        Err(TryLockError::Poisoned(_poisoned)) => Err(data_poisoned()),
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

#[cfg(feature = "simulation")]
type InstallPause = (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>);

struct PageCacheInner {
    shared: Arc<Shared>,
    meta: Mutex<CacheMeta>,
    frames: Vec<RwLock<FrameData>>,
    rollback_epoch: AtomicU64,
    #[cfg(feature = "simulation")]
    separator_growth: AtomicU64,
    #[cfg(feature = "simulation")]
    fetches: AtomicU64,
    #[cfg(feature = "simulation")]
    install_pause: Mutex<Option<InstallPause>>,
}

impl PageCacheInner {
    #[cfg(feature = "simulation")]
    fn pause_install(&self) {
        let pause = self.install_pause.lock().ok().and_then(|mut slot| slot.take());
        if let Some((reached, resume)) = pause {
            let _ = reached.send(());
            let _ = resume.recv_timeout(std::time::Duration::from_secs(5));
        }
    }

    fn lock_meta(&self) -> StorageResult<MutexGuard<'_, CacheMeta>> {
        lock(&self.meta, "page cache metadata")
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
    pub(crate) fn new(shared: Arc<Shared>, frame_count: usize) -> StorageResult<Self> {
        if frame_count == 0 {
            return Err(invariant(InvariantViolation::InvalidFrameCount { frame_count }));
        }

        let allocation_error =
            |source| StorageError::Internal(InternalError::AllocationFailed(source));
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
                shared,
                meta: Mutex::new(CacheMeta {
                    page_table: HashMap::new(),
                    slots,
                    hand: 0,
                    tree_mutation_epochs: HashMap::new(),
                }),
                frames,
                rollback_epoch: AtomicU64::new(0),
                #[cfg(feature = "simulation")]
                separator_growth: AtomicU64::new(0),
                #[cfg(feature = "simulation")]
                fetches: AtomicU64::new(0),
                #[cfg(feature = "simulation")]
                install_pause: Mutex::new(None),
            }),
        })
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn pause_next_install(&self, pause: InstallPause) -> StorageResult<()> {
        *lock(&self.inner.install_pause, "simulator install pause")? = Some(pause);
        Ok(())
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn note_separator_growth(&self) {
        self.inner.separator_growth.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn simulation_page_visits(&self) -> (u64, u64) {
        (
            self.inner.fetches.load(Ordering::Relaxed),
            self.inner.separator_growth.load(Ordering::Relaxed),
        )
    }

    pub(crate) fn rollback_epoch(&self) -> u64 {
        self.inner.rollback_epoch.load(Ordering::Acquire)
    }

    pub(crate) fn invalidate_scans_for_rollback(&self) {
        self.inner.rollback_epoch.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn shared(&self) -> &Arc<Shared> {
        &self.inner.shared
    }

    /// Returns the mutation epoch shared by cursors over one B+-tree root.
    pub(crate) fn tree_mutation_epoch(
        &self,
        root_page_id: PageId,
    ) -> StorageResult<Arc<AtomicU64>> {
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
    pub(crate) fn fetch_page(&self, page_id: PageId) -> StorageResult<PinGuard> {
        self.fetch_page_impl(page_id, false)
    }

    fn fetch_page_impl(&self, page_id: PageId, restoring: bool) -> StorageResult<PinGuard> {
        #[cfg(feature = "simulation")]
        self.inner.fetches.fetch_add(1, Ordering::Relaxed);
        let mut meta = self.inner.lock_meta()?;
        if !restoring && !self.inner.shared.page_is_live(page_id)? {
            return Err(StorageError::InvalidArgument(InvalidArgumentError::InvalidPageId {
                page_id,
            }));
        }
        if let Some(frame_id) = Self::resident_frame_id(&meta, page_id)? {
            let invalid = corrupt_mapping(&meta, page_id, frame_id);
            let resident = meta.resident(frame_id).ok_or(invalid)?;
            resident.pins = resident
                .pins
                .checked_add(1)
                .ok_or(invariant(InvariantViolation::PagePinCountOverflow { page_id }))?;
            resident.referenced = true;
            return Ok(PinGuard::new(Arc::clone(&self.inner), frame_id, page_id));
        }

        let frame_id = meta
            .select_victim()
            .ok_or(StorageError::LimitExceeded(LimitExceededError::CacheCapacityExhausted))?;
        self.replace_frame(&mut meta, frame_id, page_id, None)?;
        Ok(PinGuard::new(Arc::clone(&self.inner), frame_id, page_id))
    }

    /// Allocates a new on-disk page and returns it pinned in the cache.
    ///
    /// A victim frame is selected before allocation so a full pinned cache
    /// returns `NoEvictableFrame` without growing the file.
    pub(crate) fn new_page(
        &self,
        txn_id: TxnId,
        kind: PageInitKind,
    ) -> StorageResult<(PageId, PinGuard)> {
        let mut meta = self.inner.lock_meta()?;
        let frame_id = meta
            .select_victim()
            .ok_or(StorageError::LimitExceeded(LimitExceededError::CacheCapacityExhausted))?;
        let (page_id, init_lsn) = self.inner.shared.new_page(txn_id, kind)?;
        // A recycled page can still be cached. Reuse its frame rather than
        // creating a second mapping that could later overwrite its new owner.
        let frame_id = Self::resident_frame_id(&meta, page_id)?.unwrap_or(frame_id);
        if meta.slots[frame_id].as_ref().is_some_and(|resident| resident.pins != 0) {
            return Err(invariant(InvariantViolation::PinnedPageDuringFlush { page_id }));
        }
        self.replace_frame(&mut meta, frame_id, page_id, Some((kind, init_lsn)))?;
        Ok((page_id, PinGuard::new(Arc::clone(&self.inner), frame_id, page_id)))
    }

    pub(crate) fn dealloc_page(&self, txn_id: TxnId, page_id: PageId) -> StorageResult<()> {
        let meta = self.inner.lock_meta()?;
        if let Some(frame_id) = Self::resident_frame_id(&meta, page_id)?
            && meta.slots[frame_id].as_ref().is_some_and(|resident| resident.pins != 0)
        {
            return Err(invariant(InvariantViolation::PinnedPageDuringFlush { page_id }));
        }
        self.inner.shared.dealloc_page(txn_id, page_id)
    }

    pub(crate) fn flush_all(&self) -> StorageResult<()> {
        let meta = self.inner.lock_meta()?;
        for (frame, resident) in meta.slots.iter().enumerate() {
            let Some(resident) = resident else { continue };
            if resident.pins == 0 {
                self.flush_frame(frame, resident.page)?;
            } else if self.pinned_dependency(frame)?.is_some() {
                return Err(invariant(InvariantViolation::PinnedPageDuringFlush {
                    page_id: resident.page,
                }));
            }
        }
        Ok(())
    }

    /// Keep the first WAL dependency of each pinned dirty frame. A latched
    /// writer can be between inspection and installation, so retain the current
    /// history conservatively if the frame cannot be inspected.
    pub(crate) fn flush_checkpoint(&self) -> StorageResult<Option<Lsn>> {
        let mut oldest = None;
        for frame in 0..self.inner.frames.len() {
            let meta = self.inner.lock_meta()?;
            let Some(resident) = &meta.slots[frame] else { continue };
            if resident.pins == 0 {
                self.flush_frame(frame, resident.page)?;
            } else if let Some(lsn) = self.pinned_dependency(frame)? {
                oldest = Some(oldest.map_or(lsn, |previous: Lsn| previous.min(lsn)));
            }
        }
        Ok(oldest)
    }

    fn pinned_dependency(&self, frame: FrameId) -> StorageResult<Option<Lsn>> {
        match self.inner.frames[frame].try_read() {
            Ok(data) => match data.state {
                DirtyState::Clean => Ok(None),
                DirtyState::Dirty { first_lsn } => Ok(Some(first_lsn)),
            },
            Err(TryLockError::WouldBlock) => Ok(Some(ZERO_LSN)),
            Err(TryLockError::Poisoned(_)) => Err(data_poisoned()),
        }
    }

    fn resident_frame_id(meta: &CacheMeta, page_id: PageId) -> StorageResult<Option<FrameId>> {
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
    ) -> StorageResult<()> {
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
            self.inner.shared.disk()?.read_page(page_id, &mut bytes)?;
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

    fn flush_frame(&self, frame: FrameId, page_id: PageId) -> StorageResult<()> {
        let mut data = try_write_page_data(&self.inner.frames[frame], page_id)?;
        if let DirtyState::Dirty { .. } = data.state {
            let shared = &self.inner.shared;
            shared.journal()?.log.flush_through(PageRecovery::read(&data.bytes).lsn)?;
            shared.disk()?.write_page(page_id, &data.bytes)?;
            data.state = DirtyState::Clean;
        }
        Ok(())
    }

    pub(crate) fn restore_rollback_page(&self, restore: &PageRestore) -> StorageResult<()> {
        let pin = self.fetch_page_impl(restore.page_id, true)?;
        let mut data = try_write_page_data(&self.inner.frames[pin.frame_id], restore.page_id)?;
        let current = PageRecovery::read(&data.bytes);
        current.require_incarnation(restore.page_id, restore.incarnation)?;
        debug_assert!(current.lsn < restore.wal_flush_lsn);
        let mut restored = data.bytes;
        restore.patch.apply(&mut restored).map_err(LogManagerError::from)?;
        #[cfg(feature = "simulation")]
        self.inner.pause_install();
        data.install(restore.wal_flush_lsn, restored);
        Ok(())
    }
}

fn corrupt_mapping(meta: &CacheMeta, page_id: PageId, frame_id: FrameId) -> StorageError {
    invariant(InvariantViolation::CorruptPageTableEntry {
        page_id,
        frame_id,
        frame_count: meta.slots.len(),
    })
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
    pub(crate) fn read(&self) -> StorageResult<PageReadGuard<'_>> {
        let frame = &self.page_cache.frames[self.frame_id];
        let page = try_read_page_data(frame, self.page_id)?;
        Ok(PageReadGuard { page })
    }

    pub(crate) fn apply_leaf(&self, txn_id: TxnId, operation: LeafOperation) -> StorageResult<()> {
        self.edit(txn_id, |after| {
            operation.apply(after)?;
            Ok(Some(operation))
        })
    }

    pub(crate) fn replace_body(&self, txn_id: TxnId, image: &[u8; PAGE_SIZE]) -> StorageResult<()> {
        self.edit_body(txn_id, |after| {
            after[..PAGE_CONTENT_END].copy_from_slice(&image[..PAGE_CONTENT_END]);
            Ok(())
        })
    }

    /// Edit scratch bytes while the destination is latched. The closure must
    /// operate only on those bytes.
    pub(crate) fn edit_body(
        &self,
        txn_id: TxnId,
        edit: impl FnOnce(&mut [u8; PAGE_SIZE]) -> StorageResult<()>,
    ) -> StorageResult<()> {
        self.edit(txn_id, |after| {
            edit(after)?;
            Ok(None)
        })
    }

    fn edit(
        &self,
        txn_id: TxnId,
        edit: impl FnOnce(&mut [u8; PAGE_SIZE]) -> StorageResult<Option<LeafOperation>>,
    ) -> StorageResult<()> {
        let shared = &self.page_cache.shared;
        shared.journal()?.transactions.validate_transaction_write(txn_id)?;
        let frame = &self.page_cache.frames[self.frame_id];
        let mut page = try_write_page_data(frame, self.page_id)?;
        let before = page.bytes;
        let mut after = before;
        let leaf_redo = edit(&mut after)?;
        if after[..PAGE_CONTENT_END] == before[..PAGE_CONTENT_END] {
            return Ok(());
        }
        after[PAGE_CONTENT_END..].copy_from_slice(&before[PAGE_CONTENT_END..]);
        let Journal { transactions, log } = &mut *shared.journal()?;
        let lsn = transactions.record_page_update(
            log,
            txn_id,
            self.page_id,
            &before,
            &after,
            leaf_redo,
        )?;
        // Capture holds the same journal lock and sees append and install together.
        #[cfg(feature = "simulation")]
        self.page_cache.pause_install();
        page.install(lsn, after);
        Ok(())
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
