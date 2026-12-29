//! Shared page cache. Pins keep frames resident; reads snapshot the bytes.
//! Edits append to WAL before installing bytes under the frame latch.

use std::{
    collections::{HashMap, HashSet},
    sync::TryLockError,
};
use tokio::sync::{Notify, RwLock as TransitionGate};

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

#[derive(Clone, Copy)]
struct Resident {
    page: PageId,
    pins: u32,
    referenced: bool,
}

struct CacheMeta {
    page_table: HashMap<PageId, FrameId>,
    slots: Vec<Option<Resident>>,
    hand: FrameId,
    // Both names point at the same event during dirty replacement.
    flights: HashMap<PageId, Arc<Notify>>,
    reserved: HashSet<FrameId>,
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
            if self.reserved.contains(&frame) {
                continue;
            }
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
    shared: Arc<Shared>,
    // Loads are concurrent. Allocation/reuse and checkpoint inspection take
    // exclusive admission, so they never see an incomplete replacement.
    transitions: TransitionGate<()>,
    meta: Mutex<CacheMeta>,
    frames: Vec<RwLock<FrameData>>,
    rollback_epoch: AtomicU64,
}

impl PageCacheInner {
    fn lock_meta(&self) -> StorageResult<MutexGuard<'_, CacheMeta>> {
        lock(&self.meta, "page cache metadata")
    }
}

/// Removing the reservation is also the error path. Failed reads leave the
/// original mapping installed. Register waiters before releasing metadata.
struct Reservation<'a> {
    cache: &'a PageCacheInner,
    frame: FrameId,
    incoming: PageId,
    outgoing: Option<PageId>,
    done: Arc<Notify>,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if let Ok(mut meta) = self.cache.lock_meta() {
            meta.reserved.remove(&self.frame);
            meta.flights.remove(&self.incoming);
            if let Some(old) = self.outgoing {
                meta.flights.remove(&old);
            }
        }
        self.done.notify_waiters();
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
                transitions: TransitionGate::new(()),
                meta: Mutex::new(CacheMeta {
                    flights: HashMap::new(),
                    reserved: HashSet::new(),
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
    pub(crate) async fn fetch_page(&self, page_id: PageId) -> StorageResult<PinGuard> {
        self.fetch_page_impl(page_id, false).await
    }

    async fn fetch_page_impl(&self, page_id: PageId, restoring: bool) -> StorageResult<PinGuard> {
        let _admission = self.inner.transitions.read().await;
        if !restoring && !self.inner.shared.page_is_live(page_id).await? {
            return Err(StorageError::InvalidArgument(InvalidArgumentError::InvalidPageId {
                page_id,
            }));
        }

        enum Fetch<'a> {
            Wait(tokio::sync::futures::OwnedNotified),
            Load(Reservation<'a>),
        }
        loop {
            let action = {
                let mut meta = self.inner.lock_meta()?;
                if let Some(event) = meta.flights.get(&page_id) {
                    Fetch::Wait(Arc::clone(event).notified_owned())
                } else if let Some(frame) = Self::resident_frame_id(&meta, page_id)? {
                    let invalid = corrupt_mapping(&meta, page_id, frame);
                    let resident = meta.resident(frame).ok_or(invalid)?;
                    resident.pins = resident
                        .pins
                        .checked_add(1)
                        .ok_or(invariant(InvariantViolation::PagePinCountOverflow { page_id }))?;
                    resident.referenced = true;
                    return Ok(PinGuard::new(Arc::clone(&self.inner), frame, page_id));
                } else if let Some(frame) = meta.select_victim() {
                    let outgoing = meta.slots[frame].as_ref().map(|r| r.page);
                    let done = Arc::new(Notify::new());
                    meta.reserved.insert(frame);
                    meta.flights.insert(page_id, Arc::clone(&done));
                    if let Some(old) = outgoing {
                        meta.flights.insert(old, Arc::clone(&done));
                    }
                    Fetch::Load(Reservation {
                        cache: &self.inner,
                        frame,
                        incoming: page_id,
                        outgoing,
                        done,
                    })
                } else {
                    // Temporary reservations are not pins. Wait for one to
                    // finish instead of reporting spurious cache exhaustion.
                    let event = meta
                        .flights
                        .iter()
                        .min_by_key(|(id, _)| **id)
                        .ok_or(StorageError::LimitExceeded(
                            LimitExceededError::CacheCapacityExhausted,
                        ))?
                        .1;
                    Fetch::Wait(Arc::clone(event).notified_owned())
                }
            };
            match action {
                Fetch::Wait(wait) => wait.await,
                Fetch::Load(reservation) => {
                    // Keep the page-sized replacement buffers out of every cache-hit future.
                    Box::pin(self.replace_frame(reservation.frame, page_id, None)).await?;
                    return Ok(PinGuard::new(Arc::clone(&self.inner), reservation.frame, page_id));
                }
            }
        }
    }

    /// Allocates a new on-disk page and returns it pinned in the cache.
    ///
    /// A victim frame is selected before allocation so a full pinned cache
    /// returns `NoEvictableFrame` without growing the file.
    pub(crate) async fn new_page(
        &self,
        txn_id: TxnId,
        kind: PageInitKind,
    ) -> StorageResult<(PageId, PinGuard)> {
        let _admission = self.inner.transitions.write().await;
        let frame_id = self
            .inner
            .lock_meta()?
            .select_victim()
            .ok_or(StorageError::LimitExceeded(LimitExceededError::CacheCapacityExhausted))?;
        let (page_id, init_lsn) = Box::pin(self.inner.shared.new_page(txn_id, kind)).await?;
        let frame_id = {
            let meta = self.inner.lock_meta()?;
            // A recycled page can still be cached. Reuse its frame rather than
            // creating a second mapping that could later overwrite its new owner.
            let frame_id = Self::resident_frame_id(&meta, page_id)?.unwrap_or(frame_id);
            if meta.slots[frame_id].as_ref().is_some_and(|resident| resident.pins != 0) {
                return Err(invariant(InvariantViolation::PinnedPageDuringFlush { page_id }));
            }
            frame_id
        };
        Box::pin(self.replace_frame(frame_id, page_id, Some((kind, init_lsn)))).await?;
        Ok((page_id, PinGuard::new(Arc::clone(&self.inner), frame_id, page_id)))
    }

    pub(crate) async fn dealloc_page(&self, txn_id: TxnId, page_id: PageId) -> StorageResult<()> {
        let _admission = self.inner.transitions.write().await;
        {
            let meta = self.inner.lock_meta()?;
            if let Some(frame_id) = Self::resident_frame_id(&meta, page_id)?
                && meta.slots[frame_id].as_ref().is_some_and(|resident| resident.pins != 0)
            {
                return Err(invariant(InvariantViolation::PinnedPageDuringFlush { page_id }));
            }
        }
        self.inner.shared.dealloc_page(txn_id, page_id).await
    }

    pub(crate) async fn flush_all(&self) -> StorageResult<()> {
        let _admission = self.inner.transitions.write().await;
        for frame in 0..self.inner.frames.len() {
            let Some(resident) = self.inner.lock_meta()?.slots[frame] else { continue };
            if resident.pins == 0 {
                self.flush_frame(frame, resident.page).await?;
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
    pub(crate) async fn flush_checkpoint(&self) -> StorageResult<Option<Lsn>> {
        let mut oldest = None;
        for frame in 0..self.inner.frames.len() {
            let _admission = self.inner.transitions.write().await;
            let Some(resident) = self.inner.lock_meta()?.slots[frame] else { continue };
            if resident.pins == 0 {
                self.flush_frame(frame, resident.page).await?;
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

    async fn replace_frame(
        &self,
        frame: FrameId,
        page_id: PageId,
        init: Option<(PageInitKind, Lsn)>,
    ) -> StorageResult<()> {
        let old_page = self.inner.lock_meta()?.slots[frame].as_ref().map(|slot| {
            debug_assert_eq!(slot.pins, 0);
            slot.page
        });
        if let Some(old_page) = old_page {
            self.flush_frame(frame, old_page).await?;
        }

        let (bytes, state) = if let Some((kind, lsn)) = init {
            (kind.image(lsn), DirtyState::Dirty { first_lsn: lsn })
        } else {
            let mut bytes = [0; PAGE_SIZE];
            let read = self.inner.shared.disk().await?.prepare_read(page_id)?;
            read.execute(&mut bytes).await?;
            (bytes, DirtyState::Clean)
        };

        let mut meta = self.inner.lock_meta()?;
        *try_write_page_data(&self.inner.frames[frame], page_id)? = FrameData { bytes, state };
        if let Some(old_page) = old_page {
            meta.page_table.remove(&old_page);
        }
        meta.page_table.insert(page_id, frame);
        meta.slots[frame] = Some(Resident { page: page_id, pins: 1, referenced: true });
        Ok(())
    }

    async fn flush_frame(&self, frame: FrameId, page_id: PageId) -> StorageResult<()> {
        // Reservation or exclusive admission prevents repinning while the
        // snapshot is outstanding. Do not retain a frame latch over either I/O.
        let bytes = {
            let data = try_read_page_data(&self.inner.frames[frame], page_id)?;
            if matches!(data.state, DirtyState::Clean) {
                return Ok(());
            }
            data.bytes
        };
        let shared = &self.inner.shared;
        shared.writer().await?.flush_through(PageRecovery::read(&bytes).lsn).await?;
        shared.disk().await?.write_page(page_id, &bytes).await?;
        try_write_page_data(&self.inner.frames[frame], page_id)?.state = DirtyState::Clean;
        Ok(())
    }

    pub(crate) async fn restore_rollback_page(&self, restore: &PageRestore) -> StorageResult<()> {
        let pin = self.fetch_page_impl(restore.page_id, true).await?;
        let mut data = try_write_page_data(&self.inner.frames[pin.frame_id], restore.page_id)?;
        let current = PageRecovery::read(&data.bytes);
        current.require_incarnation(restore.page_id, restore.incarnation)?;
        debug_assert!(current.lsn < restore.wal_flush_lsn);
        let mut restored = data.bytes;
        restore.patch.apply(&mut restored).map_err(LogManagerError::from)?;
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

    /// Snapshot under the physical latch. The caller never owns a latch.
    pub(crate) fn read(&self) -> StorageResult<PageReadGuard> {
        let frame = &self.page_cache.frames[self.frame_id];
        let page = try_read_page_data(frame, self.page_id)?;
        Ok(PageReadGuard { bytes: Box::new(page.bytes) })
    }

    pub(crate) async fn apply_leaf(
        &self,
        txn_id: TxnId,
        operation: LeafOperation,
    ) -> StorageResult<()> {
        self.edit(txn_id, |after| {
            operation.apply(after)?;
            Ok(Some(operation))
        })
        .await
    }

    pub(crate) async fn replace_body(
        &self,
        txn_id: TxnId,
        image: &[u8; PAGE_SIZE],
    ) -> StorageResult<()> {
        self.edit_body(txn_id, |after| {
            after[..PAGE_CONTENT_END].copy_from_slice(&image[..PAGE_CONTENT_END]);
            Ok(())
        })
        .await
    }

    /// Edit scratch bytes while the destination is latched. The closure must
    /// operate only on those bytes.
    pub(crate) async fn edit_body(
        &self,
        txn_id: TxnId,
        edit: impl FnOnce(&mut [u8; PAGE_SIZE]) -> StorageResult<()>,
    ) -> StorageResult<()> {
        self.edit(txn_id, |after| {
            edit(after)?;
            Ok(None)
        })
        .await
    }

    async fn edit(
        &self,
        txn_id: TxnId,
        edit: impl FnOnce(&mut [u8; PAGE_SIZE]) -> StorageResult<Option<LeafOperation>>,
    ) -> StorageResult<()> {
        let shared = &self.page_cache.shared;
        let Journal { transactions, log } = &mut shared.journal().await?;
        transactions.validate_transaction_write(txn_id)?;
        let frame = &self.page_cache.frames[self.frame_id];
        let mut page = try_write_page_data(frame, self.page_id)?;
        let before = page.bytes;
        let mut after = before;
        let leaf_redo = edit(&mut after)?;
        if after[..PAGE_CONTENT_END] == before[..PAGE_CONTENT_END] {
            return Ok(());
        }
        after[PAGE_CONTENT_END..].copy_from_slice(&before[PAGE_CONTENT_END..]);
        let lsn = transactions.record_page_update(
            log,
            txn_id,
            self.page_id,
            &before,
            &after,
            leaf_redo,
        )?;
        // Capture holds the same journal lock and sees append and install together.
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

/// An owned snapshot. Borrowing a decoded page across an overflow read
/// cannot accidentally retain the frame's physical latch.
pub struct PageReadGuard {
    bytes: Box<[u8; PAGE_SIZE]>,
}

impl PageReadGuard {
    pub(crate) fn page(&self) -> &[u8; PAGE_SIZE] {
        &self.bytes
    }

    /// Opens a typed immutable view over the page bytes.
    pub(crate) fn open<N>(&self) -> PageResult<Page<Read<'_>, N>>
    where
        N: NodeMarker,
    {
        Page::<Read<'_>, N>::open(self.page())
    }
}
