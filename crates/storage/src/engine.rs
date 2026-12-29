use std::path::Path;

use crate::PageId;
use crate::btree::validate_tree_page_formats;
use crate::database_header::{DATABASE_HEADER_PAGE_ID, DatabaseHeader};
use crate::disk_manager::{LockedFile, PageFile};
use crate::error::StorageResult;
use crate::filesystem::{FileSystem, OpenMode};
use crate::log_manager::LogManager;
use crate::page_cache::PageCache;
use crate::recovery::{Restart, repeat_history};
use crate::transaction_manager;
use std::sync::Arc;

mod lease;
pub mod shared;
mod transaction;
use shared::Shared;
pub use transaction::{Savepoint, Transaction, TransactionStatus};

const DEFAULT_PAGE_CACHE_SIZE: usize = 16384;

/// Configuration for [`Storage`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageOptions {
    /// Number of frames to preallocate in the page cache.
    pub cache_frames: usize,
}

impl Default for StorageOptions {
    fn default() -> Self {
        Self { cache_frames: DEFAULT_PAGE_CACHE_SIZE }
    }
}

/// Storage-engine handle for one database file.
///
/// Owns the shared storage runtime and page cache, and coordinates raw trees,
/// transaction durability, rollback, and checkpoints.
#[derive(Clone)]
pub struct Storage {
    page_cache: PageCache,
}

impl Storage {
    /// Creates a new database file and initializes its database header.
    pub async fn create(path: impl AsRef<Path>) -> StorageResult<Self> {
        Box::pin(Self::open_in(
            FileSystem::threaded()?,
            path.as_ref(),
            StorageOptions::default(),
            OpenMode::CreateNew,
        ))
        .await
    }

    /// Creates isolated, volatile storage, including the WAL and doublewrite file.
    /// Each virtual file is limited to 512 MiB.
    pub async fn in_memory() -> StorageResult<Self> {
        // The backing files already live in RAM; keep the preallocated cache small.
        Box::pin(Self::open_in(
            FileSystem::memory(),
            Path::new("memory.db"),
            StorageOptions { cache_frames: 256 },
            OpenMode::CreateNew,
        ))
        .await
    }

    /// Opens an existing storage with default options.
    pub async fn open(path: impl AsRef<Path>) -> StorageResult<Self> {
        Box::pin(Self::open_in(
            FileSystem::threaded()?,
            path.as_ref(),
            StorageOptions::default(),
            OpenMode::Existing,
        ))
        .await
    }

    /// Opens a storage, creating and initializing an empty file if needed.
    pub async fn open_or_create(path: impl AsRef<Path>) -> StorageResult<Self> {
        Self::open_or_create_with_options(path, StorageOptions::default()).await
    }

    /// Opens a storage with explicit cache settings, creating an empty file if needed.
    pub async fn open_or_create_with_options(
        path: impl AsRef<Path>,
        options: StorageOptions,
    ) -> StorageResult<Self> {
        Box::pin(Self::open_in(FileSystem::threaded()?, path.as_ref(), options, OpenMode::Create))
            .await
    }

    /// Use the same I/O scheduler for bootstrap, recovery and live traffic.
    pub async fn open_with_io(
        io: Arc<dyn crate::io::IoEngine>,
        path: impl AsRef<Path>,
        options: StorageOptions,
        mode: OpenMode,
    ) -> StorageResult<Self> {
        Box::pin(Self::open_in(FileSystem(io), path.as_ref(), options, mode)).await
    }

    pub(crate) async fn open_in(
        fs: FileSystem,
        path: &Path,
        options: StorageOptions,
        mode: OpenMode,
    ) -> StorageResult<Self> {
        // A create-capable open must not even leave an empty database beside
        // an orphaned sidecar. Recheck under the file lock before initializing.
        if matches!(mode, OpenMode::Create | OpenMode::CreateNew) && !fs.exists(path).await? {
            require_fresh_sidecars(&fs, path).await?;
        }
        let locked = LockedFile::open(&fs, path, mode).await?;
        let identity = locked.identity().await?;
        let (page_file, log, scan) =
            if matches!(mode, OpenMode::CreateNew | OpenMode::Create) && locked.is_empty() {
                require_fresh_sidecars(&fs, path).await?;
                let mut file = locked.create(&fs, path).await?;
                initialize_header_page(&mut file).await?;
                let (log, scan) = LogManager::open_for_recovery(fs, path, identity).await?;
                (file, log, scan)
            } else {
                let repair = locked.prepare(&fs, path).await?;
                // Validate WAL identity and versions before changing the home file or the sidecar.
                let (log, scan) = LogManager::open_for_recovery(fs, path, identity).await?;
                (repair.install().await?, log, scan)
            };
        let mut page_file = page_file;
        let Restart { log, allocator, transactions, needs_checkpoint } =
            repeat_history(log, scan, &mut page_file).await?;
        let shared = Arc::new(Shared::new(page_file, allocator, transactions, log));
        if needs_checkpoint {
            // Restart can need more frames than the configured live cache.
            let recovery = Self { page_cache: PageCache::new(Arc::clone(&shared), 32)? };
            transaction_manager::undo_restart_losers(&recovery.page_cache).await?;
            shared.validate_allocation_bounds().await?;
            recovery.checkpoint().await?;
        }
        Ok(Self { page_cache: PageCache::new(shared, options.cache_frames)? })
    }

    /// Flushes all dirty, currently unpinned pages to disk.
    pub async fn flush(&self) -> StorageResult<()> {
        self.page_cache.flush_all().await?;
        let shared = self.page_cache.shared();
        shared.flush_allocations().await?;
        Ok(shared.disk().await?.sync().await?)
    }

    pub async fn checkpoint(&self) -> StorageResult<crate::CheckpointOutcome> {
        self.checkpoint_observed(|| {}, || {}).await
    }

    pub(crate) async fn checkpoint_observed(
        &self,
        before_capture: impl FnOnce(),
        after_capture: impl FnOnce(),
    ) -> StorageResult<crate::CheckpointOutcome> {
        use crate::CheckpointOutcome;

        let shared = self.page_cache.shared();
        let _checkpoint = shared.checkpoint.acquire().await?;
        // Appends after capture have a new LSN. Earlier writes are durable,
        // dirty in the cache, or covered by a pending CLR install dependency.
        before_capture();
        let (undo_from, mut redo_from) = {
            let journal = shared.journal().await?;
            let horizon = journal.log.next_lsn()?;
            (
                journal.transactions.oldest_begin_lsn().unwrap_or(horizon),
                journal.transactions.oldest_pending_restore_lsn().unwrap_or(horizon),
            )
        };
        after_capture();
        let deferred = self.page_cache.flush_checkpoint().await?;
        if let Some(oldest) = deferred {
            redo_from = redo_from.min(oldest);
        }
        shared.flush_allocations().await?;
        shared.disk().await?.sync().await?;
        let remaining =
            shared.writer().await?.reclaim_prefix(undo_from.min(redo_from), redo_from).await?;
        Ok(if remaining == 0 && deferred.is_none() {
            CheckpointOutcome::Completed
        } else {
            CheckpointOutcome::Partial
        })
    }

    /// Begins an owned physical transaction.
    pub async fn begin(&self) -> StorageResult<Transaction> {
        Transaction::begin(self.clone()).await
    }

    /// Runs work in one physical transaction and commits its successful result.
    pub async fn write<T>(
        &self,
        work: impl AsyncFnOnce(&Transaction) -> StorageResult<T>,
    ) -> StorageResult<T> {
        let mut transaction = self.begin().await?;
        match work(&transaction).await {
            Ok(output) => {
                transaction.commit().await?;
                Ok(output)
            }
            Err(error) => {
                transaction.rollback().await?;
                Err(error)
            }
        }
    }

    /// Reports whether a known tree root's page is allocated. A file may have
    /// grown past an unallocated root while an attempted creation rolled back.
    pub async fn tree_root_is_allocated(&self, root_page_id: PageId) -> StorageResult<bool> {
        self.page_cache.shared().page_is_live(root_page_id).await
    }

    /// Opens a read handle to a live tree. The caller serializes conflicting access.
    pub async fn tree(&self, root: crate::TreeId) -> StorageResult<crate::Tree<'_>> {
        crate::Tree::open(&self.page_cache, root).await
    }

    /// Validates every B+-tree page reachable from `root_page_id`.
    pub async fn validate_tree_page_formats(&self, root_page_id: PageId) -> StorageResult<()> {
        let latch = self.page_cache.shared().tree_latch(root_page_id)?;
        let _guard = latch.read().await?;
        validate_tree_page_formats(&self.page_cache, root_page_id).await
    }
}

async fn initialize_header_page(disk_manager: &mut PageFile) -> StorageResult<()> {
    let page_id = disk_manager.new_page(&DatabaseHeader::encode_page()).await?;
    debug_assert_eq!(page_id, DATABASE_HEADER_PAGE_ID);
    disk_manager.sync().await?;
    Ok(())
}

async fn require_fresh_sidecars(fs: &FileSystem, path: &Path) -> StorageResult<()> {
    for extension in ["doublewrite", "wal", "wal.checkpoint"] {
        let sidecar = path.with_added_extension(extension);
        if fs.exists(&sidecar).await? {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("new database with existing sidecar: {}", sidecar.display()),
            )
            .into());
        }
    }
    Ok(())
}
