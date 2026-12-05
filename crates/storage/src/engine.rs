use std::path::Path;

use crate::PageId;
use crate::btree::validate_tree_page_formats;
use crate::database_header::{DATABASE_HEADER_PAGE_ID, DatabaseHeader};
use crate::disk_manager::DiskManager;
use crate::error::StorageResult;
use crate::filesystem::{FileSystem, OpenMode};
use crate::log_manager::LogManager;
use crate::page_cache::PageCache;
use crate::storage_runtime::StorageRuntime;
use crate::transaction_manager;
use std::sync::Arc;

mod transaction;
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
    runtime: Arc<StorageRuntime>,
    page_cache: PageCache,
}

impl Storage {
    /// Creates a new database file and initializes its database header.
    pub fn create(path: impl AsRef<Path>) -> StorageResult<Self> {
        Self::open_in(FileSystem::Os, path.as_ref(), StorageOptions::default(), OpenMode::CreateNew)
    }

    /// Opens an existing storage with default options.
    pub fn open(path: impl AsRef<Path>) -> StorageResult<Self> {
        Self::open_in(FileSystem::Os, path.as_ref(), StorageOptions::default(), OpenMode::Existing)
    }

    /// Opens a storage, creating and initializing an empty file if needed.
    pub fn open_or_create(path: impl AsRef<Path>) -> StorageResult<Self> {
        Self::open_or_create_with_options(path, StorageOptions::default())
    }

    /// Opens a storage with explicit cache settings, creating an empty file if needed.
    pub fn open_or_create_with_options(
        path: impl AsRef<Path>,
        options: StorageOptions,
    ) -> StorageResult<Self> {
        Self::open_in(FileSystem::Os, path.as_ref(), options, OpenMode::Create)
    }

    pub(crate) fn open_in(
        fs: FileSystem,
        path: &Path,
        options: StorageOptions,
        mode: OpenMode,
    ) -> StorageResult<Self> {
        // A create-capable open must not even leave an empty database beside
        // an orphaned sidecar. Recheck under the file lock before initializing.
        if matches!(mode, OpenMode::Create | OpenMode::CreateNew) && !fs.exists(path)? {
            require_fresh_sidecars(&fs, path)?;
        }
        let mut disk_manager = DiskManager::open(&fs, path, mode)?;
        disk_manager.lock_exclusive()?;
        let identity = disk_manager.identity()?;
        let repair = if matches!(mode, OpenMode::CreateNew | OpenMode::Create)
            && disk_manager.page_count() == 0
        {
            require_fresh_sidecars(&fs, path)?;
            disk_manager.create_doublewrite(&fs, path)?;
            initialize_header_page(&mut disk_manager)?;
            None
        } else {
            Some(disk_manager.prepare_doublewrite(&fs, path)?)
        };
        // Bootstrap inspection above is read-only on restart. WAL scan validates
        // identity and frame versions before publishing/truncating a crash tail;
        // only then may we install home images or retire any repair slots.
        let (log, scan) = LogManager::open_for_recovery(fs, path, identity)?;
        if let Some(repair) = repair {
            disk_manager.repair_doublewrite(repair)?;
        }
        let (runtime, needs_checkpoint) = StorageRuntime::new(disk_manager, log, scan)?;
        let runtime = Arc::new(runtime);
        let page_cache = PageCache::new(Arc::clone(&runtime), options.cache_frames)?;
        if needs_checkpoint {
            // Undo can be more demanding than the original edit (e.g. restoring
            // a large value to a leaf that is now full). Give restart workspace
            // independent of the caller's cache setting.
            let recovery_cache = PageCache::new(Arc::clone(&runtime), 32)?;
            transaction_manager::undo_restart_losers(&runtime, &recovery_cache)?;
            runtime.validate_allocation_bounds()?;
            runtime.checkpoint(|| Ok(recovery_cache.flush_checkpoint()?))?;
        }
        Ok(Self { runtime, page_cache })
    }

    /// Flushes all dirty, currently unpinned pages to disk.
    pub fn flush(&self) -> StorageResult<()> {
        self.page_cache.flush_all()?;
        self.runtime.flush_allocations()?;
        self.runtime.sync_database_file()?;
        Ok(())
    }

    pub fn checkpoint(&self) -> StorageResult<crate::CheckpointOutcome> {
        self.runtime.checkpoint(|| Ok(self.page_cache.flush_checkpoint()?))
    }

    /// Begins an owned physical transaction.
    pub fn begin(&self) -> StorageResult<Transaction> {
        Transaction::begin(self.clone())
    }

    /// Runs work in one physical transaction and commits its successful result.
    pub fn write<T>(
        &self,
        work: impl FnOnce(&Transaction) -> StorageResult<T>,
    ) -> StorageResult<T> {
        let mut transaction = self.begin()?;
        match work(&transaction) {
            Ok(output) => {
                transaction.commit()?;
                Ok(output)
            }
            Err(error) => {
                transaction.rollback()?;
                Err(error)
            }
        }
    }

    /// Reports whether a known tree root's page is allocated. A file may have
    /// grown past an unallocated root while an attempted creation rolled back.
    pub fn tree_root_is_allocated(&self, root_page_id: PageId) -> StorageResult<bool> {
        self.runtime.page_is_live(root_page_id)
    }

    /// Opens a read handle to a live tree. The caller serializes conflicting access.
    pub fn tree(&self, root: crate::TreeId) -> StorageResult<crate::Tree<'_>> {
        crate::Tree::open(&self.page_cache, root)
    }

    /// Validates every B+-tree page reachable from `root_page_id`.
    pub fn validate_tree_page_formats(&self, root_page_id: PageId) -> StorageResult<()> {
        validate_tree_page_formats(&self.page_cache, root_page_id)
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn simulation_page_visits(&self) -> (u64, u64) {
        self.page_cache.simulation_page_visits()
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn simulation_page(&self, page_id: PageId) -> StorageResult<[u8; crate::PAGE_SIZE]> {
        let pin = self.page_cache.fetch_page(page_id)?;
        Ok(*pin.read()?.page())
    }

    #[cfg(feature = "simulation")]
    pub(crate) fn simulation_allocated_pages(&self) -> StorageResult<Vec<PageId>> {
        self.runtime.simulation_allocated_pages()
    }
}

fn initialize_header_page(disk_manager: &mut DiskManager) -> StorageResult<()> {
    let page_id = disk_manager.new_page(&DatabaseHeader::encode_page())?;
    debug_assert_eq!(page_id, DATABASE_HEADER_PAGE_ID);
    disk_manager.sync()?;
    Ok(())
}

fn require_fresh_sidecars(fs: &FileSystem, path: &Path) -> StorageResult<()> {
    for extension in ["doublewrite", "wal", "wal.checkpoint"] {
        let sidecar = path.with_added_extension(extension);
        if fs.exists(&sidecar)? {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("new database with existing sidecar: {}", sidecar.display()),
            )
            .into());
        }
    }
    Ok(())
}
