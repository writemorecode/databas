//! Durable byte-oriented B+-trees with WAL recovery and physical transactions.
//!
//! Use [`Storage`] to open files and access trees. Physical transactions provide
//! rollback and durability; callers must serialize conflicting tree access for
//! isolation. Each mutation through a raw cursor without an explicit transaction
//! commits its own physical transaction. Page, cache, WAL, and runtime details
//! are private.

mod bitset;
mod btree;
mod database_header;
mod disk_manager;
mod doublewrite;
mod engine;
pub mod error;
mod filesystem;
pub(crate) mod log_manager;
mod logical_undo;
mod overflow;
mod page;
mod page_allocator;
mod page_cache;
mod page_operation;
mod page_patch;
mod page_recovery;
mod page_replacement;
mod recovery;
#[cfg(feature = "simulation")]
pub mod simulation;

mod storage_runtime;
mod transaction_manager;

mod types;
pub(crate) use types::SlotId;
pub use types::{CheckpointOutcome, Lsn, PageId, TreeId, TxnId};
pub(crate) use types::{PAGE_SIZE, PAGE_SIZE_U16};

pub use btree::{Direction, KeyBounds, Record, Scan, Tree, TreeCursor};
pub use engine::{Storage, StorageOptions};

pub use std::sync::{
    Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard,
    atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
};
pub use transaction_manager::TransactionSavepoint;
