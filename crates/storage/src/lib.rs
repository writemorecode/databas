//! Durable byte-oriented B+-trees with WAL recovery and physical transactions.
//!
//! Use [`Storage`] to open files and access trees. Physical transactions provide
//! rollback and durability. Tree operations latch the complete traversal/edit;
//! callers must serialize conflicting keys and predicates for isolation and
//! exclude other users of newly created or destroyed trees through outcome.
//! Open a physical transaction with [`Storage::begin`] or run a single atomic
//! operation with [`Storage::write`]. Drive writes and cleanup to completion:
//! dropping an in-flight future is not an asynchronous rollback.

mod bitset;
mod btree;
mod cancellation;
mod database_header;
mod disk_format;
mod disk_manager;
mod doublewrite;
mod engine;
pub mod error;
mod filesystem;
pub mod io;
#[cfg(test)]
mod io_tests;
pub(crate) mod log_manager;
mod logical_undo;
mod overflow;
mod page;
mod page_allocator;
mod page_cache;
mod page_operation;
mod page_patch;
mod page_recovery;
mod recovery;
pub mod simulation;

mod transaction_manager;

mod types;
pub(crate) use disk_format::{PAGE_SIZE, PAGE_SIZE_U16};
pub(crate) use types::SlotId;
pub use types::{CheckpointOutcome, Lsn, PageId, TreeId, TxnId};

pub use btree::{Direction, KeyBounds, Record, Scan, Tree};
pub use engine::{Savepoint, Storage, StorageOptions, Transaction, TransactionStatus};
