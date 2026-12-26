use std::{num::NonZeroU64, ops::Bound};

use crate::{TreeId, engine::shared::TreeLatch};
use std::sync::Arc;

use super::{PageCache, Record, StorageResult, TreeReader, root::read_page_kind, search::Position};

/// Key order for an ordered scan.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Direction {
    Forward,
    Reverse,
}

/// Inclusive, exclusive, or unbounded limits over byte keys.
pub struct KeyBounds(Bound<Vec<u8>>, Bound<Vec<u8>>);

impl KeyBounds {
    pub fn new(lower: Bound<Vec<u8>>, upper: Bound<Vec<u8>>) -> Self {
        Self(lower, upper)
    }

    pub fn all() -> Self {
        Self(Bound::Unbounded, Bound::Unbounded)
    }
}

/// A reader bound to one live incarnation of a tree root.
#[derive(Clone)]
pub struct Tree<'scope> {
    cache: &'scope PageCache,
    cursor: TreeReader,
    latch: Arc<TreeLatch>,
    incarnation: NonZeroU64,
}

impl<'scope> Tree<'scope> {
    pub(crate) async fn open(cache: &'scope PageCache, root: TreeId) -> StorageResult<Self> {
        let root = root.into();
        let latch = cache.shared().tree_latch(root)?;
        let cursor = TreeReader::new(cache.clone(), root)?;
        let _read = latch.read().await?;
        let pin = cache.fetch_page(root).await?;
        let page = pin.read()?;
        read_page_kind(page.page(), root)?;
        let incarnation =
            crate::page_recovery::PageRecovery::read(page.page()).live_incarnation(root)?;
        Ok(Self { cache, cursor, incarnation, latch: Arc::clone(&latch) })
    }

    pub async fn get(&self, key: &[u8]) -> StorageResult<Option<Record>> {
        let _read = self.latch.read().await?;
        self.cursor.get(key, Some(self.incarnation.get())).await
    }

    pub fn scan(&self, bounds: KeyBounds, direction: Direction) -> Scan<'scope> {
        Scan { tree: self.clone(), bounds, direction, state: ScanState::Start }
    }

    fn epoch(&self) -> (u64, u64) {
        (self.cursor.mutation_epoch(), self.cache.rollback_epoch())
    }
}

enum ScanState {
    Start,
    Positioned { last: Vec<u8>, position: Position, epoch: (u64, u64) },
    Exhausted,
}

/// An ordered scan that resumes strictly beyond its last key after an edit.
pub struct Scan<'scope> {
    tree: Tree<'scope>,
    bounds: KeyBounds,
    direction: Direction,
    state: ScanState,
}

impl Scan<'_> {
    pub async fn next_record(&mut self) -> StorageResult<Option<Record>> {
        let _read = self.tree.latch.read().await?;
        let epoch = self.tree.epoch();
        let cursor = &self.tree.cursor;
        let position = match &self.state {
            ScanState::Exhausted => return Ok(None),
            ScanState::Start => {
                let start = match self.direction {
                    Direction::Forward => &self.bounds.0,
                    Direction::Reverse => &self.bounds.1,
                };
                cursor
                    .seek(
                        start.as_ref().map(Vec::as_slice),
                        self.direction,
                        self.tree.incarnation.get(),
                    )
                    .await?
            }
            ScanState::Positioned { position, epoch: observed, .. } if epoch == *observed => {
                cursor.step(*position, self.direction).await?
            }
            ScanState::Positioned { last, .. } => {
                cursor
                    .seek(Bound::Excluded(last), self.direction, self.tree.incarnation.get())
                    .await?
            }
        };
        if let Some((position, pin)) = position {
            let record = cursor.record_at(position, pin).await?;
            let within_end = match (self.direction, &self.bounds.0, &self.bounds.1) {
                (Direction::Forward, _, Bound::Included(end)) => record.key() <= end.as_slice(),
                (Direction::Forward, _, Bound::Excluded(end)) => record.key() < end.as_slice(),
                (Direction::Reverse, Bound::Included(end), _) => record.key() >= end.as_slice(),
                (Direction::Reverse, Bound::Excluded(end), _) => record.key() > end.as_slice(),
                _ => true,
            };
            if within_end {
                match &mut self.state {
                    ScanState::Positioned { last, position: previous, epoch: observed } => {
                        last.clear();
                        last.extend_from_slice(record.key());
                        *previous = position;
                        *observed = epoch;
                    }
                    _ => {
                        self.state =
                            ScanState::Positioned { last: record.key().to_vec(), position, epoch }
                    }
                }
                return Ok(Some(record));
            }
        }
        self.state = ScanState::Exhausted;
        Ok(None)
    }
}
