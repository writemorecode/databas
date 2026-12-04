use std::ops::{Bound, RangeBounds};

use crate::{Lsn, TreeId};

use super::{PageCache, Record, StorageResult, TreeCursor, root::read_page_kind, search::Position};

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
    cursor: TreeCursor,
    incarnation: Lsn,
}

impl<'scope> Tree<'scope> {
    pub(crate) fn open(cache: &'scope PageCache, root: TreeId) -> StorageResult<Self> {
        let root = root.into();
        let cursor = TreeCursor::new(cache.clone(), root)?;
        let pin = cache.fetch_page(root)?;
        let page = pin.read()?;
        read_page_kind(page.page(), root)?;
        let incarnation = crate::page_recovery::PageRecovery::read(page.page()).incarnation;
        Ok(Self { cache, cursor, incarnation })
    }

    pub fn get(&self, key: &[u8]) -> StorageResult<Option<Record>> {
        self.check_incarnation()?;
        self.cursor.get(key)
    }

    pub fn scan(&self, bounds: KeyBounds, direction: Direction) -> Scan<'scope> {
        Scan { tree: self.clone(), bounds, direction, state: ScanState::Start }
    }

    fn check_incarnation(&self) -> StorageResult<()> {
        self.cursor
            .root_recovery()?
            .require_incarnation(self.cursor.root_page_id(), self.incarnation)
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
    pub fn next_record(&mut self) -> StorageResult<Option<Record>> {
        let epoch = self.tree.epoch();
        let cursor = &self.tree.cursor;
        let position = match &self.state {
            ScanState::Exhausted => return Ok(None),
            ScanState::Start => {
                self.tree.check_incarnation()?;
                let start = match self.direction {
                    Direction::Forward => &self.bounds.0,
                    Direction::Reverse => &self.bounds.1,
                };
                cursor.seek(start.as_ref().map(Vec::as_slice), self.direction)?
            }
            ScanState::Positioned { position, epoch: observed, .. } if epoch == *observed => {
                cursor.step(*position, self.direction)?
            }
            ScanState::Positioned { last, .. } => {
                self.tree.check_incarnation()?;
                cursor.seek(Bound::Excluded(last), self.direction)?
            }
        };
        if let Some(position) = position {
            let record = cursor.record_at(position)?;
            let bounds = (
                self.bounds.0.as_ref().map(Vec::as_slice),
                self.bounds.1.as_ref().map(Vec::as_slice),
            );
            if bounds.contains(&record.key()) {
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
