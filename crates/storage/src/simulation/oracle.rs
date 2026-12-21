use crate::{Direction, KeyBounds, Storage, Tree, TreeId};

use super::{
    RunError, RunResult,
    workload::{Changes, Contents, KEYS},
};

pub fn apply(model: &mut [Contents], changes: Changes) {
    for ((tree, key), value) in changes {
        match value {
            Some(value) => {
                model[tree].insert(key, value);
            }
            None => {
                model[tree].remove(&key);
            }
        }
    }
}

/// Compare the whole database against both permitted outcomes of an
/// interrupted commit. Choose the outcome once across all its trees.
pub fn reconcile(
    storage: &Storage,
    roots: &[TreeId],
    model: &mut Vec<Contents>,
    pending_commit: Option<Changes>,
) -> RunResult<bool> {
    let alternate = pending_commit.map(|changes| {
        let mut alternate = model.clone();
        apply(&mut alternate, changes);
        alternate
    });
    let mut matches_base = true;
    let mut matches_alternate = alternate.is_some();
    let mut first_difference = None;
    super::topology::verify(storage, roots)?;
    for (tree, root) in roots.iter().enumerate() {
        let reader = storage.tree(*root)?;
        let actual = scan(&reader, Direction::Forward)?;
        if actual != scan(&reader, Direction::Reverse)? {
            return Err(RunError::Mismatch(format!("reverse scan differs in tree {tree}")));
        }
        if actual != model[tree] {
            matches_base = false;
            first_difference.get_or_insert_with(|| difference(tree, &model[tree], &actual));
        }
        if let Some(alternate) = &alternate {
            matches_alternate &= actual == alternate[tree];
        }
    }
    if matches_base {
        return Ok(false);
    }
    if matches_alternate && let Some(alternate) = alternate {
        *model = alternate;
        return Ok(true);
    }
    Err(RunError::Mismatch(format!(
        "recovered database matches neither permitted outcome. {}",
        first_difference.unwrap_or_default(),
    )))
}

/// Key reservations make the active write sets disjoint, so overlay order
/// cannot affect the physical image visible between simulator events.
pub fn check_live<'a>(
    reader: &Tree<'_>,
    tree: usize,
    committed: &Contents,
    active: impl Iterator<Item = &'a Changes>,
) -> RunResult<()> {
    let mut expected = committed.clone();
    for ((t, key), value) in active.flatten() {
        if *t == tree {
            if let Some(value) = value {
                expected.insert(key.clone(), value.clone());
            } else {
                expected.remove(key);
            }
        }
    }
    let actual = scan(reader, Direction::Forward)?;
    if actual != expected {
        return Err(RunError::Mismatch(format!(
            "after undo: {}",
            difference(tree, &expected, &actual)
        )));
    }
    Ok(())
}

fn scan(tree: &Tree<'_>, direction: Direction) -> RunResult<Contents> {
    let mut actual = Contents::new();
    let mut scan = tree.scan(KeyBounds::all(), direction);
    while let Some(row) = scan.next_record()? {
        let (key, value) = (row.key().to_vec(), row.value().to_vec());
        let out_of_order = match direction {
            Direction::Forward => actual.last_key_value().is_some_and(|(last, _)| last >= &key),
            Direction::Reverse => actual.first_key_value().is_some_and(|(last, _)| last <= &key),
        };
        if out_of_order {
            return Err(RunError::Mismatch("scan returned a repeated or out-of-order key".into()));
        }
        actual.insert(key, value);
        if actual.len() as u64 > KEYS {
            return Err(RunError::Mismatch("ordered scan exceeded the workload keyspace".into()));
        }
    }
    Ok(actual)
}

fn difference(tree: usize, expected: &Contents, actual: &Contents) -> String {
    let changed = expected.iter().find(|(key, value)| actual.get(*key) != Some(*value));
    let extra = actual.keys().find(|key| !expected.contains_key(*key));
    let key = changed.map(|(key, _)| key).or(extra);
    let number = key
        .and_then(|key| key.get(..8))
        .and_then(|prefix| <[u8; 8]>::try_from(prefix).ok())
        .map(u64::from_be_bytes);
    format!(
        "tree {tree}, key {number:?}, expected length {:?}, recovered length {:?} (tree has {} records, expected {})",
        key.and_then(|key| expected.get(key)).map(Vec::len),
        key.and_then(|key| actual.get(key)).map(Vec::len),
        actual.len(),
        expected.len(),
    )
}

pub(super) fn check_bounded_scans() -> RunResult<()> {
    use std::{ops::Bound, path::Path};

    use crate::{
        StorageOptions,
        filesystem::{FileSystem, OpenMode, memory::MemoryFs},
    };

    let fs = MemoryFs::default();
    let storage = Storage::open_in(
        FileSystem::Memory(fs),
        Path::new("scans.db"),
        StorageOptions { cache_frames: 16 },
        OpenMode::CreateNew,
    )?;
    let root = storage.write(crate::Transaction::create_tree)?;
    let tree = storage.tree(root)?;
    let mut empty = tree.scan(KeyBounds::all(), Direction::Forward);
    if empty.next_record()?.is_some() {
        return Err(RunError::Mismatch("empty tree produced a row".into()));
    }

    let prefix = vec![b'x'; 800];
    let keys: Vec<_> = (0..=4).map(|i| [&prefix[..], &[i]].concat()).collect();
    for index in [0, 2, 4] {
        storage.write(|tx| tx.insert(root, &keys[index], b"old"))?;
    }
    for (direction, start, want) in [
        (Direction::Forward, Bound::Unbounded, 0),
        (Direction::Forward, Bound::Included(keys[2].clone()), 2),
        (Direction::Forward, Bound::Excluded(keys[2].clone()), 4),
        (Direction::Reverse, Bound::Unbounded, 4),
        (Direction::Reverse, Bound::Included(keys[2].clone()), 2),
        (Direction::Reverse, Bound::Excluded(keys[2].clone()), 0),
    ] {
        let bounds = match direction {
            Direction::Forward => KeyBounds::new(start, Bound::Unbounded),
            Direction::Reverse => KeyBounds::new(Bound::Unbounded, start),
        };
        if tree
            .scan(bounds, direction)
            .next_record()?
            .is_none_or(|record| record.key() != keys[want])
        {
            return Err(RunError::Mismatch("scan bound chose the wrong starting slot".into()));
        }
    }
    let long_value = vec![0x4d; 9000];
    for (direction, expected) in [(Direction::Forward, [2, 4]), (Direction::Reverse, [2, 0])] {
        storage.write(|tx| tx.update(root, &keys[2], b"old"))?;
        let (lower, upper) = match direction {
            Direction::Forward => {
                (Bound::Excluded(keys[1].clone()), Bound::Included(keys[4].clone()))
            }
            Direction::Reverse => {
                (Bound::Included(keys[0].clone()), Bound::Excluded(keys[3].clone()))
            }
        };
        let mut scan = tree.scan(KeyBounds::new(lower, upper), direction);
        let before =
            scan.next_record()?.ok_or_else(|| RunError::Mismatch("missing start row".into()))?;
        storage.write(|tx| tx.update(root, &keys[2], &long_value))?;
        let after =
            scan.next_record()?.ok_or_else(|| RunError::Mismatch("missing resumed row".into()))?;
        if before.key() != keys[expected[0]]
            || before.value() != b"old"
            || after.key() != keys[expected[1]]
            || scan.next_record()?.is_some()
        {
            return Err(RunError::Mismatch(
                "bounded scan failed to resume beyond the last key".into(),
            ));
        }
    }

    let mut stale = tree.scan(KeyBounds::all(), Direction::Forward);
    if stale.next_record()?.is_none() {
        return Err(RunError::Mismatch("stale scan setup did not read a row".into()));
    }
    storage.write(|tx| tx.destroy_tree(root))?;
    let replacement = storage.write(|tx| {
        let replacement = tx.create_tree()?;
        tx.insert(replacement, b"replacement", b"new")?;
        Ok(replacement)
    })?;
    if replacement != root || tree.get(b"replacement").is_ok() || stale.next_record().is_ok() {
        return Err(RunError::Mismatch("stale tree reader accepted the replacement root".into()));
    }
    if empty.next_record()?.is_some() {
        return Err(RunError::Mismatch("exhausted scan resumed after root reuse".into()));
    }
    check_payload_limits(&storage)
}

/// Keep a real cursor alive while other transactions edit, split and undo
/// pages. At each step the oracle seeks strictly beyond the last returned key.
pub(super) fn check_interleaved_scans(seed: u64) -> RunResult<()> {
    use super::workload::{Rng, key, value};
    use crate::{
        StorageOptions,
        filesystem::{FileSystem, OpenMode, memory::MemoryFs},
    };
    use std::{ops::Bound, path::Path};

    let mut rng = Rng::new(seed);
    let storage = Storage::open_in(
        FileSystem::Memory(MemoryFs::default()),
        Path::new("cursor.db"),
        StorageOptions { cache_frames: 16 },
        OpenMode::CreateNew,
    )?;
    let mut model = Contents::new();
    let root = storage.write(|tx| {
        let root = tx.create_tree()?;
        for i in 0..64 {
            let k = key(i * 2);
            let v = value(360, rng.next());
            tx.insert(root, &k, &v)?;
            model.insert(k, v);
        }
        Ok(root)
    })?;
    for direction in [Direction::Forward, Direction::Reverse] {
        let tree = storage.tree(root)?;
        let mut scan = tree.scan(KeyBounds::all(), direction);
        let mut last = Bound::Unbounded;
        loop {
            let expected = match direction {
                Direction::Forward => model.range((last, Bound::Unbounded)).next(),
                Direction::Reverse => model.range((Bound::Unbounded, last)).next_back(),
            };
            let actual = scan.next_record()?;
            if actual.as_ref().map(|r| (r.key(), r.value()))
                != expected.map(|(k, v)| (k.as_slice(), v.as_slice()))
            {
                return Err(RunError::Mismatch(format!("stale {direction:?} scan after edit")));
            }
            let Some(row) = actual else { break };
            last = Bound::Excluded(row.key().to_vec());

            let k = key(rng.below(128));
            let mut tx = storage.begin()?;
            let edit = if model.contains_key(&k) {
                tx.delete(root, &k)?;
                None
            } else {
                let v = value(480, rng.next());
                tx.insert(root, &k, &v)?;
                Some(v)
            };
            if rng.chance(3) {
                tx.rollback()?;
            } else {
                tx.commit()?;
                if let Some(v) = edit {
                    model.insert(k, v);
                } else {
                    model.remove(&k);
                }
            }
        }
    }
    Ok(())
}

fn check_payload_limits(storage: &Storage) -> RunResult<()> {
    use crate::error::{LimitExceededError, StorageError};

    let root = storage.write(|tx| {
        let root = tx.create_tree()?;
        tx.insert(root, &[], &[])?;
        for total in [511u16, 512, 513, 65_535] {
            let key = total.to_be_bytes();
            tx.insert(root, &key, &vec![0x42; usize::from(total) - key.len()])?;
        }
        Ok(root)
    })?;
    let tree = storage.tree(root)?;
    let mut scan = tree.scan(KeyBounds::all(), Direction::Forward);
    for total in [0, 511, 512, 513, 65_535] {
        if scan.next_record()?.is_none_or(|record| {
            record.key().len() + record.value().len() != total
                || record.value().iter().any(|&byte| byte != 0x42)
        }) {
            return Err(RunError::Mismatch(format!("failed to read payload size {total}")));
        }
    }
    let too_large = storage.write(|tx| tx.insert(root, b"!", &vec![0x42; 65_535]));
    if scan.next_record()?.is_some()
        || !matches!(
            too_large,
            Err(StorageError::LimitExceeded(LimitExceededError::CellTooLarge { .. }))
        )
    {
        return Err(RunError::Mismatch("storage accepted an oversized payload".into()));
    }
    Ok(())
}
