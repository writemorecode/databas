use crate::{Direction, KeyBounds, PageId, Storage, Tree};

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
    roots: &[PageId],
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
        let reader = storage.tree((*root).try_into()?)?;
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
    let mut writer = storage.create_tree()?;
    let root = writer.root_page_id().try_into()?;
    let tree = storage.tree(root)?;
    let mut empty = tree.scan(KeyBounds::all(), Direction::Forward);
    if empty.next_record()?.is_some() {
        return Err(RunError::Mismatch("empty tree produced a row".into()));
    }

    let prefix = vec![b'x'; 800];
    let keys: Vec<_> = (0..=4).map(|i| [&prefix[..], &[i]].concat()).collect();
    for index in [0, 2, 4] {
        writer.insert(&keys[index], b"old")?;
    }
    let long_value = vec![0x4d; 9000];
    for (direction, expected) in [(Direction::Forward, [2, 4]), (Direction::Reverse, [2, 0])] {
        writer.update(&keys[2], b"old")?;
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
        writer.update(&keys[2], &long_value)?;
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

    let txn = storage.begin_transaction()?;
    storage.transaction_destroy_tree(txn, root.into())?;
    storage.commit_transaction(txn)?;
    let mut replacement = storage.create_tree()?;
    replacement.insert(b"replacement", b"new")?;
    if replacement.root_page_id() != u64::from(root) || tree.get(b"replacement").is_ok() {
        return Err(RunError::Mismatch("stale tree reader accepted the replacement root".into()));
    }
    if empty.next_record()?.is_some() {
        return Err(RunError::Mismatch("exhausted scan resumed after root reuse".into()));
    }
    Ok(())
}
