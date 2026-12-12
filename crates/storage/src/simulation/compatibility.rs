//! Exercise startup's format gates on the simulated device, with repair slots
//! occupied. A rejected open must preserve both bytes and absent names.

use std::{
    io::{Read, Write},
    path::Path,
};

use crate::{
    PAGE_SIZE, Storage, StorageOptions,
    database_header::FORMAT_VERSION,
    disk_manager::LockedFile,
    error::{StorageError, StorageResult},
    filesystem::{FileSystem, OpenMode, memory::MemoryFs},
    log_manager::{LogManagerError, WAL_FILE_HEADER_LEN},
};

use super::{RunError, RunResult};

pub(super) fn check_incompatible_opens() -> RunResult<()> {
    let fs = FileSystem::Memory(MemoryFs::default());
    let target = Path::new("target.db");
    let wal = target.with_added_extension("wal");
    let doublewrite = target.with_added_extension("doublewrite");
    let storage = open(&fs, target, OpenMode::CreateNew)?;
    let root = storage.write(crate::Transaction::create_tree)?;
    drop(storage);
    let original_wal = bytes(&fs, &wal)?;

    let foreign = Path::new("other.db");
    let other = open(&fs, foreign, OpenMode::CreateNew)?;
    other.write(crate::Transaction::create_tree)?;
    let foreign_wal = bytes(&fs, &foreign.with_added_extension("wal"))?;
    other.checkpoint()?;
    let replacement = bytes(&fs, &foreign.with_added_extension("wal"))?;

    // Leave a verified page zero in staging, then tear the home header.
    stage_header(&fs, target, FORMAT_VERSION)?;
    let good_slots = bytes(&fs, &doublewrite)?;
    let mut torn = bytes(&fs, target)?;
    torn[..512].fill(0);
    overwrite(&fs, target, &torn)?;
    let mut unsupported_frame = original_wal.clone();
    unsupported_frame[WAL_FILE_HEADER_LEN + 8..WAL_FILE_HEADER_LEN + 10]
        .copy_from_slice(&u16::MAX.to_le_bytes());
    let mut old_header = original_wal.clone();
    old_header[8..10].copy_from_slice(&8u16.to_le_bytes());
    for incompatible in [foreign_wal.as_slice(), &replacement, &unsupported_frame, &old_header, &[]]
    {
        overwrite(&fs, &wal, incompatible)?;
        require_rejection(&fs, target, OpenMode::Existing)?;
    }
    // An older WAL may consist of just the stable prefix. The version check
    // must win over a short read of the rest of the current header.
    overwrite(&fs, &wal, &old_header[..10])?;
    let error = rejected_open(&fs, target, OpenMode::Existing)?;
    if !matches!(
        &error,
        StorageError::Io(io) if matches!(
            io.get_ref().and_then(|source| source.downcast_ref::<LogManagerError>()),
            Some(LogManagerError::UnsupportedVersion { actual: 8, .. })
        )
    ) {
        return Err(RunError::Mismatch(format!("wrong error for short older WAL: {error}")));
    }

    // Conversely, a foreign doublewrite must not cause an otherwise
    // recoverable WAL tail to be truncated.
    let mut torn_wal = original_wal;
    torn_wal.push(0);
    overwrite(&fs, &wal, &torn_wal)?;
    overwrite(&fs, &doublewrite, &bytes(&fs, &foreign.with_added_extension("doublewrite"))?)?;
    require_rejection(&fs, target, OpenMode::Existing)?;
    overwrite(&fs, &doublewrite, &good_slots)?;
    open(&fs, target, OpenMode::Existing)?.validate_tree_page_formats(root.into())?;

    // A staged header cannot override an intact incompatible home, nor may
    // an incompatible staged header be installed over a good home. With the
    // WAL absent, even creating an empty header would violate read-only open.
    let good_home = bytes(&fs, target)?;
    stage_header(&fs, target, FORMAT_VERSION - 1)?;
    let incompatible_slots = bytes(&fs, &doublewrite)?;
    fs.rename(&wal, Path::new("saved.wal")).map_err(StorageError::from)?;
    overwrite(&fs, &doublewrite, &good_slots)?;
    require_rejection(&fs, target, OpenMode::Create)?;
    overwrite(&fs, target, &good_home)?;
    overwrite(&fs, &doublewrite, &incompatible_slots)?;
    require_rejection(&fs, target, OpenMode::Existing)?;

    check_short_header(&fs, &foreign_wal)?;

    let fresh = Path::new("fresh.db");
    overwrite(&fs, &fresh.with_added_extension("wal"), &foreign_wal)?;
    require_rejection(&fs, fresh, OpenMode::CreateNew)?;
    require_rejection(&fs, fresh, OpenMode::Create)?;
    overwrite(&fs, fresh, &[])?;
    require_rejection(&fs, fresh, OpenMode::Create)
}

fn check_short_header(fs: &FileSystem, foreign_wal: &[u8]) -> RunResult<()> {
    let path = Path::new("short.db");
    let wal = path.with_added_extension("wal");
    drop(open(fs, path, OpenMode::CreateNew)?);
    let good_wal = bytes(fs, &wal)?;
    stage_header(fs, path, FORMAT_VERSION)?;
    let header = bytes(fs, path)?;
    overwrite(fs, path, &header[..100])?;

    // Even with a usable staged header, no extension or retirement before WAL preflight.
    overwrite(fs, &wal, foreign_wal)?;
    require_rejection(fs, path, OpenMode::Existing)?;
    overwrite(fs, &wal, &good_wal)?;
    drop(open(fs, path, OpenMode::Existing)?);
    if bytes(fs, path)? != header {
        return Err(RunError::Mismatch("short page zero not restored from staging".into()));
    }

    // With staging retired, a short but plausible header prefix is not enough.
    // Preparation must reject it before the otherwise recoverable WAL tail is truncated.
    overwrite(fs, path, &header[..100])?;
    let mut torn_wal = good_wal;
    torn_wal.push(0);
    overwrite(fs, &wal, &torn_wal)?;
    require_rejection(fs, path, OpenMode::Create)
}

fn stage_header(fs: &FileSystem, path: &Path, version: u16) -> StorageResult<()> {
    let mut disk = LockedFile::open(fs, path, OpenMode::Existing)?.prepare(fs, path)?.install()?;
    let mut header = [0; PAGE_SIZE];
    disk.read_page(0, &mut header)?;
    header[8..10].copy_from_slice(&version.to_le_bytes());
    disk.write_page(0, &header)?;
    Ok(())
}

fn open(fs: &FileSystem, path: &Path, mode: OpenMode) -> StorageResult<Storage> {
    Storage::open_in(fs.clone(), path, StorageOptions { cache_frames: 16 }, mode)
}

fn require_rejection(fs: &FileSystem, path: &Path, mode: OpenMode) -> RunResult<()> {
    rejected_open(fs, path, mode).map(drop)
}

fn rejected_open(fs: &FileSystem, path: &Path, mode: OpenMode) -> RunResult<StorageError> {
    let snapshot = || -> StorageResult<Vec<_>> {
        [
            path.to_owned(),
            path.with_added_extension("wal"),
            path.with_added_extension("doublewrite"),
            path.with_added_extension("wal.checkpoint"),
        ]
        .iter()
        .map(|p| fs.exists(p)?.then(|| bytes(fs, p)).transpose())
        .collect()
    };
    let before = snapshot()?;
    match open(fs, path, mode) {
        Err(error) if snapshot()? == before => Ok(error),
        _ => Err(RunError::Mismatch(format!(
            "incompatible {mode:?} of {} accepted or modified files",
            path.display()
        ))),
    }
}

fn bytes(fs: &FileSystem, path: &Path) -> StorageResult<Vec<u8>> {
    let mut bytes = Vec::new();
    fs.open(path, OpenMode::Existing)?.read_to_end(&mut bytes)?;
    Ok(bytes)
}

fn overwrite(fs: &FileSystem, path: &Path, bytes: &[u8]) -> StorageResult<()> {
    fs.open(path, OpenMode::Truncate)?.write_all(bytes)?;
    Ok(())
}

pub(super) fn check_baseline_images() -> RunResult<()> {
    use crate::filesystem::memory::MemoryFs;

    let rows = [
        (b"a".to_vec(), vec![0x67; 87]),
        (b"b".to_vec(), vec![0x42; 511]),
        (b"c".to_vec(), vec![0x55; 5400]),
    ];
    let retained = (1..=6).map(|key| (vec![key], vec![0x5c; 499]));
    let cases = [
        (
            "checkpoint",
            "corpus.db",
            &include_bytes!("fixtures/checkpoint.image")[..],
            rows.clone().into_iter().collect(),
        ),
        (
            "loser",
            "corpus.db",
            &include_bytes!("fixtures/loser.image")[..],
            rows.clone().into_iter().collect(),
        ),
        (
            "multirecord",
            "corpus.db",
            &include_bytes!("fixtures/multirecord.image")[..],
            rows.into_iter().collect(),
        ),
        (
            "retained CLR",
            "restart.db",
            &include_bytes!("fixtures/retained-clr.image")[..],
            retained.collect(),
        ),
    ];
    for (name, path, archive, expected) in cases {
        let device = MemoryFs::from_durable_fixture(archive).map_err(StorageError::from)?;
        let fs = FileSystem::Memory(device);
        let path = Path::new(path);
        if name == "multirecord" {
            crate::log_manager::verify_baseline_frame(&fs, path)?;
        }
        let mut expected = vec![expected];
        let storage = open(&fs, path, OpenMode::Existing)?;
        super::oracle::reconcile(&storage, &[1.try_into()?], &mut expected, None)?;
        storage.checkpoint()?;
        drop(storage);
        let storage = open(&fs, path, OpenMode::Existing)?;
        super::oracle::reconcile(&storage, &[1.try_into()?], &mut expected, None)?;
    }
    super::doublewrite::check_baseline_image()
}

pub(super) fn check_malformed_pages() -> RunResult<()> {
    use crate::{
        PAGE_SIZE, Transaction,
        error::CorruptionKind,
        page::{RawLeaf, Read},
    };

    let fs = MemoryFs::default();
    let path = Path::new("malformed.db");
    let storage = open(&FileSystem::Memory(fs.clone()), path, OpenMode::CreateNew)?;
    let root = storage.write(Transaction::create_tree)?;
    storage.write(|tx| tx.insert(root, b"key", &[0x35; 9000]))?;
    storage.checkpoint()?;
    let image = storage.simulation_page(root.into())?;
    let leaf = RawLeaf::<Read<'_>>::open(&image).map_err(StorageError::from)?;
    let overflow = leaf
        .cell(0)
        .map_err(StorageError::from)?
        .first_overflow_page_id
        .ok_or_else(|| RunError::Mismatch("missing overflow setup".into()))?;
    drop(storage);

    // Corrupt the historical byte positions independently of the layout types.
    const KIND_OFFSET: usize = 0;
    const FIRST_SLOT_OFFSET: usize = 26;
    const SLOT_COUNT_OFFSET: usize = 2;
    for (page, offset, byte) in [
        (root.into(), KIND_OFFSET, u8::MAX),
        (root.into(), FIRST_SLOT_OFFSET, 0),
        (overflow, SLOT_COUNT_OFFSET, 1),
    ] {
        let device = FileSystem::Memory(fs.fork_for_recovery());
        let mut disk = LockedFile::open(&device, path, OpenMode::Existing)
            .map_err(StorageError::from)?
            .prepare(&device, path)?
            .install()
            .map_err(StorageError::from)?;
        let mut image = [0; PAGE_SIZE];
        disk.read_page(page, &mut image).map_err(StorageError::from)?;
        if offset == FIRST_SLOT_OFFSET {
            image[offset..offset + 2].fill(0);
        } else {
            image[offset] = byte;
        }
        disk.write_page(page, &image).map_err(StorageError::from)?;
        disk.sync().map_err(StorageError::from)?;
        drop(disk);

        let storage = open(&device, path, OpenMode::Existing)?;
        let result = storage.validate_tree_page_formats(root.into());
        let Err(StorageError::Corruption(error)) = result else {
            return Err(RunError::Mismatch(format!("accepted malformed page {page}: {result:?}")));
        };
        let expected = match offset {
            KIND_OFFSET => matches!(error.kind, CorruptionKind::UnknownPageKind { .. }),
            FIRST_SLOT_OFFSET => matches!(error.kind, CorruptionKind::SlotOffsetOutOfBounds),
            _ => matches!(error.kind, CorruptionKind::InvalidOverflowHeader),
        };
        if !expected || error.page_id != Some(page) {
            return Err(RunError::Mismatch(format!("wrong page diagnostic for {page}: {error}")));
        }
    }
    Ok(())
}
