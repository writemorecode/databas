use std::{collections::BTreeMap, io::SeekFrom, path::Path};

use crc::{CRC_32_ISO_HDLC, Crc};
use thiserror::Error;

use crate::database_header::{DATABASE_HEADER_PAGE_ID, DatabaseHeader, missing_header};
use crate::disk_format::PageTrailer;
use crate::doublewrite::{Doublewrite, StagedDoublewrite, write_home};
use crate::error::StorageResult;
use crate::filesystem::{File, FileSystem, OpenMode};
use crate::page_recovery::PageRecovery;
use crate::{PAGE_SIZE, PageId};

const CRC32: Crc<u32> = Crc::<u32>::new(&CRC_32_ISO_HDLC);

#[derive(Debug, Error)]
pub enum DiskManagerError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("invalid page id: {page_id}")]
    InvalidPageId { page_id: PageId },
    #[error("invalid file size (not multiple of page size): {size}")]
    InvalidFileSize { size: u64 },
    #[error("page {page_id} CRC32 mismatch: stored {expected:#010x}, computed {actual:#010x}")]
    ChecksumMismatch { page_id: PageId, expected: u32, actual: u32 },
}

pub type DiskManagerResult<T> = Result<T, DiskManagerError>;

/// A checked bootstrap and its staged prefix. Preparation must not change either file.
pub struct PendingRepair {
    file: File,
    protection: StagedDoublewrite,
    latest: BTreeMap<PageId, [u8; PAGE_SIZE]>,
    home_len: u64,
    required_len: u64,
}

/// Bootstrap reads run under the same exclusive lock that the page file owns.
pub struct LockedFile {
    file: File,
    home_len: u64,
}

/// Independent positional cursor, validated under the writer lease.
/// Cache ownership excludes writes to this page until the load is published.
pub struct PageRead(File, PageId);

impl PageRead {
    pub async fn execute(mut self, buf: &mut [u8; PAGE_SIZE]) -> DiskManagerResult<()> {
        read_home(&mut self.0, self.1, buf).await?;
        verify_checksum(self.1, buf)?;
        PageTrailer::view_mut(buf).checksum.set(0);
        Ok(())
    }
}

pub struct PageFile {
    file: File,
    page_count: u64,
    protection: Doublewrite,
}

impl LockedFile {
    pub(crate) async fn open(
        fs: &FileSystem,
        path: &Path,
        mode: OpenMode,
    ) -> DiskManagerResult<Self> {
        let file = fs.open(path, mode).await?;
        file.try_lock().await?;
        let home_len = file.len().await?;
        Ok(Self { file, home_len })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.home_len == 0
    }

    pub(crate) async fn create(self, fs: &FileSystem, path: &Path) -> DiskManagerResult<PageFile> {
        debug_assert!(self.is_empty());
        let protection = Doublewrite::create(fs, path, &self.file).await?;
        Ok(PageFile { file: self.file, page_count: 0, protection })
    }

    pub(crate) async fn identity(&self) -> std::io::Result<[u8; 16]> {
        self.file.identity().await
    }

    pub(crate) async fn prepare(
        mut self,
        fs: &FileSystem,
        path: &Path,
    ) -> StorageResult<PendingRepair> {
        let home_len = self.home_len;
        if home_len == 0 {
            return Err(missing_header());
        }
        let complete_pages = home_len / PAGE_SIZE as u64;
        let short_tail = !home_len.is_multiple_of(PAGE_SIZE as u64);
        let mut home = [0; PAGE_SIZE];
        let home_checksum = if complete_pages > 0 {
            read_home(&mut self.file, DATABASE_HEADER_PAGE_ID, &mut home).await?;
            let checksum = verify_checksum(DATABASE_HEADER_PAGE_ID, &home);
            if checksum.is_ok() {
                // A staged copy must never mask an intact, incompatible database.
                DatabaseHeader::validate_page(&home)?;
            }
            checksum
        } else {
            Err(DiskManagerError::InvalidFileSize { size: home_len })
        };
        let Some(mut protection) = StagedDoublewrite::open(fs, path, &self.file).await? else {
            if short_tail {
                return Err(DiskManagerError::InvalidFileSize { size: home_len }.into());
            }
            // Legacy formats predate the checksum and bootstrap sidecar.
            DatabaseHeader::validate_page(&home)?;
            return Err(missing_doublewrite().into());
        };
        let mut latest = BTreeMap::new();
        let mut required_len = home_len;
        // Validate even superseded slots. Installing intermediate versions would
        // expose them to a second crash during repair.
        for (id, image) in protection.pending().await? {
            verify_checksum(id, &image)?;
            if id == DATABASE_HEADER_PAGE_ID {
                DatabaseHeader::validate_page(&image)?;
            }
            required_len = required_len.max(page_end(id)?);
            if latest.get(&id).is_none_or(|prior| version(&image) >= version(prior)) {
                latest.insert(id, image);
            }
        }
        if short_tail && !latest.contains_key(&complete_pages) {
            return Err(DiskManagerError::InvalidFileSize { size: home_len }.into());
        }
        if !latest.contains_key(&DATABASE_HEADER_PAGE_ID) {
            home_checksum?;
        }
        Ok(PendingRepair { file: self.file, protection, latest, home_len, required_len })
    }
}

impl PendingRepair {
    pub(crate) async fn install(self) -> DiskManagerResult<PageFile> {
        let Self { mut file, protection, latest, home_len, required_len } = self;
        let complete_pages = home_len / PAGE_SIZE as u64;
        if required_len > home_len {
            file.set_len(required_len).await?;
        }
        let mut home = [0; PAGE_SIZE];
        for (id, image) in latest {
            if id < complete_pages {
                read_home(&mut file, id, &mut home).await?;
                if verify_checksum(id, &home).is_ok()
                    && (version(&home) > version(&image) || home == image)
                {
                    continue;
                }
            }
            // Equal stamps can contain different bytes. The last staged
            // image wins the tie, including bitmap writes at one commit LSN.
            write_home(&mut file, id, &image).await?;
        }
        let protection = protection.install(&file).await?;
        Ok(PageFile { file, page_count: required_len / PAGE_SIZE as u64, protection })
    }
}

impl PageFile {
    pub(crate) fn page_count(&self) -> u64 {
        self.page_count
    }

    pub(crate) async fn ensure_page_exists(&mut self, page_id: PageId) -> DiskManagerResult<()> {
        if page_id < self.page_count {
            return Ok(());
        }

        let new_file_size = page_end(page_id)?;
        self.file.set_len(new_file_size).await?;
        let first_new_page = self.page_count;
        self.page_count = page_id + 1;
        for id in first_new_page..=page_id {
            self.write_page(id, &[0; PAGE_SIZE]).await?;
        }
        self.sync().await
    }

    pub(crate) async fn sync(&mut self) -> DiskManagerResult<()> {
        Ok(self.protection.sync(&self.file).await?)
    }

    /// Extends the database file by one page.
    /// Returns page ID of the new page.
    pub(crate) async fn new_page(&mut self, image: &[u8; PAGE_SIZE]) -> DiskManagerResult<PageId> {
        let page_id = self.page_count;
        let new_file_size = page_end(page_id)?;
        self.file.set_len(new_file_size).await?;
        self.page_count += 1;
        self.write_page(page_id, image).await?;
        Ok(page_id)
    }

    /// Verify a disk page and return the logical image (with a zero footer).
    pub(crate) async fn read_page(
        &mut self,
        page_id: PageId,
        buf: &mut [u8; PAGE_SIZE],
    ) -> DiskManagerResult<()> {
        self.protection.ensure_healthy()?;
        self.check_extent(page_id)?;
        read_home(&mut self.file, page_id, buf).await?;
        verify_checksum(page_id, buf)?;
        PageTrailer::view_mut(buf).checksum.set(0);
        Ok(())
    }

    pub(crate) fn prepare_read(&self, page_id: PageId) -> DiskManagerResult<PageRead> {
        self.protection.ensure_healthy()?;
        self.check_extent(page_id)?;
        Ok(PageRead(self.file.clone(), page_id))
    }

    fn check_extent(&self, page_id: PageId) -> DiskManagerResult<()> {
        if page_id >= self.page_count {
            return Err(DiskManagerError::InvalidPageId { page_id });
        }
        Ok(())
    }

    /// Write page buffer `buf` to page `page_id`.
    pub(crate) async fn write_page(
        &mut self,
        page_id: PageId,
        buf: &[u8; PAGE_SIZE],
    ) -> DiskManagerResult<()> {
        self.check_extent(page_id)?;
        debug_assert_eq!(PageTrailer::view(buf).checksum.get(), 0);
        let mut page = *buf;
        let checksum = checksum(page_id, &page);
        PageTrailer::view_mut(&mut page).checksum.set(checksum);

        Ok(self.protection.write_page(&mut self.file, page_id, &page).await?)
    }
}

async fn read_home(
    file: &mut File,
    page: PageId,
    buffer: &mut [u8; PAGE_SIZE],
) -> DiskManagerResult<()> {
    file.seek(SeekFrom::Start(page * PAGE_SIZE as u64))?;
    file.read_exact(buffer).await?;
    Ok(())
}

fn checksum(page_id: PageId, page: &[u8; PAGE_SIZE]) -> u32 {
    let mut digest = CRC32.digest();
    digest.update(&page_id.to_le_bytes());
    digest.update(&page[..PageTrailer::CHECKSUM_OFFSET]);
    digest.finalize()
}

fn verify_checksum(page_id: PageId, buf: &[u8; PAGE_SIZE]) -> DiskManagerResult<()> {
    let expected = PageTrailer::view(buf).checksum.get();
    let actual = checksum(page_id, buf);
    if expected != actual {
        return Err(DiskManagerError::ChecksumMismatch { page_id, expected, actual });
    }
    Ok(())
}

pub fn page_end(page_id: PageId) -> DiskManagerResult<u64> {
    page_id
        .checked_add(1)
        .and_then(|count| count.checked_mul(PAGE_SIZE as u64))
        .ok_or(DiskManagerError::InvalidPageId { page_id })
}

// PageInit LSN orders data-page incarnations. On page zero and the other
// fixed-address bitmaps the incarnation is zero, so only the page LSN varies.
fn version(page: &[u8; PAGE_SIZE]) -> (crate::Lsn, crate::Lsn) {
    let PageRecovery { incarnation, lsn } = PageRecovery::read(page);
    (incarnation, lsn)
}

pub fn missing_doublewrite() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, "missing database doublewrite sidecar")
}
