//! Bounded doublewrite protection for one database file.
//!
//! Slots are appended and synced before their corresponding home writes. All
//! occupied slots stay reserved until a successful home-file sync, followed by
//! synced retirement of the entire batch. Startup validates the staged prefix
//! in append order. PageFile selects one snapshot per address and compares
//! its recovery trailer only with a checksum-verified home trailer. An incomplete
//! staging suffix cannot have authorized home I/O. Slot checksums cover both
//! the destination and data.
//!
//! Home writes are no-force until an explicit sync or the batch fills. Staging
//! currently syncs each slot; grouping those syncs is a later optimization.
//! This protects torn home writes, not arbitrary corruption. PageFile seals
//! each immutable snapshot (including its incarnation and page LSN) with an
//! address-bound checksum before staging.

use std::{io::SeekFrom, mem::offset_of, path::Path};

use crc::{CRC_32_ISO_HDLC, Crc};
use zerocopy::byteorder::little_endian::{U16, U32, U64};
use zerocopy::{FromBytes, FromZeros, Immutable, IntoBytes, KnownLayout, Unaligned};

use crate::filesystem::{File, FileSystem, OpenMode};
use crate::{PAGE_SIZE, PageId, database_header::FORMAT_VERSION};

const CRC: Crc<u32> = Crc::<u32>::new(&CRC_32_ISO_HDLC);
const MAGIC: &[u8; 8] = b"DBDBLWR\0";
const SLOT_MAGIC: &[u8; 8] = b"DBSTAGE\0";
const VERSION: u16 = 1;
const HEADER_LEN: usize = size_of::<DoublewriteHeader>();
const SLOT_LEN: usize = size_of::<DoublewriteSlot>();
const MAX_SLOTS: usize = 32;

#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
struct DoublewriteHeader {
    magic: [u8; 8],
    version: U16,
    database_version: U16,
    reserved_before_identity: [u8; 4],
    identity: [u8; 16],
    reserved: [u8; 28],
    checksum: U32,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
struct DoublewriteSlotHeader {
    magic: [u8; 8],
    page_id: U64,
    page_size: U64,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
struct DoublewriteSlot {
    header: DoublewriteSlotHeader,
    page: [u8; PAGE_SIZE],
    checksum: U32,
}

const _: () = {
    assert!(HEADER_LEN == 64);
    assert!(offset_of!(DoublewriteHeader, version) == 8);
    assert!(offset_of!(DoublewriteHeader, database_version) == 10);
    assert!(offset_of!(DoublewriteHeader, identity) == 16);
    assert!(offset_of!(DoublewriteHeader, checksum) == 60);
    assert!(offset_of!(DoublewriteSlotHeader, page_id) == 8);
    assert!(offset_of!(DoublewriteSlotHeader, page_size) == 16);
    assert!(offset_of!(DoublewriteSlot, page) == 24);
    assert!(offset_of!(DoublewriteSlot, checksum) == 24 + PAGE_SIZE);
    assert!(SLOT_LEN == 24 + PAGE_SIZE + 4);
};

impl DoublewriteSlot {
    fn checksum(&self) -> u32 {
        CRC.checksum(&self.as_bytes()[..offset_of!(Self, checksum)])
    }
}

type PendingPages = Vec<(PageId, [u8; PAGE_SIZE])>;

pub struct StagedDoublewrite(File);

enum Batch {
    Open(usize),
    Failed,
}

pub struct Doublewrite {
    file: File,
    batch: Batch,
}

impl Doublewrite {
    pub(crate) async fn create(
        fs: &FileSystem,
        path: &Path,
        database: &File,
    ) -> std::io::Result<Self> {
        let header = header(database.identity().await?);
        let sidecar = path.with_added_extension("doublewrite");
        let mut file = fs.open(&sidecar, OpenMode::CreateNew).await?;
        file.write_all(header.as_bytes()).await?;
        file.sync_all().await?;
        fs.sync_parent(&sidecar).await?;
        Ok(Self { file, batch: Batch::Open(0) })
    }

    pub(crate) fn ensure_healthy(&self) -> std::io::Result<()> {
        self.occupied().map(|_| ())
    }

    fn occupied(&self) -> std::io::Result<usize> {
        match self.batch {
            Batch::Open(occupied) => Ok(occupied),
            Batch::Failed => {
                Err(std::io::Error::other("doublewrite is poisoned; reopen the database"))
            }
        }
    }

    pub(crate) async fn write_page(
        &mut self,
        home: &mut File,
        page_id: PageId,
        page: &[u8; PAGE_SIZE],
    ) -> std::io::Result<()> {
        if self.occupied()? == MAX_SLOTS {
            self.sync(home).await?;
        }
        let slot = self.occupied()?;
        self.batch = Batch::Failed;
        self.stage(slot, page_id, page).await?;
        write_home(home, page_id, page).await?;
        self.batch = Batch::Open(slot + 1);
        Ok(())
    }

    pub(crate) async fn sync(&mut self, home: &File) -> std::io::Result<()> {
        if self.occupied()? == 0 {
            return home.sync_all().await;
        }
        self.batch = Batch::Failed;
        home.sync_all().await?;
        retire(&self.file).await?;
        self.batch = Batch::Open(0);
        Ok(())
    }

    async fn stage(
        &mut self,
        slot: usize,
        page_id: PageId,
        page: &[u8; PAGE_SIZE],
    ) -> std::io::Result<()> {
        let mut staged = DoublewriteSlot {
            header: DoublewriteSlotHeader {
                magic: *SLOT_MAGIC,
                page_id: U64::new(page_id),
                page_size: U64::new(PAGE_SIZE as u64),
            },
            page: *page,
            checksum: U32::new(0),
        };
        staged.checksum.set(staged.checksum());
        self.file.seek(SeekFrom::Start((HEADER_LEN + slot * SLOT_LEN) as u64))?;
        self.file.write_all(staged.as_bytes()).await?;
        self.file.sync_all().await?;
        Ok(())
    }
}

impl StagedDoublewrite {
    pub(crate) async fn open(
        fs: &FileSystem,
        path: &Path,
        database: &File,
    ) -> std::io::Result<Option<Self>> {
        let sidecar = path.with_added_extension("doublewrite");
        let mut file = match fs.open(&sidecar, OpenMode::Existing).await {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        if database.len().await? == 0 {
            // Do not resurrect a truncated database at a reused pathname/inode.
            return Err(invalid("empty database with existing doublewrite bootstrap"));
        }
        let mut actual = [0; HEADER_LEN];
        file.read_exact(&mut actual).await?;
        if actual != header(database.identity().await?).as_bytes() {
            return Err(invalid("incompatible or foreign doublewrite header"));
        }
        Ok(Some(Self(file)))
    }

    /// Validate a contiguous prefix before repairing anything. Later retained
    /// sectors after an incomplete slot are not evidence of durable staging.
    pub(crate) async fn pending(&mut self) -> std::io::Result<PendingPages> {
        let len = self.0.len().await?;
        // Bound scanning/allocation independently of an untrusted crash-tail
        // length. No home write can be authorized by a slot beyond MAX_SLOTS.
        let complete_slots =
            (len.saturating_sub(HEADER_LEN as u64) / SLOT_LEN as u64).min(MAX_SLOTS as u64);
        let mut pending = Vec::new();
        self.0.seek(SeekFrom::Start(HEADER_LEN as u64))?;
        let mut staged = DoublewriteSlot::new_zeroed();
        for _ in 0..complete_slots {
            self.0.read_exact(staged.as_mut_bytes()).await?;
            if staged.checksum() != staged.checksum.get() {
                break;
            }
            if &staged.header.magic != SLOT_MAGIC
                || staged.header.page_size.get() != PAGE_SIZE as u64
            {
                return Err(invalid("invalid doublewrite slot descriptor"));
            }
            pending.push((staged.header.page_id.get(), staged.page));
        }
        Ok(pending)
    }

    /// Publish repaired home images before releasing their staged copies.
    pub(crate) async fn install(self, home: &File) -> std::io::Result<Doublewrite> {
        home.sync_all().await?;
        retire(&self.0).await?;
        Ok(Doublewrite { file: self.0, batch: Batch::Open(0) })
    }
}

async fn retire(file: &File) -> std::io::Result<()> {
    file.set_len(HEADER_LEN as u64).await?;
    file.sync_all().await
}

pub async fn write_home(
    file: &mut File,
    page_id: PageId,
    bytes: &[u8; PAGE_SIZE],
) -> std::io::Result<()> {
    file.seek(SeekFrom::Start(page_id * PAGE_SIZE as u64))?;
    file.write_all(bytes).await
}

fn header(identity: [u8; 16]) -> DoublewriteHeader {
    let mut header = DoublewriteHeader {
        magic: *MAGIC,
        version: U16::new(VERSION),
        database_version: U16::new(FORMAT_VERSION),
        reserved_before_identity: [0; 4],
        identity,
        reserved: [0; 28],
        checksum: U32::new(0),
    };
    let checksum = CRC.checksum(&header.as_bytes()[..offset_of!(DoublewriteHeader, checksum)]);
    header.checksum.set(checksum);
    header
}

fn invalid(message: &'static str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, message)
}
