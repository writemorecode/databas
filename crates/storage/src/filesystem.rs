//! Cursor adapters for WAL codecs, page files and recovery. Cursors are
//! private to an adapter; workers only ever receive absolute offsets.
pub use crate::io::OpenMode;
use crate::io::{Completion, Device, Handle, IoEngine, Request, ThreadPoolIoEngine};
use std::{
    io::{self, SeekFrom},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
pub mod memory;

#[derive(Clone, Debug)]
pub struct FileSystem {
    engine: Arc<dyn IoEngine>,
    interrupted: Arc<AtomicBool>,
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid I/O completion")
}

impl FileSystem {
    pub fn new(engine: Arc<dyn IoEngine>) -> Self {
        Self { engine, interrupted: Arc::default() }
    }
    pub fn threaded() -> io::Result<Self> {
        Ok(Self::new(Arc::new(ThreadPoolIoEngine::new(&Device::Os, 4, 64)?)))
    }
    pub fn memory() -> Self {
        Self::new(Arc::new(memory::MemoryFs::default()))
    }
    async fn request(&self, request: Request) -> io::Result<Completion> {
        if self.interrupted.load(Ordering::Acquire) {
            return Err(io::Error::other(
                "I/O interrupted during a file mutation; reopen database",
            ));
        }
        // An admitted write can still take effect after its waiter disappears.
        // Do not let a retry overtake it or reuse the same staging file.
        let mutating = matches!(
            request,
            Request::WriteAt(..)
                | Request::Rename(..)
                | Request::SetLen(..)
                | Request::Open(_, OpenMode::Truncate | OpenMode::CreateNew | OpenMode::Create)
        );
        let result = self.engine.submit(request);
        if mutating {
            crate::cancellation::on_cancel(result, || {
                self.interrupted.store(true, Ordering::Release)
            })
            .await
        } else {
            result.await
        }
    }
    async fn execute(&self, request: Request) -> io::Result<()> {
        match self.request(request).await? {
            Completion::Done => Ok(()),
            _ => Err(invalid()),
        }
    }
    pub async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<File> {
        match self.request(Request::Open(path.to_owned(), mode)).await? {
            Completion::File(handle) => Ok(File { fs: self.clone(), handle, pos: 0 }),
            _ => Err(invalid()),
        }
    }
    pub async fn exists(&self, path: &Path) -> io::Result<bool> {
        match self.request(Request::Exists(path.to_owned())).await? {
            Completion::Exists(b) => Ok(b),
            _ => Err(invalid()),
        }
    }
    pub async fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.execute(Request::Rename(from.to_owned(), to.to_owned())).await
    }
    pub async fn sync_parent(&self, path: &Path) -> io::Result<()> {
        self.execute(Request::SyncParent(path.to_owned())).await
    }
}

#[derive(Debug, Clone)]
pub struct File {
    fs: FileSystem,
    handle: Handle,
    pos: u64,
}
impl File {
    pub async fn len(&self) -> io::Result<u64> {
        match self.fs.request(Request::Len(self.handle.clone())).await? {
            Completion::Len(len) => Ok(len),
            _ => Err(invalid()),
        }
    }
    pub async fn identity(&self) -> io::Result<[u8; 16]> {
        match self.fs.request(Request::Identity(self.handle.clone())).await? {
            Completion::Identity(id) => Ok(id),
            _ => Err(invalid()),
        }
    }
    pub async fn try_lock(&self) -> io::Result<()> {
        self.fs.execute(Request::Lock(self.handle.clone())).await
    }
    pub async fn set_len(&self, len: u64) -> io::Result<()> {
        self.fs.execute(Request::SetLen(self.handle.clone(), len)).await
    }
    pub async fn sync_all(&self) -> io::Result<()> {
        self.fs.execute(Request::Sync(self.handle.clone())).await
    }
}

impl File {
    pub async fn read_exact(&mut self, mut bytes: &mut [u8]) -> io::Result<()> {
        while !bytes.is_empty() {
            let data = match self
                .fs
                .request(Request::ReadAt(self.handle.clone(), self.pos, bytes.len()))
                .await
            {
                Ok(Completion::Bytes(data)) if data.is_empty() => {
                    return Err(io::ErrorKind::UnexpectedEof.into());
                }
                Ok(Completion::Bytes(data)) => data,
                Ok(_) => return Err(invalid()),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            };
            let (out, tail) = bytes.split_at_mut_checked(data.len()).ok_or_else(invalid)?;
            out.copy_from_slice(&data);
            self.pos = self.pos.checked_add(data.len() as u64).ok_or_else(invalid)?;
            bytes = tail;
        }
        Ok(())
    }
    pub async fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        let end = self.pos.checked_add(bytes.len() as u64).ok_or_else(invalid)?;
        self.fs.execute(Request::WriteAt(self.handle.clone(), self.pos, bytes.to_owned())).await?;
        self.pos = end;
        Ok(())
    }
    pub fn seek(&mut self, pos: SeekFrom) -> io::Result<()> {
        let SeekFrom::Start(offset) = pos else { return Err(io::ErrorKind::InvalidInput.into()) };
        self.pos = offset;
        Ok(())
    }
}
