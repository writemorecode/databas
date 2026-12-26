//! Owned positional requests. A completed write is visible, not necessarily
//! durable. Submit a sync only *after* awaiting every write it must cover.
//! Once admitted, a request runs even if its completion receiver disappears.

pub use crate::filesystem::memory::MemoryFs;
use std::{
    fmt::Debug,
    fs,
    future::Future,
    io::{self, Read, Seek, SeekFrom, Write},
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex},
    thread,
};
use tokio::sync::oneshot;

#[derive(Clone, Copy, Debug)]
pub enum OpenMode {
    Existing,
    Create,
    CreateNew,
    Truncate,
}

/// A request retains the underlying object (including its file lock), not
/// just the path: checkpoint publication can replace the name at any time.
#[derive(Clone, Debug)]
pub struct Handle(Arc<DeviceFile>);

/// Native engines can use the same object and lifetime as the blocking
/// backend. Keep the handle alive until the kernel completes the request.
#[cfg(unix)]
impl Handle {
    pub fn from_file(file: fs::File) -> Self {
        Self(Arc::new(DeviceFile::Os(file)))
    }

    pub fn as_file(&self) -> Option<&fs::File> {
        match &*self.0 {
            DeviceFile::Os(file) => Some(file),
            DeviceFile::Memory(_) => None,
        }
    }
}

#[derive(Debug)]
enum DeviceFile {
    #[cfg(unix)]
    Os(fs::File),
    #[cfg(not(unix))]
    Os(Mutex<fs::File>),
    Memory(Mutex<crate::filesystem::memory::MemoryFile>),
}

#[derive(Debug)]
pub enum Request {
    Open(PathBuf, OpenMode),
    Exists(PathBuf),
    Rename(PathBuf, PathBuf),
    SyncParent(PathBuf),
    Lock(Handle),
    Identity(Handle),
    Len(Handle),
    SetLen(Handle, u64),
    ReadAt(Handle, u64, usize),
    WriteAt(Handle, u64, Vec<u8>),
    Sync(Handle),
}

impl Request {
    pub(crate) fn tear(&self, prefix: usize) -> io::Result<()> {
        if let Self::WriteAt(file, offset, bytes) = self
            && let DeviceFile::Memory(f) = &*file.0
        {
            let mut file = guard(f)?;
            let bytes = &bytes[..prefix.min(bytes.len())];
            write_at(&mut *file, *offset, bytes)?;
            file.tear(*offset, bytes)?;
        }
        Err(io::Error::other("simulated torn write"))
    }
}

#[derive(Debug)]
pub enum Completion {
    File(Handle),
    Exists(bool),
    Identity([u8; 16]),
    Len(u64),
    Bytes(Vec<u8>),
    Done,
}

pub type IoFuture<'a> = Pin<Box<dyn Future<Output = io::Result<Completion>> + Send + 'a>>;

/// Submission is lazy. Dropping before admission can cancel; dropping after
/// admission only discards the reply. A write must complete the entire buffer
/// or report an error. Reads may be short. Metadata operations and barriers
/// are never inferred from queue order. Do not execute blocking syscalls or
/// call back into database algorithms when polling the returned future.
pub trait IoEngine: Debug + Send + Sync {
    fn submit(&self, request: Request) -> IoFuture<'_>;
}

/// The device and the scheduler are independent. Execute is blocking and
/// must only be called by I/O workers (or the in-memory simulation driver).
#[derive(Clone, Debug)]
pub enum Device {
    Os,
    Memory(MemoryFs),
}

impl Device {
    pub fn execute(&self, request: Request) -> io::Result<Completion> {
        use Request::*;
        match request {
            Open(path, mode) => {
                let file = match self {
                    Self::Memory(fs) => DeviceFile::Memory(Mutex::new(fs.open(&path, mode)?)),
                    Self::Os => {
                        let file = fs::OpenOptions::new()
                            .read(true)
                            .write(true)
                            .create(matches!(mode, OpenMode::Create | OpenMode::Truncate))
                            .create_new(matches!(mode, OpenMode::CreateNew))
                            .truncate(matches!(mode, OpenMode::Truncate))
                            .open(path)?;
                        #[cfg(not(unix))]
                        let file = Mutex::new(file);
                        DeviceFile::Os(file)
                    }
                };
                return Ok(Completion::File(Handle(Arc::new(file))));
            }
            Exists(path) => {
                return Ok(Completion::Exists(match self {
                    Self::Os => path.try_exists()?,
                    Self::Memory(fs) => fs.exists(&path),
                }));
            }
            Rename(from, to) => match self {
                Self::Os => fs::rename(from, to)?,
                Self::Memory(fs) => fs.rename(&from, &to)?,
            },
            SyncParent(path) => match self {
                #[cfg(unix)]
                Self::Os => {
                    let parent = path
                        .parent()
                        .filter(|p| !p.as_os_str().is_empty())
                        .unwrap_or_else(|| std::path::Path::new("."));
                    fs::File::open(parent)?.sync_all()?;
                }
                #[cfg(not(unix))]
                Self::Os => {
                    let _ = path;
                }
                Self::Memory(fs) => fs.sync_parent(&path),
            },
            Lock(file) => match &*file.0 {
                DeviceFile::Memory(f) => guard(f)?.try_lock()?,
                #[cfg(unix)]
                DeviceFile::Os(f) => f.try_lock().map_err(io::Error::from)?,
                #[cfg(not(unix))]
                DeviceFile::Os(f) => guard(f)?.try_lock().map_err(io::Error::from)?,
            },
            Identity(file) => {
                return Ok(Completion::Identity(match &*file.0 {
                    DeviceFile::Memory(f) => guard(f)?.identity(),
                    #[cfg(unix)]
                    DeviceFile::Os(f) => {
                        use std::os::unix::fs::MetadataExt;
                        let metadata = f.metadata()?;
                        let mut identity = [0; 16];
                        identity[..8].copy_from_slice(&metadata.dev().to_le_bytes());
                        identity[8..].copy_from_slice(&metadata.ino().to_le_bytes());
                        identity
                    }
                    #[cfg(not(unix))]
                    DeviceFile::Os(_) => return Err(io::ErrorKind::Unsupported.into()),
                }));
            }
            Len(file) => {
                return Ok(Completion::Len(match &*file.0 {
                    DeviceFile::Memory(f) => guard(f)?.len()?,
                    #[cfg(unix)]
                    DeviceFile::Os(f) => f.metadata()?.len(),
                    #[cfg(not(unix))]
                    DeviceFile::Os(f) => guard(f)?.metadata()?.len(),
                }));
            }
            SetLen(file, len) => match &*file.0 {
                DeviceFile::Memory(f) => guard(f)?.set_len(len)?,
                #[cfg(unix)]
                DeviceFile::Os(f) => f.set_len(len)?,
                #[cfg(not(unix))]
                DeviceFile::Os(f) => guard(f)?.set_len(len)?,
            },
            Sync(file) => match &*file.0 {
                DeviceFile::Memory(f) => guard(f)?.sync_all()?,
                #[cfg(unix)]
                DeviceFile::Os(f) => f.sync_all()?,
                #[cfg(not(unix))]
                DeviceFile::Os(f) => guard(f)?.sync_all()?,
            },
            ReadAt(file, offset, len) => {
                let mut bytes = vec![0; len];
                let count = match &*file.0 {
                    DeviceFile::Memory(f) => read_at(&mut *guard(f)?, offset, &mut bytes)?,
                    #[cfg(unix)]
                    DeviceFile::Os(f) => {
                        std::os::unix::fs::FileExt::read_at(f, &mut bytes, offset)?
                    }
                    #[cfg(not(unix))]
                    DeviceFile::Os(f) => read_at(&mut *guard(f)?, offset, &mut bytes)?,
                };
                bytes.truncate(count);
                return Ok(Completion::Bytes(bytes));
            }
            WriteAt(file, offset, bytes) => match &*file.0 {
                DeviceFile::Memory(f) => write_at(&mut *guard(f)?, offset, &bytes)?,
                #[cfg(unix)]
                DeviceFile::Os(f) => std::os::unix::fs::FileExt::write_all_at(f, &bytes, offset)?,
                #[cfg(not(unix))]
                DeviceFile::Os(f) => write_at(&mut *guard(f)?, offset, &bytes)?,
            },
        }
        Ok(Completion::Done)
    }
}

fn guard<T>(m: &Mutex<T>) -> io::Result<std::sync::MutexGuard<'_, T>> {
    m.lock().map_err(|_poisoned| io::Error::other("device file poisoned"))
}
fn read_at(file: &mut (impl Read + Seek), offset: u64, bytes: &mut [u8]) -> io::Result<usize> {
    file.seek(SeekFrom::Start(offset))?;
    file.read(bytes)
}
fn write_at(file: &mut (impl Write + Seek), offset: u64, bytes: &[u8]) -> io::Result<()> {
    file.seek(SeekFrom::Start(offset))?;
    file.write_all(bytes)
}

impl IoEngine for MemoryFs {
    fn submit(&self, request: Request) -> IoFuture<'_> {
        Box::pin(async move { Device::Memory(self.clone()).execute(request) })
    }
}

#[derive(Debug)]
struct Job {
    request: Request,
    reply: oneshot::Sender<io::Result<Completion>>,
}

#[derive(Debug)]
pub struct ThreadPoolIoEngine {
    queue: async_channel::Sender<Job>,
    workers: Vec<thread::JoinHandle<()>>,
}

impl ThreadPoolIoEngine {
    pub fn new(device: &Device, workers: usize, capacity: usize) -> io::Result<Self> {
        if workers == 0 || capacity == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let (queue, receiver) = async_channel::bounded::<Job>(capacity);
        let mut pool = Self { queue, workers: Vec::new() };
        for id in 0..workers {
            let jobs = receiver.clone();
            let device = device.clone();
            pool.workers.push(thread::Builder::new().name(format!("databas-io-{id}")).spawn(
                move || {
                    while let Ok(job) = jobs.recv_blocking() {
                        let result = device.execute(job.request);
                        let _ = job.reply.send(result);
                    }
                },
            )?);
        }
        Ok(pool)
    }

    pub fn shutdown(mut self) -> io::Result<()> {
        self.drain()
    }

    fn drain(&mut self) -> io::Result<()> {
        self.queue.close();
        let mut result = Ok(());
        for worker in self.workers.drain(..) {
            if worker.join().is_err() {
                result = Err(io::Error::other("I/O worker panicked"));
            }
        }
        result
    }
}

impl IoEngine for ThreadPoolIoEngine {
    fn submit(&self, request: Request) -> IoFuture<'_> {
        Box::pin(async move {
            let (reply, result) = oneshot::channel();
            self.queue
                .send(Job { request, reply })
                .await
                .map_err(|_closed| io::Error::other("I/O queue closed"))?;
            result.await.map_err(|_closed| io::Error::other("I/O worker stopped"))?
        })
    }
}

impl Drop for ThreadPoolIoEngine {
    fn drop(&mut self) {
        let _ = self.drain();
    }
}
