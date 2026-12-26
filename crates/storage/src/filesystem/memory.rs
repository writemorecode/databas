//! In-memory filesystem for ephemeral databases.

use std::{
    collections::BTreeMap,
    io,
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
};

use super::OpenMode;

const SECTOR_SIZE: usize = 512;
const MAX_FILE_LEN: usize = 512 * 1024 * 1024;

type FileId = u64;
type Sector = [u8; SECTOR_SIZE];

#[derive(Clone, Debug, Default)]
pub struct MemoryFs(Arc<Mutex<State>>);

impl MemoryFs {
    /// Ordinary ephemeral databases need no second copy. The simulator opts
    /// into a stable image, including a separately persisted directory.
    pub(crate) fn simulated() -> Self {
        let fs = Self::default();
        fs.state().durable = Some(Durable::default());
        fs
    }

    pub(crate) fn sync_parent(&self, path: &Path) {
        let mut state = self.state();
        let State { names, durable, .. } = &mut *state;
        if let Some(stable) = durable {
            stable.names.retain(|name, _| name.parent() != path.parent());
            for (name, id) in names.iter().filter(|(name, _)| name.parent() == path.parent()) {
                stable.names.insert(name.clone(), *id);
            }
            stable
                .images
                .retain(|id, _| names.values().chain(stable.names.values()).any(|n| n == id));
        }
    }

    /// Fork after power loss: no volatile data, open descriptors or locks.
    pub(crate) fn restart(&self) -> Self {
        let state = self.state();
        let stable = state.durable.clone().unwrap_or_default();
        let mut next =
            State { names: stable.names.clone(), next_id: state.next_id, ..State::default() };
        for id in stable.names.values() {
            let image = stable.images.get(id).cloned().unwrap_or_default();
            next.files.insert(*id, Inode { image, ..Inode::default() });
        }
        next.durable = Some(stable);
        Self(Arc::new(Mutex::new(next)))
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn open(&self, path: &Path, mode: OpenMode) -> io::Result<MemoryFile> {
        let mut state = self.state();
        let id = match (state.names.get(path).copied(), mode) {
            (Some(_), OpenMode::CreateNew) => return Err(io::ErrorKind::AlreadyExists.into()),
            (None, OpenMode::Existing) => return Err(io::ErrorKind::NotFound.into()),
            (Some(id), _) => id,
            (None, _) => {
                state.next_id += 1;
                let id = state.next_id;
                state.names.insert(path.to_owned(), id);
                state.files.insert(id, Inode::default());
                id
            }
        };
        let file = state.inode(id)?;
        if matches!(mode, OpenMode::Truncate) {
            file.image.resize(0);
        }
        file.handles += 1;
        Ok(MemoryFile { fs: self.clone(), id, pos: 0, locked: false })
    }

    pub fn exists(&self, path: &Path) -> bool {
        self.state().names.contains_key(path)
    }

    pub fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut state = self.state();
        let id = state.names.remove(from).ok_or(io::ErrorKind::NotFound)?;
        state.names.insert(to.to_owned(), id);
        state.collect_unlinked();
        Ok(())
    }
}

#[derive(Clone, Debug, Default)]
struct Durable {
    names: BTreeMap<PathBuf, FileId>,
    images: BTreeMap<FileId, Image>,
}

#[derive(Debug, Default)]
struct State {
    durable: Option<Durable>,
    names: BTreeMap<PathBuf, FileId>,
    files: BTreeMap<FileId, Inode>,
    next_id: FileId,
}

impl State {
    fn inode(&mut self, id: FileId) -> io::Result<&mut Inode> {
        self.files.get_mut(&id).ok_or_else(|| io::Error::other("in-memory file is missing"))
    }

    fn collect_unlinked(&mut self) {
        self.files
            .retain(|id, file| file.handles != 0 || self.names.values().any(|named| named == id));
    }
}

#[derive(Clone, Debug, Default)]
struct Image {
    len: usize,
    sectors: Vec<Option<Box<Sector>>>,
}

impl Image {
    fn resize(&mut self, len: usize) {
        if len < self.len {
            self.sectors.truncate(len.div_ceil(SECTOR_SIZE));
            let tail = len % SECTOR_SIZE;
            if tail != 0
                && let Some(Some(sector)) = self.sectors.last_mut()
            {
                sector[tail..].fill(0);
            }
        }
        self.sectors.resize_with(len.div_ceil(SECTOR_SIZE), || None);
        self.len = len;
    }

    fn read(&self, offset: usize, bytes: &mut [u8]) {
        let mut pos = offset;
        let mut remaining = bytes;
        while !remaining.is_empty() {
            let start = pos % SECTOR_SIZE;
            let count = remaining.len().min(SECTOR_SIZE - start);
            let (output, rest) = remaining.split_at_mut(count);
            match &self.sectors[pos / SECTOR_SIZE] {
                Some(sector) => output.copy_from_slice(&sector[start..start + count]),
                None => output.fill(0),
            }
            pos += count;
            remaining = rest;
        }
    }
}

#[derive(Debug, Default)]
struct Inode {
    image: Image,
    handles: usize,
    locked: bool,
}

impl Inode {
    fn write(&mut self, offset: usize, bytes: &[u8]) {
        let end = offset + bytes.len();
        if end > self.image.len {
            self.image.resize(end);
        }
        let mut pos = offset;
        let mut remaining = bytes;
        while !remaining.is_empty() {
            let index = pos / SECTOR_SIZE;
            let start = pos % SECTOR_SIZE;
            let count = remaining.len().min(SECTOR_SIZE - start);
            let (input, rest) = remaining.split_at(count);
            let sector =
                self.image.sectors[index].get_or_insert_with(|| Box::new([0; SECTOR_SIZE]));
            sector[start..start + count].copy_from_slice(input);
            pos += count;
            remaining = rest;
        }
    }
}

#[derive(Debug)]
pub struct MemoryFile {
    fs: MemoryFs,
    id: FileId,
    pos: u64,
    locked: bool,
}

impl MemoryFile {
    pub(crate) fn sync_all(&self) -> io::Result<()> {
        let mut state = self.fs.state();
        let State { files, durable, .. } = &mut *state;
        if let Some(stable) = durable {
            let file = files.get(&self.id).ok_or(io::ErrorKind::NotFound)?;
            stable.images.insert(self.id, file.image.clone());
        }
        Ok(())
    }

    // Persist only the written prefix, even if a subsequent sync never runs.
    pub(crate) fn tear(&self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let start = file_offset(offset)?;
        file_offset(offset.saturating_add(bytes.len() as u64))?;
        let mut state = self.fs.state();
        if let Some(stable) = &mut state.durable {
            let image = stable.images.entry(self.id).or_default();
            let mut torn = Inode { image: std::mem::take(image), ..Inode::default() };
            torn.write(start, bytes);
            *image = torn.image;
        }
        Ok(())
    }

    pub fn identity(&self) -> [u8; 16] {
        let mut identity = [0; 16];
        identity[8..].copy_from_slice(&self.id.to_le_bytes());
        identity
    }

    pub fn len(&self) -> io::Result<u64> {
        Ok(self.fs.state().inode(self.id)?.image.len as u64)
    }

    pub fn try_lock(&mut self) -> io::Result<()> {
        let mut state = self.fs.state();
        let file = state.inode(self.id)?;
        if file.locked && !self.locked {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        file.locked = true;
        self.locked = true;
        Ok(())
    }

    pub fn set_len(&self, len: u64) -> io::Result<()> {
        let mut state = self.fs.state();
        let len = file_offset(len)?;
        state.inode(self.id)?.image.resize(len);
        Ok(())
    }
}

impl Read for MemoryFile {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let mut state = self.fs.state();
        let image = &state.inode(self.id)?.image;
        if self.pos >= image.len as u64 {
            return Ok(0);
        }
        let start = usize::try_from(self.pos).map_err(io::Error::other)?;
        let count = bytes.len().min(image.len - start);
        image.read(start, &mut bytes[..count]);
        self.pos += count as u64;
        Ok(count)
    }
}

impl Write for MemoryFile {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let mut state = self.fs.state();
        let count = bytes.len();
        if count > 0 {
            let start = file_offset(self.pos)?;
            file_offset(self.pos.saturating_add(count as u64))?;
            state.inode(self.id)?.write(start, bytes);
            self.pos += count as u64;
        }
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Seek for MemoryFile {
    fn seek(&mut self, seek: SeekFrom) -> io::Result<u64> {
        let mut state = self.fs.state();
        self.pos = match seek {
            SeekFrom::Start(position) => Some(position),
            SeekFrom::Current(offset) => self.pos.checked_add_signed(offset),
            SeekFrom::End(offset) => {
                (state.inode(self.id)?.image.len as u64).checked_add_signed(offset)
            }
        }
        .ok_or(io::ErrorKind::InvalidInput)?;
        Ok(self.pos)
    }
}

impl Drop for MemoryFile {
    fn drop(&mut self) {
        let mut state = self.fs.state();
        if let Some(file) = state.files.get_mut(&self.id) {
            if self.locked {
                file.locked = false;
            }
            file.handles -= 1;
        }
        state.collect_unlinked();
    }
}

fn file_offset(offset: u64) -> io::Result<usize> {
    usize::try_from(offset)
        .ok()
        .filter(|offset| *offset <= MAX_FILE_LEN)
        .ok_or_else(|| io::Error::from(io::ErrorKind::FileTooLarge))
}
