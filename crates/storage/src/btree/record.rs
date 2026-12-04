use super::payload::{append_overflow_chain_exact, cell_corruption};
use super::{CorruptionKind, Leaf, PageCache, PageId, PinGuard, StorageResult};

/// An owned key and value from a tree. It remains valid across later edits.
pub struct Record {
    bytes: Vec<u8>,
    key_len: usize,
}

impl Record {
    pub(super) fn new(cache: &PageCache, page_id: PageId, slot: u16) -> StorageResult<Self> {
        let pin = cache.fetch_page(page_id)?;
        Self::from_pin(cache, pin, page_id, slot)
    }

    pub(super) fn from_pin(
        cache: &PageCache,
        pin: PinGuard,
        page_id: PageId,
        slot: u16,
    ) -> StorageResult<Self> {
        let (mut bytes, cell) = {
            let page = pin.read()?;
            let cell = page.open::<Leaf>()?.cell(slot)?;
            let mut bytes = Vec::with_capacity(cell.key_len + cell.value_len);
            bytes.extend_from_slice(&page.page()[cell.inline_range.clone()]);
            (bytes, cell)
        };
        drop(pin);
        let payload_len = cell.key_len + cell.value_len;
        if let Some(first) = cell.first_overflow_page_id {
            append_overflow_chain_exact(cache, first, &mut bytes, payload_len)?;
        }
        if bytes.len() != payload_len {
            return Err(cell_corruption(page_id, CorruptionKind::CellLengthOutOfBounds));
        }
        Ok(Self { bytes, key_len: cell.key_len })
    }

    pub fn key(&self) -> &[u8] {
        &self.bytes[..self.key_len]
    }

    pub fn value(&self) -> &[u8] {
        &self.bytes[self.key_len..]
    }
}

impl std::fmt::Debug for Record {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Record")
            .field("key_len", &self.key_len)
            .field("value_len", &self.value().len())
            .finish()
    }
}
