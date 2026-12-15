use core::marker::PhantomData;

use crate::disk_format;
use crate::page_recovery::PageTrailer;
use crate::{PAGE_SIZE, PageId, SlotId};

use super::{
    error::{PageCorruption, PageError, PageResult},
    format::{
        self, CELL_LENGTH_SIZE, FORMAT_VERSION, FREEBLOCK_HEADER_SIZE, FreeblockHeader,
        InteriorPageHeader, MAX_FRAGMENTED_FREE_BYTES, PageHeader, USABLE_SPACE_END,
        USABLE_SPACE_END_U16,
    },
};

/// Marker type for leaf pages that store raw key/value cells.
#[derive(Debug)]
pub enum Leaf {}

/// Marker type for interior pages that store separators and child pointers.
#[derive(Debug)]
pub enum Interior {}

/// Associates a typed page marker with its encoded [`format::PageKind`].
pub trait NodeMarker {
    /// The structural node kind represented by this marker.
    const KIND: format::PageKind;
}

impl NodeMarker for Leaf {
    const KIND: format::PageKind = format::PageKind::RawLeaf;
}

impl NodeMarker for Interior {
    const KIND: format::PageKind = format::PageKind::RawInterior;
}

/// Shared immutable access to a page-sized byte buffer.
#[derive(Debug, Clone, Copy)]
pub struct Read<'a> {
    bytes: &'a [u8; PAGE_SIZE],
}

/// Shared mutable access to a page-sized byte buffer.
#[derive(Debug)]
pub struct Write<'a> {
    bytes: &'a mut [u8; PAGE_SIZE],
}

/// Abstraction over page access modes that can expose immutable bytes.
pub trait PageAccess {
    /// Returns the underlying fixed-size page buffer.
    fn bytes(&self) -> &[u8; PAGE_SIZE];
}

/// Extension of [`PageAccess`] for access modes that can mutate the page buffer.
pub trait PageAccessMut: PageAccess {
    /// Returns the underlying page buffer mutably.
    fn bytes_mut(&mut self) -> &mut [u8; PAGE_SIZE];
}

impl PageAccess for Read<'_> {
    fn bytes(&self) -> &[u8; PAGE_SIZE] {
        self.bytes
    }
}

impl PageAccess for Write<'_> {
    fn bytes(&self) -> &[u8; PAGE_SIZE] {
        self.bytes
    }
}

impl PageAccessMut for Write<'_> {
    fn bytes_mut(&mut self) -> &mut [u8; PAGE_SIZE] {
        self.bytes
    }
}

/// A typed view over an encoded raw B+-tree page.
///
/// `A` controls the access mode ([`Read`] or [`Write`]) and `N` controls the
/// node kind ([`Leaf`] or [`Interior`]).
#[derive(Debug)]
pub struct Page<A, N> {
    access: A,
    _marker: PhantomData<N>,
}

/// Result of searching a sorted slot directory by key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SearchResult {
    /// The key already exists at the returned slot index.
    Found(SlotId),
    /// The key is absent and should be inserted at the returned slot index.
    InsertAt(SlotId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Freeblock {
    offset: u16,
    size: u16,
    next: Option<u16>,
}

impl Freeblock {
    fn end(self) -> usize {
        self.offset as usize + self.size as usize
    }
}

fn encode_page_u16(value: usize) -> PageResult<u16> {
    u16::try_from(value)
        .map_err(|_out_of_range| PageError::CellTooLarge { len: value, max: u16::MAX as usize })
}

#[derive(Debug, Clone, Copy)]
pub struct FreeblockIter<'a> {
    bytes: &'a [u8; PAGE_SIZE],
    content_start: u16,
    next: Option<u16>,
}

impl<'a> FreeblockIter<'a> {
    fn new(bytes: &'a [u8; PAGE_SIZE], content_start: u16, next: Option<u16>) -> Self {
        Self { bytes, content_start, next }
    }
}

impl Iterator for FreeblockIter<'_> {
    type Item = PageResult<Freeblock>;

    fn next(&mut self) -> Option<Self::Item> {
        let offset = self.next?;
        match read_freeblock(self.bytes, self.content_start, offset) {
            Ok(freeblock) => {
                self.next = freeblock.next;
                Some(Ok(freeblock))
            }
            Err(err) => {
                self.next = None;
                Some(Err(err))
            }
        }
    }
}

fn read_freeblock(
    bytes: &[u8; PAGE_SIZE],
    content_start: u16,
    offset: u16,
) -> PageResult<Freeblock> {
    let encoded_offset = offset;
    let offset = offset as usize;
    if offset < content_start as usize || offset + FREEBLOCK_HEADER_SIZE > USABLE_SPACE_END {
        return Err(PageError::MalformedPage(PageCorruption::FreeblockOffsetOutOfBounds));
    }

    let header: &FreeblockHeader = disk_format::expect_prefix(&bytes[offset..]);
    let size = header.size.get();
    if (size as usize) < FREEBLOCK_HEADER_SIZE {
        return Err(PageError::MalformedPage(PageCorruption::FreeblockTooSmall));
    }
    if offset + size as usize > USABLE_SPACE_END {
        return Err(PageError::MalformedPage(PageCorruption::FreeblockOutOfBounds));
    }

    Ok(Freeblock { offset: encoded_offset, size, next: header.next() })
}

impl<A, N> Page<A, N> {
    fn new(access: A) -> Self {
        Self { access, _marker: PhantomData }
    }
}

impl<A, N> Page<A, N>
where
    A: PageAccess,
    N: NodeMarker,
{
    /// Returns the raw page bytes.
    pub(crate) fn bytes(&self) -> &[u8; PAGE_SIZE] {
        self.access.bytes()
    }

    fn header(&self) -> &PageHeader {
        PageHeader::view(self.bytes())
    }

    /// Returns the number of live slots in the slot directory.
    pub(crate) fn slot_count(&self) -> u16 {
        self.header().slot_count.get()
    }

    /// Returns the start offset of the packed cell-content region.
    fn content_start(&self) -> u16 {
        self.header().content_start.get()
    }

    /// Returns the first freeblock on the page, if one exists.
    fn first_freeblock(&self) -> Option<u16> {
        self.header().first_freeblock()
    }

    /// Returns the previous sibling page id on the same tree level, if present.
    pub(crate) fn prev_page_id(&self) -> Option<PageId> {
        self.header().prev_page_id()
    }

    /// Returns the next sibling page id on the same tree level, if present.
    pub(crate) fn next_page_id(&self) -> Option<PageId> {
        self.header().next_page_id()
    }

    /// Returns the contiguous free space between the slot directory and cell content.
    fn free_space(&self) -> usize {
        self.content_start() as usize - self.slot_directory_end()
    }

    fn fragmented_free_bytes(&self) -> u16 {
        self.header().fragmented_free_bytes.get()
    }

    fn freeblocks(&self) -> FreeblockIter<'_> {
        FreeblockIter::new(self.bytes(), self.content_start(), self.first_freeblock())
    }

    pub(crate) fn total_reclaimable_space(&self) -> PageResult<usize> {
        let mut total = self.free_space() + self.fragmented_free_bytes() as usize;
        for freeblock in self.freeblocks() {
            total += freeblock?.size as usize;
        }
        Ok(total)
    }

    fn live_cell_bytes(&self) -> PageResult<usize> {
        let mut total = 0;
        for slot_index in 0..self.slot_count() {
            total += self.cell_len(slot_index)?;
        }
        Ok(total)
    }

    /// Check completed mutations, never intermediate allocation/reclamation states.
    pub(crate) fn debug_assert_valid(&self) {
        #[cfg(debug_assertions)]
        {
            let validation = validate_page(self.bytes(), N::KIND);
            debug_assert!(
                validation.is_ok(),
                "page mutation produced invalid layout: {validation:?}"
            );
            let accounted_bytes = self.live_cell_bytes().and_then(|live| {
                self.total_reclaimable_space().map(|free| self.slot_directory_end() + live + free)
            });
            debug_assert_eq!(
                accounted_bytes,
                Ok(USABLE_SPACE_END),
                "live cells and free space must account for every usable page byte"
            );
        }
    }

    pub(crate) fn is_underoccupied(&self) -> PageResult<bool> {
        let header_size = N::KIND.header_size();
        let slot_bytes = self.slot_count() as usize * format::SLOT_ENTRY_SIZE;
        let occupied_variable_bytes = slot_bytes + self.live_cell_bytes()?;
        let usable_variable_bytes = USABLE_SPACE_END - header_size;
        Ok(occupied_variable_bytes * 2 < usable_variable_bytes)
    }

    fn slot_directory_end(&self) -> usize {
        N::KIND.header_size() + self.slot_count() as usize * format::SLOT_ENTRY_SIZE
    }

    pub(crate) fn slot_offset(&self, slot_index: SlotId) -> PageResult<u16> {
        self.validate_slot_index(slot_index)?;
        let offset = format::slot_entry_offset(N::KIND.header_size(), slot_index);
        let cell = format::read_slot(self.bytes(), offset);
        if cell < self.content_start() || usize::from(cell) >= USABLE_SPACE_END {
            return Err(PageError::MalformedPage(PageCorruption::SlotOffsetOutOfBounds));
        }
        Ok(cell)
    }

    pub(crate) fn validate_slot_index(&self, slot_index: SlotId) -> PageResult<()> {
        let slot_count = self.slot_count();
        if slot_index >= slot_count {
            return Err(PageError::InvalidSlotIndex { slot_index, slot_count });
        }
        Ok(())
    }

    pub(crate) fn cell_len(&self, slot_index: SlotId) -> PageResult<usize> {
        let cell_offset = self.slot_offset(slot_index)? as usize;
        cell_len_at(N::KIND, self.bytes(), slot_index, cell_offset)
    }
}

impl<A, N> Page<A, N>
where
    A: PageAccessMut,
    N: NodeMarker,
{
    pub(crate) fn bytes_mut(&mut self) -> &mut [u8; PAGE_SIZE] {
        self.access.bytes_mut()
    }

    fn header_mut(&mut self) -> &mut PageHeader {
        PageHeader::view_mut(self.bytes_mut())
    }

    fn set_slot_count(&mut self, slot_count: u16) {
        self.header_mut().slot_count.set(slot_count);
    }

    fn set_content_start(&mut self, content_start: u16) {
        self.header_mut().content_start.set(content_start);
    }

    fn set_first_freeblock(&mut self, first_freeblock: Option<u16>) {
        self.header_mut().set_first_freeblock(first_freeblock);
    }

    /// Updates the previous sibling page id stored in the page header.
    pub(crate) fn set_prev_page_id(&mut self, page_id: Option<PageId>) {
        self.header_mut().set_prev_page_id(page_id);
    }

    /// Updates the next sibling page id stored in the page header.
    pub(crate) fn set_next_page_id(&mut self, page_id: Option<PageId>) {
        self.header_mut().set_next_page_id(page_id);
    }

    fn set_fragmented_free_bytes(&mut self, fragmented_free_bytes: u16) {
        self.header_mut().fragmented_free_bytes.set(fragmented_free_bytes);
    }

    pub(crate) fn insert_slot(&mut self, slot_index: SlotId, cell_offset: u16) -> PageResult<()> {
        let slot_count = self.slot_count();
        if slot_index > slot_count {
            return Err(PageError::InvalidSlotIndex { slot_index, slot_count });
        }

        let header_size = N::KIND.header_size();
        let insert_at = format::slot_entry_offset(header_size, slot_index);
        let tail_start = insert_at;
        let tail_end = format::slot_entry_offset(header_size, slot_count);

        self.bytes_mut().copy_within(tail_start..tail_end, tail_start + format::SLOT_ENTRY_SIZE);
        format::write_slot(self.bytes_mut(), insert_at, cell_offset);
        self.set_slot_count(slot_count + 1);
        Ok(())
    }

    pub(crate) fn remove_slot(&mut self, slot_index: SlotId) -> PageResult<u16> {
        self.validate_slot_index(slot_index)?;
        let slot_count = self.slot_count();
        let header_size = N::KIND.header_size();
        let remove_at = format::slot_entry_offset(header_size, slot_index);
        let removed = format::read_slot(self.bytes(), remove_at);
        let tail_start = remove_at + format::SLOT_ENTRY_SIZE;
        let tail_end = format::slot_entry_offset(header_size, slot_count);

        self.bytes_mut().copy_within(tail_start..tail_end, remove_at);
        let last_slot = format::slot_entry_offset(header_size, slot_count - 1);
        self.bytes_mut()[last_slot..last_slot + format::SLOT_ENTRY_SIZE].fill(0);
        self.set_slot_count(slot_count - 1);
        Ok(removed)
    }

    fn defragment(&mut self) -> PageResult<()> {
        let slot_count = self.slot_count();
        let header_size = N::KIND.header_size();
        let bytes = self.bytes();
        let mut packed = [0_u8; PAGE_SIZE];
        packed[..header_size].copy_from_slice(&bytes[..header_size]);

        let mut cursor = USABLE_SPACE_END;
        for slot_index in (0..slot_count).rev() {
            let cell_offset = self.slot_offset(slot_index)? as usize;
            let cell_len = self.cell_len(slot_index)?;
            cursor -= cell_len;
            packed[cursor..cursor + cell_len]
                .copy_from_slice(&bytes[cell_offset..cell_offset + cell_len]);
            format::write_slot(
                &mut packed,
                format::slot_entry_offset(header_size, slot_index),
                encode_page_u16(cursor)?,
            );
        }
        let header = PageHeader::view_mut(&mut packed);
        header.content_start.set(encode_page_u16(cursor)?);
        header.set_first_freeblock(None);
        header.fragmented_free_bytes.set(0);

        // Compaction changes the layout, not the allocation incarnation or LSN.
        self.bytes_mut()[..USABLE_SPACE_END].copy_from_slice(&packed[..USABLE_SPACE_END]);
        self.debug_assert_valid();
        Ok(())
    }

    pub(crate) fn reserve_space_for_insert(&mut self, cell_len: usize) -> PageResult<u16> {
        self.reserve_space(cell_len, format::SLOT_ENTRY_SIZE)
    }

    fn reserve_space(&mut self, cell_len: usize, extra_bytes: usize) -> PageResult<u16> {
        self.ensure_cell_fits(cell_len)?;
        let needed = cell_len + extra_bytes;

        if self.free_space() >= extra_bytes
            && let Some((previous, freeblock)) = self.find_first_fit_freeblock(cell_len)?
        {
            let remainder = freeblock.size as usize - cell_len;
            if remainder == 0
                || remainder >= FREEBLOCK_HEADER_SIZE
                || self.can_store_fragmented_bytes(remainder)
            {
                return self.allocate_from_freeblock(previous, freeblock, cell_len);
            }
        }

        if self.free_space() >= needed {
            return self.allocate_from_gap(cell_len);
        }

        let available = self.total_reclaimable_space()?;
        if available < needed {
            return Err(PageError::PageFull { needed, available });
        }

        self.defragment()?;
        let available = self.free_space();
        if available < needed {
            return Err(PageError::PageFull { needed, available });
        }

        self.allocate_from_gap(cell_len)
    }

    fn ensure_cell_fits(&self, cell_len: usize) -> PageResult<()> {
        let max = USABLE_SPACE_END - N::KIND.header_size();
        if cell_len > max || cell_len > u16::MAX as usize {
            return Err(PageError::CellTooLarge { len: cell_len, max });
        }
        Ok(())
    }

    fn find_first_fit_freeblock(
        &self,
        cell_len: usize,
    ) -> PageResult<Option<(Option<Freeblock>, Freeblock)>> {
        let mut previous = None;
        for freeblock in self.freeblocks() {
            let freeblock = freeblock?;
            if freeblock.size as usize >= cell_len {
                return Ok(Some((previous, freeblock)));
            }
            previous = Some(freeblock);
        }
        Ok(None)
    }

    fn allocate_from_gap(&mut self, cell_len: usize) -> PageResult<u16> {
        let new_content_start = self.content_start() as usize - cell_len;
        let new_content_start = encode_page_u16(new_content_start)?;
        self.set_content_start(new_content_start);
        Ok(new_content_start)
    }

    fn can_store_fragmented_bytes(&self, extra: usize) -> bool {
        self.fragmented_free_bytes() as usize + extra <= MAX_FRAGMENTED_FREE_BYTES as usize
    }

    fn write_freeblock(&mut self, offset: u16, next: Option<u16>, size: u16) {
        *disk_format::expect_prefix_mut(&mut self.bytes_mut()[usize::from(offset)..]) =
            FreeblockHeader::new(size, next);
    }

    fn set_chain_link(&mut self, previous: Option<Freeblock>, next: Option<u16>) {
        match previous {
            Some(previous) => {
                disk_format::expect_prefix_mut::<FreeblockHeader>(
                    &mut self.bytes_mut()[usize::from(previous.offset)..],
                )
                .set_next(next);
            }
            None => self.set_first_freeblock(next),
        }
    }

    fn add_fragmented_bytes(&mut self, extra: u16) -> PageResult<()> {
        let total = self.fragmented_free_bytes() + extra;
        if total > MAX_FRAGMENTED_FREE_BYTES {
            self.defragment()?;
            return Ok(());
        }
        self.set_fragmented_free_bytes(total);
        Ok(())
    }

    fn allocate_from_freeblock(
        &mut self,
        previous: Option<Freeblock>,
        freeblock: Freeblock,
        cell_len: usize,
    ) -> PageResult<u16> {
        let remainder = freeblock.size as usize - cell_len;
        if remainder == 0 {
            self.set_chain_link(previous, freeblock.next);
            return Ok(freeblock.offset);
        }

        let encoded_remainder = encode_page_u16(remainder)?;
        if remainder >= FREEBLOCK_HEADER_SIZE {
            self.write_freeblock(freeblock.offset, freeblock.next, encoded_remainder);
            return Ok(freeblock.offset + encoded_remainder);
        }

        self.set_chain_link(previous, freeblock.next);
        self.add_fragmented_bytes(encoded_remainder)?;
        Ok(freeblock.offset + encoded_remainder)
    }

    fn absorb_freeblocks_into_gap(&mut self) -> PageResult<()> {
        while let Some(first_freeblock) = self.first_freeblock() {
            if first_freeblock as usize != self.content_start() as usize {
                break;
            }

            let freeblock = read_freeblock(self.bytes(), self.content_start(), first_freeblock)?;
            self.set_first_freeblock(freeblock.next);
            self.set_content_start(encode_page_u16(freeblock.end())?);
        }
        Ok(())
    }

    pub(crate) fn reclaim_space(&mut self, cell_offset: u16, cell_len: usize) -> PageResult<()> {
        if self.slot_count() == 0 {
            self.reset_empty_page();
            return Ok(());
        }

        let reclaim_start = cell_offset as usize;
        if reclaim_start == self.content_start() as usize {
            self.set_content_start(encode_page_u16(reclaim_start + cell_len)?);
            self.absorb_freeblocks_into_gap()?;
            return Ok(());
        }

        let reclaim_end = reclaim_start + cell_len;
        let mut previous = None;
        let mut next = None;
        for freeblock in self.freeblocks() {
            let freeblock = freeblock?;
            if freeblock.offset as usize >= reclaim_end {
                next = Some(freeblock);
                break;
            }
            previous = Some(freeblock);
        }

        let merged_with_previous = previous.filter(|freeblock| freeblock.end() == reclaim_start);
        let merged_with_next = next.filter(|freeblock| reclaim_end == freeblock.offset as usize);

        if let Some(previous) = merged_with_previous {
            let merged_end = merged_with_next.map_or(reclaim_end, Freeblock::end);
            let next_link = match merged_with_next {
                Some(freeblock) => freeblock.next,
                None => previous.next,
            };
            self.write_freeblock(
                previous.offset,
                next_link,
                encode_page_u16(merged_end - previous.offset as usize)?,
            );
            return Ok(());
        }

        let merged_start = cell_offset;
        let merged_end = merged_with_next.map_or(reclaim_end, Freeblock::end);
        let merged_size = merged_end - merged_start as usize;
        if merged_size < FREEBLOCK_HEADER_SIZE {
            return self.add_fragmented_bytes(encode_page_u16(merged_size)?);
        }

        let next_link = match merged_with_next {
            Some(freeblock) => freeblock.next,
            None => next.map(|freeblock| freeblock.offset),
        };
        self.write_freeblock(merged_start, next_link, encode_page_u16(merged_size)?);
        self.set_chain_link(previous, Some(merged_start));
        Ok(())
    }

    fn reset_empty_page(&mut self) {
        self.set_content_start(USABLE_SPACE_END_U16);
        self.set_first_freeblock(None);
        self.set_fragmented_free_bytes(0);
    }
}

impl<'a, N> Page<Read<'a>, N>
where
    N: NodeMarker,
{
    pub(crate) fn open(bytes: &'a [u8; PAGE_SIZE]) -> PageResult<Self> {
        validate_header(bytes, N::KIND)?;
        Ok(Self::new(Read { bytes }))
    }
}

impl<'a, N> Page<Write<'a>, N>
where
    N: NodeMarker,
{
    pub(crate) fn open(bytes: &'a mut [u8; PAGE_SIZE]) -> PageResult<Self> {
        validate_header(bytes, N::KIND)?;
        Ok(Self::new(Write { bytes }))
    }

    pub(crate) fn initialize(bytes: &'a mut [u8; PAGE_SIZE]) -> Self {
        bytes.fill(0);
        *PageHeader::view_mut(bytes) = PageHeader::new(N::KIND);
        Self::new(Write { bytes })
    }
}

impl<'a> Page<Write<'a>, Interior> {
    /// Initializes a fresh empty interior page with its rightmost child pointer set.
    pub(crate) fn initialize_with_rightmost(
        bytes: &'a mut [u8; PAGE_SIZE],
        page_id: PageId,
    ) -> Self {
        let mut page = Self::initialize(bytes);
        disk_format::expect_prefix_mut::<InteriorPageHeader>(page.bytes_mut())
            .rightmost_child
            .set(page_id);
        page
    }
}

fn cell_len_at(
    kind: format::PageKind,
    bytes: &[u8; PAGE_SIZE],
    slot: SlotId,
    offset: usize,
) -> PageResult<usize> {
    match kind {
        format::PageKind::RawLeaf => super::leaf::cell_len_at(bytes, slot, offset),
        format::PageKind::RawInterior => super::interior::cell_len_at(bytes, slot, offset),
    }
}

pub fn validate_btree_page(bytes: &[u8; PAGE_SIZE]) -> PageResult<()> {
    let actual = PageHeader::view(bytes).kind;
    let actual_kind =
        format::PageKind::from_raw(actual).ok_or(PageError::UnknownPageKind { actual })?;
    validate_page(bytes, actual_kind)
}

fn validate_header(bytes: &[u8; PAGE_SIZE], expected_kind: format::PageKind) -> PageResult<()> {
    let header = PageHeader::view(bytes);
    let actual = header.kind;
    let actual_kind =
        format::PageKind::from_raw(actual).ok_or(PageError::UnknownPageKind { actual })?;
    if actual_kind != expected_kind {
        return Err(PageError::InvalidPageKind { expected: expected_kind, actual });
    }
    if header.version != FORMAT_VERSION {
        return Err(PageError::InvalidPageVersion {
            expected: FORMAT_VERSION,
            actual: header.version,
        });
    }
    if PageTrailer::view(bytes).checksum.get() != 0 {
        return Err(PageError::MalformedPage(PageCorruption::ReservedFooterNotZero));
    }

    let header_size = expected_kind.header_size();
    let slot_count = usize::from(header.slot_count.get());
    let slot_directory_end = header_size + slot_count * format::SLOT_ENTRY_SIZE;
    if slot_directory_end > USABLE_SPACE_END {
        return Err(PageError::MalformedPage(PageCorruption::SlotDirectoryExceedsUsableSpace));
    }

    let content_start = usize::from(header.content_start.get());
    if !(slot_directory_end..=USABLE_SPACE_END).contains(&content_start) {
        return Err(PageError::MalformedPage(if content_start > USABLE_SPACE_END {
            PageCorruption::ContentStartOutOfBounds
        } else {
            PageCorruption::SlotDirectoryOverlapsContent
        }));
    }
    if header.fragmented_free_bytes.get() > MAX_FRAGMENTED_FREE_BYTES {
        return Err(PageError::MalformedPage(PageCorruption::FragmentedFreeBytesTooLarge));
    }

    Ok(())
}

fn validate_page(bytes: &[u8; PAGE_SIZE], expected_kind: format::PageKind) -> PageResult<()> {
    validate_header(bytes, expected_kind)?;
    let header_size = expected_kind.header_size();
    let header = PageHeader::view(bytes);
    let encoded_slot_count = header.slot_count.get();
    let encoded_content_start = header.content_start.get();
    let content_start = usize::from(encoded_content_start);

    let first_freeblock = header.first_freeblock();
    let mut occupied = [false; USABLE_SPACE_END];
    for freeblock in FreeblockIter::new(bytes, encoded_content_start, first_freeblock) {
        let freeblock = freeblock?;
        // Allocation assumes an ascending chain. Strict forward progress also
        // rejects cycles, rather than silently stopping validation at a limit.
        if freeblock.next.is_some_and(|next| usize::from(next) < freeblock.end()) {
            return Err(PageError::MalformedPage(PageCorruption::FreeblockChainOutOfOrder));
        }
        occupied[usize::from(freeblock.offset)..freeblock.end()].fill(true);
    }

    for slot_index in 0..encoded_slot_count {
        let slot_offset = usize::from(format::read_slot(
            bytes,
            format::slot_entry_offset(header_size, slot_index),
        ));
        if slot_offset < content_start || slot_offset >= USABLE_SPACE_END {
            return Err(PageError::MalformedPage(PageCorruption::SlotOffsetOutOfBounds));
        }
        if slot_offset + CELL_LENGTH_SIZE > USABLE_SPACE_END {
            return Err(PageError::MalformedPage(PageCorruption::CellLengthPrefixOutOfBounds));
        }

        let cell_len = cell_len_at(expected_kind, bytes, slot_index, slot_offset)?;
        let cell_region = &mut occupied[slot_offset..slot_offset + cell_len];
        if cell_region.contains(&true) {
            return Err(PageError::MalformedPage(PageCorruption::OverlappingPageRegions));
        }
        cell_region.fill(true);
    }

    Ok(())
}
