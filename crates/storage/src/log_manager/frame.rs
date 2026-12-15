//! WAL transaction-frame encoding and validation.

use std::io::Write;

use crc::{CRC_32_ISO_HDLC, Crc};
use zerocopy::byteorder::little_endian::{U16, U32, U64};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

use crate::disk_format;
use crate::logical_undo::{Inverse, LogicalUndo};
use crate::page::format::NO_OVERFLOW_PAGE_ID;
use crate::page_operation::{LeafOperation, LeafPayload, PageOperation};
use crate::page_patch::{InvalidPagePatch, PagePatch};
use crate::page_recovery::PageInitKind;

use super::{LogManagerError, LogRecord, LogRecordKind, Lsn, TxnId, WalHeaderPrefix};

pub(super) type DecodedRecord = (Lsn, LogRecordKind);

const HEADER_MAGIC: [u8; 8] = *b"DBWALHDR";
const FOOTER_MAGIC: [u8; 8] = *b"DBWALFTR";
const WAL_FORMAT_VERSION: u16 = 9;
pub(super) const HEADER_LEN: usize = size_of::<WalFrameHeader>();
const FOOTER_LEN: usize = size_of::<WalFrameFooter>();
const _: () = {
    assert!(HEADER_LEN == 30);
    assert!(std::mem::offset_of!(WalFrameHeader, txn_id) == 10);
    assert!(std::mem::offset_of!(WalFrameHeader, record_count) == 18);
    assert!(std::mem::offset_of!(WalFrameHeader, payload_len) == 22);
    assert!(FOOTER_LEN == 20);
    assert!(std::mem::offset_of!(WalFrameFooter, payload_crc32) == 16);
    assert!(size_of::<WalRecordHeader>() == 9);
    assert!(std::mem::offset_of!(WalRecordHeader, kind) == 8);
};
pub(super) const CRC32: Crc<u32> = Crc::<u32>::new(&CRC_32_ISO_HDLC);

const KIND_BEGIN: u8 = 1;
const KIND_COMMIT: u8 = 2;
const KIND_ROLLBACK: u8 = 3;
const KIND_PAGE_UPDATE: u8 = 4;
const KIND_PAGE_INIT: u8 = 5;
const KIND_PAGE_DEALLOC: u8 = 6;
const KIND_PAGE_COMPENSATION: u8 = 7;
const KIND_ALLOCATION_COMPENSATION: u8 = 8;
const KIND_LOGICAL_EDIT: u8 = 9;
const KIND_SKIP_UNDO: u8 = 10;

const INVERSE_DELETE: u8 = 1;
const INVERSE_INSERT: u8 = 2;
const INVERSE_REPLACE: u8 = 3;

const OP_PATCH: u8 = 1;
const OP_LEAF_INSERT: u8 = 2;
const OP_LEAF_REPLACE: u8 = 3;
const OP_LEAF_DELETE: u8 = 4;

/// Serializes a complete transaction frame to `writer`.
///
/// The frame includes the header, all payload records, and a footer containing
/// the transaction id and CRC32 of the payload bytes. It does not assign or
/// persist LSNs; callers derive LSNs from record position in append order.
pub(super) fn serialize_transaction<W: Write>(
    mut writer: W,
    txn_id: TxnId,
    records: &[LogRecord<'_>],
) -> Result<(), LogManagerError> {
    validate_record_txn_ids(txn_id, records)?;
    let entry_count = u32::try_from(records.len())
        .map_err(|_out_of_range| LogManagerError::TooManyRecords { count: records.len() })?;
    // Validate the same fields that will be written before emitting the header.
    let mut payload_len = 0u64;
    encode_records(records, |bytes| {
        payload_len = payload_len
            .checked_add(bytes.len() as u64)
            .ok_or(LogManagerError::PayloadLengthOverflow)?;
        Ok(())
    })?;
    write_frame_header(&mut writer, txn_id, entry_count, payload_len)?;

    let mut digest = CRC32.digest();
    encode_records(records, |bytes| {
        writer.write_all(bytes)?;
        digest.update(bytes);
        Ok(())
    })?;

    write_frame_footer(&mut writer, txn_id, digest.finalize())?;
    Ok(())
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
pub(super) struct WalFrameHeader {
    prefix: WalHeaderPrefix,
    txn_id: U64,
    record_count: U32,
    payload_len: U64,
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
struct WalFrameFooter {
    magic: [u8; 8],
    txn_id: U64,
    payload_crc32: U32,
}

impl WalFrameHeader {
    pub(super) fn parse(bytes: &[u8; HEADER_LEN]) -> Result<&Self, LogManagerError> {
        let header: &Self = disk_format::expect_prefix(bytes);
        header.prefix.validate(HEADER_MAGIC, WAL_FORMAT_VERSION)?;
        Ok(header)
    }

    pub(super) fn txn_id(&self) -> TxnId {
        self.txn_id.get()
    }

    fn payload_len(&self) -> Result<usize, LogManagerError> {
        let payload_len = self.payload_len.get();
        usize::try_from(payload_len)
            .map_err(|_out_of_range| LogManagerError::PayloadLengthTooLarge { payload_len })
    }

    pub(super) fn frame_len(&self) -> Result<usize, LogManagerError> {
        self.payload_len()?
            .checked_add(HEADER_LEN + FOOTER_LEN)
            .ok_or(LogManagerError::PayloadLengthOverflow)
    }

    /// Decode records from the exact body (payload and footer) read for this header.
    pub(super) fn decode_records(
        &self,
        body: &[u8],
    ) -> Result<Vec<DecodedRecord>, LogManagerError> {
        let payload_len = self.payload_len()?;
        let (bytes, footer) =
            body.split_at_checked(payload_len).ok_or(LogManagerError::TruncatedFrame {
                needed: payload_len,
                remaining: body.len(),
            })?;
        let mut payload = FramePayload(bytes);
        let mut records = Vec::new();
        while !payload.0.is_empty() {
            records.push(payload.read_record()?);
        }
        let record_count = self.record_count.get();
        if u32::try_from(records.len()) != Ok(record_count) {
            return Err(LogManagerError::RecordCountMismatch {
                expected: record_count,
                actual: records.len(),
            });
        }
        let footer = WalFrameFooter::ref_from_bytes(footer).map_err(|_length| {
            LogManagerError::TruncatedFrame { needed: FOOTER_LEN, remaining: footer.len() }
        })?;
        footer.validate(self.txn_id(), CRC32.checksum(bytes))?;
        Ok(records)
    }
}

#[repr(C)]
#[derive(FromBytes, IntoBytes, KnownLayout, Immutable, Unaligned)]
struct WalRecordHeader {
    prev_lsn: U64,
    kind: u8,
}

struct FramePayload<'a>(&'a [u8]);

impl<'a> FramePayload<'a> {
    fn read_record(&mut self) -> Result<DecodedRecord, LogManagerError> {
        use LogRecordKind as Kind;
        let (header, rest) = WalRecordHeader::ref_from_prefix(self.0).map_err(|_size| {
            // Preserve which field was truncated.
            let lsn_len = size_of::<U64>();
            if self.0.len() < lsn_len {
                LogManagerError::TruncatedFrame { needed: lsn_len, remaining: self.0.len() }
            } else {
                LogManagerError::TruncatedFrame { needed: 1, remaining: 0 }
            }
        })?;
        self.0 = rest;
        let kind = match header.kind {
            KIND_BEGIN => Kind::Begin,
            KIND_COMMIT => Kind::Commit,
            KIND_ROLLBACK => Kind::Rollback,
            KIND_PAGE_INIT => {
                let page_id = u64::from_le_bytes(self.read_array()?);
                let tag = self.read_array::<1>()?[0];
                let kind = PageInitKind::from_tag(tag)
                    .ok_or(LogManagerError::InvalidPageInitKind { tag })?;
                Kind::PageInit { page_id, kind }
            }
            KIND_PAGE_DEALLOC => {
                let page_id = u64::from_le_bytes(self.read_array()?);
                Kind::PageDealloc { page_id }
            }
            KIND_PAGE_COMPENSATION => {
                let page_id = u64::from_le_bytes(self.read_array()?);
                let incarnation = u64::from_le_bytes(self.read_array()?);
                let undo_next_lsn = u64::from_le_bytes(self.read_array()?);
                Kind::PageCompensation {
                    page_id,
                    incarnation,
                    redo: self.read_patch()?,
                    undo_next_lsn,
                }
            }
            KIND_ALLOCATION_COMPENSATION => {
                let page_id = u64::from_le_bytes(self.read_array()?);
                let undo_next_lsn = u64::from_le_bytes(self.read_array()?);
                let allocated = match self.read_array::<1>()?[0] {
                    0 => false,
                    1 => true,
                    state => return Err(LogManagerError::InvalidAllocationState { state }),
                };
                Kind::AllocationCompensation { page_id, allocated, undo_next_lsn }
            }
            KIND_LOGICAL_EDIT => self.read_logical_undo()?,
            KIND_SKIP_UNDO => {
                let undo_next_lsn = u64::from_le_bytes(self.read_array()?);
                Kind::SkipUndo { undo_next_lsn }
            }
            KIND_PAGE_UPDATE => {
                let page_id = u64::from_le_bytes(self.read_array()?);
                let incarnation = u64::from_le_bytes(self.read_array()?);
                let before_lsn = u64::from_le_bytes(self.read_array()?);
                Kind::PageUpdate {
                    page_id,
                    incarnation,
                    before_lsn,
                    redo: self.read_operation()?,
                    undo: self.read_patch()?,
                }
            }
            kind => return Err(LogManagerError::UnknownRecordKind { kind }),
        };
        Ok((header.prev_lsn.get(), kind))
    }

    fn read_logical_undo(&mut self) -> Result<LogRecordKind, LogManagerError> {
        let undo_next_lsn = u64::from_le_bytes(self.read_array()?);
        let root = u64::from_le_bytes(self.read_array()?);
        let incarnation = u64::from_le_bytes(self.read_array()?);
        let tag = self.read_array::<1>()?[0];
        let key_len = u16::from_le_bytes(self.read_array()?);
        let value_len = u16::from_le_bytes(self.read_array()?);
        if root == 0
            || incarnation == 0
            || key_len.checked_add(value_len).is_none()
            || !matches!(tag, INVERSE_DELETE | INVERSE_INSERT | INVERSE_REPLACE)
            || (tag == INVERSE_DELETE && value_len != 0)
        {
            return Err(LogManagerError::InvalidLogicalUndo);
        }
        let key = self.take(usize::from(key_len))?.into();
        let value = self.take(usize::from(value_len))?;
        let action = match tag {
            INVERSE_DELETE => Inverse::Delete,
            INVERSE_INSERT => Inverse::Insert(value.into()),
            _ => Inverse::Replace(value.into()),
        };
        Ok(LogRecordKind::LogicalEdit {
            undo: LogicalUndo { root, incarnation, key, action },
            undo_next_lsn,
        })
    }

    fn read_operation(&mut self) -> Result<PageOperation, LogManagerError> {
        let tag = self.read_array::<1>()?[0];
        match tag {
            OP_PATCH => Ok(PageOperation::Patch(self.read_patch()?)),
            OP_LEAF_DELETE => {
                let slot = u16::from_le_bytes(self.read_array()?);
                Ok(PageOperation::Leaf(LeafOperation::Delete { slot }))
            }
            OP_LEAF_INSERT | OP_LEAF_REPLACE => {
                let slot = u16::from_le_bytes(self.read_array()?);
                let key_len = u16::from_le_bytes(self.read_array()?);
                let value_len = u16::from_le_bytes(self.read_array()?);
                let overflow = match u64::from_le_bytes(self.read_array()?) {
                    NO_OVERFLOW_PAGE_ID => None,
                    page_id => Some(page_id),
                };
                let len = LeafPayload::inline_len(key_len, value_len, overflow)
                    .ok_or(LogManagerError::InvalidPageOperation { tag })?;
                let inline = self.take(len)?.into();
                let cell = LeafPayload { key_len, value_len, overflow, inline };
                Ok(PageOperation::Leaf(if tag == OP_LEAF_INSERT {
                    LeafOperation::Insert { slot, cell }
                } else {
                    LeafOperation::Replace { slot, cell }
                }))
            }
            _ => Err(LogManagerError::InvalidPageOperation { tag }),
        }
    }

    fn read_patch(&mut self) -> Result<PagePatch, LogManagerError> {
        let len = usize::from(u16::from_le_bytes(self.read_array()?));
        Ok(PagePatch::decode(self.take(len)?)?)
    }

    fn read_array<const N: usize>(&mut self) -> Result<[u8; N], LogManagerError> {
        let (bytes, rest) = self
            .0
            .split_first_chunk()
            .ok_or(LogManagerError::TruncatedFrame { needed: N, remaining: self.0.len() })?;
        self.0 = rest;
        Ok(*bytes)
    }

    fn take(&mut self, len: usize) -> Result<&'a [u8], LogManagerError> {
        let (bytes, rest) = self
            .0
            .split_at_checked(len)
            .ok_or(LogManagerError::TruncatedFrame { needed: len, remaining: self.0.len() })?;
        self.0 = rest;
        Ok(bytes)
    }
}

impl WalFrameFooter {
    fn validate(&self, txn_id: TxnId, actual_crc: u32) -> Result<(), LogManagerError> {
        if self.magic != FOOTER_MAGIC {
            return Err(LogManagerError::InvalidFooterMagic { actual: self.magic });
        }
        let footer_txn_id = self.txn_id.get();
        if footer_txn_id != txn_id {
            return Err(LogManagerError::FooterTxnIdMismatch {
                expected: txn_id,
                actual: footer_txn_id,
            });
        }
        let expected_crc = self.payload_crc32.get();
        if actual_crc != expected_crc {
            return Err(LogManagerError::ChecksumMismatch {
                expected: expected_crc,
                actual: actual_crc,
            });
        }
        Ok(())
    }
}

pub(super) fn validate_record_txn_ids(
    txn_id: TxnId,
    records: &[LogRecord<'_>],
) -> Result<(), LogManagerError> {
    for record in records {
        if record.txn_id != txn_id {
            return Err(LogManagerError::RecordTxnIdMismatch {
                expected: txn_id,
                actual: record.txn_id,
            });
        }
    }
    Ok(())
}

fn encode_records(
    records: &[LogRecord<'_>],
    mut emit: impl FnMut(&[u8]) -> Result<(), LogManagerError>,
) -> Result<(), LogManagerError> {
    for record in records {
        encode_record(&mut emit, record)?;
    }
    Ok(())
}

fn logical_lengths(undo: &LogicalUndo, value: &[u8]) -> Result<(u16, u16), LogManagerError> {
    let key_len =
        u16::try_from(undo.key.len()).map_err(|_too_large| LogManagerError::InvalidLogicalUndo)?;
    let value_len =
        u16::try_from(value.len()).map_err(|_too_large| LogManagerError::InvalidLogicalUndo)?;
    if undo.root == 0 || undo.incarnation == 0 || key_len.checked_add(value_len).is_none() {
        return Err(LogManagerError::InvalidLogicalUndo);
    }
    Ok((key_len, value_len))
}

fn inverse_payload(inverse: &Inverse) -> (u8, &[u8]) {
    match inverse {
        Inverse::Delete => (INVERSE_DELETE, &[]),
        Inverse::Insert(value) => (INVERSE_INSERT, value),
        Inverse::Replace(value) => (INVERSE_REPLACE, value),
    }
}

fn write_frame_header<W: Write>(
    writer: &mut W,
    txn_id: TxnId,
    entry_count: u32,
    payload_len: u64,
) -> std::io::Result<()> {
    let header = WalFrameHeader {
        prefix: WalHeaderPrefix { magic: HEADER_MAGIC, version: U16::new(WAL_FORMAT_VERSION) },
        txn_id: U64::new(txn_id),
        record_count: U32::new(entry_count),
        payload_len: U64::new(payload_len),
    };
    writer.write_all(header.as_bytes())
}

fn write_frame_footer<W: Write>(
    writer: &mut W,
    txn_id: TxnId,
    payload_crc32: u32,
) -> std::io::Result<()> {
    let footer = WalFrameFooter {
        magic: FOOTER_MAGIC,
        txn_id: U64::new(txn_id),
        payload_crc32: U32::new(payload_crc32),
    };
    writer.write_all(footer.as_bytes())
}

fn encode_record(
    emit: &mut impl FnMut(&[u8]) -> Result<(), LogManagerError>,
    record: &LogRecord<'_>,
) -> Result<(), LogManagerError> {
    let header = |kind| WalRecordHeader { prev_lsn: U64::new(record.prev_lsn), kind };
    match record.kind {
        LogRecordKind::Begin => emit(header(KIND_BEGIN).as_bytes())?,
        LogRecordKind::Commit => emit(header(KIND_COMMIT).as_bytes())?,
        LogRecordKind::Rollback => emit(header(KIND_ROLLBACK).as_bytes())?,
        LogRecordKind::PageUpdate { page_id, incarnation, before_lsn, redo, undo } => {
            emit(header(KIND_PAGE_UPDATE).as_bytes())?;
            emit(&(*page_id).to_le_bytes())?;
            emit(&(*incarnation).to_le_bytes())?;
            emit(&(*before_lsn).to_le_bytes())?;
            encode_operation(emit, redo)?;
            encode_patch(emit, undo)?;
        }
        LogRecordKind::PageCompensation { page_id, incarnation, redo, undo_next_lsn } => {
            emit(header(KIND_PAGE_COMPENSATION).as_bytes())?;
            emit(&(*page_id).to_le_bytes())?;
            emit(&(*incarnation).to_le_bytes())?;
            emit(&(*undo_next_lsn).to_le_bytes())?;
            encode_patch(emit, redo)?;
        }
        LogRecordKind::AllocationCompensation { page_id, allocated, undo_next_lsn } => {
            emit(header(KIND_ALLOCATION_COMPENSATION).as_bytes())?;
            emit(&(*page_id).to_le_bytes())?;
            emit(&(*undo_next_lsn).to_le_bytes())?;
            emit(&[u8::from(*allocated)])?;
        }
        LogRecordKind::LogicalEdit { undo, undo_next_lsn } => {
            let (tag, value) = inverse_payload(&undo.action);
            let (key_len, value_len) = logical_lengths(undo, value)?;
            emit(header(KIND_LOGICAL_EDIT).as_bytes())?;
            emit(&(*undo_next_lsn).to_le_bytes())?;
            emit(&(undo.root).to_le_bytes())?;
            emit(&(undo.incarnation).to_le_bytes())?;
            emit(&[tag])?;
            emit(&key_len.to_le_bytes())?;
            emit(&value_len.to_le_bytes())?;
            emit(&undo.key)?;
            emit(value)?;
        }
        LogRecordKind::SkipUndo { undo_next_lsn } => {
            emit(header(KIND_SKIP_UNDO).as_bytes())?;
            emit(&(*undo_next_lsn).to_le_bytes())?;
        }
        LogRecordKind::PageInit { page_id, kind } => {
            emit(header(KIND_PAGE_INIT).as_bytes())?;
            emit(&(*page_id).to_le_bytes())?;
            emit(&[*kind as u8])?;
        }
        LogRecordKind::PageDealloc { page_id } => {
            emit(header(KIND_PAGE_DEALLOC).as_bytes())?;
            emit(&(*page_id).to_le_bytes())?;
        }
    }
    Ok(())
}

fn encode_operation(
    emit: &mut impl FnMut(&[u8]) -> Result<(), LogManagerError>,
    operation: &PageOperation,
) -> Result<(), LogManagerError> {
    match operation {
        PageOperation::Patch(patch) => {
            emit(&[OP_PATCH])?;
            encode_patch(emit, patch)?;
        }
        PageOperation::Leaf(LeafOperation::Delete { slot }) => {
            emit(&[OP_LEAF_DELETE])?;
            emit(&slot.to_le_bytes())?;
        }
        PageOperation::Leaf(
            op @ (LeafOperation::Insert { slot, cell } | LeafOperation::Replace { slot, cell }),
        ) => {
            let tag = if matches!(op, LeafOperation::Insert { .. }) {
                OP_LEAF_INSERT
            } else {
                OP_LEAF_REPLACE
            };
            if LeafPayload::inline_len(cell.key_len, cell.value_len, cell.overflow)
                != Some(cell.inline.len())
            {
                return Err(LogManagerError::InvalidPageOperation { tag });
            }
            emit(&[tag])?;
            emit(&slot.to_le_bytes())?;
            emit(&cell.key_len.to_le_bytes())?;
            emit(&cell.value_len.to_le_bytes())?;
            emit(&(cell.overflow.unwrap_or(NO_OVERFLOW_PAGE_ID)).to_le_bytes())?;
            emit(&cell.inline)?;
        }
    }
    Ok(())
}

fn encode_patch(
    emit: &mut impl FnMut(&[u8]) -> Result<(), LogManagerError>,
    patch: &PagePatch,
) -> Result<(), LogManagerError> {
    let len = u16::try_from(patch.bytes().len()).map_err(|_out_of_range| InvalidPagePatch)?;
    emit(&len.to_le_bytes())?;
    emit(patch.bytes())?;
    Ok(())
}
