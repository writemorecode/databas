use super::{
    CorruptionComponent, CorruptionError, CorruptionKind, Ordering, PageCache, PageId,
    StorageError, StorageResult, overflow,
};

pub(super) fn cell_corruption(page_id: PageId, kind: CorruptionKind) -> StorageError {
    StorageError::Corruption(CorruptionError {
        component: CorruptionComponent::Cell,
        page_id: Some(page_id),
        kind,
    })
}

pub(super) async fn materialize_payload(
    page_cache: &PageCache,
    page_id: PageId,
    inline_payload: &[u8],
    first_overflow_page_id: Option<PageId>,
    payload_len: usize,
) -> StorageResult<Vec<u8>> {
    if inline_payload.len() > payload_len {
        return Err(cell_corruption(page_id, CorruptionKind::CellLengthOutOfBounds));
    }

    let mut payload = Vec::with_capacity(payload_len);
    payload.extend_from_slice(inline_payload);
    match first_overflow_page_id {
        Some(first_overflow_page_id) => {
            overflow::append_exact(page_cache, first_overflow_page_id, &mut payload, payload_len)
                .await?
        }
        None if payload.len() != payload_len => {
            return Err(cell_corruption(page_id, CorruptionKind::CellLengthOutOfBounds));
        }
        None => {}
    }

    if payload.len() != payload_len {
        return Err(cell_corruption(page_id, CorruptionKind::CellLengthOutOfBounds));
    }
    Ok(payload)
}

pub(super) fn compare_key_prefix(
    page_id: PageId,
    inline_key: &[u8],
    key_len: usize,
    key: &[u8],
) -> StorageResult<Option<Ordering>> {
    if inline_key.len() > key_len {
        return Err(cell_corruption(page_id, CorruptionKind::CellLengthOutOfBounds));
    }

    if key.len() <= inline_key.len() {
        let ordering = inline_key[..key.len()].cmp(key);
        if ordering != Ordering::Equal {
            return Ok(Some(ordering));
        }
        return Ok(Some(key_len.cmp(&key.len())));
    }

    let ordering = inline_key.cmp(&key[..inline_key.len()]);
    if ordering != Ordering::Equal {
        return Ok(Some(ordering));
    }

    if inline_key.len() == key_len {
        return Ok(Some(Ordering::Less));
    }

    Ok(None)
}
