//! Relational key encoding. Storage sees only lexicographically ordered bytes.

use std::ops::Bound;

use crate::cursor::encode_table_key;
use crate::tuple::{ValueRef, encode_index};
use crate::{RelationalResult, TableKey, TableSchema, Value};

// The last allocated ID, in a private record that sorts before every u64
// row ID. Trees clustered by a declared key have no such record.
pub const TABLE_METADATA_KEY: &[u8] = &[0];

pub type KeyRange = (Bound<Vec<u8>>, Bound<Vec<u8>>);

pub fn declared_key(table: &TableSchema, values: &[Value]) -> RelationalResult<Vec<u8>> {
    encode_declared_key(table.primary_key.iter().map(|&slot| ValueRef::from(&values[slot])))
}

/// Encodes already projected primary key values in declared key order.
pub fn encode_declared_key<'a>(
    components: impl ExactSizeIterator<Item = ValueRef<'a>>,
) -> RelationalResult<Vec<u8>> {
    let count = components.len();
    let mut components = components.peekable();
    if count == 1
        && let Some(ValueRef::Integer(key)) = components.peek()
    {
        return Ok(encode_table_key(*key).to_vec());
    }
    Ok(encode_index(count, components.map(Ok))?)
}

pub fn is_row_key(table: &TableSchema, key: &[u8]) -> bool {
    if table.primary_key.is_empty() {
        return key.len() == size_of::<u64>() && key != 0_u64.to_be_bytes();
    }
    if table.integer_primary_key().is_some() {
        return key.len() == size_of::<TableKey>();
    }
    key.len() > size_of::<u32>()
        && u32::try_from(table.primary_key.len())
            .is_ok_and(|count| key.starts_with(&count.to_le_bytes()))
}

/// The half-open interval for a prefix includes both the exact prefix and
/// every possible suffix. This works with arbitrary-length row locators and
/// with indexes that store some keys without a locator suffix.
pub fn prefix_bound(
    prefix: Vec<u8>,
    inclusive: bool,
    lower: bool,
) -> RelationalResult<Bound<Vec<u8>>> {
    if inclusive == lower {
        return Ok(if lower { Bound::Included(prefix) } else { Bound::Excluded(prefix) });
    }
    // Every nonempty encoded tuple contains a field tag below 255.
    let next = prefix_successor(prefix)
        .ok_or_else(|| std::io::Error::other("invalid tuple key prefix"))?;
    Ok(if lower { Bound::Included(next) } else { Bound::Excluded(next) })
}

fn prefix_successor(mut bytes: Vec<u8>) -> Option<Vec<u8>> {
    let last = bytes.iter().rposition(|&b| b != u8::MAX)?;
    bytes.truncate(last + 1);
    bytes[last] += 1;
    Some(bytes)
}
