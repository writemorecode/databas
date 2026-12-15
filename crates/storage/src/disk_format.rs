//! Borrow encoded layouts directly from fixed-size or bounds-checked regions.
//! These casts establish only the layout; format owners validate the contents.

use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

/// Borrow a fixed-size layout from a region whose length is already known.
/// For untrusted lengths, use `FromBytes::ref_from_prefix` instead.
///
/// # Panics
/// Panics if `bytes` is shorter than `size_of::<T>()`.
#[track_caller]
#[allow(clippy::expect_used, reason = "callers guarantee the region has room for T")]
pub fn expect_prefix<T: FromBytes + KnownLayout + Immutable + Unaligned>(bytes: &[u8]) -> &T {
    T::ref_from_prefix(bytes).expect("fixed layout fits in the supplied region").0
}

/// Mutably borrow a fixed-size layout from a region whose length is already known.
/// For untrusted lengths, use `FromBytes::mut_from_prefix` instead.
///
/// # Panics
/// Panics if `bytes` is shorter than `size_of::<T>()`.
#[track_caller]
#[allow(clippy::expect_used, reason = "callers guarantee the region has room for T")]
pub fn expect_prefix_mut<T: FromBytes + IntoBytes + KnownLayout + Unaligned>(
    bytes: &mut [u8],
) -> &mut T {
    T::mut_from_prefix(bytes).expect("fixed layout fits in the supplied region").0
}
