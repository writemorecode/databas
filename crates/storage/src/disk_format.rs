//! Borrow encoded layouts directly from fixed-size or bounds-checked regions.
//! These casts establish only the layout; format owners validate the contents.

use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned};

#[track_caller]
#[allow(clippy::expect_used, reason = "callers guarantee the region has room for T")]
pub fn prefix<T: FromBytes + KnownLayout + Immutable + Unaligned>(bytes: &[u8]) -> &T {
    T::ref_from_prefix(bytes).expect("fixed layout fits in the supplied region").0
}

#[track_caller]
#[allow(clippy::expect_used, reason = "callers guarantee the region has room for T")]
pub fn prefix_mut<T: FromBytes + IntoBytes + KnownLayout + Unaligned>(bytes: &mut [u8]) -> &mut T {
    T::mut_from_prefix(bytes).expect("fixed layout fits in the supplied region").0
}
