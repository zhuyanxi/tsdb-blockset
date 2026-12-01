//! Logical series identity.
//!
//! ## What an identity is, and what it is not
//!
//! A series is identified by its **complete canonical label set**
//! ([`crate::Labels`]). This module only adds the bookkeeping around that:
//!
//! * [`SeriesId`] is a compact handle so callers can key their own structures
//!   without carrying strings around;
//! * [`SeriesIdAllocator`] hands out those handles, one per logical series, and
//!   is owned by a single query.
//!
//! ## Scope of `SeriesId`
//!
//! An id is stable **for the duration of one query** and unique within it. It is
//! deliberately *not* a global or persistent identifier:
//!
//! * the same label set gets the same id every time it is emitted by one
//!   `SeriesSet`, so downstream operators can group by id;
//! * a second query may assign a different id to the same label set.
//!
//! Consumers that need a persistent key should store the [`crate::Labels`] or
//! [`crate::Labels::fingerprint`] and treat the latter as a *candidate* key.
//!
//! ## Why a counter instead of a hash
//!
//! Hashing a label set to an id makes collisions possible, and a collision
//! silently merges two different series. Allocating ids in emission order makes
//! that impossible by construction: identity is decided by comparing full label
//! sets during the merge, and the id is just the position of the winner.
//!
//! Series references from inside a block (`SeriesRef::id`) are never used here:
//! they are meaningful only inside their own index and collide across blocks.

use std::fmt;

use crate::series::Labels;

/// Query-scoped logical series handle.
///
/// See the [module docs](self) for the exact guarantee.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SeriesId(u64);

impl SeriesId {
    /// Wraps a raw value. Only useful for tests and for adapters that keep ids
    /// in their own storage.
    pub const fn new(raw: u64) -> Self {
        Self(raw)
    }

    /// The raw value.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Debug for SeriesId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "#{}", self.0)
    }
}

impl fmt::Display for SeriesId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Hands out [`SeriesId`]s in emission order.
///
/// One allocator per query. Cloning it would break uniqueness, so it is not
/// `Clone`.
#[derive(Debug, Default)]
pub struct SeriesIdAllocator {
    next: u64,
}

impl SeriesIdAllocator {
    /// Starts at id `0`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Allocates the next id.
    pub fn alloc(&mut self) -> SeriesId {
        let id = SeriesId(self.next);
        self.next += 1;
        id
    }

    /// How many ids have been handed out.
    pub fn len(&self) -> u64 {
        self.next
    }

    /// True when nothing has been allocated yet.
    pub fn is_empty(&self) -> bool {
        self.next == 0
    }
}

/// True when two label sets denote the same logical series.
///
/// This is plain equality on purpose: there is exactly one definition of
/// identity in the crate and no hashing step that could disagree with it.
pub fn same_series(a: &Labels, b: &Labels) -> bool {
    a == b
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::hash::Hasher;

    /// A hasher that maps everything to zero, to prove identity does not depend
    /// on the hash.
    struct ConstantHasher;

    impl Hasher for ConstantHasher {
        fn finish(&self) -> u64 {
            0
        }
        fn write(&mut self, _bytes: &[u8]) {}
    }

    #[test]
    fn ids_are_unique_and_ordered() {
        let mut alloc = SeriesIdAllocator::new();
        assert!(alloc.is_empty());
        let a = alloc.alloc();
        let b = alloc.alloc();
        assert_ne!(a, b);
        assert_eq!(a.get(), 0);
        assert_eq!(b.get(), 1);
        assert_eq!(alloc.len(), 2);
        assert_eq!(a.to_string(), "0");
        assert_eq!(format!("{b:?}"), "#1");
    }

    #[test]
    fn identity_is_label_equality_not_the_fingerprint() {
        let a = Labels::from_strs([("__name__", "up"), ("job", "api")]).unwrap();
        let b = Labels::from_strs([("__name__", "up"), ("job", "web")]).unwrap();
        // The forced hasher makes both fingerprints equal.
        assert_eq!(
            a.fingerprint_with(ConstantHasher),
            b.fingerprint_with(ConstantHasher)
        );
        // Identity still tells them apart.
        assert!(!same_series(&a, &b));
        assert!(same_series(&a, &a.clone()));
    }

    #[test]
    fn label_order_does_not_change_identity() {
        let a = Labels::from_strs([("a", "1"), ("b", "2")]).unwrap();
        let b = Labels::from_strs([("b", "2"), ("a", "1")]).unwrap();
        assert!(same_series(&a, &b));
    }
}
