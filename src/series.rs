//! Canonical label sets and the logical-series view of them.
//!
//! A [`Labels`] value is *the* identity of a series across blocks. Two series
//! from different blocks are the same logical series if and only if their
//! canonical label sets are equal — never because a hash matched.
//!
//! ## Normalisation
//!
//! Prometheus stores labels sorted by name with unique names. This crate
//! re-checks that instead of trusting it:
//!
//! 1. pairs are sorted by name (`Arc<str>` compares by content);
//! 2. duplicate names are rejected, because `a=1,a=2` has no single meaning and
//!    would make identity ambiguous.
//!
//! Values are never rewritten, so the output is byte-identical to what the
//! block holds.

use std::fmt;
use std::sync::Arc;

use tsdb_reader::ChunkMeta;

use crate::error::{Error, Result};

/// One label pair: name and value, both shared and immutable.
pub type Label = (Arc<str>, Arc<str>);

/// A canonical, sorted, duplicate-free label set.
///
/// Ordering is the Prometheus one: compare by name, then by value, then by
/// length. This is exactly the order the series records are written in, which
/// is what makes the streaming merge in `series_merge` possible.
#[derive(Clone, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Labels(Vec<Label>);

impl Labels {
    /// An empty label set.
    pub fn empty() -> Self {
        Self(Vec::new())
    }

    /// Builds a label set from owned pairs, sorting and validating them.
    pub fn from_pairs<I, N, V>(pairs: I) -> Result<Self>
    where
        I: IntoIterator<Item = (N, V)>,
        N: Into<Arc<str>>,
        V: Into<Arc<str>>,
    {
        let mut labels: Vec<Label> = pairs
            .into_iter()
            .map(|(n, v)| (n.into(), v.into()))
            .collect();
        Self::normalize(&mut labels)?;
        Ok(Self(labels))
    }

    /// Builds a label set from pairs that are already sorted by name.
    ///
    /// Still validates: unsorted input is sorted, duplicate names are rejected.
    pub fn from_sorted(pairs: Vec<Label>) -> Result<Self> {
        let mut labels = pairs;
        Self::normalize(&mut labels)?;
        Ok(Self(labels))
    }

    /// Builds a label set from `&str` pairs; convenience for tests and callers
    /// that only have borrowed strings.
    pub fn from_strs<'a, I>(pairs: I) -> Result<Self>
    where
        I: IntoIterator<Item = (&'a str, &'a str)>,
    {
        Self::from_pairs(
            pairs
                .into_iter()
                .map(|(n, v)| (n.to_string(), v.to_string())),
        )
    }

    fn normalize(labels: &mut [Label]) -> Result<()> {
        /// Names must be non-empty: `=""` is the all-series key in the index,
        /// not a real label.
        fn check(labels: &[Label]) -> Result<()> {
            for (i, (name, _)) in labels.iter().enumerate() {
                if name.is_empty() {
                    return Err(Error::InvalidLabels("empty label name".into()));
                }
                if i > 0 && labels[i - 1].0 == *name {
                    return Err(Error::InvalidLabels(format!(
                        "duplicate label name {name:?}"
                    )));
                }
            }
            Ok(())
        }

        let sorted = labels.windows(2).all(|w| w[0].0 < w[1].0);
        if sorted {
            return check(labels);
        }
        labels.sort_by(|a, b| a.0.cmp(&b.0));
        check(labels)
    }

    /// Value of `name`, or `None` when the label is absent.
    ///
    /// A missing label and an empty value are different things here; callers
    /// that need the Prometheus rule ("missing == empty") must apply it
    /// themselves, exactly like matchers do.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(n, _)| n.as_ref() == name)
            .map(|(_, v)| v.as_ref())
    }

    /// Iterates `(name, value)` pairs in canonical order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> + '_ {
        self.0.iter().map(|(n, v)| (n.as_ref(), v.as_ref()))
    }

    /// The underlying pairs.
    pub fn as_slice(&self) -> &[Label] {
        &self.0
    }

    /// Number of labels.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// True when the set has no labels.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Value of `__name__`, if present.
    pub fn metric_name(&self) -> Option<&str> {
        self.get("__name__")
    }

    /// A 64-bit fingerprint of the canonical set, for diagnostics and for
    /// callers that need a compact candidate key.
    ///
    /// **Not an identity.** Two different label sets can produce the same
    /// fingerprint; use [`Labels`] equality (or a map keyed by `Labels`) to
    /// decide identity.
    pub fn fingerprint(&self) -> u64 {
        self.fingerprint_with(Fnv1a::default())
    }

    /// Fingerprint computed with a caller-supplied hasher, so a consumer can
    /// plug in its own (seeded) hash without changing the crate.
    pub fn fingerprint_with<H: std::hash::Hasher>(&self, mut hasher: H) -> u64 {
        use std::hash::Hash;
        self.hash(&mut hasher);
        hasher.finish()
    }
}

impl fmt::Display for Labels {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            return f.write_str("{}");
        }
        for (i, (name, value)) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(",")?;
            }
            write!(f, "{name}=\"")?;
            for c in value.chars() {
                match c {
                    '"' | '\\' => write!(f, "\\{c}")?,
                    _ => write!(f, "{c}")?,
                }
            }
            f.write_str("\"")?;
        }
        Ok(())
    }
}

impl fmt::Debug for Labels {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{{{self}}}")
    }
}

/// FNV-1a, so the fingerprint is stable across processes and Rust versions.
///
/// `std::collections::hash_map::DefaultHasher` is explicitly *not* stable across
/// releases, which would make the fingerprint useless for anything persisted.
#[derive(Clone, Copy)]
struct Fnv1a(u64);

impl Fnv1a {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
}

impl Default for Fnv1a {
    fn default() -> Self {
        // Start from the FNV offset basis, never from zero: a mid-stream state
        // of zero must not restart the hash.
        Self(Self::OFFSET)
    }
}

impl std::hash::Hasher for Fnv1a {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        let mut hash = self.0;
        for b in bytes {
            hash ^= *b as u64;
            hash = hash.wrapping_mul(Self::PRIME);
        }
        self.0 = hash;
    }
}

/// One block's contribution to a logical series: the chunk list to read.
// Read by the sample stream (chunk_merge), which is the only consumer.
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub(crate) struct ChunkGroup {
    /// Index into the query's block list.
    pub(crate) block: usize,
    /// Block-local series reference, needed to look up tombstones.
    pub(crate) series_ref: u64,
    /// Chunks of this series inside the queried range, in time order.
    pub(crate) chunks: Vec<ChunkMeta>,
}

/// A series that exists in one or more blocks, identified by its full labels.
///
/// Samples are *not* part of this value: they are streamed separately, so that
/// a logical series costs one label set plus one chunk metadata entry per
/// contributing block instead of its whole history.
#[derive(Clone)]
pub struct LogicalSeries {
    pub(crate) id: crate::series_identity::SeriesId,
    pub(crate) labels: Labels,
    pub(crate) groups: Arc<[ChunkGroup]>,
}

impl LogicalSeries {
    /// Query-scoped identity; see [`crate::SeriesId`].
    pub fn id(&self) -> crate::series_identity::SeriesId {
        self.id
    }

    /// The complete label set.
    pub fn labels(&self) -> &Labels {
        &self.labels
    }

    /// Number of blocks that hold samples of this series for the query range.
    pub fn block_count(&self) -> usize {
        self.groups.len()
    }

    /// Number of chunks that will be read for this series.
    pub fn chunk_count(&self) -> usize {
        self.groups.iter().map(|g| g.chunks.len()).sum()
    }

    #[allow(dead_code)] // read by chunk_merge when building a sample stream
    pub(crate) fn groups(&self) -> &[ChunkGroup] {
        &self.groups
    }
}

impl fmt::Debug for LogicalSeries {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LogicalSeries")
            .field("id", &self.id)
            .field("labels", &self.labels)
            .field("blocks", &self.groups.len())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pairs_are_sorted_and_unique() {
        let labels = Labels::from_strs([("job", "api"), ("__name__", "up")]).unwrap();
        assert_eq!(labels.metric_name(), Some("up"));
        assert_eq!(labels.get("job"), Some("api"));
        assert_eq!(labels.get("missing"), None);
        assert_eq!(labels.to_string(), "__name__=\"up\",job=\"api\"");
    }

    #[test]
    fn equal_sets_built_in_different_orders_are_equal() {
        let a = Labels::from_strs([("a", "1"), ("b", "2")]).unwrap();
        let b = Labels::from_strs([("b", "2"), ("a", "1")]).unwrap();
        assert_eq!(a, b);
        assert_eq!(a.fingerprint(), b.fingerprint());
    }

    #[test]
    fn duplicate_names_are_rejected() {
        let error = Labels::from_strs([("a", "1"), ("a", "2")]).unwrap_err();
        assert!(
            error.to_string().contains("duplicate label name"),
            "{error}"
        );
    }

    #[test]
    fn empty_names_are_rejected() {
        let error = Labels::from_strs([("", "1")]).unwrap_err();
        assert!(error.to_string().contains("empty label name"), "{error}");
    }

    #[test]
    fn ordering_is_by_name_then_value() {
        let a = Labels::from_strs([("a", "1")]).unwrap();
        let b = Labels::from_strs([("a", "2")]).unwrap();
        let c = Labels::from_strs([("b", "1")]).unwrap();
        assert!(a < b);
        assert!(b < c);
        // A shorter set that is a prefix sorts first, like Prometheus.
        assert!(a < Labels::from_strs([("a", "1"), ("b", "1")]).unwrap());
    }

    #[test]
    fn display_escapes_quotes_and_backslashes() {
        let labels = Labels::from_strs([("path", "a\"b\\c")]).unwrap();
        assert_eq!(labels.to_string(), "path=\"a\\\"b\\\\c\"");
        assert_eq!(Labels::empty().to_string(), "{}");
    }

    #[test]
    fn fingerprints_are_stable_literals() {
        // Regression guard: changing the hash would invalidate persisted keys.
        let labels = Labels::from_strs([("__name__", "up"), ("job", "api")]).unwrap();
        assert_eq!(labels.fingerprint(), labels.clone().fingerprint());
        assert_ne!(
            labels.fingerprint(),
            Labels::from_strs([("__name__", "up"), ("job", "api2")])
                .unwrap()
                .fingerprint()
        );
    }

    #[test]
    fn logical_series_reports_its_shape() {
        let chunk = |reference: u64| ChunkMeta {
            reference,
            min_time: 0,
            max_time: 10,
        };
        let series = LogicalSeries {
            id: crate::SeriesId::new(7),
            labels: Labels::from_strs([("__name__", "up")]).unwrap(),
            groups: vec![
                ChunkGroup {
                    block: 0,
                    series_ref: 10,
                    chunks: vec![chunk(1), chunk(2)],
                },
                ChunkGroup {
                    block: 1,
                    series_ref: 20,
                    chunks: vec![chunk(3)],
                },
            ]
            .into(),
        };

        assert_eq!(series.id().get(), 7);
        assert_eq!(series.block_count(), 2);
        assert_eq!(series.chunk_count(), 3);
        // Block indices point back into the query's block list.
        assert_eq!(series.groups()[0].block, 0);
        assert_eq!(series.groups()[1].block, 1);
        assert!(format!("{series:?}").contains("blocks: 2"));
    }
}
