//! Overlap, compaction lineage and the policies that resolve them.
//!
//! Two blocks can cover the same timestamps for two very different reasons, and
//! the difference decides what a query should do:
//!
//! * **compaction** — a child block was built from one or more parents. The
//!   parents are still on disk (Prometheus deletes them later), but reading both
//!   would emit the same samples twice. The child *replaces* the parents, so the
//!   parents are dropped from the queryable set.
//! * **unrelated overlap** — two blocks genuinely overlap, for example after a
//!   crash during compaction, or because a directory was assembled by hand.
//!   There is no correct answer here, so the default is to refuse the query and
//!   make the caller choose a policy.
//!
//! Nothing in this module silently deduplicates: every exclusion is recorded in
//! [`crate::BlockCatalog::superseded`] or [`crate::BlockCatalog::conflicts`], and
//! duplicate timestamps inside one series are governed by [`DuplicatePolicy`].
//!
//! The decisions are expressed over [`BlockFacts`] — the few `meta.json` fields
//! that matter — so they can be reasoned about and tested without opening a
//! block.

use tsdb_reader::meta::ParentMeta;

use crate::block_handle::BlockHandle;

/// How a child block declares that it was built from a parent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lineage {
    /// The parent ULID appears in `compaction.parents`.
    Parent,
    /// The parent ULID appears in `compaction.sources` only.
    Source,
}

impl Lineage {
    /// Human-readable form, used in reports.
    pub fn as_str(self) -> &'static str {
        match self {
            Lineage::Parent => "parent",
            Lineage::Source => "source",
        }
    }
}

/// The metadata fields that drive block selection and conflict resolution.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BlockFacts<'a> {
    pub(crate) id: &'a str,
    pub(crate) min_time: i64,
    pub(crate) max_time: i64,
    pub(crate) level: i32,
    pub(crate) parents: &'a [ParentMeta],
    pub(crate) sources: &'a [String],
}

impl<'a> BlockFacts<'a> {
    /// True when the block holds no time range at all.
    pub(crate) fn is_empty(&self) -> bool {
        self.max_time <= self.min_time
    }

    /// True when this block's range contains `other`'s range.
    pub(crate) fn covers(&self, other: &BlockFacts<'_>) -> bool {
        self.min_time <= other.min_time && self.max_time >= other.max_time
    }

    /// Width of the range, used as a tie-break.
    pub(crate) fn width(&self) -> i64 {
        self.max_time.saturating_sub(self.min_time)
    }
}

impl BlockHandle {
    /// The fields used by the conflict and lineage rules.
    pub(crate) fn facts(&self) -> BlockFacts<'_> {
        BlockFacts {
            id: self.id(),
            min_time: self.min_time(),
            max_time: self.max_time(),
            level: self.level(),
            parents: self.parents(),
            sources: self.sources(),
        }
    }
}

/// One parent block that a child block replaced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Supersession {
    /// ULID of the replaced (parent) block.
    pub parent: String,
    /// ULID of the replacing (child) block.
    pub child: String,
    /// How the child declared the relationship.
    pub lineage: Lineage,
}

/// Two effective blocks whose time ranges intersect without a compaction link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockConflict {
    /// Earlier block (smaller `min_time`).
    pub first: String,
    /// Later block.
    pub second: String,
    /// Start of the contested interval.
    pub min_time: i64,
    /// End of the contested interval, exclusive.
    pub max_time: i64,
}

impl std::fmt::Display for BlockConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} and {} overlap in [{}, {})",
            self.first, self.second, self.min_time, self.max_time
        )
    }
}

/// What to do when effective blocks overlap.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OverlapPolicy {
    /// Refuse the query (default). The error names both blocks and the interval.
    #[default]
    Error,
    /// Query anyway and expose the conflicts through
    /// [`crate::BlockSet::conflicts`] and the query statistics. Duplicate
    /// timestamps are then resolved by [`DuplicatePolicy`].
    Warn,
}

/// What to do when two blocks yield a sample with the same timestamp for the
/// same logical series.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DuplicatePolicy {
    /// Stop with [`crate::Error::DuplicateTimestamp`] (default).
    #[default]
    Error,
    /// Keep the sample from the earlier block in selection order (by
    /// `min_time`, then ULID) and count the drop.
    KeepFirst,
    /// Keep the sample from the later block in selection order and count the
    /// drop.
    KeepLast,
}

/// Returns how `child` declares `parent_id` as an ancestor, if at all.
pub(crate) fn lineage_of(child: &BlockFacts<'_>, parent_id: &str) -> Option<Lineage> {
    if child.id == parent_id {
        return None;
    }
    if child.parents.iter().any(|p| p.ulid == parent_id) {
        return Some(Lineage::Parent);
    }
    if child.sources.iter().any(|s| s == parent_id) {
        return Some(Lineage::Source);
    }
    None
}

/// True when `child` can stand in for `parent`.
///
/// Requirements:
///
/// 1. the child declares the parent through `compaction.parents` or
///    `compaction.sources`;
/// 2. the child's `[min_time, max_time)` covers the parent's whole range, so no
///    timestamp is lost by dropping the parent;
/// 3. they are different blocks.
///
/// The compaction *level* is deliberately not part of the test: the catalog uses
/// it only to pick between several candidates, never as evidence of a
/// relationship.
pub(crate) fn supersedes(child: &BlockFacts<'_>, parent: &BlockFacts<'_>) -> Option<Lineage> {
    let lineage = lineage_of(child, parent.id)?;
    if !child.covers(parent) {
        return None;
    }
    Some(lineage)
}

/// Finds overlaps between effective blocks.
///
/// `facts` must be sorted by `min_time`. One conflict is reported per block that
/// starts before the running maximum end, which is enough to make every
/// overlapping block observable without an O(n²) scan. Empty blocks are skipped:
/// they cannot contribute samples.
pub(crate) fn find_conflicts(facts: &[BlockFacts<'_>]) -> Vec<BlockConflict> {
    let mut conflicts = Vec::new();
    let mut max_end = i64::MIN;
    let mut max_idx: Option<usize> = None;

    for (i, block) in facts.iter().enumerate() {
        if block.is_empty() {
            continue;
        }
        if let Some(j) = max_idx {
            if block.min_time < max_end {
                conflicts.push(BlockConflict {
                    first: facts[j].id.to_string(),
                    second: block.id.to_string(),
                    min_time: block.min_time.max(facts[j].min_time),
                    max_time: block.max_time.min(max_end),
                });
            }
        }
        if block.max_time > max_end {
            max_end = block.max_time;
            max_idx = Some(i);
        }
    }
    conflicts
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parent(ulid: &str, min: i64, max: i64) -> ParentMeta {
        ParentMeta {
            ulid: ulid.to_string(),
            min_time: min,
            max_time: max,
        }
    }

    fn facts<'a>(
        id: &'a str,
        range: (i64, i64),
        level: i32,
        parents: &'a [ParentMeta],
        sources: &'a [String],
    ) -> BlockFacts<'a> {
        BlockFacts {
            id,
            min_time: range.0,
            max_time: range.1,
            level,
            parents,
            sources,
        }
    }

    #[test]
    fn lineage_is_read_from_parents_then_sources() {
        let parents = [parent("01A", 0, 100)];
        let sources = vec!["01B".to_string()];
        let child = facts("01C", (0, 100), 1, &parents, &sources);

        assert_eq!(lineage_of(&child, "01A"), Some(Lineage::Parent));
        assert_eq!(lineage_of(&child, "01B"), Some(Lineage::Source));
        assert_eq!(lineage_of(&child, "01Z"), None);
        // A block never declares itself as its own ancestor.
        assert_eq!(lineage_of(&child, "01C"), None);
    }

    #[test]
    fn a_child_must_cover_its_parent_to_replace_it() {
        let no_parents: [ParentMeta; 0] = [];
        let no_sources: [String; 0] = [];
        let parents = [parent("01A", 0, 100)];

        let covering = facts("01B", (0, 100), 1, &parents, &no_sources);
        let wider = facts("01B", (-10, 110), 1, &parents, &no_sources);
        let narrower = facts("01B", (0, 90), 1, &parents, &no_sources);
        let base = facts("01A", (0, 100), 0, &no_parents, &no_sources);

        assert_eq!(supersedes(&covering, &base), Some(Lineage::Parent));
        assert_eq!(supersedes(&wider, &base), Some(Lineage::Parent));
        assert_eq!(
            supersedes(&narrower, &base),
            None,
            "dropping a parent that is not fully covered would lose samples"
        );
    }

    #[test]
    fn conflicts_are_detected_against_the_running_maximum_end() {
        let no_parents: [ParentMeta; 0] = [];
        let no_sources: [String; 0] = [];
        let blocks = [
            facts("a", (0, 100), 0, &no_parents, &no_sources),
            facts("b", (10, 20), 0, &no_parents, &no_sources),
            facts("c", (30, 40), 0, &no_parents, &no_sources),
            facts("d", (100, 200), 0, &no_parents, &no_sources),
        ];
        let conflicts = find_conflicts(&blocks);
        // `b` and `c` both sit inside `a`; `d` starts exactly where `a` ends, so
        // the half-open convention says they do not overlap.
        assert_eq!(conflicts.len(), 2);
        assert_eq!(conflicts[0].first, "a");
        assert_eq!(conflicts[0].second, "b");
        assert_eq!(conflicts[0].min_time, 10);
        assert_eq!(conflicts[0].max_time, 20);
        assert_eq!(conflicts[1].second, "c");
        assert_eq!(conflicts[1].max_time, 40);
    }

    #[test]
    fn adjacent_and_empty_blocks_do_not_conflict() {
        let no_parents: [ParentMeta; 0] = [];
        let no_sources: [String; 0] = [];
        let blocks = [
            facts("a", (0, 100), 0, &no_parents, &no_sources),
            facts("empty", (50, 50), 0, &no_parents, &no_sources),
            facts("b", (100, 200), 0, &no_parents, &no_sources),
        ];
        assert!(find_conflicts(&blocks).is_empty());
    }
}
