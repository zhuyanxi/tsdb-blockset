//! Choosing the blocks that can hold data for a time range.
//!
//! ## Rule
//!
//! A block covers `[min_time, max_time)` and a query asks for `[start, end)`.
//! Both are half-open, so the block is relevant exactly when
//!
//! ```text
//! block.min_time < end  &&  block.max_time > start
//! ```
//!
//! The strict comparisons are what make adjacent blocks behave: a block ending at
//! `100` and a query starting at `100` do not intersect, and neither do a query
//! ending at `100` and a block starting at `100`. A sample at `end` is never
//! selected because the range excludes it.
//!
//! ## Cost
//!
//! Blocks are kept sorted by `min_time`, together with a prefix array of the
//! running `max_time`. A query does two binary searches and then touches only
//! the blocks that can actually match — `O(log n + k)` for `k` matches — instead
//! of scanning a directory that may hold thousands of blocks.
//!
//! The prefix array is also what keeps the result free of false negatives: a long
//! block that starts early and ends late still reaches the candidate window even
//! though many short blocks start after it.

use crate::block_handle::BlockHandle;
use crate::query::TimeRange;

/// A time-ordered block index.
///
/// Built once per block set; querying it is read-only and therefore safe to do
/// from several threads at once.
#[derive(Debug, Default)]
pub struct BlockSelector {
    /// Blocks sorted by `(min_time, ulid)`.
    blocks: Vec<BlockHandle>,
    /// `(min_time, max_time)` per block, parallel to `blocks`.
    bounds: Vec<(i64, i64)>,
    /// `prefix_max_end[i] = max(bounds[0..=i].1)`, non-decreasing.
    prefix_max_end: Vec<i64>,
}

impl BlockSelector {
    /// Builds an index over `blocks`.
    ///
    /// The order of the input does not matter: it is sorted by
    /// `(min_time, ulid)` so selection results are deterministic even when
    /// several blocks share a start time.
    pub fn new(blocks: impl IntoIterator<Item = BlockHandle>) -> Self {
        let mut blocks: Vec<BlockHandle> = blocks.into_iter().collect();
        blocks.sort_by(|a, b| {
            a.min_time()
                .cmp(&b.min_time())
                .then_with(|| a.id().cmp(b.id()))
        });

        let mut bounds = Vec::with_capacity(blocks.len());
        let mut prefix_max_end = Vec::with_capacity(blocks.len());
        let mut running = i64::MIN;
        for block in &blocks {
            bounds.push((block.min_time(), block.max_time()));
            running = running.max(block.max_time());
            prefix_max_end.push(running);
        }
        Self {
            blocks,
            bounds,
            prefix_max_end,
        }
    }

    /// All indexed blocks, in time order.
    pub fn blocks(&self) -> &[BlockHandle] {
        &self.blocks
    }

    /// Number of indexed blocks.
    pub fn len(&self) -> usize {
        self.blocks.len()
    }

    /// True when the index is empty.
    pub fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }

    /// Indices of the blocks that can hold samples in `range`, in time order.
    ///
    /// An empty range (including `end <= start`) selects nothing.
    pub fn select_indices(&self, range: TimeRange) -> Vec<usize> {
        window_indices(&self.bounds, &self.prefix_max_end, range)
    }

    /// The blocks that can hold samples in `range`, in time order.
    pub fn select(&self, range: TimeRange) -> Vec<&BlockHandle> {
        self.select_indices(range)
            .into_iter()
            .map(|index| &self.blocks[index])
            .collect()
    }

    /// True when `range` touches at least one block.
    pub fn any_in(&self, range: TimeRange) -> bool {
        !self.select_indices(range).is_empty()
    }

    /// Data-directory time span: `(first min_time, last max_time)`.
    ///
    /// Empty blocks are ignored, so an all-empty catalog reports `None`.
    pub fn span(&self) -> Option<(i64, i64)> {
        let min = self
            .blocks
            .iter()
            .filter(|b| !b.is_empty_block())
            .map(|b| b.min_time())
            .min()?;
        let max = self
            .blocks
            .iter()
            .filter(|b| !b.is_empty_block())
            .map(|b| b.max_time())
            .max()?;
        Some((min, max))
    }
}

/// Selects the indices of `bounds` that intersect `range`.
///
/// `prefix_max_end` must be the running maximum of `bounds[i].1`, which is what
/// lets the scan skip a prefix of blocks that all end before the range starts.
fn window_indices(bounds: &[(i64, i64)], prefix_max_end: &[i64], range: TimeRange) -> Vec<usize> {
    if range.is_empty() || bounds.is_empty() {
        return Vec::new();
    }
    debug_assert_eq!(bounds.len(), prefix_max_end.len());
    // Every candidate starts before the range ends.
    let upper = bounds.partition_point(|(min, _)| *min < range.max_time);
    if upper == 0 {
        return Vec::new();
    }
    // Then skip the prefix whose running maximum end is still at or before the
    // range start: nothing in it can reach the range.
    let lower = prefix_max_end[..upper].partition_point(|end| *end <= range.min_time);
    (lower..upper)
        .filter(|index| bounds[*index].1 > range.min_time)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn prefix(bounds: &[(i64, i64)]) -> Vec<i64> {
        let mut running = i64::MIN;
        bounds
            .iter()
            .map(|(_, max)| {
                running = running.max(*max);
                running
            })
            .collect()
    }

    fn select(bounds: &[(i64, i64)], range: (i64, i64)) -> Vec<usize> {
        window_indices(bounds, &prefix(bounds), TimeRange::new(range.0, range.1))
    }

    #[test]
    fn half_open_bounds_decide_the_edges() {
        let bounds = [(0, 100), (100, 200)];

        // Touching the end of the first block does not select it.
        assert_eq!(select(&bounds, (99, 100)), vec![0]);
        // Starting exactly at the second block selects only the second.
        assert_eq!(select(&bounds, (100, 101)), vec![1]);
        // Straddling selects both.
        assert_eq!(select(&bounds, (99, 101)), vec![0, 1]);
        // The union of both ranges.
        assert_eq!(select(&bounds, (0, 200)), vec![0, 1]);
        // Outside on either side.
        assert_eq!(select(&bounds, (-10, 0)), Vec::<usize>::new());
        assert_eq!(select(&bounds, (200, 300)), Vec::<usize>::new());
    }

    #[test]
    fn a_long_block_is_found_even_when_many_short_ones_follow() {
        // The prefix maximum is what prevents this from being missed.
        let bounds = [(0, 1000), (10, 20), (30, 40), (50, 60)];
        assert_eq!(select(&bounds, (900, 950)), vec![0]);
        assert_eq!(select(&bounds, (15, 16)), vec![0, 1]);
    }

    #[test]
    fn empty_and_reversed_ranges_select_nothing() {
        let bounds = [(0, 100)];
        assert!(select(&bounds, (50, 50)).is_empty());
        assert!(select(&bounds, (60, 50)).is_empty());
        assert!(select(&[], (0, 100)).is_empty());
    }

    #[test]
    fn duplicate_start_times_are_all_considered() {
        let bounds = [(10, 20), (10, 30), (10, 40)];
        assert_eq!(select(&bounds, (35, 36)), vec![2]);
        assert_eq!(select(&bounds, (10, 11)), vec![0, 1, 2]);
    }

    #[test]
    fn the_scan_skips_long_prefixes_and_empty_blocks() {
        let mut bounds: Vec<(i64, i64)> = (0..1000).map(|i| (i * 100, i * 100 + 50)).collect();
        bounds.push((5_000, 500_000)); // one long block at the end
        let selection = select(&bounds, (400_000, 400_100));
        assert_eq!(selection, vec![1000]);
    }
}
