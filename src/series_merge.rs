//! Per-block matcher dispatch and the cross-block series merge.
//!
//! ## Layers
//!
//! 1. [`BlockCursor`] runs one matcher list against **one** block. It owns the
//!    postings plan for that block, resolves references lazily and skips series
//!    whose chunks do not reach the query range.
//! 2. `MergedSeriesSet` (see [`crate::BlockSet::select`]) pulls one candidate
//!    from each cursor and merges them by label set. It is added by the
//!    series-merge task; this module owns both so the ordering assumption lives
//!    in one place.
//!
//! ## Why the merge can stream
//!
//! Prometheus writes series records in label order and derives a series
//! reference from the record offset (`offset / 16` for index v2/v3). Postings
//! lists are sorted by reference, so **iterating a postings list walks label sets
//! in ascending order**. A k-way merge over one cursor per block therefore needs
//! only the current candidate of each block: `O(blocks)` memory, not
//! `O(series)`.
//!
//! The assumption is checked while streaming: each cursor reports the label set
//! it just produced, and the merged set refuses to emit anything if a block
//! returns labels out of order. A hand-written or corrupt index then fails loudly
//! instead of silently producing a wrong grouping.
//!
//! ## Sequential, not parallel
//!
//! Blocks are queried sequentially. Locating series only touches the postings
//! and series sections, and the expensive part — chunk decoding — is driven by
//! the consumer one series at a time, so spawning a task per block would add
//! synchronisation without creating parallelism the output order allows.
//! Parallel *queries* are a different matter: [`crate::BlockSet`] is `Sync` and
//! each query builds its own cursors.
//!
//! ## No metadata cache
//!
//! Series metadata is resolved, used and dropped: a [`tsdb_reader::SeriesRef`]
//! holds the labels and chunk list of exactly one series. There is no cache, so
//! memory stays bounded by the number of blocks, and no cache needs invalidating
//! when a block is refreshed.

use std::ops::Range;

use tsdb_reader::{chunks::chunk_index_range, BoxPostings, ChunkMeta, SeriesRef};

use crate::block_handle::{BlockHandle, BlockParts};
use crate::block_set::BlockErrorPolicy;
use crate::error::{Error, Result};
use crate::query::{Cancellation, QueryStats, SelectRequest, TimeRange};
use crate::series::{ChunkGroup, Labels, LogicalSeries};
use crate::series_identity::{SeriesId, SeriesIdAllocator};

/// A lazy matcher iterator over the series of one block.
///
/// Created through [`crate::BlockSet::open_cursors`].
pub struct BlockCursor<'a> {
    block: &'a BlockHandle,
    parts: &'a BlockParts,
    postings: BoxPostings<'a>,
    range: crate::TimeRange,
    exhausted: bool,
    scanned: u64,
    /// Labels of the previous emission, to enforce ascending order.
    last: Option<Labels>,
}

impl<'a> BlockCursor<'a> {
    /// Builds a cursor for `block`.
    ///
    /// Fails when the index has no label space or the matcher plan cannot be
    /// compiled; both are reported as block errors.
    pub(crate) fn new(block: &'a BlockHandle, request: &SelectRequest) -> Result<Self> {
        let parts = block.parts().as_ref();
        let postings = parts
            .index
            .postings_for_matchers(&request.matchers)
            .map_err(|e| Error::block(block.id(), e))?;
        Ok(Self {
            block,
            parts,
            postings,
            range: request.time_range,
            exhausted: false,
            scanned: 0,
            last: None,
        })
    }

    /// The block this cursor reads.
    pub fn block(&self) -> &'a BlockHandle {
        self.block
    }

    /// The opened parts of that block, for the sample stream.
    pub(crate) fn parts(&self) -> &'a BlockParts {
        self.parts
    }

    /// Series references resolved so far, including the ones skipped because
    /// their chunks miss the range.
    pub fn scanned(&self) -> u64 {
        self.scanned
    }

    /// True once the postings list is exhausted.
    pub fn is_exhausted(&self) -> bool {
        self.exhausted
    }

    /// Returns the next matching series that has samples in the query range.
    ///
    /// Series are produced in label order, which is what makes the merge
    /// possible; series whose chunks all fall outside the range are skipped
    /// without decoding anything.
    pub fn next_series(&mut self) -> Result<Option<SeriesRef>> {
        if self.exhausted || self.range.is_empty() {
            return Ok(None);
        }
        loop {
            let Some(reference) = self
                .postings
                .next()
                .map_err(|e| Error::block(self.block.id(), e))?
            else {
                self.exhausted = true;
                return Ok(None);
            };
            self.scanned += 1;

            let series = self
                .parts
                .index
                .series_by_ref(reference)
                .map_err(|e| Error::block(self.block.id(), e))?;
            if chunk_window(&series.chunks, self.range).is_empty() {
                // The labels matched but the data does not reach the range.
                continue;
            }

            // The merge below relies on label order, which holds for a
            // Prometheus index because references are record offsets. Check it
            // instead of trusting it: a corrupt block must not silently produce
            // a wrong grouping.
            let labels = series_labels(&series).map_err(|e| Error::block(self.block.id(), e))?;
            if let Some(previous) = &self.last {
                if *previous >= labels {
                    return Err(Error::block(
                        self.block.id(),
                        tsdb_reader::Error::corrupt(format!(
                            "series records are not in ascending label order: {labels} after {previous}"
                        )),
                    ));
                }
            }
            self.last = Some(labels);
            return Ok(Some(series));
        }
    }
}

/// Reads the label set of a resolved series record.
///
/// `tsdb-reader` already returns labels sorted by name; this re-validates them
/// (and rejects duplicate names) because a malformed index must fail here rather
/// than make two different series look identical.
pub(crate) fn series_labels(series: &SeriesRef) -> std::result::Result<Labels, tsdb_reader::Error> {
    Labels::from_sorted(series.labels.clone())
        .map_err(|e| tsdb_reader::Error::corrupt(format!("series labels: {e}")))
}

/// Policies and range a merge runs with.
#[derive(Debug, Clone)]
pub(crate) struct MergeOptions {
    pub(crate) block_errors: BlockErrorPolicy,
    pub(crate) duplicates: crate::overlap::DuplicatePolicy,
    pub(crate) max_series: Option<usize>,
    pub(crate) cancellation: Option<Cancellation>,
    pub(crate) range: TimeRange,
}

/// The cross-block merge: one logical series per distinct label set.
///
/// Created by [`crate::BlockSet::select`]. Memory use is
/// `O(blocks)`; see the module docs for why that is possible.
pub struct MergedSeriesSet<'a> {
    cursors: Vec<BlockCursor<'a>>,
    /// Current candidate per cursor.
    heads: Vec<Option<SeriesRef>>,
    /// Labels of the current candidate, built once per advance.
    head_labels: Vec<Option<Labels>>,
    /// Cursors that produced their last series (or failed and were collected).
    done: Vec<bool>,
    ids: SeriesIdAllocator,
    options: MergeOptions,
    stats: QueryStats,
    errors: Vec<Error>,
    finished: bool,
    /// Holds the query slot until this set is dropped.
    _permit: Option<crate::block_set::QueryPermit>,
}

impl<'a> MergedSeriesSet<'a> {
    pub(crate) fn new(
        cursors: Vec<BlockCursor<'a>>,
        errors: Vec<Error>,
        stats: QueryStats,
        options: MergeOptions,
        permit: Option<crate::block_set::QueryPermit>,
    ) -> Self {
        let count = cursors.len();
        Self {
            cursors,
            heads: (0..count).map(|_| None).collect(),
            head_labels: (0..count).map(|_| None).collect(),
            done: vec![false; count],
            ids: SeriesIdAllocator::new(),
            options,
            stats,
            errors,
            finished: false,
            _permit: permit,
        }
    }

    /// Returns the next logical series, or `None` when every block is drained.
    ///
    /// All blocks that hold the same label set are consumed in one step, so a
    /// series is emitted exactly once per query.
    ///
    /// Not `Iterator`: the item is fallible, and `Iterator<Item = Result<_>>`
    /// stops at the first error while a query may want to keep its cursor. The
    /// name follows the crate's [`SeriesSet`](crate::SeriesSet) contract.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Result<Option<LogicalSeries>> {
        if self.finished {
            return Ok(None);
        }
        if let Some(token) = &self.options.cancellation {
            token.check()?;
        }
        self.advance_cursors()?;

        let Some(minimum) = self.minimum_head() else {
            self.finished = true;
            return Ok(None);
        };

        let mut groups: Vec<ChunkGroup> = Vec::new();
        for index in 0..self.cursors.len() {
            let matches = self.head_labels[index]
                .as_ref()
                .is_some_and(|labels| *labels == minimum);
            if !matches {
                continue;
            }
            let series = self.heads[index]
                .take()
                .expect("a head with labels is present");
            self.head_labels[index] = None;
            let window = chunk_window(&series.chunks, self.options.range);
            groups.push(ChunkGroup {
                block: index,
                series_ref: series.id,
                chunks: series.chunks[window].to_vec(),
            });
        }
        debug_assert!(!groups.is_empty(), "the minimum came from some cursor");
        groups.sort_by_key(|group| group.block);

        if let Some(limit) = self.options.max_series {
            if self.stats.series_emitted as usize >= limit {
                return Err(Error::TooManySeries { limit });
            }
        }

        let id: SeriesId = self.ids.alloc();
        self.stats.series_emitted += 1;
        Ok(Some(LogicalSeries {
            id,
            labels: minimum,
            groups: groups.into(),
        }))
    }

    /// Pulls one candidate per cursor that does not have one yet.
    fn advance_cursors(&mut self) -> Result<()> {
        for index in 0..self.cursors.len() {
            if self.heads[index].is_some() || self.done[index] {
                continue;
            }
            match self.cursors[index].next_series() {
                Ok(Some(series)) => {
                    let labels = series_labels(&series)
                        .map_err(|e| Error::block(self.cursors[index].block().id(), e))?;
                    self.heads[index] = Some(series);
                    self.head_labels[index] = Some(labels);
                }
                Ok(None) => self.done[index] = true,
                Err(error) => match self.options.block_errors {
                    BlockErrorPolicy::Fail => return Err(error),
                    BlockErrorPolicy::Collect => {
                        self.stats.errors += 1;
                        self.errors.push(error);
                        // The block stops contributing; the caller can see why.
                        self.done[index] = true;
                    }
                },
            }
        }
        Ok(())
    }

    /// Smallest label set among the current candidates.
    fn minimum_head(&self) -> Option<Labels> {
        let mut minimum: Option<&Labels> = None;
        for labels in self.head_labels.iter().flatten() {
            if minimum.is_none_or(|current| labels < current) {
                minimum = Some(labels);
            }
        }
        minimum.cloned()
    }

    /// Streams the samples of one logical series.
    ///
    /// The stream borrows this set (for the block handles) and the series (for
    /// the chunk lists), and decodes at most one chunk per block at a time.
    pub fn samples<'b, 's>(
        &'b self,
        series: &'s LogicalSeries,
    ) -> crate::chunk_merge::SampleStream<'b, 's> {
        let cursors = series
            .groups()
            .iter()
            .map(|group| {
                let cursor = &self.cursors[group.block];
                crate::chunk_merge::BlockSamples::new(
                    cursor.parts(),
                    cursor.block().id(),
                    &group.chunks,
                    group.series_ref,
                    self.options.range,
                )
            })
            .collect();
        crate::chunk_merge::SampleStream::new(
            cursors,
            self.options.range,
            self.options.duplicates,
            self.options.cancellation.clone(),
            series.labels().to_string(),
        )
    }

    /// Counters describing the series merge so far.
    ///
    /// Covers block and series counts. Chunk and sample counters belong to the
    /// [`crate::SampleStream`] that reads them: keeping them here would mean an
    /// atomic update per sample, which costs more than the bookkeeping is worth.
    pub fn stats(&self) -> QueryStats {
        let mut stats = self.stats;
        stats.blocks_opened = self.cursors.len();
        stats.series_scanned = self.cursors.iter().map(|cursor| cursor.scanned()).sum();
        stats
    }

    /// Block failures tolerated by [`BlockErrorPolicy::Collect`].
    pub fn errors(&self) -> &[Error] {
        &self.errors
    }

    /// True once every cursor is drained.
    pub fn is_finished(&self) -> bool {
        self.finished
    }

    /// Number of blocks taking part in the merge.
    pub fn block_count(&self) -> usize {
        self.cursors.len()
    }

    /// Identity allocator state: how many logical series were assigned an id.
    pub fn series_allocated(&self) -> u64 {
        self.ids.len()
    }
}

impl crate::query::SeriesSet for MergedSeriesSet<'_> {
    fn next(&mut self) -> Result<Option<LogicalSeries>> {
        MergedSeriesSet::next(self)
    }
}

impl std::fmt::Debug for MergedSeriesSet<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MergedSeriesSet")
            .field("blocks", &self.cursors.len())
            .field("emitted", &self.stats.series_emitted)
            .field("finished", &self.finished)
            .finish()
    }
}

impl std::fmt::Debug for BlockCursor<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockCursor")
            .field("block", &self.block.id())
            .field("scanned", &self.scanned)
            .field("exhausted", &self.exhausted)
            .finish()
    }
}

/// Chunks of `chunks` that can hold samples in `range`.
///
/// Thin wrapper so the boundary rule comes from `tsdb-reader` (closed chunk
/// metadata, half-open query range) and is not reimplemented here.
pub(crate) fn chunk_window(chunks: &[ChunkMeta], range: crate::TimeRange) -> Range<usize> {
    chunk_index_range(chunks, range)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunk_window_follows_the_reader_rules() {
        let chunks = [
            ChunkMeta {
                reference: 0,
                min_time: 0,
                max_time: 9,
            },
            ChunkMeta {
                reference: 1,
                min_time: 10,
                max_time: 19,
            },
            ChunkMeta {
                reference: 2,
                min_time: 20,
                max_time: 29,
            },
        ];
        // Range ends exactly at a chunk boundary: that chunk is excluded.
        let range = crate::TimeRange::new(0, 10);
        assert_eq!(chunk_window(&chunks, range), 0..1);
        // Range starts exactly at a chunk boundary: that chunk is included.
        let range = crate::TimeRange::new(10, 20);
        assert_eq!(chunk_window(&chunks, range), 1..2);
        // Empty range decodes nothing.
        assert!(chunk_window(&chunks, crate::TimeRange::new(5, 5)).is_empty());
        // Everything.
        assert_eq!(chunk_window(&chunks, crate::TimeRange::all()), 0..3);
    }
}
