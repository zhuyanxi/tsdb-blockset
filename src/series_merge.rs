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
use crate::error::{Error, Result};
use crate::query::SelectRequest;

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
        })
    }

    /// The block this cursor reads.
    pub fn block(&self) -> &'a BlockHandle {
        self.block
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
            return Ok(Some(series));
        }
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
