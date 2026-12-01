//! Merging the chunks of one logical series into a single ordered sample stream.
//!
//! A logical series is spread over several blocks; inside a block its samples
//! live in chunks. This module turns that structure back into one sequence:
//!
//! ```text
//! block A: [chunk][chunk]
//! block B:      [chunk][chunk]
//!              ↓  k-way merge on timestamp
//! output:  t0 t1 t2 t3 t4 …
//! ```
//!
//! ## What is preserved
//!
//! * timestamps and values, unchanged: no lookback, no step snapping, no PromQL
//!   function is applied here;
//! * integer histograms keep `u64`/`i64` counts, float histograms keep `f64`
//!   counts, and the two are never converted into each other;
//! * stale markers survive as the reserved NaN payload and are recognisable via
//!   [`Sample::is_stale`];
//! * tombstones are applied by asking `tsdb-reader` — deletion semantics are not
//!   reimplemented here.
//!
//! ## Memory
//!
//! One decoded chunk per contributing block is held, plus one pending sample per
//! block. A series spanning a year of two-hour blocks therefore costs
//! `O(blocks)` decoded chunks at a time, never the whole range.
//!
//! ## Boundaries
//!
//! Chunk metadata is a closed interval while the query range is half-open, so a
//! chunk that merely *touches* the range start or end is decoded and then filtered
//! per sample. A sample whose timestamp equals `end` is never emitted.

use tsdb_reader::{
    chunkenc, chunks::chunk_index_range, ChunkMeta, FloatHistogramSample, IntHistogramSample,
    SampleSink,
};

use crate::block_handle::BlockParts;
use crate::error::{Error, Result};
use crate::overlap::DuplicatePolicy;
use crate::query::{Cancellation, QueryStats, TimeRange};
use crate::sample::{Sample, SampleValue};

/// Streams the samples of one logical series, in timestamp order.
///
/// Created by [`crate::MergedSeriesSet::samples`].
pub struct SampleStream<'a, 's> {
    cursors: Vec<BlockSamples<'a, 's>>,
    /// Pending sample per cursor, already filtered and tombstone-checked.
    heads: Vec<Option<Sample>>,
    duplicates: DuplicatePolicy,
    cancellation: Option<Cancellation>,
    series: String,
    stats: QueryStats,
    finished: bool,
}

impl<'a, 's> SampleStream<'a, 's> {
    pub(crate) fn new(
        cursors: Vec<BlockSamples<'a, 's>>,
        // `range` has already been handed to each block cursor, which needs it
        // to filter samples of a chunk that only touches the boundary.
        _range: TimeRange,
        duplicates: DuplicatePolicy,
        cancellation: Option<Cancellation>,
        series: String,
    ) -> Self {
        let count = cursors.len();
        Self {
            cursors,
            heads: (0..count).map(|_| None).collect(),
            duplicates,
            cancellation,
            series,
            stats: QueryStats::default(),
            finished: false,
        }
    }

    /// Returns the next sample, or `None` at the end of the series.
    pub fn next_sample(&mut self) -> Result<Option<Sample>> {
        if self.finished {
            return Ok(None);
        }
        if let Some(token) = &self.cancellation {
            token.check()?;
        }

        self.fill_heads()?;

        let Some(timestamp) = self.heads.iter().flatten().map(|s| s.timestamp).min() else {
            self.finished = true;
            return Ok(None);
        };

        // Which blocks produced this timestamp?
        let mut contributors: Vec<usize> = Vec::new();
        for (index, head) in self.heads.iter().enumerate() {
            if head.as_ref().is_some_and(|s| s.timestamp == timestamp) {
                contributors.push(index);
            }
        }

        let keep = if contributors.len() == 1 {
            contributors[0]
        } else {
            self.stats.duplicates_dropped += (contributors.len() - 1) as u64;
            match self.duplicates {
                DuplicatePolicy::Error => {
                    let first = &self.cursors[contributors[0]];
                    let second = &self.cursors[contributors[1]];
                    return Err(Error::DuplicateTimestamp {
                        series: self.series.clone(),
                        timestamp,
                        first: first.block_id.to_string(),
                        second: second.block_id.to_string(),
                    });
                }
                // Cursors are in selection order: lowest index is the earlier
                // block (min_time, then ULID).
                DuplicatePolicy::KeepFirst => contributors[0],
                DuplicatePolicy::KeepLast => contributors[contributors.len() - 1],
            }
        };

        // Take every contributor, not just the winner: leaving a loser's head in
        // place would make the same timestamp the minimum again on the next call
        // and emit it twice.
        let mut taken: Vec<Option<Sample>> = contributors
            .iter()
            .map(|index| self.heads[*index].take())
            .collect();
        let position = contributors
            .iter()
            .position(|index| *index == keep)
            .expect("the kept index is a contributor");
        taken[position].take().map_or_else(
            || {
                self.finished = true;
                Ok(None)
            },
            |sample| {
                self.stats.samples_emitted += 1;
                Ok(Some(sample))
            },
        )
    }

    fn fill_heads(&mut self) -> Result<()> {
        for index in 0..self.cursors.len() {
            if self.heads[index].is_some() {
                continue;
            }
            self.heads[index] = self.cursors[index].next_sample()?;
        }
        Ok(())
    }

    /// Counters for this stream.
    pub fn stats(&self) -> QueryStats {
        let mut stats = self.stats;
        stats.chunks_read = self.cursors.iter().map(|c| c.chunks_read).sum();
        stats.samples_filtered = self.cursors.iter().map(|c| c.filtered).sum();
        stats.blocks_opened = self.cursors.len();
        stats
    }

    /// Number of blocks contributing to this series.
    pub fn block_count(&self) -> usize {
        self.cursors.len()
    }

    /// True once every block is drained.
    pub fn is_finished(&self) -> bool {
        self.finished
    }

    /// Stops reading and releases the decoded buffers.
    ///
    /// Equivalent to dropping the stream, but usable when the stream is owned by
    /// something that outlives the query (a cache, a request context).
    pub fn close(&mut self) {
        for cursor in &mut self.cursors {
            cursor.close();
        }
        self.heads.clear();
        self.finished = true;
    }
}

impl crate::query::SampleIterator for SampleStream<'_, '_> {
    fn next_sample(&mut self) -> Result<Option<Sample>> {
        SampleStream::next_sample(self)
    }
}

impl std::fmt::Debug for SampleStream<'_, '_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SampleStream")
            .field("series", &self.series)
            .field("blocks", &self.cursors.len())
            .field("emitted", &self.stats.samples_emitted)
            .finish()
    }
}

/// One block's contribution to a series: its chunk list plus a decode buffer.
pub(crate) struct BlockSamples<'a, 's> {
    parts: &'a BlockParts,
    block_id: &'a str,
    chunks: &'s [ChunkMeta],
    /// Index of the next chunk to decode.
    next_chunk: usize,
    /// Decoded samples of the current chunk; slots are taken as they are emitted.
    buffer: Vec<Option<Sample>>,
    cursor: usize,
    /// Series reference inside this block, for tombstone lookups.
    series_ref: u64,
    /// Tombstone intervals of this series; empty in the common case.
    deleted: Vec<(i64, i64)>,
    range: TimeRange,
    chunks_read: u64,
    filtered: u64,
    done: bool,
}

impl<'a, 's> BlockSamples<'a, 's> {
    pub(crate) fn new(
        parts: &'a BlockParts,
        block_id: &'a str,
        chunks: &'s [ChunkMeta],
        series_ref: u64,
        range: TimeRange,
    ) -> Self {
        let deleted = parts.tombstones.intervals(series_ref).to_vec();
        Self {
            parts,
            block_id,
            chunks,
            next_chunk: 0,
            buffer: Vec::new(),
            cursor: 0,
            series_ref,
            deleted,
            range,
            chunks_read: 0,
            filtered: 0,
            done: false,
        }
    }

    fn close(&mut self) {
        self.buffer.clear();
        self.cursor = 0;
        self.done = true;
    }

    fn next_sample(&mut self) -> Result<Option<Sample>> {
        loop {
            if let Some(slot) = self.buffer.get_mut(self.cursor) {
                self.cursor += 1;
                if let Some(sample) = slot.take() {
                    if !self.range.contains(sample.timestamp) {
                        self.filtered += 1;
                        continue;
                    }
                    if !self.deleted.is_empty()
                        && tsdb_reader::tombstones::is_deleted(&self.deleted, sample.timestamp)
                    {
                        self.filtered += 1;
                        continue;
                    }
                    return Ok(Some(sample));
                }
                continue;
            }
            if !self.load_next_chunk()? {
                self.done = true;
                return Ok(None);
            }
        }
    }

    /// Decodes the next chunk that overlaps the range into `buffer`.
    fn load_next_chunk(&mut self) -> Result<bool> {
        while self.next_chunk < self.chunks.len() {
            let meta = self.chunks[self.next_chunk];
            self.next_chunk += 1;
            // The chunk window already excludes chunks outside the range; this
            // keeps the per-sample filter honest for a chunk that only touches
            // the boundary.
            if chunk_index_range(&[meta], self.range).is_empty() {
                continue;
            }

            self.buffer.clear();
            self.cursor = 0;
            let slice = self
                .parts
                .chunks
                .chunk(meta.reference)
                .map_err(|e| Error::block(self.block_id, e))?;

            let mut sink = OwnedSink {
                out: &mut self.buffer,
            };
            chunkenc::decode(slice.encoding, slice.data, &mut sink).map_err(|e| {
                Error::block(
                    self.block_id,
                    tsdb_reader::Error::corrupt(format!(
                        "series ref {}, chunk ref {:#x}, encoding {}: {e}",
                        self.series_ref,
                        meta.reference,
                        chunkenc::encoding_name(slice.encoding)
                    )),
                )
            })?;
            self.chunks_read += 1;
            if !self.buffer.is_empty() {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Copies decoded samples out of the decoder's scratch buffers.
struct OwnedSink<'v> {
    out: &'v mut Vec<Option<Sample>>,
}

impl SampleSink for OwnedSink<'_> {
    fn push_float(&mut self, ts: i64, value: f64) {
        self.out.push(Some(Sample::float(ts, value)));
    }

    fn push_int_histogram(&mut self, histogram: &IntHistogramSample<'_>) {
        self.out.push(Some(Sample {
            timestamp: histogram.ts,
            value: SampleValue::IntHistogram(histogram.into()),
        }));
    }

    fn push_float_histogram(&mut self, histogram: &FloatHistogramSample<'_>) {
        self.out.push(Some(Sample {
            timestamp: histogram.ts,
            value: SampleValue::FloatHistogram(histogram.into()),
        }));
    }
}

impl std::fmt::Debug for BlockSamples<'_, '_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockSamples")
            .field("block", &self.block_id)
            .field("chunks", &self.chunks.len())
            .field("next_chunk", &self.next_chunk)
            .field("done", &self.done)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sample::{FloatHistogram, IntHistogram};
    use tsdb_reader::{CounterResetHint, Span};

    #[test]
    fn the_sink_copies_histograms_by_value() {
        let mut buffer = Vec::new();
        let mut sink = OwnedSink { out: &mut buffer };
        let int = IntHistogramSample {
            ts: 7,
            st: 1,
            count: 1 << 60,
            zero_count: 2,
            sum: 3.0,
            schema: 1,
            zero_threshold: 0.0,
            pos_spans: &[Span {
                offset: 1,
                length: 2,
            }],
            neg_spans: &[],
            pos_counts: &[1 << 40],
            neg_counts: &[],
            pos_deltas: &[1],
            neg_deltas: &[],
            custom_values: &[],
            chunk_reset_hint: CounterResetHint::Unknown,
            counter_reset_hint: CounterResetHint::NotCounterReset,
        };
        sink.push_int_histogram(&int);
        sink.push_float_histogram(&FloatHistogramSample {
            ts: 8,
            st: 0,
            count: 1.5,
            zero_count: 0.0,
            sum: 1.0,
            schema: 0,
            zero_threshold: 0.0,
            pos_spans: &[],
            neg_spans: &[],
            pos_buckets: &[1.5],
            neg_buckets: &[],
            custom_values: &[],
            chunk_reset_hint: CounterResetHint::Unknown,
            counter_reset_hint: CounterResetHint::NotCounterReset,
        });

        assert_eq!(buffer.len(), 2);
        let first = buffer[0].as_ref().expect("sample");
        assert_eq!(first.timestamp, 7);
        match &first.value {
            SampleValue::IntHistogram(IntHistogram { count, .. }) => assert_eq!(*count, 1 << 60),
            other => panic!("expected an integer histogram, got {other:?}"),
        }
        match &buffer[1].as_ref().expect("sample").value {
            SampleValue::FloatHistogram(FloatHistogram { count, .. }) => {
                assert_eq!(*count, 1.5);
            }
            other => panic!("expected a float histogram, got {other:?}"),
        }
    }
}
