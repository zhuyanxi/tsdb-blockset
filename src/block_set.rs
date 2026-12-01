//! The multi-block query entry point.
//!
//! A [`BlockSet`] is what an execution engine holds: the catalog it was built
//! from, the time-ordered selector, and the policies that decide what to do about
//! overlaps and block failures. It is read-only and `Send + Sync`, so one value
//! serves many concurrent queries.
//!
//! ```text
//! catalog  ──► BlockSet ──► select(SelectRequest)
//!                             ├── BlockSelector           (which blocks)
//!                             ├── BlockCursor per block   (matcher dispatch)
//!                             └── MergedSeriesSet         (label-set merge)
//! ```
//!
//! ## Failure policy
//!
//! [`BlockErrorPolicy::Fail`] (default) stops at the first block that cannot be
//! read. [`BlockErrorPolicy::Collect`] records the failure and keeps going, which
//! is what a monitoring UI usually wants — but the caller **must** check
//! [`BlockMatches::errors`] or [`crate::QueryStats::is_complete`], because the
//! result is then incomplete by construction. Nothing is ever dropped silently.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Instant;

use crate::block_handle::BlockHandle;
use crate::block_selector::BlockSelector;
use crate::catalog::BlockCatalog;
use crate::error::{Error, Result};
use crate::overlap::{BlockConflict, DuplicatePolicy, OverlapPolicy, Supersession};
use crate::query::{Cancellation, QueryStats, SelectRequest};
use crate::series_merge::{BlockCursor, MergedSeriesSet};

/// What to do when a block cannot be read during a query.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BlockErrorPolicy {
    /// Return the error to the caller (default).
    #[default]
    Fail,
    /// Record the error, skip that block and continue.
    ///
    /// The result is then incomplete: check [`BlockMatches::errors`], or
    /// [`crate::QueryStats::is_complete`], before trusting it.
    Collect,
}

/// Configuration for [`BlockSet`].
#[derive(Debug, Clone, Default)]
pub struct BlockSetOptions {
    /// What to do with overlapping blocks that compaction does not explain.
    pub overlap: OverlapPolicy,
    /// What to do with duplicate timestamps inside one logical series.
    pub duplicates: DuplicatePolicy,
    /// Whether one unreadable block aborts the query.
    pub block_errors: BlockErrorPolicy,
    /// Upper bound on emitted logical series.
    ///
    /// Defaults to `None`. A bound turns a runaway high-cardinality query into
    /// [`Error::TooManySeries`] instead of unbounded memory use.
    pub max_series: Option<usize>,
    /// Cooperative cancellation checked by every iterator.
    pub cancellation: Option<Cancellation>,
    /// Upper bound on concurrently live [`crate::MergedSeriesSet`] values.
    ///
    /// Defaults to `None`. Each open series set holds one decoded chunk per
    /// contributing block once samples are read, so this is the knob that keeps
    /// "many concurrent queries" from turning into "many concurrent decoders".
    /// Exceeding it returns [`Error::TooManyQueries`] instead of blocking, which
    /// keeps the API deadlock-free.
    pub max_concurrent_queries: Option<usize>,
}

/// A catalog plus the policies used to query it.
#[derive(Debug)]
pub struct BlockSet {
    root: std::path::PathBuf,
    selector: BlockSelector,
    options: BlockSetOptions,
    conflicts: Vec<BlockConflict>,
    superseded: Vec<Supersession>,
    ignored: Vec<crate::catalog::IgnoredBlock>,
    warnings: Vec<String>,
    limiter: Arc<QueryLimiter>,
}

impl BlockSet {
    /// Builds a block set with default options.
    ///
    /// Equivalent to [`Self::with_options`] with [`BlockSetOptions::default`],
    /// which means overlapping blocks are an error.
    pub fn new(catalog: BlockCatalog) -> Result<Self> {
        Self::with_options(catalog, BlockSetOptions::default())
    }

    /// Builds a block set, validating the catalog against the policies.
    ///
    /// With [`OverlapPolicy::Error`] (the default) an unresolved overlap between
    /// queryable blocks is reported here, once, instead of in the middle of a
    /// query. [`OverlapPolicy::Warn`] keeps the set usable and exposes the
    /// overlaps through [`Self::conflicts`].
    pub fn with_options(catalog: BlockCatalog, options: BlockSetOptions) -> Result<Self> {
        if options.overlap == OverlapPolicy::Error {
            if let Some(conflict) = catalog.conflicts().first() {
                return Err(Error::UnresolvedOverlap {
                    first: conflict.first.clone(),
                    second: conflict.second.clone(),
                    min_time: conflict.min_time,
                    max_time: conflict.max_time,
                });
            }
        }
        let limiter = Arc::new(QueryLimiter {
            limit: options.max_concurrent_queries,
            active: AtomicUsize::new(0),
        });
        Ok(Self {
            root: catalog.root().to_path_buf(),
            selector: BlockSelector::new(catalog.blocks().iter().cloned()),
            options,
            conflicts: catalog.conflicts().to_vec(),
            superseded: catalog.superseded().to_vec(),
            ignored: catalog.ignored().to_vec(),
            warnings: catalog.warnings().to_vec(),
            limiter,
        })
    }

    /// Directory the blocks were discovered in.
    pub fn root(&self) -> &std::path::Path {
        &self.root
    }

    /// Queryable blocks, in time order.
    pub fn blocks(&self) -> &[BlockHandle] {
        self.selector.blocks()
    }

    /// The time-ordered selector backing this set.
    pub fn selector(&self) -> &BlockSelector {
        &self.selector
    }

    /// Policies in effect.
    pub fn options(&self) -> &BlockSetOptions {
        &self.options
    }

    /// Overlaps tolerated by [`OverlapPolicy::Warn`].
    pub fn conflicts(&self) -> &[BlockConflict] {
        &self.conflicts
    }

    /// Parents dropped because a child block replaced them.
    pub fn superseded(&self) -> &[Supersession] {
        &self.superseded
    }

    /// Directories that were not registered, with the reason.
    pub fn ignored(&self) -> &[crate::catalog::IgnoredBlock] {
        &self.ignored
    }

    /// Non-fatal observations from catalog loading.
    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }

    /// True when no block is queryable.
    pub fn is_empty(&self) -> bool {
        self.blocks().is_empty()
    }

    /// Blocks the selector considers relevant for `request`.
    ///
    /// This is the cheap part of a query: no block is opened or read.
    pub fn matched_blocks(&self, request: &SelectRequest) -> Result<Vec<&BlockHandle>> {
        request.validate()?;
        Ok(self.selector.select(request.time_range))
    }

    /// Runs the matcher list against every relevant block and returns one lazy
    /// cursor per block.
    ///
    /// The cursors are not a merged result: use [`Self::select`] for that, or
    /// iterate the cursors directly when per-block results are what you need.
    pub fn open_cursors<'a>(&'a self, request: &SelectRequest) -> Result<BlockMatches<'a>> {
        request.validate()?;
        let started = Instant::now();
        let mut stats = QueryStats::default();

        let selected = if request.is_empty_range() {
            Vec::new()
        } else {
            self.selector.select(request.time_range)
        };
        stats.blocks_selected = selected.len();
        if !self.conflicts.is_empty() {
            // Make the tolerated overlap observable at query level, not just at
            // catalogue level.
            stats.overlapping_blocks = selected
                .iter()
                .filter(|block| {
                    self.conflicts.iter().any(|conflict| {
                        conflict.first == block.id() || conflict.second == block.id()
                    })
                })
                .count();
        }

        let mut cursors = Vec::with_capacity(selected.len());
        let mut errors = Vec::new();
        for block in selected {
            match BlockCursor::new(block, request) {
                Ok(cursor) => {
                    stats.blocks_opened += 1;
                    cursors.push(cursor);
                }
                Err(error) => match self.options.block_errors {
                    BlockErrorPolicy::Fail => return Err(error),
                    BlockErrorPolicy::Collect => {
                        stats.errors += 1;
                        errors.push(error);
                    }
                },
            }
        }
        stats.elapsed_ms = started.elapsed().as_millis() as u64;

        Ok(BlockMatches {
            cursors,
            errors,
            stats,
        })
    }
}

impl BlockSet {
    /// Runs a select request and returns a lazy iterator over logical series.
    ///
    /// Series with the same complete label set in different blocks are merged
    /// into one [`crate::LogicalSeries`]; samples are read later, per series, so
    /// nothing is materialised here beyond one candidate per block.
    pub fn select<'a>(&'a self, request: &SelectRequest) -> Result<MergedSeriesSet<'a>> {
        // Acquire before doing any work, so a rejected query costs nothing.
        let permit = self.limiter.acquire()?;
        let matches = self.open_cursors(request)?;
        let (cursors, errors, stats) = matches.into_parts();
        Ok(MergedSeriesSet::new(
            cursors,
            errors,
            stats,
            crate::series_merge::MergeOptions {
                block_errors: self.options.block_errors,
                duplicates: self.options.duplicates,
                max_series: self.options.max_series,
                cancellation: self.options.cancellation.clone(),
                range: request.time_range,
            },
            Some(permit),
        ))
    }

    /// How many [`crate::MergedSeriesSet`] values are alive right now.
    pub fn active_queries(&self) -> usize {
        self.limiter.active.load(Ordering::Relaxed)
    }

    /// Configured concurrency bound, if any.
    pub fn max_concurrent_queries(&self) -> Option<usize> {
        self.limiter.limit
    }
}

/// Counts live series sets and enforces the concurrency bound.
#[derive(Debug)]
struct QueryLimiter {
    limit: Option<usize>,
    active: AtomicUsize,
}

impl QueryLimiter {
    fn acquire(self: &Arc<Self>) -> Result<QueryPermit> {
        loop {
            let current = self.active.load(Ordering::Acquire);
            if let Some(limit) = self.limit {
                if current >= limit {
                    return Err(Error::TooManyQueries { limit });
                }
            }
            if self
                .active
                .compare_exchange(current, current + 1, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(QueryPermit {
                    limiter: Arc::clone(self),
                });
            }
        }
    }
}

/// Keeps a query slot occupied until the series set is dropped.
///
/// Dropping it — normally, on error or on cancellation — always releases the
/// slot, so a failed query cannot leak capacity.
#[derive(Debug)]
pub struct QueryPermit {
    limiter: Arc<QueryLimiter>,
}

impl Drop for QueryPermit {
    fn drop(&mut self) {
        self.limiter.active.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The cursors of one matcher query, plus whatever could not be opened.
pub struct BlockMatches<'a> {
    cursors: Vec<BlockCursor<'a>>,
    errors: Vec<Error>,
    stats: QueryStats,
}

impl<'a> BlockMatches<'a> {
    /// One cursor per block that could be opened.
    pub fn cursors(&self) -> &[BlockCursor<'a>] {
        &self.cursors
    }

    /// Mutable access, for consuming the cursors directly.
    pub fn cursors_mut(&mut self) -> &mut [BlockCursor<'a>] {
        &mut self.cursors
    }

    /// Blocks that could not be opened, in selection order.
    ///
    /// Always empty with [`BlockErrorPolicy::Fail`].
    pub fn errors(&self) -> &[Error] {
        &self.errors
    }

    /// Counters collected while building the cursors.
    pub fn stats(&self) -> QueryStats {
        self.stats
    }

    /// True when no block is relevant or openable.
    pub fn is_empty(&self) -> bool {
        self.cursors.is_empty()
    }

    /// Number of cursors.
    pub fn len(&self) -> usize {
        self.cursors.len()
    }

    /// Splits the value into its parts.
    pub fn into_parts(self) -> (Vec<BlockCursor<'a>>, Vec<Error>, QueryStats) {
        (self.cursors, self.errors, self.stats)
    }
}

impl std::fmt::Debug for BlockMatches<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockMatches")
            .field("cursors", &self.cursors.len())
            .field("errors", &self.errors.len())
            .field("stats", &self.stats)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_policies_are_strict() {
        let options = BlockSetOptions::default();
        assert_eq!(options.overlap, OverlapPolicy::Error);
        assert_eq!(options.duplicates, DuplicatePolicy::Error);
        assert_eq!(options.block_errors, BlockErrorPolicy::Fail);
        assert!(options.max_series.is_none());
    }
}
