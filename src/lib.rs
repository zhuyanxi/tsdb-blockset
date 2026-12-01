//! Query multiple immutable Prometheus TSDB blocks as one logical data set.
//!
//! `tsdb-blockset` sits between [`tsdb_reader`] — one block at a time — and a
//! query engine such as `tsdb-promql`. It owns everything that only becomes
//! meaningful once there is *more than one* block:
//!
//! * discovering and validating blocks in a data directory ([`BlockCatalog`]);
//! * pruning blocks by time range ([`BlockSelector`]);
//! * running one matcher list against every relevant block;
//! * recognising that the same label set in different blocks is the same logical
//!   series ([`LogicalSeries`]);
//! * merging chunks into one timestamp-ordered, lazy sample stream;
//! * making overlap, compaction lineage and duplicate timestamps explicit
//!   instead of silently picking a winner.
//!
//! It deliberately does **not** parse Postings, Chunk encodings or Tombstones
//! (that is `tsdb-reader`), and it does not implement PromQL, Arrow or
//! DataFusion.
//!
//! # Example
//!
//! ```no_run
//! # fn main() -> Result<(), tsdb_blockset::Error> {
//! use tsdb_blockset::{BlockCatalog, BlockSet, LabelMatcher, SelectRequest, TimeRange};
//!
//! let catalog = BlockCatalog::open_default("/var/lib/prometheus".as_ref())?;
//! let set = BlockSet::new(catalog)?;
//!
//! let request = SelectRequest::new(
//!     vec![LabelMatcher::equal("__name__", "http_requests_total")],
//!     TimeRange::new(1_700_000_000_000, 1_700_000_900_000),
//! )?;
//!
//! let mut series_set = set.select(&request)?;
//! while let Some(series) = series_set.next()? {
//!     let mut samples = series_set.samples(&series);
//!     while let Some(sample) = samples.next_sample()? {
//!         println!("{} {:?} {:?}", sample.timestamp, series.labels(), sample.value);
//!     }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Guarantees
//!
//! 1. matcher semantics are `tsdb-reader`'s — the types are re-exported, not
//!    reimplemented;
//! 2. a time range is `[start, end)` and is never widened;
//! 3. one label set yields exactly one [`LogicalSeries`] per query;
//! 4. samples of a series are emitted in timestamp order;
//! 5. labels, histogram kinds and stale markers are preserved verbatim;
//! 6. iteration is lazy, cancellable and propagates errors;
//! 7. no public type comes from PromQL, Arrow or DataFusion.
//!
//! # Thread safety
//!
//! [`BlockCatalog`] and [`BlockSet`] are `Send + Sync`; they can be shared and
//! queried from several threads at once. Iterators ([`SeriesSet`],
//! [`SampleIterator`]) are **not** `Send`: they borrow block state, hold
//! per-block cursors and are meant to be created and consumed on one thread.
//! Each query builds its own cursors and its own merge state, so concurrent
//! queries never share mutable state — the only shared parts are the immutable
//! index/chunk mappings behind `Arc`.
//!
//! Cancellation is per query: each [`Cancellation`] flag belongs to one
//! [`BlockSetOptions`], so stopping one query leaves the others untouched.
//!
//! Concurrent queries are bounded by
//! [`BlockSetOptions::max_concurrent_queries`]; exceeding it returns
//! [`Error::TooManyQueries`] rather than blocking, and the slot is released when
//! the series set is dropped, including on the error and cancellation paths.

#![deny(missing_docs)]
#![deny(rustdoc::broken_intra_doc_links)]
#![forbid(unsafe_code)]

pub mod block_handle;
pub mod block_selector;
pub mod block_set;
pub mod catalog;
pub mod chunk_merge;
pub mod error;
pub mod overlap;
pub mod query;
pub mod sample;
pub mod series;
pub mod series_identity;
pub mod series_merge;

pub use block_handle::{BlockHandle, BlockOpenOptions, BlockParts};
pub use block_selector::BlockSelector;
pub use block_set::{BlockErrorPolicy, BlockMatches, BlockSet, BlockSetOptions, QueryPermit};
pub use catalog::{BlockCatalog, CatalogOptions, IgnoreReason, IgnoredBlock};
pub use chunk_merge::SampleStream;
pub use error::{Error, Result};
pub use overlap::{BlockConflict, DuplicatePolicy, Lineage, OverlapPolicy, Supersession};
pub use query::{
    Cancellation, LabelMatcher, MatchType, QueryStats, SampleIterator, SelectRequest, SeriesSet,
    TimeRange,
};
pub use sample::{FloatHistogram, IntHistogram, Sample, SampleKind, SampleValue};
pub use series::{Label, Labels, LogicalSeries};
pub use series_identity::{SeriesId, SeriesIdAllocator};
pub use series_merge::MergedSeriesSet;
