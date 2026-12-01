//! The public query contract: what a select request is, and how results are
//! consumed.
//!
//! Nothing here knows about PromQL, Arrow or DataFusion. A query is a list of
//! label matchers plus a *physical* time range; the range is what the caller
//! computed from its own expression (including `[5m]` windows and offsets), and
//! this crate never widens or interprets it.
//!
//! ## Time range convention
//!
//! [`TimeRange`] is `[start, end)` in milliseconds since the Unix epoch. It is
//! **re-exported from `tsdb-reader`** rather than redefined, so block bounds,
//! chunk overlap tests and tombstones all use the same rule:
//!
//! | Data | Interval |
//! |---|---|
//! | query range | `[start, end)` |
//! | block `minTime` / `maxTime` | `[min, max)` |
//! | chunk `min_time` / `max_time` | `[min, max]` (closed) |
//! | tombstone interval | `[mint, maxt]` (closed) |
//!
//! ## Matcher semantics
//!
//! [`LabelMatcher`] is also re-exported, so `=` / `!=` / `=~` / `!~` behave
//! exactly as they do one layer down: fully anchored regexes, and a missing
//! label treated as the empty string.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

pub use tsdb_reader::{LabelMatcher, MatchType, TimeRange};

use crate::error::{Error, Result};
use crate::sample::Sample;
use crate::series::{Labels, LogicalSeries};

/// A query request: matchers plus the physical time range to read.
///
/// ```no_run
/// use tsdb_blockset::{LabelMatcher, SelectRequest, TimeRange};
///
/// let request = SelectRequest::new(
///     vec![LabelMatcher::equal("__name__", "http_requests_total")],
///     TimeRange::new(1_700_000_000_000, 1_700_000_900_000),
/// )
/// .unwrap();
/// assert!(!request.time_range.is_empty());
/// ```
#[derive(Debug, Clone, Default)]
pub struct SelectRequest {
    /// Matchers that must all hold. An empty list matches every series.
    pub matchers: Vec<LabelMatcher>,
    /// Physical range to read, `[start, end)`.
    pub time_range: TimeRange,
}

impl SelectRequest {
    /// Builds and validates a request.
    ///
    /// Validation is eager so an invalid regular expression fails before any
    /// block is touched.
    pub fn new(matchers: Vec<LabelMatcher>, time_range: TimeRange) -> Result<Self> {
        let request = Self {
            matchers,
            time_range,
        };
        request.validate()?;
        Ok(request)
    }

    /// Every series in the range.
    pub fn all_series(time_range: TimeRange) -> Self {
        Self {
            matchers: Vec::new(),
            time_range,
        }
    }

    /// Every series of one metric in the range.
    pub fn metric(name: impl Into<String>, time_range: TimeRange) -> Result<Self> {
        Self::new(vec![LabelMatcher::equal("__name__", name)], time_range)
    }

    /// Adds a matcher, re-validating the request.
    pub fn with_matcher(mut self, matcher: LabelMatcher) -> Result<Self> {
        self.matchers.push(matcher);
        self.validate()?;
        Ok(self)
    }

    /// True when the range selects nothing, in which case a query returns an
    /// empty result without opening a block.
    pub fn is_empty_range(&self) -> bool {
        self.time_range.is_empty()
    }

    /// Checks the request against the rules the index layer relies on.
    ///
    /// * the all-series key `{""=""}` must be the only matcher;
    /// * label names must be non-empty unless they are that key;
    /// * every regular expression must compile.
    pub fn validate(&self) -> Result<()> {
        for matcher in &self.matchers {
            let all_key = matcher.is_all_postings_key();
            if matcher.name.is_empty() && !all_key {
                return Err(Error::InvalidRequest(format!(
                    "matcher {matcher:?} has an empty label name; only the all-series key \
                     {{''=''}} may omit it"
                )));
            }
            if all_key && self.matchers.len() > 1 {
                return Err(Error::InvalidRequest(
                    "the all-series key must be the only matcher".into(),
                ));
            }
            if matcher.match_type.is_regex() {
                // Compiles the expression without scanning any value.
                matcher
                    .matches("")
                    .map_err(|e| Error::InvalidRequest(format!("matcher {matcher}: {e}")))?;
            }
        }
        if self.time_range.min_time > self.time_range.max_time {
            return Err(Error::InvalidRequest(format!(
                "time range start {} is after its end {}",
                self.time_range.min_time, self.time_range.max_time
            )));
        }
        Ok(())
    }

    /// Applies the matchers to a label set, using the Prometheus rule that a
    /// missing label is the empty string.
    ///
    /// This is a convenience for callers that need to re-check a series (for
    /// example after a merge); the real filtering happens in the index.
    pub fn matches(&self, labels: &Labels) -> Result<bool> {
        for matcher in &self.matchers {
            if matcher.is_all_postings_key() {
                continue;
            }
            let value = labels.get(&matcher.name).unwrap_or("");
            if !matcher.matches(value)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// A cursor over logical series.
///
/// Implementations are lazy: each `next` reads at most one series' metadata per
/// contributing block, never the samples.
pub trait SeriesSet {
    /// Returns the next logical series, or `None` when the set is exhausted.
    fn next(&mut self) -> Result<Option<LogicalSeries>>;
}

/// A cursor over the samples of one logical series, in timestamp order.
///
/// Implementations are lazy: at most one decoded chunk per contributing block is
/// held in memory.
pub trait SampleIterator {
    /// Returns the next sample, or `None` at the end of the series.
    fn next_sample(&mut self) -> Result<Option<Sample>>;
}

/// Counters describing what a query actually did.
///
/// Iterators keep their own copy and hand out a snapshot, so the numbers are
/// readable while a query is still running and cost nothing to collect.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct QueryStats {
    /// Blocks the selector considered relevant for the time range.
    pub blocks_selected: usize,
    /// Blocks that actually produced a cursor.
    pub blocks_opened: usize,
    /// Series references pulled from postings and resolved.
    pub series_scanned: u64,
    /// Logical series emitted to the caller.
    pub series_emitted: u64,
    /// Chunks decoded.
    pub chunks_read: u64,
    /// Samples handed to the caller.
    pub samples_emitted: u64,
    /// Samples dropped because they were out of range or tombstoned.
    pub samples_filtered: u64,
    /// Samples dropped by the duplicate policy.
    pub duplicates_dropped: u64,
    /// Selected blocks that take part in an unresolved overlap.
    ///
    /// Only non-zero when [`crate::OverlapPolicy::Warn`] let such blocks through;
    /// it is the query-level counterpart of
    /// [`crate::BlockSet::conflicts`].
    pub overlapping_blocks: usize,
    /// Block-level failures tolerated by [`crate::BlockErrorPolicy::Collect`].
    pub errors: u64,
    /// Wall-clock time spent, in milliseconds, when the producer measured it.
    pub elapsed_ms: u64,
}

impl QueryStats {
    /// Adds another snapshot into this one.
    pub fn merge(&mut self, other: &QueryStats) {
        self.blocks_selected += other.blocks_selected;
        self.blocks_opened += other.blocks_opened;
        self.series_scanned += other.series_scanned;
        self.series_emitted += other.series_emitted;
        self.chunks_read += other.chunks_read;
        self.samples_emitted += other.samples_emitted;
        self.samples_filtered += other.samples_filtered;
        self.duplicates_dropped += other.duplicates_dropped;
        self.overlapping_blocks += other.overlapping_blocks;
        self.errors += other.errors;
        self.elapsed_ms = self.elapsed_ms.max(other.elapsed_ms);
    }

    /// True when every selected block was read without a tolerated failure.
    pub fn is_complete(&self) -> bool {
        self.errors == 0
    }
}

/// A cooperative cancellation flag, shareable across threads.
///
/// Iterators check it at every `next` boundary, so cancelling stops the query
/// within one series/sample step and releases the open iterators when the value
/// is dropped. Cancelling is idempotent and does not fail on its own.
#[derive(Clone, Debug, Default)]
pub struct Cancellation {
    flag: Arc<AtomicBool>,
}

impl Cancellation {
    /// A fresh, uncancelled flag.
    pub fn new() -> Self {
        Self::default()
    }

    /// Requests cancellation. Safe to call from any thread, any number of times.
    pub fn cancel(&self) {
        self.flag.store(true, Ordering::Relaxed);
    }

    /// True once [`Self::cancel`] has been called.
    pub fn is_cancelled(&self) -> bool {
        self.flag.load(Ordering::Relaxed)
    }

    /// Returns [`Error::Cancelled`] when the flag is set.
    pub fn check(&self) -> Result<()> {
        if self.is_cancelled() {
            Err(Error::Cancelled)
        } else {
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_matchers_match_everything() {
        let request = SelectRequest::all_series(TimeRange::new(0, 10));
        let labels = Labels::from_strs([("__name__", "up")]).unwrap();
        assert!(request.matches(&labels).unwrap());
    }

    #[test]
    fn matchers_follow_prometheus_missing_label_rules() {
        let labels = Labels::from_strs([("__name__", "up")]).unwrap();

        let eq_empty =
            SelectRequest::new(vec![LabelMatcher::equal("job", "")], TimeRange::all()).unwrap();
        assert!(
            eq_empty.matches(&labels).unwrap(),
            "a missing label equals the empty string"
        );

        let ne_empty =
            SelectRequest::new(vec![LabelMatcher::not_equal("job", "")], TimeRange::all()).unwrap();
        assert!(
            !ne_empty.matches(&labels).unwrap(),
            "!='' requires the label to be present and non-empty"
        );
    }

    #[test]
    fn invalid_regexes_fail_before_reading_any_block() {
        let error = SelectRequest::new(vec![LabelMatcher::regex("job", "a[")], TimeRange::all())
            .unwrap_err();
        assert!(matches!(error, Error::InvalidRequest(_)), "{error}");
    }

    #[test]
    fn the_all_series_key_must_stand_alone() {
        let error = SelectRequest::new(
            vec![
                LabelMatcher::equal("", ""),
                LabelMatcher::equal("__name__", "up"),
            ],
            TimeRange::all(),
        )
        .unwrap_err();
        assert!(error.to_string().contains("only matcher"), "{error}");

        let error =
            SelectRequest::new(vec![LabelMatcher::equal("", "x")], TimeRange::all()).unwrap_err();
        assert!(error.to_string().contains("empty label name"), "{error}");
    }

    #[test]
    fn inverted_ranges_are_rejected_but_empty_ones_are_fine() {
        assert!(SelectRequest::new(vec![], TimeRange::new(10, 5)).is_err());
        let empty = SelectRequest::new(vec![], TimeRange::new(5, 5)).unwrap();
        assert!(empty.is_empty_range());
    }

    #[test]
    fn cancellation_is_shared_and_sticky() {
        let cancel = Cancellation::new();
        let clone = cancel.clone();
        assert!(cancel.check().is_ok());
        clone.cancel();
        assert!(cancel.is_cancelled());
        assert!(matches!(cancel.check(), Err(Error::Cancelled)));
    }
}
