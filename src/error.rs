//! Error type shared by the whole crate.
//!
//! The variants keep three concerns apart, because callers react differently to
//! each of them:
//!
//! * *data* problems ([`Error::Reader`], [`Error::Block`]) — a block is corrupt
//!   or unreadable. The usual response is to quarantine that block and, if the
//!   query allows it, continue.
//! * *request* problems ([`Error::InvalidRequest`], [`Error::InvalidLabels`]) —
//!   the caller asked for something that cannot be answered. Nothing was read.
//! * *configuration* problems ([`Error::UnresolvedOverlap`],
//!   [`Error::TooManySeries`], [`Error::Cancelled`]) — the query was rejected by
//!   an explicit policy rather than by broken data.

use std::path::PathBuf;

/// Result alias used throughout the crate.
pub type Result<T> = std::result::Result<T, Error>;

/// Everything that can go wrong while building or querying a block set.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// A `tsdb-reader` call failed outside of a specific block context.
    #[error("read error: {0}")]
    Reader(#[from] tsdb_reader::Error),

    /// Filesystem or memory-mapping failure.
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),

    /// A read failed while working on one specific block.
    #[error("block {block}: {source}")]
    Block {
        /// Block identifier (ULID, or `tenant/ulid`).
        block: String,
        /// Underlying reader error.
        #[source]
        source: tsdb_reader::Error,
    },

    /// The configured data directory does not exist.
    #[error("data directory does not exist: {}", .0.display())]
    MissingDataDir(PathBuf),

    /// The select request is malformed, e.g. an invalid regular expression.
    #[error("invalid select request: {0}")]
    InvalidRequest(String),

    /// A label set is malformed: unsorted, duplicated names, or not UTF-8.
    #[error("invalid label set: {0}")]
    InvalidLabels(String),

    /// A configuration value is out of range or mutually inconsistent.
    #[error("invalid configuration: {0}")]
    Config(String),

    /// The catalog would hold more blocks than configured.
    #[error("too many blocks: {found} found, limit {limit}")]
    TooManyBlocks {
        /// Blocks discovered under the data directory.
        found: usize,
        /// Configured upper bound.
        limit: usize,
    },

    /// A query matched more logical series than the configured bound.
    #[error("query matched more than {limit} series")]
    TooManySeries {
        /// Configured upper bound.
        limit: usize,
    },

    /// Two blocks overlap in time without a compaction relationship.
    #[error(
        "blocks {first} and {second} overlap in [{min_time}, {max_time}) without compaction \
         lineage; set OverlapPolicy to query anyway"
    )]
    UnresolvedOverlap {
        /// First block (earlier `min_time`).
        first: String,
        /// Second block.
        second: String,
        /// Start of the contested interval.
        min_time: i64,
        /// End of the contested interval (exclusive).
        max_time: i64,
    },

    /// Two blocks produced a sample with the same timestamp for one series.
    #[error(
        "series {series}: duplicate timestamp {timestamp} in blocks {first} and {second}; \
         set DuplicatePolicy to resolve"
    )]
    DuplicateTimestamp {
        /// Logical series, rendered as `name=value,...`.
        series: String,
        /// Contested timestamp in milliseconds.
        timestamp: i64,
        /// Block that supplied the sample already emitted.
        first: String,
        /// Block that supplied the conflicting sample.
        second: String,
    },

    /// More queries are running than [`crate::BlockSetOptions::max_concurrent_queries`]
    /// allows.
    #[error(
        "{limit} queries are already running; finish one first or raise \
         max_concurrent_queries"
    )]
    TooManyQueries {
        /// Configured upper bound.
        limit: usize,
    },

    /// The query was cancelled through its [`crate::Cancellation`] handle.
    #[error("query cancelled")]
    Cancelled,
}

impl Error {
    /// Wraps a reader error with the block it came from.
    pub fn block(block: impl Into<String>, source: tsdb_reader::Error) -> Self {
        Self::Block {
            block: block.into(),
            source,
        }
    }

    /// True when the failure is caused by malformed or inconsistent block data.
    ///
    /// Such a block is a candidate for quarantine; IO errors, invalid requests
    /// and policy rejections are not.
    pub fn is_corruption(&self) -> bool {
        match self {
            Error::Reader(e) => e.is_corruption(),
            Error::Block { source, .. } => source.is_corruption(),
            _ => false,
        }
    }

    /// True when the failure means "the caller asked for too much".
    pub fn is_limit(&self) -> bool {
        matches!(
            self,
            Error::TooManySeries { .. } | Error::TooManyBlocks { .. }
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn corruption_classification_follows_the_reader() {
        let reader = tsdb_reader::Error::format("bad index");
        assert!(Error::from(reader).is_corruption());

        let wrapped = Error::block("01ABC", tsdb_reader::Error::corrupt("bad chunk"));
        assert!(wrapped.is_corruption());
        assert!(wrapped.to_string().contains("01ABC"));

        let io = Error::from(std::io::Error::other("disk"));
        assert!(!io.is_corruption());
    }

    #[test]
    fn policy_errors_are_not_corruption() {
        let overlap = Error::UnresolvedOverlap {
            first: "a".into(),
            second: "b".into(),
            min_time: 0,
            max_time: 10,
        };
        assert!(!overlap.is_corruption());
        assert!(!overlap.is_limit());
        assert!(overlap.to_string().contains("overlap"));

        assert!(Error::TooManySeries { limit: 3 }.is_limit());
        assert!(!Error::Cancelled.is_limit());
    }
}
