//! Shared, read-only handles to a block's parts.
//!
//! `tsdb-reader`'s [`tsdb_reader::BlockReader`] is `Send` but documented as not
//! `Sync`. A block set is queried from several threads at once, so instead of
//! sharing the reader we split it with
//! [`BlockReader::into_parts`](tsdb_reader::BlockReader::into_parts) and keep the
//! three parts that *are* `Send + Sync`:
//!
//! * [`IndexReader`] — immutable after open, postings table behind a `OnceLock`;
//! * [`ChunkReader`] — immutable segment mappings;
//! * [`Tombstones`] — immutable interval map.
//!
//! The handle is therefore cheap to clone (`Arc`) and safe to share, while each
//! query still builds its own iterators over the shared parts.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use tsdb_reader::{
    meta::{BlockMetaCompaction, ParentMeta},
    BlockInfo, BlockMeta, ChunkReader, IndexReader, ReaderOptions, Tombstones,
};

use crate::error::{Error, Result};

pub use tsdb_reader::ReaderOptions as BlockOpenOptions;

/// The immutable parts of an opened block.
///
/// Public only as an opaque type: the fields are crate-private so the physical
/// layout can change without breaking the API.
pub struct BlockParts {
    pub(crate) info: BlockInfo,
    pub(crate) index: IndexReader,
    // Read by the query path when it builds per-block sample cursors.
    #[allow(dead_code)]
    pub(crate) chunks: ChunkReader,
    #[allow(dead_code)]
    pub(crate) tombstones: Tombstones,
    /// Canonical directory path, used to reject registering one block twice.
    pub(crate) canonical_path: PathBuf,
}

impl std::fmt::Debug for BlockParts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockParts")
            .field("path", &self.info.path)
            .field("ulid", &self.info.meta.ulid)
            .field("index_version", &self.index.version())
            .finish()
    }
}

/// A shared handle to one opened block.
///
/// Clone is cheap; every clone points at the same mappings and metadata.
#[derive(Clone)]
pub struct BlockHandle {
    parts: Arc<BlockParts>,
}

impl BlockHandle {
    /// Opens a block directory: `meta.json`, index, chunk segments, tombstones.
    ///
    /// The ULID is taken from `meta.json`, falling back to the directory name,
    /// which is the same rule `tsdb-reader` applies.
    pub fn open(path: &Path, options: ReaderOptions) -> Result<Self> {
        let reader = tsdb_reader::BlockReader::open(path, options)
            .map_err(|e| Error::block(display_block_id(path), e))?;
        Self::from_reader(reader, path)
    }

    /// Opens a block whose metadata was already discovered.
    ///
    /// Reuses [`tsdb_reader::BlockReader::open_info`], so caller-supplied
    /// `tenant`, `remote` and `warnings` survive while byte counts are refreshed.
    pub fn open_info(info: BlockInfo, options: ReaderOptions) -> Result<Self> {
        let path = info.path.clone();
        let id = if info.meta.ulid.is_empty() {
            display_block_id(&path)
        } else {
            info.meta.ulid.clone()
        };
        let reader =
            tsdb_reader::BlockReader::open_info(info, options).map_err(|e| Error::block(&id, e))?;
        Self::from_reader(reader, &path)
    }

    fn from_reader(reader: tsdb_reader::BlockReader, path: &Path) -> Result<Self> {
        let (index, chunks, tombstones, info) = reader.into_parts();
        let canonical_path = std::fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
        Ok(Self {
            parts: Arc::new(BlockParts {
                info,
                index,
                chunks,
                tombstones,
                canonical_path,
            }),
        })
    }

    /// Stable identifier: the ULID for local blocks, `tenant/ulid` otherwise.
    pub fn id(&self) -> &str {
        self.parts.info.meta.ulid.as_str()
    }

    /// Block directory.
    pub fn path(&self) -> &Path {
        &self.parts.info.path
    }

    /// Canonicalised block directory, used for de-duplication.
    pub fn canonical_path(&self) -> &Path {
        &self.parts.canonical_path
    }

    /// Metadata plus the sizes measured at open time.
    pub fn info(&self) -> &BlockInfo {
        &self.parts.info
    }

    /// Parsed `meta.json`.
    pub fn meta(&self) -> &BlockMeta {
        &self.parts.info.meta
    }

    /// Inclusive lower time bound, milliseconds since the epoch.
    pub fn min_time(&self) -> i64 {
        self.parts.info.meta.min_time
    }

    /// Exclusive upper time bound, milliseconds since the epoch.
    pub fn max_time(&self) -> i64 {
        self.parts.info.meta.max_time
    }

    /// Compaction level from `meta.json`; `0` for a block straight from the head.
    pub fn level(&self) -> i32 {
        self.parts.info.meta.compaction.level
    }

    /// Compaction lineage.
    pub fn compaction(&self) -> &BlockMetaCompaction {
        &self.parts.info.meta.compaction
    }

    /// Time ranges this block was compacted from.
    pub fn parents(&self) -> &[ParentMeta] {
        &self.parts.info.meta.compaction.parents
    }

    /// ULIDs this block was built from.
    pub fn sources(&self) -> &[String] {
        &self.parts.info.meta.compaction.sources
    }

    /// `numSeries` from `meta.json` (a hint: it is written before tombstones and
    /// may be zero for blocks produced by old versions).
    pub fn series_count_hint(&self) -> u64 {
        self.parts.info.meta.stats.num_series
    }

    /// `numSamples` from `meta.json`, including tombstoned samples.
    pub fn sample_count_hint(&self) -> u64 {
        self.parts.info.meta.samples_hint()
    }

    /// Index format version (1, 2 or 3).
    pub fn index_version(&self) -> u8 {
        self.parts.index.version()
    }

    /// True when `[min_time, max_time)` is empty, i.e. the block holds nothing.
    pub fn is_empty_block(&self) -> bool {
        self.max_time() <= self.min_time()
    }

    /// True when this block covers `other`'s whole time range.
    pub fn covers(&self, other: &BlockHandle) -> bool {
        self.min_time() <= other.min_time() && self.max_time() >= other.max_time()
    }

    #[allow(dead_code)] // read by the query path
    pub(crate) fn parts(&self) -> &Arc<BlockParts> {
        &self.parts
    }
}

impl std::fmt::Debug for BlockHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlockHandle")
            .field("id", &self.id())
            .field("min_time", &self.min_time())
            .field("max_time", &self.max_time())
            .field("level", &self.level())
            .finish()
    }
}

/// Best-effort identifier for a directory that failed to open.
fn display_block_id(path: &Path) -> String {
    path.file_name()
        .and_then(|s| s.to_str())
        .map(|s| s.to_string())
        .unwrap_or_else(|| path.display().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_block_reports_its_directory_name() {
        let dir = std::env::temp_dir().join("tsdb-blockset-no-such-block-01XYZ");
        let error = BlockHandle::open(&dir, ReaderOptions::default()).unwrap_err();
        assert!(error.to_string().contains("01XYZ"), "{error}");
    }
}
