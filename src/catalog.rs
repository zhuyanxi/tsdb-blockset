//! Block discovery, validation and the queryable catalog.
//!
//! A catalog is built from a Prometheus data directory (or from a single block
//! directory) and answers one question: *which blocks may a query read?*
//!
//! ## What "valid" means
//!
//! A directory participates if it has `meta.json`, an `index` file and a
//! `chunks/` directory. [`BlockCatalog::open`] then opens it for real, so a block
//! with a corrupt index, a truncated chunk segment or an unsupported version is
//! reported instead of being handed to a query.
//!
//! Failures never abort the catalog: every skipped directory is recorded in
//! [`BlockCatalog::ignored`] with a reason, which is what makes the acceptance
//! criterion "report why a block was ignored" testable.
//!
//! ## Compaction
//!
//! Prometheus leaves compacted parents on disk until it decides to delete them.
//! Reading both a parent and the child built from it would emit every sample
//! twice, so parents that a *queryable* child fully covers are removed from the
//! queryable set and listed in [`BlockCatalog::superseded`].
//!
//! The rule is transitive: if `C` replaced `B` and `B` replaced `A`, then `A` is
//! replaced too, even though `C` never mentions `A` in its `meta.json`. A block
//! is only dropped when the replacement chain ends at a block that is itself
//! queryable, so a half-written compaction cannot silently hide data.
//!
//! ## Resource model
//!
//! Opening a block memory-maps its index, its tombstone file and every chunk
//! segment, then closes the file descriptors. A large catalog therefore costs
//! *virtual address space*, page cache and one mapping per segment (Linux counts
//! them against `vm.max_map_count`, default ~65k) rather than file descriptors.
//! Setting [`CatalogOptions::max_blocks`] turns an unreasonable directory into a
//! clear error before anything is mapped.
//!
//! ## Blocks that change underneath
//!
//! A catalog snapshots the blocks it opened. `refresh()` builds a new snapshot;
//! a query that is already running keeps its own `Arc` on the old parts, so it
//! continues to read consistent data.
//!
//! Only *complete* rewrites are safe, though: the mappings point at the original
//! file contents, and truncating or replacing a file that is still mapped can
//! fault on access. Prometheus never rewrites a finished block — it writes a new
//! directory — so this only matters for tooling that edits blocks in place.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};

use tsdb_reader::meta::read_meta;
use tsdb_reader::{BlockInfo, ReaderOptions};

use crate::block_handle::BlockHandle;
use crate::error::{Error, Result};
use crate::overlap::{self, BlockConflict, Lineage, Supersession};

/// Configuration for [`BlockCatalog`].
#[derive(Debug, Clone)]
pub struct CatalogOptions {
    /// Options handed to `tsdb-reader` when opening a block.
    ///
    /// The defaults verify CRC32C on every read and advise sequential access;
    /// turning `verify_crc` off speeds up scanning at the cost of not noticing
    /// corruption.
    pub open: ReaderOptions,
    /// Upper bound on the number of blocks the catalog may hold.
    ///
    /// Defaults to `None` (no limit). See the module docs for the file
    /// descriptor cost of a large catalog.
    pub max_blocks: Option<usize>,
    /// Drop compacted parents that a queryable child fully covers.
    ///
    /// Defaults to `true`. Turning it off is only useful for diagnostics, and
    /// will usually surface the parent/child overlap as a conflict.
    pub resolve_compaction: bool,
}

impl Default for CatalogOptions {
    fn default() -> Self {
        Self {
            open: ReaderOptions::default(),
            max_blocks: None,
            resolve_compaction: true,
        }
    }
}

/// Why a directory was left out of the catalog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IgnoreReason {
    /// The directory does not look like a block at all, e.g. `wal/`.
    NotABlockDirectory,
    /// The block is incomplete: one of the required files is missing.
    MissingFile(&'static str),
    /// `meta.json` exists but cannot be parsed or is self-contradictory.
    InvalidMeta(String),
    /// The index, chunk segments or tombstones could not be opened.
    OpenFailed(String),
    /// Another path already registered this block (same canonical directory).
    DuplicatePath {
        /// Path that was kept.
        kept: PathBuf,
    },
    /// Another directory already registered the same ULID.
    DuplicateId {
        /// ULID that was kept.
        id: String,
    },
}

impl std::fmt::Display for IgnoreReason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            IgnoreReason::NotABlockDirectory => f.write_str("not a block directory"),
            IgnoreReason::MissingFile(name) => write!(f, "missing required file: {name}"),
            IgnoreReason::InvalidMeta(msg) => write!(f, "invalid meta.json: {msg}"),
            IgnoreReason::OpenFailed(msg) => write!(f, "cannot open block: {msg}"),
            IgnoreReason::DuplicatePath { kept } => {
                write!(f, "same directory as {}", kept.display())
            }
            IgnoreReason::DuplicateId { id } => write!(f, "duplicate block ULID {id}"),
        }
    }
}

/// A directory the catalog refused to register.
#[derive(Debug, Clone)]
pub struct IgnoredBlock {
    /// Directory that was skipped.
    pub path: PathBuf,
    /// Why it was skipped.
    pub reason: IgnoreReason,
}

impl std::fmt::Display for IgnoredBlock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.path.display(), self.reason)
    }
}

/// The set of blocks a query may read, plus everything that was excluded.
#[derive(Debug)]
pub struct BlockCatalog {
    root: PathBuf,
    options: CatalogOptions,
    /// Queryable blocks, sorted by `(min_time, ulid)`.
    blocks: Vec<BlockHandle>,
    /// Parents that a queryable child replaced.
    superseded: Vec<Supersession>,
    /// Directories that were skipped, with the reason.
    ignored: Vec<IgnoredBlock>,
    /// Overlaps between queryable blocks that compaction does not explain.
    conflicts: Vec<BlockConflict>,
    /// Non-fatal observations about queryable blocks.
    warnings: Vec<String>,
}

impl BlockCatalog {
    /// Scans `root` and opens every block it finds.
    ///
    /// `root` may be a Prometheus data directory (ULID sub-directories plus
    /// `wal/`, `chunks_head/`, …) or a single block directory.
    pub fn open(root: &Path, options: CatalogOptions) -> Result<Self> {
        if !root.exists() {
            return Err(Error::MissingDataDir(root.to_path_buf()));
        }
        let mut catalog = Self {
            root: root.to_path_buf(),
            options,
            blocks: Vec::new(),
            superseded: Vec::new(),
            ignored: Vec::new(),
            conflicts: Vec::new(),
            warnings: Vec::new(),
        };
        catalog.load()?;
        Ok(catalog)
    }

    /// [`Self::open`] with default options.
    pub fn open_default(root: &Path) -> Result<Self> {
        Self::open(root, CatalogOptions::default())
    }

    /// Re-scans the data directory with the same options.
    ///
    /// Existing handles are dropped first, so a block that disappeared from disk
    /// is no longer served. Any query still holding an iterator keeps its own
    /// `Arc`, so an in-flight query is unaffected.
    pub fn refresh(&mut self) -> Result<()> {
        self.load()
    }

    /// Directory this catalog was built from.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Options in effect.
    pub fn options(&self) -> &CatalogOptions {
        &self.options
    }

    /// Queryable blocks, sorted by `(min_time, ulid)`.
    pub fn blocks(&self) -> &[BlockHandle] {
        &self.blocks
    }

    /// Number of queryable blocks.
    pub fn len(&self) -> usize {
        self.blocks.len()
    }

    /// True when no block is queryable.
    pub fn is_empty(&self) -> bool {
        self.blocks.is_empty()
    }

    /// Looks up a queryable block by ULID.
    pub fn find(&self, id: &str) -> Option<&BlockHandle> {
        self.blocks.iter().find(|b| b.id() == id)
    }

    /// Parents that were dropped because a queryable child replaced them.
    pub fn superseded(&self) -> &[Supersession] {
        &self.superseded
    }

    /// Directories that were skipped, with the reason.
    pub fn ignored(&self) -> &[IgnoredBlock] {
        &self.ignored
    }

    /// Overlaps between queryable blocks with no compaction explanation.
    ///
    /// A non-empty list is not an error yet: [`crate::BlockSet`] decides whether
    /// the configured [`crate::OverlapPolicy`] tolerates it.
    pub fn conflicts(&self) -> &[BlockConflict] {
        &self.conflicts
    }

    /// Non-fatal observations about queryable blocks.
    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }

    /// Total on-disk size of the queryable blocks.
    pub fn total_bytes(&self) -> u64 {
        self.blocks.iter().map(|b| b.info().size_bytes()).sum()
    }

    // -----------------------------------------------------------------------
    // Loading
    // -----------------------------------------------------------------------

    fn load(&mut self) -> Result<()> {
        self.blocks.clear();
        self.superseded.clear();
        self.ignored.clear();
        self.conflicts.clear();
        self.warnings.clear();

        let dirs = self.discover_dirs()?;
        let mut by_path: HashMap<PathBuf, PathBuf> = HashMap::new();
        let mut by_id: HashMap<String, PathBuf> = HashMap::new();

        for dir in dirs {
            match load_block(&dir, self.options.open) {
                Ok(handle) => {
                    let canonical = handle.canonical_path().to_path_buf();
                    if let Some(kept) = by_path.get(&canonical) {
                        self.ignored.push(IgnoredBlock {
                            path: dir,
                            reason: IgnoreReason::DuplicatePath { kept: kept.clone() },
                        });
                        continue;
                    }
                    if let Some(kept) = by_id.get(handle.id()) {
                        self.ignored.push(IgnoredBlock {
                            path: dir,
                            reason: IgnoreReason::DuplicateId {
                                id: handle.id().to_string(),
                            },
                        });
                        let _ = kept;
                        continue;
                    }
                    by_path.insert(canonical, handle.path().to_path_buf());
                    by_id.insert(handle.id().to_string(), handle.path().to_path_buf());
                    self.blocks.push(handle);
                }
                Err(reason) => self.ignored.push(IgnoredBlock { path: dir, reason }),
            }
        }

        if let Some(limit) = self.options.max_blocks {
            if self.blocks.len() > limit {
                return Err(Error::TooManyBlocks {
                    found: self.blocks.len(),
                    limit,
                });
            }
        }

        // Deterministic order: time first, ULID to break ties (e.g. empty blocks).
        self.blocks.sort_by(|a, b| {
            a.min_time()
                .cmp(&b.min_time())
                .then_with(|| a.id().cmp(b.id()))
        });

        for block in &self.blocks {
            if block.is_empty_block() {
                self.warnings.push(format!(
                    "block {} has an empty time range [{}, {})",
                    block.id(),
                    block.min_time(),
                    block.max_time()
                ));
            }
        }

        if self.options.resolve_compaction {
            self.resolve_compaction();
        }
        self.conflicts = self.compute_conflicts();
        for conflict in &self.conflicts {
            self.warnings
                .push(format!("unresolved overlap: {conflict}"));
        }
        Ok(())
    }

    fn discover_dirs(&self) -> Result<Vec<PathBuf>> {
        if looks_like_block(&self.root) {
            return Ok(vec![self.root.clone()]);
        }
        let mut dirs = Vec::new();
        for entry in std::fs::read_dir(&self.root)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_dir() {
                dirs.push(path);
            }
        }
        // Read order is filesystem-dependent; sort so the "first wins" rule for
        // duplicate ULIDs is reproducible.
        dirs.sort();
        Ok(dirs)
    }

    /// Drops parents replaced by a queryable child, transitively.
    fn resolve_compaction(&mut self) {
        let count = self.blocks.len();
        if count < 2 {
            return;
        }

        // Adjacency over "declared and fully covered" relationships only.
        let mut edges: Vec<Vec<(usize, Lineage)>> = vec![Vec::new(); count];
        for (parent, parent_handle) in self.blocks.iter().enumerate() {
            let parent_facts = parent_handle.facts();
            for (child, child_handle) in self.blocks.iter().enumerate() {
                if child == parent {
                    continue;
                }
                let child_facts = child_handle.facts();
                if let Some(lineage) = overlap::supersedes(&child_facts, &parent_facts) {
                    edges[parent].push((child, lineage));
                }
            }
        }

        // A block with no successor is not replaced by anything.
        let is_sink: Vec<bool> = edges.iter().map(|e| e.is_empty()).collect();

        let mut superseded: Vec<Option<(usize, Lineage)>> = vec![None; count];
        for start in 0..count {
            if is_sink[start] {
                continue;
            }
            // Breadth-first: does any replacement chain end at a live block?
            let mut seen = vec![false; count];
            let mut queue: VecDeque<usize> = VecDeque::new();
            for (next, _) in &edges[start] {
                if !seen[*next] {
                    seen[*next] = true;
                    queue.push_back(*next);
                }
            }
            let mut reaches_sink = false;
            while let Some(node) = queue.pop_front() {
                if is_sink[node] {
                    reaches_sink = true;
                    break;
                }
                for (next, _) in &edges[node] {
                    if !seen[*next] {
                        seen[*next] = true;
                        queue.push_back(*next);
                    }
                }
            }
            if !reaches_sink {
                self.warnings.push(format!(
                    "block {} participates in a compaction cycle; keeping it queryable",
                    self.blocks[start].id()
                ));
                continue;
            }
            // Report the direct successor that leads to the live block, choosing
            // the highest compaction level when several do.
            let mut best: Option<(usize, Lineage, i32, i64)> = None;
            for (next, lineage) in &edges[start] {
                if !leads_to_sink(*next, &edges, &is_sink) {
                    continue;
                }
                let candidate = self.blocks[*next].facts();
                let key = (candidate.level, candidate.width());
                let better = match &best {
                    None => true,
                    Some((_, _, level, width)) => key > (*level, *width),
                };
                if better {
                    best = Some((*next, *lineage, key.0, key.1));
                }
            }
            if let Some((next, lineage, _, _)) = best {
                superseded[start] = Some((next, lineage));
            }
        }

        // Materialise the decisions before mutating `self.blocks`: the records
        // need the ULIDs, and the filter below consumes the handles.
        let mut decisions: Vec<Option<Supersession>> = vec![None; count];
        for (index, decision) in superseded.iter().enumerate() {
            if let Some((child, lineage)) = decision {
                decisions[index] = Some(Supersession {
                    parent: self.blocks[index].id().to_string(),
                    child: self.blocks[*child].id().to_string(),
                    lineage: *lineage,
                });
            }
        }

        let mut kept = Vec::with_capacity(count);
        for (index, block) in std::mem::take(&mut self.blocks).into_iter().enumerate() {
            match decisions[index].take() {
                Some(record) => self.superseded.push(record),
                None => kept.push(block),
            }
        }
        self.blocks = kept;
    }

    fn compute_conflicts(&self) -> Vec<BlockConflict> {
        let facts: Vec<_> = self.blocks.iter().map(|b| b.facts()).collect();
        overlap::find_conflicts(&facts)
    }
}

/// True when `from` can reach a block that nothing replaces.
fn leads_to_sink(from: usize, edges: &[Vec<(usize, Lineage)>], is_sink: &[bool]) -> bool {
    let mut seen = vec![false; edges.len()];
    let mut queue = VecDeque::from([from]);
    seen[from] = true;
    while let Some(node) = queue.pop_front() {
        if is_sink[node] {
            return true;
        }
        for (next, _) in &edges[node] {
            if !seen[*next] {
                seen[*next] = true;
                queue.push_back(*next);
            }
        }
    }
    false
}

/// Reads and validates one block directory.
fn load_block(
    dir: &Path,
    options: ReaderOptions,
) -> std::result::Result<BlockHandle, IgnoreReason> {
    let meta_path = dir.join("meta.json");
    if !meta_path.is_file() {
        if dir.join("index").is_file() || dir.join("chunks").is_dir() {
            return Err(IgnoreReason::MissingFile("meta.json"));
        }
        return Err(IgnoreReason::NotABlockDirectory);
    }
    if !dir.join("index").is_file() {
        return Err(IgnoreReason::MissingFile("index"));
    }
    if !dir.join("chunks").is_dir() {
        return Err(IgnoreReason::MissingFile("chunks/"));
    }

    let mut meta = read_meta(&meta_path).map_err(|e| IgnoreReason::InvalidMeta(e.to_string()))?;
    if meta.max_time < meta.min_time {
        return Err(IgnoreReason::InvalidMeta(format!(
            "maxTime {} is before minTime {}",
            meta.max_time, meta.min_time
        )));
    }
    if meta.ulid.is_empty() {
        // Same fallback as tsdb-reader: the directory name is the ULID.
        meta.ulid = dir
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or_default()
            .to_string();
    }
    if meta.ulid.is_empty() {
        return Err(IgnoreReason::InvalidMeta(
            "meta.json has no ULID and the directory name is not usable".into(),
        ));
    }

    let info = BlockInfo {
        path: dir.to_path_buf(),
        tenant: String::new(),
        remote: false,
        meta,
        index_bytes: 0,
        chunks_bytes: 0,
        tombstones_bytes: 0,
        warnings: Vec::new(),
    };
    BlockHandle::open_info(info, options).map_err(|e| IgnoreReason::OpenFailed(e.to_string()))
}

/// True when `dir` contains the three files every block must have.
fn looks_like_block(dir: &Path) -> bool {
    dir.join("meta.json").is_file() && dir.join("index").is_file() && dir.join("chunks").is_dir()
}
