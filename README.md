# tsdb-blockset

[![CI](https://github.com/zhuyanxi/tsdb-blockset/actions/workflows/ci.yml/badge.svg)](https://github.com/zhuyanxi/tsdb-blockset/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/tsdb-blockset.svg)](https://crates.io/crates/tsdb-blockset)
[![docs.rs](https://img.shields.io/docsrs/tsdb-blockset.svg)](https://docs.rs/tsdb-blockset)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![MSRV](https://img.shields.io/badge/MSRV-1.82-blue.svg)](#compatibility)
[![unsafe: forbidden](https://img.shields.io/badge/unsafe-forbidden-success.svg)](#compatibility)

**English** | [简体中文](README.zh-CN.md)

Query many immutable Prometheus TSDB blocks as one logical data set — without a
query engine.

`tsdb-blockset` sits between [`tsdb-reader`](https://crates.io/crates/tsdb-reader)
(one block at a time) and an execution engine such as `tsdb-promql` (not part of
this repository). It owns everything that only becomes meaningful once there is
*more than one* block: discovery, time-range pruning, matcher dispatch,
cross-block series identity, chunk merging, and explicit rules for overlap and
compaction.

```text
tsdb-promql          ← expressions, lookback, rate, aggregation (next project)
    │  SelectRequest / SeriesSet / SampleStream
tsdb-blockset        ← this crate: catalog, selection, merge, sample streams
    │  LabelMatcher / TimeRange / postings / chunks / tombstones
tsdb-reader 0.3.0    ← single-block parsing: index v1–v3, chunk encodings
```

No PromQL. No Arrow. No DataFusion. Two runtime dependencies, both visible in
`Cargo.toml`: `tsdb-reader` and `thiserror`.

## Status

`0.1.0`, published on crates.io: the public API follows the contract below and is
covered by 122 tests, but it may still change between minor versions until
`tsdb-promql` has adapted to it.

| Area | State |
|---|---|
| Block catalog, compaction resolution, tolerant discovery | done |
| Half-open time-range selection, `O(log n + k)` | done |
| Matcher dispatch, lazy cursors, early termination | done |
| Logical series identity, streaming merge (`O(blocks)` memory) | done |
| Sample streams: ordering, histograms, stale markers, tombstones | done |
| Overlap / duplicate policies, all observable | done |
| Concurrency, cancellation, resource limits | done |
| Differential test against Prometheus' Go `Querier` | **not done**, see [Known gaps](#known-gaps) |

## Why it exists

Reading a single block is a solved problem: `tsdb-reader` parses index, chunks and
tombstones. Reading *a directory of blocks* is where the interesting questions
start, and every one of them has a wrong answer that looks right:

- two blocks overlap in time — is that compaction, or a bug?
- the same label set appears in six blocks — is it one series or six?
- a parent block and its child are both on disk — do we emit samples twice?
- one block is corrupt — do we silently return a shorter result?
- a query is cancelled after ten seconds — are its buffers released?

`tsdb-blockset` answers each of those with an explicit, testable rule, and never
with a silent `continue`.

## Installation

```toml
[dependencies]
tsdb-blockset = "0.1"
```

If you need an unreleased change, pin the repository instead:

```toml
[dependencies]
tsdb-blockset = { git = "https://github.com/zhuyanxi/tsdb-blockset", tag = "v0.1.0" }
```

`tsdb-reader` is pinned to the exact version whose types the public API re-exports
(`=0.3.0`), so a `cargo update` can never change matcher or time-range semantics
underneath you.

## Quick start

```rust
use tsdb_blockset::{BlockCatalog, BlockSet, LabelMatcher, SelectRequest, TimeRange};

fn main() -> Result<(), tsdb_blockset::Error> {
    // 1. Discover and open every block in a Prometheus data directory
    //    (a single block directory works too).
    let catalog = BlockCatalog::open_default("/var/lib/prometheus".as_ref())?;
    println!("{} blocks, {} ignored", catalog.len(), catalog.ignored().len());

    let set = BlockSet::new(catalog)?;

    // 2. One matcher list, one *physical* time range: [start, end).
    let request = SelectRequest::new(
        vec![LabelMatcher::equal("__name__", "http_requests_total")],
        TimeRange::new(1_700_000_000_000, 1_700_000_900_000),
    )?;

    // 3. Series first, samples second — both lazy.
    let mut series_set = set.select(&request)?;
    while let Some(series) = series_set.next()? {
        let mut samples = series_set.samples(&series);
        while let Some(sample) = samples.next_sample()? {
            println!("{:?} {} {:?}", series.labels(), sample.timestamp, sample.value);
        }
    }
    Ok(())
}
```

A complete, runnable version lives in [`examples/basic_query.rs`](examples/basic_query.rs);
it prints per-series counts and the query statistics:

```console
$ cargo run --example basic_query -- tests/data/prom-block
catalog: 1 block(s) under tests/data/prom-block, 0 ignored
  data range: [1700000000000, 1700000900000)
     2 {__name__="diff_hist_float",job="diff"} samples=20 histograms=20 stale=0 range=[1700000000000, 1700000285000] blocks=1
     3 {__name__="diff_hist_int",job="diff"} samples=20 histograms=20 stale=1 range=[1700000000000, 1700000285000] blocks=1
query: blocks=1 opened=1 series=4 scanned=4 chunks=6 samples=156 filtered=4 errors=0
```

(Two of the four series are shown; the integer-histogram series ends with a stale
marker, which is why `stale=1`.)

## Public API contract

These are the guarantees `tsdb-promql` will program against, each backed by tests:

1. **Matcher semantics are `tsdb-reader`'s.** `LabelMatcher` and `MatchType` are
   re-exported, not reimplemented: fully anchored regexes, a missing label treated
   as the empty string, and the same special cases for `.*` and `.+`.
2. **A time range is `[start, end)` and is never widened.** Blocks and queries use
   the same half-open rule; chunk metadata and tombstones are closed intervals, and
   that conversion happens exactly once, inside `tsdb-reader`.
3. **One label set is one `LogicalSeries` per query.** Identity is full label-set
   equality; hashes are never used to decide it.
4. **Samples of a series are emitted in timestamp order**, with no lookback, step
   snapping or PromQL function applied.
5. **Labels, histogram kind and stale markers survive verbatim.** Integer histogram
   counts never pass through `f64`; stale markers are recognised in all three
   Prometheus encodings.
6. **Iteration is lazy, cancellable and fallible.** Errors are returned, not logged
   and swallowed.
7. **No PromQL, Arrow or DataFusion types appear in the public API** — enforced by a
   test that reads the dependency list in `Cargo.toml`.

## How a query flows

```text
BlockCatalog::open        discover, validate, drop compacted parents, report conflicts
      │
BlockSet                  policies: overlap, duplicates, block errors, limits, cancellation
      │  select(request)
      ├── BlockSelector   [min_time, max_time) ∩ [start, end)  →  binary search
      ├── BlockCursor×N   one postings plan per block, resolved lazily
      └── MergedSeriesSet k-way merge by label set
            │  samples(&series)
            └── SampleStream   k-way merge by timestamp, one chunk in flight per block
```

The merge streams instead of materialising because of one property of the
Prometheus index: series records are written in label order and a series reference
is its record offset, so **iterating a postings list walks label sets in ascending
order**. A k-way merge therefore needs one candidate per block — `O(blocks)`
memory, not `O(series)`. The assumption is checked while streaming: a block that
returns labels out of order is reported as corrupt instead of producing a wrong
grouping.

## Design decisions

| Topic | Decision | Why |
|---|---|---|
| Time and matchers | re-export `tsdb_reader::{TimeRange, LabelMatcher, MatchType}` | a second definition would drift from the reader |
| Block handle | `Arc<BlockParts>` from `BlockReader::into_parts()` | `BlockReader` is `!Sync`; the three parts are `Send + Sync` |
| Series identity | full label comparison, `SeriesId` is a per-query counter | a hash collision must never merge two series |
| Overlap | `OverlapPolicy::Error` by default, `Warn` opt-in | no rule is better than a silent winner |
| Duplicates | `DuplicatePolicy::Error` by default, `KeepFirst`/`KeepLast` opt-in | same reason; drops are counted |
| Block failures | `BlockErrorPolicy::Fail` by default, `Collect` opt-in | an incomplete result must be labelled as such |
| Concurrency | `BlockSet` is `Send + Sync`, iterators are `!Send` | shared immutable mappings, per-query mutable state |
| Resource limits | `max_blocks`, `max_series`, `max_concurrent_queries` | fail fast instead of exhausting memory or blocking |

## Compatibility

| Item | Value |
|---|---|
| MSRV | **1.82** (uses `Option::is_none_or`) |
| `tsdb-reader` | **`=0.3.0`**, default features (`mmap`, `crc`, `meta`, `regex`) |
| Block formats | every index version (v1–v3) and chunk encoding Prometheus writes |
| `unsafe` | `#![forbid(unsafe_code)]` in the library |
| Thread safety | `BlockCatalog`/`BlockSet`: `Send + Sync`; `MergedSeriesSet`/`SampleStream`: `!Send` by design |
| Platforms | no platform-specific code outside the `#[cfg(unix)]` descriptor test; developed on macOS (Apple Silicon) |

Blocks must not be truncated or rewritten while a query is reading them: the
mappings are `mmap`, and Prometheus itself only ever writes *new* directories.
`BlockCatalog::refresh()` takes a new snapshot; a running query keeps its own.

## Testing

```sh
cargo test                 # 122 tests: 35 unit, 85 integration, 2 doctests
cargo test --release       # same suite, optimised
cargo clippy --all-targets # zero warnings
cargo fmt --check
cargo doc --no-deps        # zero warnings
```

| File | Focus |
|---|---|
| `tests/catalog.rs` (17) | discovery, broken metadata, duplicate ULIDs, compaction (incl. transitive), refresh, limits |
| `tests/block_selection.rs` (7) | both boundary directions, adjacent blocks, empty/reversed ranges, ties |
| `tests/matcher_query.rs` (12) | cross-block matchers, label order, regex anchoring, early termination, fail vs collect |
| `tests/series_merge.rs` (10) | same label set across blocks, distinct sets, gaps, ids, series limit, out-of-order index |
| `tests/chunk_merge.rs` (14) | ordering, boundaries, tombstones, histograms, stale markers, duplicate policy, cancellation |
| `tests/overlap.rs` (8) | compacted parent/child, partial overlap, warn policy, histogram duplicates |
| `tests/concurrency.rs` (7) | `Send + Sync`, 8 threads, interleaved iterators, per-query cancel, query limit |
| `tests/fd.rs` (2) | descriptor stability over 50 queries, cancellation cleanup |
| `tests/compatibility.rs` (8) | type identity with `tsdb-reader`, dependency list, object safety, 12-matcher semantic matrix |

Fixtures come from two places. `tests/support/` is a self-contained block writer
(index v2, symbol table, postings, postings table, XOR chunks, tombstones), so
multi-block scenarios do not depend on a Go toolchain. `tests/data/prom-block/` is
a block written by Prometheus itself — integer histograms with counts above 2^53,
float histograms and a real tombstone — which is what keeps the fidelity
assertions honest.

## Benchmarks

```sh
cargo bench                              # all three
cargo bench --bench multi_block_select   # selection only
```

Apple Silicon, `--release`, indicative numbers from `cargo bench`:

| Measurement | Result |
|---|---|
| Select a 1-minute window in 10 → 500 blocks | 0.030 → 0.028 µs (independent of catalog size) |
| Select a full range over 500 blocks | 0.854 µs |
| Open 50 blocks, 20 series each | 100 µs |
| Full scan, 80 000 samples | 0.199 µs/sample (~5 M samples/s) |
| Merge heap, 200 series → 2 000 series | 54 → 76 KiB (1.4×, not 10×) |

The last row is the memory model measured rather than asserted: the benchmarks
install a counting global allocator, so "heap" means what this crate itself
allocated (block data lives in `mmap`, not on the heap).

## Documentation

- API reference: <https://docs.rs/tsdb-blockset>, or `cargo doc --open`
- [Error handling](docs/error-handling.md): error taxonomy, the incomplete-result
  contract, cancellation and resource lifetimes
- [`examples/basic_query.rs`](examples/basic_query.rs): end-to-end, public API only
- [Implementation plan](https://github.com/zhuyanxi/tsdb-blockset/blob/main/docs/implementation-plan.md): task-by-task analysis, risks,
  assumptions and where the delivered code deviates from the plan

## Known gaps

1. **No differential test against Prometheus' Go `Querier` yet.** The task list
   asks for one. `prometheus/tsdb` is not vendored here, and pulling its module
   graph conflicts with offline-reproducible builds. The substitutes in place are a
   Prometheus-written block with its ground truth, plus a semantic matrix in
   `tests/compatibility.rs` that compares the index-level postings plan against
   per-value matcher evaluation for 12 operators. Closing the gap means a Go
   generator under `fixtures/gen/` plus a Rust comparator.
2. **In-place block rewrites are out of scope.** `mmap` semantics make truncating a
   block that is being read a fault, not an error. Prometheus does not do this;
   tooling that edits blocks in place should replace the directory instead.

## Contributing

Issues and pull requests are welcome — please read
[CONTRIBUTING.md](CONTRIBUTING.md) first. In short: `cargo fmt`, zero clippy
warnings, tests for every behaviour change, and one logical change per commit.

This is a single-maintainer project: reviews are best-effort, and a PR that comes
with a failing-test reproducer moves much faster than one that does not.

This project follows the [Contributor Covenant](CODE_OF_CONDUCT.md). Security
reports go through [SECURITY.md](SECURITY.md), not the public issue tracker.

## License

[MIT](LICENSE) © 2026 zhuyanxi.

You may use, modify and redistribute this crate, including commercially, as long
as the copyright notice and permission notice are retained. There is no warranty.

### Third-party notices

- The block under `tests/data/prom-block/01M70C8VV61N5H5VWXB17HQQ1S` was written by
  Prometheus' own TSDB writers and is redistributed from the
  [`tsdb-reader`](https://github.com/zhuyanxi/tsdb-reader) test suite, which is MIT
  licensed. See [`tests/data/README.md`](tests/data/README.md) for what it covers.
- `tsdb-reader` and `thiserror` are MIT/Apache-2.0 dual licensed; both are
  compatible with this crate's MIT license.
