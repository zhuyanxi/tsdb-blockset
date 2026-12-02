# Changelog

All notable changes to this project are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
While the crate is pre-1.0, a breaking change bumps the minor version.

## [Unreleased]

Nothing yet.

## [0.1.1] - 2026-12-02

A documentation release. The library code, tests and public API are identical to
`0.1.0`; this version exists so the crate page carries the current README —
`0.1.0` shipped the pre-release text, which still said the crate was unpublished.

### Documentation

- README (English and Chinese): crates.io and docs.rs badges, the published
  status, and the `0.1` requirement instead of the git fallback
- CHANGELOG: records the 0.1.0 publish date and its `v0.1.0` tag

## [0.1.0] - 2026-12-01

First implementation of the block-set layer described in
[`docs/implementation-plan.md`](docs/implementation-plan.md). The public API is
usable but may still change before `tsdb-promql` adapts to it.

### Added

- **Block catalog** (`BlockCatalog`): tolerant directory discovery that reports
  every skipped directory with a reason instead of aborting, `meta.json`
  validation, de-duplication by canonical path and ULID, refresh, and a
  `max_blocks` guard.
- **Compaction resolution**: parents replaced by a queryable child are dropped
  from the query set, transitively (a grandparent is dropped even though the
  grandchild never names it); a child that does not fully cover its parent does
  not replace it.
- **Block selection** (`BlockSelector`): `[start, end)` overlap test with a
  prefix-maximum index, two binary searches per query, deterministic ordering.
- **Matcher dispatch** (`BlockCursor`, `BlockSet::open_cursors`): one postings plan
  per block, lazy series resolution, series without chunks in range skipped,
  early termination.
- **Logical series merge** (`MergedSeriesSet`): streaming k-way merge by complete
  label set, `O(blocks)` memory, per-query `SeriesId`, `max_series` bound, and a
  corruption error when a block's series records are not in label order.
- **Sample streams** (`SampleStream`): timestamp-ordered merge across blocks and
  chunks, one decoded chunk per block in flight, `[start, end)` filtering of
  samples inside boundary chunks, tombstones applied by `tsdb-reader`.
- **Fidelity**: integer histograms keep `u64`/`i64` counts (never `f64`), float
  histograms keep `f64`, stale markers are recognised in all three Prometheus
  encodings, counter-reset hints are preserved.
- **Policies**: `OverlapPolicy` (`Error`/`Warn`), `DuplicatePolicy`
  (`Error`/`KeepFirst`/`KeepLast`), `BlockErrorPolicy` (`Fail`/`Collect`), all
  observable through `QueryStats` and per-iterator error lists.
- **Concurrency**: `BlockCatalog`/`BlockSet` are `Send + Sync`, iterators are
  `!Send` by design, `Cancellation` is per query, and
  `max_concurrent_queries` rejects instead of blocking.
- **Error type** with `is_corruption()` and `is_limit()` classification, plus
  [`docs/error-handling.md`](docs/error-handling.md).
- **Example** `examples/basic_query.rs` using only the public API.
- **Benchmarks** (`catalog`, `multi_block_select`, `series_merge`) with a
  dependency-free harness and a counting allocator for heap reporting.
- **Test suite**: 122 tests (35 unit, 85 integration, 2 doctests) including a
  self-contained TSDB block writer and a Prometheus-written block fixture.

### Changed

- `tsdb-reader` is pinned to `=0.3.0`; the public API re-exports
  `TimeRange`, `LabelMatcher` and `MatchType` from it, so matcher and half-open
  range semantics cannot drift.

### Notes

- Published on crates.io as `tsdb-blockset 0.1.0` (2026-12-02) and tagged `v0.1.0`.
- Differential testing against Prometheus' Go `Querier` is still missing; see
  [README § Known gaps](README.md#known-gaps).

[Unreleased]: https://github.com/zhuyanxi/tsdb-blockset/compare/v0.1.1...HEAD
[0.1.1]: https://github.com/zhuyanxi/tsdb-blockset/releases/tag/v0.1.1
[0.1.0]: https://github.com/zhuyanxi/tsdb-blockset/releases/tag/v0.1.0
