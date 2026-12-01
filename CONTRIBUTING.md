# Contributing to tsdb-blockset

Thanks for taking the time to contribute. This document describes how to build,
test and propose changes so a review can focus on the design rather than on
mechanics.

By participating you agree to the [Code of Conduct](CODE_OF_CONDUCT.md).

## Getting set up

```sh
git clone https://github.com/zhuyanxi/tsdb-blockset
cd tsdb-blockset
cargo test          # the full suite runs offline; no fixtures need generating
```

Requirements:

| Tool | Version | Notes |
|---|---|---|
| Rust | 1.82 or newer | `rust-toolchain` is not pinned; stable is fine |
| Cargo | bundled with Rust | |
| Go | **not required** | the only Prometheus-written fixture is checked in |

The whole suite is offline-reproducible: the block fixtures are either generated
by `tests/support/mod.rs` at test time or committed under `tests/data/`.

## Before you open a pull request

```sh
cargo fmt
cargo test
cargo clippy --all-targets -- -D warnings
cargo doc --no-deps
```

All four must be clean. CI runs the same commands on stable and on the MSRV, plus
`cargo test --release` on stable.

## What a good change looks like

**One logical change per commit**, with a message that says what changed and how it
was verified. The history in this repository uses a light conventional-commit
prefix:

```
feat(B5): lazy, ordered sample streams across blocks and chunks
fix(catalog): keep a parent whose child does not cover it
test(overlap): cover histogram duplicates with a real Prometheus block
docs: clarify the resource model
```

The body is prose, not a changelog: explain *why*, note the trade-off, and list the
verification you actually ran (`cargo test (122 passed)`, benchmark numbers, …).

**Every behaviour change needs a test.** Where the test belongs:

| Change | Test location |
|---|---|
| Parsing, in-memory logic, a single function | `#[cfg(test)]` module next to the code |
| Anything touching real blocks, ranges, compaction, policies | the matching `tests/*.rs` |
| A new public API guarantee | `tests/compatibility.rs` |
| A new block shape (corrupt, missing file, odd index) | add a builder flag to `tests/support/mod.rs` first |

**Public API changes need more care.** This crate is the layer `tsdb-promql` will
build on, so a breaking change should come with:

1. a note in `CHANGELOG.md` under `Unreleased` → `Changed`/`Removed`;
2. an updated contract in `README.md` if a guarantee moved;
3. a rationale in the PR description — "it is cleaner" is not enough at this layer.

## Working with the fixtures

`tests/support/mod.rs` writes real TSDB blocks: index v2 with a symbol table,
postings and a postings table, XOR chunk segments, optional tombstones, plus
switches for the shapes that must fail (corrupt index, missing `meta.json`,
absent postings, unsorted series).

```rust
let temp = TempDir::new("my-case");
support::write_block(
    temp.path(),
    &BlockSpec::new("01MYBLOCK0000000000000001", TS, TS + 10 * MINUTE)
        .chunk_size(3)
        .series(SeriesSpec::metric("up", &[(TS, 1.0)]))
        .tombstone(0, TS + MINUTE, TS + MINUTE),
);
```

If a test needs a block the writer cannot produce, extend the writer rather than
committing another opaque binary. The one committed block
(`tests/data/prom-block/`) exists because it contains data a generator cannot
honestly fake: integer histograms above 2^53, float histograms and a real
tombstone, all written by Prometheus itself.

## Benchmarks

```sh
cargo bench                              # all three
cargo bench --bench series_merge         # merge throughput + heap
```

Benchmarks use a counting global allocator, so `heap` in the output means "bytes
this crate allocated", not RSS. If you change an allocation-heavy path, include the
before/after numbers in the PR.

## Reporting bugs

A useful report contains:

- the block metadata (`meta.json`, and the index format version if known) or a
  minimal reproducer;
- the `SelectRequest` (matchers + range) and the `BlockSetOptions` in effect;
- what you expected versus what came out, including the error value if any;
- `cargo --version`, `rustc --version` and the crate version.

Please do not attach production blocks unless you are sure they contain nothing
sensitive. `cargo run --example basic_query -- <dir>` is often enough to describe
the problem.

Security issues go to [SECURITY.md](SECURITY.md), not the issue tracker.

## Releases

Maintainers only:

1. update `CHANGELOG.md` (`Unreleased` → the new version, with today's date);
2. bump `version` in `Cargo.toml` (semver: the crate is pre-1.0, so a breaking
   change bumps the minor);
3. `cargo test && cargo package --list` to confirm the published contents;
4. tag `vX.Y.Z`, then `cargo publish`.

## License

Contributions are accepted under the [MIT license](LICENSE), the same terms as the
project. By opening a pull request you confirm you have the right to submit the
code under those terms.
