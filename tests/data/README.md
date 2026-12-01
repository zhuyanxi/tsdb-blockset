# Test fixtures

## `prom-block/01M70C8VV61N5H5VWXB17HQQ1S`

A block written by **Prometheus' own TSDB writers** (`tsdb/chunks`, `tsdb/index`,
`tsdb/tombstones`), copied verbatim from the `tsdb-reader` crate's test data
(`tests/data/diff/`, MIT licensed, © the tsdb-reader authors).

It is kept because it contains things a hand-written generator would only fake:

| Contents | Why it matters here |
|---|---|
| 4 series (`diff_float_a`, `diff_float_b`, `diff_hist_int`, `diff_hist_float`) | mixed sample types in one block |
| 20 integer histograms with `2^60`-scale counts | catches any accidental `f64` conversion |
| 20 float histograms | catches type erasure between the two histogram kinds |
| stale markers on float and integer series | catches filtering of reserved NaN payloads |
| a real tombstone interval on `diff_float_a` | proves tombstones are applied by the reader, not re-implemented here |
| 6 chunks over 2 400 000 ms | exercises chunk selection inside one block |

`meta.json` bounds are `[1700000000000, 1700000900000)`.

Do not edit these files: they are the reference for "what Prometheus actually
writes". Blocks with custom layouts are generated at test time by
`tests/support/mod.rs` instead.
