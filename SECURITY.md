# Security policy

## Supported versions

`tsdb-blockset` is pre-1.0. Fixes land on `main` and, once the crate is published,
on the newest published minor line.

| Version | Supported |
|---|---|
| 0.1.x | yes |
| < 0.1 | not released |

## Reporting a vulnerability

**Do not open a public issue.**

Use GitHub's [private vulnerability reporting](https://github.com/zhuyanxi/tsdb-blockset/security/advisories/new)
(Security → Advisories → Report a vulnerability). If that is unavailable to you,
email the maintainer at the address in the commit history and mention
`tsdb-blockset security` in the subject.

Please include:

- affected version or commit, and `rustc --version`;
- the block shape involved (`index` format version, whether `tombstones` exists)
  or a minimal reproducer;
- the impact you can demonstrate — panic, wrong data, memory growth, hang;
- any suggested fix, if you have one.

What to expect:

| Stage | Target |
|---|---|
| Acknowledgement | 3 working days |
| Triage and severity | 10 working days |
| Fix or mitigation plan | next patch release, earlier for critical issues |
| Public disclosure | coordinated with you after a fix ships |

Credit is given in the advisory and `CHANGELOG.md` unless you prefer otherwise.

## Threat model

This crate reads files. It does not open sockets, spawn processes, load dynamic
code or run as a service. The relevant attacker-controlled input is **the content
of a block directory**, and the main risks are:

| Risk | How it is handled |
|---|---|
| Malformed index / chunk / tombstone triggering a panic | parsing lives in `tsdb-reader`, which bounds-checks every length, count and offset; this crate adds no unchecked arithmetic on those values |
| Corrupt data silently producing wrong results | CRC32C verification is on by default (`ReaderOptions::verify_crc`); label order is validated during the merge; a violation is reported as `Error::Corrupt` |
| Unbounded memory from a hostile block | one decoded chunk per block at a time; `DecodeLimits` inside `tsdb-reader` cap sample and bucket counts; `max_series` / `max_blocks` / `max_concurrent_queries` bound a query |
| Resource exhaustion through many queries | `max_concurrent_queries` rejects instead of blocking; slots are released on drop, including error and cancellation paths |
| `unsafe` | forbidden in the library (`#![forbid(unsafe_code)]`); `mmap` itself is `tsdb-reader`'s, behind its `mmap` feature |

Out of scope for this repository:

- **Denial of service by supplying enormous but valid blocks.** A block set reads
  what it is pointed at. Apply the limits above, and point it at directories you
  trust.
- **Files changing while they are mapped.** `mmap` semantics make truncation a
  fault, not an error. Do not rewrite a block in place while it is being read.
- **`tsdb-reader` internals.** Report upstream if you can reproduce the issue with
  that crate alone; report here if it needs a multi-block query to surface.

## Verifying a report

Useful local checks:

```sh
cargo test                        # includes corrupt-block and boundary cases
cargo test --release              # layout-dependent bugs sometimes only show here
cargo run --example basic_query -- <dir>   # prints per-series counts and query stats
```

If a block is suspected, compare `BlockCatalog::ignored()` and
`BlockHandle::info().warnings` against the files on disk: a catalog that dropped a
block always says why.
