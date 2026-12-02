# tsdb-blockset

[![CI](https://github.com/zhuyanxi/tsdb-blockset/actions/workflows/ci.yml/badge.svg)](https://github.com/zhuyanxi/tsdb-blockset/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/tsdb-blockset.svg)](https://crates.io/crates/tsdb-blockset)
[![docs.rs](https://img.shields.io/docsrs/tsdb-blockset.svg)](https://docs.rs/tsdb-blockset)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![MSRV](https://img.shields.io/badge/MSRV-1.82-blue.svg)](#兼容性)
[![unsafe: forbidden](https://img.shields.io/badge/unsafe-forbidden-success.svg)](#兼容性)

[English](README.md) | **简体中文**

把多个不可变的 Prometheus TSDB Block 当作一个逻辑数据集来查询——但不实现查询引擎。

`tsdb-blockset` 位于 [`tsdb-reader`](https://crates.io/crates/tsdb-reader)（一次读一个
Block）与执行引擎 `tsdb-promql`（不在本仓库）之间。它只负责"有多个 Block 之后才
成立"的那些问题：目录发现、时间范围裁剪、Matcher 分发、跨 Block 的 Series 身份、
Chunk 归并，以及重叠与 Compaction 的显式规则。

```text
tsdb-promql          ← 表达式、lookback、rate、聚合（后续项目）
    │  SelectRequest / SeriesSet / SampleStream
tsdb-blockset        ← 本 crate：目录、选择、归并、Sample 流
    │  LabelMatcher / TimeRange / postings / chunks / tombstones
tsdb-reader 0.3.0    ← 单 Block 解析：index v1–v3、chunk 编码
```

不做 PromQL，不依赖 Arrow / DataFusion。运行时依赖只有两个：`tsdb-reader` 与 `thiserror`。

## 状态

`0.1.1`，已发布到 crates.io：公共 API 已按下面的契约实现，并由 122 个测试
覆盖；但在 `tsdb-promql` 完成适配前，minor 版本之间仍可能调整。

| 能力 | 状态 |
|---|---|
| Block 目录、Compaction 解析、容错发现 | 完成 |
| 半开时间范围选择，`O(log n + k)` | 完成 |
| Matcher 分发、惰性游标、提前终止 | 完成 |
| 逻辑 Series 身份、流式归并（内存 `O(Blocks)`） | 完成 |
| Sample 流：有序、Histogram、Stale Marker、Tombstone | 完成 |
| 重叠 / 重复策略，全部可观测 | 完成 |
| 并发、取消、资源上限 | 完成 |
| 与 Prometheus Go `Querier` 的差分测试 | **未完成**，见[已知缺口](#已知缺口) |

## 为什么需要它

读一个 Block 是已解决的问题：`tsdb-reader` 负责 index、chunk、tombstone。
读**一个目录**才是问题的开始，而每个问题的错误答案都长得很像正确答案：

- 两个 Block 时间重叠——这是 Compaction，还是写坏了？
- 同一个 Label Set 出现在六个 Block 里——是一个 Series 还是六个？
- 父 Block 和它的子 Block 都在盘上——会不会重复输出样本？
- 某个 Block 损坏——要不要静默返回一个"短一点"的结果？
- 查询跑了十秒被取消——缓冲区释放了吗？

`tsdb-blockset` 对每个问题都给出显式、可测试的规则，而不是一个安静的 `continue`。

## 安装

```toml
[dependencies]
tsdb-blockset = "0.1"
```

如果需要尚未发布到 crates.io 的改动，请固定仓库的 tag：

```toml
[dependencies]
tsdb-blockset = { git = "https://github.com/zhuyanxi/tsdb-blockset", tag = "v0.1.1" }
```

`tsdb-reader` 被精确锁定为公共 API 所 re-export 的版本（`=0.3.0`），
`cargo update` 不会在你不知情的情况下改变 Matcher 或时间范围语义。

## 快速开始

```rust
use tsdb_blockset::{BlockCatalog, BlockSet, LabelMatcher, SelectRequest, TimeRange};

fn main() -> Result<(), tsdb_blockset::Error> {
    // 1. 扫描并打开 Prometheus 数据目录中的全部 Block（也可以直接给单个 Block 目录）。
    let catalog = BlockCatalog::open_default("/var/lib/prometheus".as_ref())?;
    println!("{} 个 Block，忽略 {}", catalog.len(), catalog.ignored().len());

    let set = BlockSet::new(catalog)?;

    // 2. 一组 Matcher + 一个**物理**时间范围：[start, end)。
    let request = SelectRequest::new(
        vec![LabelMatcher::equal("__name__", "http_requests_total")],
        TimeRange::new(1_700_000_000_000, 1_700_000_900_000),
    )?;

    // 3. 先拿 Series，再按 Series 拿 Sample——两者都是惰性的。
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

可直接运行的完整版本见 [`examples/basic_query.rs`](examples/basic_query.rs)：

```console
$ cargo run --example basic_query -- tests/data/prom-block
catalog: 1 block(s) under tests/data/prom-block, 0 ignored
  data range: [1700000000000, 1700000900000)
     2 {__name__="diff_hist_float",job="diff"} samples=20 histograms=20 stale=0 range=[1700000000000, 1700000285000] blocks=1
     3 {__name__="diff_hist_int",job="diff"} samples=20 histograms=20 stale=1 range=[1700000000000, 1700000285000] blocks=1
query: blocks=1 opened=1 series=4 scanned=4 chunks=6 samples=156 filtered=4 errors=0
```

（四个 Series 中只展示两个；整数直方图那条以 Stale Marker 结尾，所以 `stale=1`。）

## 公共 API 契约

以下是 `tsdb-promql` 将要依赖的保证，每条都有测试支撑：

1. **Matcher 语义就是 `tsdb-reader` 的语义。** `LabelMatcher` / `MatchType` 是
   re-export 而非重新实现：正则全锚定、缺失标签视为空串、`.*` 与 `.+` 同样特判。
2. **时间范围是 `[start, end)`，永不被悄悄扩大。** Block 与查询共用同一套半开规则；
   Chunk 元数据与 Tombstone 是闭区间，这个转换只在 `tsdb-reader` 内部发生一次。
3. **同一个 Label Set 在一次查询中只有一个 `LogicalSeries`。** 身份由完整 Label
   Set 相等决定，哈希永远不参与判定。
4. **同一 Series 的 Sample 按时间戳升序输出**，不做 lookback、不对齐 step、不施加
   任何 PromQL 函数。
5. **Labels、Histogram 类型、Stale Marker 原样保留。** 整数直方图的计数不经过
   `f64`；Stale Marker 的三种编码都能识别。
6. **迭代是惰性、可取消、可传播错误的。** 错误会被返回，不会被记录后吞掉。
7. **公共 API 不出现 PromQL / Arrow / DataFusion 类型**——由读取 `Cargo.toml`
   依赖清单的测试守着。

## 查询流程

```text
BlockCatalog::open        发现、校验、剔除被替代的父 Block、报告冲突
      │
BlockSet                  策略：重叠、重复、Block 错误、上限、取消
      │  select(request)
      ├── BlockSelector   [min_time, max_time) ∩ [start, end)  →  二分查找
      ├── BlockCursor×N   每个 Block 一份 postings 计划，惰性解析
      └── MergedSeriesSet 按 Label Set 做 k 路归并
            │  samples(&series)
            └── SampleStream   按时间戳做 k 路归并，每 Block 同时只解一个 Chunk
```

归并之所以能流式，是因为 Prometheus 索引的一个性质：Series 记录按 Label 字典序
写入，而 Series reference 就是记录偏移，所以**遍历 postings 得到的就是 Label 升序**。
于是 k 路归并只需要每个 Block 一个候选：内存 `O(Blocks)` 而不是 `O(Series)`。
这个假设在流式过程中被校验——某个 Block 的 Label 不升序会被判为损坏，而不是产出
错误的分组。

## 设计决策

| 主题 | 决策 | 原因 |
|---|---|---|
| 时间与 Matcher | re-export `tsdb_reader::{TimeRange, LabelMatcher, MatchType}` | 再定义一套必然与 reader 漂移 |
| Block 句柄 | `BlockReader::into_parts()` + `Arc<BlockParts>` | `BlockReader` 是 `!Sync`，拆出的三部分都是 `Send + Sync` |
| Series 身份 | 完整 Label 比较，`SeriesId` 是查询内计数器 | 哈希碰撞绝不能合并两个 Series |
| 重叠 | 默认 `OverlapPolicy::Error`，可显式 `Warn` | 没有规则也好过静默选一个赢家 |
| 重复时间戳 | 默认 `DuplicatePolicy::Error`，可选 `KeepFirst`/`KeepLast` | 同上，且丢弃数量必须可观测 |
| Block 失败 | 默认 `BlockErrorPolicy::Fail`，可选 `Collect` | 不完整的结果必须被标记为不完整 |
| 并发 | `BlockSet: Send + Sync`，迭代器 `!Send` | 共享只读映射，查询状态各自持有 |
| 资源上限 | `max_blocks`、`max_series`、`max_concurrent_queries` | 快速失败，而不是耗尽内存或阻塞 |

## 兼容性

| 项目 | 取值 |
|---|---|
| MSRV | **1.82**（使用了 `Option::is_none_or`） |
| `tsdb-reader` | **`=0.3.0`**，默认特性（`mmap`、`crc`、`meta`、`regex`） |
| Block 格式 | Prometheus 会写出的全部 index 版本（v1–v3）与 chunk 编码 |
| `unsafe` | 库内 `#![forbid(unsafe_code)]` |
| 线程安全 | `BlockCatalog`/`BlockSet`：`Send + Sync`；`MergedSeriesSet`/`SampleStream`：设计上 `!Send` |
| 平台 | 除 `#[cfg(unix)]` 的 fd 测试外无平台相关代码；开发环境为 macOS（Apple Silicon） |

查询读取期间不要截断或原地改写 Block：映射是 `mmap`。Prometheus 本身只写新目录；
`BlockCatalog::refresh()` 取的是新快照，正在跑的查询保留自己的那一份。

## 测试

```sh
cargo test                 # 122 个用例：35 单元 + 85 集成 + 2 doctest
cargo test --release       # 同一套用例，优化构建
cargo clippy --all-targets # 零告警
cargo fmt --check
cargo doc --no-deps        # 零告警
```

| 文件 | 关注点 |
|---|---|
| `tests/catalog.rs`（17） | 发现、坏 metadata、重复 ULID、Compaction（含传递）、refresh、上限 |
| `tests/block_selection.rs`（7） | 两个方向的边界、相邻 Block、空/逆序范围、同起点 |
| `tests/matcher_query.rs`（12） | 跨 Block Matcher、Label 顺序、正则锚定、提前终止、Fail vs Collect |
| `tests/series_merge.rs`（10） | 同 Label Set 跨 Block、不同 Set、中途消失、ID、Series 上限、乱序索引 |
| `tests/chunk_merge.rs`（14） | 顺序、边界、Tombstone、Histogram、Stale Marker、重复策略、取消 |
| `tests/overlap.rs`（8） | 父子 Block、部分重叠、Warn 策略、Histogram 重复 |
| `tests/concurrency.rs`（7） | `Send + Sync`、8 线程、交错迭代、单查询取消、并发上限 |
| `tests/fd.rs`（2） | 50 次查询的 fd 稳定性、取消后的资源回收 |
| `tests/compatibility.rs`（8） | 与 `tsdb-reader` 的类型同一性、依赖清单、对象安全、12 种 Matcher 语义矩阵 |

夹具来自两处：`tests/support/` 是自研 Block 写入器（index v2、符号表、postings、
XOR chunk、tombstones），因此多 Block 场景不依赖 Go 工具链；
`tests/data/prom-block/` 是 Prometheus 自己写出的 Block——包含 2^53 以上的整数
直方图计数、浮点直方图和真实 Tombstone——保真度断言靠它才成立。

## Benchmark

```sh
cargo bench                              # 全部
cargo bench --bench multi_block_select   # 只跑选择
```

Apple Silicon，`--release`，`cargo bench` 的一次实测（仅作数量级参考）：

| 测量项 | 结果 |
|---|---|
| 10 → 500 个 Block 中选 1 分钟窗口 | 0.030 → 0.028 µs（与目录规模无关） |
| 500 个 Block 全范围选择 | 0.854 µs |
| 打开 50 个 Block（各 20 Series） | 100 µs |
| 全量扫描 80 000 个 Sample | 0.199 µs/Sample（约 5 M/s） |
| 归并堆内存：200 → 2 000 Series | 54 → 76 KiB（1.4×，不是 10×） |

最后一行是"测出来"而不是"声称"的内存模型：benchmark 安装了计数分配器，
这里的"堆"指本 crate 自己分配的字节（Block 数据在 `mmap` 里，不计入）。

## 文档

- API 文档：<https://docs.rs/tsdb-blockset>，或 `cargo doc --open`
- [错误处理](docs/error-handling.md)：错误分类、不完整结果的契约、取消与资源生命周期
- [`examples/basic_query.rs`](examples/basic_query.rs)：只用公共 API 的端到端示例
- [实施计划](https://github.com/zhuyanxi/tsdb-blockset/blob/main/docs/implementation-plan.md)：逐任务分析、风险、假设，以及实现与计划的偏差

## 已知缺口

1. **尚无与 Prometheus Go `Querier` 的差分测试。** 任务清单要求这项。本仓库没有
   vendor `prometheus/tsdb`，拉取它的模块图会破坏"离线可复现"。目前的替代是：
   一个 Prometheus 写出的 Block 加其 ground truth，外加
   `tests/compatibility.rs` 中"12 种 Matcher × 索引 postings 计划 vs 逐值求值"的
   语义矩阵。补齐方式：在 `fixtures/gen/` 下加 Go 生成器，Rust 侧加比对器。
2. **不支持原地改写 Block。** `mmap` 语义下截断正在读的文件是缺页而不是错误。
   Prometheus 不这么做；需要编辑 Block 的工具应替换整个目录。

## 贡献

欢迎 Issue 与 PR，请先读 [CONTRIBUTING.md](CONTRIBUTING.md)。简要要求：
`cargo fmt`、clippy 零告警、行为变更必须有测试、一个提交只做一件事。

本项目由单人维护：评审是尽力而为，带可复现失败用例的 PR 会快很多。

本项目遵循 [Contributor Covenant](CODE_OF_CONDUCT.md) 行为准则。
安全问题请走 [SECURITY.md](SECURITY.md)，不要开公开 Issue。

## 许可证

[MIT](LICENSE) © 2026 zhuyanxi。

在保留版权声明与许可声明的前提下，可自由使用、修改、再分发，包括商业用途；
本软件不提供任何担保。

### 第三方声明

- `tests/data/prom-block/01M70C8VV61N5H5VWXB17HQQ1S` 由 Prometheus 自身的 TSDB
  写入器生成，取自 [`tsdb-reader`](https://github.com/zhuyanxi/tsdb-reader) 的测试
  数据（MIT）。覆盖范围见 [`tests/data/README.md`](tests/data/README.md)。
- `tsdb-reader` 与 `thiserror` 均为 MIT/Apache-2.0 双许可，与本 crate 的 MIT 兼容。
