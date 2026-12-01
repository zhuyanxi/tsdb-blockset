# tsdb-blockset

在多个不可变 Prometheus TSDB Block 之上提供统一的目录管理、时间范围选择、
Matcher 分发、跨 Block 逻辑 Series 归并与惰性 Sample 流。

`tsdb-blockset` **不做** PromQL 语义，也**不依赖** Arrow / DataFusion / promql-rs。
它的定位是 `tsdb-reader`（单 Block）与未来的 `tsdb-promql`（表达式执行）之间的
中间层。

```text
tsdb-promql          ← 表达式、lookback、rate、聚合（后续项目）
    │  SelectRequest / SeriesSet / SampleStream
tsdb-blockset        ← 本文档：多 Block 目录、选择、归并
    │  LabelMatcher / TimeRange / postings / chunk
tsdb-reader 0.3.0    ← 单 Block 解析：index v1-v3、chunk 编码、tombstones
```

## 依赖

`tsdb-reader` 精确固定为 **0.3.0**：

```toml
tsdb-reader = { version = "=0.3.0" }
```

不用 caret 区间，因为本 crate 的公共 API 直接 re-export 了
`LabelMatcher`、`MatchType`、`TimeRange` 等类型——`tsdb-reader` 的任何 minor
升级都可能是本 crate 的破坏性变更。默认特性（`mmap`、`crc`、`meta`、`regex`）
全部启用：`meta` 用于读 `meta.json`，`regex` 用于 `=~` / `!~`，
`crc` 用于识别损坏 Block。

## 完成状态

| 任务 | 内容 | 状态 |
|---|---|---|
| B0 | 公共查询契约（`SelectRequest`/`SeriesSet`/`SampleIterator`/取消） | 完成 |
| B1 | Block Catalog：发现、校验、去重、Compaction 父子、容错 | 完成 |
| B2 | Block Selector：`[start, end)` 半开区间、`O(log n + k)` | 完成 |
| B3 | 多 Block Matcher 分发、错误策略、提前终止 | 完成 |
| B4 | 逻辑 Series 身份与流式归并（内存 `O(Blocks)`） | 完成 |
| B5 | Chunk / Sample 有序合并、Histogram / Stale / Tombstone 保真 | 完成 |
| B6 | Overlap、Compaction、重复时间戳的显式策略 | 完成 |
| B7 | 并发、查询上限、取消、资源释放 | 完成 |

## 设计要点

| 主题 | 决策 |
|---|---|
| 时间语义 | 直接 re-export `tsdb_reader::TimeRange`，`[start, end)`，只有一套边界规则 |
| Matcher 语义 | 直接 re-export `LabelMatcher` / `MatchType`，不重新实现 |
| Block 句柄 | `Arc<BlockParts>`（`IndexReader` + `ChunkReader` + `Tombstones` + `BlockInfo`），绕开 `BlockReader: !Sync` |
| 逻辑 Series 合并 | 利用「单 Block 内 postings 顺序 == Label 字典序」，做 k 路**流式**归并，内存 `O(Blocks)`；顺序被发现破坏时报 corruption |
| Series 身份 | 完整 Label Set 比较；`SeriesId` 是查询期内单调计数器，哈希只作为候选键 |
| 重叠与冲突 | 默认报错；`OverlapPolicy` / `DuplicatePolicy` 显式配置，任何丢弃都计入统计 |
| 并发 | `BlockCatalog` / `BlockSet` 为 `Send + Sync`；每个查询自建迭代器；`max_concurrent_queries` 超限直接返回错误而不阻塞 |

## 目录结构

```text
src/
├── lib.rs               # 导出面与契约
├── error.rs             # 错误分类
├── query.rs             # SelectRequest、SeriesSet/SampleIterator trait、取消、统计
├── series.rs            # Labels、LogicalSeries
├── series_identity.rs   # SeriesId 与身份规则
├── sample.rs            # Sample / SampleValue（含 owned histogram）
├── block_handle.rs      # BlockParts 与共享句柄
├── catalog.rs           # 目录扫描、校验、刷新、Compaction 父子
├── block_selector.rs    # 时间范围选择
├── block_set.rs         # 多 Block 查询入口、策略、并发上限
├── series_merge.rs      # Matcher 游标与跨 Block 逻辑 Series 归并
├── chunk_merge.rs       # Chunk / Sample 有序合并与 SampleStream
└── overlap.rs           # 重叠、Compaction 与冲突策略
```

## 用法

```rust
use tsdb_blockset::{BlockCatalog, BlockSet, LabelMatcher, SelectRequest, TimeRange};

let catalog = BlockCatalog::open_default("/var/lib/prometheus".as_ref())?;
let set = BlockSet::new(catalog)?;

let request = SelectRequest::new(
    vec![LabelMatcher::equal("__name__", "http_requests_total")],
    TimeRange::new(1_700_000_000_000, 1_700_000_900_000),
)?;

let mut series_set = set.select(&request)?;
while let Some(series) = series_set.next()? {
    let mut samples = series_set.samples(&series);
    while let Some(sample) = samples.next_sample()? {
        println!("{} {:?} {:?}", sample.timestamp, series.labels(), sample.value);
    }
}
```

可运行示例（用仓库内的 Prometheus 真实 Block）：

```sh
cargo run --example basic_query -- tests/data/prom-block
```

```
catalog: 1 block(s) under tests/data/prom-block, 0 ignored
  data range: [1700000000000, 1700000900000)
     0 {__name__="diff_float_a",job="diff"} samples=56 ... blocks=1
     1 {__name__="diff_float_b",job="diff"} samples=60 ... blocks=1
     2 {__name__="diff_hist_float",job="diff"} samples=20 histograms=20 ... blocks=1
     3 {__name__="diff_hist_int",job="diff"} samples=20 histograms=20 stale=1 ... blocks=1
query: blocks=1 opened=1 series=4 scanned=4 chunks=6 samples=156 filtered=4 errors=0
```

## 错误处理

完整的错误分类与建议处理方式见 [`docs/error-handling.md`](docs/error-handling.md)。
速查：

- `Error::Block { .. }` / `Error::Reader(..)`：数据损坏或不可读，`is_corruption()`
  为真，通常应隔离该 Block；
- `Error::InvalidRequest(..)` / `Error::InvalidLabels(..)`：请求非法，未读取任何数据；
- `Error::UnresolvedOverlap { .. }`：策略拒绝，需要显式选择
  `OverlapPolicy::Warn` 或先做 Compaction；
- `Error::DuplicateTimestamp { .. }`：同一 Series 同一时间戳来自多个 Block，
  需要显式选择 `DuplicatePolicy`；
- `Error::TooManySeries { .. }` / `Error::TooManyQueries { .. }` /
  `Error::TooManyBlocks { .. }`：触发资源上限，`is_limit()` 为真；
- `Error::Cancelled`：协作式取消。

用 `BlockErrorPolicy::Collect` 时结果可能不完整，必须检查
`QueryStats::is_complete()` 或 `BlockMatches::errors()`。

## 测试

```sh
cargo test                                  # 单元 + 集成 (约 100 用例)
cargo test --release                        # 同上，优化构建
cargo clippy --all-targets                  # 零告警
cargo bench                                 # 三个基准 + 堆内存报告
```

测试夹具分两类：

- `tests/support` 里的 Block 写入器：直接构造 index v2 + XOR chunk + tombstones，
  用于多 Block、重叠、Compaction、边界等需要精确布局的场景；
- `tests/data/prom-block/`：由 Prometheus 自身写出、随 `tsdb-reader`（MIT）发布的
  真实 Block，包含整数直方图（2^60 量级）、浮点直方图、Tombstone，用于验证
  类型与删除语义不被中间层破坏。

测试矩阵覆盖：单/多/相邻/跨/重叠 Block；单 Block 与跨 Block Series；消失后重现；
Float / IntHistogram / FloatHistogram / Stale Marker；Tombstone、Compaction 父子、
损坏 Block、目录缺失、重复 ULID；无 Matcher / 精确 / 负向 / 正则 / 多 Matcher；
并发、取消、部分失败。

## Benchmark 与内存

`cargo bench` 的输出（Apple Silicon，release）：

```text
 10 blocks, 1-minute window      0.030 us   33.8M queries/s
500 blocks, 1-minute window      0.028 us   35.2M queries/s   ← 与目录规模无关
500 blocks, full range           0.854 us    1.17M queries/s   ← 与命中数线性
open  50 blocks                 100.2  us    9.98K blocks/s
full scan, 80000 samples         0.199 us    5.0M samples/s
merge heap: 200 series → 54.0 KiB，2000 series → 75.9 KiB        ← 10x Series 仅 1.4x 内存
```

内存报告由 benchmark 内置的计数分配器采集（只统计 Rust 堆，Block 数据在 mmap 中），
比 RSS 更能说明「归并没有把 Series / Sample 物化到内存」。
`/proc` 不可用时进程 RSS 会显示 `n/a`。

## 已知缺口

1. **Go 差分测试缺位**：任务清单 §4.1 要求与 Prometheus Go TSDB `Querier` 做差分。
   当前环境未缓存 `prometheus/tsdb`（引入需拉取完整模块图，含对象存储 SDK），
   与「离线可复现」目标冲突。替代：Prometheus 实际写出的 Block + 其 ground truth，
   外加 `tests/compatibility.rs` 中「12 种 matcher × 4 种 label 组合」的语义
   差分（postings 计划 vs 逐值求值）。补齐方式见 `docs/implementation-plan.md`。
2. **Block 运行期被原地改写**：mmap 语义决定原地截断会导致访问缺页。Prometheus
   只写新目录不原地改写，`refresh()` 也采用快照，因此仅在原地编辑工具中需要注意。

## License

MIT
