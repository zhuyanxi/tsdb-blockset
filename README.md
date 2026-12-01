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

## 设计要点

| 主题 | 决策 |
|---|---|
| 时间语义 | 直接 re-export `tsdb_reader::TimeRange`，`[start, end)`，只有一套边界规则 |
| Matcher 语义 | 直接 re-export `LabelMatcher` / `MatchType`，不重新实现 |
| Block 句柄 | `Arc<BlockParts>`（`IndexReader` + `ChunkReader` + `Tombstones` + `BlockInfo`），绕开 `BlockReader: !Sync` |
| 逻辑 Series 合并 | 利用「单 Block 内 postings 顺序 == Label 字典序」，做 k 路**流式**归并，内存 `O(Blocks)` |
| Series 身份 | 完整 Label Set 比较；`SeriesId` 是查询期内单调计数器，哈希只作为候选键 |
| 重叠与冲突 | 默认报错；`OverlapPolicy` / `DuplicatePolicy` 显式配置，任何丢弃都计入统计 |
| 并发 | `BlockCatalog` / `BlockSet` 为 `Send + Sync`；每个查询自建迭代器，不共享可变状态 |

## 目录结构

```text
src/
├── lib.rs               # 导出面与契约
├── error.rs             # 错误分类
├── query.rs             # SelectRequest、SeriesSet/SampleIterator trait、取消
├── series.rs            # Labels、LogicalSeries
├── series_identity.rs   # SeriesId 与身份规则
├── sample.rs            # Sample / SampleValue（含 owned histogram）
├── block_handle.rs      # BlockParts 与共享句柄
├── catalog.rs           # 目录扫描、校验、刷新、Compaction 父子
├── block_selector.rs    # 时间范围选择
├── block_set.rs         # 多 Block 查询入口与配置
├── series_merge.rs      # 跨 Block 逻辑 Series 归并
├── chunk_merge.rs       # Chunk / Sample 有序合并
└── overlap.rs           # 重叠、Compaction 与冲突策略
```

## 用法

```rust,no_run
use tsdb_blockset::{BlockCatalog, BlockSet, LabelMatcher, SelectRequest, TimeRange};

let catalog = BlockCatalog::open("/var/lib/prometheus".as_ref())?;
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

完整示例见 `examples/basic_query.rs`，实现计划与风险分析见
`docs/implementation-plan.md`。

## 契约

1. Matcher 语义与 `tsdb-reader` 完全一致。
2. `TimeRange` 是底层实际读取的物理范围，本 crate 不解释 window / lookback / offset。
3. 相同完整 Label Set 在一次查询中只有一个逻辑 Series。
4. 同一逻辑 Series 的 Sample 按时间戳升序输出。
5. 输出保留完整 Labels、Histogram 类型（整数/浮点）与 Stale Marker。
6. 结果支持惰性消费、提前终止、取消与错误传播。
7. 公共 API 不出现 Arrow、DataFusion 或 promql-rs 类型。

## 测试

```sh
cargo test                      # 单元 + 集成测试
cargo test --release -- --nocapture
cargo bench                     # 吞吐与内存模型基准
```

测试夹具分两类：

- `tests/support` 里的 Block 写入器：直接构造 index v2 + XOR chunk + tombstones，
  用于多 Block、重叠、Compaction、边界等需要精确布局的场景；
- `tests/data/prom-block/`：由 Prometheus 自身写出、随 `tsdb-reader`（MIT）发布的
  真实 Block，包含整数直方图、浮点直方图、Stale Marker 与 Tombstone，用于验证
  类型与删除语义不被中间层破坏。

### 已知缺口

任务清单 §4.1 要求与 Prometheus Go TSDB `Querier` 做差分测试。当前环境未缓存
`prometheus/tsdb` 模块，引入需要拉取完整模块图（含对象存储 SDK），与「离线可
复现」目标冲突，暂以 Prometheus 实际写出的 Block + 其 ground truth 替代。
补齐方式：在 `fixtures/gen` 下增加 Go 参考实现生成 `reference.json`，Rust 侧
`tests/compatibility.rs` 读取比对。该缺口不影响本 crate 已声明的契约。

## License

MIT
