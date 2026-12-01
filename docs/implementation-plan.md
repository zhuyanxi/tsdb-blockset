# tsdb-blockset 实施计划

> 状态：执行前分析。任务编号与 `tsdb-blockset-task-list.md` 一致。
> 依赖基线：`tsdb-reader = "=0.3.0"`（精确固定，非 caret 区间）。

## 0. 仓库现状

| 项目 | 现状 |
|---|---|
| 代码 | 无。仓库只有 `LICENSE`、`.gitignore`、`.gitattributes`、任务清单 |
| 提交历史 | 单个 `Initial commit`，分支 `main` |
| 工具链 | `rustc 1.99.1` / `cargo 1.99.1` |
| 依赖 | `tsdb-reader 0.3.0` 已在本地 cargo registry 缓存（含源码与 fixture），可离线构建 |

因此 B0..B7 全部是新建代码，不存在需要兼容的历史 API。兼容性压力全部来自
`tsdb-reader` 的既有语义，以及未来 `tsdb-promql` 的适配需求。

## 1. tsdb-reader 0.3.0 能力核对（前置依赖验收）

任务清单 §1.3 要求的能力逐条核对结果：

| 要求 | 0.3.0 提供 | 结论 |
|---|---|---|
| 打开 Block + 读 Metadata | `BlockReader::open` / `meta()` / `info()`；`meta::read_meta`、`meta::discover_blocks` | ✅ |
| 按 Matcher 查 Series | `IndexReader::postings_for_matchers(&[LabelMatcher]) -> BoxPostings`、`series_by_ref` | ✅ |
| 读 Chunk Metadata 与数据 | `SeriesRef.chunks: Vec<ChunkMeta>`、`BlockReader::chunk` / `chunk_reader` | ✅ |
| 按时间范围筛选 Chunk/Sample | `chunks::chunk_index_range`、`TimeRange::overlaps_chunk`、`SampleIterOptions.range` | ✅ |
| 应用 Tombstones，保留 Histogram / Stale | `Tombstones::is_deleted`、`SampleValue::{IntHistogram,FloatHistogram}`、`STALE_NAN_BITS` | ✅ |
| 惰性、可中止、可传播错误 | `Postings::next -> Result<Option<u64>>`、`SeriesIter: Iterator<Item=Result<..>>`、`sample_iter` | ✅ |
| `Send`/`Sync` 与生命周期明确 | `IndexReader: Send + Sync`、`ChunkReader: Send + Sync`、`BlockReader: Send`（文档声明非 `Sync`）、`into_parts()` 拆分为可共享部件 | ✅（见 A5） |

结论：**不需要在 `tsdb-blockset` 里重复实现任何 Block 内部解析**，也不需要在
`tsdb-reader` 补功能。唯一需要规避的是 `BlockReader` 的 `!Sync` 标注。

## 2. 关键假设

- **A1 依赖固定**：`Cargo.toml` 写 `tsdb-reader = "=0.3.0"`，并启用其默认特性
  （`mmap`、`crc`、`meta`、`regex`）。`meta` 是 Catalog 读 `meta.json` 的前提，
  `regex` 是 `=~`/`!~` matcher 的前提，`crc` 是损坏 Block 检测的前提。
- **A2 时间语义复用**：`TimeRange` **直接 re-export** `tsdb_reader::TimeRange`，
  不另定义类型。边界统一为 `[start, end)`；Chunk/Tombstone 的闭区间由 reader 的
  `overlaps_chunk` 负责转换，blockset 层不再做一次，避免两套边界规则漂移。
- **A3 Matcher 语义复用**：`LabelMatcher` / `MatchType` 同样 re-export，不包装。
  blockset 只做「分发到多个 Block」，不做 matcher 编译或求值。
- **A4 索引顺序假设（关键设计依据）**：Prometheus 的 series 记录按 Label Set
  字典序写入，series reference = `offset / 16`，而 postings 按 reference 升序，
  因此**单个 Block 内 postings 的遍历顺序 == Label Set 字典序**。
  这让 B4 可以用「k 路流式归并」实现逻辑 Series 合并，内存为
  `O(Blocks)` 而非 `O(Series)`。该假设不能盲信：归并时逐 Block 校验 Label 严格
  递增，违反则返回 corruption 错误，不静默产出乱序结果。
- **A5 不使用 `BlockReader` 作为共享句柄**：0.3.0 文档声明 `BlockReader` 不是
  `Sync`。`BlockReader::into_parts()` 拆出的 `IndexReader`/`ChunkReader`/
  `Tombstones` 都是 `Send + Sync`，因此 `BlockHandle` 持有
  `Arc<BlockParts>`（三个部件 + `BlockInfo`），B7 的并发共享建立在这上面，
  并附编译期断言测试。
- **A6 `SeriesId` 作用域**：一次查询内单调递增的计数器，只保证查询期内稳定。
  Series 身份由**完整 Label Set 比较**决定（归并时逐字节比较），哈希只作为
  `Labels::fingerprint()` 暴露给调用方做候选定位，绝不参与相等判断。
- **A7 测试夹具**：多 Block 场景需要可控的时间/标签/分块布局，而 `tsdb-reader`
  自带的 fixture 只有单个固定 Block。因此：
  1. 自研测试用 Block 写入器（index v2 + XOR chunk + 可选 tombstones），提供
     完整的多 Block 组合能力；
  2. 另复制 `tsdb-reader` 的 Prometheus 真实 Block（MIT，16 KB，含整数/浮点
     Histogram、Stale Marker、Tombstone）作为保真夹具，验证类型不丢失。

## 3. 逐项任务分析

### B0 公共查询契约

- **目标**：锁定对 `tsdb-promql` 暴露的最小接口，避免后期返工。
- **影响范围**：`lib.rs` 导出面、`error.rs`、`series.rs`、`query.rs`、README。
- **前置**：A2/A3/A6。
- **风险**：过早暴露内部结构（如把 `ChunkMeta` 放进公共 API）会让后续优化变成
  破坏性变更。对策：公共 API 只暴露 `Labels`/`SeriesId`/`SelectRequest`/
  `Sample`/`SampleValue`，Chunk 组织细节留在 `pub(crate)`。
- **兼容性**：`SeriesSet` / `SampleIterator` 以 trait 形式给出，具体类型实现它们；
  未来换执行引擎只替换实现。
- **验收**：不依赖 Arrow/DataFusion/PromQL 的示例程序。示例必须真正读到 Sample，
  因此随 B5（`SampleStream` 完成）落地，见 `examples/basic_query.rs`。

### B1 Block Catalog

- **目标**：目录扫描、元数据校验、共享句柄、可查询目录、容错、刷新、去重、
  Compaction 父子识别。
- **影响范围**：`catalog.rs`、`block_handle.rs`、`overlap.rs`（父子规则）。
- **风险**：
  1. `meta::discover_blocks` 遇到**任一** Block 的 `meta.json` 损坏就整体失败，
     不满足「报告被忽略 Block 的原因」。对策：自己遍历目录 + `read_meta`，
     逐 Block 记录 `IgnoredBlock { path, reason }`。
  2. 大量 Block 全量 `mmap` 会耗尽资源。实测 `tsdb-reader` 在 map 成功后立即关闭
     文件描述符，因此成本是虚拟地址空间、page cache 与每段一个 mapping
     （Linux 计入 `vm.max_map_count`），不是 fd。对策：`CatalogOptions::max_blocks`
     上限，超限返回明确错误；文档按实际情况描述资源模型。
  3. 同一 Block 重复登记。对策：以规范化路径 + ULID 双键去重。
- **兼容性**：`meta.json` 缺失 `ulid` 时沿用 reader 行为（取目录名）。

### B2 Block Selector

- **目标**：按 `[start, end)` 选 Block，边界不重不漏，大规模目录不线性扫描。
- **影响范围**：`block_selector.rs`。
- **风险**：相邻 Block（`prev.max == next.min`）被误选两次或漏选。对策：选择条件
  严格写成 `block.max_time > range.min_time && block.min_time < range.max_time`，
  并对「相邻」「恰好落在边界」「空区间」「逆序区间」建独立测试。
- **数据结构**：按 `min_time` 排序 + 前缀 `max_time` 最大值数组 + 两次二分，
  复杂度 `O(log n + k)`，`k` 为命中数。

### B3 多 Block Matcher Query

- **目标**：同一 matcher 分发到多个 Block，错误不静默，可提前终止。
- **影响范围**：`query.rs`（分发器）、`series_merge.rs`（游标）。
- **风险**：某 Block 读取失败时返回「看起来完整」的结果。对策：
  `BlockErrorPolicy::{FailFast, Collect}`，默认 `FailFast`；`Collect` 必须把错误
  放进 `QueryStats.errors` 且由调用方显式选择。
- **执行策略**：顺序 + 流式（每次只推进一个 reference）。并行不划算：定位
  series 只读 postings，真正的开销在 chunk 解码，而解码按 Series 串行流式输出。
  该结论写进文档，避免后续误以为漏了并行优化。

### B4 逻辑 Series 身份与合并

- **目标**：跨 Block 相同 Label Set 合并为一个逻辑 Series。
- **影响范围**：`series_identity.rs`、`series_merge.rs`。
- **风险**：
  1. 高基数下把所有 Series 物化到内存 → 用 A4 的流式归并规避；
  2. 哈希碰撞导致错误合并 → 身份用完整 Label 比较，哈希仅供调用方定位；
  3. `max_series` 上限触发时静默截断 → 返回 `Error::TooManySeries`。
- **兼容性**：输出 Label Set 必须完整、唯一、按规范顺序。

### B5 Chunk / Sample 合并与 Range Query

- **目标**：同一逻辑 Series 跨 Block 输出有序、惰性、类型无损的 Sample 流。
- **影响范围**：`chunk_merge.rs`。
- **风险**：
  1. 一次性加载整个范围 → 按 Chunk 解码，缓冲区复用，内存 = 最大 Chunk；
  2. Histogram 丢精度 → 复用 reader 的 `IntHistogramSample`（u64/i64），不做
     f64 转换；
  3. Stale Marker 被当成普通 NaN 过滤 → 原样保留 `Float(f64)` 并提供
     `Sample::is_stale()`；
  4. 重复实现 tombstone 语义 → 只调用 `Tombstones::is_deleted`。
- **边界**：Chunk 与查询区间部分相交时逐 Sample 过滤；Sample 时间戳 `== end`
  必须排除。

### B6 Overlap / Compaction / 一致性

- **目标**：重叠与冲突可观测、可配置、可测试。
- **影响范围**：`overlap.rs`、`catalog.rs`（有效集合）、`chunk_merge.rs`（重复时间戳）。
- **风险**：静默去重。对策：`OverlapPolicy::{Error, Warn}` +
  `DuplicatePolicy::{Error, KeepFirst, KeepLast}`，默认全部 `Error`；
  `Warn` 只降级为可观测告警，任何丢弃都记录在 `QueryStats`。
- **父子判定**：子 Block 的 `compaction.parents[].ulid`（或 `sources`）命中父
  ULID，**且**子 Block 时间范围完整覆盖父范围，才判定父被替代。仅 lineage
  命中但范围不覆盖时不替代，并记为冲突。

### B7 并发、资源与故障

- **目标**：`BlockSet` 可跨线程共享，查询状态互不污染，资源可控可观测。
- **影响范围**：`block_set.rs`、`query.rs`（取消、统计）、`block_handle.rs`。
- **风险**：共享可变迭代器状态 → 每个查询自建 `SeriesSet`/`SampleStream`；
  句柄只读共享。取消 → `Cancellation`（`Arc<AtomicBool>`），在 `next()` 边界检查。
- **验证**：并发查询结果一致性测试、取消后资源释放测试、重复查询 fd 稳定性测试
  （`/dev/fd` 计数，仅 macOS/Linux）。

## 4. 执行步骤（按依赖排序）

| 步骤 | 任务 | 交付 | 验证 |
|---|---|---|---|
| 1 | B0 | crate 骨架、`error`/`series`/`series_identity`/`query` 契约、README | `cargo test`、`cargo doc` |
| 2 | B1 | `block_handle`、`catalog`、`overlap`（父子规则）、测试 Block 写入器 | `tests/catalog.rs` |
| 3 | B2 | `block_selector` | `tests/block_selection.rs` |
| 4 | B3 | matcher 分发、`BlockSet` | `tests/matcher_query.rs` |
| 5 | B4 | `series_merge`（流式归并）、`LogicalSeries` | `tests/series_merge.rs` |
| 6 | B5 | `chunk_merge`、`SampleStream`、`examples/basic_query.rs`、Histogram/Stale 保真 | `tests/chunk_merge.rs` |
| 7 | B6 | 重叠策略、重复时间戳策略、Compaction 有效集合 | `tests/overlap.rs` |
| 8 | B7 | 并发、取消、资源上限、统计 | `tests/concurrency.rs` |
| 9 | 收尾 | benches、兼容性测试、全量验证 | `tests/compatibility.rs`、README |

每个步骤都：写实现 → 补单元测试/集成测试 → `cargo test` 全绿 → 只提交本步骤
变更 → 提交信息写明验证结果。

## 5. 已知残余风险

1. **Go 差分测试缺位**：任务清单 §4.1 要求以 Prometheus Go `Querier` 做差分。
   当前环境未缓存 `prometheus/tsdb`，引入需拉取完整模块图（含对象存储 SDK），
   与本轮「可离线复现」目标冲突。替代方案：以 Prometheus 实际写出的 Block
   （`tsdb-reader` 的 MIT fixture）+ 其自带 ground truth 作为参照，并对
   blockset 特有行为（跨 Block 归并、边界、重叠）用自研写入器构造确定性夹具。
   该项在 README 中列为待补。
2. **`BlockReader` 的 `!Sync` 标注**：若上游后续版本改成自动 `Sync`，A5 的设计
   仍然正确，只是多了一层 `Arc<BlockParts>`。
3. **A4 索引顺序假设**：若遇到非 Prometheus 写入器产出的乱序索引，会以
   corruption 错误暴露，而不是错误合并。

## 6. 执行结果

| 任务 | 交付 | 验证 |
|---|---|---|
| B0 | 契约 + 文档 | 21 单元 + 1 doctest |
| B1 | catalog / overlap / 测试写入器 | 26 单元 + 17 集成 |
| B2 | block_selector | 31 单元 + 7 集成 |
| B3 | block_set / BlockCursor / QueryStats | 33 单元 + 12 集成 |
| B4 | MergedSeriesSet | +10 集成 |
| B5 | SampleStream / 示例 | +14 集成 + 示例可运行 |
| B6 | 重叠策略与可观测性 | +8 集成 |
| B7 | 并发与资源上限 | +8 集成 |
| 收尾 | benches / 兼容性测试 / 错误处理文档 | 8 兼容性 + 3 基准 |

与计划的偏差：

1. **示例延后到 B5**：B0 的验收要求"惰性消费 Series/Samples"，而 Sample 流在 B5
   才存在，硬在 B3 交付只能给出读不到 Samples 的假示例。
2. **资源模型修正**：原计划假设每个 Block 占若干 fd；实测 reader 在 map 后关闭
   fd，成本改为地址空间 + mapping 数量。
3. **并发上限**：新增 `max_concurrent_queries`（非阻塞拒绝），原计划只有
   `max_blocks` / `max_series`。
4. **内存报告方式**：benchmark 内置计数分配器统计 Rust 堆，而不是只看 RSS——Block
   数据在 mmap 中，RSS 无法回答"归并是否物化了 Series"。

仍待补：Prometheus Go `Querier` 差分测试（见 README「已知缺口」）。
