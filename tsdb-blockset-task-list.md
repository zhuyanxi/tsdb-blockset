# tsdb-blockset 开发任务清单

> **目标**：在现有 `tsdb-reader` 之上，实现多个不可变 Prometheus TSDB Block 的统一管理与查询。`tsdb-blockset` 提供跨 Block 的数据访问能力，但不实现 PromQL 语义，也不依赖 Arrow、DataFusion 或具体查询引擎。
>
> **开发顺序**：先完成并验收 `tsdb-blockset`，再启动 `tsdb-promql`。本文档只列出 `tsdb-blockset` 的工作。

## 1. 职责边界

### 1.1 tsdb-blockset 负责

- 发现、登记、选择和管理多个 TSDB Block。
- 将查询请求分发到时间范围相关的 Block。
- 在多个 Block 中执行相同的 Label Matcher。
- 将不同 Block 中具有相同完整 Label Set 的 Series 识别为同一个逻辑 Series。
- 将多个 Block 的 Chunk / Sample 组织成有序、可流式消费的结果。
- 明确处理 Compaction 父子 Block、时间范围重叠、损坏 Block 和重复数据等情况。
- 为上层查询引擎提供稳定、与执行引擎无关的查询接口。

### 1.2 tsdb-blockset 不负责

- 解析单个 Block 的 Index、Postings、Chunk 编码和 Tombstones；这些属于 `tsdb-reader`。
- 实现 PromQL Parser、AST、Lookback Delta、Staleness 语义、Rate、Increase 或 Aggregation。
- 依赖 `promql-rs`、DataFusion 或 Arrow。
- 写入、Compaction 或修改 Prometheus Block。
- 提供 Prometheus HTTP API。

### 1.3 前置依赖

开始本项目之前，确认 `tsdb-reader` 已具备并稳定提供以下能力：

- 打开单个 Block 并读取 Block Metadata。
- 按 Label Matcher 查询 Series。
- 读取 Series 的 Chunk Metadata 和 Chunk 数据。
- 按时间范围筛选 Chunk / Sample。
- 正确应用 Tombstones，并保留 Histogram 与 Stale Marker 数据。
- 提供惰性、可中止、可传播错误的迭代接口。
- 明确 Reader、Iterator 的 `Send` / `Sync` 能力和生命周期约束。

若这些能力尚未完成，应先在 `tsdb-reader` 中补齐，不要在 `tsdb-blockset` 重复实现。

---

## 2. 目标 Crate 结构

以下为建议结构，可按现有代码风格调整，不要求一次性照搬：

```text
tsdb-blockset/
├── Cargo.toml
├── src/
│   ├── lib.rs
│   ├── catalog.rs          # Block 发现、登记与生命周期
│   ├── block_set.rs        # 多 Block 查询入口
│   ├── block_selector.rs   # 时间范围 Block 选择
│   ├── block_handle.rs     # BlockReader 的共享句柄
│   ├── series.rs           # 逻辑 Series 类型与查询结果
│   ├── series_identity.rs  # 逻辑 Series 身份
│   ├── series_merge.rs     # 跨 Block Series 组织与合并
│   ├── chunk_merge.rs      # Chunk / Sample 有序合并
│   ├── overlap.rs          # 重叠与冲突策略
│   ├── query.rs            # 查询请求与迭代器
│   └── error.rs
├── tests/
│   ├── catalog.rs
│   ├── block_selection.rs
│   ├── matcher_query.rs
│   ├── series_merge.rs
│   ├── chunk_merge.rs
│   ├── overlap.rs
│   └── compatibility.rs
└── benches/
    ├── catalog.rs
    ├── multi_block_select.rs
    └── series_merge.rs
```

---

## 3. 开发任务

### B0. 定义公共查询契约

**目标**：先定义 `tsdb-blockset` 对上层暴露的最小、稳定接口，避免后续 `tsdb-promql` 开发时反复调整。

- [ ] 定义 `BlockSet`、`BlockCatalog`、`BlockHandle` 的职责与生命周期。
- [ ] 定义 `SelectRequest`，至少包含 `LabelMatcher` 集合和物理 `TimeRange`。
- [ ] 定义查询结果接口，例如 `SeriesSet` / `SeriesIterator`，支持惰性读取与错误传播。
- [ ] 定义逻辑 Series 的数据契约：完整 Labels、查询范围内的有序 Samples，以及查询期内稳定的逻辑 ID。
- [ ] 明确 Iterator 是否为 `Send`、是否允许跨线程移动，以及查询取消时如何释放资源。
- [ ] 明确时间范围的边界约定，例如统一采用 `[start, end)`，并与 `tsdb-reader` 的约定保持一致。
- [ ] 编写 API 设计文档和最小调用示例。

**验收标准**：一个不依赖 DataFusion、Arrow 或 PromQL 的示例程序，可以通过公共 API 对多个 Block 发起 Matcher + TimeRange 查询，并惰性消费 Series/Samples。

### B1. Block Catalog

**目标**：管理一个 TSDB 数据目录中的有效 Block。

- [ ] 扫描指定目录并发现 Block。
- [ ] 读取并校验各 Block 的 Metadata。
- [ ] 为每个 Block 建立稳定的目录内标识和共享句柄。
- [ ] 按时间范围和必要的元数据建立可查询目录。
- [ ] 定义遇到无效目录、损坏 Metadata、缺失文件时的错误与容错策略。
- [ ] 定义目录初次加载、显式刷新和资源释放行为。
- [ ] 防止同一 Block 被重复登记。
- [ ] 评估并实现 Compaction Parent / Child 关系识别，明确哪些父 Block 已被有效子 Block 替代。

**验收标准**：给定混合包含有效、无效及 Compaction 父子关系的 Block 目录，Catalog 能确定性地返回当前可查询 Block 集合，并报告被忽略 Block 的原因。

### B2. Block Selector

**目标**：按查询时间范围选择可能包含目标数据的 Block。

- [ ] 实现基于 Block `min_time` / `max_time` 的选择。
- [ ] 明确 Block 时间区间与查询区间的开闭边界规则。
- [ ] 处理相邻 Block 的边界，不遗漏边界样本，也不无故重复选择。
- [ ] 支持查询范围跨越多个 Block。
- [ ] 为空范围、非法范围和超出数据目录范围的查询定义行为。
- [ ] 为大量 Block 的目录选择适当的数据结构，避免每次查询都线性扫描全部 Block（如排序索引或区间索引）。

**验收标准**：对边界、相邻、跨越多个 Block、空范围和大规模 Block 目录建立测试；选择结果与约定的时间区间语义一致。

### B3. Multi-Block Matcher Query

**目标**：将同一组 Label Matcher 分发到所有相关 Block，并返回跨 Block 的匹配结果。

- [ ] 将 `tsdb-reader` 的 Matcher 类型作为底层查询契约，不重新定义一套不兼容语义。
- [ ] 对选中的 Block 执行 Matcher 查询。
- [ ] 明确多个 Block 查询的顺序执行与并行执行策略。
- [ ] 支持部分 Block 读取失败时的错误策略；默认不得静默丢弃错误并返回看似完整的结果。
- [ ] 支持查询提前终止，并释放未消费的迭代器和资源。
- [ ] 评估 Label Set / Series 元数据缓存，避免引入无界缓存。

**验收标准**：同一 Matcher 在多个 Block 中的结果正确；不存在因某个 Block 查询失败而静默漏数据的情况；可以提前终止迭代。

### B4. Logical Series Identity 与 Series Merge

**目标**：将不同 Block 中具有相同完整 Label Set 的 Series 识别为同一个逻辑 Series。

- [ ] 定义 `SeriesId` 的作用域：建议至少保证在一次查询执行期间稳定，不要求成为永久、跨数据库的全局 ID。
- [ ] 基于完整、规范化的 Label Set 识别逻辑 Series。
- [ ] 哈希只能用于候选定位；必须通过完整 Label Set 比较处理哈希碰撞。
- [ ] 不得使用 Block 内部 Series Reference 作为跨 Block 的逻辑 ID。
- [ ] 定义 Label 的排序和规范化规则，保证相同 Label Set 得到相同身份。
- [ ] 设计高基数条件下的合并算法，避免无意中把所有 Series 和全部 Samples 无界地物化到内存。
- [ ] 评估可流式合并、排序归并、分区处理或有界外部存储等实现路径，并用基准测试选择方案。
- [ ] 保证每个逻辑 Series 的输出 Label Set 完整且唯一。

**验收标准**：同一 Label Set 在多个 Block 中出现时只形成一个逻辑 Series；不同 Label Set 不会因 ID 哈希碰撞而错误合并；大规模数据下内存使用有明确上界或可解释的增长模型。

### B5. Chunk / Sample Merge 与 Range Query

**目标**：把同一逻辑 Series 分布在多个 Block 中的数据组织为有序、可流式读取的序列。

- [ ] 根据查询时间范围裁剪不相关的 Block 和 Chunk。
- [ ] 按时间顺序读取多个 Block 的 Chunk / Sample。
- [ ] 保留原始 Sample 时间戳和值，不在该层执行 PromQL 函数。
- [ ] 正确保留 Integer Histogram、Float Histogram 和 Stale Marker。
- [ ] 确保 Tombstones 已由底层 Reader 正确应用，不重复实现删除语义。
- [ ] 处理 Chunk 时间范围与查询范围相交但只部分落入查询范围的情况。
- [ ] 明确 Chunk 边界、Sample 边界和查询时间边界的行为。
- [ ] 提供惰性 Sample Stream / Iterator，并支持错误传播、提前终止和资源释放。
- [ ] 不将完整查询范围内的所有 Samples 一次性加载到内存。

**验收标准**：跨多个 Block 的同一逻辑 Series 输出时间有序、数据完整、类型不丢失；读取行为符合查询时间范围；内存使用与批次/迭代器设计相符。

### B6. Overlap、Compaction 与一致性策略

**目标**：对 Block 时间重叠和数据冲突建立明确、可测试的处理规则。

- [ ] 区分正常 Compaction 父子 Block 共存与真正的数据时间范围重叠。
- [ ] 优先使用 Block Metadata 中的 Compaction Parent 信息识别被替代的父 Block。
- [ ] 定义有效 Block 集合的计算规则，避免同一数据因父子 Block 同时读取而重复输出。
- [ ] 对不能判定为父子替代关系的重叠 Block，定义明确策略：报错、告警或按显式配置处理。
- [ ] 不得在没有明确规则的情况下静默去重或丢弃重复 Samples。
- [ ] 对相同时间戳但值不同、相同值重复、Histogram 重叠等情况建立测试。
- [ ] 将冲突策略暴露为明确配置或错误类型，而不是隐含在迭代器内部。

**验收标准**：父子 Block、部分重叠 Block、重复时间戳和冲突数据均有确定行为；任何数据忽略或冲突处理都可观测、可测试。

### B7. 并发、资源与故障处理

**目标**：使 BlockSet 能被多个查询安全共享，同时保持查询状态隔离。

- [ ] 明确 `BlockCatalog` / `BlockSet` 的 `Send`、`Sync` 保证。
- [ ] 每个查询拥有独立的 Selector、Series Iterator 和合并状态。
- [ ] 共享只读 BlockReader 时不共享可变 Iterator 状态。
- [ ] 为并发查询设置必要的资源限制，避免同时打开过多文件或创建过多解码任务。
- [ ] 定义查询取消、读取错误和 Block 文件在运行期间发生变化时的行为。
- [ ] 统计打开 Block 数量、选择 Block 数量、匹配 Series 数量、读取 Chunk 数量、错误数和查询耗时等基础指标（如项目需要）。
- [ ] 验证重复打开/关闭查询不会泄漏文件描述符、mmap 或其他资源。

**验收标准**：多个并发查询互不污染结果；取消和失败路径能释放资源；并发度及资源使用有明确控制。

---

## 4. 测试与 Benchmark

### 4.1 正确性测试

- [ ] 使用 Prometheus Go TSDB 的只读 Querier 作为参考实现，构造相同 Block 集合、Matcher 和时间范围进行差分测试。
- [ ] 测试单 Block、多 Block、相邻 Block、跨 Block 和重叠 Block。
- [ ] 测试同一 Label Set 在多个 Block 中持续存在、消失后重新出现等情况。
- [ ] 测试 Float、Integer Histogram、FloatHistogram 和 Stale Marker。
- [ ] 测试 Tombstones、Compaction Parent / Child 和损坏 Block。
- [ ] 对输出的 Labels、Series 分组、时间戳、Sample 类型和值进行比较。
- [ ] 对边界时间和重复时间戳建立独立测试。

### 4.2 性能测试

- [ ] 测量 Catalog 初始化时间和内存。
- [ ] 测量不同 Block 数量下的 Block Selection 延迟。
- [ ] 测量 Matcher 查询吞吐量和匹配 Series 数量。
- [ ] 测量 Series Merge / Chunk Merge 的吞吐量。
- [ ] 测量全范围顺序读取吞吐量。
- [ ] 测量并发查询下的 RSS、匿名内存、文件映射内存和文件描述符数量。
- [ ] 测试高基数、大量 Block 和长时间范围，不只使用小型 Fixture。

### 4.3 推荐测试矩阵

| 维度 | 建议覆盖 |
|---|---|
| Block 数量 | 1、数十、数百、数千（按实际规模调整） |
| Series 数量 | 低基数、中高基数、千万级压力场景（按硬件调整） |
| 时间范围 | 单 Block、跨 2 个 Block、跨多个 Block、全历史 |
| 数据类型 | Float、Integer Histogram、FloatHistogram、Stale Marker |
| Block 状态 | 正常、Compaction 父子共存、损坏、时间重叠 |
| 查询条件 | 无 Matcher、精确匹配、负向匹配、正则匹配、多 Matcher |
| 并发 | 单查询、多查询、取消查询、部分查询失败 |

---

## 5. 最终公共 API 契约（供 tsdb-promql 后续适配）

`tsdb-blockset` 不应依赖 PromQL 或 DataFusion，但其公共 API 应满足未来适配需求。

建议的概念接口如下，具体 Rust 类型与生命周期以实现评审为准：

```rust
pub struct SelectRequest {
    pub matchers: Vec<LabelMatcher>,
    pub time_range: TimeRange,
}

pub struct LogicalSeries {
    pub id: SeriesId,       // 查询期内稳定
    pub labels: Labels,     // 完整 Label Set
    // Samples 通过惰性 Stream / Iterator 提供
}

pub trait SeriesSet {
    fn next(&mut self) -> Result<Option<LogicalSeries>>;
}
```

契约要求：

1. Matcher 语义与 `tsdb-reader` 保持一致。
2. `TimeRange` 表示底层实际需要读取的物理时间范围；BlockSet 不解释 PromQL 窗口、Lookback 或 Offset。
3. 相同完整 Label Set 在一次查询中具有稳定的逻辑身份。
4. 同一逻辑 Series 的 Samples 按时间顺序输出。
5. 输出保留完整 Labels、Histogram 类型和 Stale Marker。
6. 查询结果支持惰性消费、提前终止和错误传播。
7. 公共 API 不暴露 Arrow、DataFusion 或 `promql-rs` 类型。

---

## 6. 完成定义（Definition of Done）

- [ ] Catalog 能可靠发现、校验和管理有效 Block。
- [ ] Block Selector 能正确处理时间区间边界。
- [ ] Matcher 能跨多个 Block 执行。
- [ ] 相同 Label Set 能正确归并为逻辑 Series。
- [ ] Chunk / Sample 能按时间顺序流式输出。
- [ ] Tombstones、Histogram 和 Stale Marker 语义得到保留。
- [ ] Compaction 父子关系和重叠 Block 有确定策略。
- [ ] 并发查询、取消和错误路径经过测试。
- [ ] 与 Prometheus Go TSDB Querier 的差分测试通过。
- [ ] 有覆盖目标数据规模的 Benchmark 和内存报告。
- [ ] 公共 API 不依赖 PromQL、Arrow 或 DataFusion。
- [ ] 有 README、API 文档、错误处理说明和可运行示例。

**只有达到上述完成定义后，才进入 `tsdb-promql` 阶段。**
