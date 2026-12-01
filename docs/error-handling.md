# 错误处理

`tsdb-blockset` 的错误分三类，因为调用方的处理方式完全不同：数据问题、请求问题、
策略问题。三者都能从 `Error` 上判别，不需要字符串匹配。

```rust
match error {
    e if e.is_corruption() => quarantine_block(e),   // 数据坏了
    e if e.is_limit() => shed_load(e),               // 触发上限
    _ => return Err(e),                              // 其他
}
```

## 一、数据问题

| 变体 | 含义 | 建议 |
|---|---|---|
| `Error::Reader(tsdb_reader::Error)` | 非特定 Block 上下文的读取失败 | 记录并上抛 |
| `Error::Block { block, source }` | 某个具体 Block 读取失败，`block` 是 ULID | 隔离该 Block；配合 `BlockErrorPolicy::Collect` 可继续跑完查询 |

`Error::is_corruption()` 对这两类返回 `true`（当底层是 `Format`/`Checksum`/`Eof`/
`Decode`/`Corrupt` 时）。IO 错误、不支持的版本**不算** corruption——这类问题重试
可能成功，也可能需要升级依赖。

排查工具：`BlockHandle::open` 使用 `ReaderOptions { verify_crc: true }` 时会逐段校验
CRC32C；损坏会在打开阶段或首次读取时暴露。

## 二、请求问题

| 变体 | 触发条件 | 说明 |
|---|---|---|
| `Error::InvalidRequest(..)` | 正则非法、空标签名、`{""=""}` 与其他 matcher 混用、`start > end` | 在读取任何 Block 前返回 |
| `Error::InvalidLabels(..)` | Label Set 有重名标签、空名、或索引给出的顺序非法 | 保持 Set 身份唯一性的底线 |
| `Error::Config(..)` | 配置值自相矛盾 | 启动期问题 |

`SelectRequest::validate()` 会做同样的检查，可在进入查询前主动调用。

## 三、策略问题

这些错误不是"出错"，而是"按当前策略不允许"。

| 变体 | 触发条件 | 可选处置 |
|---|---|---|
| `Error::UnresolvedOverlap { first, second, min_time, max_time }` | 两个可查询 Block 时间重叠且无 Compaction 关系，`OverlapPolicy::Error`（默认） | 设 `OverlapPolicy::Warn` 继续查询，冲突可从 `BlockSet::conflicts()` 与 `QueryStats::overlapping_blocks` 观察 |
| `Error::DuplicateTimestamp { series, timestamp, first, second }` | 同一逻辑 Series 在同一时间戳上来自多个 Block，`DuplicatePolicy::Error`（默认） | 设 `KeepFirst` / `KeepLast`；丢弃数量记在 `QueryStats::duplicates_dropped` |
| `Error::TooManySeries { limit }` | 命中 Series 超过 `BlockSetOptions::max_series` | 收窄时间范围或 matcher，或提高上限 |
| `Error::TooManyQueries { limit }` | 存活 `MergedSeriesSet` 超过 `max_concurrent_queries` | 立即失败而非阻塞，避免死锁；回收旧查询后重试 |
| `Error::TooManyBlocks { found, limit }` | 目录内 Block 数超过 `CatalogOptions::max_blocks` | 加载期失败，不会映射任何文件 |
| `Error::Cancelled` | `Cancellation::cancel()` 被调用 | 正常终止路径，迭代器已释放资源 |

`Error::is_limit()` 对三个 `TooMany*` 返回 `true`，便于统一做限流降级。

## 不完整结果

只有一种情况会返回"看起来正常但不完整"的结果：显式设置
`BlockErrorPolicy::Collect`。此时：

- 打开失败的 Block 在 `BlockMatches::errors()`；
- 迭代期失败的 Block 在 `MergedSeriesSet::errors()`；
- `QueryStats::errors > 0`，`QueryStats::is_complete() == false`。

调用方**必须**检查其中任意一项。默认策略 `Fail` 不会出现这种情况。

## 取消

`Cancellation` 是 `Arc<AtomicBool>`，可在任意线程调用。迭代器在每次
`next()` / `next_sample()` 边界检查，因此取消最多延迟一个 Series 或一个 Sample；
随后 drop 迭代器即释放本次查询持有的 Block 引用与解码缓冲。
`Cancellation` 属于单个 `BlockSet`，取消一个查询不会影响其他查询。

## 资源生命周期

- `BlockCatalog` / `BlockSet` 持有 `Arc<BlockParts>`，即索引与 chunk 的 mmap；
- 正在运行的查询持有自己的 `Arc`，因此 `refresh()` 或删除目录不会让在跑查询读到
  半截数据；
- `MergedSeriesSet` 持有一个查询槽位（`QueryPermit`），drop 时释放，错误与取消
  路径同样释放；
- 迭代器不是 `Send`，不要跨线程移动；需要并行请在各自线程内 `select`。
