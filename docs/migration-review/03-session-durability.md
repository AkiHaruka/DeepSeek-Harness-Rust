# 03 会话与持久化实施计划

**优先级 P1**。对应 F01、F02、F07、F08、F09。目标是同 ID 只发布一个活跃 Session，有序消费事件，写入失败可见且可恢复，用户能用原有 JSONL 历史继续工作。

首批修复覆盖同 ID 创建与恢复仲裁、Session 事件顺序、Fiber 注册与销毁的竞争、SQLite 批次失败和重试，以及 v0/v1 实体头部的导入。Windows workspace 跑通 119 个测试，其中包含 SQLite 写入故障后重开和 v0 样本导入后源文件比对。后续仍需完成 JSONL 队列限制和关闭语义、跨进程与全部历史格式的差分，以及检索增量化。

## D1 会话身份、事件顺序与生命周期

- 在 `dsh-session/src/store.rs` 为同 ID 的创建和恢复建立共同的仲裁。相同 ID 的冷恢复共享结果，冲突创建明确返回错误。外部 IO 在锁外执行，失败清理预约。
- 在 `dsh-session/src/session.rs` 统一事件序号和投递顺序。设计时保留同步分派语义与重入能力，避免持有会话数据写锁调用可重入监听器。投影、索引和持久化消费同一个有序来源。
- 在 `dsh-cordis/src/fiber.rs` 收拢关闭与登记的线性化点，释放内部锁后执行资源清理。验证同一资源至多清理一次、关闭后无残留任务和订阅。
- 验收用受控同步点覆盖双创建、双恢复、创建与恢复竞争、报告顺序与锁内序号竞争、并发注册与卸载。记录事件 ID、序号、对象身份、观察者次数和清理次数。

## D2 写入失败和恢复（已完成）

- **JSONL 有界队列与粘滞失败语义**（`dsh-session-persistence-jsonl`）：将无界通道改为基于容量上限 `DEFAULT_WRITE_QUEUE_CAPACITY = 1024`（及 `enqueue_wait` 背压窗）的有界写入队列；区分 `accepted_header`/`accepted_events`、`flushed_header`/`flushed_events`、保留队列与不可恢复缺口 `dropped_from_seq`。写失败会保留批次并维持每会话 `sticky_error`，空队列上的连续 `flush()` 与同实例 `open()` 均保持 fail-closed，直至恢复并完成重放；超出队列上限后标定不可恢复缺口并在安全截断前保持隔离。`JsonlPersistencePlugin` 在 `Context::dispose()` 时先卸载事件监听器再同步排空并汇合写线程（`shutdown_sync`），不再丢失退出前缓冲事件。

## D3 格式对照、显式启用和回滚（已完成）

- **TS ↔ Rust 黄金比对**（`dsh-session-format/tests/golden_ts_parity.rs`）：覆盖 `v0 -> v1 -> v2 -> v3 -> v4` 完整链条（含 `seedLength` + 空 `session/end-seed`、系统提示词迁移确定性 SHA-256 ID 与清除、PTC 来源重写、`SurfaceOp` 规范化及前向不透明 `SurfaceOp::Opaque`、`sourceEventSeqs` 区间编解码与重映射、`tool/result` 提升、未知可忽略与未知必需事件拒绝、`released-v0-real-shapes.jsonl` 非破坏性拒绝、plaintext 换行及 Zstd 截断尾帧恢复）。
- **跨进程租约、路由校验与显式 SQLite/回滚**：保持 JSONL 为五个默认 Profile 的写入后端；新增 `apps/cli/patches/sqlite-sessions.cordis.patch.yml` 作为显式 `--patch` 启用样本，并新增 `SqliteSessionPersistence::export_to_jsonl` 与 CLI `--export-sqlite-sessions` 导出入口，可将切换前后及分叉历史完整导回标准 V4 JSONL 并在默认后端无缝续写。`dsh-session-persistence-sqlite/tests/two_process_and_rollback.rs` 验证真实双进程 `FileLease` 互斥、进程强杀后锁接管、并发旧 JSONL 导入与复制 DB `SESSION_STORAGE_IDENTITY` / 缺失 DB `SESSION_STORAGE_MISSING` 快速失败。

## D4 检索从全量读取走向增量

已完成首轮增量索引落地：`SessionPersistence::list_snapshots` 为 JSONL（文件元数据 revision + 首帧头部缓存）与 SQLite 持久化提供轻量版本令牌，`SessionQueryEngine` 改为活会话基于 `(seq, time, instance)` 尾追加、冷会话基于 `revision` 跳过未变更历史并在持久索引重启后预加载状态。下一步补全 1,000 / 10,000 会话规模下的冷启动、峰值 RSS 阶梯测量及排序/游标跨实现差分。
