# 02 架构蓝图

## 1. 审计与基线

上游 DeepSeek Harness 本地提交 `4b399c39a6` 的 `packages/`、`apps/`、`vendor/` 范围有 7,416 个受跟踪的 TS 家族源码路径，包含测试、声明和工具。Rust 当前工作树有 65 个库 crate 与 1 个 CLI、169 个 Rust 文件、76,000 物理行，68 个文件超过 400 行。两种统计的范围与语言结构不同，不能用于计算迁移比例。可复现口径应记录目录、排除项、工作树快照及脚本版本。当前优先缺陷见[复审发现](01-findings.md)，暂无足够证据给上游登记潜在缺陷。

## 2. 目标 Rust 架构与模块映射

| 上游职责 | Rust 所在位置 | 下一步 |
| --- | --- | --- |
| `boot/app-boot`、`vendor/include`、`bundle/*/cordis.patch.yml` | `dsh-boot`、`dsh-cli` | Profile 来源、补丁编译、插件注册和入口生命周期分开。保留插件行来源与实际启停结果。 |
| `core/session`、`session-format-v*-to-v*`、Session 投影 | `dsh-session`、`dsh-session-format`、`dsh-session-projection` | Session 负责身份与有序事件，格式 crate 负责读写兼容，投影从同一有序记录派生。 |
| `session-persistence-jsonl`、`session-persistence-sqlite` | 同名 Rust crate | 明确已接收与已持久化边界，先稳定 JSONL，再独立启用 SQLite。 |
| `sdk/protocol`、`sdk/server`、`acp/acp` | `dsh-sdk`、`dsh-acp` | 类型化编解码与协议适配，重用会话、附件和时间上下文服务。 |
| `host/webserver`、`client/file-upload`、`api/session-controller` | `dsh-gateway`、`dsh-api`、`dsh-attachment` | Gateway 管传输与请求上下文，API 定义产品契约，附件服务管理收据和持久对象。 |
| `session-query-sqlite` | `dsh-session-query-sqlite` | 用可校验的进度标记更新派生索引，原始日志保持权威。 |

```mermaid
flowchart TD
    P[Profile 和插件注册] --> A[Headless SDK ACP Web]
    A --> S[Session 与 Agent]
    A --> T[附件与协议适配]
    S --> D[JSONL 或 SQLite]
    S --> Q[投影和检索]
    D --> Q
    S --> O[平台调用封装]
```

业务与协议 crate 逐步加 `forbid(unsafe_code)`。平台 crate 记录 FFI 所有权、对齐、句柄与线程安全约束。评审依赖的原生组件策略，尤其是 QuickJS、Luau、SQLite 和压缩库。400 行用作高频变更模块的重构信号。优先拆 `dsh-cli/src/main.rs` 的参数、Profile 数据、registry 和入口收尾，以及 SDK 的输入、服务、传输职责。保持既有公开接口和 Profile 名称，避免无消费者的通用抽象。

## 3. 调用侧接口

上游 `SdkServer.prompt` 的实际顺序为时区校验、定位 Agent、`durablePromptContent`、生成消息、`followup`。Rust 当前是先定位 Agent，再 `parse_sdk_blocks` 和 `followup`。建议让 SDK 的 prompt/query 共享类型化输入与附件接纳入口，传输层保留 JSON-RPC 错误映射，调用侧以如下顺序表达。下列符号是拟议接口。

```rust
let input = decode_prompt(params)?;
let zone = validate_prompt_zone(input.time_zone.as_deref())?;
let record = sessions.get_or_create(&input.session_id).await?;
let blocks = attachments.admit(input.content_blocks).await?;
let receipt = record.enqueue_user_message(blocks, zone)?;
```

`enqueue_user_message` 的返回时刻和取消语义按上游对照确定，独立标记持久化屏障。避免借协议对齐扩大已有的磁盘耐久承诺。

## 4. 测试与差分

采用固定脚本与随机种子生成输入，时间、ID、模型结果和外部依赖体现在 fixture。比较配置图、事件与消息、错误码、附件关系、协议帧时序、恢复后的序号及投影。只规范化明确无关的非确定字段。对 Session 格式、存储状态机、协议解码的变更路径，以 skill 的 95% 分支覆盖为目标，先测基线，记录工具限制和未覆盖分支。完整场景见[验证计划](05-verification-and-release.md)。

## 5. 基准与 PGO

沿用 `legacy_baseline`、`safe_rust`、`soa_simd`、`pgo_lto` 四阶段命名。项目主要是 I/O 和状态机，SoA/SIMD 先保留为待证明适用项。先测冷启动、空闲 RSS、固定模型回放、会话恢复和查询。确认原因后再考虑增量索引、减少深拷贝、延迟启动、工作线程和 PGO。详见[性能计划](05-verification-and-release.md)。

## 6. 实施顺序与待定决策

1. 保存可复现快照，建立工具链与最小进程基线。
2. 修会话身份、事件顺序、写入确认与出错恢复，同时定 JSONL 基准。
3. 以官方 Profile 和未修改的 SDK 客户端完成首条从启动到重启恢复的差分链路。
4. 根据目标选 ACP 或 Web，完成该入口的进程生命周期与消费端集成。
5. 先对 SQLite Session 灰度验证，再推进索引性能和可选扩展。发布前经过 WSL 实际部署验收。

实施前需要决定首发入口（建议 Headless + SDK）、是否需要原版 SQLite 双向读写（建议先明确 JSONL 可逆导入）、首发 OS 及分发方式。具体的上游 benchmark 构建和执行命令需结合选定应用确定。按照 migrate-to-rust 的 Stage 0，若后续从外部克隆新基线，应在编译或执行前把实际命令和目录交用户确认。
