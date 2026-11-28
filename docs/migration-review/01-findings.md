# 01 复审发现

## 先处理的问题

优先级用于安排实施顺序。P1 表示可能导致用户数据损失、阻断上游客户端对接或妨碍发布验收。P2 表示生命周期、维护性或容量风险，需要在相应功能交付前解决。以下结论来自代码路径，运行时发生率待验证。

| 编号 | 级别 | 发现与影响 | 源码证据 |
| --- | --- | --- | --- |
| F01 | P1 | **SQLite flush 失败会丢弃待写批次。** 批次先从内存映射移除，再编码、占用租约及提交事务。中途返回错误时没有恢复该批次。阈值触发路径只记日志，随后显式 flush 在队列为空时可返回成功。`open` 还忽略其内部 flush 的错误。启用此后端时，应预期有持久化缺口，后续批次可能因序号不连续继续失败。 | [移除与提交](../../packages/session/session-persistence-sqlite/src/lib.rs#L350)、[阈值与读回](../../packages/session/session-persistence-sqlite/src/lib.rs#L534) |
| F02 | P1 | **一个 Session 的事件发布顺序与序号分配可能不一致。** `append` 在写锁内分配序号，释放锁后再同步 emit。若有并发调用，订阅者可能先收到较高序号。SQLite 批次按收到的顺序追加，投影也直接订阅事件。创建与并行冷恢复还存在先读再插入的窗口，可能产生同 ID 的不同对象或重复发布。 | [append](../../packages/core/session/src/session.rs#L56)、[create/resume](../../packages/core/session/src/store.rs#L69)、[投影订阅](../../packages/session/session-projection/src/lib.rs#L90) |
| F03 | P1 | **SDK 多模态及时间上下文会偏离上游。** Rust 的 `session/prompt` 和 `session/query` 共同使用文本解析器，非文本块被替换为占位文本，未读取 `timeZone`。上游在创建会话前校验显式时区，接纳图片为持久附件，并把时区记录到消息来源。只比最终文本或 JSON-RPC 成功状态会漏掉此偏差。 | [Rust 请求处理](../../packages/sdk/server/src/lib.rs#L596)、[块解析](../../packages/sdk/server/src/lib.rs#L947)、[上游处理](../../../deepseek-harness/packages/sdk/server/src/server.ts#L341)、[协议类型](../../../deepseek-harness/packages/sdk/protocol/src/types.ts#L72) |
| F04 | P1 | **上游 Web 文件上传路径不同。** 上游客户端使用 `/api/session/uploadFileBinary`，Rust 附件控制器注册 `/api/file-upload`。Rust 通用 POST 路由在未找到匹配 HTTP 处理器时按 JSON-RPC 解析，不能替代原版发出的二进制上传请求。现有附件服务和接收凭据流程可以复用。Rust 网关收集完整 `Bytes` 后再交给处理器，上传的内存行为也需单独验收。 | [上游路径](../../../deepseek-harness/packages/client/file-upload/src/protocol.ts#L2)、[Rust 控制器](../../packages/api/api/src/upload.rs#L25)、[网关分派](../../packages/host/webserver/src/lib.rs#L427) |
| F05 | P1 | **官方配置接入仍有具体名称缺口。** 上游 Base 声明 `@deepseek-ai/dsh-ptc-runtime-node`，内置 Rust 配置使用 `@deepseek-ai/dsh-ptc-runtime`。当前 registry 找不到对应名称时仅告警并跳过，可能留下缺失服务，或在后续依赖解析才失败。CLI 的 `--dump-config` 在挂载前直接退出，无法证明配置能组成可用服务。 | [上游 Base](../../../deepseek-harness/packages/bundle/base/cordis.patch.yml#L418)、[Rust 默认项](../../apps/cli/src/main.rs#L400)、[解析与跳过](../../packages/boot/app-boot/src/lib.rs#L40)、[dump 分支](../../apps/cli/src/main.rs#L1089) |
| F06 | P1 | **最低 Rust 版本尚未建立。** 根 manifest 写 1.85，离线 `cargo metadata --no-deps` 显示 66 个成员均未继承该字段。锁定版本的本机 registry manifest 声明 rquickjs 0.15.0 需要 1.87，mlua 0.12.3 与 zip 8.6.0 需要 1.88。1.88 仅是已看到的下限，完整锁文件和发布目标仍需验证。 | [workspace.package](../../Cargo.toml#L72)、[CLI manifest](../../apps/cli/Cargo.toml#L1)、[锁文件](../../Cargo.lock#L2724) |
| F07 | P2 | **Fiber 销毁与资源注册存在并发窗口。** `spawn_child`、`add_disposer` 先读状态，再在独立锁内登记。若销毁在两者之间取走列表，新增资源可能错过这一轮清理。检查实际监听器、后台任务和插件卸载路径，统一关闭与登记的顺序。 | [Fiber 实现](../../vendor/cordis/src/fiber.rs#L81) |
| F08 | P2 | **全局检索的热路径仍会扫描全库。** `search_sessions` 每次调用 `sync_corpus(None)`，该函数读取每个候选的完整日志，算指纹时还尝试序列化整个会话，再决定是否更新索引。重复查询的成本随会话历史增长。现阶段先测大小阶梯和打开次数，随后做增量索引。 | [指纹与同步](../../packages/session-query/session-query-sqlite/src/lib.rs#L256)、[查询调用点](../../packages/session-query/session-query-sqlite/src/lib.rs#L519) |
| F09 | P2 | **默认持久化声明与模块存在需要分开。** Rust 默认 Base 与 `sdk-minimal` 嵌入 JSONL。SQLite Session 插件已注册，但默认配置中的 SQLite KV 属于另一条链路。SQLite Session 实现已有独立测试源码，目前没有本轮端到端验收，不能据此切换用户默认后端。上游 Base 也声明 JSONL，因此默认用 JSONL 本身不是偏差。 | [Rust Base](../../apps/cli/src/main.rs#L135)、[Web KV](../../apps/cli/src/main.rs#L497)、[SQLite Session 注册](../../apps/cli/src/main.rs#L1213)、[上游 Base](../../../deepseek-harness/packages/bundle/base/cordis.patch.yml#L142) |
| F10 | P2 | **安全 Rust 和模块规模还未达到 skill 的目标。** 66 个入口文件中有 24 个声明 `forbid(unsafe_code)`，FFI 与环境变量写入仍有项目内 unsafe。169 个 Rust 文件共 76,000 物理行，其中 68 个超过 400 行。优先拆 CLI 装配、协议适配和存储职责，OS 调用集中审查。 | [CLI 环境](../../apps/cli/src/main.rs#L729)、[Win32 Job](../../packages/subprocess/subprocess/src/job.rs#L25)、[平台封装](../../packages/sandbox/sandbox/src/os.rs#L471) |

## 迁移成熟度与证据

| 范围 | 当前证据 | 缺下一层证据 |
| --- | --- | --- |
| CLI / Profile | 五个内嵌入口；源码中有配置解析测试和 Web 挂载/RPC 冒烟 | 五个入口用实际 `dsh` 进程运行，官方 patch 与启用插件图差分 |
| Session / 存储 | 版本迁移模块、JSONL/zstd、SQLite 帧、FTS5 和投影均有实现 | TS↔Rust 金样、人工故障/重启与双进程一致性 |
| SDK / ACP | stdio 服务及内存双工测试源码 | 未修改的上游客户端联通、EOF/取消/进程清理与协议时序 |
| Web / Host | 网关、认证连接、WS、Host 路由和部分冒烟源码 | 上游前端完整用户链路、传输边界与内存测试 |
| 扩展与桌面 | PTC、Luau、SSH、连接器、终端、Office、语音等已有库或注册入口 | 按目标 Profile 和实际消费者逐条确认能力；登记未接入或未验证项 |

审查开始时有 63 个已跟踪修改、137 个未跟踪文件。历史路线图以 31 个库 crate 的 Phase 4 提交为基线，其告警和测试数字不能用于给当前工作树背书。离线 Cargo metadata 解析成功仅表明工作区清单可读。搜到 115 个测试属性匹配行，属于源码统计，不是已通过用例数。未测覆盖率、原版对照输出、峰值 RSS、Clippy 或 PGO。

工作树的核心接口与现有路线图已有大量重叠。本轮抽查了启动、会话、持久化、检索和客户端边界，未声明完成 402 包逐项复核。上游未登记为有缺陷的地方保持待验证。
