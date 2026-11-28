# 04. Phase 5 工程详设：内核偏差加固、Scope/Preset 隔离、协作工作流与 SDK/ACP 协议

> **Phase 5 定位**：清零已审计出的核心 crate 语义与安全债，打通多预设隔离架构，补齐 Goal / Team / Deliverables 智能体工作流，并开放 `sdk` 与 `acp` 两种工业级自动化协议入口。

---

## 模块一（Phase 5A）：现有 `dsh-rs` Crate 偏差精确修复方案

### 1. `dsh-sandbox` & `dsh-tool-shell` & `dsh-subprocess`：真实 OS 沙箱、审批挂起与事件持久化

**已核实问题点**：
1. [dsh-sandbox/src/lib.rs:142,180](file:///c:/TRAE/DeepSeek-Harness-Rust/dsh-rs/crates/dsh-sandbox/src/lib.rs#L142) 与 [:407](file:///c:/TRAE/DeepSeek-Harness-Rust/dsh-rs/crates/dsh-sandbox/src/lib.rs#L407)：`session_overrides` 与 `policy` 仅为进程内存 `HashMap`，重启会话丢失；未接入 `sandbox/mode`、`approval/policy`、`permission/preset` 持久化与恢复折叠。
2. [dsh-sandbox/src/lib.rs:426-441](file:///c:/TRAE/DeepSeek-Harness-Rust/dsh-rs/crates/dsh-sandbox/src/lib.rs#L426-L441)：`UserApprovalService::check_escalation` 在 `Ask` 模式直接返回 Err，未像原版那样触发可等待的异步审批请求流。
3. [dsh-sandbox/src/lib.rs:517](file:///c:/TRAE/DeepSeek-Harness-Rust/dsh-rs/crates/dsh-sandbox/src/lib.rs#L517)：`PermissionPresetsPlugin` 仅保存 raw JSON 配置，未暴露预设切换 API 与事件发布。
4. [dsh-tool-shell/src/lib.rs:450-484](file:///c:/TRAE/DeepSeek-Harness-Rust/dsh-rs/crates/dsh-tool-shell/src/lib.rs#L450-L484)：`maybe_wrap_bwrap` 仅当 Linux `PATH` 中恰好存在 `bwrap` 时包装子进程；在其余 Linux 环境、Windows、macOS 均未施行内核沙箱。

**工程改造方案（设计提案）**：
1. **持久状态折叠与审批瀑布流（`dsh-sandbox`）**：
   - 将 `sandbox/mode`、`approval/policy`、`approval/asked`、`approval/decided`、`permission/preset` 接入 `dsh-session` 强类型事件与 `dsh-session-projection` 折叠单元。
   - 修改 `UserApprovalService::check_escalation` 改为 `async`：当策略为 `ask` 时先发出 `"approval/asked"` 会话事件，再通过 `ctx.waterfall("approval/request", ApprovalRequest)` 挂起等待终端交互/Web RPC/SDK/ACP 响应（`allowed-once | always-allow-prefix | rejected | cancelled`），落盘 `"approval/decided"` 后放行或拒绝。
   - 在 `PermissionPresetsPlugin` 提供 `apply_preset(&self, session: &Session, preset: &str)`：同步校验并写入 `permission/preset` + 联动更新 `sandbox/mode` 与 `approval/policy`。
2. **跨平台 OS 级沙箱实现（新增 `crates/dsh-sandbox/src/os/{linux_landlock.rs, windows_acl.rs, macos_sbpl.rs}`）**：
   - **Linux (`landlock` crate)**：对齐 [native/system/docs/cli-contract.md](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/native/system/docs/cli-contract.md) 与 `--probe` 能力探测契约。在 `tokio::process::Command::pre_exec` 构建 Landlock ABI v1-v5 `Ruleset`（只读放行 `/` 系统库及策略允许路径，可写仅放行 `writable_roots`）；规则加载失败时返回原版约定退出码 **`125`** 并中止 `exec`，绝不静默降级运行。
   - **Windows (`windows-sys`)**：实现原版 `sandbox-windows-acl` + `win32-process` 对等能力：
     - 使用 `CreateRestrictedToken` 创建含 `WRITE_RESTRICTED` 标志的受限进程令牌 + `CreateProcessAsUserW`；
     - 对 `writable_roots` 通过 Windows ACL API 临时/显式赋予 Restricted Token 写权限（测试结束后清理）；
     - 所有沙箱/后台子进程强制绑定 `CreateJobObjectW`（设置 `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`），替换 `dsh-subprocess` 外部 `taskkill /T /F`，彻底防止孙进程脱离终端句柄逃逸。
   - **macOS**：动态生成最小 SBPL `(version 1) (deny default) ... (allow file-write* ...)` profile 并通过 `/usr/bin/sandbox-exec -f ...` 包装执行。

---

### 2. `dsh-agent-loop` & `dsh-compaction`：修复 System Head 生命周期与图片卸载 / `/compact`

**已核实问题点**：
1. [dsh-agent-loop/src/lib.rs:188-192,326](file:///c:/TRAE/DeepSeek-Harness-Rust/dsh-rs/crates/dsh-agent-loop/src/lib.rs#L188-L192)：`system_sent` 局部变量在 `run_turn` 进入时绑定一次。当单轮工具循环内触发上下文压缩（`surfaceOp: replace`）时，历史中的系统消息可能被阴影替换或摘要覆盖，后续 step 不会重新发送 system message；同时 [L328,354,503,837](file:///c:/TRAE/DeepSeek-Harness-Rust/dsh-rs/crates/dsh-agent-loop/src/lib.rs#L354) 直接查根 `self.ctx` 而非隔离后作用域。
2. [dsh-compaction/src/lib.rs:746-784](file:///c:/TRAE/DeepSeek-Harness-Rust/dsh-rs/crates/dsh-compaction/src/lib.rs#L746-L784)：`CompactionBasicPlugin` 使用自定义事件拼接摘要，缺乏 `compaction/summary` + `image/offload` + `/compact`。

**工程改造方案**：
1. **System Head / Request Header 动态判定（`dsh-agent-loop`）**：
   - 将 `system_sent` 改为由 `session.derive_messages()` 当前有效表层序列计算（检查表层首部是否仍存在与当前 `EpochHeader` 匹配的 `Message::System` + 工具声明摘要）；任何 `surfaceOp: replace` 若覆盖旧系统头，下一步自动重发新 `RequestHeader` + `SystemMessage`（标记 `starts_series = Some(true)`）。
   - 全量将 `self.ctx.get::<ToolsService>()` 与 `SystemPromptService` 查表切换至 Agent 自身持有的 `scoped_ctx`（结合 Phase 5B `dsh-scope` 层叠查找）。
2. **`dsh-compaction` 对齐增强**：
   - 将压缩汇总统一为规范事件 `compaction/summary`（携带 `surfaceOp: { type: "replace", startSeq, endSeq }` 与 `sourceEventSeqs` 区间数组）及前后配对 `compaction/start` / `compaction/end`。
   - **新增 `CompactionImageOffloadPlugin`**：监听 `request/error` / 重试链路；当响应错误码匹配 `IMAGE_OFFLOAD_REQUIRED`（如图片超上下文或非图像兼容路由）时，扫描会话当前可见表层最旧的 `ContentBlock::Image`，追加 `"image/offload"`（带 `surfaceOp: replace` 将图片置换为文本占位说明 `[image offloaded: <attachmentId>]`），并返回免费重试指令（不扣减常规重试上限）。
   - **新增 `CommandCompactPlugin`**：对齐 [command-compact/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/compaction/command-compact/src/index.ts)，注册无参数人类命令 `/compact`，返回压缩条数与节省约 token 数，并发锁忙或变更冲突返回 `ManualCompactionError` 对应友好提示。

---

### 3. `dsh-fs`：`read_image`、`str_replace_editor` 与 `FsObservationPolicyPlugin`

1. **`read_image`**：扩充 `ToolFsConfig` 与 [dsh-fs/src/tool_fs.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/dsh-rs/crates/dsh-fs/src/tool_fs.rs)，支持读取工作区 PNG/JPEG/WEBP/GIF 并经 `AttachmentStore::save_image` 校验 magic bytes 后以 `ContentBlock::Image` 返回模型。
2. **`tool-str-replace-editor`（`str_replace_editor`）**：对齐 [tool-str-replace-editor/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/fs/tool-str-replace-editor/src/index.ts)（支持 `view`、`create`、`str_replace`、`insert`、`undo_edit`，唯一匹配校验与 `<response clipped>` 超长截断标记）。
3. **`FsObservationPolicyPlugin`**：对齐 [fs-observation-policy/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/fs/fs-observation-policy/src/index.ts)，按 `(Session, targetKey)` 维护 `Present { version } | Absent` 观测表并在日志记录 `fs/observed` 事件；未观察过的路径执行 `edit`/`delete` 直接拦截并抛出 `FS_NOT_OBSERVED`，已观察存在文件执行 `write`/`edit` 自动附加原子 CAS 版本防并发覆盖（`FS_VERSION_CONFLICT`）。

---

### 4. `dsh-schedule`：完整工具名、RFC 5545 `RRULE`、时区与防递归对齐

**已核实问题**：当前 [dsh-schedule/src/lib.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/dsh-rs/crates/dsh-schedule/src/lib.rs) 注册 `schedule_delete/pause/resume` 且仅支持简化 UTC `CronExpr`。

**工程改造**：
1. 全面替换为上游 [tool-schedule/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/schedule/tool-schedule/src/index.ts) 4 个标准工具：
   - **`schedule_create`**：支持 7 种 rule 判别联合（`rrule` | `cron` | `every` (`>= MIN_EVERY_INTERVAL_SECONDS`) | `after` | `at` | `daily` | `weekly`）、IANA `timeZone`（使用 `chrono-tz` 解析并正确处理夏令时跳变）、`target` 三模式（`session` / `new_once` / `new` 附可选 `cwd` 与 `agentPreset`）。
   - **`schedule_edit`**：单一工具覆盖 `pause`/`resume`/`edit`/`delete` 操作并返回 `deleted` / `schedule_not_found` / `schedule_conflict` 联合输出。
   - **`schedule_list`** & **`schedule_view`**：支持分页（`limit`/`offset`/`shown`/`total`）与完整详情视图（含 `scheduledAtLocal` 与 `lastDelivery`）。
2. **权限与日志对齐**：若调用方会话 `delegationDepth > 0`（子代理），严格返回 `subagent_session` 错误码禁止子代理自我排班；任务变更/投递统一追加 `schedule/change` 事件。

---

### 5. `dsh-tool-shell` & `dsh-terminal`：Persistent Shell 与 6 个模型 `terminal_*` 工具

1. **6 个模型终端工具（`dsh-terminal` 内新增 `ToolTerminalPlugin`）**：
   - `terminal_open`（创建命名/默认 PTY，返回 `sessionId`）
   - `terminal_send`（发送输入支持同步等待标志或 `run_in_background`，自动匹配 `OSC 133;D;<exit>` 提示符完成标志，对接 [terminal-bash/src/index.ts:80-96](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/terminal/terminal-bash/src/index.ts#L80-L96) 注入的 `PROMPT_COMMAND` / `PWSH_PROMPT_SETUP`）
   - `terminal_read`（读取尾部行数或增量游标输出，剥离控制字符）
   - `terminal_list` / `terminal_close` / `terminal_signal`（`SIGINT`、`SIGTERM`、`SIGKILL`、Windows `CTRL_BREAK`）
   - 若部署允许访问用户在 Web/UI 创建的终端，补充只读工具 `user_terminal_list` 与 `user_terminal_read`。
2. **`tool-bash-persistent` / `tool-pwsh-persistent`**：对齐 [tool-bash-persistent/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/shell/tool-bash-persistent/src/index.ts)，在指定 PTY 内通过随机 UUID 起止包装标记执行单行命令并解析退出码，使工作目录（`cd`）与 Shell 变量（`export`）跨轮次保留；同时安装 Sandbox 模式切换围栏（存在活动 PTY 时拒绝切换 sandbox mode）。

---

## 模块二（Phase 5B）：`dsh-scope`、`dsh-session-projection` 与 `dsh-preset` 隔离架构

### 1. 新建 `crates/dsh-scope`（对齐 `@deepseek-ai/dsh-scope`）

对照 [core/scope/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/core/scope/src/index.ts) 与 `store.ts` 源码设计：
- **核心类型（设计提案）**：
  - `ScopeKey(u64)` 原子自增不透明身份键；
  - `ScopeRegistry`：维护 `scope_parents: HashMap<ScopeKey, ScopeKey>`（带环路检测 `link_scope_parent`）与 `ScopeParentBinding`（仅原绑定者持有的可移动 `rebind()` 句柄，满足空白会话重组合契约）；
  - `ScopedLayers<L>` / `NamedEntries<V>` / `AnonymousEntries<V>`：按作用域链 `[self, parent, grandparent, root]` 读取隔离注册表，写操作仅落当前层，支持层级遮蔽（Scoped shadowing）与 `ToolsService` 限制列表继承（`ToolLayer` + `restrictableNames`）。
- **事件过滤流向规则**：子作用域触发的事件沿父链**向上可见**（宿主监听器收到全部子代理事件），父链向下不越权（兄弟或无关子作用域隔离）。

### 2. 新建 `crates/dsh-session-projection`（对齐 `@deepseek-ai/dsh-session-projection`）

对照 [session-projection/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/session/session-projection/src/index.ts)：
- 将分散在 `dsh-context`（`todos`）、`dsh-api`（`sessionTitle`/`planMode`）、`dsh-sandbox` 的散落状态折叠收口到统一驱动引擎：
  ```rust
  // Proposed Rust API in crates/dsh-session-projection
  pub trait ProjectionDefinition: Send + Sync + 'static {
      type State: Clone + PartialEq + Serialize + DeserializeOwned + Send + Sync;
      fn key(&self) -> &'static str;
      fn state_version(&self) -> u32;
      fn summary(&self) -> bool { true } // 是否包含进 session/list 摘要
      fn init(&self, header: &SessionHeader, inherited_count: u64) -> Self::State;
      /// 纯同步转移函数：返回 Some(next_state) 触发视图对比与推送；返回 None 表示未变化零开销跳过
      fn apply(&self, state: &Self::State, event: &SessionEvent) -> Option<Self::State>;
      fn view(&self, state: &Self::State) -> Value;
  }
  ```
- 注册表 `SessionProjectionRegistry` 自动订阅 `session/event`、维护 `(session_id, key, state_version, as_of_seq, state)` 缓存并与 `dsh-storage` `SessionProjectionCacheService` 对接。

### 3. 新建 `crates/dsh-preset`（对齐 `agent-preset`、`agent-preset-registry`、`persona`）

- 支持 `bundles/web-app/presets/{standard, ptc, cordis, minimal}.patch.yml` 的延迟求值（`EntryGroup` 标记：`AgentPreset` 配置中的 `!!js` 子插件树不在宿主加载时立即启动，而是在 `selectPreset` 创建独立 `Scope` 时才在隔离作用域内激活）。
- 在 `Session` 上强类型化 `"agent-preset/selected"` 事件并同步写入 `SessionHeader.agent_preset`；会话 `resume` / `fork` 时自动按记录的 Preset 重建隔离作用域。

---

## 模块三（Phase 5C）：`dsh-goal`、`dsh-team`、`dsh-subagent` 补全与 `dsh-deliverables`

### 1. 新建 `crates/dsh-goal`（对齐 `goal`、`goal-round-driver`、`command-goal`、`tool-goal`）

- **`GoalService`（`ctx.goals`）**：基于 `SessionProjection` 从 `"goal/change"` 整值事件（Whole-value rule）实时折叠当前 `{ id, revision, objective, status: active|paused|complete, reason, updatedAt }`。任何变更必须带预期 `revision` 做乐观锁比较并交换（CAS）。
- **工具与命令**：
  - 工具：`create_goal`、`get_goal`、`update_goal`（状态转移：active ↔ paused / complete / canceled）。
  - 命令：`/goal <objective>`、`/goal pause`、`/goal resume`、`/goal clear`（兼容中英文触发别名）。
- **`GoalRoundDriver`（[goal-round-driver/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/goal/goal-round-driver/src/index.ts)）**：
  - 监听 `agent/turn-end`：仅当 `turnEnd.reason == Completed`（非中断/非错）且目标处于 `active` 且当前非子代理、无待处理用户输入时，预约一个带 `MessageSource::Goal { goal_id, revision, round }` 的自动续行消息；
  - 完整实现竞态围栏：若驱动入队期间用户在 inbox 插入更早消息或暂停目标，立即在 `agent/pre-step` 撤销竞态轮次标记（`stale`/`cancelled`），绝不覆盖用户意图。

### 2. 新建 `crates/dsh-team` + `dsh-subagent` 补全

- **`dsh-subagent` 补全 4 个工具**：
  - `wait_agent`（阻塞等待指定或全部子代理完成/超时返回结果，支持取消信号）；
  - `interrupt_agent`（中断运行中子代理回合并返回当前片段）；
  - `list_agents`（列出当前会话创建的活跃及休眠子代理名称、状态与深度）；
  - `list_subagent_models`（返回允许给子代理分派的 `(provider, model)` 白名单与限制策略）。
- **`dsh-team`（[agent-team/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/team/agent-team/src/index.ts) & [tool-agent-team/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/team/tool-agent-team/src/index.ts)）**：
  - 实现事件：`team/mode`、`team/task`、`team/member`、`team/message/sent`、`team/message/delivered`。
  - 共享任务板（带 `revision` CAS 与 `blockedBy` DAG 拓扑计算 `ready: bool` 及 `writeScopeWarnings` 多人编辑同路径冲突预警）。
  - 暴露 4 个工具：`team_task_create`、`team_task_get`、`team_task_list`、`team_task_update`（严格遵守“只靠 Lead 创建成员、任务就绪不自动启动代理、需显式 `send_message`”的共享工作区规范）。

### 3. 新建 `crates/dsh-deliverables`（对齐 `tool-present` 与 `workspace-changes`）

- **`present` 工具（[tool-present/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/deliverables/tool-present/src/index.ts)）**：
  - 强制检查调用方处于 open turn 且 `files.len()` 在 `1..=maxFiles`（默认 8，描述推荐 1–4），逐一 `lstat`+`stat` 验证确实是工作区内存在的常规文件（目录或失效符号链接报错 `FS_NOT_REGULAR_FILE` / `FS_NOT_FOUND`）；
  - 提交前记入 `pending` 表，在回合安全结尾写入 `"deliverables/presented"` 事件（含 `turn` 与规范路径）。
- **`WorkspaceChangesPlugin`（[workspace-changes/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/deliverables/workspace-changes/src/index.ts)）**：
  - 在 `turn/start` 与 `turn/end` 记录工作区 Git 索引/工作树基准与变更统计（新增/修改/删除文件清单与单文件 Diff 行数），写入 `"workspace/changes"` 会话事件并向 API 层提供 `session/diff` 查询接口。

---

## 模块四（Phase 5D）：自动化协议入口 `dsh-sdk` 与 `dsh-acp`

### 1. 新建 `crates/dsh-sdk`（对齐 `sdk/protocol` & `sdk/server`，`--profile sdk` / `sdk-minimal`）

- **传输层（`sdk-protocol`）**：基于 `tokio::io::{stdin, stdout}` 实现按 `\n` 分隔的双向 JSON-RPC 2.0 Transport：缺失方法返回 `-32601`，异常返回 `-32603`，忽略非法的空行，支持双向 `id` 关联的 `AbortSignal` 取消追踪，声明服务器名固定为 `"deepseek-harness-sdk-runtime"`。
- **完整 Client → Server 方法表**（严格对齐 [sdk/protocol/src/types.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/sdk/protocol/src/types.ts#L216-L225)）：
  - `initialize`（传入 `cwd`、`provider`、`model`、`reasoningEffort`、`maxTokens`、`approvalRequests: bool`、`capabilities.userQuestions: bool`）
  - `session/prompt`（支持 `SdkEncodedImageBlock` base64 经 `admit_encoded_images` 入库成 `AttachmentRef` + canonical `timeZone`）
  - `session/query`（对齐 `query-input.ts` / `query-content.ts` 自动识别 `/compact`、`/permission`、`/plan`、`/goal` 原生命令执行并返回 `CommandExecution` 或 `prompt` 入队回执，附完整结束通知 `session.query.completed`）
  - `session/resume`（按可选 `permissionMode` 恢复已有持久化会话）
  - `session/wait`（等待该 Session 及所有子代理派生会话完全静止空闲）
  - `session/working-directory/get` & `session/working-directory/set`
  - `shutdown`（优雅排空活跃后台与持久化队列）
- **双向 Server → Client 通知与反向请求**：
  - 通知：`session.event`、`session.status`（`idle`/`running`）、`session.query.completed`、`user-question.cancelled`、`subagent.started`、`subagent.finished`
  - 反向请求：`approval/request`（仅返回一次性 `{ outcome: 'allowed-once' | 'rejected' | 'cancelled' }`）与 `user-question/ask`（`SdkUserQuestionRequest` -> `SdkUserQuestionResult`）

### 2. 新建 `crates/dsh-acp`（对齐 `acp/acp`，`--profile acp`）

- 实现 Agent Client Protocol stdio NDJSON 服务端：
  - 生命周期：`initialize` -> `newSession` / `loadSession` -> `prompt` -> `cancel` -> `session/update`（流式增量推送文本/推理/ToolCall/ToolCallUpdate）-> `session/requestPermission`（映射 `dsh-sandbox` 的 `approval/request` 瀑布钩子）与模式切换（`ask`/`plan`/`bypass`）。

---

## Phase 5 验证与回归测试用例清单

1. **OS 沙箱探针集成测试**：在 `workspace-write` 模式运行 bash 命令尝试写入系统临时区外目录，验证 Linux (`landlock`) 返回 EACCES/EPERM、配置错误强制退出码 `125`；Windows 验证 `WRITE_RESTRICTED` 阻止写入且杀死主进程后孙进程在 JobObject 内全灭。
2. **`dsh-schedule` 协议回归**：针对 `rrule: "FREQ=WEEKLY;BYDAY=MO,WE;COUNT=3"` + `timeZone: "Asia/Shanghai"` + 跨夏令时 `"America/New_York"` 跑时间推演单测；验证 `delegationDepth = 1` 的子代理调用 `schedule_create` 返回 `code: "subagent_session"`。
3. **同轮压缩 System Head 验证**：模拟单 turn 内 3 次 tool call 在第 2 次触发自动/强制 `compaction/summary`（替换最早消息至 SystemMessage 位置），断言第 3 步发给 Mock LLM Adapter 的 `GenerateOptions.messages` 首部仍包含完整 System Prompt 且 `startsSeries == Some(true)`。
4. **SDK & ACP 黑盒互操作测试**：通过外部测试脚本经管道启动 `target/debug/dsh --profile sdk`，依次发送 `initialize`、`session/query`（包含 base64 PNG 图片与 `/goal`）、拦截反向 `approval/request` 授权后再调用 `session/wait` 与 `shutdown`，校验所有 JSON 字段名 100% 匹配 [sdk/protocol/src/types.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/sdk/protocol/src/types.ts)。
