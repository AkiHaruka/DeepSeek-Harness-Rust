# 06. Phase 7 工程详设：PTC 代码执行沙箱、Luau 动态插件 VM 与生态扩展引擎

> **Phase 7 定位**：攻克“模型编写代码多步调度工具（PTC）”与“运行时无重编译动态插件热加载”两大核心跨语言壁垒，并完整吸纳 Hooks、Git Worktree、Forge、Webhook 与外部办公连接器。

---

## 模块一（Phase 7A）：`ToolExecutor` 抽象与双轨 PTC 代码执行引擎

### 1. `dsh-tools` 引入 `ToolExecutor` 分离（对齐 [core/tools/src/executor.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/core/tools/src/executor.ts)）

- **现状差距**：当前 [dsh-agent-loop/src/lib.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/dsh-rs/crates/dsh-agent-loop/src/lib.rs) 直接写死遍历 `ToolCallBlock` 调 `ToolsService::execute_batch`。
- **改造结构（设计提案）**：
  ```rust
  #[async_trait]
  pub trait ToolExecutor: Send + Sync + 'static {
      fn describe(&self, visible_tools: &[Arc<dyn ToolDefinition>]) -> ToolModelInput;
      fn prompt_sections(&self) -> Vec<PromptSection>;
      async fn execute_batch(&self, input: ToolBatchInput) -> Result<ToolBatchResult, ToolBatchError>;
  }
  ```
  - **默认提供者 `NativeToolExecutor`**：暴露全部可见 ToolSchema，按现有 `is_concurrency_safe` 并发组调度。
  - **`PtcToolExecutor`（新建 `crates/dsh-tool-executor-ptc`）**：对照 [tool-executor-ptc/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/core/tool-executor-ptc/src/index.ts)，向 LLM `describe()` 时将除直接允许工具外的其余工具**全部折叠为单一 `run_code` 工具**，并在系统提示中注入从 `ToolsService` JSON Schema 自动生成的 TypeScript / JSDoc 调用签名文档。

### 2. 新建 `crates/dsh-ptc-runtime`（双轨沙箱设计，对齐 [ptc-runtime/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/ptc-runtime/ptc-runtime/src/index.ts)）

| 运行轨 | 引擎选型 | 适用场景 | 核心约束 |
|---|---|---|---|
| **Rail A（默认嵌入式）** | **`rquickjs`（QuickJS-ng）** | 零外部依赖的绝大多数 CLI / SDK / 桌面部署 | 纯 Rust 静态链接；内置 Async/Promise；支持内存上限 (`set_memory_limit`)、执行中断回调 (`set_interrupt_handler` 响应 `CancellationToken`)、以及跨 `run_code` 调用保活 (`retainsState`) |
| **Rail B（全兼容 TS Worker）** | **Node >= 20 / Deno 子进程 Worker** | 模型编写含复杂 TypeScript 类型注解或需 Node 兼容生态的高级脚本 | 通过 stdio NDJSON 与宿主双向 RPC；复用同一 `PtcDispatchBridge` 契约，可随时由配置 `ptc.backend = "auto" \| "quickjs" \| "node"` 切换 |

- **双向 Tool Callback 与嵌套审计日志**：
  - `run_code` 执行器内部暴露全局 `tools.<toolName>(args)`（返回 Promise）以及辅助并发控制；
  - 每次内部调用均经过宿主 `ToolsService` 完整管道（含 `FsObservationPolicy`、`SandboxPolicy`、`UserApproval` 与 `TimeoutPolicy`），实时按 [docs/persistence-catalog.md](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/docs/persistence-catalog.md) 写入 `"tool/ptc-dispatch-start"` 与 `"tool/ptc-dispatch"`（携带外层 `parentCallId`、子调用参数与截断输出），且受每分钟/单次执行最大子调用配额（`maxSubCalls`）及禁止再嵌套调 `run_code` 限制。

### 3. 新建 `crates/dsh-workflow-ptc`（对齐 `workflow`、`workflow-ptc`、`ralph`）

- 实现工作流编排与 `ralph` 持久化自驱动迭代循环（带显式最大轮数与终止条件检查），作为 `standard`/`ptc` Preset 的高级扩展能力。

---

## 模块二（Phase 7B）：Luau 动态插件热重载引擎（移植 `opencode-rune` 设计）

### 1. 设计背景：替代 JS `cordis-plugin-loader` / `hmr` / `script-realm`

在 Rust 编译型二进制内直接实现零重编译插件安装、第三方插件市场、自定义斜杠命令、自定义工具与热重载，严格采用 `opencode-rune` 验证通过的三件套：

1. **新建 `crates/dsh-plugin-spec`（对标 [opencode-plugin-spec/contract.json](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-plugin-spec/contract.json)）**：
   - 将 DeepSeek Harness 可被插件扩展的全部能力声明为一站式契约 JSON（`contract.json`）并生成代码：
     - **Contribution Kinds**：`ToolContribution`、`CommandContribution`、`HookContribution`、`SettingContribution`、`ConnectorContribution`、`ProviderPresetContribution`；
     - **Host Services**：`Tools`、`Session`、`Prompt`、`Http`、`Credentials`、`Process`、`Storage`、`Store`（只限经显式 `Capabilities` 权限声明的访问，默认最小权限沙箱）；
     - 同时生成 `dsh.d.luau`（供插件开发者 IDE/Selene 类型提示）与 Rust 严格解码器（未知可选键仅打单次警告并回退默认值，不崩主进程）。

2. **新建 `crates/dsh-plugin-runtime`（对标 [opencode-plugin-runtime](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-plugin-runtime/src/lib.rs) + [desktop/src/plugin_host/mod.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/apps/desktop/src/plugin_host/mod.rs)）**：
   - **VM 运行时**：采用 `mlua` 启用 **`luau` + `luau-jit`**，强制开启 `--!strict` 运行模式，内置每个插件独立内存配额与 CPU 指令计数中止保护。
   - **直接移植 4 个无隐式状态机（[machines.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-plugin-runtime/src/machines.rs)）**：
     - **`Life` 状态机**：`Discovered -> {Refused | AwaitingTrust | Disabled | Dormant | Loading} -> Running <-> Reloading / Errored`；
     - **`Trust` 状态机**：外部插件目录下所有脚本与 `plugin.toml` 计算规范化 **SHA-256 指纹** 持久化进 Phase 6 的 `plugin_trust` SQLite Tier-0 表；任意文件字节变化触发 `NeedTrust`，立刻 `Stop(script)` 挂起等待用户重新确认；
     - **`Hot` 热替换状态机（[hot.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-plugin-runtime/src/hot.rs)）**：监听开发目录/插件目录变更，后台线程防抖并预编译 `Prepared` bytecode 后无卡顿切换；若新版本编译/初始化失败，**保留当前健康 VM 继续服务**并将诊断信息推送插件控制台；
     - **`Dormant` 休眠**：内置/未触发插件不立即起 VM，仅从静态清单元数据注册工具或命令 Stub，首次真实调用才懒启动。
   - **跨 VM `Contracts`（[contracts.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-plugin-runtime/src/contracts.rs)）**：插件可通过 `Contracts:Provide(id, table)` 导出跨插件共享能力，函数成员代理路由回提供方 VM 执行；重载或注销时调用 `withdraw_owner(owner, kind, keep_vm)` 原子收回句柄。

3. **与 `dsh-boot` 生态对齐（`plugin-manager` / `plugin-market` / `config-editor`）**：
   - `dsh-boot` 补充 `ConfigEditorService`：安全读写 `$DSH_HOME/cordis.patch.yml` / 插件启停列表；
   - `dsh-api` 新增 `pluginManager/*`、`pluginMarket/*` 网关 RPC：同时管控 **内置 Rust 插件配置补丁启停** 与 **外部 Luau 插件包的下载/解压/SHA-256 信任确认/卸载/热重载**，保持与原版 Frontend UI Plugins 页面 100% 交互对应！

---

## 模块三（Phase 7C）：工程化高价值扩展（Hooks、Worktree、Forge、Webhook、Connectors）

### 1. 新建 `crates/dsh-hooks`（对齐 [hooks-claude-code/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/experimental/hooks-claude-code/src/index.ts) & `hooks-codex`）

- 拆分共享执行层 `hook-protocol` 与协议桥 `hooks-claude-code` / `hooks-codex`：
  - 支持读取配置化 `hooks.json`，支持 `${CLAUDE_PLUGIN_ROOT}` / `${CLAUDE_PROJECT_DIR}` 环境变量与模板替换；
  - 挂接 Cordis 事件拦截点：`session/created` (`SessionStart`)、`agent/pre-step` (`UserPromptSubmit`)、`tools/pre-execute` (`PreToolUse`)、`tools/post-execute` (`PostToolUse`)、`agent/turn-stopping` (`Stop`)、`subagent/started|finished`；
  - 超时管理（默认 `DEFAULT_HOOK_TIMEOUT_MS`）、标准输出 JSON Decision 合并与强制持久化审计事件 `"hook/invoked"` / `"hook/result"`（含截断后的 stderr 摘要）。

### 2. 新建 `crates/dsh-worktree`（对齐 [experimental/worktree/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/experimental/worktree/src/index.ts)）

- 在当前 Git 仓库内为会话管理隔离 Worktree 池（`worktrees/create` / `enter` / `exit` / `restore`），提供模型工具 `enter_worktree` / `exit_worktree`；
- 在受控沙箱边界内执行 Git CLI（固定 `GIT_NO_LAZY_FETCH` 等环境消毒）；
- 记录标准实验记录 `"worktree/created"` 与 `"worktree/entered"`；
- 支持会话归档时基于配置 `retainOnArchive: Volatile<bool>` 与 `git status --porcelain` 检查进行安全自动回收（脏工作区保留绝不误删未提交代码）。

### 3. 新建 `crates/dsh-forge`（对齐 [experimental/forge/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/experimental/forge/src/index.ts)）

- 定义统一代码托管抽象 `ForgeProvider`（内建支持 GitHub `gh` CLI 与 GitLab `glab` CLI）；
- 实现精确合批防抖状态机：分别维护 `brief`（摘要）Watcher 与 `snapshot`（详尽审查）Watcher，单个 Forge 每类轮询至多 1 个并发 in-flight 请求，错误指数退避与主动操作后期待窗口缩短轮询周期（`expectingUntil`）。
- 绑定会话与变更请求 `"forge-session/binding"` 与 `"forge/review-changed"` 事件。

### 4. 新建 `crates/dsh-webhook`（对齐 [experimental/webhook/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/experimental/webhook/src/index.ts)）

- 实现 `WebhookRuntime` 规则引擎：支持 GitHub HMAC-SHA256 签名验证入站请求，精确克隆冻结后投递给已注册规则，由规则自动归属 `WorkspaceRegistry` 并拉起自主执行会话，插件卸载前优雅中断并排空运行中回调。

### 5. 新建 `crates/dsh-connectors`（对齐 `connector/*`）

- 统一 `CliAccountService` 框架（凭证校验、外置 CLI 探测、域名 OAuth/Token 模板绑定）；
- 原生/Luau 混合实现生态连接器包：**`feishu`、`dingtalk`、`wecom`、`linear`、`notion`、`tencent-docs`、`tencent-meeting`**——只需注册官方/Luau 工具脚本 + 认证凭证域 + 内嵌 `SKILL.md` 说明即可即插即用。

---

## Phase 7 验收测试用例清单

1. **PTC `run_code` 并发调度验证**：在 `ptc` Preset 下让模型通过 1 次 `run_code` 调用同时调用 3 次 `tools.read(...)` 与 1 次 `tools.grep(...)` 后做数据聚合，验证 Session 日志有序记录 1 条外层 `tool/call(run_code)` + 4 对 `tool/ptc-dispatch-start`/`tool/ptc-dispatch`；触发 `CancellationToken` 时 QuickJS / Node Worker 100ms 内中断退场。
2. **Luau 热重载与 SHA-256 信任门禁测试**：安装一个贡献 `hello_tool` 与 `/hello` 的 Luau 测试插件，修改脚本代码触发热替换后立即调用 `hello_tool` 返回新文本；篡改未信任目录脚本字节后确认 `Trust` 状态机立刻拒停并要求人工重新批准。
3. **Claude Code Hook 阻断测试**：挂载测试 `hooks.json` 在 `PreToolUse` 对 `bash` 工具匹配 `rm -rf` 返回 `{ decision: "block" }`，确认工具被拒执行且日志完整记录 `hook/invoked` 与 `hook/result`。
4. **Git Worktree 隔离与归档清理测试**：调用 `enter_worktree` 修改文件并在新路径运行工具；归档会话时在“工作区干净”与“存在未跟踪脏文件”两种场景下分别验证自动清理与安全保留行为。
