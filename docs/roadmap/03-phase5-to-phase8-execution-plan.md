# 03. Phase 5 – Phase 8 总体迭代计划、依赖拓扑图与交付门禁

> 本文件作为全阶段总纲与调度索引；每个 Phase 的 Crate 列表、精准数据结构/Trait/SQL DDL、修改源码锚点及单测用例均已拆解至独立专题文档 [04](./04-phase5-core-hardening-and-protocols.md) – [07](./07-phase8-bff-and-native-clients.md)。

---

## 一、Phase 5 – Phase 8 核心依赖拓扑（DAG）

```mermaid
flowchart TD
    P4["Phase 1-4 基座 (31 crates, ad6d7755)"] --> P5A["Phase 5A: 现有 Crate 偏差加固与 OS 沙箱"]
    P4 --> P5B["Phase 5B: dsh-scope / dsh-preset / SessionProjection"]
    P5A --> P5C["Phase 5C: Goal / Team / Subagent-Ctrl / Deliverables"]
    P5B --> P5C
    P5B --> P5D["Phase 5D: SDK (stdio JSON-RPC) & ACP 协议入口"]
    P5C --> P5D

    P5B --> P6A["Phase 6A: v0..v4 迁移链 & SQLite 存储/FTS5 检索"]
    P5A --> P6B["Phase 6B: llm-pi-ai / deepseek-auth / Wire 扩展"]
    P5B --> P6B
    P6A --> P6C["Phase 6C: otlp-lite 遥测 / Context 补全 / dsh-ssh"]
    P5A --> P6C

    P5B --> P7A["Phase 7A: ToolExecutor 分离 & PTC (rquickjs / Node Worker)"]
    P5B --> P7B["Phase 7B: dsh-plugin-spec (contract.json) + Luau 热加载"]
    P5A --> P7C["Phase 7C: Hooks / Worktree / Forge / Webhook / Connectors"]
    P7B --> P7C

    P6A --> P8A["Phase 8A: Web BFF 100% 兼容 (direct apps/web/dist)"]
    P6C --> P8A
    P7B --> P8A
    P8A --> P8B["Phase 8B: CEF Browser-Pane / Vello Office / Ghostty-VT / UI"]
    P8B --> P8C["Phase 8C: 可选纯 Rust Desktop & WebGPU WASM 演进"]
```

---

## 二、阶段拆分与 Crate 增改总表

### Phase 5：内核加固、多预设隔离与自动化协议（详情见 [04-phase5-core-hardening-and-protocols.md](./04-phase5-core-hardening-and-protocols.md)）
- **核心目标**：清零已审计出的安全与协议偏差，使 `dsh-rs` 在无浏览器下成为 100% 对等 `deepseek-harness` 的 CLI/SDK/ACP 智能体引擎。
- **修改现有 Crate**：`dsh-cordis`、`dsh-session`、`dsh-agent`、`dsh-agent-loop`、`dsh-tools`、`dsh-system-prompt`、`dsh-sandbox`、`dsh-subprocess`、`dsh-tool-shell`、`dsh-terminal`、`dsh-fs`、`dsh-compaction`、`dsh-schedule`、`dsh-subagent`、`dsh-boot`、`apps/dsh-cli`。
- **新建 Crate**：
  - `crates/dsh-scope`（作用域身份与 `ScopeParentBinding` 层叠视图）
  - `crates/dsh-session-projection`（同步状态折叠单元注册表）
  - `crates/dsh-preset`（`agent-preset`、`agent-preset-registry`、`persona`、`standard`/`ptc`/`cordis`/`minimal` 装配）
  - `crates/dsh-goal`（同会话目标引擎 + `GoalRoundDriver` + `/goal` + `create/get/update_goal`）
  - `crates/dsh-team`（`AgentTeamsService` + 共享任务板 + `team_task_*` 4 工具）
  - `crates/dsh-deliverables`（`present` 工具 + Git `workspace-changes` 每轮 diff 快照）
  - `crates/dsh-sdk`（`sdk-protocol` + `sdk-jsonrpc-server`，`--profile sdk` / `sdk-minimal`）
  - `crates/dsh-acp`（Agent Client Protocol stdio JSON-RPC，`--profile acp`）

### Phase 6：SQLite 存储、全文检索、多厂商模型、Wire 事务与 SSH（详情见 [05-phase6-storage-search-models-ssh.md](./05-phase6-storage-search-models-ssh.md)）
- **核心目标**：具备跨版本旧日志兼容迁移、毫秒级 FTS5 会话与内容搜索、完整 DeepSeek 账号与第三方模型接入、增量会话日志回传及透明 SSH 远程操作能力。
- **修改现有 Crate**：`dsh-util`（`.anonymous-user-id`）、`dsh-session-persistence-jsonl`（接通迁移链）、`dsh-llm-deepseek`、`dsh-web`（接入 `CredentialsService` 与多搜索路由）、`dsh-context`（补全 `time`/`file-reference`/`session-reference`/`tmux`）、`dsh-api`（导出与标题/引用控制器）。
- **新建 Crate**：
  - `crates/dsh-session-format`（`v0 -> v1 -> v2 -> v3 -> v4` 相邻迁移链与格式校验）
  - `crates/dsh-storage-sqlite` & `crates/dsh-storage-domain`（参照 `opencode-storage` Write-Behind + Tier-0 + Schema 验证）
  - `crates/dsh-session-persistence-sqlite`（SQLite 会话段帧存储与 JSONL 互导）
  - `crates/dsh-session-query` & `crates/dsh-session-query-sqlite`（参照 `opencode-search` FTS5 + `list_session`/`list_workspace` + `/export`）
  - `crates/dsh-llm-pi-ai`（OpenAI Completions/Responses、Anthropic Messages、兼容 API 动态路由）
  - `crates/dsh-account`（`deepseek-auth`、`deepseek-account`、`llm-deepseek-account`）
  - `crates/dsh-deepseek-extensions`（`x-deepseek-harness-*`、`dsh_plugin_packages`、`dsh_session_log` 8 MiB 分片 & 水位事务）
  - `crates/dsh-telemetry`（参照 `otlp-lite` + `session-telemetry-otel` + `message-feedback`）
  - `crates/dsh-ssh`（POSIX OpenSSH ControlMaster 复用 + 远程 helper 与 Provider 透明替换）

### Phase 7：PTC 代码执行、Luau 动态热重载与工程化扩展（详情见 [06-phase7-ptc-luau-ecosystem.md](./06-phase7-ptc-luau-ecosystem.md)）
- **核心目标**：彻底跨越 JS/Node 动态代码执行与插件系统两条跨语言鸿沟，并吸纳原版全部高价值工程化工作流扩展。
- **修改现有 Crate**：`dsh-tools`（引入 `ToolExecutor` 分离 `native` vs `ptc`）、`dsh-boot`（补 `config-editor` 运行时写回补丁）、`dsh-agent-loop`。
- **新建 Crate**：
  - `crates/dsh-ptc-runtime` + `crates/dsh-tool-executor-ptc` + `crates/dsh-workflow-ptc`（`rquickjs` 内置默认引擎 + 可选 Node/Deno Worker + `run_code` + `ralph` 多轮自动工作流）
  - `crates/dsh-plugin-spec` + `crates/dsh-plugin-runtime`（参照 `opencode-plugin-spec/runtime`：`contract.json` 单一事实源 + `mlua` Luau VM + `Life/Trust/Hot/Dormant` 状态机）
  - `crates/dsh-hooks`（`hook-protocol` + `hooks-claude-code` + `hooks-codex`）
  - `crates/dsh-worktree`（Git Worktree 隔离池与归档安全回收）
  - `crates/dsh-forge`（GitHub `gh` / GitLab `glab` PR/MR 统一轮询状态服务）
  - `crates/dsh-webhook`（签名验证 Webhook 规则驱动创建 Workspace 会话）
  - `crates/dsh-connectors`（`CliAccountService` + 飞书/钉钉/企微/Linear/Notion 等 Luau 扩展适配包）

### Phase 8：Web BFF 完备度、重型原生能力与可选 Rune 客户端（详情见 [07-phase8-bff-and-native-clients.md](./07-phase8-bff-and-native-clients.md)）
- **核心目标**：实现无修改直接托管原版 `deepseek-harness/apps/web/dist` 前端全功能运行，同时引入 `opencode-rune` 原生浏览器/Office/VT/UI 能力并评估纯 Rust 客户端演进。
- **Phase 8A（Web BFF 清零，修改 `dsh-gateway` / `dsh-api` / `dsh-mcp` / `dsh-lsp` + 新建 `dsh-host`）**：`api/remote-access`、`api/remotes`、Multipart Binary 文件流、`open-in-app`、`directory-picker`、`plugin-inventory`、`mcp-resources`、`mcp-account` OAuth、`lsp` 增量同步。
- **Phase 8B（重型原生能力）**：`dsh-browser-pane` + `dsh-browser-policy`（CEF Sidecar + `TabResidency`）、`dsh-office-preview`（Vello 多线程预览 + 可选 `office-kit` 后端）、`dsh-terminal` 集成 `libghostty-vt`、`dsh-generative-ui`（`rune-parts` `ui` outline）、`dsh-speech`（`hex-client` / SenseVoice）。
- **Phase 8C（可选客户端演进）**：基于 `opencode-kernel` / `opencode-runtime` / `opencode-ui` / `win-install` / `authenticode` 构建单进程高性能纯 Rust `apps/dsh-desktop` 与 `apps/dsh-web` (`wasm32`)。

---

## 三、全阶段统一质量与验收门禁（Release Gates）

| 检查项 | 门禁要求 |
|---|---|
| **静态检查与格式化** | `cargo clippy --workspace --all-targets -- -D warnings` 零警告、`cargo fmt --check` 通过；所有新建纯逻辑 crate（如 `dsh-scope`、`dsh-goal`、`dsh-team`、`dsh-session-format`）参照 `opencode-rune/features/*` 尽量启用 `#![forbid(unsafe_code)]`，FFI/OS 沙箱代码严格收口在隔离模块并附 `// SAFETY:` 注释 |
| **OS 沙箱真机探针** | Linux `landlock` 探针验证禁止向 `writable_roots` 外写入并校验失败退出码 `125`；Windows `WRITE_RESTRICTED` token 验证工作区外写入返回 `ERROR_ACCESS_DENIED`；进程关闭后 JobObject 子孙进程零残留 |
| **跨语言互操作契约测试** | 1) 将 `deepseek-harness` 测试夹具中的真实 v0/v1/v2/v3/v4 `.jsonl.zstd` 会话喂给 `dsh-rs` 打开并无损导出重放；2) 使用原版 TS SDK/ACP 契约请求向 `dsh --profile sdk` / `dsh --profile acp` 发压测；3) `dsh --profile web --frontend-dist ../deepseek-harness/apps/web/dist` 启动并完成 WebSocket Mux + 文件上传下载全流程 |
| **持久化与崩溃恢复测试** | 在工具调用进行中向 `dsh` 发送 SIGKILL/TerminateProcess，重启恢复必须自动生成 `TOOL_OUTCOME_UNKNOWN` / `TOOL_NOT_STARTED` 并可继续 `run_turn` |
