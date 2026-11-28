# `dsh-rs` 全量对齐审计与下一阶段工程迭代计划（Phase 5 – Phase 8）

> 历史规划，基于 Phase 4 提交 ad6d775。这里的 Rust 路径指向当时的目录。当前路径见[目录映射](../migration-review/directory-map.md)。

> 本规划套件基于对原版 **DeepSeek Harness**（`deepseek-harness/`：402 个 `@deepseek-ai/dsh-*` 包、6 个应用、5 套启动 Profile、4 套 Agent Preset）、当前 Rust 重构版 **dsh-rs**（`dsh-rs/`：31 个 library crate + `apps/dsh-cli`，基准提交 `ad6d775544730e0312d19a49199a700c60551854`）以及开源 Rust 参考项目 **OpenCode (Rune)**（`opencode-rune/`：28 个核心 crate、29 个 `features/*`、17 个 `--!strict` Luau 插件、6 个应用）的源码级全量审查编写而成。

---

## 文档导航

| 文档 | Scope | 核心内容 |
|---|---|---|
| [01-gap-matrix.md](./01-gap-matrix.md) | **全量审计与差异矩阵** | `dsh-rs` 31 个现有 crate 逐个源码级审计（含已确认的代码行级偏差/Bug 清单）、66 个 Session v4 事件覆盖度核对、以及 `deepseek-harness` 全分组 402 个包的对齐状态矩阵 |
| [02-cross-language-architecture.md](./02-cross-language-architecture.md) | **跨语言架构映射** | TypeScript/Node/Electron/Python → Rust 跨语言难题拆解与 `opencode-rune` 原生 Rust 模块级对照（Luau VM、Write-Behind SQLite、FTS5/fuzzysort、Landlock/ACL、Ghostty-VT、CEF Sidecar、Vello Office、Kernel DAG） |
| [03-phase5-to-phase8-execution-plan.md](./03-phase5-to-phase8-execution-plan.md) | **总路线图与依赖 DAG** | Phase 5 – Phase 8 总体依赖拓扑图（Mermaid DAG）、Crate 新增与修改总清单、Profile 装配矩阵与阶段发布门禁 |
| [04-phase5-core-hardening-and-protocols.md](./04-phase5-core-hardening-and-protocols.md) | **Phase 5 工程详设** | Phase 1–4 债务精确修复方案（行级修改点）、OS 级沙箱、`Scope/Preset` 隔离树、`SessionProjection`、`Goal/Team/Deliverables`、`Schedule/FS/Persistent-Shell/Image-Offload`、`SDK`/`ACP` 协议入口详设 |
| [05-phase6-storage-search-models-ssh.md](./05-phase6-storage-search-models-ssh.md) | **Phase 6 工程详设** | `Session v0..v4` 迁移链、`storage-sqlite` DDL 与 Write-Behind 状态机、`session-query-sqlite` FTS5 索引、`llm-pi-ai` 多模型、`deepseek-auth`、`dsh_session_log` 事务扩展、`otlp-lite` 遥测与 `dsh-ssh` 远程执行 |
| [06-phase7-ptc-luau-ecosystem.md](./06-phase7-ptc-luau-ecosystem.md) | **Phase 7 工程详设** | `ToolExecutor` 与 `PtcRuntime` 双轨（`rquickjs` + 可选 Node/Deno Worker）、`dsh-plugin-spec`（`contract.json`）+ `mlua` Luau 热重载 VM、`dsh-hooks`、`dsh-worktree`、`dsh-forge`、`dsh-webhook` 与 `dsh-connectors` |
| [07-phase8-bff-and-native-clients.md](./07-phase8-bff-and-native-clients.md) | **Phase 8 工程详设** | Web BFF 100% 兼容清零（`remote-access`、`remotes`、Multipart、Host 路由、MCP Resources/OAuth）、CEF `browser-pane`、`office-preview` Vello、`libghostty-vt`、`rune-parts` Generative UI 与纯 Rust Rune 原生客户端路线 |

---

## 核心对齐原则与双源决策准则

1. **外部协议与语义表层 100% 对齐 `deepseek-harness`**：
   - 工具名称与 JSON Schema、错误码（如 `TOOL_NOT_STARTED` / `TOOL_OUTCOME_UNKNOWN` / `FS_NOT_OBSERVED` / `IMAGE_OFFLOAD_REQUIRED` / `LSP_UNAVAILABLE`）、66 种 Session v4 事件与 `SurfaceOp` 拓扑、启动 `cordis.patch.yml` / `--dump-config`、`SDK` 与 `ACP` stdio NDJSON、`Web Gateway`（`typert` + HTTP Multipart + WS Mux）均以 `deepseek-harness` 为唯一规范源。
2. **跨语言运行时边界深入借鉴 `opencode-rune`**：
   - 当原版依赖 Node 动态 `import()` / HMR、`node:sqlite`、Electron IPC、CJS/Worker-thread TypeScript、Python+LibreOffice 或 Playwright 时，拒绝在 Rust 中强行捆绑 Node/Python/Electron，转而采用 `opencode-rune` 已在生产 Rust 代码中验证的模式：
     - **插件动态性**：`opencode-plugin-spec`（`contract.json` 单一事实源）+ `opencode-plugin-runtime`（`mlua` `--!strict` Luau VM + `Life`/`Trust`/`Hot`/`Ticket` 状态机 + 跨 VM `Contracts` 代理拆分）。
     - **SQLite 落盘与抗杀恢复**：`opencode-storage`（Page-2 `boot` 记录 + `<db>-boot` 租约锁 + `SQLITE_FCNTL_PERSIST_WAL` + `WriteBehindState<K,V>` + Tier-0 `synchronous=FULL`）与 `opencode-search`（`#![forbid(unsafe_code)]` FTS5 排序与 `fuzzysort` 精确移植）。
     - **重型本地能力解耦**：`terminal`（`libghostty-vt` + OSC 133 `CommandMark` + `RowId` 快照缓存）、`browser-pane`（CEF 进程外 Sidecar + `TabResidency` 5 状态机 + 22 方法 CDP 白名单）+ `browser-policy`、`office-preview`（纯 Rust 线程化 Vello 矢量场景）、`otlp-lite`（静默隐私保护批量上传）、`rune-parts`（```` ```ui ```` outline + `BudgetProfile`）、`opencode-kernel`（`Slot<T>`/`Tracked<T>` + `LifecycleScheduler` DAG + `OverlayDispatcher`）。
3. **每阶段可验证、不破坏已有基座**：
   - 当前 Phase 1–4 基准（`cargo clippy --workspace --all-targets -- -D warnings` 0 告警、`cargo test --workspace` 54 通过）不得退化；每个子阶段均有明确的测试矩阵与协议/沙箱回归门禁。

---

## 现状全景速览（Phase 1 – Phase 4 基座 vs 缺口分布）

| 领域 | 当前 `dsh-rs` 现状 | 主要债务 / 缺口 | 目标 Phase |
|---|---|---|---|
| **核心运行时**（Cordis / LLM / Agent / Session / Boot） | 已打通单代理 ReAct 主循环、`SurfaceOp::Replace`、JSONL `v4` + Zstd 持久化、`cordis.patch.yml` + `!!js` 求值 | 1) `dsh-agent-loop` 压缩后同 turn 未重发 system head、直接读根 `ctx` 缺少 `Scope` 隔离；2) `dsh-session` 仅强类型化 16 类事件，缺 `v0..v3->v4` 迁移链与 `SessionProjectionRegistry`；3) `dsh-preset` 缺失 | **Phase 5A / 5B** |
| **执行安全与本地工具**（Sandbox / Shell / FS / Terminal / Compaction） | 已具备词法/symlink containment、单次 shell、基础 FS/Search、spilling/pruning、PTY+Gateway WS | 1) 无 Linux Landlock / Windows `WRITE_RESTRICTED` ACL / macOS Seatbelt OS 级隔离；2) `UserApprovalService` 在 `Ask` 模式下直接报错而非挂起等待；3) 缺 `persistent-bash/pwsh`、6 个 `terminal_*` 工具、`str_replace_editor`、`read_image`、`fs-observation-policy`、`image/offload`、`/compact` | **Phase 5A** |
| **高阶协作与自动化入口**（Goal / Team / Subagent / Deliverables / Schedule / SDK / ACP） | `dsh-subagent` 支持 `spawn`/`fork`/`send_message`；`dsh-schedule` 为旧工具名 | 1) `dsh-schedule` 工具名与功能严重偏离；2) 缺 `Goal` 引擎、`Agent Teams`、`wait/interrupt/list_agents`、`present` & `workspace-changes`；3) 缺 `--profile sdk` / `sdk-minimal` 与 `--profile acp` | **Phase 5A / 5C / 5D** |
| **存储、检索、多模型、Wire 扩展与 SSH** | 仅 JSON 文件 KV（`dsh-storage`）+ 基础 DeepSeek Messages API + `CredentialsService` | 缺 `storage-sqlite`、`session-query-sqlite` FTS5、`/export`、`llm-pi-ai`、`deepseek-auth/account`、`dsh_session_log` + `dsh_plugin_packages` Wire 事务、`otlp-lite` 遥测、`time/file-ref/tmux` 上下文与 `dsh-ssh` | **Phase 6A / 6B / 6C** |
| **PTC、动态插件与工程化生态** | 仅静态 Rust crate 装配 | 缺 `PtcRuntime`（`run_code`）与 `ToolExecutor` 分离、Luau 动态热重载插件引擎、`hooks-claude-code/codex`、`worktree`、`forge`、`webhook`、`connector/*` | **Phase 7A / 7B / 7C** |
| **Web BFF 完备度与原生端** | `dsh-gateway` + `dsh-api` 覆盖核心 CRUD 与 WS Mux | 缺 `remote-access`、`remotes`、Multipart 二进制帧、`open-in-app`、`directory-picker`、`mcp-resources/account`、`lsp` 增量同步、以及 `browser-pane`/`office-preview`/`libghostty-vt`/`rune-parts`/原生客户端 | **Phase 8A / 8B / 8C** |
