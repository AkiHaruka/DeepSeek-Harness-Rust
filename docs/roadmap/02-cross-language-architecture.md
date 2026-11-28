# 02. 跨语言重构难题与 `opencode-rune` 原生 Rust 架构映射

> 原版 `deepseek-harness` 深度依赖 Node.js ESM 动态模块图、V8 Worker、Electron 多进程 IPC、Python + LibreOffice 外部工具链与 Playwright 浏览器自动化。在 Rust 中应避免“把 Node/Python/Electron 打包进 CLI”的做法，本章逐项对照 [opencode-rune](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/ARCHITECTURE.md) 已验证的纯 Rust 工程设计，明确 `dsh-rs` 在无法 1:1 复刻 JS/TS 时的最优 Rust 重塑架构。

---

## 一、三层架构映射总览：Cordis Plugin Graph vs Rune Three-Lane Rule

`opencode-rune/ARCHITECTURE.md` 定义了一套极为清晰的 Rust 分层纪律（**Three-Lane Feature Rule**）：
- **Lane A（动态脚本扩展，零重编译）**：`plugins/*/init.luau` + `app.luau`，运行于沙箱 `--!strict` Luau VM。
- **Lane B（无不安全代码的产品特性，纯状态机）**：`features/*`（强制 `#![forbid(unsafe_code)]`），状态变更严格遵循 `step(&mut State, Event) -> Effects` 纯函数。
- **Lane C（受控基础设施与 FFI）**：`crates/*`（Kernel、Storage、Search、Plugin-Runtime、Terminal FFI、CEF Protocol、Vello Office Preview）。

**映射到 `dsh-rs` 的对应策略**：
- `dsh-rs` 保持 **`dsh-cordis` 服务容器 + `dsh-boot` YAML 配置装配**作为核心控制面（对应原版静态后端服务组合）；
- 在所有跨语言障碍边界引入 `opencode-rune` Lane A / B / C 设计模式，形成 **“Cordis 静态骨干 + Pure-Rust 状态机核心 + Luau 热扩展脚本 + 进程外轻量化 Sidecar（CEF/Node-PTC）”** 的混合高可靠架构。

---

## 二、七大跨语言难题与 `opencode-rune` 源码级对照

### 1. 动态插件加载与模块热重载：`cordis` HMR + `script-realm` → `dsh-plugin-spec` + Luau VM

- **原版机制与障碍**：原版 `cordis-plugin-loader` 动态 `import()` 任意 npm 包、`boot/hmr` 做 Vite/Node 热模块替换、`client/script-realm` 在浏览器隔离执行插件脚本。Rust 编译后不存在可热加载且安全稳定的动态 Rust ABI 插件系统。
- **`opencode-rune` 已验证实现**：
  1. **单一契约源（Contract-as-Code）**：[contract.json](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-plugin-spec/contract.json)（2,101 行 JSON 描述文件）作为唯一事实源，由 `opencode-plugin-spec` 生成 Rust 强类型解码器、`plugin.toml` Schema、Luau `.d.luau` 类型声明与 Lint 白名单。
  2. **双半隔离宿主（[plugin_host/mod.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/apps/desktop/src/plugin_host/mod.rs)）**：进程级 `app.luau` 单实例 + 窗口级 `init.luau` 隔离实例；通过 [opencode-plugin-runtime/src/contribs.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-plugin-runtime/src/contribs.rs) 与 [contracts.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-plugin-runtime/src/contracts.rs) 中的 `split()` 函数将插件导出的表拆分为纯数据 `Data` 与绑定原 VM 的代理回调函数，当插件卸载/重载时，按 `(owner, kind, vm)` 自动吊销旧回调。
  3. **四组显式生命周期状态机（[machines.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-plugin-runtime/src/machines.rs)）**：
     - `Life`: `Discovered -> {Refused | AwaitingTrust | Disabled | Dormant | Loading} -> Running <-> Reloading / Errored`
     - `Trust`: 对外部/第三方插件基于文件 SHA-256 强制门禁，文件改动自动踢回 `AwaitingTrust`。
     - `Hot`: 后台线程监控磁盘改动并防抖预编译新字节码，成功后再无缝替换 live VM，失败保留旧 VM 并在控制台报告。
     - `Dormant`: 对未触发的内置插件只读历史 `Contribs` 缓存清单（含 MCP Tools/Commands/Settings），首次实际调用才懒启动 VM。
- **`dsh-rs` 移植规范**：Phase 7 新建 `dsh-plugin-spec` + `dsh-plugin-runtime`（使用 `mlua` Luau），使 `tool`、`command`、`hook`、`setting`、`connector` 五类外部扩展完全热插拔，无需重启或重编 `dsh`。

---

### 2. SQLite 持久化与 Write-Behind：`storage-sqlite` → `opencode-storage` 架构

- **原版机制与障碍**：原版使用 Node 内置同步 API `node:sqlite` + 手动文件写入，面对多标签页频繁写入草稿/状态/缓存时要么阻塞 UI 线程，要么并发打开损坏 WAL。
- **`opencode-rune` 已验证实现**（[native/schema.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-storage/src/native/schema.rs)、[native/writer.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-storage/src/native/writer.rs)、[native/lease.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-storage/src/native/lease.rs)、[machine/write_behind.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-storage/src/machine/write_behind.rs)、[native/sql.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-storage/src/native/sql.rs)）：
  1. **专属写线程 + Write-Behind 状态机**：`WriteBehindState<K, V>`（`Idle -> Scheduled -> Flushing -> Closed`）将状态变更合批：状态/窗口帧 250ms、文档 500ms、缓存 1000ms 批量合入一个 `BEGIN IMMEDIATE ... COMMIT`；写入失败时指数退避（最大 `2^6 = 64x`），且在 `Flushing` 期间新写入进入 `queued`、删除进入 `Drop` 过滤器绝不复活已删键。
  2. **分级耐久性（Tier-0 vs Tier-1）**：Outbox 队列、凭证索引、插件 Trust 变更作为 Tier-0 立即触发 `synchronous = FULL` 强刷盘；普通 UI 状态与预览缓存异步批量刷盘。
  3. **单进程 Profile Lease（`<db>-boot` 文件锁）**：独立于 SQLite 自身锁，在 POSIX 使用 `flock`、Windows 使用 `FILE_SHARE_READ|WRITE|DELETE` + `LockFileEx`，防止多实例并发破坏 Draft Journal 或迁移期数据库。
  4. **Windows 优化与 Page-2 快速启动**：`SQLITE_FCNTL_PERSIST_WAL` 保持 `-wal`/`-shm` 不在关闭时删重建，消除 Windows Defender 反复全盘扫描冷启动惩罚；`boot` 表固定占 Page 2，`user_version` 高 16 位存 `SCHEMA_VERSION`、低 16 位存迁移标志位（`FLAG_BOOT_PAGE2` 等）。
  5. **`WITHOUT ROWID` 与大文本分块**：KV 表加 `WITHOUT ROWID` 聚簇查找；超过阈值的长 JSON 字符串由 `chunk::encode` 自动切入行内独立 `blob` 表以防 B-tree 页溢出。
- **`dsh-rs` 移植规范**：Phase 6 新建 `dsh-storage-sqlite`，复用此线程化 Write-Behind 模型同时兼容 `deepseek-harness` `units` + `unit_globals` + per-domain KV/Table 结构。

---

### 3. 全文检索与模糊匹配：`session-query-sqlite` → `opencode-search` 模型

- **原版机制与障碍**：原版 `session-query-sqlite` 依赖 JS 拼装 FTS5 SQL 与内存裁剪；列表/文件`@`模糊过滤在前端靠 JS 库 `fuzzysort`。
- **`opencode-rune` 已验证实现**（[fulltext.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-search/src/fulltext.rs)、[fuzzysort.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-search/src/fuzzysort.rs)）：
  1. **确定性整数打分与每会话限流**：`Kind` 权重（`SessionTitle=8000`、`Draft=6500`、`UserPrompt=5000`、`AssistantReply=3500`、`Tool=2500`）+ 线性分档新近度（`<1h: +2500`, `<24h: +1800`, `<7d: +1000`, `<30d: +400`）+ `active_project` 加权（`+3000`）+ `title`/`body` 精确短语命中加分（`+6000`/`+3000`）；`rank()` 按同会话最多保留 `per_session`（默认 2）条高分命中并折叠返回 `more` 计数，平局按 `(updated_ms DESC, session ASC, entity ASC)` 全序决胜。
  2. **UTF-16 逐行对齐移植的 `fuzzysort 3.0.2`**：去除变音符号（`icu_normalizer`）并按 UTF-16 编码单元计算精确匹配位置与得分，确保与原版前端/file-reference 搜索结果及排序 **100% 一致**。
- **`dsh-rs` 移植规范**：在 `dsh-session-query-sqlite` 与 `dsh-context/file-reference` 直接引入上述纯 Rust（`#![forbid(unsafe_code)]`）排序与 `fuzzysort` 引擎。

---

### 4. Programmatic Tool Calling (PTC) 代码沙箱：`ptc-runtime-node` → 双轨 `PtcRuntime`

- **原版机制与障碍**：原版 `ptc-runtime-node` 在 Node `worker_thread` 运行 `vm`/ESM TypeScript 脚本，动态暴露对应所有 `ToolsService` 工具的全局函数并保留状态与调用频次配额（`maxSubCallsPerMinute`）。
- **跨语言双轨设计（Phase 7A）**：
  - 定义 `PtcRuntime` Service trait 与 `ToolExecutor`（`native` vs `ptc`）接口分离，保持 `run_code` 工具 Schema 及 `tool/ptc-dispatch-start` / `tool/ptc-dispatch` Session 事件 100% 一致。
  - **Rail A（默认嵌入式零外部依赖）**：采用 `rquickjs`（QuickJS-ng Rust 绑定），在单线程 Tokio `LocalSet` 运行 ES2023 + `async/await`，将可见 `ToolsService` 注入 JS 全局 `tools.*` 异步 Promise，内部经 MPSC Channel 回调 Rust `ToolsService::execute` 并记入会话日志。
  - **Rail B（全量 TS Worker 可选后端）**：当环境变量或配置检测到本机 Node >= 20 / Deno 时，作为子进程启动与 `dsh-sdk-protocol` 相似的 NDJSON RPC Worker 运行原版 TypeScript `run_code`，100% 兼容复杂 TS 语法与 npm 辅助。

---

### 5. OS 级进程沙箱与终端 VT：`native/system` + `sandbox-windows-acl` + `node-pty` → 原生 Crate

- **Linux Landlock（替代 C/Musl `landlock-run`）**：使用 Rust `landlock` crate，在 `tokio::process::Command::pre_exec`（`fork` 后 `exec` 前）根据 `SandboxExecutionPolicy` 直接构建 Ruleset（只读系统根/工作区只读 + 允许写根 `writable_roots` + 禁写拦截），失败时模拟原版返回退出码 **`125`**（[cli-contract.md](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/native/system/docs/cli-contract.md)）实现故障闭环拒绝执行，无需单独打包 `landlock-run` 二进制。
- **Windows Restricted Token + JobObject（替代 `koffi` FFI 调用）**：使用 `windows-sys` 调用 `CreateRestrictedToken(..., WRITE_RESTRICTED, ...)` 生成受限 Token，并通过 `SetSecurityInfo` 对 `writable_roots` 临时授予 Restricted SID Write ACE（退出后清理或仅限于当前会话临时目录），同时强制将子进程加入开启 `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` 的 Job Object 根绝孤儿孙进程逃逸。
- **POSIX `flock` 与持久化终端 VT（参照 [opencode-rune/crates/terminal](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/terminal/src/core.rs)）**：
  - `terminal_open/send/read/list/close/signal` 后端除保留现有 `portable-pty` 外，借鉴 `opencode-rune/crates/terminal`：
    - 使用 [marks.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/terminal/src/marks.rs) 跨分片字节流扫描 **`OSC 133;A/C/D`**（Shell Integration Prompt/Command/Exit 标记），并与原版 [terminal-bash/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/terminal/terminal-bash/src/index.ts#L80-L96) 注入的 `PROMPT_COMMAND` / `PWSH_PROMPT_SETUP` 无缝合流！
    - 长期接入 **`libghostty-vt`**（通过 [render_extract.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/terminal/src/render_extract.rs) 的 `RowId` 缓存提取纯文本屏幕网格）以及 Windows `CTRL_BREAK`（[persistent_pty.rs:59](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/terminal/src/persistent_pty.rs#L59) `win32-input-mode` 编码），彻底消除模型读取终端时的 ANSI 控制符污染。

---

### 6. 重型端能力：Browser Use / Office Preview / Generative UI / Telemetry / Voice

| 能力域 | `opencode-rune` 核心 Rust 设计 | 源码锚点 |
|---|---|---|
| **Browser Use** | 独立 `apps/browser-engine`（CEF）Sidecar + 主进程 AF_UNIX Socket JSON-line 协议；**5 态资源驻留机 `TabResidency`**（`Active -> Hidden (1FPS) -> Frozen (CDP) -> Hibernated (释放 CEF 进程) -> Waking`）；共享 `browser-policy` 校验工作区 `file://` symlink/reparse point 防越界与 22 方法 CDP 白名单 | [protocol.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/browser-pane/src/protocol.rs), [residency.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/browser-pane/src/residency.rs), [browser-policy/src/lib.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/browser-policy/src/lib.rs) |
| **Office 预览与文档** | 每打开文件 1 独立线程 (`Job::{Scene,Layout,Frame,Cells,Position,Reopen}` 最新优先队列)，纯 Rust 解析 `.docx`/`.xlsx`/`.pptx` 为 `vello::Scene` 矢量帧与虚拟化电子表格视口 | [office-preview/src/engine.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/office-preview/src/engine.rs) |
| **Generative UI** | 定义 `18` 个 `PartSpec` 声明式 ```` ```ui ```` outline 语法、颜色语义词 `Tone::of`、及向 Agent 返回带精确行号纠正建议的 `BudgetProfile`（`CARD`/`CHAT`） | [rune-parts/src/catalog.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/rune-parts/src/catalog.rs), [check.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/rune-parts/src/check.rs) |
| **OTel 遥测** | <250 行零重依赖 `otlp-lite`，后台单线程攒批发送 OTLP/HTTP JSON，严格只接受 id/count/latency/size，禁止用户正文入 Span | [otlp-lite/src/lib.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/otlp-lite/src/lib.rs) |
| **本地语音听写** | `hex-client` 对接本机 `local-api.json` / capture+stream 双模式实时转写 + `install`/`mic` 管理 | [hex-client/src/lib.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/hex-client/src/lib.rs) |

---

### 7. 客户端演进底座：`opencode-kernel` + `opencode-runtime` + Thin Windows App

若在 Phase 8 推进纯 Rust 桌面与 WASM 端替代 Electron，应直接采用 `opencode-rune` 的四层桌面骨架：
1. **[slots.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-kernel/src/slots.rs)**：`Slot<T>` 静态原子稠密索引 + `Tracked<T>` 细粒度响应式读取追踪，让每个新特性（`features/*`）无侵入挂载窗口状态而无需修改中央 `App` 结构体。
2. **[scheduler.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-kernel/src/scheduler.rs)**：四阶段显式调频 DAG：`Phase::Ingest -> Phase::Derive -> Phase::React -> Phase::Persist`，配合 `System::after()` 与 `per_server()` 支持多后端池并行驱动。
3. **[overlay/mod.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-kernel/src/overlay/mod.rs)**：`OverlayDispatcher` + `EscapeBand`/`KeyBand` 显式分层处理弹窗与 Esc 抢占，消除隐式焦点/快捷键冲突。
4. **[server_pool.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-runtime/src/server_pool.rs)**：`ServerPool<T>` 彻底替代全局或线程局部单实例状态，多工作区/多远程连接无切换锁并行驻留。
5. **[win-install](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/win-install/src/lib.rs)** + `desktop-thin`/`desktop-library`：无需管理员权限的安装器写 `HKCU` + `install.json` + Thin `.exe` / DLL 分离结构，降低 Windows Defender 每次冷启动扫描整个应用体积的开销。
