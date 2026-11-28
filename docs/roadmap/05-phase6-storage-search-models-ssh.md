# 05. Phase 6 工程详设：SQLite 存储与 FTS5 检索、历史版本迁移、多模型路由、Wire 扩展与 SSH

> **Phase 6 定位**：为 `dsh-rs` 建立跨代兼容与企业级持久化能力——能无缝迁移历史 v0–v3 日志，在万级历史会话中实现毫秒级 SQLite FTS5 搜索，接通 DeepSeek 官方账号、多模型适配与日志事务回传，并通过 OpenSSH 复用实现透明远程主机操作。

---

## 模块一（Phase 6A）：版本迁移链与 SQLite 存储/检索引擎（参照 `opencode-storage` & `opencode-search`）

### 1. 新建 `crates/dsh-session-format`（对齐 `session-format` + `session-format-catalog` + `v0..v4`）

- **问题现状**：当前 [dsh-session-persistence-jsonl/src/lib.rs:142](file:///c:/TRAE/DeepSeek-Harness-Rust/dsh-rs/crates/dsh-session-persistence-jsonl/src/lib.rs#L142) 硬编码读写 `session.v4.jsonl[.zstd]`，无法打开原版生成的 v0–v3 日志。
- **架构设计（设计提案）**：
  1. **物理文件名探测链**：扫描会话目录 `session.v{0..4}.jsonl[.zstd]`，识别存在的所有代数；高版本已提交存在时忽略低版本遗留，仅最新代未立时触发相邻链式迁移。
  2. **邻接迁移 Trait 链（`v0 -> v1 -> v2 -> v3 -> v4`）**：
     ```rust
     pub trait SessionFormatMigration: Send + Sync {
         fn from_version(&self) -> u32;
         fn to_version(&self) -> u32;
         fn migrate_header(&self, header: Value) -> Result<Value, SessionFormatError>;
         fn migrate_event(&self, state: &mut MigrationState, raw: Value) -> Result<Vec<Value>, SessionFormatError>;
     }
     ```
     - **`v0 -> v1`**：对齐 [session-format-v0-to-v1/src/migration.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/session/session-format-v0-to-v1/src/migration.ts)，归一化遗留 compaction/steering/retry 事件、剥离废弃 `provenance` 字段并补发缺失 messageId。
     - **`v1 -> v2`**：将旧流式 `assistant/chunk` run 折叠合并为标准 v2 `assistant/message` + `stream` 分帧阵。
     - **`v2 -> v3`**：迁移 PTC 工具执行块与扩展包标头；引入 `canonical-envelope` 严格键校验（拒绝未知顶层键与无 `ignorable: true` 的未知事件类型）。
     - **`v3 -> v4`**：规范化 `tool/result` 角色与 `SurfaceOp::Replace` 索引范围关系。
  3. **硬链接/原子发布与 Win32 落盘**：迁移输出经临时文件 + Zstd header 单独成帧（[session-persistence-jsonl/src/index.ts:90-95](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/session/session-persistence-jsonl/src/index.ts#L90-L95) 首帧仅包含 header，保证零全量解压读取 `stat`/`list`）+ 原子提交。

### 2. 新建 `crates/dsh-storage-sqlite` & `crates/dsh-storage-domain`（参照 `opencode-rune/crates/opencode-storage`）

- **兼容上游契约**：遵循 [storage-sqlite/src/schema.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/storage/storage-sqlite/src/schema.ts) 的 `JournalMode`（`'wal' | 'delete' | 'truncate' | 'persist'`，拒绝降级为 `memory`/`off`）与 `units`/`unit_globals` 逻辑；遵循 [storage-domain/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/storage/storage-domain/src/index.ts) 的领域 Schema 校验与 `invalidRecords: 'backup-and-skip'`（损坏记录备份后跳过而不阻断启动）。
- **移植 `opencode-storage` 生产级 SQLite 引擎细节**：
  1. **专用 Writer 线程 + `WriteBehindState<K, V>`（[write_behind.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-storage/src/machine/write_behind.rs)）**：
     - 普通状态/投影缓存/草稿写入先更新内存读视图并进入 `Scheduled` 缓冲，250ms/500ms/1000ms 合批在单事务 `BEGIN IMMEDIATE ... COMMIT` 落盘；
     - 写入失败按 `delay * 2^min(failures, 6)` 退避重试，并在状态机内精确处理并发写期间的 `Drop(predicate)` 清除指令；
     - 关键控制面写入（凭证变更、信任指纹、`approval` 策略等 Tier-0 表）即时以 `PRAGMA synchronous = FULL` 直写落盘。
  2. **Windows Defender 与并发进程加固**：
     - 启用 `SQLITE_FCNTL_PERSIST_WAL`（[sql.rs:12-20](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-storage/src/native/sql.rs#L12-L20)）阻止 WAL/SHM 关闭销毁重建，规避 Windows Defender 对新建文件扫盘造成的冷启动抖动；
     - 采用 `<db>-boot` 独立租约文件锁（[lease.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-storage/src/native/lease.rs)：macOS/Linux 用 `flock`，Windows 用 `FILE_SHARE_READ|WRITE|DELETE` + `LockFileEx`）；
     - 超大 JSON 文本字段（`>= chunk::TEXT_THRESHOLD`）自动拆块存入独立 `blob` rowid 表，核心 KV 表保持 `WITHOUT ROWID`。
  3. **同步支持 `dsh-session-persistence-sqlite`**：支持单事务每帧最多 `DEFAULT_FRAME_EVENTS = 64` 条事件的 Zstd 压缩块写入（[session-persistence-sqlite/src/index.ts:16](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/session/session-persistence-sqlite/src/index.ts#L16)）及 JSONL 历史双向导入。

### 3. 新建 `crates/dsh-session-query` & `crates/dsh-session-query-sqlite`（参照 `opencode-search`）

- **全量 API 对齐（[session-query/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/session-query/session-query/src/index.ts)）**：
  - `openAt: 'startup' | 'first-search' | 'never'` 懒索引策略；
  - 实时优先（Live-preferred）：内存已打开的 `Session` 直接由 `SessionCorpus` 增量指纹同步，冷会话并发池（`persistedReadConcurrency = 3`）按 `(session_id, fingerprint, generation)` 增量更新 FTS5 索引，避免每次全库重扫描；
  - 游标分页（Base64 JSON Cursor 含 `{ version: 1, instance, scope, fingerprint, generation, offset }`，索引代变动自动判无效或平滑衔接）。
- **核心 SQLite FTS5 表设计与确定性打分**：
  ```sql
  -- Proposed DDL for dsh-session-query-sqlite
  CREATE TABLE IF NOT EXISTS session_headers (
    session_id TEXT PRIMARY KEY,
    version INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    cwd TEXT,
    parent_session TEXT,
    seed_length INTEGER,
    delegation_depth INTEGER,
    agent_preset TEXT,
    fingerprint TEXT NOT NULL,
    generation INTEGER NOT NULL
  ) WITHOUT ROWID;

  CREATE VIRTUAL TABLE IF NOT EXISTS session_events_fts USING fts5(
    session_id UNINDEXED,
    seq UNINDEXED,
    kind UNINDEXED,
    title,
    body,
    tokenize = 'unicode61 remove_diacritics 2'
  );
  ```
  - 排序引擎直接移植 [opencode-search/src/fulltext.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-search/src/fulltext.rs) 整数权重评分公式（`SessionTitle=8000` / `Draft=6500` / `UserPrompt=5000` / `AssistantReply=3500` / `Tool=2500` + 新近度梯度分 + `active_project` 加权）及 `fuzzysort 3.0.2` 精确 UTF-16 模糊排序（[fuzzysort.rs](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/opencode-search/src/fuzzysort.rs)）。
- **面向模型与用户的工具/路由**：
  - `list_session`、`list_workspace`、`session_search`、`session_event_search`、`session_event_read`、`session_trace`；
  - **`/export` 命令与流式导出路由**（[session-log-export/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/session-query/session-log-export/src/index.ts)）：暴露 `/session/export` ZIP（DEFLATE level=6 含 `session.jsonl` + 关联附件块）与 `/session/markdown` 可读导出路由。

---

## 模块二（Phase 6B）：多厂商模型路由、`deepseek-auth` 与 Wire 事务扩展

### 1. 修复 `dsh-llm-deepseek` & 新增 `crates/dsh-llm-pi-ai` & `crates/dsh-account`

1. **修复 `dsh-llm-deepseek`**：
   - 修复 [dsh-llm-deepseek/src/lib.rs:111-132](file:///c:/TRAE/DeepSeek-Harness-Rust/dsh-rs/crates/dsh-llm-deepseek/src/lib.rs#L111-L132)：严格按配置读取 `cfg.api_key_env`（默认回退 `DEEPSEEK_API_KEY`），并向 `deepseek-auth` 查询激活凭证；
   - 将硬编码的 4 个模型变为支持静态默认集 + 来自 `/models` 远端动态发现与 `LlmResolvedModelInfo.default_max_tokens` / `reasoning_effort` 实时映射。
2. **新建 `crates/dsh-account`（`deepseek-auth`、`deepseek-account`、`llm-deepseek-account`）**：
   - 支持设备码/OAuth Account 登录流程、安全持久化（`dsh-credentials`）、Token 自动刷新与 `API Key vs Account Token` 双通道优先级策略。
3. **新建 `crates/dsh-llm-pi-ai`**：
   - 注册到 `LlmRuntime` 的多厂商通用适配器，读取 `llm-pi-ai` 用户设置：
     - **OpenAI Chat Completions**（`/v1/chat/completions`，tool calls delta 拼接与 usage 提取）
     - **OpenAI Responses API**（`/v1/responses`，reasoning item 与 output text 流式解析）
     - **Anthropic Messages API**（`/v1/messages`，native `thinking` block signature 保持、system 数组）
   - 支持自定义 `baseUrl`、`apiKey` 模板（`CredentialsService` 代填）及自定义请求头，使一个二进制即可调度全部主流本地/云端大模型（Ollama/vLLM/OpenRouter/Anthropic/OpenAI/DeepSeek）。
4. **修复 `dsh-web`**：接入 `CredentialsService` 凭证解析与 `web-deepseek-api`（区分官方搜索/抓取接口 vs 自定义兼容接口）。

### 2. 新建 `crates/dsh-deepseek-extensions`（严格对齐 [docs/deepseek-llm-api-wire-extensions.md](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/docs/deepseek-llm-api-wire-extensions.md)）

- **标准扩展 Header 自动注入**（仅针对官方 DeepSeek 路由，绝不泄露到第三方厂商）：
  - `user-agent`：附带 `dsh-profile/<active_profile>`；
  - `x-deepseek-harness-user-id`：来自 `$DSH_HOME/.anonymous-user-id`（UUIDv4 首次创建并 0600 原子写入）；
  - `x-deepseek-harness-session-id`：当前请求归属 SessionId；
  - `x-deepseek-harness-compact`：当本请求为压缩摘要请求时设为 `"1"`。
- **两段式 `Prepare -> Accept` 扩展请求体事务（[deepseek-llm-api-extensions/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/llm/deepseek-llm-api-extensions/src/index.ts)）**：
  - `DeepSeekLlmApiExtensionRegistry`（`ctx.deepseekLlmApiExtensions`）为每个扩展字段保证唯一提供者；
  - **`dsh_plugin_packages`**（`v1`）：收集本进程及当前预设加载的包清单 `{ name, version, enabled }`；
  - **`dsh_session_log`**（`v1`，对齐 [session-log-deepseek/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/session/session-log-deepseek/src/index.ts)）：
    - 在 Session 中通过投影读取最新的 `"session-log-deepseek/delivery-accepted"` 接受水位 `throughSeq`；
    - 取 `throughSeq + 1` 起在 `maxBytes = 8 MiB` 预算内能装入的最长连续事件前缀连同 `wireHeader` 序列化进 `dsh_session_log`；
    - HTTP 2xx（且流完成握手接受）后原子执行 `accept()` 回调，向日志追加 `"session-log-deepseek/delivery-accepted"`，实现断线重连后至少一次不重不漏的增量历史回传。

---

## 模块三（Phase 6C）：遥测、上下文补全与 `dsh-ssh` 远程执行

### 1. 新建 `crates/dsh-telemetry`（参照 [opencode-rune/crates/otlp-lite](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/crates/otlp-lite/src/lib.rs) + `session-telemetry-otel`）

- 严格遵守原版隐私协议：常规对话运行期间不上传对话日志，**仅在用户显式点击反馈**（记录 `"feedback/record"` 或 `"feedback/message-put"`）且未设置 `DSH_TELEMETRY_DISABLED=1` 时触发关联 Span/Log 脱敏上报。
- 直接借鉴 `otlp-lite`（< 250 行零重型 SDK 依赖）：单后台队列线程 + reqwest OTLP/HTTP JSON 批量上报；结构化 Span 强制仅附带匿名 ID、耗时、错误码、事件计数与字节数。

### 2. `dsh-context` 与 `dsh-api` 上下文工具全对齐

- **`time-context`**（[time-context/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/context/time-context/src/index.ts)）：由 SessionProjection 追踪 `lastMessageTime`/`lastInjectionTime`/`browserTimeZones`，默认每 `600_000 ms`（10 分钟）或时区变化时向下一步注入紧凑经过时长（`2h 15m`）。
- **`file-reference-local`**（[file-reference-local/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/context/file-reference-local/src/index.ts)）：工作区文件索引树 + `fuzzysort` 前 `N` 匹配（排除 `.git`/`node_modules`/`target`），向 Gateway 暴露 `@` 自动补全 API 与系统提示词注入 `FILE_REFERENCE_PROMPT`。
- **`session-reference` & `tmux-context`**：引用其他历史会话 ID 摘要；当检测到运行在 `tmux` 窗格环境时向系统提示词补充当前 pane 信息。
- **`session-title-first-prompt-llm` / `session-stats` / `session-turn-outline` / `message-quotes` / `tool-session-control`**：
  - 首轮结束后异步调用轻量化模型生成标题并写入 `"session/title"`；
  - 实时折叠每会话 token 耗用、成本估算与每 turn 工具步纲；
  - 实现 `session_send_message` 工具（[tool-session-control/src/index.ts](file:///c:/TRAE/DeepSeek-Harness-Rust/deepseek-harness/packages/session/tool-session-control/src/index.ts)：禁止向自身或已归档/子代理私密会话跨投递，抛出对应 `SESSION_MESSAGE_SELF` / `SESSION_MESSAGE_ARCHIVED` / `SESSION_MESSAGE_SUBAGENT_OWNED`）。

### 3. 新建 `crates/dsh-ssh`（对齐 `ssh`, `fs-ssh`, `subprocess-ssh`, `sandbox-ssh`, `ssh-helper-runtime`）

- **OpenSSH ControlMaster 复用**：生成受控临时 `ControlPath` Socket，携带 `-o ControlMaster=auto -o ControlPersist=300 -o BatchMode=yes` 与交互式 askpass 通道（UI 桥接可参考 [opencode-rune/plugins/ssh/init.luau](file:///c:/TRAE/DeepSeek-Harness-Rust/opencode-rune/plugins/ssh/init.luau) 状态机 `started`/`attempt`/`prompting` 避免弹窗并发覆盖）。
- **远端 Helper 引导与认证**：在远端 `$HOME/.dsh/helpers/` 检查并上传静态/轻量 helper（SHA-256 摘要校验），通过标准输入输出建立多路复用通道并提供心跳租约（`lease_ttl`）。
- **Provider 透明替换**：为激活 SSH 目标的 `Workspace` 注入隔离 `Scope`，将该作用域下的 `FsProvider`、`SubprocessProvider`、`SandboxProvider`（远端可用时调用远端 Landlock）全部无缝替换为 `Ssh*Provider`，使 `read`、`write`、`grep`、`bash`、`lsp`、`worktree` 无需修改任何工具上层逻辑即可远程执行。

---

## Phase 6 验收测试用例清单

1. **v0–v3 迁移兼容性套件**：使用原版 `deepseek-harness` 冻结的 `v0`/`v1`/`v2`/`v3` 测试日志执行全链迁移到 `v4`，断言 `derive_messages()` 输出与 `hash(events)` 逐字段等价。
2. **FTS5 与 Fuzzysort 一致性**：导入 1,000 个跨工作区测试会话（含中英文与 DIACRITICS 字符），校验首屏 `session_search` 响应 < 30ms、排序名次及 `more` 折叠计数与 `opencode-search` 完全匹配。
3. **Wire `dsh_session_log` 断线重传测试**：Mock 服务器在第 1 个请求返回 `429` 或中途断开，验证第 2 次请求**不推进** `delivery-accepted` 水位并重传未确认片段；当收到 HTTP 200 后记录 `throughSeq`，第 3 次请求仅发送增量尾巴。
4. **SSH 透明执行集成**：针对本地 Loopback OpenSSH server（或 Docker 容器 sshd），验证新建 SSH workspace 后执行 `bash("pwd && hostname")`、`edit`、`grep` 均真正在远端文件系统生效且本机 `taskkill`/`kill` 能回收远端进程组。
