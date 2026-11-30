# 10 上游包组逐组对齐审计表（Package Group Parity Audit）

日期：2026-12-01。基线：`dsh-rs/master` (`9c233fb`) vs `../deepseek-harness@4b399c39a6`（55 个 group / 397 个上游目录）。

本表响应 `09-remaining-verification.md` 第 C 节“按上游 group 输出已对齐/部分/未开始/排除对照表”。状态判定严格遵循 `AGENTS.md` Full Alignment Standard：
- **已对齐**：有源码对应、keyless 契约测试与跨宿主/真实消费者冒烟（或等价本机闭环）。
- **部分对齐**：已有实现与单元/契约测试，但缺 live 服务端/真实消费者冒烟或已知子面未补全。
- **排除**：按 `AGENTS.md` *Excluded Upstream Scope* 正式排除（`client/*`、`host/*` 桌面件、未移植 `experimental/*`、`computer-use`、`test-support/*`、外部 subagent provider）。
- **待排期**：在 scope 内但属于大块受限能力（如标准 JS 动态插件服务面）。

| 上游 Group（包数） | Rust 对应 Crate | 状态 | 说明与证据/缺口 |
| --- | --- | --- | --- |
| `account` (2) | `dsh-account` | 已对齐 | `deepseek-account`、`deepseek-auth`、`llm-deepseek-account`；凭据读写兼容 |
| `acp` (1) | `dsh-acp` | 已对齐 | `acp` 协议服务与工具桥 |
| `api` (9) | `dsh-api`, `dsh-gateway` | 已对齐 | session/workspace/settings/remotes/job/terminal controller 与 HTTP/WS 路由 |
| `attachment` (2) | `dsh-attachment` | 部分对齐 | `save_images` 批量校验与落盘已补；缺真实多图 MCP/多模态 live 冒烟 |
| `boot` (6) | `dsh-boot`, `dsh-cordis-host-runner`, `dsh-cordis-inspect`, `dsh-plugin-runtime`, `dsh-plugin-spec` | 部分对齐 | `cordis.patch.yml`（含 UTF-8 BOM 修复）、`ConfigEditor` live-apply；标准 JS 动态插件为固定 adapter 集合（#5 单独排期） |
| `browser-use` (1) | `dsh-browser-policy` | 已对齐 | 策略层移植（参考 `opencode-rune`） |
| `bundle` (6) | `dsh-headless`, `dsh-sdk` | 已对齐 | `headless` / `sdk-app` / `sdk-minimal`；`client/*` bundle 排除 |
| `client` (79) | — | 排除 | GUI 客户端（Rust 仅产 `dsh` CLI） |
| `compaction` (5) | `dsh-compaction` | 已对齐 | `compaction`、`compaction-basic`、`compaction-image-offload`、`command-compact` |
| `computer-use` (1) | — | 排除 | CUA 桌面操控驱动，CLI/headless 范围外 |
| `connector` (9) | `dsh-connectors` | 部分对齐 | 账号与通用连接器面已对齐；各第三方 IM 平台真实回调未做 live 冒烟 |
| `context` (7) | `dsh-context` | 已对齐 | `agent-instructions`、file/session/time/tmux context 与 plan-mode 懒绑定 |
| `core` (10) | `dsh-agent`, `dsh-agent-loop`, `dsh-scope`, `dsh-session`, `dsh-system-prompt`, `dsh-tools`, `dsh-ptc-runtime` | 已对齐 | 工具管道、审批端口、PTC、系统提示词 waterfall、`include_str!` 契约测试 |
| `credentials` (3) | `dsh-credentials`, `dsh-authorization` | 已对齐 | `.credentials.yaml` 跨进程锁与 span 保留写、attempt-bound 授权核心；watcher 刻意不移植 |
| `deliverables` (3) | `dsh-deliverables` | 已对齐 | file-references、tool-present、workspace-changes |
| `document` (2) | `dsh-office-preview` | 已对齐 | `office-kit` 预览能力 |
| `experimental` (59) | `dsh-forge`, `dsh-hooks`, `dsh-speech`, `dsh-webhook`, `dsh-worktree`, `dsh-terminal`, `dsh-generative-ui` | 部分移植 / 其余排除 | 已保留 forge/hooks/speech/webhook/worktree/terminal；liveshare/inspector/timeline/ralph 等正式排除 |
| `extensions` (6) | `dsh-cordis-host-runner` | 部分对齐 | host 扩展加载与生命周期；受限于 #5 固定服务面 |
| `feedback` (2) | — | 排除 | 桌面反馈 UI / 诊断上报 |
| `fs` (8) | `dsh-fs` | 已对齐 | `fs`、`fs-local`、`fs-sandbox`、`tool-fs`、`tool-fs-search` 与 `render.rs` 契约 |
| `goal` (4) | `dsh-goal` | 已对齐 | `/goal` 长程目标状态机 |
| `guard` (2) | `dsh-tools`, `dsh-sandbox` | 已对齐 | pre/post tool 守卫与审批端口 |
| `host` (11) | `dsh-host`, `dsh-gateway` | 部分移植 / 桌面件排除 | `webserver`、`plugin-inventory` 等 CLI 所需已对齐；`authentication-desktop`、`frontend-static` 等桌面件排除 |
| `identity` (1) | `dsh-util` / `dsh-account` | 已对齐 | 设备/身份标识 |
| `interaction` (6) | `dsh-commands`, `dsh-interaction` | 已对齐 | 命令注册与 `ask_user` 交互 |
| `jobs` (3) | `dsh-api`, `dsh-schedule` | 已对齐 | 后台任务控制与状态投影 |
| `llm` (9) | `dsh-llm`, `dsh-llm-deepseek`, `dsh-llm-pi-ai`, `dsh-deepseek-extensions` | 部分对齐 | chat completions (`deepseek-official`) 与 `openai-responses` (`opencode-go-1`) 已 live 通过；pi-ai 图像超额替换与 replay 签名已补（缺对应 live 冒烟）；Files API 仅 mock 通过（`api.deepseek.com` 为 OpenAI `purpose` 语义，非内部 Files 端点） |
| `lsp` (3) | `dsh-lsp` | 已对齐 | LSP 客户端与诊断投影 |
| `mcp` (4) | `dsh-mcp` | 部分对齐 | 生命周期、OAuth 凭据/交互/RPC、图片持久化投影已完成；缺真实第三方 OAuth 与图片 MCP 服务端 live 冒烟 |
| `plan` (1) | `dsh-context` | 已对齐 | `plan-mode` 懒绑定与动态节 |
| `preset` (3) | `dsh-preset` | 已对齐 | preset registry 与 persona |
| `ptc-runtime` (2) | `dsh-ptc-runtime` | 部分对齐 | 源码对齐与 keyless 契约测试通过；安装版桌面二进制文本较旧，缺安装版 diff |
| `sandbox` (4) | `dsh-sandbox` | 已对齐 | bwrap/Landlock/Windows ACL 与策略层 |
| `schedule` (2) | `dsh-schedule` | 已对齐 | 定时任务调度 |
| `sdk` (3) | `dsh-sdk` | 已对齐 | SDK server 与 protocol |
| `session` (23) | `dsh-session`, `dsh-session-format`, `dsh-session-projection`, `dsh-session-persistence-jsonl`, `dsh-session-persistence-sqlite` | 已对齐 | v4 schema、v0→v4 迁移、JSONL.zstd 与 SQLite 持久化、共享 cell 投影 |
| `session-query` (4) | `dsh-session-query`, `dsh-session-query-sqlite` | 已对齐 | 5 个 renderer 已通过上游消费者冒烟 |
| `settings` (1) | `dsh-settings` | 部分对齐 | `SettingsForms` + `ConfigEditor` live-apply 契约与单测通过；缺独立 CLI live 冒烟 |
| `shell` (10) | `dsh-tool-shell` | 已对齐 | bash/pwsh、持久会话、输出截断与 spill、`render.rs` 契约 |
| `skill` (5) | `dsh-skill` | 已对齐 | skill 发现、解析与 `render.rs` 契约 |
| `spill` (3) | `dsh-fs`, `dsh-tool-shell` | 已对齐 | 大输出落盘与截断提示 |
| `ssh` (5) | `dsh-ssh` | 已对齐 | SSH 远端连接与执行 |
| `storage` (4) | `dsh-storage`, `dsh-storage-domain`, `dsh-storage-sqlite` | 已对齐 | 领域存储与 SQLite 后端 |
| `subagent` (9) | `dsh-subagent` | 部分对齐 | fork 前缀、生命周期事件、drain 已对齐；外部 subagent provider（ACP/Claude Code/Codex/DSH SDK）维持排除 |
| `subprocess` (3) | `dsh-subprocess` | 已对齐 | 跨平台进程树与信号处理 |
| `team` (2) | `dsh-team` | 已对齐 | `schemas_for_session` 工具可见性与执行拒绝 |
| `telemetry` (1) | `dsh-telemetry` | 已对齐 | OTEL 遥测导出 |
| `terminal` (2) | `dsh-terminal` | 已对齐 | PTY/终端与 256 KiB 结果上限 |
| `test-support` (8) | — | 排除 | 上游测试基建（非产品代码） |
| `todo` (1) | `dsh-tools` / `dsh-context` | 已对齐 | 任务列表工具与状态 |
| `typert` (4) | `dsh-gateway`, `dsh-api` | 已对齐 | RPC 传输与服务注册 |
| `util` (24) | `dsh-util` | 已对齐 | 原子写、ID、错误、路径、YAML/JSON 工具 |
| `web` (5) | `dsh-web` | 已对齐 | web fetch / search / tool |
| `workflow` (3) | `dsh-workflow-ptc` | 已对齐 | PTC workflow 编排 |
| `workspace` (1) | `dsh-api`, `dsh-fs` | 已对齐 | 工作区解析与文件枚举 |
