# 11 对齐收尾交接（handover）

日期：2026-12-01。基线：`dsh-rs/master`（紧接 `efbcf80` 之后），上游规范 `../deepseek-harness@4b399c39a6`。

## 本轮全部已合入 `master`

| commit / merge | 内容 |
| --- | --- |
| `651009c` `merge: record scope exclusions in AGENTS.md` | 正式排除 `client/*`、`host/*` 桌面件、未移植 `experimental/*`、`computer-use`/`cua*`、`test-support/*` 与外部 subagent provider |
| `096c050` `merge: align MCP image persistence projection` | `AttachmentStore::save_images` 整批原子校验落盘、`LlmResolvedModelInfo.input_modalities`、`McpProxyTool` 图片持久化投影 |
| `9e75580` `merge: align pi-ai image offload and placeholder projection` | `offloaded_image_prefix_count`、`IMAGE_OFFLOAD_REQUIRED`、三条协议与 `extract_text` 省略占位符 |
| `0f28e6a` `merge: align pi-ai replay native signatures` | SSE 捕获 `signature_delta` / `redacted_thinking` / `textSignature`，三条协议恢复原生签名并安全降级 |
| `9c233fb` `merge: fix UTF-8 BOM and multibyte panic in app-boot patch scanner` | 修复 `patch.rs` 剥离 `\u{feff}` 与多字节 UTF-8 步进 panic |
| `3275703` `merge: add 10-package-parity-audit.md` | 完成 55 个上游包组对照审计表 |
| `ada8d90` `merge: expand cordis-host-runner service bridges` | 新增 `llm`、`storage`、`workspaceRegistry`、`skills`、`credentials`、`systemPrompt.addSection` 同步桥接 |
| `255c2a8` `merge: expose sessions, fs, and attachments in cordis-host-runner` | 新增 `sessions`、`fs`、`attachments` 同步桥接 |
| `e01ba8d` `merge: add cross-runtime Node consumer smoke script` | `scripts/cross-runtime-smoke.mjs` 用上游 TS 源码消费 Rust `ReplayEnvelope` v2 与 `session.v4.jsonl.zstd` |
| `312052f` `merge: add async service bridge to cordis-host-runner` | `__cordis_service_call_async` 异步桥接 `mcpManager`、`sessions.resume`/`flush`、`tools.execute` |
| `2edb955` `merge: align per-agent PTC reset(agent) granularity` | `PtcRuntimeService` 按 `SessionId` 隔离 VM 并实现 `release_agent` |
| `efbcf80` `merge: add local MCP image E2E and live mid-stream abort test` | `stdio_mcp_persists_image_and_attaches_durable_ref` 与 `live_mid_stream_abort_terminates_cleanly` |

## 门禁与实测证据
- 所有代码合入前均在各自隔离 worktree 通过全量 workspace 门禁：`cargo clippy --offline --workspace --all-targets -- -D warnings`、`cargo test --offline --workspace`、`cargo test --offline --workspace --doc`。
- 实网/跨宿主验证：
  - `deepseek-official` 与 `opencode-go-1`（`openai-responses`）无头对话均返回 `pong` 并写入 `session.v4.jsonl.zstd`；
  - `live_mid_stream_abort_terminates_cleanly` 实网流式取消通过；
  - `node scripts/cross-runtime-smoke.mjs` 上游消费冒烟通过。

## 仅剩外部环境/既定边界限制项
- 内部 DeepSeek Files API（`expires_after` 协议；公网 `api.deepseek.com/v1/files` 要求 OpenAI `purpose`）、线上 `429 retry-after`、真实第三方 OAuth 浏览器授权；
- 浏览器端动态插件 client half（`client/*` 已排除）及无界 Node Cordis `Context`；
- 凭证 watcher（刻意不移植）与新版桌面端 PTC 二进制 diff（本地安装版为旧版 `0.2.2-rc.5`）。
