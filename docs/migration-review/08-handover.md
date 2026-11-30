# 08 对齐进度交接（sleeping handover）

日期：2026-11-30。当前 master 干净、三项门禁全绿（test 142 个 result 全 ok、clippy -D warnings、doc tests）。

## 本轮已合入 master

| commit | 内容 |
| --- | --- |
| merge: mcp instruction byte check | eager 与 reconnect 共用同一份 `maxInstructionBytes` 校验 helper |
| align(tools): approve an ask decision through a registered port | `PreToolDecision::Ask`、`ToolApprovalPort`（dsh-tools 定义，sandbox 实现并注册）、`ApprovalError` 三种错误码 |
| merge: subagent lifecycle events and drain coverage | `subagent/start`/`end` 上游字段与 `stopReason` 映射；`drain_descendants` 顺序与幂等测试 |
| align(mcp): replace connections only after a confirmed close… | 连接代际、共用重试额度、`outputSchema`、`toolLoading`/`maxInstructionBytes`/`catalogDescriptionMaxLength` |
| align(pi-ai): classify quota and context-window failures… | `QUOTA` / `CONTEXT_WINDOW_EXCEEDED` 分类器（逐字对齐上游正则） |
| align(system-prompt): give the assemble waterfall an error channel | waterfall 值类型改 `Result`；working-directory 改为 assemble 监听者（含 6 项行为测试） |
| align(tools): thread the call context and finish the decision surface | 调用上下文穿透、post 的 accept/block、结果 `value`/`error{message,info}` |
| align(projection): validate client views… | `view_of` 返回 `Result`，事件 feed 发布前校验 |
| align(subagent): seed forks from the full prefix… | fork 用完整事件前缀、继承 reasoning/maxTokens、preset 回退、descriptor v3 |
| align(pi-ai): …model key, protocol name, and token cap | `input` 键、`openai-completions` 主名、token 上限语义 |
| 更早：session-projection 共享 cell、PTC 调用管理器、MCP 命名与内容投影等 | 见 git log |

## 最后一条（已合入）

- `q-piai-replay2` @ `wt-pi-ai-replay`：新增 `replay.rs`（v2 envelope 生成/校验/降级）与 `image_policy.rs`
  （目录字节/数量/像素/单边限制、`requestImageMaxDimension` 覆盖），已合并并跑过全量门禁。
  **仍属部分对齐**：replay 未恢复上游 native signature 字段；图像超额只计算卸载数量，未实现“替换最旧图像”。

## 未开工（按优先级）

1. **MCP OAuth 交互层**：durable `oauth_credentials.rs`/`oauth_options.rs` 与 `modify_record` 已合入；
   剩余浏览器授权、发现、动态注册、授权码交换、token refresh、凭证变化触发代际重建。
2. **MCP 图片持久化投影**、服务端指令的其它边界。
3. **pi-ai catalog 余项**：route-level `compat` gates 与 per-model wire-protocol dispatch。
4. 上述之外，AGENTS.md 的 Known Limitations 已如实保留。

## 新增已完成

- `align-team-oauth-credentials`：MCP OAuth durable credential layer（merge `01c50df`）。
- `align-team-piai-catalog`：pi-ai catalog 数据与继承合并（merge `2a5ed3e`）。
- `align-codex-piai-compat`：typed compat gates/diagnostics 与 per-model protocol dispatch（merge `3a62de0`），53 项包测试与全量门禁通过，两条 live route 回归 `pong`。

## 进行中

- `align-codex-oauth-api`：在已合入的 OAuth core 上补 manager start/cancel/sign-out、状态 authorization 投影、API RPC 与 connector account operation。

## 新增已完成

- `align-codex-oauth-interaction`：authorization service、OAuth attempt/discovery/registration/callback/exchange/refresh、public callback、manager/transport/generation 集成（merge `0a02d6e`）；144 个 workspace test result 全 ok，两条 live route 回归 `pong`。

## 流程约定（本轮踩坑后固化）

- 写入方一律在自己的 worktree + 分支；主仓 master 只做合并。
- **合并前必须在 worktree 跑 `cargo test --offline --workspace`**，不能只看子代理自报的 crate
  （`da4f2b6` 就是省了这步导致的返工）。
- 子代理任务书必须写明：可改文件清单、上游 file:line、禁止 git 写操作、不确定就停。
- 提交信息直接用 `-m`；不要把信息写进文件再 `git add -A`（`a5c527a`）。
- 测试里的无限循环服务端必须可终止，跑门禁前检查残留 `e2e_mock_sse*` 进程（曾锁住 exe 导致 `LNK1104`）。

## 清理提示

`git worktree list` 里有 9 个已完成分支的 worktree，确认分支已合并后可
`git worktree remove ../wt-<name>` 回收磁盘，并清理各自 `target/`。
