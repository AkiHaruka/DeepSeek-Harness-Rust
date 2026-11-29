# 06 模型输入输出分布对齐复审

复审日期：2026-11-29。Rust 基线为 `dsh-rs@7ca677bc65308b6933b1a29c79f614e899c00c13`，上游基线为 `deepseek-harness@4b399c39a6d1479cd84ca591b4d7c88e24d38a96`。本轮为只读源码审计，未修改被跟踪文件、未提交；补充执行了 WSL 聚焦检查与测试。

技能目录中没有专门匹配“TypeScript→Rust 逐字迁移审计”的技能，因此采用上游源码、Rust 源码、现有测试和提交记录逐项对照。`migrate-to-rust` 偏向迁移实施，`reverse-engineer-anything` 明确跳过普通源码架构分析。

## 结论摘要

| 编号 | 优先级 | 范围 | 当前结论 | 主要影响 |
| --- | --- | --- | --- | --- |
| A1 | P0 | 工具返回文本与内置工具 | 已确认多项逐字和语义偏差 | 直接改变模型输入分布、失败恢复和工具调用目标 |
| A2 | P0 | DeepSeek Wire / Replay | 已确认图片、tool 投影、配对校验、thinking 默认值和错误状态机缺口 | 图片静默丢失、非法历史直达 provider、重试与持久化行为漂移 |
| A3 | P1 | 动态 System Prompt / Compaction | admission、retirement、compaction 后重建尚未移植 | 动态工具和模式切换后模型继续使用旧指令 |
| A4 | P1 | SDK / Web / 插件运行时 | `sdkSessionActivation` 已修复；默认 SDK Schedule、Settings、Connectors、Cordis 插件 API 仍有缺口 | 定时续跑、设置页、连接器和标准动态插件行为不完整 |
| A5 | P2 | Linux / WSL | HEAD 聚焦检查通过；全 workspace/release 尚未在 HEAD 独立复跑；发现平台行为差异 | 沙箱降级、PTY 信号、bash 启动和退出码与上游不同 |

前期迁移记录中的两项结论需要更新：`sdkSessionActivation` 本身已补齐；Web 外围 RPC 名称虽已注册，但 Settings 与 Connectors 的实际 wire contract 仍是简化实现或 stub。

## A1 工具返回文本与内置工具

### P0-1 bash / pwsh 退出码、超时、stderr 和截断契约

- Rust 无 Jobs 分支将 stdout/stderr 直接拼接，总是返回 `exit_code=N\n...`，非零退出标为工具错误，超时返回错误文本：[shell.rs:452–516](../../packages/shell/shell/src/lib.rs#L452-L516)。
- Rust Jobs 分支同样返回 `exit_code=...`，超时提升文本为 `Foreground command timed out ... was promoted ...`：[shell.rs:543–580](../../packages/shell/shell/src/lib.rs#L543-L580)。
- Jobs 只有 512 KiB 合并环形缓冲，超量静默淘汰旧字节：[subprocess.rs:25](../../packages/subprocess/subprocess/src/lib.rs#L25)、[subprocess.rs:141–165](../../packages/subprocess/subprocess/src/lib.rs#L141-L165)。
- 上游非零退出是正常结果；stdout 后跟独立 `[stderr]` 段；空输出为 `(no output)`；仅非零追加 `[exit code: N]`；截断追加 `[output truncated; full output: ...]`；提升文本为 `[still running after ...ms; moved to background job ...]`：[render.ts:28–65](../../../deepseek-harness/packages/shell/tool-bash/src/render.ts#L28-L65)、[render.ts:77–81](../../../deepseek-harness/packages/shell/tool-bash/src/render.ts#L77-L81)。
- Rust 默认超时 60 秒，上游默认 120 秒、上限 600 秒：[shell.rs:26–51](../../packages/shell/shell/src/lib.rs#L26-L51)、[bash-local/index.ts:100–106](../../../deepseek-harness/packages/shell/bash-local/src/index.ts#L100-L106)。

优先实现共享 canonical renderer；非零退出保持 `is_error=false`；增加每流上限、spill 和丢失提示；默认超时改为 120 秒并限制最大 600 秒。

### P0-2 read 封装、参数校验和字节窗口

- Rust 将 `offset=0` 修正为 1、将超限 `limit` 钳制；上游要求正整数并报错：[tool_fs.rs:214–225](../../packages/fs/fs/src/tool_fs.rs#L214-L225)、[read.ts:55–60](../../../deepseek-harness/packages/fs/tool-fs/src/read.ts#L55-L60)。
- Rust 使用右对齐行号加 tab 和 `[Showing lines ...]`；上游使用 `<path>/<type>file</type>/<content>` 封装和 `(End of file - total N lines)` 等脚注：[tool_fs.rs:275–297](../../packages/fs/fs/src/tool_fs.rs#L275-L297)、[read-render.ts:172–189](../../../deepseek-harness/packages/fs/tool-fs/src/read-render.ts#L172-L189)。
- Rust 允许首个超字节上限的行完整输出；上游首个超限行也不保留：[tool_fs.rs:283–289](../../packages/fs/fs/src/tool_fs.rs#L283-L289)、[read-render.ts:86–103](../../../deepseek-harness/packages/fs/tool-fs/src/read-render.ts#L86-L103)。
- 单行截断后缀分别为 `... [line truncated]` 与 `... (line truncated to N chars)`：[tool_fs.rs:276–278](../../packages/fs/fs/src/tool_fs.rs#L276-L278)、[read-render.ts:69–70](../../../deepseek-harness/packages/fs/tool-fs/src/read-render.ts#L69-L70)。

默认 2000 行、2000 字符、51,200 字节已对齐；剩余差异集中在严格参数、完整封装、字节预算和 footer。

### P0-3 apply_patch 摘要与数据完整性

- Rust 提示声称整 patch 先预检、拒绝不改盘；实现按顺序立即写入，后续 hunk 失败时此前操作已经落盘：[tool_fs.rs:167–173](../../packages/fs/fs/src/tool_fs.rs#L167-L173)、[tool_fs.rs:581–648](../../packages/fs/fs/src/tool_fs.rs#L581-L648)。
- schema 声明 `*** Move to:`，实现没有 move 分支：[tool_fs.rs:533–539](../../packages/fs/fs/src/tool_fs.rs#L533-L539)。
- Rust 成功摘要为 `Applied patch:\nA ...`：[tool_fs.rs:653](../../packages/fs/fs/src/tool_fs.rs#L653)。
- 上游成功摘要为 `Success. Updated the following files:`，空 patch 为 `Success. No operations in patch.`；部分停止报告 `Patch stopped after X of Y operations.`、`Completed:`、`Failed:`、`Outcome unknown:`、`Not executed:`：[apply-patch-output.ts:93–127](../../../deepseek-harness/packages/fs/tool-fs/src/apply-patch-output.ts#L93-L127)。

此项同时是数据完整性风险。应先实现 parse → plan → preflight → commit，再移植 canonical renderer；move 完整实现前从 schema 和提示移除该声明。

### P0-4 skill 内容包装

- Rust 返回 pretty JSON，字段为 `name/description/path/instructions`：[skill.rs:249–263](../../packages/skill/skill/src/lib.rs#L249-L263)。
- 上游返回 `<skill_content name="...">`、`<skill_resources>`、`<skill_instructions>`：[tool-skill/index.ts:173–185](../../../deepseek-harness/packages/skill/tool-skill/src/index.ts#L173-L185)。
- Rust 错误为 `skill not found: {name}`；上游使用 `SKILL_NOT_FOUND` / `SKILL_NOT_MODEL_INVOCABLE`，并执行名称与模型可调用校验：[skill.rs:280–296](../../packages/skill/skill/src/lib.rs#L280-L296)、[tool-skill/index.ts:139–168](../../../deepseek-harness/packages/skill/tool-skill/src/index.ts#L139-L168)。

### P0-5 wait_agent 工具语义

- Rust 要求目标 `agent`，等待某个子代理完成当前 turn，并返回 `timedOut/status/reply`：[control.rs:1244–1288](../../packages/subagent/subagent/src/control.rs#L1244-L1288)。
- 上游没有目标参数，等待调用 agent 的下一步输入，包括消息、完成通知和用户 steering；只返回 `{ timedOut }`，范围 10,000–3,600,000 ms：[wait-agent.ts:90–115](../../../deepseek-harness/packages/subagent/tool-subagent-control/src/wait-agent.ts#L90-L115)。

同名工具当前调用目标和返回解释均不同，应优先重写为 inbox 等待契约。

### P0-6 ask_user_question 超时

- Rust 超时返回错误 `user question timed out`：[interaction.rs:111–115](../../packages/interaction/interaction/src/lib.rs#L111-L115)。
- 上游超时返回成功 pending 值，包含 `pending:true`、`callId` 和 `No answer batch arrived before the timeout...`：[timed.ts:154–193](../../../deepseek-harness/packages/interaction/tool-ask-user/src/timed.ts#L154-L193)。

应实现 timed pending 结果和晚到 answer 恢复路径，并对齐 timed 参数、唯一 question id 和 skip 语义。

### P1 工具面

- `glob/grep`：空结果和 capped footer 不同；Rust 在恰好达到上限时也标记 truncated，且没有完整结果 spill locator：[tool_search.rs:231–239](../../packages/fs/fs/src/tool_search.rs#L231-L239)、[tool_search.rs:462–486](../../packages/fs/fs/src/tool_search.rs#L462-L486)；上游见 [glob.ts:237–254](../../../deepseek-harness/packages/fs/tool-fs-search/src/glob.ts#L237-L254)、[grep.ts:217–232](../../../deepseek-harness/packages/fs/tool-fs-search/src/grep.ts#L217-L232)。
- `terminal`：Rust 主要返回 pretty JSON，`maxResultBytes` 未统一作用于 open/send/read/list；上游统一 256 KiB 完整结果 cap 和 canonical renderer：[tools.rs:68](../../packages/terminal/terminal/src/tools.rs#L68)、[tools.rs:128–138](../../packages/terminal/terminal/src/tools.rs#L128-L138)、[tool-terminal/render.ts:106–176](../../../deepseek-harness/packages/experimental/tool-terminal/src/render.ts#L106-L176)。
- `schedule`：create 的 `target/rrule/title` required 约束不完整；Rust 输出 `spec`，上游输出 `timing`；subagent 拒绝的 error/pending 路由不同：[schedule.rs:763–775](../../packages/schedule/schedule/src/lib.rs#L763-L775)、[schedule.rs:800–855](../../packages/schedule/schedule/src/lib.rs#L800-L855)、[tool-schedule/index.ts:261–324](../../../deepseek-harness/packages/schedule/tool-schedule/src/index.ts#L261-L324)。
- `session-query`：Rust 暴露 cursor/limit 并合并 trace 工具；上游 cursor-free，且有独立 `session_event_trace`：[tools.rs:283–300](../../packages/session-query/session-query/src/tools.rs#L283-L300)、[tools.rs:501–549](../../packages/session-query/session-query/src/tools.rs#L501-L549)、[tool-session-query/index.ts:46–106](../../../deepseek-harness/packages/experimental/tool-session-query/src/index.ts#L46-L106)。
- `repeat-tool-reminder`：Rust 按 Session 计数并在下一步追加 reminder；上游按 Agent 计数、post-execute 写入 additional context，用户插话重置。详细字段和结束段也不同：[compaction.rs:1041–1117](../../packages/compaction/compaction/src/lib.rs#L1041-L1117)、[repeat-tool-reminder/index.ts:77–85](../../../deepseek-harness/packages/guard/repeat-tool-reminder/src/index.ts#L77-L85)。
- `tool-result-pruner`：默认阈值和 Unicode code-point 计数已对齐；marker 分别为 `[... pruned N chars ...]` 与固定 `[... tool result middle pruned ...]`：[compaction.rs:337–345](../../packages/compaction/compaction/src/lib.rs#L337-L345)、[config.ts:7–14](../../../deepseek-harness/packages/compaction/compaction-tool-result-pruner/src/config.ts#L7-L14)。
- `team_task_*`：Rust list 无过滤/分页，返回 `ownerId/ownerName`；上游支持 status/owner/unowned/ready/cursor/limit、`nextCursor` 和统一 `owner` 投影；工具注册条件也不同：[agent-team.rs:1081–1084](../../packages/team/agent-team/src/lib.rs#L1081-L1084)、[agent-team.rs:1177–1239](../../packages/team/agent-team/src/lib.rs#L1177-L1239)、[tool-agent-team/index.ts:79–183](../../../deepseek-harness/packages/team/tool-agent-team/src/index.ts#L79-L183)。
- `image-offload`：agent request-error 路径已存在；缺 upstream 的 `compaction/summary-error` 恢复监听器：[compaction.rs:1243–1289](../../packages/compaction/compaction/src/lib.rs#L1243-L1289)、[compaction-image-offload/index.ts:25–40](../../../deepseek-harness/packages/compaction/compaction-image-offload/src/index.ts#L25-L40)。

## A2 DeepSeek Wire 序列化与 Replay

### P0 请求体

1. **图片静默丢弃**：Rust user/tool-result 只序列化 text，Image/File/Other 被忽略：[serialize.rs:250–259](../../packages/llm/llm-deepseek/src/serialize.rs#L250-L259)。上游为每张图生成 `requestImageHandleText` 加 base64 或 `file_id`：[serialize.ts:66–79](../../../deepseek-harness/packages/llm/llm-deepseek/src/serialize.ts#L66-L79)。Rust 仍向 Flash advertise image，但请求没有图片准备、Files API 或 file-id 路径。
2. **Developer/tool 更新缺路由能力投影**：Rust 对所有模型发送 developer system update；上游按 `toolUpdate` 能力删除 unsupported developer、重建 addition-only 声明历史、解析 deferred 工具：[runtime.rs:102–113](../../packages/llm/llm/src/runtime.rs#L102-L113)、[serialize.rs:127–151](../../packages/llm/llm-deepseek/src/serialize.rs#L127-L151)、[content.ts:366–435](../../../deepseek-harness/packages/llm/llm/src/content.ts#L366-L435)。
3. **Tool call/result 配对校验和重排缺失**：Rust 只做同角色 merge；上游检查重复 call id、孤立 result、立即 result、尾部 unresolved，并将 user 内 tool_result 稳定前移：[serialize.rs:166–177](../../packages/llm/llm-deepseek/src/serialize.rs#L166-L177)、[serialize.ts:131–146](../../../deepseek-harness/packages/llm/llm-deepseek/src/serialize.ts#L131-L146)。
4. **不支持内容被静默吞掉**：Rust 对未知 developer/user/assistant 块使用空 match 分支；上游统一返回 `UNSUPPORTED_CONTENT`：[serialize.rs:146](../../packages/llm/llm-deepseek/src/serialize.rs#L146)、[serialize.rs:257](../../packages/llm/llm-deepseek/src/serialize.rs#L257)、[serialize.rs:298](../../packages/llm/llm-deepseek/src/serialize.rs#L298)、[serialize.ts:37](../../../deepseek-harness/packages/llm/llm-deepseek/src/serialize.ts#L37)。
5. **Thinking 默认值和校验相反**：Rust 缺省 `off` 且接受任意字符串；上游缺省 `high`，thinking=disabled 时为 `off`，只接受 off/low/high/max：[serialize.rs:189–207](../../packages/llm/llm-deepseek/src/serialize.rs#L189-L207)、[serialize.ts:147–156](../../../deepseek-harness/packages/llm/llm-deepseek/src/serialize.ts#L147-L156)。

### P0 流、错误与持久化

1. **错误分类改变重试**：Rust in-band 只识别 rate/auth/invalid；上游还识别 QUOTA 和 CONTEXT_WINDOW_EXCEEDED。HTTP 分类规则也宽泛不同：[translate.rs:221–236](../../packages/llm/llm-deepseek/src/translate.rs#L221-L236)、[transport.ts:34–47](../../../deepseek-harness/packages/llm/llm-deepseek/src/transport.ts#L34-L47)、[error.ts:141–160](../../../deepseek-harness/packages/llm/llm/src/error.ts#L141-L160)。
2. **Refusal 丢 usage**：Rust 在 message_stop 直接返回 refusal；上游先 yield usage 再 throw：[translate.rs:539–541](../../packages/llm/llm-deepseek/src/translate.rs#L539-L541)、[translate.ts:157–161](../../../deepseek-harness/packages/llm/llm-deepseek/src/translate.ts#L157-L161)。
3. **SSE 字段校验过宽**：Rust 将缺失或类型错误的 text/thinking/signature/input 当空串或 `{}`，忽略非法 usage；上游要求 safe integer、object、required string 和非负 usage：[translate.rs:257–353](../../packages/llm/llm-deepseek/src/translate.rs#L257-L353)、[translate.ts:30–88](../../../deepseek-harness/packages/llm/llm-deepseek/src/translate.ts#L30-L88)。
4. **Pre-stream 错误没有 assistant attempt**：Rust serialize/HTTP 错误直接进入 request-error；上游形成 finish(error/aborted) 和可持久化 attempt：[agent-loop.rs:543–580](../../packages/core/agent-loop/src/lib.rs#L543-L580)、[agent.ts:470–553](../../../deepseek-harness/packages/core/agent-loop/src/agent.ts#L470-L553)。
5. **assistant/message append 失败后仍执行工具**：[agent-loop.rs:764–819](../../packages/core/agent-loop/src/lib.rs#L764-L819)；上游 settle 抛错并终止 tool dispatch：[assistant-stream.ts:79–109](../../../deepseek-harness/packages/core/agent-loop/src/assistant-stream.ts#L79-L109)。
6. **取消与 EOF 竞态**：Rust 只等待 stream.next()，取消与干净 EOF/terminal 相交时仍可能按正常 assistant/message 提交：[agent-loop.rs:606–633](../../packages/core/agent-loop/src/lib.rs#L606-L633)、[agent-loop.rs:759](../../packages/core/agent-loop/src/lib.rs#L759)。

### P1 Wire 细节

- `systemPromptUpdate` 按模型名 `deepseek-flash` 硬编码；上游按 catalog capability：[serialize.rs:117](../../packages/llm/llm-deepseek/src/serialize.rs#L117)、[model-info.ts:69–82](../../../deepseek-harness/packages/llm/llm-deepseek/src/model-info.ts#L69-L82)。
- context fallback 对所有模型使用 1,048,576；上游未知模型默认 1,000,000：[lib.rs:32](../../packages/llm/llm-deepseek/src/lib.rs#L32)、[defaults.ts:8](../../../deepseek-harness/packages/llm/llm-deepseek/src/defaults.ts#L8)。
- 缺 per-model maxTokens、Files defaults、图片 offload/expiry/cleanup/upload 参数：[serialize.rs:198](../../packages/llm/llm-deepseek/src/serialize.rs#L198)、[defaults.ts:4–32](../../../deepseek-harness/packages/llm/llm-deepseek/src/defaults.ts#L4-L32)。
- 显式 `is_error=false` 和 `tools=[]` 的保留规则不同：[serialize.rs:173–175](../../packages/llm/llm-deepseek/src/serialize.rs#L173-L175)、[serialize.ts:121](../../../deepseek-harness/packages/llm/llm-deepseek/src/serialize.ts#L121)。
- initial tool input 与 JSON delta 同时出现时，Rust 可能拼出非法 JSON；上游用 delta 整体替换 initial arguments：[translate.rs:349–353](../../packages/llm/llm-deepseek/src/translate.rs#L349-L353)、[translate.ts:46–63](../../../deepseek-harness/packages/llm/llm-deepseek/src/translate.ts#L46-L63)。
- Retry-After 只支持数字；上游支持 HTTP-date：[lib.rs:409–414](../../packages/llm/llm-deepseek/src/lib.rs#L409-L414)、[transport.ts:22–25](../../../deepseek-harness/packages/llm/llm-deepseek/src/transport.ts#L22-L25)。
- interrupted assistant 固定丢 replayState；上游保留已有 replayState：[agent-loop.rs:640–645](../../packages/core/agent-loop/src/lib.rs#L640-L645)、[agent.ts:498–504](../../../deepseek-harness/packages/core/agent-loop/src/agent.ts#L498-L504)。
- retry 默认延迟、jitter、可重试集合和 `llm/retry*` 持久化不同：[types.rs:69–92](../../packages/llm/llm/src/types.rs#L69-L92)、[retry-policy.ts:15–25](../../../deepseek-harness/packages/llm/llm/src/retry-policy.ts#L15-L25)。

已对齐：`flush_system_updates` 核心算法、developer wire shape、replay signature 同模型保留/跨模型丢弃、合法 SSE 文本/ reasoning/tool delta、usage 累加、premature EOF 和空响应分类。

## A3 动态 System Prompt 与 Compaction 重建

- 上游 `SectionAdmissions` 维护已提交 section、`complete`、`needsRebuild`；`compaction/summary` 置 `needsRebuild=true`，`source.reset` 清除：[projection.ts:41–62](../../../deepseek-harness/packages/core/system-prompt/src/projection.ts#L41-L62)。
- Rust 只有静态 section Vec 和字符串 assemble；agent-loop 仅在无 system head 时追加一次，之后不再更新：[system-prompt.rs:148–155](../../packages/core/system-prompt/src/lib.rs#L148-L155)、[agent-loop.rs:327–356](../../packages/core/agent-loop/src/lib.rs#L327-L356)。
- 上游普通增量用 append，重建时清空后续 system additions 并 replace 初始 head，携带 `sourceEventSeqs`：[index.ts:833–859](../../../deepseek-harness/packages/core/system-prompt/src/index.ts#L833-L859)。Rust compaction 写 typed summary 和 user replacement，但没有 system admission 消费者：[compaction.rs:811–841](../../packages/compaction/compaction/src/lib.rs#L811-L841)。
- Rust disposer 按 name 删除；同名新注册会被旧 disposer 误删，热重载存在明确竞态：[system-prompt.rs:258–272](../../packages/core/system-prompt/src/lib.rs#L258-L272)、[plugin-runtime.rs:668–683](../../packages/boot/plugin-runtime/src/lib.rs#L668-L683)。
- MCP instructions/catalog 和 plan-mode system sections 尚未迁移；plan 当前作为 user/message 每步追加：[manager.rs:208–246](../../packages/mcp/mcp-manager/src/manager.rs#L208-L246)、[context.rs:588–628](../../packages/context/context/src/lib.rs#L588-L628)。
- Luau prompt API 只有 `Prompt:AddSection(name, order, text)`，缺 interpolate/complete/replacement/retirement、函数文本和 Disposer 返回：[plugin-runtime.rs:834–850](../../packages/boot/plugin-runtime/src/lib.rs#L834-L850)。

优先移植 registration id + scope layer + SectionAdmissions + systemUpdates；agent-loop 每 attempt 提交；compaction summary 后下一 attempt 做一次完整 reset。

## A4 SDK、Web 与插件运行时

### 已修复

- `sdkSessionActivation` 已发布：[sdk/server.rs:1285–1291](../../packages/sdk/server/src/lib.rs#L1285-L1291)。
- initialize 等待 loader、`schedule/resolve-agent` barrier 和 `scheduledSessions` 共享恢复已实现：[sdk/server.rs:474–480](../../packages/sdk/server/src/lib.rs#L474-L480)、[sdk/server.rs:555–580](../../packages/sdk/server/src/lib.rs#L555-L580)。

### 仍存在

1. **内嵌默认 sdk profile 缺 Schedule 挂载**：内嵌 sdk patch 只有 sdk-app-startup 和 sdk-jsonrpc-server；上游 sdk-app 在 server 后插入 schedule 和 tool-schedule：[sdk.cordis.patch.yml:1–13](../../apps/cli/src/patches/sdk.cordis.patch.yml#L1-L13)、[sdk-app/cordis.patch.yml:86–88](../../../deepseek-harness/packages/bundle/sdk-app/cordis.patch.yml#L86-L88)。现有测试只覆盖外部上游 bundle，未覆盖内嵌默认 profile。
2. **Settings 只有同名 RPC**：Rust 自建 StoredSettings 直接读写 storage，namespace schema/default/base/secrets 为空；describe 和 write 返回形状与上游不同，openSettingsDocument 是伪成功：[settings.rs:72–92](../../packages/api/api/src/settings.rs#L72-L92)、[settings.rs:251–412](../../packages/api/api/src/settings.rs#L251-L412)、[settings-controller/index.ts:97–225](../../../deepseek-harness/packages/api/settings-controller/src/index.ts#L97-L225)。
3. **ConnectorAccounts 是 stub**：watch 输出空 operations，start 伪造 id，cancel no-op；缺真实 ConnectorAccounts registry/service 和 Web 装配：[peripherals.rs:718–785](../../packages/api/api/src/peripherals.rs#L718-L785)、[ui-connector-account/index.ts:68–151](../../../deepseek-harness/packages/client/ui-connector-account/src/index.ts#L68-L151)。
4. **plugin-runtime 是 Luau-only 自定义 façade**：只有 PascalCase Tools/Commands/Prompt/Storage/Contracts；缺 ctx.effect/on/once/provide/get/timer、inject 声明和按 registration 清理：[plugin-runtime.rs:757–950](../../packages/boot/plugin-runtime/src/lib.rs#L757-L950)、[guard.ts:695–705](../../../deepseek-harness/packages/extensions/cordis-host-runner/src/guard.ts#L695-L705)。

## A5 Linux / WSL

### HEAD 聚焦验证

环境：Ubuntu 26.04、kernel `6.18.58.1-microsoft-standard-WSL2`、x86_64、cargo/rustc `1.100.1`。`/usr/bin/bwrap` 存在，上游等价 probe 退出码 0。

已执行：

```sh
cargo check --offline --locked -p dsh-sandbox -p dsh-tool-shell -p dsh-terminal -p dsh-subprocess --all-targets
cargo test --offline --locked -p dsh-sandbox -p dsh-tool-shell -p dsh-terminal -p dsh-subprocess --all-targets --no-fail-fast
cargo test --offline --locked -p dsh-context -p dsh-lsp --all-targets --no-fail-fast
```

结果：四核心 crate `13 passed, 0 failed`；context/lsp `5 passed, 0 failed`。编译有 5 个 workspace manifest 警告和 1 个 `dsh-terminal` 未使用依赖警告。强制隐藏 bwrap 后，既有 Landlock 测试在默认 `TMPDIR=/tmp` 下失败，因为 outside 文件位于双方都明确授予的宿主 /tmp；改 `TMPDIR=/home/shen_` 后通过。该失败来自测试夹具跨 backend 假设。

全 workspace、release 和上游 TS/native 测试尚未在 HEAD 独立复跑；[验证文档:84–88](05-verification-and-release.md#L84-L88) 的全量记录对应更早提交。

### P1 平台行为差异

- bwrap 缺 `--unshare-pid`、`--die-with-parent`，且始终 tmpfs /tmp；上游只在 workspace-write 挂 tmpfs：[os.rs:295–320](../../packages/sandbox/sandbox/src/os.rs#L295-L320)、[profiles.ts:16–21](../../../deepseek-harness/packages/sandbox/sandbox-local/src/profiles.ts#L16-L21)。
- bwrap 只查 PATH，不做功能 probe；上游失败后落 Landlock，全部不可用报 `SANDBOX_UNAVAILABLE`：[os.rs:155–169](../../packages/sandbox/sandbox/src/os.rs#L155-L169)、[index.ts:553–581](../../../deepseek-harness/packages/sandbox/sandbox-local/src/index.ts#L553-L581)。
- Landlock 固定 ABI V5，授权根打开失败静默跳过；上游按 ABI 降级并对打不开的 root 退出 125：[os.rs:384–404](../../packages/sandbox/sandbox/src/os.rs#L384-L404)、[main.c:184–258](../../../deepseek-harness/native/system/packages/entry/src/main.c#L184-L258)。
- PTY 用 shell PID 作为 targetPgid，SIGTERM/SIGHUP 调 child.kill()；上游取真实前台 PGID 并 signal group：[terminal.rs:452–479](../../packages/terminal/terminal/src/lib.rs#L452-L479)、[terminal.ts:155–162](../../../deepseek-harness/packages/subprocess/subprocess-local/src/terminal.ts#L155-L162)。
- PTY close 不等待进程树静默；上游 TERM→KILL、等待退出和输出排空：[terminal.rs:374–400](../../packages/terminal/terminal/src/lib.rs#L374-L400)、[terminal.ts:222–232](../../../deepseek-harness/packages/subprocess/subprocess-local/src/terminal.ts#L222-L232)。
- Unix 信号退出被映射为 code 1 且 signal 固定 null；上游保留 `exitCode:null + signal`：[terminal.rs:221–234](../../packages/terminal/terminal/src/lib.rs#L221-L234)、[tools.rs:241–246](../../packages/terminal/terminal/src/tools.rs#L241-L246)。
- 一次性 bash 使用 `bash -lc`；上游使用 `bash -c`：[shell.rs:622–625](../../packages/shell/shell/src/lib.rs#L622-L625)、[bash-local/index.ts:187–189](../../../deepseek-harness/packages/shell/bash-local/src/index.ts#L187-L189)。
- PTY 默认启动 `$SHELL` 或 /bin/sh；上游默认 `/bin/bash --noprofile --norc -i`：[terminal.rs:130–133](../../packages/terminal/terminal/src/lib.rs#L130-L133)、[terminal-bash/config.ts:62–88](../../../deepseek-harness/packages/terminal/terminal-bash/src/config.ts#L62-L88)。

### P2

- Landlock read-only 缺 /dev/null 写授权，导致 `> /dev/null` / `2>/dev/null` 失败：[os.rs:342–353](../../packages/sandbox/sandbox/src/os.rs#L342-L353)、[profiles.ts:30–35](../../../deepseek-harness/packages/sandbox/sandbox-local/src/profiles.ts#L30-L35)。
- 额外根缺少 missing/file/symlink 拒绝和 canonical dedupe：[sandbox.rs:221–243](../../packages/sandbox/sandbox/src/lib.rs#L221-L243)、[roots.ts:35–49](../../../deepseek-harness/packages/sandbox/sandbox/src/roots.ts#L35-L49)。

## 实施状态（本轮落地）

### 已落地并验证

- **工具结果**：bash/pwsh 双流捕获、spill、canonical renderer、非零退出不再是工具错误；read 严格参数与 canonical envelope/meta；apply_patch parse→preflight→commit 与 canonical 摘要；skill `<skill_content>` 与校验；glob/grep 完整计数与 spill；schedule required/timing/结构错误；PTC staged scheduler/truncation/dispatch log/image projection；session-query 五工具、cursor-free 与人类可读 renderer；agent-team 过滤/分页/owner 投影与 per-session 工具可见性；terminal 256KiB canonical renderer 与真实 signal；repeat-reminder 与 pruner marker 对齐。
- **交互与等待**：`wait_agent` 改为 calling-agent inbox 等待（10s–1h，仅返回 `timedOut`）；`ask_user_question` 超时返回 pending 成功值，晚到回答以 `answer_to_pending_question` 注入。
- **DeepSeek Wire**：tool-update 投影、call/result 配对与 results-first 重排、未知内容 fail loud、thinking 默认 high、catalog capability、严格 SSE、统一错误分类、refusal 先发 usage、retry policy（Normal/Always、jitter、provider delay 上限）、pre-stream assistant/attempt 落盘、取消与 append 失败终止工具执行、inline 图片（handle text + base64 + offload 计数 + 上游像素预算/4096 边长/token 网格投影）、Files API CRUD/upload index/shared upload/stale-id retry/quota cleanup/inline fallback、durable `llm/retry` 事件与 `llmRetry` projection、DeepSeek adapter live replacement。
- **动态 Prompt**：registration id/scope/disposer、SectionAdmissions 投影、PromptAssembly.system_updates、compaction rebuild、MCP instructions/catalog、plan-mode `plan:policy/status`（对上游 base 的 plan-mode→system-prompt 顺序做延迟绑定）、Luau `SystemPrompt:Section/Tools`、session `derive_tool_history` 接入 agent-loop。
- **持久事件词汇**：`KNOWN_SESSION_EVENT_TYPES` 与上游生成清单逐项相等，并有 keyless 测试直接读上游 `known-event-types.ts`；插件记录改用上游 `plugin:` 前缀（`plugin:worktree/created`、`plugin:forge-session/binding`、`plugin:forge/review-changed`、`plugin:ralph/iteration`），无前缀写法按上游规则被拒绝，保证 Rust 写出的日志能被 JS 宿主读取。
- **协议与平台**：内嵌 sdk profile 挂载 schedule/tool-schedule；真实 ConnectorAccounts 与 CLI/MCP adapter；SettingsForms/settings service、ConfigEditor live-apply/rollback 与 controller 重写；标准 JS `cordis-host-runner`/`cordis-inspect` 基础、生成 catalog、service adapter 与 typed errors；凭证写入边界校验、跨进程 `<filename>.lock`、未知顶层键保留与畸形 YAML 防覆盖；bwrap/Landlock probe 与 profile、canonical root 校验、POSIX process-tree/PGID/signal/teardown、`bash -c` 与 terminal-bash 默认 argv。

### 仍待完成

- 标准 JS `cordis-host-runner`/`cordis-inspect`：真实上游 client-runner/Web 端到端 smoke 与其余 catalog service adapter 仍未覆盖；native Schemastery projector、status/tree/packageDir、steering、AbortSignal、in-flight 去重已实现。
- PTC：function-body runtime flavor 与 nested ToolCallError class/value 投影仍为 partial（07 文档逐行标注）。
- 真实 DeepSeek 服务 e2e（当前 Files API/live-apply 使用隔离 mock server 与临时状态）。
- 全 workspace `cargo fmt --check`：基线与当前 rustfmt 版本存在仓库级漂移，格式化不作为本轮门槛。

### 本轮验证

- `cargo clippy --offline --workspace --all-targets -- -D warnings`：通过。
- `cargo test --offline --workspace` 与 `--doc`：通过。
- WSL Ubuntu：`dsh-sandbox/dsh-subprocess/dsh-terminal/dsh-tool-shell/dsh-util/dsh-credentials` 全部测试通过，clippy `-D warnings` 通过。
- 凭证：源码保留式 patch writer（libyaml span）覆盖注释、格式与未知顶层键；外部编辑对 `resolve` 立即可见，无需 watcher 快照缓存。
- 真实 JS 消费者冒烟：Rust 生成的 `.credentials.yaml` 交给已安装 DSH 的 `@deepseek-ai/dsh-credentials-local::parseCredentialsDocument` 解析，得到 1 个 ref 与 2 个 `grant` record，退出码 0。

## 建议实施顺序与验收门槛

1. **工具模型面**：shell canonical renderer → read envelope/严格窗口 → apply_patch 两阶段 → skill/wait_agent/ask_user_question。
2. **DeepSeek Wire**：图片与 file-id → tool update 路由投影 → call/result 配对 → thinking 默认值 → 严格 SSE/错误分类 → attempt/append/cancel 状态机。
3. **动态 Prompt**：registration/scope/admission → retirement/replacement → compaction reset → MCP/plan 生产者。
4. **协议与生态**：内嵌 sdk Schedule → SettingsForms/service → ConnectorAccounts → Cordis 兼容 façade 或 cordis-host-runner。
5. **Linux 平台**：bwrap probe/降级与 profile → Landlock ABI/root → PTY PGID/signal/teardown → bash/PTY 默认 argv → 全 workspace/release 门禁。

每项至少补：上游文本快照、边界值、失败路径、durable replay、真实上游客户端或 provider 请求体对照。P0 完成前，模型输入输出分布只可按“部分对齐”表述。
