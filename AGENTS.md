# AGENTS.md

`dsh-rs` is the Rust port of [DeepSeek Harness](../deepseek-harness), built as a Cargo workspace under `dsh-rs/`.

## Reference Projects

- **`../deepseek-harness`** (primary upstream specification): Source of truth for Cordis service/event names, `SessionEvent` v4 schema, wire protocols, `cordis.patch.yml` profiles, and package responsibilities. Always align behaviour and schemas with `../deepseek-harness/packages/` first.
- **`../opencode-rune`** (idiomatic Rust reference): Open-source Rust agent/desktop workspace used as a reference when cross-language TypeScript/Node.js-to-Rust differences prevent a 1:1 port (e.g., sandboxing, explicit state machines, PTY/terminal, browser policy, Luau plugin runtime, office preview, speech/TTS, and generative UI parts). Key reference mappings:
  - `opencode-plugin-spec` / `opencode-plugin-runtime` -> `dsh-plugin-spec` / `dsh-plugin-runtime`
  - `browser-policy` + `browser-pane/residency` -> `dsh-browser-policy`
  - `rune-parts` -> `dsh-generative-ui`
  - `office-preview` -> `dsh-office-preview`
  - `terminal` -> `dsh-terminal`
  - `hex-client` -> `dsh-speech`

## Design Goals

1. **Low memory footprint**: Static compilation of built-in plugins into a single native binary with configuration-driven activation (`cordis.patch.yml`), avoiding Node.js/V8 runtime overhead.
2. **Upstream alignment**: Crates, service names, event names, `SessionEvent` v4 schema, and wire protocols mirror `../deepseek-harness/packages/` so upstream changes can be tracked and ported cleanly.
3. **Zero-JS config compatibility**: `dsh-boot` parses official `cordis.patch.yml` layers and evaluates the `!!js` expression subset safely in Rust.

## Full Alignment Standard

“Full alignment” means micro-level parity as well as architecture-level parity. A feature is not aligned merely because its happy path works or its public shape looks similar.

- Match upstream **exact model-visible strings, JSON/YAML field sets, error codes, defaults, thresholds, ordering, lifecycle timing, retry/backoff behavior, persistence events, and side effects**. Preserve explicit false/empty values; do not normalize them away.
- Treat every cross-runtime file and protocol as a compatibility boundary. Rust output must be accepted by the upstream JS parser/consumer without repair, migration, or manual intervention.
- Shared user state (for example `$DSH_HOME/.credentials.yaml`, profile patches, and session logs) is production data. Tests and diagnostics use isolated temporary fixtures; they must never rewrite, repair, or “helpfully” mutate the user’s real Harness state.
- A writer must preserve data it does not own (comments, unknown top-level keys, formatting, and concurrent updates) or fail without writing. Whole-document replacement is not parity with an upstream patch writer.
- “Aligned” requires three forms of evidence: source-level comparison, keyless golden/contract tests, and a real upstream consumer smoke test. If any one is missing, label the surface partial rather than complete.
- Running the Rust port must leave the original JS/desktop Harness able to open normally. Cross-runtime boot and shared-state round trips are release gates, not optional follow-ups.

## Workspace Layout

See [Cargo.toml](Cargo.toml) for all workspace members and the [directory map](docs/migration-review/directory-map.md) for the upstream correspondence.

- `apps/cli/` is the `dsh-cli` package and builds the `dsh` executable.
- `packages/<subsystem>/<package>/` groups Rust crates by DeepSeek Harness responsibility. Combined and Rust-specific crates live under their owning subsystem.
- `vendor/cordis/` is the `dsh-cordis` crate.

## Commands

```sh
cargo check --workspace
cargo test --workspace
cargo run -p dsh-cli -- --help
cargo run -p dsh-cli -- --dump-config
cargo run -p dsh-cli -- --profile headless "hello"
```

Verification gates for a phase (all must pass before committing):

```sh
cargo clippy --offline --workspace --all-targets -- -D warnings
cargo test --offline --workspace
cargo test --offline --workspace --doc
```

Linux/WSL gates for platform-touching changes:

```sh
wsl.exe -d Ubuntu -- env -u LD_LIBRARY_PATH bash -lc 'cd /mnt/c/TRAE/DeepSeek-Harness-Rust/dsh-rs && export CARGO_TARGET_DIR=$HOME/.cargo_target/dsh-rs && cargo test --offline -p dsh-sandbox -p dsh-subprocess -p dsh-terminal -p dsh-tool-shell --all-targets --no-fail-fast && cargo clippy --offline -p dsh-sandbox -p dsh-subprocess -p dsh-terminal -p dsh-tool-shell --all-targets -- -D warnings'
```

- **`cargo fmt --check` is not a gate.** The checked-in tree predates the current rustfmt output, so a repo-wide check reports drift in files nobody edited. Format only the files you change, and never run a crate-wide `cargo fmt -p` on a crate you barely touched: it rewrites untouched files and buries the real diff.
- Never point `CARGO_TARGET_DIR` at a Windows-style path from WSL; an unexpanded `$HOME` creates a junk directory inside the repository.

## Model-Facing Alignment Invariants

These are enforced in code today; changing them is an upstream-alignment regression, not a refactor.

- **Tool result text comes from a renderer module.** Model-facing strings live in per-crate `render.rs` (`dsh-tool-shell`, `dsh-fs`, `dsh-skill`, `dsh-terminal`); tools must not assemble result prose inline. A non-zero shell exit is a normal result (`is_error: false`) with a trailing `[exit code: N]`; only spawn/wait/abort failures are errors.
- **Output caps are config, not constants.** Shell (`maxOutputBytes`, `maxSpillBytes`, `maxTimeoutMs`), read (`readLimit`, `readMaxLineLength`, `readMaxBytes`) and terminal (256 KiB full-result cap) limits are validated `Config` fields; a truncated result must carry its spill path or an explicit "could not be saved" note.
- **Prompt changes are session events.** Dynamic sections and tool providers register through `SystemPromptService` (`add_dynamic_section`, `add_tool_provider`) and are compared with committed state by `PromptAssembly::system_updates`; disposers are per-registration, so a disposer for an old registration never removes a newer one. Never build the system prompt by string concatenation in a plugin.
- **Mount order does not imply availability.** The upstream base bundle mounts `plan-mode` before `system-prompt`; consumers bind lazily (see `register_plan_sections` in `dsh-context`) instead of failing `apply` when a service is absent.
- **The DeepSeek serializer rejects, it does not drop.** Unsupported or misplaced content returns `UNSUPPORTED_CONTENT`; tool call/result pairing is validated before the request leaves the process; `is_error` is always written explicitly (`Some(false)`, never `None`); images go through `prepare_images` and a retained image is never silently discarded.
- **Settings read and write through one seam.** `SettingsForms` owns namespaces over `ConfigEditor`-recorded entries; the API controller only delegates. Do not reintroduce a parallel storage-domain copy of settings.
- **Platform behavior lives in the platform module.** Confinement selection (bwrap probe → Landlock fallback → fail closed), canonical writable roots, and POSIX process-tree signalling belong in `dsh-sandbox`/`dsh-subprocess`; the POSIX PTY signal target is the foreground PGID, not the shell PID.

## Credential Document Compatibility

`$DSH_HOME/.credentials.yaml` is shared with the JS/desktop Harness. A Rust write that the JS parser rejects can prevent the desktop app from booting, so this file is a compatibility boundary, not an implementation detail.

- Every non-empty document written by Rust carries `version: 1`; `refs` remains a reference-name to string mapping.
- Record keys use exactly `<scope>/<id>` with lowercase hyphenated segments. Colons, missing slashes, uppercase segments, and extra slashes are rejected before the write lock is taken.
- Record values are tagged mappings: `{ kind: "grant", payload: ... }` or `{ kind: "api-key", key?, env? }`. Unknown kinds/fields, bare payloads, null records, empty api-key values, and invalid environment names are rejected at `CredentialsService::write_record`.
- Logout/removal deletes the record with `remove_record`; it never writes `Value::Null`.
- Mutating operations re-read the shared document strictly. Malformed YAML returns an error and leaves the original bytes untouched instead of replacing the file with an empty default document.
- Writes are atomic and owner-only on POSIX, and mutations hold the upstream-compatible `<filename>.lock` cross-process writer lock. Unknown top-level keys are preserved. Reads in `dsh-account` still accept the legacy bare grant payload so an older document can be repaired by its owner.

## Implemented Alignment

These surfaces now have Rust implementations and focused contract tests; keep their consumer-smoke evidence with the code.

- **DeepSeek Files API**: upload/list/retrieve/delete, durable formatVersion 3 upload index, shared in-flight uploads, stale-id single retry, quota cleanup, and inline base64 fallback. The upload index is accepted by the upstream JS consumer.
- **Live provider calls**: the port itself has talked to real services from this tree. `--profile headless` against `deepseek-official` with `DEEPSEEK_API_KEY` returned `pong`; a profile override pointing at the opencode gateway (`opencode-go-1`, `api: openai-responses`, `x-opencode-session` header) with `hy4-flash-free` also returned `pong` through the Responses-API stream. Both runs wrote durable `session.v4.jsonl.zstd` logs. Reuse the recipe below instead of re-deriving it:

  ```powershell
  $env:DSH_HOME = (Resolve-Path 'target/e2e-home').Path   # never the operator's real ~/.dsh
  $env:OPENCODE_GO_1_API_KEY = (Get-Content "$env:USERPROFILE\.dsh\.credentials.yaml" |
    Where-Object { $_ -match '^\s{2}OPENCODE_GO_1_API_KEY:\s*(\S+)' } |
    ForEach-Object { $Matches[1] } | Select-Object -First 1)
  cargo run --offline -q -p dsh-cli -- --profile headless "Reply with exactly: pong"
  ```

  A live run needs an isolated `DSH_HOME` plus `profiles/headless/cordis.patch.yml` overriding `llm-pi-ai` (`providers.<route>`) and `agent-default-model`. Keys are read at run time from the operator's credential document or the environment; they are never committed, logged, or copied into a fixture.
- **Durable LLM retry**: `llm/retry` and `llm/retry-started` are Session v4 events with an `llmRetry` projection, cancellable waits, Normal/Always policy, provider delay cap, and replay coverage.
- **Settings live-apply**: `ConfigEditor` owns per-entry live handlers with token-safe disposal and rollback; SettingsForms exposes only namespaces with a real owner. Preset, permission, and DeepSeek adapter reloads are wired.
- **Agent Teams visibility**: `ToolsService::register_when` and `schemas_for_session` drive per-session tool schemas; agent-loop and prompt assembly use the scoped list, while execution still denies disabled teams.
- **Compaction image recovery**: `compaction/summary-error` is a live-only waterfall; `LlmError/LlmFailure` preserve `offload_images`, and successful offload rebuilds the request without writing an LLM retry event.
- **Session-query presentation**: search/trace/read use human-readable renderers, cursor-free search, typed `session/title` folding with an untitled fallback, and exact upstream authorization comparisons. All five renderers passed upstream consumer smoke.
- **MCP OAuth durable credentials**: per-server OAuth config, client/grant records, `clientKey` derivation, binding validation, configured-client invalidation, and an atomic `CredentialsService::modify_record` seam are ported.
- **MCP OAuth authorization core**: `dsh-authorization` provides attempt-bound flow registration/cancellation/commit; MCP OAuth adds the seven-phase attempt view, discovery, dynamic registration, PKCE callback, token exchange/refresh, an unauthenticated browser callback route, Bearer transport with one 401 refresh retry, and credential-change generation rebuilds. Local fake-endpoint regressions cover the lifecycle; a live third-party OAuth server smoke is still deferred.
- **MCP OAuth management surface**: manager `startAuthorization`/`cancelAuthorization`/`signOut` (grant deleted only after confirmed authorization + connection cleanup, client registration retained), `authorization` attempt projection on server status, connector-account operations, and `mcpManager/startAuthorization|/cancelAuthorization|/signOut` RPCs. Verified by workspace gates (144 test results ok, strict clippy, doc tests); live third-party smoke still deferred.
- **MCP image persistence projection (partial alignment)**: `AttachmentStore::save_images` validates ordered image batches (`TOO_MANY_IMAGES`, `IMAGES_TOO_LARGE`, `UNSUPPORTED_IMAGE_TYPE`, `INVALID_IMAGE`, `IMAGE_TYPE_MISMATCH`, `IMAGE_TOO_LARGE`, `IMAGE_TOO_MANY_PIXELS`, `IMAGE_DIMENSION_TOO_LARGE`) before persisting any blob; `LlmResolvedModelInfo` carries `inputModalities`; `McpProxyTool` decodes canonical base64, verifies `AttachmentStore` and model image modality, persists images, projects `ContentBlock::Image` in order, and attaches `attachment` refs on canonical `meta` content (falling back to exact diagnostic text on refusal or `isError`). Covered by unit/workspace tests; live MCP server image smoke is deferred.
- **pi-ai image offload & placeholder projection (partial alignment)**: `image_policy::offloaded_image_prefix_count` computes the oldest-prefix offload count over retained base64 lengths (`maxRequestImageBytes`, `maxRequestImages`, `imageOffloadCountQuantum`), `PiAiRouteAdapter::build_request_body` raises `IMAGE_OFFLOAD_REQUIRED` with `offload_images`, and offloaded blocks (`offloaded: true`) are replaced by the exact upstream `offloaded_image_text` placeholder across OpenAI Completions, OpenAI Responses, and Anthropic Messages (including `extract_text`). Covered by unit/workspace tests; live multi-image route smoke is deferred.
- **pi-ai replay native signatures (partial alignment)**: SSE streaming captures Anthropic `thinking` signatures (`signature_delta`), `redacted_thinking` (`redacted: true`), and OpenAI Responses `output_item.done` `id` (`textSignature`); `PiAiRouteAdapter::validate_replay` returns validated replay blocks and restores `thinkingSignature`/`redacted` (Anthropic), `textSignature` (OpenAI Responses), and `thoughtSignature` (OpenAI Completions) while degrading cleanly to provider-neutral durable content on mismatch. Accepted by upstream `toPiAssistant` in Node (`scripts/cross-runtime-smoke.mjs`); live thinking-signature replay smoke is deferred.
- **Per-agent PTC `reset(agent)`**: `PtcRuntimeService` isolates retained QuickJS state per `SessionId` and `release_agent` resets only the targeted session's VM while leaving sibling sessions untouched (`reset_agent_clears_only_the_target_session_state`).
- **Cross-runtime consumer smoke (`scripts/cross-runtime-smoke.mjs`)**: Node runs upstream `toPiAssistant` and `session-format` (`inspectSessionFormatVersion`, `snapshotSessionFormatHeader`, `snapshotSessionFormatJson`) against Rust `ReplayEnvelope` v2 payloads and live-generated `session.v4.jsonl.zstd` logs.
- **pi-ai catalog inheritance and compat**: the pinned pi-ai 1.3.0 provider/model catalog is embedded and regenerated by `scripts/gen-catalog-data.mjs`; route models merge catalog defaults with `models`/`modelOverrides` and route fallbacks field by field. Typed compat blocks enforce the upstream offered/withheld field gates and diagnostics, and each model selects its own supported wire protocol unless the route overrides it. Catalog `maxTokens` stays a capability value, not a request default.

## Known Limitations and Deferred Work

The current tree is intentionally not a complete port. Keep these gaps visible; do not describe the corresponding surface as fully aligned until its contract tests and real-consumer smoke pass.

- **Standard JS dynamic plugins**: `cordis-host-runner`/`cordis-inspect` implement the Host wire, guards, inject/effect/event/timer, the full generated catalog, a native Schemastery Config projector, status/tree/packageDir, real sync & async service adapters (`tools` including `execute`, `agents`, `configEditor`, `settingsForms`, `commands`, `systemPrompt`, `agentPresets`, `permissionPresets`, `llm`, `storage`, `workspaceRegistry`, `skills`, `credentials`, `sessions` including `resume`/`flush`, `fs`, `attachments`, `mcpManager`), Agent steering, AbortSignal cancellation, and starting-in-flight deduplication. Status and inspect reason unions are pinned to the upstream `types.ts`, and data services answer a read-only `value/get/has/keys/list` view. Upstream runs plugins inside a real Cordis `Context`, so its service surface is unbounded; this host deliberately exposes a fixed adapter set, and the browser-only client half cannot be driven from Node.
- **PTC evidence limit**: schema and result surfaces — including the function-body flavor text, the `tools:sdk` section, and the `ToolCallError` projection — match the declared baseline source. The installed desktop build predates that text, so this surface is source-derived rather than diffed against the installed binary; see report 07.
- **Live provider coverage**: chat completions on `deepseek-official`, `opencode-go-1` (`openai-responses`), and live `mid-stream abort` (`live_mid_stream_abort_terminates_cleanly`) are exercised end to end, and stdio MCP image persistence (`stdio_mcp_persists_image_and_attaches_durable_ref`) is verified with a real child process. Internal DeepSeek Files API (`expires_after` endpoint; public `api.deepseek.com/v1/files` requires `purpose`), settings live-apply CLI, and `429 retry-after` still run only against isolated mock/unit harnesses.
- **Credentials codec limits**: writes split the document with a libyaml span scanner, so comments, formatting, and unknown top-level keys survive. Reads re-read the file per call, which makes external edits visible immediately; a watcher-driven snapshot cache is deliberately not ported.
- **MCP OAuth live smoke**: the full OAuth lifecycle (authorization, refresh, generation rebuilds, management RPCs) is covered only by local fake-endpoint regressions; no pass against a live third-party OAuth server has been recorded.
- **Repository formatting**: `cargo fmt --check` remains non-gating because the checked-in tree predates the current rustfmt output.

### Excluded Upstream Scope

The following upstream `../deepseek-harness/packages/` areas are formally out of scope for `dsh-rs` (CLI/headless target) and are not tracked as alignment gaps:

- **`client/*`**: GUI client packages (~100 packages); `dsh-rs` produces only the `dsh` CLI binary.
- **`host/*`**: Desktop-only host packages (e.g. `authentication-desktop`, `directory-picker`, `frontend-static`, `open-in-app`).
- **`experimental/*` (unported)**: Packages such as `liveshare`, `inspector`, `timeline`, `ralph`, etc. Already-ported experimental packages (`forge`, `hooks`, `speech`, `webhook`, `worktree`) remain in scope.
- **`computer-use` and `cua*`**: CUA / desktop computer-control drivers are excluded from CLI/headless scope.
- **`test-support/*`**: Upstream test infrastructure (non-product code).
- **External subagent providers**: `ACP`, `Claude Code`, `Codex`, and `DSH SDK` provider integrations remain excluded.

Model-visible strings and durable shapes that live in Rust are pinned to the upstream sources with `include_str!` contract tests: shell exit/signal markers against the upstream parser regex, the read envelope against the upstream renderer and parser, the skill envelope, the PTC flavor text, the Cordis status/inspect/outcome unions, the `KNOWN_SESSION_EVENT_TYPES` set, the surface-eligible type set, the compaction directive and checkpoint preamble, the released JSONL header key set, and the durable `plugin:` record prefixes. A reworded upstream string or renamed durable key fails these tests instead of drifting silently.

See [06 模型输入输出分布对齐复审](docs/migration-review/06-model-facing-parity-audit.md) for evidence, verification results, and the implementation order.

## Alignment Work Prompt

Paste this to start each alignment phase. It keeps the port a translation, not a rewrite.

```text
在 dsh-rs 继续 DeepSeek Harness 的跨语言重构。规则：

1. 目标形态：翻译式移植。文件/目录、模块边界、导出名、类型名、函数名、常量名与
   ../deepseek-harness/packages/<子系统>/<包>/src/ 保持一一对应；Rust 侧路径为
   packages/<子系统>/<包>/src/<同名模块>.rs。允许写 idiomatic Rust，但不许重新设计
   分层、合并/拆分模块、改名或“顺手重构”。跨语言无法直译处（GC、动态类型、Promise、
   Proxy、V8 内建）先查 ../opencode-rune 的写法，再在代码注释里写明差异原因。

2. 一轮只推进一个上游包或一个明确的面（例如某个 wire 事件、某个 renderer、某个
   provider 分支）。开始前先读上游对应文件，逐项列出：模型可见字符串、JSON/YAML
   字段名与顺序、错误码、默认值、阈值、边界条件、生命周期顺序、重试/退避、落盘事件。

3. 每项必须给三种证据，缺一即标注“部分对齐”：
   a) 源码对照：指到上游文件与行，说明 Rust 对应位置；
   b) keyless 契约测试：能用 include_str! 钉住上游文本/枚举/键集就钉，禁止联网；
   c) 真实消费者冒烟：优先用已安装的 @deepseek-ai/* 包在 Node 里跑我们产出的 JSON/
      YAML；能跑真实服务时用隔离 DSH_HOME + 运行期读取的 key（见上文 live recipe）。

4. 禁止派发子 agent，由主 agent 自己实现并验证。

5. 门禁全绿才提交：cargo test --offline --workspace、
   cargo clippy --offline --workspace --all-targets -- -D warnings、
   cargo test --offline --workspace --doc；平台相关改动另跑 WSL 那组。
   一个阶段一个 commit，提交信息写清对齐了哪个上游文件。

6. 发现“Rust 能跑但上游会拒绝”的跨宿主不兼容（凭证文档、session JSONL、patch 文件、
   wire JSON），视为 bug 立即修，并补一条回归测试。

7. 收尾时更新 AGENTS.md：Implemented Alignment 写证据，Known Limitations 如实保留
   没做到的项。
```

## Conventions

- **Crate naming**: `dsh-<group-or-pkg>` mirroring `@deepseek-ai/dsh-<pkg>`.
- **Cordis services**: Register services on `Context` via `ctx.provide_named("<serviceName>", arc)` using the exact upstream `ctx` key (`llm`, `sessions`, `agents`, `agentDefaultModel`, `tools`, `systemPrompt`, `headlessStartup`).
- **Event names**: Preserve upstream Cordis event names (`session/created`, `session/event`, `agent/created`, `agent/pre-step`, `agent/assistant-stream`, `tools/pre-execute`, `tools/execute`, `tools/post-execute`, `tools/result`, `tools/change`, `llm/stream`, `llm/adapters-updated`).
- **Wire & disk compatibility**: Keep JSON field names (`camelCase` on Session/LLM/SDK schemas, `kebab-case` on `type`/`kind` tags) identical to upstream `deepseek-harness`.
- **Prompt & Agent Loop parity**: Every LLM-facing prompt, system/context section, developer/plugin/user message injection, tool description/JSON schema, compaction template, and agent-loop turn/step/retry/tool-execution/message-ordering behavior MUST match upstream `../deepseek-harness` (`4b399c39a6`) verbatim so LLMs calibrated on the original Harness behave identically without cross-language drift.
- **Build cache hygiene (mandatory, timely)**: Cargo `target/` directories across `dsh-rs` and every worktree grow by tens of GB per full gate run — clean them promptly after each verified phase, never at the end of the day. Rules: (1) after a branch is merged to master and its gate evidence is recorded, delete that worktree's `target/` (or run `cargo clean` there); (2) before dispatching a new parallel batch, check `C:` free space and clean stale/finished worktree targets first; (3) remove finished worktrees with `git worktree remove` (which deletes their `target/` too) instead of leaving them on disk; (4) never commit `target/`, `.env`, or scratch files. Never delete the Cargo registry cache — `--offline` builds depend on it.
- **No delegation**: Do not dispatch work to subagents, teammates, or worker agents in this repository; the root agent implements and verifies every change itself.
- **Git workflow**: Create exactly one clean Git commit after completing and verifying each development phase (never commit intermediate or unverified work; verify `git status -u` before committing so `target/`, `.env`, or scratch files are never staged).
