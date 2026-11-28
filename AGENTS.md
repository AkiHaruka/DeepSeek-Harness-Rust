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

## Workspace Layout

See `Cargo.toml` for the complete list of workspace members (65 crates under `crates/` + `apps/dsh-cli`). Core layers and key mappings:

```text
dsh-rs/
├── Cargo.toml
├── AGENTS.md
├── crates/
│   ├── dsh-cordis/                    <- vendor/cordis (Context, Fiber, Disposer, 5-mode EventBus, ScopeId)
│   ├── dsh-scope/                     <- Cordis scope/lifecycle helpers
│   ├── dsh-util/                      <- packages/util/* (Branded IDs, home paths, atomic write, HarnessError)
│   ├── dsh-llm/                       <- packages/llm/llm (Message, ContentBlock, StreamChunk, BlockAssembler, LlmRuntime)
│   ├── dsh-llm-deepseek/              <- packages/llm/llm-deepseek (DeepSeek Messages API + SSE translator)
│   ├── dsh-llm-pi-ai/                 <- packages/llm/llm-pi-ai
│   ├── dsh-session/                   <- packages/core/session (v4 SessionEvent, SessionStore, derive_messages)
│   ├── dsh-session-persistence-jsonl/ <- packages/session/session-persistence-jsonl (v4 JSONL + zstd)
│   ├── dsh-session-persistence-sqlite/<- SQLite session persistence + dsh-session-query*
│   ├── dsh-tools/                     <- packages/core/tools (ToolsService, pre/execute/post waterfalls)
│   ├── dsh-system-prompt/             <- packages/core/system-prompt (SystemPromptService)
│   ├── dsh-agent/                     <- packages/core/agent (Agent trait, AgentRegistry, ModelSelection)
│   ├── dsh-agent-loop/                <- packages/core/agent-loop (ReactLoopAgent Turn/Step state machine)
│   ├── dsh-boot/                      <- packages/boot/app-boot + vendor/include (patch.yml + !!js evaluator)
│   ├── dsh-headless/                  <- packages/bundle/headless (HeadlessRunnerPlugin)
│   ├── dsh-web/ / dsh-gateway/ / dsh-api/ <- Web server, gateway, OpenAPI/REST & SSE/WS routes
│   ├── dsh-sdk/ / dsh-acp/            <- SDK & Agent Client Protocol
│   ├── dsh-plugin-spec/ / dsh-plugin-runtime/ <- Luau plugin contract & runtime (ref: opencode-rune)
│   ├── dsh-ptc-runtime/ / dsh-workflow-ptc/   <- Programmatic tool calling & workflow runtime
│   └── dsh-browser-policy/, dsh-generative-ui/, dsh-office-preview/, dsh-terminal/, dsh-speech/ <- Subsystems (ref: opencode-rune)
└── apps/
    └── dsh-cli/                       <- apps/cli (`dsh` binary entrypoint)
```

## Commands

```sh
cargo check --workspace
cargo test --workspace
cargo run -p dsh-cli -- --help
cargo run -p dsh-cli -- --dump-config
cargo run -p dsh-cli -- --profile headless "hello"
```

## Conventions

- **Crate naming**: `dsh-<group-or-pkg>` mirroring `@deepseek-ai/dsh-<pkg>`.
- **Cordis services**: Register services on `Context` via `ctx.provide_named("<serviceName>", arc)` using the exact upstream `ctx` key (`llm`, `sessions`, `agents`, `agentDefaultModel`, `tools`, `systemPrompt`, `headlessStartup`).
- **Event names**: Preserve upstream Cordis event names (`session/created`, `session/event`, `agent/created`, `agent/pre-step`, `agent/assistant-stream`, `tools/pre-execute`, `tools/execute`, `tools/post-execute`, `tools/result`, `tools/change`, `llm/stream`, `llm/adapters-updated`).
- **Wire & disk compatibility**: Keep JSON field names (`camelCase` on Session/LLM/SDK schemas, `kebab-case` on `type`/`kind` tags) identical to upstream `deepseek-harness`.
- **Git workflow**: Create exactly one clean Git commit after completing and verifying each development phase (never commit intermediate or unverified work; verify `git status -u` before committing so `target/`, `.env`, or scratch files are never staged).
