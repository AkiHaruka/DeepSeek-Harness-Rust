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

See [Cargo.toml](Cargo.toml) for all 66 workspace members and the [directory map](docs/migration-review/directory-map.md) for the upstream correspondence.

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

## Conventions

- **Crate naming**: `dsh-<group-or-pkg>` mirroring `@deepseek-ai/dsh-<pkg>`.
- **Cordis services**: Register services on `Context` via `ctx.provide_named("<serviceName>", arc)` using the exact upstream `ctx` key (`llm`, `sessions`, `agents`, `agentDefaultModel`, `tools`, `systemPrompt`, `headlessStartup`).
- **Event names**: Preserve upstream Cordis event names (`session/created`, `session/event`, `agent/created`, `agent/pre-step`, `agent/assistant-stream`, `tools/pre-execute`, `tools/execute`, `tools/post-execute`, `tools/result`, `tools/change`, `llm/stream`, `llm/adapters-updated`).
- **Wire & disk compatibility**: Keep JSON field names (`camelCase` on Session/LLM/SDK schemas, `kebab-case` on `type`/`kind` tags) identical to upstream `deepseek-harness`.
- **Prompt & Agent Loop parity**: Every LLM-facing prompt, system/context section, developer/plugin/user message injection, tool description/JSON schema, compaction template, and agent-loop turn/step/retry/tool-execution/message-ordering behavior MUST match upstream `../deepseek-harness` (`4b399c39a6`) verbatim so LLMs calibrated on the original Harness behave identically without cross-language drift.
- **Build cache hygiene**: Clean up Cargo `target/` build caches and temporary build artifacts promptly (e.g., `cargo clean` or targeted cleanup after completing verified build/test/release cycles) so disk usage stays bounded.
- **Git workflow**: Create exactly one clean Git commit after completing and verifying each development phase (never commit intermediate or unverified work; verify `git status -u` before committing so `target/`, `.env`, or scratch files are never staged).
