# Workspace directory map

DeepSeek Harness reference revision `4b399c39a6`. Paths in the last column are relative to that upstream checkout. A row can list several upstream packages whose responsibilities share a Rust crate. Runtime parity is tracked in the [migration review](README.md).

| Baseline directory | Current directory | Upstream package or reference |
| --- | --- | --- |
| `apps/dsh-cli` | [`apps/cli`](../../apps/cli/Cargo.toml) | `apps/cli` |
| `crates/dsh-account` | [`packages/account/deepseek-account`](../../packages/account/deepseek-account/Cargo.toml) | `packages/account/deepseek-account`, `packages/account/deepseek-auth`, `packages/llm/llm-deepseek-account` |
| `crates/dsh-acp` | [`packages/acp/acp`](../../packages/acp/acp/Cargo.toml) | `packages/acp/acp` |
| `crates/dsh-api` | [`packages/api/api`](../../packages/api/api/Cargo.toml) | `packages/api/session-controller`, `packages/api/workspace-controller`, `packages/api/workspace-files`, `packages/api/settings-controller`, `packages/api/remotes`, `packages/api/job-controller`, `packages/api/terminal-controller` |
| `crates/dsh-attachment` | [`packages/attachment/attachment`](../../packages/attachment/attachment/Cargo.toml) | `packages/attachment/attachment`, `packages/attachment/attachment-local`, `packages/client/file-upload` |
| `crates/dsh-boot` | [`packages/boot/app-boot`](../../packages/boot/app-boot/Cargo.toml) | `packages/boot/app-boot`, `vendor/include`, `packages/boot/config-editor` |
| `crates/dsh-plugin-runtime` | [`packages/boot/plugin-runtime`](../../packages/boot/plugin-runtime/Cargo.toml) | `packages/boot/plugin-manager` |
| `crates/dsh-plugin-spec` | [`packages/boot/plugin-spec`](../../packages/boot/plugin-spec/Cargo.toml) | Rust contract crate, adapted from OpenCode Rune `opencode-plugin-spec` |
| `crates/dsh-browser-policy` | [`packages/browser-use/browser-policy`](../../packages/browser-use/browser-policy/Cargo.toml) | `packages/browser-use/browser-use` |
| `crates/dsh-headless` | [`packages/bundle/headless`](../../packages/bundle/headless/Cargo.toml) | `packages/bundle/headless` |
| `crates/dsh-compaction` | [`packages/compaction/compaction`](../../packages/compaction/compaction/Cargo.toml) | `packages/compaction/compaction`, `packages/compaction/compaction-basic`, `packages/compaction/compaction-image-offload`, `packages/compaction/command-compact` |
| `crates/dsh-connectors` | [`packages/connector/connectors`](../../packages/connector/connectors/Cargo.toml) | `packages/connector/cli-account`, `packages/connector/feishu`, `packages/connector/dingtalk`, `packages/connector/wecom`, `packages/connector/tencent-meeting`, `packages/connector/linear`, `packages/connector/notion`, `packages/connector/tencent-docs` |
| `crates/dsh-context` | [`packages/context/context`](../../packages/context/context/Cargo.toml) | `packages/context/agent-instructions`, `packages/context/file-reference-local`, `packages/context/session-reference`, `packages/context/time-context`, `packages/context/tmux-context` |
| `crates/dsh-agent` | [`packages/core/agent`](../../packages/core/agent/Cargo.toml) | `packages/core/agent`, `packages/core/agent-default-model` |
| `crates/dsh-agent-loop` | [`packages/core/agent-loop`](../../packages/core/agent-loop/Cargo.toml) | `packages/core/agent-loop` |
| `crates/dsh-scope` | [`packages/core/scope`](../../packages/core/scope/Cargo.toml) | `packages/core/scope` |
| `crates/dsh-session` | [`packages/core/session`](../../packages/core/session/Cargo.toml) | `packages/core/session`, `packages/session/session-persistence` |
| `crates/dsh-system-prompt` | [`packages/core/system-prompt`](../../packages/core/system-prompt/Cargo.toml) | `packages/core/system-prompt` |
| `crates/dsh-tools` | [`packages/core/tools`](../../packages/core/tools/Cargo.toml) | `packages/core/tools` |
| `crates/dsh-credentials` | [`packages/credentials/credentials`](../../packages/credentials/credentials/Cargo.toml) | `packages/credentials/credentials` |
| `crates/dsh-deliverables` | [`packages/deliverables/deliverables`](../../packages/deliverables/deliverables/Cargo.toml) | `packages/deliverables/deliverable-file-references`, `packages/deliverables/tool-present`, `packages/deliverables/workspace-changes` |
| `crates/dsh-office-preview` | [`packages/document/office-preview`](../../packages/document/office-preview/Cargo.toml) | `packages/document/office-kit`, `packages/client/ui-sidebar-documentpreview` |
| `crates/dsh-forge` | [`packages/experimental/forge`](../../packages/experimental/forge/Cargo.toml) | `packages/experimental/forge`, `packages/experimental/forge-github`, `packages/experimental/forge-gitlab`, `packages/experimental/forge-session` |
| `crates/dsh-generative-ui` | [`packages/experimental/generative-ui`](../../packages/experimental/generative-ui/Cargo.toml) | Rust feature, adapted from OpenCode Rune `rune-parts` |
| `crates/dsh-hooks` | [`packages/experimental/hooks`](../../packages/experimental/hooks/Cargo.toml) | `packages/experimental/hook-protocol`, `packages/experimental/hooks-claude-code`, `packages/experimental/hooks-codex` |
| `crates/dsh-speech` | [`packages/experimental/speech-to-text`](../../packages/experimental/speech-to-text/Cargo.toml) | `packages/experimental/speech-to-text`, `packages/experimental/api-speech-to-text` |
| `crates/dsh-webhook` | [`packages/experimental/webhook`](../../packages/experimental/webhook/Cargo.toml) | `packages/experimental/webhook`, `packages/experimental/webhook-github` |
| `crates/dsh-worktree` | [`packages/experimental/worktree`](../../packages/experimental/worktree/Cargo.toml) | `packages/experimental/worktree`, `packages/experimental/tool-worktree` |
| `crates/dsh-fs` | [`packages/fs/fs`](../../packages/fs/fs/Cargo.toml) | `packages/fs/fs`, `packages/fs/fs-local`, `packages/fs/fs-sandbox`, `packages/fs/tool-fs`, `packages/fs/tool-fs-search` |
| `crates/dsh-goal` | [`packages/goal/goal`](../../packages/goal/goal/Cargo.toml) | `packages/goal/goal` |
| `crates/dsh-host` | [`packages/host/host`](../../packages/host/host/Cargo.toml) | `packages/host/open-in-app`, `packages/host/directory-picker`, `packages/host/plugin-inventory` |
| `crates/dsh-gateway` | [`packages/host/webserver`](../../packages/host/webserver/Cargo.toml) | `packages/host/webserver`, `packages/api/gateway`, `packages/api/remote-access`, `packages/client/connection`, `packages/host/authentication-token`, `packages/host/frontend-static` |
| `crates/dsh-commands` | [`packages/interaction/commands`](../../packages/interaction/commands/Cargo.toml) | `packages/interaction/commands` |
| `crates/dsh-interaction` | [`packages/interaction/interaction`](../../packages/interaction/interaction/Cargo.toml) | `packages/interaction/user-questions`, `packages/interaction/tool-ask-user` |
| `crates/dsh-deepseek-extensions` | [`packages/llm/deepseek-llm-api-extensions`](../../packages/llm/deepseek-llm-api-extensions/Cargo.toml) | `packages/llm/deepseek-llm-api-extensions`, `packages/session/session-log-deepseek`, `packages/llm/plugin-package-inventory-deepseek` |
| `crates/dsh-llm` | [`packages/llm/llm`](../../packages/llm/llm/Cargo.toml) | `packages/llm/llm`, `packages/llm/llm-retry` |
| `crates/dsh-llm-deepseek` | [`packages/llm/llm-deepseek`](../../packages/llm/llm-deepseek/Cargo.toml) | `packages/llm/llm-deepseek`, `packages/llm/llm-deepseek-api-key` |
| `crates/dsh-llm-pi-ai` | [`packages/llm/llm-pi-ai`](../../packages/llm/llm-pi-ai/Cargo.toml) | `packages/llm/llm-pi-ai` |
| `crates/dsh-lsp` | [`packages/lsp/lsp`](../../packages/lsp/lsp/Cargo.toml) | `packages/lsp/lsp` |
| `crates/dsh-mcp` | [`packages/mcp/mcp-manager`](../../packages/mcp/mcp-manager/Cargo.toml) | `packages/mcp/mcp-manager`, `packages/mcp/mcp-client`, `packages/mcp/mcp-resources`, `packages/mcp/mcp-account` |
| `crates/dsh-preset` | [`packages/preset/agent-preset-registry`](../../packages/preset/agent-preset-registry/Cargo.toml) | `packages/preset/agent-preset-registry`, `packages/preset/agent-preset`, `packages/preset/persona` |
| `crates/dsh-ptc-runtime` | [`packages/ptc-runtime/ptc-runtime`](../../packages/ptc-runtime/ptc-runtime/Cargo.toml) | `packages/ptc-runtime/ptc-runtime`, `packages/ptc-runtime/ptc-runtime-node`, `packages/core/tool-executor-ptc` |
| `crates/dsh-sandbox` | [`packages/sandbox/sandbox`](../../packages/sandbox/sandbox/Cargo.toml) | `packages/sandbox/sandbox`, `packages/sandbox/sandbox-local`, `packages/sandbox/sandbox-policy`, `packages/sandbox/sandbox-windows-acl` |
| `crates/dsh-schedule` | [`packages/schedule/schedule`](../../packages/schedule/schedule/Cargo.toml) | `packages/schedule/schedule` |
| `crates/dsh-sdk` | [`packages/sdk/server`](../../packages/sdk/server/Cargo.toml) | `packages/sdk/server`, `packages/sdk/protocol`, `packages/bundle/sdk-app`, `packages/bundle/sdk-minimal` |
| `crates/dsh-session-query` | [`packages/session-query/session-query`](../../packages/session-query/session-query/Cargo.toml) | `packages/session-query/session-query` |
| `crates/dsh-session-query-sqlite` | [`packages/session-query/session-query-sqlite`](../../packages/session-query/session-query-sqlite/Cargo.toml) | `packages/session-query/session-query-sqlite` |
| `crates/dsh-session-format` | [`packages/session/session-format`](../../packages/session/session-format/Cargo.toml) | `packages/session/session-format`, `packages/session/session-format-v0-to-v1`, `packages/session/session-format-v1-to-v2`, `packages/session/session-format-v2-to-v3`, `packages/session/session-format-v3-to-v4` |
| `crates/dsh-session-persistence-jsonl` | [`packages/session/session-persistence-jsonl`](../../packages/session/session-persistence-jsonl/Cargo.toml) | `packages/session/session-persistence-jsonl` |
| `crates/dsh-session-persistence-sqlite` | [`packages/session/session-persistence-sqlite`](../../packages/session/session-persistence-sqlite/Cargo.toml) | `packages/session/session-persistence-sqlite` |
| `crates/dsh-session-projection` | [`packages/session/session-projection`](../../packages/session/session-projection/Cargo.toml) | `packages/session/session-projection` |
| `crates/dsh-tool-shell` | [`packages/shell/shell`](../../packages/shell/shell/Cargo.toml) | `packages/shell/shell`, `packages/shell/tool-bash`, `packages/shell/tool-pwsh`, `packages/shell/tool-bash-persistent`, `packages/shell/tool-pwsh-persistent` |
| `crates/dsh-skill` | [`packages/skill/skill`](../../packages/skill/skill/Cargo.toml) | `packages/skill/skill` |
| `crates/dsh-ssh` | [`packages/ssh/ssh`](../../packages/ssh/ssh/Cargo.toml) | `packages/ssh/ssh` |
| `crates/dsh-storage` | [`packages/storage/storage`](../../packages/storage/storage/Cargo.toml) | `packages/storage/storage`, `packages/storage/storage-json` |
| `crates/dsh-storage-domain` | [`packages/storage/storage-domain`](../../packages/storage/storage-domain/Cargo.toml) | `packages/storage/storage-domain` |
| `crates/dsh-storage-sqlite` | [`packages/storage/storage-sqlite`](../../packages/storage/storage-sqlite/Cargo.toml) | `packages/storage/storage-sqlite` |
| `crates/dsh-subagent` | [`packages/subagent/subagent`](../../packages/subagent/subagent/Cargo.toml) | `packages/subagent/subagent` |
| `crates/dsh-subprocess` | [`packages/subprocess/subprocess`](../../packages/subprocess/subprocess/Cargo.toml) | `packages/subprocess/subprocess`, `packages/subprocess/subprocess-local`, `packages/subprocess/win32-process` |
| `crates/dsh-team` | [`packages/team/agent-team`](../../packages/team/agent-team/Cargo.toml) | `packages/team/agent-team`, `packages/team/tool-agent-team` |
| `crates/dsh-telemetry` | [`packages/telemetry/otel`](../../packages/telemetry/otel/Cargo.toml) | `packages/telemetry/otel`, `packages/session/session-telemetry-otel` |
| `crates/dsh-terminal` | [`packages/terminal/terminal`](../../packages/terminal/terminal/Cargo.toml) | `packages/terminal/terminal`, `packages/experimental/tool-terminal`, `packages/experimental/terminal-panel` |
| `crates/dsh-util` | [`packages/util/util`](../../packages/util/util/Cargo.toml) | `packages/util/*` |
| `crates/dsh-web` | [`packages/web/web`](../../packages/web/web/Cargo.toml) | `packages/web/web`, `packages/web/web-fetch-http`, `packages/web/web-search-deepseek`, `packages/web/tool-web` |
| `crates/dsh-workflow-ptc` | [`packages/workflow/workflow-ptc`](../../packages/workflow/workflow-ptc/Cargo.toml) | `packages/workflow/workflow-ptc`, `packages/workflow/tool-workflow`, `packages/experimental/tool-ralph` |
| `crates/dsh-cordis` | [`vendor/cordis`](../../vendor/cordis/Cargo.toml) | `vendor/cordis` |
