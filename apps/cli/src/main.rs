//! `dsh` CLI entrypoint (Phase 1.5: single-threaded `.env` load, headless profile,
//! `--dump-config`, `--json`, `--session-id`, `--patch`).

use std::io::Read;
use std::path::PathBuf;
use std::sync::Arc;

use dsh_account::{DeepSeekAccountPlugin, DeepSeekAuthPlugin};
use dsh_acp::{AcpHandle, AcpPlugin, AcpStartupPlugin};
use dsh_agent::{AgentDefaultModelPlugin, AgentPlugin};
use dsh_agent_loop::{AgentLoopPlugin, LlmRetryPlugin, SessionCheckpointPolicyPlugin};
use dsh_api::{
    ApiRemotesPlugin, CredentialsControllerPlugin, JobControllerPlugin, McpControllerPlugin,
    ScheduleControllerPlugin, SessionControllerPlugin, SessionExportControllerPlugin,
    SettingsControllerPlugin, TerminalControllerPlugin, UploadControllerPlugin,
    WorkspaceControllerPlugin, WorkspaceFilesPlugin,
};
use dsh_attachment::{AttachmentLocalPlugin, FileUploadPlugin};
use dsh_boot::{compose_profile_entries, compose_profile_entries_from_files, resolve_entries_for_dump, ConfigEditorPlugin, PluginRegistry};
use dsh_browser_policy::BrowserPolicyPlugin;
use dsh_commands::CommandsPlugin;
use dsh_compaction::{
    CommandCompactPlugin, CompactionBasicPlugin, CompactionImageOffloadPlugin,
    RepeatToolReminderPlugin, SpillLocalPlugin, SpillPolicyPlugin, TimeoutPolicyPlugin,
    TokenMeterPlugin, ToolResultPrunerPlugin,
};
use dsh_connectors::{
    CliAccountsPlugin, DingtalkPlugin, FeishuPlugin, LinearPlugin, NotionPlugin,
    TencentDocsPlugin, TencentMeetingPlugin, WecomPlugin,
};
use dsh_context::{
    AgentInstructionsPlugin, FileReferenceLocalPlugin, PlanModePlugin, SessionReferencePlugin,
    SessionStatsPlugin, SessionTitlePlugin, SessionTurnOutlinePlugin, TimeContextPlugin,
    TmuxContextPlugin, ToolSessionControlPlugin, ToolTodoPlugin,
};
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_credentials::{CredentialsLocalPlugin, CredentialsPlugin};
use dsh_deepseek_extensions::{
    DeepSeekLlmApiExtensionsPlugin, PluginPackageInventoryDeepSeekPlugin, SessionLogDeepSeekPlugin,
};
use dsh_deliverables::{
    DeliverableFileReferencesPlugin, ToolPresentPlugin, WorkspaceChangesPlugin,
};
use dsh_forge::{ForgeGithubPlugin, ForgeGitlabPlugin, ForgePlugin, ForgeSessionPlugin};
use dsh_fs::{
    FsLocalPlugin, FsObservationPolicyPlugin, ToolFsPlugin, ToolFsSearchPlugin,
    ToolStrReplaceEditorPlugin,
};
use dsh_gateway::{ApiGatewayPlugin, RemoteAccessPlugin, WebServerHandle, WebServerPlugin};
use dsh_generative_ui::GenerativeUiPlugin;
use dsh_goal::{CommandGoalPlugin, GoalPlugin, GoalRoundDriverPlugin, ToolGoalPlugin};
use dsh_headless::HeadlessRunnerPlugin;
use dsh_hooks::{HooksClaudeCodePlugin, HooksCodexPlugin};
use dsh_host::{DirectoryPickerPlugin, OpenInAppPlugin, PluginInventoryPlugin};
use dsh_interaction::{ToolAskUserPlugin, UserQuestionsPlugin};
use dsh_llm::LlmRuntime;
use dsh_llm_deepseek::{DeepSeekAccountLlmPlugin, DeepSeekApiKeyPlugin};
use dsh_llm_pi_ai::LlmPiAiPlugin;
use dsh_lsp::{LspPlugin, LspStdioPlugin, ToolLspPlugin};
use dsh_mcp::McpManagerPlugin;
use dsh_office_preview::OfficePreviewPlugin;
use dsh_plugin_runtime::PluginRuntimePlugin;
use dsh_preset::{
    AgentPresetPlugin, AgentPresetRegistry, AgentPresetRegistryPlugin, CommandPresetPlugin,
    PersonaPlugin,
};
use dsh_ptc_runtime::{PtcRuntimePlugin, PtcToolExecutorPlugin};
use dsh_sandbox::{
    FsSandboxPlugin, PermissionPresetsPlugin, SandboxLocalPlugin, SandboxMode,
    SandboxPolicyPlugin, UserApprovalPlugin, WorkingDirectoryPlugin,
};
use dsh_schedule::{SchedulePlugin, ToolSchedulePlugin};
use dsh_scope::ScopePlugin;
use dsh_sdk::{SdkHandle, SdkJsonRpcPlugin, SdkStartupPlugin};
use dsh_session::SessionPlugin;
use dsh_session_persistence_jsonl::JsonlPersistencePlugin;
use dsh_session_persistence_sqlite::SqlitePersistencePlugin;
use dsh_session_projection::SessionProjectionPlugin;
use dsh_session_query::{
    SessionLogExportPlugin, ToolSessionListPlugin, ToolSessionSearchPlugin,
};
use dsh_session_query_sqlite::SessionQuerySqlitePlugin;
use dsh_skill::{SkillFilesystemPlugin, ToolSkillPlugin};
use dsh_speech::SpeechPlugin;
use dsh_ssh::SshPlugin;
use dsh_storage::{
    SessionProjectionCachePlugin, StorageJsonPlugin, StoragePlugin, WorkspacePlugin,
};
use dsh_storage_domain::StorageDomainPlugin;
use dsh_storage_sqlite::StorageSqlitePlugin;
use dsh_subagent::{
    SubagentForkInProcessPlugin, SubagentPlugin, SubagentSpawnInProcessPlugin,
    ToolSubagentControlPlugin, ToolSubagentPlugin,
};
use dsh_subprocess::{JobsLocalPlugin, ShellEnvPlugin, SubprocessLocalPlugin, ToolJobsPlugin};
use dsh_system_prompt::SystemPromptPlugin;
use dsh_team::{TeamPlugin, ToolAgentTeamPlugin};
use dsh_telemetry::{
    CommandFeedbackPlugin, MessageFeedbackPlugin, SessionTelemetryPlugin, TelemetryOtlpPlugin,
};
use dsh_terminal::{TerminalPanelPlugin, TerminalPlugin, ToolTerminalPlugin};
use dsh_tool_shell::{
    BashLocalPlugin, PwshLocalPlugin, ToolBashPersistentPlugin, ToolBashPlugin,
    ToolPwshPersistentPlugin, ToolPwshPlugin,
};
use dsh_tools::{NativeToolExecutorPlugin, ToolsPlugin};
use dsh_util::resolve_dsh_home;
use dsh_web::{ToolWebPlugin, WebFetchHttpPlugin, WebPlugin, WebSearchDeepSeekPlugin};
use dsh_webhook::{WebhookGithubPlugin, WebhookPlugin};
use dsh_workflow_ptc::{RalphPlugin, ToolWorkflowPlugin, WorkflowPtcPlugin};
use dsh_worktree::{ToolWorktreePlugin, WorktreePlugin};
use serde_json::{json, Map, Value};

const BASE_PATCH_YAML: &str = r#"
- insert:
    - id: llm
      name: '@deepseek-ai/dsh-llm'
    - id: session
      name: '@deepseek-ai/dsh-session'
    - id: scope
      name: '@deepseek-ai/dsh-scope'
    - id: session-projection
      name: '@deepseek-ai/dsh-session-projection'
    - id: commands
      name: '@deepseek-ai/dsh-commands'
    - id: agent
      name: '@deepseek-ai/dsh-agent'
    - id: agent-default-model
      name: '@deepseek-ai/dsh-agent-default-model'
      config:
        provider: deepseek-official
        model: deepseek-flash
    - id: llm-retry
      name: '@deepseek-ai/dsh-llm-retry'
    - id: session-persistence-jsonl
      name: '@deepseek-ai/dsh-session-persistence-jsonl'
      config:
        root: !!js dshHomePath('sessions')
    - id: working-directory
      name: '@deepseek-ai/dsh-working-directory'
    - id: subprocess
      name: '@deepseek-ai/dsh-subprocess-local'
    - id: sandbox
      name: '@deepseek-ai/dsh-sandbox-local'
    - id: sandbox-policy
      name: '@deepseek-ai/dsh-sandbox-policy'
      config:
        mode: !!js process.env.DSH_PERMISSION_MODE ?? 'workspace-write'
        workspaceRoot: !!js process.cwd()
    - id: approval
      name: '@deepseek-ai/dsh-user-approval'
      config:
        policy: !!js "(process.env.DSH_PERMISSION_MODE ?? 'workspace-write') === 'danger-full-access' ? 'never' : 'ask'"
    - id: permission
      name: '@deepseek-ai/dsh-permission-presets'
      config:
        presets:
          read-only:
            sandbox: read-only
            approval: ask
          workspace-write:
            sandbox: workspace-write
            approval: ask
          danger-full-access:
            sandbox: danger-full-access
            approval: never
    - id: shell-env
      name: '@deepseek-ai/dsh-shell-env'
    - id: jobs
      name: '@deepseek-ai/dsh-jobs-local'
    - id: tools
      name: '@deepseek-ai/dsh-tools'
    - id: system-prompt
      name: '@deepseek-ai/dsh-system-prompt'
      config:
        personaPrefix: ''
    - id: fs-sandbox
      name: '@deepseek-ai/dsh-fs-sandbox'
    - id: fs-local
      name: '@deepseek-ai/dsh-fs-local'
    - id: tool-fs
      name: '@deepseek-ai/dsh-tool-fs'
      config:
        applyPatch: false
    - id: tool-fs-search
      name: '@deepseek-ai/dsh-tool-fs-search'
      config:
        sampleOverCapGlobResults: false
    - id: bash-local
      name: '@deepseek-ai/dsh-bash-local'
      disabled: !!js process.platform === 'win32'
    - id: pwsh-local
      name: '@deepseek-ai/dsh-pwsh-local'
      disabled: !!js process.platform !== 'win32'
    - id: tool-bash
      name: '@deepseek-ai/dsh-tool-bash'
      disabled: !!js process.platform === 'win32'
    - id: tool-pwsh
      name: '@deepseek-ai/dsh-tool-pwsh'
      disabled: !!js process.platform !== 'win32'
    - id: tool-jobs
      name: '@deepseek-ai/dsh-tool-jobs'
    - id: timeout-policy
      name: '@deepseek-ai/dsh-tool-call-timeout-policy'
    - id: token-meter
      name: '@deepseek-ai/dsh-token-meter'
    - id: spill-local
      name: '@deepseek-ai/dsh-spill-local'
    - id: spill-policy
      name: '@deepseek-ai/dsh-spill-policy'
      config:
        maxInlineTokens: 12500
    - id: tool-result-pruner
      name: '@deepseek-ai/dsh-compaction-tool-result-pruner'
      config:
        thresholdChars: 8192
        headChars: 4096
        tailChars: 1024
    - id: compaction-basic
      name: '@deepseek-ai/dsh-compaction-basic'
    - id: repeat-tool-reminder
      name: '@deepseek-ai/dsh-repeat-tool-reminder'
      config:
        thresholds: [3, 5, 8]
        argumentsPreviewChars: 500
    - id: agent-instructions
      name: '@deepseek-ai/dsh-agent-instructions'
      config:
        maxBytes: 65536
    - id: tool-todo
      name: '@deepseek-ai/dsh-tool-todo'
      config:
        allowParallelInProgress: true
    - id: plan-mode
      name: '@deepseek-ai/dsh-plan-mode'
    - id: session-checkpoint-policy
      name: '@deepseek-ai/dsh-session-checkpoint-policy'
    - id: session-query-sqlite
      name: '@deepseek-ai/dsh-session-query-sqlite'
      config:
        path: !!js dshHomePath('indexes', 'session-query.sqlite')
        openAt: first-search
    - id: tool-session-search
      name: '@deepseek-ai/dsh-tool-session-search'
    - id: session-log-export
      name: '@deepseek-ai/dsh-session-log-export'
    - id: subagent
      name: '@deepseek-ai/dsh-subagent'
    - id: subagent-spawn-in-process
      name: '@deepseek-ai/dsh-subagent-spawn-in-process'
      config:
        providerName: spawn
    - id: subagent-fork-in-process
      name: '@deepseek-ai/dsh-subagent-fork-in-process'
      config:
        providerName: fork
    - id: tool-subagent-control
      name: '@deepseek-ai/dsh-tool-subagent-control'
    - id: tool-subagent
      name: '@deepseek-ai/dsh-tool-subagent'
      config:
        provider: spawn
        toolName: subagent
    - id: tool-subagent-fork
      name: '@deepseek-ai/dsh-tool-subagent'
      config:
        provider: fork
        toolName: subagent_fork
    - id: web
      name: '@deepseek-ai/dsh-web'
    - id: web-fetch-http
      name: '@deepseek-ai/dsh-web-fetch-http'
    - id: web-search-deepseek
      name: '@deepseek-ai/dsh-web-search-deepseek'
      config:
        apiKeyEnv: DEEPSEEK_API_KEY
    - id: tool-web
      name: '@deepseek-ai/dsh-tool-web'
      config:
        fetch: true
        searchTimeoutMs: 60000
    - id: agent-loop
      name: '@deepseek-ai/dsh-agent-loop'
    - id: credentials
      name: '@deepseek-ai/dsh-credentials'
    - id: credentials-local
      name: '@deepseek-ai/dsh-credentials-local'
    - id: attachment-local
      name: '@deepseek-ai/dsh-attachment-local'
    - id: file-upload
      name: '@deepseek-ai/dsh-file-upload'
    - id: user-questions
      name: '@deepseek-ai/dsh-user-questions'
    - id: tool-ask-user
      name: '@deepseek-ai/dsh-tool-ask-user'
    - id: mcp-manager
      name: '@deepseek-ai/dsh-mcp-manager'
      config:
        servers: {}
    - id: lsp
      name: '@deepseek-ai/dsh-lsp'
    - id: lsp-stdio
      name: '@deepseek-ai/dsh-lsp-stdio'
      config:
        servers: {}
    - id: tool-lsp
      name: '@deepseek-ai/dsh-tool-lsp'
    - id: skill-filesystem
      name: '@deepseek-ai/dsh-skill-filesystem'
    - id: tool-skill
      name: '@deepseek-ai/dsh-tool-skill'
    - id: fs-observation-policy
      name: '@deepseek-ai/dsh-fs-observation-policy'
    - id: tool-str-replace-editor
      name: '@deepseek-ai/dsh-tool-str-replace-editor'
    - id: tool-bash-persistent
      name: '@deepseek-ai/dsh-tool-bash-persistent'
      disabled: !!js process.platform === 'win32'
    - id: tool-pwsh-persistent
      name: '@deepseek-ai/dsh-tool-pwsh-persistent'
      disabled: !!js process.platform !== 'win32'
    - id: command-compact
      name: '@deepseek-ai/dsh-command-compact'
    - id: compaction-image-offload
      name: '@deepseek-ai/dsh-compaction-image-offload'
    - id: terminal
      name: '@deepseek-ai/dsh-terminal'
    - id: tool-terminal
      name: '@deepseek-ai/dsh-tool-terminal'
    - id: terminal-panel
      name: '@deepseek-ai/dsh-terminal-panel'
    - id: agent-preset-registry
      name: '@deepseek-ai/dsh-agent-preset-registry'
    - id: persona
      name: '@deepseek-ai/dsh-persona'
    - id: command-preset
      name: '@deepseek-ai/dsh-command-preset'
    - id: goal
      name: '@deepseek-ai/dsh-goal'
    - id: command-goal
      name: '@deepseek-ai/dsh-command-goal'
    - id: tool-goal
      name: '@deepseek-ai/dsh-tool-goal'
    - id: goal-round-driver
      name: '@deepseek-ai/dsh-goal-round-driver'
    - id: agent-team
      name: '@deepseek-ai/dsh-agent-team'
    - id: tool-agent-team
      name: '@deepseek-ai/dsh-tool-agent-team'
    - id: deliverable-file-references
      name: '@deepseek-ai/dsh-deliverable-file-references'
    - id: tool-present
      name: '@deepseek-ai/dsh-tool-present'
    - id: workspace-changes
      name: '@deepseek-ai/dsh-workspace-changes'
    - id: session-title
      name: '@deepseek-ai/dsh-session-title'
    - id: session-stats
      name: '@deepseek-ai/dsh-session-stats'
    - id: session-turn-outline
      name: '@deepseek-ai/dsh-session-turn-outline'
    - id: time-context
      name: '@deepseek-ai/dsh-time-context'
    - id: file-reference-local
      name: '@deepseek-ai/dsh-file-reference-local'
    - id: session-reference
      name: '@deepseek-ai/dsh-session-reference'
    - id: tmux-context
      name: '@deepseek-ai/dsh-tmux-context'
    - id: tool-session-control
      name: '@deepseek-ai/dsh-tool-session-control'
    - id: otel
      name: '@deepseek-ai/dsh-otel'
    - id: command-feedback
      name: '@deepseek-ai/dsh-command-feedback'
    - id: message-feedback
      name: '@deepseek-ai/dsh-message-feedback'
    - id: session-telemetry-otel
      name: '@deepseek-ai/dsh-session-telemetry-otel'
    - id: ssh
      name: '@deepseek-ai/dsh-ssh'
    - id: deepseek-auth
      name: '@deepseek-ai/dsh-deepseek-auth'
    - id: deepseek-llm-api-extensions
      name: '@deepseek-ai/dsh-deepseek-llm-api-extensions'
    - id: session-log-deepseek
      name: '@deepseek-ai/dsh-session-log-deepseek'
    - id: plugin-package-inventory-deepseek
      name: '@deepseek-ai/dsh-plugin-package-inventory-deepseek'
    - id: llm-deepseek
      name: '@deepseek-ai/dsh-llm-deepseek-api-key'
    - id: llm-deepseek-account
      name: '@deepseek-ai/dsh-llm-deepseek-account'
    - id: llm-pi-ai
      name: '@deepseek-ai/dsh-llm-pi-ai'
      config:
        providers: {}
    - id: tool-executor-native
      name: '@deepseek-ai/dsh-tool-executor-native'
    - id: ptc-runtime
      name: '@deepseek-ai/dsh-ptc-runtime'
    - id: workflow-ptc
      name: '@deepseek-ai/dsh-workflow-ptc'
    - id: tool-workflow
      name: '@deepseek-ai/dsh-tool-workflow'
    - id: ralph
      name: '@deepseek-ai/dsh-ralph'
    - id: browser-policy
      name: '@deepseek-ai/dsh-browser-policy'
      inject: [tools]
    - id: generative-ui
      name: '@deepseek-ai/dsh-generative-ui'
      inject: [tools, systemPrompt]
    - id: office-preview
      name: '@deepseek-ai/dsh-office-preview'
      inject: [tools]
    - id: speech
      name: '@deepseek-ai/dsh-speech'
      inject: [tools]
      disabled: true
    - id: worktree
      name: '@deepseek-ai/dsh-experimental-worktree'
    - id: tool-worktree
      name: '@deepseek-ai/dsh-experimental-tool-worktree'
    - id: forge
      name: '@deepseek-ai/dsh-experimental-forge'
    - id: forge-session
      name: '@deepseek-ai/dsh-experimental-forge-session'
    - id: webhook
      name: '@deepseek-ai/dsh-webhook'
    - id: cli-accounts
      name: '@deepseek-ai/dsh-cli-accounts'
    - id: hooks-claude-code
      name: '@deepseek-ai/dsh-hooks-claude-code'
      disabled: true
    - id: hooks-codex
      name: '@deepseek-ai/dsh-hooks-codex'
      disabled: true
    - id: feishu
      name: '@deepseek-ai/dsh-feishu'
      disabled: true
    - id: dingtalk
      name: '@deepseek-ai/dsh-dingtalk'
      disabled: true
    - id: wecom
      name: '@deepseek-ai/dsh-wecom'
      disabled: true
    - id: tencent-meeting
      name: '@deepseek-ai/dsh-tencent-meeting'
      disabled: true
    - id: linear
      name: '@deepseek-ai/dsh-linear'
      disabled: true
    - id: notion
      name: '@deepseek-ai/dsh-notion'
      disabled: true
    - id: tencent-docs
      name: '@deepseek-ai/dsh-tencent-docs'
      disabled: true
"#;

const HEADLESS_PATCH_YAML: &str = r#"
- id: system-prompt
  config:
    personaPrefix: 'You are a coding agent powered by the {{model}} model.'
- id: sandbox-policy
  inject: [headlessStartup]
  config:
    mode: !!js process.env.DSH_PERMISSION_MODE ?? 'workspace-write'
    workspaceRoot: !!js process.cwd()
    additionalWritableRoots: !!js ctx.headlessStartup.additionalWritableRoots
- insert:
    - id: headless-runner
      name: '@deepseek-ai/dsh-headless'
      inject: [headlessStartup]
      config:
        task: !!js ctx.headlessStartup.task
        sessionId: !!js ctx.headlessStartup.sessionId
        json: !!js ctx.headlessStartup.json
"#;

const WEB_PATCH_YAML: &str = r#"
- id: system-prompt
  config:
    personaPrefix: 'You are a coding agent powered by the {{model}} model.'
- id: approval
  config:
    policy: ask
- insert:
    - id: storage
      name: '@deepseek-ai/dsh-storage'
    - id: storage-json
      name: '@deepseek-ai/dsh-storage-json'
      inject: [storageHub]
      config:
        root: !!js dshHomePath('storages')
    - id: storage-sqlite
      name: '@deepseek-ai/dsh-storage-sqlite'
      inject: [storageHub]
      config:
        path: !!js dshHomePath('storages', 'kv.sqlite')
    - id: storage-domain
      name: '@deepseek-ai/dsh-storage-domain'
      inject: [storageHub]
      config:
        backend: sqlite
    - id: workspace
      name: '@deepseek-ai/dsh-workspace'
      inject: [storage]
    - id: tool-session-list
      name: '@deepseek-ai/dsh-tool-session-list'
    - id: session-projection-cache
      name: '@deepseek-ai/dsh-session-projection-cache'
      inject: [storage]
    - id: api-gateway
      name: '@deepseek-ai/dsh-api-gateway'
    - id: remote-access
      name: '@deepseek-ai/dsh-api-remote-access'
      inject: [typertGateway]
    - id: api-remotes
      name: '@deepseek-ai/dsh-api-remotes'
      inject: [typertGateway]
    - id: webserver
      name: '@deepseek-ai/dsh-host-webserver'
      inject: [typertGateway, storage, webStartup]
      config:
        host: !!js ctx.webStartup.host ?? '127.0.0.1'
        port: !!js ctx.webStartup.port ?? 3080
        trustedHosts: !!js ctx.webStartup.trustedHosts ?? []
    - id: session-controller
      name: '@deepseek-ai/dsh-api-session-controller'
      inject: [typertGateway, sessions, agents]
    - id: workspace-controller
      name: '@deepseek-ai/dsh-api-workspace-controller'
      inject: [typertGateway, workspaceRegistry]
    - id: settings-controller
      name: '@deepseek-ai/dsh-api-settings-controller'
      inject: [typertGateway, storage]
    - id: job-controller
      name: '@deepseek-ai/dsh-api-job-controller'
      inject: [typertGateway, jobs]
    - id: workspace-files
      name: '@deepseek-ai/dsh-api-workspace-files'
      inject: [typertGateway, workingDirectory]
    - id: terminal-controller
      name: '@deepseek-ai/dsh-api-terminal-controller'
      inject: [typertGateway, terminals]
    - id: mcp-controller
      name: '@deepseek-ai/dsh-api-mcp-controller'
      inject: [typertGateway, mcpManager]
    - id: schedule
      name: '@deepseek-ai/dsh-schedule'
      inject: [storage, sessions, agents]
    - id: tool-schedule
      name: '@deepseek-ai/dsh-tool-schedule'
      inject: [tools, schedules]
    - id: schedule-controller
      name: '@deepseek-ai/dsh-api-schedule-controller'
      inject: [typertGateway, schedules]
    - id: file-upload-controller
      name: '@deepseek-ai/dsh-api-file-upload-controller'
      inject: [typertGateway, fileUploads]
    - id: credentials-controller
      name: '@deepseek-ai/dsh-api-credentials-controller'
      inject: [typertGateway, credentials]
    - id: deepseek-account
      name: '@deepseek-ai/dsh-deepseek-account'
      inject: [typertGateway, credentials]
    - id: session-export-controller
      name: '@deepseek-ai/dsh-api-session-export-controller'
      inject: [typertGateway, sessionQuery]
    - id: config-editor
      name: '@deepseek-ai/dsh-config-editor'
      config:
        profile: web
    - id: plugin-runtime
      name: '@deepseek-ai/dsh-plugin-runtime'
      inject: [typertGateway, tools, commands, systemPrompt]
    - id: open-in-app
      name: '@deepseek-ai/dsh-host-open-in-app'
      inject: [typertGateway]
    - id: directory-picker-native
      name: '@deepseek-ai/dsh-host-directory-picker-native'
      inject: [typertGateway]
    - id: plugin-inventory
      name: '@deepseek-ai/dsh-host-plugin-inventory'
      inject: [typertGateway, configEditor, pluginRuntime]
"#;

const SDK_PATCH_YAML: &str = r#"
- id: system-prompt
  config:
    personaPrefix: 'You are a coding agent powered by the {{model}} model.'
- insert:
    - id: sdk-app-startup
      name: '@deepseek-ai/dsh-sdk-app'
      config:
        profile: sdk
    - id: sdk-jsonrpc-server
      name: '@deepseek-ai/dsh-sdk-jsonrpc-server'
      config:
        maxTokensAsSuccess: true
"#;

const SDK_MINIMAL_PATCH_YAML: &str = r#"
- insert:
    - id: sdk-app-startup
      name: '@deepseek-ai/dsh-sdk-app'
      config:
        profile: sdk-minimal
    - id: sdk-jsonrpc-server
      name: '@deepseek-ai/dsh-sdk-jsonrpc-server'
      config:
        maxTokensAsSuccess: false
    - id: llm-deepseek
      name: '@deepseek-ai/dsh-llm-deepseek-api-key'
    - id: sandbox
      name: '@deepseek-ai/dsh-sandbox-local'
    - id: session-projection
      name: '@deepseek-ai/dsh-session-projection'
    - id: fs-local
      name: '@deepseek-ai/dsh-fs-local'
    - id: attachment-local
      name: '@deepseek-ai/dsh-attachment-local'
    - id: tool-fs
      name: '@deepseek-ai/dsh-tool-fs'
      config:
        read: false
        readImage: true
        write: false
        edit: false
    - id: working-directory
      name: '@deepseek-ai/dsh-working-directory'
    - id: token-meter
      name: '@deepseek-ai/dsh-token-meter'
    - id: compaction-basic
      name: '@deepseek-ai/dsh-compaction-basic'
    - id: compaction-image-offload
      name: '@deepseek-ai/dsh-compaction-image-offload'
    - id: sandbox-policy
      name: '@deepseek-ai/dsh-sandbox-policy'
      config:
        mode: danger-full-access
        workspaceRoot: !!js process.cwd()
    - id: subprocess
      name: '@deepseek-ai/dsh-subprocess-local'
    - id: llm
      name: '@deepseek-ai/dsh-llm'
    - id: session
      name: '@deepseek-ai/dsh-session'
    - id: commands
      name: '@deepseek-ai/dsh-commands'
    - id: system-prompt
      name: '@deepseek-ai/dsh-system-prompt'
      config:
        personaPrefix: !!js process.env.DSH_SYSTEM_PROMPT ?? 'You are a helpful software engineer assistant.'
    - id: tools
      name: '@deepseek-ai/dsh-tools'
    - id: agent
      name: '@deepseek-ai/dsh-agent'
    - id: llm-retry
      name: '@deepseek-ai/dsh-llm-retry'
    - id: jobs
      name: '@deepseek-ai/dsh-jobs-local'
    - id: agent-loop
      name: '@deepseek-ai/dsh-agent-loop'
    - id: bash-local
      name: '@deepseek-ai/dsh-bash-local'
    - id: pwsh-local
      name: '@deepseek-ai/dsh-pwsh-local'
    - id: tool-bash-persistent
      name: '@deepseek-ai/dsh-tool-bash-persistent'
      disabled: !!js process.platform === 'win32'
    - id: tool-pwsh-persistent
      name: '@deepseek-ai/dsh-tool-pwsh-persistent'
      disabled: !!js process.platform !== 'win32'
    - id: session-persistence-jsonl
      name: '@deepseek-ai/dsh-session-persistence-jsonl'
      config:
        root: !!js dshHomePath('sessions')
    - id: session-checkpoint-policy
      name: '@deepseek-ai/dsh-session-checkpoint-policy'
    - id: session-query-sqlite
      name: '@deepseek-ai/dsh-session-query-sqlite'
      config:
        path: !!js dshHomePath('indexes', 'session-query.sqlite')
        openAt: first-search
    - id: tool-session-search
      name: '@deepseek-ai/dsh-tool-session-search'
    - id: session-log-export
      name: '@deepseek-ai/dsh-session-log-export'
"#;

const ACP_PATCH_YAML: &str = r#"
- id: system-prompt
  config:
    personaPrefix: 'You are a coding agent powered by the {{model}} model.'
- insert:
    - id: acp-app-startup
      name: '@deepseek-ai/dsh-acp-app'
    - id: acp
      name: '@deepseek-ai/dsh-acp'
      config:
        provider: deepseek-official
        model: deepseek-flash
"#;

struct LlmRuntimePlugin;

impl Plugin for LlmRuntimePlugin {
    fn name(&self) -> &'static str {
        "llm"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        _config: Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            LlmRuntime::new(ctx.clone());
            Ok(())
        })
    }
}

/// Must only be called from `fn main()` before constructing the Tokio runtime,
/// while the process is strictly single-threaded.
unsafe fn load_dotenv_single_threaded() {
    for candidate in [
        std::env::current_dir().ok().map(|d| d.join(".env")),
        Some(resolve_dsh_home(None).join(".env")),
    ]
    .into_iter()
    .flatten()
    {
        if let Ok(content) = std::fs::read_to_string(&candidate) {
            for line in content.lines() {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                if let Some((k, v)) = line.split_once('=') {
                    let k = k.trim();
                    let v = v.trim().trim_matches('"').trim_matches('\'');
                    if std::env::var_os(k).is_none() {
                        unsafe {
                            std::env::set_var(k, v);
                        }
                    }
                }
            }
        }
    }
}

struct CliArgs {
    profile: String,
    dump_config: bool,
    json: bool,
    session_id: Option<String>,
    model: Option<String>,
    permission_mode: Option<SandboxMode>,
    add_dirs: Vec<String>,
    patch_files: Vec<PathBuf>,
    bundle_files: Vec<PathBuf>,
    host: Option<String>,
    port: Option<u16>,
    trusted_hosts: Vec<String>,
    frontend_dist: Option<PathBuf>,
    client_packages_root: Option<PathBuf>,
    client_boot_graph: Option<PathBuf>,
    open_browser: bool,
    task: Option<String>,
    help: bool,
}

fn parse_args() -> anyhow::Result<CliArgs> {
    let mut args = std::env::args().skip(1).peekable();
    let mut profile = "headless".to_string();
    let mut dump_config = false;
    let mut json = false;
    let mut session_id = None;
    let mut model = None;
    let mut permission_mode = None;
    let mut add_dirs = Vec::new();
    let mut patch_files = Vec::new();
    let mut bundle_files = Vec::new();
    let mut host = None;
    let mut port = None;
    let mut trusted_hosts = Vec::new();
    let mut frontend_dist = None;
    let mut client_packages_root = None;
    let mut client_boot_graph = None;
    let mut open_browser = false;
    let mut positional = Vec::new();
    let mut help = false;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => help = true,
            "--dump-config" => dump_config = true,
            "--json" => json = true,
            "--profile" => {
                profile = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--profile requires a value"))?;
            }
            "--session-id" => {
                session_id = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--session-id requires a value"))?,
                );
            }
            "--model" => {
                model = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--model requires a value"))?,
                );
            }
            "--permission-mode" => {
                let raw = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--permission-mode requires a value"))?;
                permission_mode = Some(SandboxMode::parse_str(&raw)?);
            }
            "--add-dir" => {
                let raw = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--add-dir requires a path"))?;
                let pb = PathBuf::from(&raw);
                let abs = if pb.is_absolute() {
                    pb
                } else {
                    std::env::current_dir()?.join(pb)
                };
                add_dirs.push(abs.to_string_lossy().into_owned());
            }
            "--patch" => {
                let p = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--patch requires a path"))?;
                patch_files.push(PathBuf::from(p));
            }
            "--bundle-patch" => {
                let path = args.next()
                    .ok_or_else(|| anyhow::anyhow!("--bundle-patch requires a path"))?;
                bundle_files.push(PathBuf::from(path));
            }
            "--host" => {
                host = Some(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--host requires a value"))?,
                );
            }
            "--port" => {
                let raw = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--port requires a value"))?;
                port = Some(raw.parse::<u16>()?);
            }
            "--trusted-host" => {
                trusted_hosts.push(
                    args.next()
                        .ok_or_else(|| anyhow::anyhow!("--trusted-host requires a value"))?,
                );
            }
            "--frontend-dist" => {
                let p = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--frontend-dist requires a path"))?;
                frontend_dist = Some(PathBuf::from(p));
            }
            "--client-packages-root" => {
                let p = args
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("--client-packages-root requires a path"))?;
                client_packages_root = Some(PathBuf::from(p));
            }
            "--client-boot-graph" => {
                let path = args.next()
                    .ok_or_else(|| anyhow::anyhow!("--client-boot-graph requires a path"))?;
                client_boot_graph = Some(PathBuf::from(path));
            }
            "--open-browser" => open_browser = true,
            "--no-open-browser" => open_browser = false,
            "--" => {
                positional.extend(args);
                break;
            }
            other if !other.starts_with('-') || other == "-" => {
                positional.push(arg);
            }
            unknown => {
                anyhow::bail!("unknown option: {unknown}");
            }
        }
    }

    let task = if positional.is_empty() {
        let interactive_or_server = matches!(
            profile.as_str(),
            "web" | "sdk" | "sdk-minimal" | "acp"
        );
        if !atty_is_tty() && !dump_config && !help && !interactive_or_server {
            let mut buf = String::new();
            std::io::stdin().read_to_string(&mut buf)?;
            let trimmed = buf.trim().to_string();
            (!trimmed.is_empty()).then_some(trimmed)
        } else {
            None
        }
    } else if positional.len() == 1 && positional[0] == "-" {
        let mut buf = String::new();
        std::io::stdin().read_to_string(&mut buf)?;
        Some(buf.trim().to_string())
    } else {
        Some(positional.join(" "))
    };

    Ok(CliArgs {
        profile,
        dump_config,
        json,
        session_id,
        model,
        permission_mode,
        add_dirs,
        patch_files,
        bundle_files,
        host,
        port,
        trusted_hosts,
        frontend_dist,
        client_packages_root,
        client_boot_graph,
        open_browser,
        task,
        help,
    })
}

fn atty_is_tty() -> bool {
    use std::io::IsTerminal;
    std::io::stdin().is_terminal()
}

fn main() -> anyhow::Result<()> {
    // Load `.env` strictly before starting the multi-threaded Tokio runtime.
    unsafe {
        load_dotenv_single_threaded();
    }

    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .init();

    let cli = parse_args()?;
    if cli.help {
        println!(
            "dsh (Rust port of DeepSeek Harness)\n\n\
             Usage: dsh [options] [task...]\n\n\
             Options:\n\
               --profile <name>              Select profile: headless | web | sdk | sdk-minimal | acp (default: headless)\n\
               --model <id>                  Override default model (e.g. deepseek-flash, deepseek-chat)\n\
               --permission-mode <mode>      Sandbox mode: read-only | workspace-write | danger-full-access\n\
               --add-dir <path>              Add extra writable directory (repeatable)\n\
               --session-id <id>             Resume an existing persisted session\n\
               --json                        Emit newline-delimited JSON events to stdout\n\
               --host <addr>                 Web server bind host (default: 127.0.0.1)\n\
               --port <port>                 Web server bind port (default: 3080)\n\
               --trusted-host <host>         Add trusted Host/Origin for web mode (repeatable)\n\
               --frontend-dist <dir>         Path to built web frontend dist directory\n\
               --client-packages-root <dir>  Path to packages root for client modules\n\
               --client-boot-graph <file>    Use a matching upstream Web boot manifest\n\
               --bundle-patch <file>         Replace built-in bundles with explicit ordered files (repeatable)\n\
               --open-browser                Open authenticated URL in default browser (web mode)\n\
               --no-open-browser             Do not open browser automatically\n\
               --patch <file>                Apply an extra cordis.patch.yml overlay\n\
               --dump-config                 Print composed plugin entries and exit\n\
               -h, --help                    Show this help"
        );
        return Ok(());
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async_main(cli))
}

async fn async_main(cli: CliArgs) -> anyhow::Result<()> {
    let ctx = Context::root();

    let mut startup = Map::new();
    startup.insert(
        "task".into(),
        cli.task.clone().map(Value::String).unwrap_or(Value::Null),
    );
    startup.insert(
        "sessionId".into(),
        cli.session_id
            .clone()
            .map(Value::String)
            .unwrap_or(Value::Null),
    );
    startup.insert("json".into(), Value::Bool(cli.json));
    startup.insert(
        "additionalWritableRoots".into(),
        Value::Array(cli.add_dirs.iter().cloned().map(Value::String).collect()),
    );
    ctx.provide_named("headlessStartup", Arc::new(startup));
    let mut profile_context = Map::new();
    profile_context.insert("name".into(), Value::String(cli.profile.clone()));
    ctx.provide_named("profileContext", Arc::new(profile_context));

    let mut web_startup = Map::new();
    web_startup.insert(
        "host".into(),
        cli.host.clone().map(Value::String).unwrap_or(Value::Null),
    );
    web_startup.insert(
        "port".into(),
        cli.port
            .map(|p| Value::Number(p.into()))
            .unwrap_or(Value::Null),
    );
    web_startup.insert(
        "trustedHosts".into(),
        if cli.trusted_hosts.is_empty() {
            Value::Null
        } else {
            json!(cli.trusted_hosts)
        },
    );
    web_startup.insert("openBrowser".into(), Value::Bool(cli.open_browser));
    ctx.provide_named("webStartup", Arc::new(web_startup));

    let is_web = cli.profile == "web";
    let is_sdk = cli.profile == "sdk" || cli.profile == "sdk-minimal";
    let is_acp = cli.profile == "acp";

    let extra_refs: Vec<&std::path::Path> = cli.patch_files.iter().map(|p| p.as_path()).collect();
    let mut entries = if !cli.bundle_files.is_empty() {
        let bundles: Vec<_> = cli.bundle_files.iter().map(|file| file.as_path()).collect();
        compose_profile_entries_from_files(&bundles, &cli.profile, &extra_refs)?
    } else {
        let layers: &[&str] = match cli.profile.as_str() {
            "sdk-minimal" => &[SDK_MINIMAL_PATCH_YAML],
            "sdk" => &[BASE_PATCH_YAML, SDK_PATCH_YAML],
            "acp" => &[BASE_PATCH_YAML, ACP_PATCH_YAML],
            "web" => &[BASE_PATCH_YAML, WEB_PATCH_YAML],
            _ => &[BASE_PATCH_YAML, HEADLESS_PATCH_YAML],
        };
        compose_profile_entries(layers, &cli.profile, &extra_refs)?
    };

    if is_web {
        for e in &mut entries {
            if e.id.as_deref() == Some("webserver")
                && let Some(obj) = e.config.as_object_mut()
            {
                if let Some(ref h) = cli.host {
                    obj.insert("host".into(), json!(h));
                }
                if let Some(p) = cli.port {
                    obj.insert("port".into(), json!(p));
                }
                if !cli.trusted_hosts.is_empty() {
                    obj.insert("trustedHosts".into(), json!(cli.trusted_hosts));
                }
                if let Some(ref dist) = cli.frontend_dist {
                    obj.insert("frontendDist".into(), json!(dist.to_string_lossy()));
                }
                if let Some(ref pkg_root) = cli.client_packages_root {
                    obj.insert(
                        "clientPackagesRoot".into(),
                        json!(pkg_root.to_string_lossy()),
                    );
                }
                if let Some(ref graph) = cli.client_boot_graph {
                    obj.insert("clientBootGraph".into(), json!(graph.to_string_lossy()));
                }
            }
        }
    }

    if let Some(ref model_override) = cli.model {
        for e in &mut entries {
            if e.id.as_deref() == Some("agent-default-model")
                && let Some(obj) = e.config.as_object_mut()
            {
                obj.insert("model".into(), json!(model_override));
            }
        }
    }

    if let Some(perm_mode) = cli.permission_mode {
        for e in &mut entries {
            if e.id.as_deref() == Some("sandbox-policy")
                && let Some(obj) = e.config.as_object_mut()
            {
                obj.insert("mode".into(), json!(perm_mode.as_str()));
            }
            if e.id.as_deref() == Some("approval")
                && let Some(obj) = e.config.as_object_mut()
            {
                let pol = if perm_mode == SandboxMode::DangerFullAccess {
                    "never"
                } else {
                    "ask"
                };
                obj.insert("policy".into(), json!(pol));
            }
        }
    }

    if cli.dump_config {
        let dumped = resolve_entries_for_dump(&entries, &ctx)?;
        println!("{}", serde_json::to_string_pretty(&dumped)?);
        return Ok(());
    }

    if cli.profile == "headless" && cli.task.is_none() {
        anyhow::bail!(
            "no task provided (pass a prompt argument or pipe via stdin; use --help for usage)"
        );
    }

    async_main_continue(ctx, entries, cli, is_web, is_sdk, is_acp).await
}

fn build_plugin_registry() -> PluginRegistry {
    let mut registry = PluginRegistry::new();
    registry.register(Arc::new(LlmRuntimePlugin));
    registry.register(Arc::new(SessionPlugin));
    registry.register(Arc::new(AgentPlugin));
    registry.register(Arc::new(AgentDefaultModelPlugin));
    registry.register(Arc::new(LlmRetryPlugin));
    registry.register(Arc::new(JsonlPersistencePlugin));
    registry.register(Arc::new(WorkingDirectoryPlugin));
    registry.register(Arc::new(SubprocessLocalPlugin));
    registry.register(Arc::new(SandboxLocalPlugin));
    registry.register(Arc::new(SandboxPolicyPlugin));
    registry.register(Arc::new(UserApprovalPlugin));
    registry.register(Arc::new(PermissionPresetsPlugin));
    registry.register(Arc::new(ShellEnvPlugin));
    registry.register(Arc::new(JobsLocalPlugin));
    registry.register(Arc::new(ToolsPlugin));
    registry.register(Arc::new(SystemPromptPlugin));
    registry.register(Arc::new(FsSandboxPlugin));
    registry.register(Arc::new(FsLocalPlugin));
    registry.register(Arc::new(ToolFsPlugin));
    registry.register(Arc::new(ToolFsSearchPlugin));
    registry.register(Arc::new(BashLocalPlugin));
    registry.register(Arc::new(PwshLocalPlugin));
    registry.register(Arc::new(ToolBashPlugin));
    registry.register(Arc::new(ToolPwshPlugin));
    registry.register(Arc::new(ToolJobsPlugin));
    registry.register(Arc::new(TimeoutPolicyPlugin));
    registry.register_alias("@deepseek-ai/dsh-tool-call-timeout-policy", "timeout-policy");
    registry.register(Arc::new(TokenMeterPlugin));
    registry.register(Arc::new(SpillLocalPlugin));
    registry.register(Arc::new(SpillPolicyPlugin));
    registry.register(Arc::new(ToolResultPrunerPlugin));
    registry.register(Arc::new(CompactionBasicPlugin));
    registry.register(Arc::new(RepeatToolReminderPlugin));
    registry.register(Arc::new(AgentInstructionsPlugin));
    registry.register(Arc::new(ToolTodoPlugin));
    registry.register(Arc::new(PlanModePlugin));
    registry.register(Arc::new(SessionCheckpointPolicyPlugin));
    registry.register(Arc::new(SubagentPlugin));
    registry.register(Arc::new(SubagentSpawnInProcessPlugin));
    registry.register(Arc::new(SubagentForkInProcessPlugin));
    registry.register(Arc::new(ToolSubagentControlPlugin));
    registry.register(Arc::new(ToolSubagentPlugin));
    registry.register(Arc::new(WebPlugin));
    registry.register(Arc::new(WebFetchHttpPlugin));
    registry.register(Arc::new(WebSearchDeepSeekPlugin));
    registry.register(Arc::new(ToolWebPlugin));
    registry.register(Arc::new(AgentLoopPlugin));
    registry.register(Arc::new(DeepSeekApiKeyPlugin));
    registry.register(Arc::new(HeadlessRunnerPlugin));
    registry.register_alias("@deepseek-ai/dsh-headless", "headless-runner");
    registry.register(Arc::new(StoragePlugin));
    registry.register(Arc::new(StorageJsonPlugin));
    registry.register(Arc::new(WorkspacePlugin));
    registry.register(Arc::new(SessionProjectionCachePlugin));
    registry.register(Arc::new(ApiGatewayPlugin));
    registry.register(Arc::new(WebServerPlugin));
    registry.register(Arc::new(SessionControllerPlugin));
    registry.register(Arc::new(WorkspaceControllerPlugin));
    registry.register(Arc::new(SettingsControllerPlugin));
    registry.register(Arc::new(JobControllerPlugin));
    registry.register(Arc::new(WorkspaceFilesPlugin));
    registry.register(Arc::new(CredentialsPlugin));
    registry.register(Arc::new(CredentialsLocalPlugin));
    registry.register(Arc::new(AttachmentLocalPlugin));
    registry.register(Arc::new(FileUploadPlugin));
    registry.register(Arc::new(UserQuestionsPlugin));
    registry.register(Arc::new(ToolAskUserPlugin));
    registry.register(Arc::new(TerminalPlugin));
    registry.register(Arc::new(McpManagerPlugin));
    registry.register(Arc::new(LspPlugin));
    registry.register(Arc::new(LspStdioPlugin));
    registry.register(Arc::new(ToolLspPlugin));
    registry.register(Arc::new(SchedulePlugin));
    registry.register(Arc::new(ToolSchedulePlugin));
    registry.register(Arc::new(SkillFilesystemPlugin));
    registry.register(Arc::new(ToolSkillPlugin));
    registry.register(Arc::new(TerminalControllerPlugin));
    registry.register(Arc::new(McpControllerPlugin));
    registry.register(Arc::new(ScheduleControllerPlugin));
    registry.register(Arc::new(UploadControllerPlugin));
    registry.register(Arc::new(CredentialsControllerPlugin));
    registry.register(Arc::new(ScopePlugin));
    registry.register(Arc::new(SessionProjectionPlugin));
    registry.register(Arc::new(CommandsPlugin));
    registry.register(Arc::new(CommandCompactPlugin));
    registry.register(Arc::new(CompactionImageOffloadPlugin));
    registry.register(Arc::new(ToolBashPersistentPlugin));
    registry.register(Arc::new(ToolPwshPersistentPlugin));
    registry.register(Arc::new(FsObservationPolicyPlugin));
    registry.register(Arc::new(ToolStrReplaceEditorPlugin));
    registry.register(Arc::new(ToolTerminalPlugin));
    registry.register(Arc::new(TerminalPanelPlugin));
    registry.register(Arc::new(AgentPresetRegistryPlugin));
    registry.register(Arc::new(AgentPresetPlugin));
    registry.register(Arc::new(PersonaPlugin));
    registry.register(Arc::new(CommandPresetPlugin));
    registry.register(Arc::new(GoalPlugin));
    registry.register(Arc::new(CommandGoalPlugin));
    registry.register(Arc::new(ToolGoalPlugin));
    registry.register(Arc::new(GoalRoundDriverPlugin));
    registry.register(Arc::new(TeamPlugin));
    registry.register(Arc::new(ToolAgentTeamPlugin));
    registry.register(Arc::new(DeliverableFileReferencesPlugin));
    registry.register(Arc::new(ToolPresentPlugin));
    registry.register(Arc::new(WorkspaceChangesPlugin));
    registry.register(Arc::new(SdkStartupPlugin));
    registry.register(Arc::new(SdkJsonRpcPlugin));
    registry.register(Arc::new(AcpStartupPlugin));
    registry.register(Arc::new(AcpPlugin));
    registry.register(Arc::new(StorageSqlitePlugin));
    registry.register(Arc::new(StorageDomainPlugin));
    registry.register(Arc::new(SqlitePersistencePlugin));
    registry.register(Arc::new(SessionQuerySqlitePlugin));
    registry.register(Arc::new(ToolSessionListPlugin));
    registry.register(Arc::new(ToolSessionSearchPlugin));
    registry.register(Arc::new(SessionLogExportPlugin));
    registry.register(Arc::new(SessionExportControllerPlugin));
    registry.register(Arc::new(DeepSeekAuthPlugin));
    registry.register(Arc::new(DeepSeekAccountPlugin));
    registry.register(Arc::new(DeepSeekLlmApiExtensionsPlugin));
    registry.register(Arc::new(SessionLogDeepSeekPlugin));
    registry.register(Arc::new(PluginPackageInventoryDeepSeekPlugin));
    registry.register(Arc::new(DeepSeekAccountLlmPlugin));
    registry.register(Arc::new(LlmPiAiPlugin));
    registry.register(Arc::new(SessionTitlePlugin));
    registry.register(Arc::new(SessionStatsPlugin));
    registry.register(Arc::new(SessionTurnOutlinePlugin));
    registry.register(Arc::new(TimeContextPlugin));
    registry.register(Arc::new(FileReferenceLocalPlugin));
    registry.register(Arc::new(SessionReferencePlugin));
    registry.register(Arc::new(TmuxContextPlugin));
    registry.register(Arc::new(ToolSessionControlPlugin));
    registry.register(Arc::new(TelemetryOtlpPlugin));
    registry.register(Arc::new(CommandFeedbackPlugin));
    registry.register(Arc::new(MessageFeedbackPlugin));
    registry.register(Arc::new(SessionTelemetryPlugin));
    registry.register(Arc::new(SshPlugin));
    registry.register(Arc::new(NativeToolExecutorPlugin));
    registry.register(Arc::new(PtcToolExecutorPlugin));
    registry.register(Arc::new(PtcRuntimePlugin));
    registry.register_alias("@deepseek-ai/dsh-ptc-runtime-node", "ptc-runtime");
    registry.register(Arc::new(WorkflowPtcPlugin));
    registry.register(Arc::new(ToolWorkflowPlugin));
    registry.register(Arc::new(RalphPlugin));
    registry.register(Arc::new(ConfigEditorPlugin));
    registry.register(Arc::new(PluginRuntimePlugin));
    registry.register(Arc::new(RemoteAccessPlugin));
    registry.register(Arc::new(ApiRemotesPlugin));
    registry.register(Arc::new(OpenInAppPlugin));
    registry.register(Arc::new(DirectoryPickerPlugin));
    registry.register(Arc::new(PluginInventoryPlugin));
    registry.register(Arc::new(BrowserPolicyPlugin));
    registry.register(Arc::new(GenerativeUiPlugin));
    registry.register(Arc::new(OfficePreviewPlugin));
    registry.register(Arc::new(SpeechPlugin));
    registry.register(Arc::new(HooksClaudeCodePlugin));
    registry.register(Arc::new(HooksCodexPlugin));
    registry.register(Arc::new(WorktreePlugin));
    registry.register(Arc::new(ToolWorktreePlugin));
    registry.register(Arc::new(ForgePlugin));
    registry.register(Arc::new(ForgeGithubPlugin));
    registry.register(Arc::new(ForgeGitlabPlugin));
    registry.register(Arc::new(ForgeSessionPlugin));
    registry.register(Arc::new(WebhookPlugin));
    registry.register(Arc::new(WebhookGithubPlugin));
    registry.register(Arc::new(CliAccountsPlugin));
    registry.register(Arc::new(FeishuPlugin));
    registry.register(Arc::new(DingtalkPlugin));
    registry.register(Arc::new(WecomPlugin));
    registry.register(Arc::new(TencentMeetingPlugin));
    registry.register(Arc::new(LinearPlugin));
    registry.register(Arc::new(NotionPlugin));
    registry.register(Arc::new(TencentDocsPlugin));
    registry
}

async fn async_main_continue(
    ctx: Context,
    entries: Vec<dsh_boot::EntryOptions>,
    cli: CliArgs,
    is_web: bool,
    is_sdk: bool,
    is_acp: bool,
) -> anyhow::Result<()> {
    let registry = build_plugin_registry();
    let mounted = match registry.mount_entries(&ctx, &entries).await {
        Ok(mounted) => mounted,
        Err(error) => {
            ctx.dispose();
            return Err(error);
        }
    };
    if cli.profile == "headless" && !mounted.iter().any(|name| name == "headless-runner") {
        ctx.dispose();
        anyhow::bail!("Headless runner did not mount");
    }
    if let Some(preset_reg) = ctx.get::<AgentPresetRegistry>() {
        preset_reg.set_plugin_registry(Arc::new(build_plugin_registry()));
    }
    let result = run_mounted_profile(&ctx, &cli, is_web, is_sdk, is_acp).await;
    ctx.dispose();
    result
}

async fn run_mounted_profile(
    ctx: &Context,
    cli: &CliArgs,
    is_web: bool,
    is_sdk: bool,
    is_acp: bool,
) -> anyhow::Result<()> {
    if is_sdk {
        let handle_lock = ctx
            .get_named("sdkHandle")
            .and_then(|any| any.downcast::<tokio::sync::Mutex<Option<SdkHandle>>>().ok())
            .ok_or_else(|| anyhow::anyhow!("SDK stdio service did not mount for profile {}", cli.profile))?;
        let handle = handle_lock.lock().await.take()
            .ok_or_else(|| anyhow::anyhow!("SDK stdio service has no active handle"))?;
        handle.join().await?;
    } else if is_acp {
        let handle_lock = ctx
            .get_named("acpHandle")
            .and_then(|any| any.downcast::<tokio::sync::Mutex<Option<AcpHandle>>>().ok())
            .ok_or_else(|| anyhow::anyhow!("ACP stdio service did not mount"))?;
        let handle = handle_lock.lock().await.take()
            .ok_or_else(|| anyhow::anyhow!("ACP stdio service has no active handle"))?;
        handle.join().await?;
    } else if is_web {
        let handle = ctx
            .get_named("webServer")
            .and_then(|any| any.downcast::<WebServerHandle>().ok())
            .ok_or_else(|| anyhow::anyhow!("webServer failed to mount in web profile"))?;
        let url = handle.authenticated_url();
        println!("dsh web listening at {url}");
        if cli.open_browser {
            #[cfg(target_os = "windows")]
            let _ = std::process::Command::new("cmd")
                .args(["/C", "start", "", &url])
                .spawn();
            #[cfg(target_os = "macos")]
            let _ = std::process::Command::new("open").arg(&url).spawn();
            #[cfg(all(unix, not(target_os = "macos")))]
            let _ = std::process::Command::new("xdg-open").arg(&url).spawn();
        }
        tokio::signal::ctrl_c().await?;
        handle.shutdown().await;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sdk_sdk_minimal_and_acp_profiles_resolve_for_dump_config() {
        let ctx = Context::root();
        let mut startup = Map::new();
        startup.insert("task".into(), Value::Null);
        startup.insert("sessionId".into(), Value::Null);
        startup.insert("json".into(), Value::Bool(false));
        startup.insert("additionalWritableRoots".into(), Value::Array(Vec::new()));
        ctx.provide_named("headlessStartup", Arc::new(startup));

        for (profile, base_slices) in [
            ("headless", vec![BASE_PATCH_YAML, HEADLESS_PATCH_YAML]),
            ("sdk", vec![BASE_PATCH_YAML, SDK_PATCH_YAML]),
            ("sdk-minimal", vec![SDK_MINIMAL_PATCH_YAML]),
            ("acp", vec![BASE_PATCH_YAML, ACP_PATCH_YAML]),
        ] {
            let entries = compose_profile_entries(&base_slices, profile, &[]).unwrap();
            let dumped = resolve_entries_for_dump(&entries, &ctx).unwrap();
            assert!(
                dumped.as_array().is_some_and(|a| !a.is_empty()),
                "profile {profile} dumped empty"
            );
        }
    }

    #[tokio::test]
    async fn web_profile_mounts_webserver_and_serves_rpc() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();

        let mut startup = Map::new();
        startup.insert("task".into(), Value::Null);
        startup.insert("sessionId".into(), Value::Null);
        startup.insert("json".into(), Value::Bool(false));
        startup.insert("additionalWritableRoots".into(), Value::Array(Vec::new()));
        ctx.provide_named("headlessStartup", Arc::new(startup));

        let mut web_startup = Map::new();
        web_startup.insert("host".into(), Value::String("127.0.0.1".into()));
        web_startup.insert("port".into(), Value::Number(0.into()));
        web_startup.insert("trustedHosts".into(), Value::Array(Vec::new()));
        web_startup.insert("openBrowser".into(), Value::Bool(false));
        ctx.provide_named("webStartup", Arc::new(web_startup));

        let mut entries =
            compose_profile_entries(&[BASE_PATCH_YAML, WEB_PATCH_YAML], "web", &[]).unwrap();
        for e in &mut entries {
            if e.id.as_deref() == Some("credentials-local") {
                e.config = json!({ "path": dir.path().join(".credentials.yaml").to_string_lossy() });
            } else if e.id.as_deref() == Some("storage-json") {
                e.config = json!({ "root": dir.path().join("storages").to_string_lossy() });
            } else if e.id.as_deref() == Some("storage-sqlite") {
                e.config = json!({ "path": dir.path().join("storages").join("kv.sqlite").to_string_lossy() });
            } else if e.id.as_deref() == Some("session-persistence-jsonl") {
                e.config = json!({ "root": dir.path().join("sessions").to_string_lossy() });
            } else if e.id.as_deref() == Some("session-query-sqlite") {
                e.config = json!({
                    "path": dir.path().join("indexes").join("session-query.sqlite").to_string_lossy(),
                    "openAt": "first-search"
                });
            } else if e.id.as_deref() == Some("config-editor") {
                e.config = json!({
                    "patchPath": dir.path().join("cordis.patch.yml").to_string_lossy(),
                });
            } else if e.id.as_deref() == Some("plugin-runtime") {
                e.config = json!({
                    "pluginDirs": [],
                    "requireTrust": true,
                    "watch": false
                });
            }
        }

        let registry = build_plugin_registry();
        registry.mount_entries(&ctx, &entries).await.unwrap();

        let handle = ctx
            .get_named("webServer")
            .and_then(|any| any.downcast::<WebServerHandle>().ok())
            .expect("webServer must be mounted by WEB_PATCH_YAML");

        let client = reqwest::Client::new();
        let conn: Value = client
            .post(format!("{}/connect", handle.base_url()))
            .json(&json!({ "token": handle.launch_token() }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        let bearer = conn["token"].as_str().unwrap();

        let list_res: Value = client
            .post(format!("{}/api/session/list", handle.base_url()))
            .bearer_auth(bearer)
            .json(&json!({
                "type": "client-request",
                "rpcId": "cli-smoke-1",
                "method": "session/list",
                "payload": {}
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(list_res["result"]["ok"], true);

        let inv_res: Value = client
            .post(format!("{}/api/pluginInventory/list", handle.base_url()))
            .bearer_auth(bearer)
            .json(&json!({
                "type": "client-request",
                "rpcId": "cli-smoke-inv",
                "method": "pluginInventory/list",
                "payload": {}
            }))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(inv_res["result"]["ok"], true);
        assert_eq!(inv_res["result"]["value"]["managementAvailable"], true);

        let apps_res = client
            .get(format!("{}/api/open-in-app/apps", handle.base_url()))
            .bearer_auth(bearer)
            .send()
            .await
            .unwrap();
        assert_eq!(apps_res.status(), 200);

        ctx.dispose();
        handle.shutdown().await;
    }
}
