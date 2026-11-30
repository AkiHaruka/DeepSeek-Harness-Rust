use std::sync::Arc;

use dsh_account::{DeepSeekAccountPlugin, DeepSeekAuthPlugin};
use dsh_acp::{AcpPlugin, AcpStartupPlugin};
use dsh_agent::{AgentDefaultModelPlugin, AgentPlugin};
use dsh_agent_loop::{AgentLoopPlugin, LlmRetryPlugin, SessionCheckpointPolicyPlugin};
use dsh_api::{
    ApiRemotesPlugin, CredentialsControllerPlugin, JobControllerPlugin, McpControllerPlugin,
    ScheduleControllerPlugin, SessionControllerPlugin, SessionExportControllerPlugin,
    SettingsControllerPlugin, TerminalControllerPlugin, UploadControllerPlugin,
    WebPeripheralsPlugin, WorkspaceControllerPlugin, WorkspaceFilesPlugin,
};
use dsh_attachment::{AttachmentLocalPlugin, FileUploadPlugin};
use dsh_authorization::AuthorizationPlugin;
use dsh_boot::{ConfigEditorPlugin, PluginRegistry};
use dsh_browser_policy::BrowserPolicyPlugin;
use dsh_commands::CommandsPlugin;
use dsh_cordis_host_runner::DynamicCordisRunnerPlugin;
use dsh_cordis_inspect::{CordisInspectProvidersPlugin, CordisInspectToolPlugin};
use dsh_compaction::{
    CommandCompactPlugin, CompactionBasicPlugin, CompactionImageOffloadPlugin,
    RepeatToolReminderPlugin, SpillLocalPlugin, SpillPolicyPlugin, TimeoutPolicyPlugin,
    TokenMeterPlugin, ToolResultPrunerPlugin,
};
use dsh_connectors::{
    CliAccountsPlugin, DingtalkPlugin, FeishuPlugin, LinearPlugin, NotionPlugin, TencentDocsPlugin,
    TencentMeetingPlugin, WecomPlugin,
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
    FsLocalPlugin, FsObservationPolicyPlugin, SandboxedFsPlugin, ToolFsPlugin, ToolFsSearchPlugin,
    ToolStrReplaceEditorPlugin,
};
use dsh_gateway::{ApiGatewayPlugin, RemoteAccessPlugin, WebServerPlugin};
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
use dsh_mcp::{McpAccountPlugin, McpManagerPlugin};
use dsh_office_preview::OfficePreviewPlugin;
use dsh_plugin_runtime::PluginRuntimePlugin;
use dsh_preset::{
    AgentPresetPlugin, AgentPresetRegistryPlugin, CommandPresetPlugin, PersonaPlugin,
};
use dsh_ptc_runtime::{PtcRuntimePlugin, PtcToolExecutorPlugin};
use dsh_sandbox::{
    PermissionPresetsPlugin, SandboxLocalPlugin, SandboxPolicyPlugin, UserApprovalPlugin,
    WorkingDirectoryPlugin,
};
use dsh_schedule::{SchedulePlugin, ToolSchedulePlugin};
use dsh_scope::ScopePlugin;
use dsh_sdk::{SdkJsonRpcPlugin, SdkStartupPlugin};
use dsh_session::SessionPlugin;
use dsh_session_persistence_jsonl::JsonlPersistencePlugin;
use dsh_session_persistence_sqlite::SqlitePersistencePlugin;
use dsh_session_projection::SessionProjectionPlugin;
use dsh_session_query::{SessionLogExportPlugin, ToolSessionListPlugin, ToolSessionSearchPlugin};
use dsh_settings::SettingsFormsPlugin;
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
use dsh_web::{ToolWebPlugin, WebFetchHttpPlugin, WebPlugin, WebSearchDeepSeekPlugin};
use dsh_webhook::{WebhookGithubPlugin, WebhookPlugin};
use dsh_workflow_ptc::{RalphPlugin, ToolWorkflowPlugin, WorkflowPtcPlugin};
use dsh_worktree::{ToolWorktreePlugin, WorktreePlugin};
use serde_json::{Map, Value};

struct LlmRuntimePlugin;

impl Plugin for LlmRuntimePlugin {
    fn name(&self) -> &'static str {
        "llm"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            LlmRuntime::new(ctx.clone());
            Ok(())
        })
    }
}

pub(crate) struct HeadlessStartupPlugin;

impl Plugin for HeadlessStartupPlugin {
    fn name(&self) -> &'static str {
        "headless-startup"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            if !ctx.has_service("headlessStartup") {
                let mut startup = Map::new();
                startup.insert("task".into(), Value::Null);
                startup.insert("sessionId".into(), Value::Null);
                startup.insert("json".into(), Value::Bool(false));
                startup.insert("additionalWritableRoots".into(), Value::Array(Vec::new()));
                ctx.provide_named("headlessStartup", Arc::new(startup));
            }
            Ok(())
        })
    }
}

pub(crate) fn build_plugin_registry() -> PluginRegistry {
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
    registry.register(Arc::new(SandboxedFsPlugin));
    registry.register(Arc::new(FsLocalPlugin));
    registry.register(Arc::new(ToolFsPlugin));
    registry.register(Arc::new(ToolFsSearchPlugin));
    registry.register(Arc::new(BashLocalPlugin));
    registry.register(Arc::new(PwshLocalPlugin));
    registry.register(Arc::new(ToolBashPlugin));
    registry.register(Arc::new(ToolPwshPlugin));
    registry.register(Arc::new(ToolJobsPlugin));
    registry.register(Arc::new(TimeoutPolicyPlugin));
    registry.register_alias(
        "@deepseek-ai/dsh-tool-call-timeout-policy",
        "timeout-policy",
    );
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
    registry.register(Arc::new(DynamicCordisRunnerPlugin));
    registry.register(Arc::new(CordisInspectProvidersPlugin));
    registry.register(Arc::new(CordisInspectToolPlugin));
    registry.register_alias("@deepseek-ai/dsh-tool-cordis/host", "cordis-inspect-providers");
    registry.register(Arc::new(WebServerPlugin));
    registry.register(Arc::new(SessionControllerPlugin));
    registry.register(Arc::new(WorkspaceControllerPlugin));
    registry.register(Arc::new(SettingsControllerPlugin));
    registry.register(Arc::new(JobControllerPlugin));
    registry.register(Arc::new(WorkspaceFilesPlugin));
    registry.register(Arc::new(CredentialsPlugin));
    registry.register(Arc::new(CredentialsLocalPlugin));
    registry.register(Arc::new(AuthorizationPlugin));
    registry.register(Arc::new(AttachmentLocalPlugin));
    registry.register(Arc::new(FileUploadPlugin));
    registry.register(Arc::new(UserQuestionsPlugin));
    registry.register(Arc::new(ToolAskUserPlugin));
    registry.register(Arc::new(TerminalPlugin));
    registry.register(Arc::new(McpManagerPlugin));
    registry.register(Arc::new(McpAccountPlugin));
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
    registry.register(Arc::new(SettingsFormsPlugin));
    registry.register(Arc::new(PluginRuntimePlugin));
    registry.register(Arc::new(RemoteAccessPlugin));
    registry.register(Arc::new(ApiRemotesPlugin));
    registry.register(Arc::new(WebPeripheralsPlugin));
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
    registry.register(Arc::new(HeadlessStartupPlugin));
    registry.register_alias("@deepseek-ai/dsh-headless/startup", "headless-startup");
    registry.register_alias("@deepseek-ai/dsh-bash-sandbox", "bash-local");
    registry.register_alias("@deepseek-ai/dsh-pwsh-sandbox", "pwsh-local");
    registry.register_alias("@deepseek-ai/dsh-cli-account", "cli-accounts");
    registry.register_alias(
        "@deepseek-ai/dsh-host-directory-picker-auto",
        "directory-picker-native",
    );
    registry.register_alias("@deepseek-ai/dsh-host-product-telemetry-otel", "otel");
    registry.register_alias(
        "@deepseek-ai/dsh-session-title-first-prompt-llm",
        "session-title",
    );
    registry.register_alias("@deepseek-ai/dsh-skill", "tool-skill");
    registry.register_alias("@deepseek-ai/dsh-api-remote-access", "remote-access");
    registry
}
