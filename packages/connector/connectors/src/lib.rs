#![forbid(unsafe_code)]
//! External productivity & office connector plugins aligned with `packages/connector/*`:
//! - `CliAccountsService` (`"cli-accounts"`) + CLI connectors: `feishu` (`lark-cli`),
//!   `dingtalk` (`dws`), `wecom` (`wecom-cli`), `tencent-meeting` (`tmeet`)
//! - Hosted MCP & prompt guidance connectors: `linear`, `notion`, `tencent-docs`

pub mod connector_accounts;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};

pub use crate::connector_accounts::{
    ConnectorAccountOperation, ConnectorAccountRegistration, ConnectorAccountSource,
    ConnectorAccountsService, ConnectorListener,
};
use dsh_skill::{SkillMeta, SkillService};
use dsh_system_prompt::{PromptSection, SystemPromptService};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CliAccountRegistration {
    pub name: String,
    pub package_name: String,
    pub product: String,
    pub program: String,
    pub executable: PathBuf,
    pub authorization_hosts: Vec<String>,
    pub ready: bool,
}

pub struct CliAccountsService {
    ctx: Context,
    entries: RwLock<BTreeMap<String, CliAccountRegistration>>,
}

impl CliAccountsService {
    pub fn new(ctx: Context) -> Arc<Self> {
        Arc::new(Self {
            ctx,
            entries: RwLock::new(BTreeMap::new()),
        })
    }

    pub fn register(&self, reg: CliAccountRegistration) -> Disposer {
        let name = reg.name.clone();
        let prompt_key = format!("{name}:cli");
        let exec_display = reg.executable.to_string_lossy().into_owned();
        let product = reg.product.clone();
        let program = reg.program.clone();

        self.entries.write().insert(name.clone(), reg);

        let prompt_disposer = self.ctx.get::<SystemPromptService>().map(|sp| {
            sp.add_section(
                &self.ctx,
                PromptSection {
                    name: prompt_key,
                    order: 55,
                    text: format!(
                        "{product} CLI (`{program}`) executable path: `{exec_display}`. Prefer calling `{program}` when interacting with {product}."
                    ),
                },
            )
        });

        let ctx_c = self.ctx.clone();
        Disposer::new(move || {
            if let Some(d) = prompt_disposer {
                d.dispose();
            }
            if let Some(svc) = ctx_c.get::<CliAccountsService>() {
                svc.entries.write().remove(&name);
            }
        })
    }

    pub fn list(&self) -> Vec<CliAccountRegistration> {
        self.entries.read().values().cloned().collect()
    }
}

struct CliConnectorAccountSource {
    registration: CliAccountRegistration,
}

impl ConnectorAccountSource for CliConnectorAccountSource {
    fn snapshot(&self) -> Value {
        json!({
            "account": {
                "product": self.registration.product,
                "program": self.registration.program,
                "ready": self.registration.ready,
            }
        })
    }

    fn observe(&self, _listener: crate::connector_accounts::ConnectorListener) -> Disposer {
        Disposer::new(|| {})
    }

    fn start<'a>(&'a self, kind: &'a str) -> BoxFuture<'a, anyhow::Result<String>> {
        Box::pin(async move {
            anyhow::bail!(
                "connectorAccounts: {} has no page operation {kind}",
                self.registration.package_name
            )
        })
    }

    fn cancel<'a>(&'a self, _id: &'a str) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

fn localized(en: &str, zh: &str) -> Value {
    json!({ "en": en, "zh": zh })
}

fn cli_connector_registration(
    registration: CliAccountRegistration,
) -> ConnectorAccountRegistration {
    let product = registration.product.clone();
    let program = registration.program.clone();
    let package_name = registration.package_name.clone();
    ConnectorAccountRegistration {
        key: registration.package_name.clone(),
        package_name: Some(package_name),
        source: Arc::new(CliConnectorAccountSource { registration }),
        operations: Vec::new(),
        copy: json!({
            "title": localized(&product, &product),
            "hint": localized("Uses the local CLI executable.", "使用本地 CLI 可执行文件。"),
            "activation": {
                "title": localized(&product, &product),
                "body": localized("Install and authorize the CLI before using connector tools.", "使用连接器工具前请安装并授权 CLI。"),
                "connect": localized("Connect", "连接"),
            }
        }),
        present: Arc::new(move |view| {
            let is_ready = view["account"]["ready"].as_bool().unwrap_or(false);
            json!({
                "phase": if is_ready { "disconnected" } else { "unavailable" },
                "status": if is_ready {
                    localized("CLI installed; account authorization is not checked.", "CLI 已安装；尚未检查账户授权。")
                } else {
                    localized("CLI executable is unavailable.", "CLI 可执行文件不可用。")
                },
                "detail": localized(&program, &program),
                "buttons": [],
                "notes": []
            })
        }),
    }
}

pub struct CliAccountsPlugin;

impl Plugin for CliAccountsPlugin {
    fn name(&self) -> &'static str {
        "cli-accounts"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            ConnectorAccountsService::install(ctx.clone());
            let svc = CliAccountsService::new(ctx.clone());
            ctx.provide_named("cliAccounts", svc);
            Ok(())
        })
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CliConnectorConfig {
    pub bin_dir: Option<PathBuf>,
}

fn resolve_exe_path(bin_dir: Option<&PathBuf>, program: &str) -> (PathBuf, bool) {
    let filename = if cfg!(windows) {
        format!("{program}.exe")
    } else {
        program.to_string()
    };
    if let Some(dir) = bin_dir {
        let cand = dir.join(&filename);
        let ready = cand.is_file();
        return (cand, ready);
    }
    let path_env = std::env::var_os("PATH").unwrap_or_default();
    for dir in std::env::split_paths(&path_env) {
        let cand = dir.join(&filename);
        if cand.is_file() {
            return (cand, true);
        }
    }
    (PathBuf::from(filename), false)
}

struct CliConnectorSpec<'a> {
    plugin_id: &'a str,
    package_name: &'a str,
    product: &'a str,
    program: &'a str,
    auth_hosts: &'a [&'a str],
    skill_desc: &'a str,
    skill_body: &'a str,
}

fn register_cli_connector(
    ctx: &Context,
    config: Value,
    spec: CliConnectorSpec<'_>,
) -> anyhow::Result<()> {
    let cfg: CliConnectorConfig = if config.is_null() {
        CliConnectorConfig { bin_dir: None }
    } else {
        serde_json::from_value(config).unwrap_or(CliConnectorConfig { bin_dir: None })
    };
    let (executable, ready) = resolve_exe_path(cfg.bin_dir.as_ref(), spec.program);

    if let Some(ca) = ctx.get::<CliAccountsService>() {
        let cli_disposer = ca.register(CliAccountRegistration {
            name: spec.plugin_id.to_string(),
            package_name: spec.package_name.to_string(),
            product: spec.product.to_string(),
            program: spec.program.to_string(),
            executable,
            authorization_hosts: spec.auth_hosts.iter().map(|s| (*s).to_string()).collect(),
            ready,
        });
        if let Some(accounts) = ctx.get::<ConnectorAccountsService>() {
            match accounts.register(cli_connector_registration(
                ca.list()
                    .into_iter()
                    .find(|entry| entry.name == spec.plugin_id)
                    .ok_or_else(|| {
                        anyhow::anyhow!("CLI account registration missing: {}", spec.plugin_id)
                    })?,
            )) {
                Ok(disposer) => ctx.fiber().add_disposer(disposer),
                Err(error) => {
                    cli_disposer.dispose();
                    return Err(error);
                }
            }
        }
        ctx.fiber().add_disposer(cli_disposer);
    }

    if let Some(skills) = ctx.get::<SkillService>() {
        skills.register_inline(SkillMeta {
            name: spec.plugin_id.to_string(),
            description: spec.skill_desc.to_string(),
            path: PathBuf::from(format!("builtin://connectors/{}/SKILL.md", spec.plugin_id)),
            body: spec.skill_body.to_string(),
            provider: "builtin".into(),
            resource_base: None,
            model_invocable: true,
            user_invocable: false,
        });
    }
    Ok(())
}

fn register_mcp_connector(
    ctx: &Context,
    plugin_id: &str,
    default_url: &str,
    guidance: &str,
    skill_desc: &str,
) {
    if let Some(sp) = ctx.get::<SystemPromptService>() {
        let d = sp.add_section(
            ctx,
            PromptSection {
                name: plugin_id.to_string(),
                order: 60,
                text: format!("{guidance} (Hosted MCP endpoint: {default_url})"),
            },
        );
        ctx.fiber().add_disposer(d);
    }
    if let Some(skills) = ctx.get::<SkillService>() {
        skills.register_inline(SkillMeta {
            name: plugin_id.to_string(),
            description: skill_desc.to_string(),
            path: PathBuf::from(format!("builtin://connectors/{plugin_id}/SKILL.md")),
            body: format!("{guidance}\nEndpoint: `{default_url}`"),
            provider: "builtin".into(),
            resource_base: None,
            model_invocable: true,
            user_invocable: false,
        });
    }
}

pub struct FeishuPlugin;
impl Plugin for FeishuPlugin {
    fn name(&self) -> &'static str {
        "feishu"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["cliAccounts"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            register_cli_connector(
                ctx,
                config,
                CliConnectorSpec {
                    plugin_id: "feishu",
                    package_name: "@deepseek-ai/dsh-feishu",
                    product: "Feishu",
                    program: "lark-cli",
                    auth_hosts: &["open.feishu.cn", "accounts.feishu.cn"],
                    skill_desc: "Feishu/Lark workspace CLI operations (docs, messages, tasks, calendar).",
                    skill_body: "Use `lark-cli` for Feishu documents, messages, tasks, and calendar operations.",
                },
            )?;
            Ok(())
        })
    }
}

pub struct DingtalkPlugin;
impl Plugin for DingtalkPlugin {
    fn name(&self) -> &'static str {
        "dingtalk"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["cliAccounts"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            register_cli_connector(
                ctx,
                config,
                CliConnectorSpec {
                    plugin_id: "dingtalk",
                    package_name: "@deepseek-ai/dsh-dingtalk",
                    product: "DingTalk",
                    program: "dws",
                    auth_hosts: &["login.dingtalk.com"],
                    skill_desc: "DingTalk workspace CLI operations (calendar, docs, backlog, chat).",
                    skill_body: "Use `dws` for DingTalk workspace operations.",
                },
            )?;
            Ok(())
        })
    }
}

pub struct WecomPlugin;
impl Plugin for WecomPlugin {
    fn name(&self) -> &'static str {
        "wecom"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["cliAccounts"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            register_cli_connector(
                ctx,
                config,
                CliConnectorSpec {
                    plugin_id: "wecom",
                    package_name: "@deepseek-ai/dsh-wecom",
                    product: "WeCom",
                    program: "wecom-cli",
                    auth_hosts: &[],
                    skill_desc: "WeCom (Enterprise WeChat) CLI connector.",
                    skill_body: "Use `wecom-cli` for WeCom automation.",
                },
            )?;
            Ok(())
        })
    }
}

pub struct TencentMeetingPlugin;
impl Plugin for TencentMeetingPlugin {
    fn name(&self) -> &'static str {
        "tencent-meeting"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["cliAccounts"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            register_cli_connector(
                ctx,
                config,
                CliConnectorSpec {
                    plugin_id: "tencent-meeting",
                    package_name: "@deepseek-ai/dsh-tencent-meeting",
                    product: "Tencent Meeting",
                    program: "tmeet",
                    auth_hosts: &[],
                    skill_desc: "Tencent Meeting CLI connector (`tmeet`).",
                    skill_body: "Use `tmeet` for Tencent Meeting scheduling, transcripts, and room operations.",
                },
            )?;
            Ok(())
        })
    }
}

pub struct LinearPlugin;
impl Plugin for LinearPlugin {
    fn name(&self) -> &'static str {
        "linear"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let url = config
                .get("url")
                .and_then(|v| v.as_str())
                .unwrap_or("https://mcp.linear.app/mcp");
            register_mcp_connector(
                ctx,
                "linear",
                url,
                "Tools named `mcp__linear__*` come from the Linear plugin.",
                "Linear issue tracking via Linear plugin (`mcp__linear__*`).",
            );
            Ok(())
        })
    }
}

pub struct NotionPlugin;
impl Plugin for NotionPlugin {
    fn name(&self) -> &'static str {
        "notion"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let url = config
                .get("url")
                .and_then(|v| v.as_str())
                .unwrap_or("https://mcp.notion.com/mcp");
            register_mcp_connector(
                ctx,
                "notion",
                url,
                "Tools named `mcp__notion__*` come from the Notion plugin.",
                "Notion workspace pages and databases via Notion plugin (`mcp__notion__*`).",
            );
            Ok(())
        })
    }
}

pub struct TencentDocsPlugin;
impl Plugin for TencentDocsPlugin {
    fn name(&self) -> &'static str {
        "tencent-docs"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let url = config
                .get("url")
                .and_then(|v| v.as_str())
                .unwrap_or("https://docs.qq.com/openapi/mcp");
            register_mcp_connector(
                ctx,
                "tencent-docs",
                url,
                "Tools named `mcp__tencent-docs__*` come from the Tencent Docs plugin.",
                "Tencent Docs spreadsheet and document operations (`mcp__tencent-docs__*`).",
            );
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_skill::SkillFilesystemPlugin;
    use dsh_system_prompt::SystemPromptPlugin;

    #[tokio::test]
    async fn connectors_register_cli_accounts_skills_and_prompt_sections() {
        let ctx = Context::root();
        SystemPromptPlugin.apply(&ctx, Value::Null).await.unwrap();
        SkillFilesystemPlugin
            .apply(&ctx, Value::Null)
            .await
            .unwrap();
        CliAccountsPlugin.apply(&ctx, Value::Null).await.unwrap();

        FeishuPlugin.apply(&ctx, Value::Null).await.unwrap();
        DingtalkPlugin.apply(&ctx, Value::Null).await.unwrap();
        WecomPlugin.apply(&ctx, Value::Null).await.unwrap();
        TencentMeetingPlugin.apply(&ctx, Value::Null).await.unwrap();
        LinearPlugin.apply(&ctx, Value::Null).await.unwrap();
        NotionPlugin.apply(&ctx, Value::Null).await.unwrap();
        TencentDocsPlugin.apply(&ctx, Value::Null).await.unwrap();

        let ca = ctx.get::<CliAccountsService>().unwrap();
        let list = ca.list();
        assert_eq!(list.len(), 4);
        assert!(list.iter().any(|c| c.program == "lark-cli"));
        assert!(list.iter().any(|c| c.program == "dws"));
        assert!(list.iter().any(|c| c.program == "wecom-cli"));
        assert!(list.iter().any(|c| c.program == "tmeet"));

        let accounts = ctx.get::<ConnectorAccountsService>().unwrap();
        let view = accounts.subscribe().receiver.borrow().clone();
        assert_eq!(view["accounts"].as_array().unwrap().len(), 4);
        assert!(
            view["accounts"]
                .as_array()
                .unwrap()
                .iter()
                .any(|entry| entry["key"] == "@deepseek-ai/dsh-feishu")
        );

        let skills = ctx
            .get_named("skills")
            .unwrap()
            .downcast::<SkillService>()
            .unwrap();
        assert!(skills.get("feishu").is_some());
        assert!(skills.get("linear").is_some());
        assert!(skills.get("tencent-docs").is_some());

        let prompt = ctx
            .get::<SystemPromptService>()
            .unwrap()
            .assemble("deepseek-chat");
        assert!(prompt.contains("lark-cli"));
        assert!(prompt.contains("https://mcp.linear.app/mcp"));
    }
}
