use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use dsh_agent::{PreStepDecision, PreStepInput};
use dsh_cordis::{BoxFuture, Context, EventOptions, Plugin};
use dsh_llm::{ContentBlock, MessageSource, ToolSchema, create_user_message};
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::{SessionId, dsh_home_path};
use serde::{Deserialize, Serialize};
use serde_json::json;

mod render;
mod validation;

pub use render::render_skill_content;
pub use validation::is_skill_name;

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillFilesystemConfig {
    #[serde(default)]
    pub extra_dirs: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum SkillResourceBase {
    Directory { path: String },
    Url { url: String },
    Opaque { description: String },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillMeta {
    pub name: String,
    pub description: String,
    pub path: PathBuf,
    pub body: String,
    pub provider: String,
    pub resource_base: Option<SkillResourceBase>,
    pub model_invocable: bool,
    pub user_invocable: bool,
}

#[derive(Debug, Deserialize)]
struct SkillFrontmatter {
    name: Option<String>,
    description: Option<String>,
    #[serde(rename = "disable-model-invocation")]
    disable_model_invocation: Option<bool>,
    #[serde(rename = "user-invocable")]
    user_invocable: Option<bool>,
}

pub struct SkillService {
    skills: Mutex<HashMap<String, SkillMeta>>,
    roots: Vec<PathBuf>,
}

impl SkillService {
    pub fn new(roots: Vec<PathBuf>) -> Self {
        let svc = Self {
            skills: Mutex::new(HashMap::new()),
            roots,
        };
        svc.reload();
        svc
    }

    pub fn default_roots(cwd: &Path, extra_dirs: &[String]) -> Vec<PathBuf> {
        let mut roots = vec![
            cwd.join(".dsh").join("skills"),
            cwd.join(".claude").join("skills"),
            dsh_home_path(&["skills"]),
        ];
        for dir in extra_dirs {
            if !dir.trim().is_empty() {
                roots.push(PathBuf::from(dir));
            }
        }
        roots
    }

    pub fn reload(&self) {
        let mut discovered = HashMap::new();
        // Scan in reverse priority so earlier roots (project-local) win over later roots (global)
        for root in self.roots.iter().rev() {
            if !root.is_dir() {
                continue;
            }
            for entry in std::fs::read_dir(root).into_iter().flatten().flatten() {
                let path = entry.path();
                let skill_md = if path.is_dir() {
                    path.join("SKILL.md")
                } else {
                    continue;
                };
                if !skill_md.is_file() {
                    continue;
                }
                if let Some(meta) = parse_skill_file(&skill_md) {
                    discovered.insert(meta.name.clone(), meta);
                }
            }
        }
        *self.skills.lock().expect("skills lock poisoned") = discovered;
    }

    pub fn list(&self) -> Vec<SkillMeta> {
        let guard = self.skills.lock().expect("skills lock poisoned");
        let mut out: Vec<SkillMeta> = guard.values().cloned().collect();
        out.sort_by(|a, b| a.name.cmp(&b.name));
        out
    }

    pub fn register_inline(&self, meta: SkillMeta) {
        self.skills
            .lock()
            .expect("skills lock poisoned")
            .insert(meta.name.clone(), meta);
    }

    pub fn get(&self, name: &str) -> Option<SkillMeta> {
        self.skills
            .lock()
            .expect("skills lock poisoned")
            .get(name)
            .cloned()
    }

    pub fn render_available_skills_xml(&self) -> Option<String> {
        let items = self.list();
        if items.is_empty() {
            return None;
        }
        let mut xml = String::from("<available_skills>\n");
        for item in items {
            let desc = item.description.replace('"', "'");
            xml.push_str(&format!(
                "  <skill name=\"{}\" description=\"{}\" />\n",
                item.name, desc
            ));
        }
        xml.push_str("</available_skills>");
        Some(xml)
    }
}

pub fn parse_skill_file(path: &Path) -> Option<SkillMeta> {
    let raw = std::fs::read_to_string(path).ok()?;
    let normalized = raw.replace("\r\n", "\n");
    let rest = normalized.strip_prefix("---\n")?;
    let (yaml_part, body) = rest.split_once("\n---\n")?;
    let fm: SkillFrontmatter = serde_yaml_ng::from_str(yaml_part).ok()?;
    let fallback_name = path
        .parent()
        .and_then(|p| p.file_name())
        .and_then(|n| n.to_str())
        .unwrap_or("unnamed")
        .to_string();
    let name = fm
        .name
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(fallback_name);
    let description = fm.description.unwrap_or_default();
    Some(SkillMeta {
        name,
        description,
        path: path.to_path_buf(),
        body: body.trim().to_string(),
        provider: "skill-filesystem".to_string(),
        resource_base: path.parent().map(|directory| SkillResourceBase::Directory {
            path: directory.to_string_lossy().into_owned(),
        }),
        model_invocable: fm.disable_model_invocation != Some(true),
        user_invocable: fm.user_invocable != Some(false),
    })
}

pub struct SkillFilesystemPlugin;

impl Plugin for SkillFilesystemPlugin {
    fn name(&self) -> &'static str {
        "skill-filesystem"
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: SkillFilesystemConfig = if config.is_null() {
                SkillFilesystemConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
            let roots = SkillService::default_roots(&cwd, &cfg.extra_dirs);
            let service = Arc::new(SkillService::new(roots));
            ctx.provide_named("skills", service.clone());

            let injected_sessions: Arc<Mutex<HashSet<SessionId>>> =
                Arc::new(Mutex::new(HashSet::new()));
            let svc_pre = service.clone();
            let d = ctx.on_waterfall::<PreStepInput, PreStepDecision, _>(
                "agent/pre-step",
                EventOptions::default(),
                move |input, next| {
                    let svc = svc_pre.clone();
                    let seen = injected_sessions.clone();
                    Box::pin(async move {
                        let should_inject = {
                            let mut guard = seen.lock().expect("skill seen lock poisoned");
                            guard.insert(input.session_id.clone())
                        };
                        let xml = if should_inject {
                            svc.render_available_skills_xml()
                        } else {
                            None
                        };
                        let decision = next(input).await;
                        match (decision, xml) {
                            (
                                PreStepDecision::Enter {
                                    mut messages,
                                    starts_request_series,
                                },
                                Some(text),
                            ) => {
                                messages.push(create_user_message(
                                    vec![ContentBlock::Text { text }],
                                    MessageSource::Other("skill-filesystem".into()),
                                ));
                                PreStepDecision::Enter {
                                    messages,
                                    starts_request_series,
                                }
                            }
                            (other, _) => other,
                        }
                    })
                },
            );
            ctx.effect(move || {
                d.dispose();
            });
            Ok(())
        })
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SkillToolConfig {
    #[serde(default)]
    pub excluded_skills: Vec<String>,
}

pub struct SkillTool {
    skills: Arc<SkillService>,
    excluded: HashSet<String>,
}

impl ToolDefinition for SkillTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "skill".to_string(),
            description: "Load the full instructions for a skill. Call it before acting on a task that names or clearly matches a skill in the session skill catalog.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "name": { "type": "string", "description": "The exact skill name from the available skills list." }
                },
                "required": ["name"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let Some(name) = exec.arguments.get("name").and_then(|v| v.as_str()) else {
                return ToolExecutionResult::err_text(exec.call_id.clone(), "name is required");
            };
            if !is_skill_name(name) {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("invalid skill name \"{name}\""),
                );
            }
            let Some(skill) = self
                .skills
                .get(name)
                .filter(|skill| !self.excluded.contains(&skill.name))
            else {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("skill \"{name}\" is unknown or no longer available"),
                );
            };
            if !skill.model_invocable {
                return ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("skill \"{name}\" is not available for model invocation"),
                );
            }
            let text = render_skill_content(&skill);
            let meta = json!({
                "name": skill.name,
                "provider": skill.provider,
                "resourceBase": skill.resource_base,
                "content": skill.body
            });
            ToolExecutionResult {
                call_id: exec.call_id.clone(),
                content: vec![ContentBlock::Text { text }],
                is_error: false,
                meta: Some(meta),
                ..ToolExecutionResult::default()
            }
        })
    }
}

pub struct ToolSkillPlugin;

impl Plugin for ToolSkillPlugin {
    fn name(&self) -> &'static str {
        "tool-skill"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["tools", "skills"]
    }

    fn apply<'a>(
        &'a self,
        ctx: &'a Context,
        config: serde_json::Value,
    ) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: SkillToolConfig = if config.is_null() {
                SkillToolConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            for name in &cfg.excluded_skills {
                if !is_skill_name(name) {
                    anyhow::bail!("invalid excluded skill name \"{name}\"");
                }
            }
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tools service not available"))?;
            let skills = ctx
                .get_named("skills")
                .and_then(|v| v.downcast::<SkillService>().ok())
                .ok_or_else(|| anyhow::anyhow!("skills service not available"))?;
            let d = tools.register(Arc::new(SkillTool {
                skills,
                excluded: cfg.excluded_skills.into_iter().collect(),
            }));
            ctx.effect(move || {
                d.dispose();
            });
            Ok(())
        })
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn scans_frontmatter_and_executes_skill_tool() {
        let dir = tempfile::tempdir().unwrap();
        let skill_dir = dir.path().join("alpha");
        std::fs::create_dir_all(&skill_dir).unwrap();
        std::fs::write(
            skill_dir.join("SKILL.md"),
            "---\nname: alpha\ndescription: Alpha helper\n---\n# Alpha\nDo the alpha thing.\n",
        )
        .unwrap();

        let svc = Arc::new(SkillService::new(vec![dir.path().to_path_buf()]));
        let xml = svc.render_available_skills_xml().unwrap();
        assert!(xml.contains("name=\"alpha\""));
        assert!(xml.contains("Alpha helper"));

        let tool = SkillTool {
            skills: svc,
            excluded: HashSet::new(),
        };
        let exec = ToolExecution {
            call_id: dsh_util::ToolCallId::new("c1"),
            name: "skill".to_string(),
            raw_arguments: r#"{"name":"alpha"}"#.to_string(),
            arguments: json!({ "name": "alpha" }),
            session_id: SessionId::new("s1"),
            scope: None,
            cancel: tokio_util::sync::CancellationToken::new(),
            model_provider: None,
            model_name: None,
        };
        let res = tool.execute(&exec).await;
        assert!(!res.is_error);
        let text = match &res.content[0] {
            ContentBlock::Text { text } => text,
            other => panic!("unexpected skill content: {other:?}"),
        };
        assert!(
            text.contains("<skill_content name=\"alpha\">"),
            "got: {text}"
        );
        assert!(text.contains("<skill_resources>"), "got: {text}");
        assert!(text.contains("Do the alpha thing."), "got: {text}");
    }

    #[tokio::test]
    async fn skill_tool_enforces_model_invocation_and_exclusions() {
        let svc = Arc::new(SkillService::new(Vec::new()));
        svc.register_inline(SkillMeta {
            name: "hidden-skill".into(),
            description: "Hidden".into(),
            path: PathBuf::from("SKILL.md"),
            body: "Secret".into(),
            provider: "skill-filesystem".into(),
            resource_base: None,
            model_invocable: false,
            user_invocable: true,
        });
        let tool = SkillTool {
            skills: svc,
            excluded: HashSet::new(),
        };
        let exec = ToolExecution {
            call_id: dsh_util::ToolCallId::new("c-policy"),
            name: "skill".into(),
            raw_arguments: r#"{"name":"hidden-skill"}"#.into(),
            arguments: json!({ "name": "hidden-skill" }),
            session_id: SessionId::new("s1"),
            scope: None,
            cancel: tokio_util::sync::CancellationToken::new(),
            model_provider: None,
            model_name: None,
        };
        let result = tool.execute(&exec).await;
        assert!(result.is_error);
        assert!(format!("{:?}", result.content).contains("not available for model invocation"));

        let excluded = SkillTool {
            skills: tool.skills.clone(),
            excluded: ["hidden-skill".to_string()].into_iter().collect(),
        };
        let result = excluded.execute(&exec).await;
        assert!(result.is_error);
        assert!(format!("{:?}", result.content).contains("unknown or no longer available"));
    }
}
