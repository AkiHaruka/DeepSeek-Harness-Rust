#![forbid(unsafe_code)]
//! Browser security boundary & tab lifecycle state machine
//! aligned with `opencode-rune/crates/browser-policy` and `browser-pane/residency`.

pub mod cdp;
pub mod residency;
pub mod workspace_root;

use std::path::Path;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_llm::ToolSchema;
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use serde_json::{Value, json};
use url::Url;

pub use cdp::{CORE_CDP_ALLOWLIST, check_agent_cdp, check_cdp};
pub use residency::{ResidencyEvent, TabResidency, TabResidencyRegistry};
pub use workspace_root::{PolicyError, resolve_under_workspace_root, validate_workspace_root};

/// Returns `true` if `raw` is an HTTP(S) URL carrying embedded userinfo (`user:pass@host`).
pub fn is_http_with_credentials(raw: &str) -> bool {
    let Ok(parsed) = Url::parse(raw.trim()) else {
        return false;
    };
    matches!(parsed.scheme(), "http" | "https")
        && (!parsed.username().is_empty() || parsed.password().is_some())
}

pub fn is_extension_origin(raw: &str) -> bool {
    let lower = raw.trim().to_ascii_lowercase();
    lower.starts_with("chrome-extension:")
        || lower.starts_with("moz-extension:")
        || lower.starts_with("edge-extension:")
        || lower.starts_with("devtools:")
        || lower.starts_with("chrome:")
}

/// Validates and normalizes a navigation URL for built-in browser panes.
pub fn check_navigation_url(raw: &str) -> Result<String, PolicyError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(PolicyError::new("empty-url", "URL cannot be empty"));
    }
    if trimmed.contains('\0') || trimmed.chars().any(char::is_control) {
        return Err(PolicyError::new(
            "invalid-url",
            "URL contains control characters",
        ));
    }
    if is_extension_origin(trimmed) {
        return Err(PolicyError::new(
            "extension-origin",
            format!("navigation to extension or browser internal origin {trimmed:?} is forbidden"),
        ));
    }
    let normalized = if is_port_shorthand(trimmed) {
        format!("http://127.0.0.1{trimmed}")
    } else if !trimmed.contains("://") && !trimmed.eq_ignore_ascii_case("about:blank") {
        if let Some((scheme, _)) = trimmed.split_once(':')
            && matches!(
                scheme.to_ascii_lowercase().as_str(),
                "file" | "javascript" | "data" | "vbscript" | "blob"
            )
        {
            return Err(PolicyError::new(
                "blocked-scheme",
                format!("scheme {scheme:?} is not permitted in browser navigation"),
            ));
        }
        format!("https://{trimmed}")
    } else {
        trimmed.to_string()
    };

    if normalized.eq_ignore_ascii_case("about:blank") {
        return Ok("about:blank".to_string());
    }

    let parsed = Url::parse(&normalized)
        .map_err(|e| PolicyError::new("invalid-url", format!("invalid URL {trimmed:?}: {e}")))?;
    match parsed.scheme() {
        "http" | "https" => {}
        other => {
            return Err(PolicyError::new(
                "blocked-scheme",
                format!("URL scheme {other:?} is not allowed"),
            ));
        }
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(PolicyError::new(
            "credential-url",
            "URLs containing embedded username or password credentials are forbidden",
        ));
    }
    if parsed.host_str().is_none_or(str::is_empty) {
        return Err(PolicyError::new("invalid-url", "URL missing host"));
    }
    Ok(parsed.to_string())
}

fn is_port_shorthand(value: &str) -> bool {
    let Some(rest) = value.strip_prefix(':') else {
        return false;
    };
    let port = rest.split(['/', '?', '#']).next().unwrap_or("");
    !port.is_empty() && port.parse::<u16>().is_ok_and(|p| p > 0)
}

pub struct BrowserPolicyService {
    tabs: parking_lot::RwLock<TabResidencyRegistry>,
}

impl BrowserPolicyService {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let svc = Arc::new(Self {
            tabs: parking_lot::RwLock::new(TabResidencyRegistry::default()),
        });
        ctx.provide_named("browserPolicy", Arc::clone(&svc));
        svc
    }

    pub fn validate_url(&self, raw: &str) -> Result<String, PolicyError> {
        check_navigation_url(raw)
    }

    pub fn validate_cdp(
        &self,
        method: &str,
        params: &Value,
        agent_mode: bool,
        workspace_root: Option<&Path>,
    ) -> Result<(), String> {
        if agent_mode {
            check_agent_cdp(method, params, true, workspace_root)
        } else {
            check_cdp(method, params, true)
        }
    }

    pub fn open_tab(&self, tab_id: &str) -> TabResidency {
        self.tabs.write().open(tab_id)
    }

    pub fn transition_tab(&self, tab_id: &str, ev: ResidencyEvent) -> Option<TabResidency> {
        self.tabs.write().apply(tab_id, ev)
    }

    pub fn tab_state(&self, tab_id: &str) -> Option<TabResidency> {
        self.tabs.read().get(tab_id)
    }
}

struct BrowserPolicyCheckTool {
    svc: Arc<BrowserPolicyService>,
}

impl ToolDefinition for BrowserPolicyCheckTool {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: "browser_policy_check".to_string(),
            description: "Validate navigation URL, DevTools CDP method, or workspace-confined file upload path against browser security policy.".to_string(),
            parameters: json!({
                "type": "object",
                "properties": {
                    "kind": { "type": "string", "enum": ["url", "cdp", "path"] },
                    "url": { "type": "string" },
                    "method": { "type": "string" },
                    "params": { "type": "object" },
                    "workspaceRoot": { "type": "string" },
                    "path": { "type": "string" }
                },
                "required": ["kind"]
            }),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        Box::pin(async move {
            let kind = exec
                .arguments
                .get("kind")
                .and_then(Value::as_str)
                .unwrap_or("");
            match kind {
                "url" => {
                    let raw = exec.arguments.get("url").and_then(Value::as_str).unwrap_or("");
                    match self.svc.validate_url(raw) {
                        Ok(norm) => ToolExecutionResult::ok_text(
                            exec.call_id.clone(),
                            json!({ "allowed": true, "url": norm }).to_string(),
                        ),
                        Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
                    }
                }
                "cdp" => {
                    let method = exec
                        .arguments
                        .get("method")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let params = exec.arguments.get("params").unwrap_or(&Value::Null);
                    let root = exec
                        .arguments
                        .get("workspaceRoot")
                        .and_then(Value::as_str)
                        .map(Path::new);
                    match self.svc.validate_cdp(method, params, true, root) {
                        Ok(()) => ToolExecutionResult::ok_text(
                            exec.call_id.clone(),
                            json!({ "allowed": true, "method": method }).to_string(),
                        ),
                        Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e),
                    }
                }
                "path" => {
                    let root = exec
                        .arguments
                        .get("workspaceRoot")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let path = exec
                        .arguments
                        .get("path")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    match resolve_under_workspace_root(Path::new(root), path) {
                        Ok(resolved) => ToolExecutionResult::ok_text(
                            exec.call_id.clone(),
                            json!({ "allowed": true, "resolved": resolved }).to_string(),
                        ),
                        Err(e) => ToolExecutionResult::err_text(exec.call_id.clone(), e.to_string()),
                    }
                }
                other => ToolExecutionResult::err_text(
                    exec.call_id.clone(),
                    format!("unknown policy check kind {other:?}"),
                ),
            }
        })
    }
}

pub struct BrowserPolicyPlugin;

impl Plugin for BrowserPolicyPlugin {
    fn name(&self) -> &'static str {
        "browser-policy"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let svc = BrowserPolicyService::new(ctx);
            if let Some(tools) = ctx.get::<ToolsService>() {
                let d = tools.register(Arc::new(BrowserPolicyCheckTool { svc }));
                ctx.fiber().add_disposer(d);
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_credential_urls_extension_origins_and_dangerous_cdp_methods() {
        assert_eq!(CORE_CDP_ALLOWLIST.len(), 22);

        // Credential URL rejected
        let cred = check_navigation_url("https://alice:secret@example.com/app").unwrap_err();
        assert_eq!(cred.code, "credential-url");
        assert!(is_http_with_credentials("http://user:pass@localhost:3000/"));

        // Extension & file URLs blocked
        assert_eq!(
            check_navigation_url("chrome-extension://abcdef/popup.html")
                .unwrap_err()
                .code,
            "extension-origin"
        );
        assert_eq!(
            check_navigation_url("file:///C:/Windows/win.ini")
                .unwrap_err()
                .code,
            "blocked-scheme"
        );
        assert_eq!(
            check_navigation_url(":3000").unwrap(),
            "http://127.0.0.1:3000/"
        );

        // Forbidden CDP methods
        assert!(check_cdp("Browser.close", &json!({}), true).is_err());
        assert!(check_cdp("Page.setDownloadBehavior", &json!({}), true).is_err());
        assert!(check_cdp("DOM.getDocument", &json!({ "pierce": true }), true).is_err());
        assert!(check_cdp(
            "Input.dispatchKeyEvent",
            &json!({ "modifiers": 2, "key": "v" }),
            true
        )
        .is_err());

        // Allowed safe CDP subset
        assert!(check_cdp("DOM.getDocument", &json!({}), true).is_ok());
        assert!(check_cdp("Page.captureScreenshot", &json!({}), true).is_ok());
    }

    #[test]
    fn blocks_symlink_and_unc_and_broad_root_escapes() {
        let dir = tempfile::tempdir().unwrap();
        let ws = dir.path().join("workspace");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&ws).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::fs::write(ws.join("inside.txt"), "ok").unwrap();
        std::fs::write(outside.join("secret.txt"), "secret").unwrap();

        // Inside succeeds
        let ok = resolve_under_workspace_root(&ws, "inside.txt").unwrap();
        assert!(ok.ends_with("inside.txt"));

        // Traversal & UNC & encoded separator fail
        assert_eq!(
            resolve_under_workspace_root(&ws, "../outside/secret.txt")
                .unwrap_err()
                .code,
            "path-escape"
        );
        assert_eq!(
            resolve_under_workspace_root(&ws, r"\\server\share\x")
                .unwrap_err()
                .code,
            "unsafe-path"
        );
        assert_eq!(
            resolve_under_workspace_root(&ws, "foo%2fbar")
                .unwrap_err()
                .code,
            "unsafe-path"
        );

        // Symlink pointing outside root is rejected if platform supports symlinks cleanly
        let link = ws.join("escape_link");
        #[cfg(unix)]
        let linked = std::os::unix::fs::symlink(&outside, &link).is_ok();
        #[cfg(windows)]
        let linked = std::os::windows::fs::symlink_dir(&outside, &link).is_ok();
        if linked {
            let err = resolve_under_workspace_root(&ws, "escape_link/secret.txt").unwrap_err();
            assert_eq!(err.code, "symlink-escape");
        }
    }

    #[test]
    fn residency_transitions_cover_five_states() {
        let mut reg = TabResidencyRegistry::default();
        assert_eq!(reg.open("t1"), TabResidency::Active);
        assert_eq!(
            reg.apply("t1", ResidencyEvent::Hide),
            Some(TabResidency::Hidden)
        );
        assert_eq!(
            reg.apply("t1", ResidencyEvent::FreezeTimeout),
            Some(TabResidency::Frozen)
        );
        assert_eq!(
            reg.apply("t1", ResidencyEvent::HibernateTimeout),
            Some(TabResidency::Hibernated)
        );
        assert_eq!(
            reg.apply("t1", ResidencyEvent::Show),
            Some(TabResidency::Waking)
        );
        assert_eq!(
            reg.apply("t1", ResidencyEvent::WakeComplete),
            Some(TabResidency::Active)
        );
    }
}
