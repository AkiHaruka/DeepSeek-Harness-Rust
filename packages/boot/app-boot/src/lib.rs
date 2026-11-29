//! Profile composition, `cordis.patch.yml` patching, fail-loud `!!js` expression evaluation,
//! and dependency-ordered plugin mounting aligned with `@deepseek-ai/dsh-app-boot`.

pub mod config_editor;
pub mod js_eval;
pub mod patch;
#[cfg(test)]
mod tests;

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;

use anyhow::Context as _;
use dsh_cordis::{Context, Plugin};
use dsh_util::resolve_dsh_home;
use serde_json::Value;

pub use config_editor::{
    ConfigEditorPlugin, ConfigEditorService, ConfigEntry, ConfigEntryMetadata, ConfigLiveApply,
};
pub use js_eval::eval_js_value;
pub use patch::{EntryOptions, PatchOptions, apply_patches, normalize_js_tags, parse_patch_yaml};

/// Registry of statically compiled built-in Cordis plugins.
/// Shared readiness gate published on `Context` as `"loader"` so runtime
/// plugins (e.g. `sdk-jsonrpc-server`) can declare `inject: ["loader"]` and
/// await tree settlement before reporting readiness.
pub struct LoaderService {
    ready_tx: tokio::sync::watch::Sender<bool>,
    ready_rx: tokio::sync::watch::Receiver<bool>,
}

impl LoaderService {
    pub fn new() -> Arc<Self> {
        let (ready_tx, ready_rx) = tokio::sync::watch::channel(false);
        Arc::new(Self { ready_tx, ready_rx })
    }

    pub fn is_ready(&self) -> bool {
        *self.ready_rx.borrow()
    }

    pub fn mark_ready(&self) {
        let _ = self.ready_tx.send(true);
    }

    pub async fn wait(&self) {
        let mut rx = self.ready_rx.clone();
        while !*rx.borrow_and_update() {
            if rx.changed().await.is_err() {
                break;
            }
        }
    }
}

struct LoaderReadyGuard(Arc<LoaderService>);

impl Drop for LoaderReadyGuard {
    fn drop(&mut self) {
        self.0.mark_ready();
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnregisteredPluginKind {
    ClientOnly,
    HostInfra,
    OptionalExtension,
    Unknown,
}

/// Classify upstream bundle plugin names that are not registered in a minimal
/// or server-only Rust composition so browser/loader entries do not emit
/// spurious warnings while genuinely unexpected rows remain visible.
pub fn classify_unregistered_plugin(pkg_name: &str) -> UnregisteredPluginKind {
    if pkg_name.starts_with("@deepseek-ai/dsh-client-") || pkg_name.starts_with("client-") {
        return UnregisteredPluginKind::ClientOnly;
    }
    match pkg_name {
        "@deepseek-ai/cordis-plugin-timer"
        | "cordis-plugin-timer"
        | "@deepseek-ai/dsh-typert-loader"
        | "typert-loader"
        | "@deepseek-ai/dsh-typert-registry"
        | "typert-registry"
        | "@deepseek-ai/dsh-hmr"
        | "hmr"
        | "@deepseek-ai/dsh-cordis-client-runner"
        | "cordis-client-runner"
        | "@deepseek-ai/dsh-cordis-host-runner"
        | "cordis-host-runner"
        | "@deepseek-ai/dsh-harness-dev-context"
        | "harness-dev-context"
        | "@deepseek-ai/dsh-tool-cordis/host"
        | "tool-cordis/host" => UnregisteredPluginKind::HostInfra,
        "@deepseek-ai/dsh-action-cards"
        | "@deepseek-ai/dsh-authorization"
        | "@deepseek-ai/dsh-creation-recommendations"
        | "@deepseek-ai/dsh-host-authentication-token"
        | "@deepseek-ai/dsh-mcp-account"
        | "@deepseek-ai/dsh-mcp-resources"
        | "@deepseek-ai/dsh-message-quotes"
        | "@deepseek-ai/dsh-office-kit"
        | "@deepseek-ai/dsh-plugin-manager"
        | "@deepseek-ai/dsh-plugin-manager/tools"
        | "@deepseek-ai/dsh-plugin-recommendations"
        | "@deepseek-ai/dsh-skill-office"
        | "@deepseek-ai/dsh-terminal-bash"
        | "@deepseek-ai/dsh-tool-office"
        | "@deepseek-ai/dsh-tool-subagent/model-selection-settings"
        | "@deepseek-ai/dsh-tool-workspace-dependencies"
        | "@deepseek-ai/dsh-upstream-skills"
        | "@deepseek-ai/dsh-web-app"
        | "@deepseek-ai/dsh-web-app/startup"
        | "@deepseek-ai/dsh-web-deepseek-api" => UnregisteredPluginKind::OptionalExtension,
        _ => UnregisteredPluginKind::Unknown,
    }
}

#[derive(Default, Clone)]
pub struct PluginRegistry {
    plugins: HashMap<String, Arc<dyn Plugin>>,
    aliases: HashMap<String, String>,
}

impl PluginRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&mut self, plugin: Arc<dyn Plugin>) {
        self.plugins.insert(plugin.name().to_string(), plugin);
    }

    pub fn register_alias(&mut self, package: &str, implementation: &str) {
        self.aliases
            .insert(package.to_owned(), implementation.to_owned());
    }

    /// Resolve package name (e.g. `@deepseek-ai/dsh-agent-loop` -> `agent-loop`,
    /// `@deepseek-ai/dsh-api-session-controller` -> `session-controller`,
    /// `@deepseek-ai/dsh-webserver` -> `host-webserver`) or direct name.
    pub fn get(&self, name_or_pkg: &str) -> Option<&Arc<dyn Plugin>> {
        if let Some(p) = self.plugins.get(name_or_pkg) {
            return Some(p);
        }
        if let Some(implementation) = self.aliases.get(name_or_pkg) {
            return self.plugins.get(implementation);
        }
        let short = name_or_pkg
            .strip_prefix("@deepseek-ai/dsh-")
            .or_else(|| name_or_pkg.strip_prefix("@deepseek-ai/cordis-plugin-"));
        if let Some(s) = short {
            if let Some(p) = self.plugins.get(s) {
                return Some(p);
            }
            if let Some(api_short) = s.strip_prefix("api-")
                && let Some(p) = self.plugins.get(api_short)
            {
                return Some(p);
            }
            if let Some(exp_short) = s.strip_prefix("experimental-")
                && let Some(p) = self.plugins.get(exp_short)
            {
                return Some(p);
            }
            if let Some(host_short) = s.strip_prefix("host-")
                && let Some(p) = self.plugins.get(host_short)
            {
                return Some(p);
            }
            if s == "webserver"
                && let Some(p) = self.plugins.get("host-webserver")
            {
                return Some(p);
            }
            if s == "host-webserver"
                && let Some(p) = self.plugins.get("webserver")
            {
                return Some(p);
            }
            if let Some(slash) = s.find('/') {
                let joined = format!("{}-{}", &s[..slash], &s[slash + 1..]);
                if let Some(p) = self.plugins.get(&joined) {
                    return Some(p);
                }
            }
        }
        None
    }

    /// Mount all enabled entries (expanding nested `group: true` containers),
    /// respecting `inject` dependencies and failing loud on `!!js` or apply errors.
    pub async fn mount_entries(
        &self,
        ctx: &Context,
        entries: &[EntryOptions],
    ) -> anyhow::Result<Vec<String>> {
        let loader = ctx.get::<LoaderService>().unwrap_or_else(|| {
            let svc = LoaderService::new();
            ctx.provide_named("loader", Arc::clone(&svc));
            svc
        });
        let _ready_guard = LoaderReadyGuard(loader);

        let mut mounted = Vec::new();
        if let Some(editor) = ctx.get::<ConfigEditorService>() {
            record_declared_entries(entries, ctx, self, &editor)?;
        }
        let mut pending: Vec<(EntryOptions, Arc<dyn Plugin>)> = Vec::new();
        collect_pending(entries, ctx, self, &mut pending)?;

        let mut remaining = pending;
        let max_passes = remaining.len() + 2;
        for _ in 0..max_passes {
            if remaining.is_empty() {
                break;
            }
            let mut next_round = Vec::new();
            let mut progress = false;

            for (entry, plugin) in remaining {
                let mut deps: HashSet<&str> = plugin.inject().iter().copied().collect();
                for inj in &entry.inject {
                    deps.insert(inj.as_str());
                }
                let ready = deps.iter().all(|d| ctx.has_service(d));
                if ready {
                    let id = entry.id.as_deref().unwrap_or_else(|| plugin.name());
                    let cfg = eval_js_value(&entry.config, ctx)
                        .with_context(|| format!("resolve config for {id}"))?;
                    let child_ctx = ctx.child(id);
                    plugin
                        .apply(&child_ctx, cfg.clone())
                        .await
                        .with_context(|| format!("mount {id} ({})", plugin.name()))?;
                    if let Some(editor) = ctx.get::<ConfigEditorService>() {
                        let status = if plugin.config_schema().is_some() {
                            "schema"
                        } else {
                            "absent"
                        };
                        editor.record_entry_with_metadata(
                            id.to_string(),
                            entry.name.clone(),
                            cfg,
                            plugin.config_schema(),
                            crate::ConfigEntryMetadata {
                                native: plugin.config_native(),
                                status: status.into(),
                                package_dir: plugin.package_dir().map(ToString::to_string),
                                volatile_paths: plugin
                                    .config_volatile_paths()
                                    .iter()
                                    .map(|path| (*path).to_string())
                                    .collect(),
                            },
                        );
                    }
                    mounted.push(plugin.name().to_string());
                    progress = true;
                } else {
                    next_round.push((entry, plugin));
                }
            }

            remaining = next_round;
            if !progress {
                break;
            }
        }

        if !remaining.is_empty() {
            let mut missing = Vec::new();
            for (entry, plugin) in remaining {
                let mut services: Vec<_> = plugin
                    .inject()
                    .iter()
                    .copied()
                    .chain(entry.inject.iter().map(String::as_str))
                    .filter(|service| !ctx.has_service(service))
                    .collect();
                services.sort_unstable();
                services.dedup();
                let id = entry.id.as_deref().unwrap_or_else(|| plugin.name());
                missing.push(format!("{id} requires {}", services.join(", ")));
            }
            anyhow::bail!("unsatisfied inject dependencies: {}", missing.join("; "));
        }

        Ok(mounted)
    }
}

fn record_declared_entries(
    entries: &[EntryOptions],
    ctx: &Context,
    registry: &PluginRegistry,
    editor: &ConfigEditorService,
) -> anyhow::Result<()> {
    for entry in entries {
        let disabled = entry
            .disabled
            .as_ref()
            .map(|value| eval_js_value(value, ctx))
            .transpose()?
            .and_then(|value| value.as_bool())
            .unwrap_or(false);
        let plugin = entry.name.as_deref().and_then(|name| registry.get(name));
        if entry.group {
            if let Some(id) = &entry.id {
                editor.record_declared_entry(
                    id.clone(),
                    entry.name.clone(),
                    entry.config.clone(),
                    "tree".into(),
                    Some("group".into()),
                    plugin
                        .and_then(|plugin| plugin.package_dir())
                        .map(ToString::to_string),
                );
            }
            record_declared_entries(&entry.children, ctx, registry, editor)?;
        } else if disabled {
            if let Some(id) = &entry.id {
                editor.record_declared_entry(
                    id.clone(),
                    entry.name.clone(),
                    entry.config.clone(),
                    "inactive".into(),
                    None,
                    plugin
                        .and_then(|plugin| plugin.package_dir())
                        .map(ToString::to_string),
                );
            }
        } else if plugin.is_none()
            && let Some(id) = &entry.id
        {
            editor.record_declared_entry(
                id.clone(),
                entry.name.clone(),
                entry.config.clone(),
                "unsupported".into(),
                None,
                None,
            );
        }
    }
    Ok(())
}

fn collect_pending(
    entries: &[EntryOptions],
    ctx: &Context,
    registry: &PluginRegistry,
    out: &mut Vec<(EntryOptions, Arc<dyn Plugin>)>,
) -> anyhow::Result<()> {
    for entry in entries {
        let evaluated_disabled = match &entry.disabled {
            Some(v) => eval_js_value(v, ctx)?.as_bool().unwrap_or(false),
            None => false,
        };
        if evaluated_disabled {
            continue;
        }
        if entry.group {
            collect_pending(&entry.children, ctx, registry, out)?;
            continue;
        }
        let Some(ref pkg_name) = entry.name else {
            continue;
        };
        if let Some(plugin) = registry.get(pkg_name) {
            out.push((entry.clone(), Arc::clone(plugin)));
        } else {
            match classify_unregistered_plugin(pkg_name) {
                UnregisteredPluginKind::ClientOnly | UnregisteredPluginKind::HostInfra => {
                    tracing::debug!("skipping browser/loader plugin {pkg_name}");
                }
                UnregisteredPluginKind::OptionalExtension => {
                    tracing::info!("skipping optional unmounted extension {pkg_name}");
                }
                UnregisteredPluginKind::Unknown => {
                    tracing::warn!("skipping unported/unregistered plugin {pkg_name}");
                }
            }
        }
    }
    Ok(())
}

/// Load profile patch layers from `$DSH_HOME/profiles/<name>/cordis.patch.yml`
/// plus optional `--patch` files, layered on top of base/mode patches.
pub fn compose_profile_entries(
    base_patches: &[&str],
    profile_name: &str,
    extra_patch_files: &[&Path],
) -> anyhow::Result<Vec<EntryOptions>> {
    let mut patches: Vec<PatchOptions> = Vec::new();
    for raw in base_patches {
        patches.extend(parse_patch_yaml(raw)?);
    }
    apply_profile_overlays(patches, profile_name, extra_patch_files)
}

/// Compose an explicit ordered set of bundle files followed by the normal profile overlays.
pub fn compose_profile_entries_from_files(
    bundle_files: &[&Path],
    profile_name: &str,
    extra_patch_files: &[&Path],
) -> anyhow::Result<Vec<EntryOptions>> {
    let mut patches = Vec::new();
    for file in bundle_files {
        patches.extend(load_patch_file(file)?);
    }
    apply_profile_overlays(patches, profile_name, extra_patch_files)
}

fn apply_profile_overlays(
    mut patches: Vec<PatchOptions>,
    profile_name: &str,
    extra_patch_files: &[&Path],
) -> anyhow::Result<Vec<EntryOptions>> {
    let profile_patch = resolve_dsh_home(None)
        .join("profiles")
        .join(profile_name)
        .join("cordis.patch.yml");
    if profile_patch.exists() {
        patches.extend(load_patch_file(&profile_patch)?);
    }

    let home_patch = resolve_dsh_home(None).join("cordis.patch.yml");
    if home_patch.exists() {
        patches.extend(load_patch_file(&home_patch)?);
    }

    for path in extra_patch_files {
        patches.extend(load_patch_file(path)?);
    }

    Ok(apply_patches(Vec::new(), &patches))
}

fn load_patch_file(path: &Path) -> anyhow::Result<Vec<PatchOptions>> {
    fn scope_value(value: &mut Value, source: &str) {
        match value {
            Value::Object(fields)
                if fields.len() == 1
                    && fields.get(patch::JS_EXPR_KEY).and_then(Value::as_str)
                        == Some(js_eval::SDK_PRESET_SKILLS_EXPR) =>
            {
                fields.insert(
                    js_eval::JS_SOURCE_KEY.to_owned(),
                    Value::String(source.to_owned()),
                );
            }
            Value::Object(fields) => {
                for value in fields.values_mut() {
                    scope_value(value, source);
                }
            }
            Value::Array(values) => {
                for value in values {
                    scope_value(value, source);
                }
            }
            _ => {}
        }
    }

    fn scope_entry(entry: &mut EntryOptions, source: &str) {
        scope_value(&mut entry.config, source);
        if let Some(disabled) = &mut entry.disabled {
            scope_value(disabled, source);
        }
        for child in &mut entry.children {
            scope_entry(child, source);
        }
    }

    let raw =
        std::fs::read_to_string(path).with_context(|| format!("read patch {}", path.display()))?;
    let mut patches =
        parse_patch_yaml(&raw).with_context(|| format!("parse patch {}", path.display()))?;
    let source = path.to_string_lossy();
    for patch in &mut patches {
        for value in patch.overrides.values_mut() {
            scope_value(value, &source);
        }
        if let Some(entries) = &mut patch.insert {
            for entry in entries {
                scope_entry(entry, &source);
            }
        }
    }
    Ok(patches)
}

fn dump_entry(e: &EntryOptions, ctx: &Context) -> anyhow::Result<Value> {
    let mut obj = serde_json::Map::new();
    if let Some(ref id) = e.id {
        obj.insert("id".into(), Value::String(id.clone()));
    }
    if let Some(ref name) = e.name {
        obj.insert("name".into(), Value::String(name.clone()));
    }
    if let Some(ref dis) = e.disabled {
        obj.insert("disabled".into(), eval_js_value(dis, ctx)?);
    }
    if e.group {
        obj.insert("group".into(), Value::Bool(true));
        let mut children = Vec::with_capacity(e.children.len());
        for c in &e.children {
            children.push(dump_entry(c, ctx)?);
        }
        obj.insert("config".into(), Value::Array(children));
    } else if !e.config.is_null() {
        obj.insert("config".into(), eval_js_value(&e.config, ctx)?);
    }
    Ok(Value::Object(obj))
}

/// Evaluate all `!!js` markers in entries for `--dump-config` display.
pub fn resolve_entries_for_dump(entries: &[EntryOptions], ctx: &Context) -> anyhow::Result<Value> {
    let mut list = Vec::with_capacity(entries.len());
    for e in entries {
        list.push(dump_entry(e, ctx)?);
    }
    Ok(Value::Array(list))
}
