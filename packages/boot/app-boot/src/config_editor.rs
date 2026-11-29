//! Safe atomic profile `cordis.patch.yml` configuration editor aligned with
//! `@deepseek-ai/dsh-config-editor`.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_util::dsh_home_path;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::patch::{EntryOptions, PatchOptions, apply_patches, parse_patch_yaml};

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigEditorConfig {
    #[serde(default)]
    pub profile: Option<String>,
    #[serde(default)]
    pub patch_path: Option<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ManagedPatchRow {
    pub id: String,
    pub name: Option<String>,
    pub disabled: bool,
}

/// Loader-owned metadata retained for exact Config inspection.
#[derive(Debug, Clone)]
pub struct ConfigEntryMetadata {
    pub native: Option<Value>,
    pub status: String,
    pub package_dir: Option<String>,
    pub volatile_paths: Vec<String>,
}

/// One mounted plugin entry and its Settings metadata.
#[derive(Debug, Clone)]
pub struct ConfigEntry {
    pub id: String,
    pub name: Option<String>,
    pub config: Value,
    pub schema: Option<Value>,
    pub native: Option<Value>,
    pub status: String,
    pub package_dir: Option<String>,
    pub tree: Option<String>,
    pub volatile_paths: Vec<String>,
    pub order: u64,
}

/// Applies one persisted entry config to an already-mounted provider.
pub trait ConfigLiveApply: Send + Sync + 'static {
    fn apply(&self, config: &Value) -> anyhow::Result<()>;
}

struct LiveApplyRegistration {
    handler: Arc<dyn ConfigLiveApply>,
    token: Arc<()>,
}

/// Serialized atomic writer for `$DSH_HOME/profiles/<profile>/cordis.patch.yml` (or explicit `patchPath`).
pub struct ConfigEditorService {
    patch_path: PathBuf,
    io_lock: Mutex<()>,
    entries: Mutex<BTreeMap<String, ConfigEntry>>,
    live_apply: Arc<Mutex<BTreeMap<String, LiveApplyRegistration>>>,
    next_order: AtomicU64,
}

impl ConfigEditorService {
    pub fn new(patch_path: PathBuf) -> Self {
        Self {
            patch_path,
            io_lock: Mutex::new(()),
            entries: Mutex::new(BTreeMap::new()),
            live_apply: Arc::new(Mutex::new(BTreeMap::new())),
            next_order: AtomicU64::new(0),
        }
    }

    pub fn for_profile(profile: &str) -> Self {
        Self::new(dsh_home_path(&["profiles", profile, "cordis.patch.yml"]))
    }

    pub fn document_path(&self) -> &Path {
        &self.patch_path
    }

    /// Record one successfully mounted plugin entry for Settings forms.
    pub fn record_entry(
        &self,
        id: String,
        name: Option<String>,
        config: Value,
        schema: Option<Value>,
        volatile_paths: &[&str],
    ) {
        let status = if schema.is_some() { "schema" } else { "absent" }.to_string();
        self.record_entry_with_metadata(
            id,
            name,
            config,
            schema,
            ConfigEntryMetadata {
                native: None,
                status,
                package_dir: None,
                volatile_paths: volatile_paths
                    .iter()
                    .map(|path| (*path).to_string())
                    .collect(),
            },
        );
    }

    /// Record Loader-owned status, native Config graph, and package directory.
    pub fn record_entry_with_metadata(
        &self,
        id: String,
        name: Option<String>,
        config: Value,
        schema: Option<Value>,
        metadata: ConfigEntryMetadata,
    ) {
        let order = self.next_order.fetch_add(1, Ordering::Relaxed);
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                id.clone(),
                ConfigEntry {
                    id,
                    name,
                    config,
                    schema,
                    native: metadata.native,
                    status: metadata.status,
                    package_dir: metadata.package_dir,
                    tree: None,
                    volatile_paths: metadata.volatile_paths,
                    order,
                },
            );
    }

    /// Record a disabled, tree, or unsupported Loader declaration without mounting it.
    pub fn record_declared_entry(
        &self,
        id: String,
        name: Option<String>,
        config: Value,
        status: String,
        tree: Option<String>,
        package_dir: Option<String>,
    ) {
        let order = self.next_order.fetch_add(1, Ordering::Relaxed);
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                id.clone(),
                ConfigEntry {
                    id,
                    name,
                    config,
                    schema: None,
                    native: None,
                    status,
                    package_dir,
                    tree,
                    volatile_paths: Vec::new(),
                    order,
                },
            );
    }

    /// Return mounted entries in activation order.
    pub fn entries(&self) -> Vec<ConfigEntry> {
        let mut entries: Vec<_> = self
            .entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect();
        entries.sort_by_key(|entry| entry.order);
        entries
    }

    /// Look up one mounted entry.
    pub fn entry(&self, id: &str) -> Option<ConfigEntry> {
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(id)
            .cloned()
    }

    /// Register the live-apply owner for one mounted entry.
    pub fn register_live_apply(&self, id: &str, handler: Arc<dyn ConfigLiveApply>) -> Disposer {
        let token = Arc::new(());
        self.live_apply
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(
                id.to_string(),
                LiveApplyRegistration {
                    handler,
                    token: Arc::clone(&token),
                },
            );
        let live_apply = self.live_apply.clone();
        let id = id.to_string();
        Disposer::new(move || {
            let mut registrations = live_apply.lock().unwrap_or_else(|e| e.into_inner());
            if registrations
                .get(&id)
                .is_some_and(|registration| Arc::ptr_eq(&registration.token, &token))
            {
                registrations.remove(&id);
            }
        })
    }

    /// Whether this entry has a real mounted live-apply owner.
    pub fn has_live_apply(&self, id: &str) -> bool {
        self.live_apply
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains_key(id)
    }

    /// Read the current user-authored config object for one entry.
    pub fn user_config(&self, id: &str, expected_name: Option<&str>) -> Map<String, Value> {
        let Ok(patches) = self.read_patches() else {
            return Map::new();
        };
        for patch in patches.into_iter().rev() {
            if patch.id.as_deref() != Some(id) {
                continue;
            }
            if let Some(expected) = expected_name
                && patch.name.as_deref().is_some_and(|name| name != expected)
            {
                continue;
            }
            if let Some(config) = patch.overrides.get("config").and_then(Value::as_object) {
                return config.clone();
            }
        }
        Map::new()
    }

    /// Atomically replace one entry's full config in the profile patch.
    pub fn replace_entry_config(
        &self,
        id: &str,
        expected_name: Option<&str>,
        config: Map<String, Value>,
    ) -> anyhow::Result<bool> {
        let _guard = self.io_lock.lock().unwrap_or_else(|e| e.into_inner());
        let before_existed = self.patch_path.exists();
        let mut seq = self.read_raw_sequence_unlocked()?;
        let before_seq = seq.clone();
        let previous_config = self
            .entry(id)
            .map(|entry| entry.config)
            .unwrap_or(Value::Null);
        let yaml_config = serde_yaml_ng::to_value(Value::Object(config.clone()))?;
        let changed = if let Some(idx) = Self::find_last_override_idx(&seq, id, expected_name)
            && let Some(map) = seq[idx].as_mapping_mut()
        {
            if map.get("config") == Some(&yaml_config) {
                false
            } else {
                map.insert("config".into(), yaml_config);
                true
            }
        } else {
            let mut map = serde_yaml_ng::Mapping::new();
            map.insert("id".into(), serde_yaml_ng::Value::String(id.to_string()));
            if let Some(name) = expected_name {
                map.insert(
                    "name".into(),
                    serde_yaml_ng::Value::String(name.to_string()),
                );
            }
            map.insert("config".into(), yaml_config);
            seq.push(serde_yaml_ng::Value::Mapping(map));
            true
        };
        if changed {
            self.write_raw_sequence_atomic_unlocked(&seq)?;
            if let Some(entry) = self
                .entries
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get_mut(id)
            {
                entry.config = Value::Object(config.clone());
            }
            let handler = self
                .live_apply
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(id)
                .map(|registration| Arc::clone(&registration.handler));
            if let Some(handler) = handler {
                let next = Value::Object(config);
                if let Err(error) = handler.apply(&next) {
                    if before_existed {
                        let _ = self.write_raw_sequence_atomic_unlocked(&before_seq);
                    } else {
                        let _ = std::fs::remove_file(&self.patch_path);
                    }
                    if let Some(entry) = self
                        .entries
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get_mut(id)
                    {
                        entry.config = previous_config.clone();
                    }
                    let _ = handler.apply(&previous_config);
                    return Err(error);
                }
            }
        }
        Ok(changed)
    }

    pub fn read_patches(&self) -> anyhow::Result<Vec<PatchOptions>> {
        let _guard = self.io_lock.lock().unwrap_or_else(|e| e.into_inner());
        self.read_patches_unlocked()
    }

    fn read_raw_sequence_unlocked(&self) -> anyhow::Result<Vec<serde_yaml_ng::Value>> {
        if !self.patch_path.exists() {
            return Ok(Vec::new());
        }
        let raw = std::fs::read_to_string(&self.patch_path)?;
        if raw.trim().is_empty() {
            return Ok(Vec::new());
        }
        let val: serde_yaml_ng::Value = serde_yaml_ng::from_str(&raw)?;
        match val {
            serde_yaml_ng::Value::Sequence(seq) => Ok(seq),
            serde_yaml_ng::Value::Null => Ok(Vec::new()),
            _ => anyhow::bail!("profile patch must be a YAML sequence"),
        }
    }

    fn read_patches_unlocked(&self) -> anyhow::Result<Vec<PatchOptions>> {
        if !self.patch_path.exists() {
            return Ok(Vec::new());
        }
        let raw = std::fs::read_to_string(&self.patch_path)?;
        parse_patch_yaml(&raw)
    }

    fn write_raw_sequence_atomic_unlocked(
        &self,
        seq: &[serde_yaml_ng::Value],
    ) -> anyhow::Result<()> {
        if let Some(parent) = self.patch_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let serialized = serde_yaml_ng::to_string(&serde_yaml_ng::Value::Sequence(seq.to_vec()))?;
        let tmp_name = format!(
            ".{}.tmp.{}",
            self.patch_path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("cordis.patch.yml"),
            std::process::id()
        );
        let tmp_path = self.patch_path.with_file_name(tmp_name);
        std::fs::write(&tmp_path, serialized.as_bytes())?;
        if let Err(err) = std::fs::rename(&tmp_path, &self.patch_path) {
            // Fallback on Windows if target exists under sharing locks.
            if self.patch_path.exists() {
                let _ = std::fs::remove_file(&self.patch_path);
                if let Err(err2) = std::fs::rename(&tmp_path, &self.patch_path) {
                    let _ = std::fs::remove_file(&tmp_path);
                    return Err(err2.into());
                }
            } else {
                let _ = std::fs::remove_file(&tmp_path);
                return Err(err.into());
            }
        }
        Ok(())
    }

    fn find_last_override_idx(
        seq: &[serde_yaml_ng::Value],
        id: &str,
        expected_name: Option<&str>,
    ) -> Option<usize> {
        let id_k = serde_yaml_ng::Value::String("id".into());
        let name_k = serde_yaml_ng::Value::String("name".into());
        let insert_k = serde_yaml_ng::Value::String("insert".into());
        seq.iter().rposition(|item| {
            let Some(map) = item.as_mapping() else {
                return false;
            };
            if map.contains_key(&insert_k) {
                return false;
            }
            if map.get(&id_k).and_then(|v| v.as_str()) != Some(id) {
                return false;
            }
            match (expected_name, map.get(&name_k).and_then(|v| v.as_str())) {
                (Some(exp), Some(actual)) => exp == actual,
                _ => true,
            }
        })
    }

    /// Persist `{ id, disabled: !enabled }` into the profile patch atomically. Returns `true` if updated.
    pub fn set_plugin_enabled(
        &self,
        id: &str,
        expected_name: Option<&str>,
        enabled: bool,
    ) -> anyhow::Result<bool> {
        let _guard = self.io_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut seq = self.read_raw_sequence_unlocked()?;
        let dis_k = serde_yaml_ng::Value::String("disabled".into());
        let target_disabled = serde_yaml_ng::Value::Bool(!enabled);

        if let Some(idx) = Self::find_last_override_idx(&seq, id, expected_name)
            && let Some(map) = seq[idx].as_mapping_mut()
        {
            if map.get(&dis_k) == Some(&target_disabled) {
                return Ok(false);
            }
            map.insert(dis_k, target_disabled);
        } else {
            let mut map = serde_yaml_ng::Mapping::new();
            map.insert(
                serde_yaml_ng::Value::String("id".into()),
                serde_yaml_ng::Value::String(id.to_string()),
            );
            if let Some(name) = expected_name {
                map.insert(
                    serde_yaml_ng::Value::String("name".into()),
                    serde_yaml_ng::Value::String(name.to_string()),
                );
            }
            map.insert(dis_k, target_disabled);
            seq.push(serde_yaml_ng::Value::Mapping(map));
        }

        self.write_raw_sequence_atomic_unlocked(&seq)?;
        Ok(true)
    }

    /// Persist a plugin `config` override atomically.
    pub fn set_plugin_config(
        &self,
        id: &str,
        expected_name: Option<&str>,
        config: Value,
    ) -> anyhow::Result<()> {
        let _guard = self.io_lock.lock().unwrap_or_else(|e| e.into_inner());
        let mut seq = self.read_raw_sequence_unlocked()?;
        let cfg_yaml: serde_yaml_ng::Value = serde_yaml_ng::to_value(&config)?;
        let cfg_k = serde_yaml_ng::Value::String("config".into());

        if let Some(idx) = Self::find_last_override_idx(&seq, id, expected_name)
            && let Some(map) = seq[idx].as_mapping_mut()
        {
            map.insert(cfg_k, cfg_yaml);
        } else {
            let mut map = serde_yaml_ng::Mapping::new();
            map.insert(
                serde_yaml_ng::Value::String("id".into()),
                serde_yaml_ng::Value::String(id.to_string()),
            );
            if let Some(name) = expected_name {
                map.insert(
                    serde_yaml_ng::Value::String("name".into()),
                    serde_yaml_ng::Value::String(name.to_string()),
                );
            }
            map.insert(cfg_k, cfg_yaml);
            seq.push(serde_yaml_ng::Value::Mapping(map));
        }

        self.write_raw_sequence_atomic_unlocked(&seq)?;
        Ok(())
    }

    /// Effective entry view after applying persisted patch file onto `base_entries`.
    pub fn list_effective_rows(
        &self,
        base_entries: &[EntryOptions],
    ) -> anyhow::Result<Vec<ManagedPatchRow>> {
        let _guard = self.io_lock.lock().unwrap_or_else(|e| e.into_inner());
        let patches = self.read_patches_unlocked()?;
        let applied = apply_patches(base_entries.to_vec(), &patches);
        let mut rows = Vec::new();
        collect_rows(&applied, &mut rows);
        Ok(rows)
    }

    /// Effective JSON config map for an entry ID after reading the patch file.
    pub fn effective_config_json(
        &self,
        base_entries: &[EntryOptions],
        id: &str,
    ) -> anyhow::Result<Value> {
        let _guard = self.io_lock.lock().unwrap_or_else(|e| e.into_inner());
        let patches = self.read_patches_unlocked()?;
        let applied = apply_patches(base_entries.to_vec(), &patches);
        Ok(find_config_by_id(&applied, id).unwrap_or_else(|| Value::Object(Map::new())))
    }
}

fn collect_rows(entries: &[EntryOptions], out: &mut Vec<ManagedPatchRow>) {
    for e in entries {
        if let Some(ref id) = e.id {
            let disabled = e
                .disabled
                .as_ref()
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            out.push(ManagedPatchRow {
                id: id.clone(),
                name: e.name.clone(),
                disabled,
            });
        }
        if e.group {
            collect_rows(&e.children, out);
        }
    }
}

fn find_config_by_id(entries: &[EntryOptions], id: &str) -> Option<Value> {
    for e in entries {
        if e.id.as_deref() == Some(id) {
            return Some(e.config.clone());
        }
        if e.group
            && let Some(found) = find_config_by_id(&e.children, id)
        {
            return Some(found);
        }
    }
    None
}

pub struct ConfigEditorPlugin;

impl Plugin for ConfigEditorPlugin {
    fn name(&self) -> &'static str {
        "config-editor"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: ConfigEditorConfig = if config.is_null() {
                ConfigEditorConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            let profile = cfg.profile.or_else(|| {
                ctx.get_named("profileContext")
                    .and_then(|value| value.downcast::<Map<String, Value>>().ok())
                    .and_then(|map| {
                        map.get("name")
                            .and_then(Value::as_str)
                            .map(ToString::to_string)
                    })
            });
            let svc = match cfg.patch_path {
                Some(p) => Arc::new(ConfigEditorService::new(p)),
                None => Arc::new(ConfigEditorService::for_profile(
                    profile.as_deref().unwrap_or("web"),
                )),
            };
            ctx.provide_named("configEditor", svc);
            Ok(())
        })
    }
}

/// Build an entry descriptor quickly for tests or callers.
pub fn patch_entry(id: &str, name: &str, disabled: bool) -> EntryOptions {
    EntryOptions {
        id: Some(id.to_string()),
        name: Some(name.to_string()),
        disabled: Some(json!(disabled)),
        inject: Vec::new(),
        group: false,
        config: Value::Null,
        children: Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct TestLiveApply {
        value: Mutex<Value>,
        fail: AtomicBool,
    }

    impl ConfigLiveApply for TestLiveApply {
        fn apply(&self, config: &Value) -> anyhow::Result<()> {
            if self.fail.load(Ordering::Acquire) {
                anyhow::bail!("fixture live-apply failure");
            }
            *self.value.lock().unwrap_or_else(|e| e.into_inner()) = config.clone();
            Ok(())
        }
    }

    #[test]
    fn live_apply_commits_and_rolls_back_patch_and_provider() {
        let dir =
            std::env::temp_dir().join(format!("dsh-settings-live-{}", dsh_util::random_uuid()));
        std::fs::create_dir_all(&dir).unwrap();
        let editor = ConfigEditorService::new(dir.join("cordis.patch.yml"));
        editor.record_entry(
            "fixture".into(),
            Some("@fixture/plugin".into()),
            json!({ "value": "before" }),
            Some(json!({ "type": "object" })),
            &["value"],
        );
        let state = Arc::new(TestLiveApply {
            value: Mutex::new(json!({ "value": "before" })),
            fail: AtomicBool::new(false),
        });
        let _registration = editor.register_live_apply("fixture", state.clone());
        assert!(editor.has_live_apply("fixture"));

        assert!(
            editor
                .replace_entry_config(
                    "fixture",
                    Some("@fixture/plugin"),
                    json!({ "value": "after" }).as_object().unwrap().clone()
                )
                .unwrap()
        );
        assert_eq!(*state.value.lock().unwrap(), json!({ "value": "after" }));
        assert_eq!(
            editor.user_config("fixture", Some("@fixture/plugin"))["value"],
            "after"
        );

        state.fail.store(true, Ordering::Release);
        let error = editor
            .replace_entry_config(
                "fixture",
                Some("@fixture/plugin"),
                json!({ "value": "bad" }).as_object().unwrap().clone(),
            )
            .unwrap_err();
        assert!(error.to_string().contains("fixture live-apply failure"));
        assert_eq!(*state.value.lock().unwrap(), json!({ "value": "after" }));
        assert_eq!(
            editor.user_config("fixture", Some("@fixture/plugin"))["value"],
            "after"
        );
        assert_eq!(
            editor.entry("fixture").unwrap().config,
            json!({ "value": "after" })
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn stale_live_apply_disposer_does_not_remove_replacement() {
        let editor =
            ConfigEditorService::new(std::env::temp_dir().join("unused-settings-live.yml"));
        let first = Arc::new(TestLiveApply {
            value: Mutex::new(Value::Null),
            fail: AtomicBool::new(false),
        });
        let second = Arc::new(TestLiveApply {
            value: Mutex::new(Value::Null),
            fail: AtomicBool::new(false),
        });
        let old = editor.register_live_apply("fixture", first);
        let _new = editor.register_live_apply("fixture", second);
        old.dispose();
        assert!(editor.has_live_apply("fixture"));
    }
}
