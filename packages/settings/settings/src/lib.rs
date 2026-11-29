//! Profile-backed Settings forms service and upstream-compatible wire views.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use dsh_boot::{ConfigEditorService, ConfigEntry};
use dsh_cordis::{BoxFuture, Context, Plugin};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

/// One schema-declared secret slot.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct SettingsSecretView {
    pub path: Vec<String>,
    pub set: bool,
}

/// Client-safe view of one profile plugin entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SettingsNamespaceView {
    pub auto_generate: bool,
    pub ns: String,
    pub schema: Value,
    pub value: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub base: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user: Option<Value>,
    pub applies: String,
    pub secrets: Vec<SettingsSecretView>,
    pub revision: u64,
}

/// Settings directory returned to the Web client.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SettingsDescribeValue {
    pub writable: bool,
    pub has_document: bool,
    pub namespaces: Vec<SettingsNamespaceView>,
}

/// One path-addressed settings edit.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "camelCase")]
pub enum SettingsPathOpView {
    Set { path: Vec<String>, value: Value },
    Unset { path: Vec<String> },
}

/// Stale settings writer.
#[derive(Debug, Clone)]
pub struct SettingsConflictError {
    pub ns: String,
    pub expected: u64,
    pub actual: u64,
}

impl std::fmt::Display for SettingsConflictError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "settings revision mismatch: expected {}, current {}",
            self.expected, self.actual
        )
    }
}

impl std::error::Error for SettingsConflictError {}

#[derive(Debug, Clone)]
struct Snapshot {
    schema: Value,
    base: Map<String, Value>,
    user: Map<String, Value>,
    value: Map<String, Value>,
}

/// Settings service backed by the active profile patch and mounted plugin metadata.
pub struct SettingsForms {
    ctx: Context,
    editor: Arc<ConfigEditorService>,
    revisions: Mutex<BTreeMap<String, (String, u64)>>,
    write_lock: Mutex<()>,
    disposed: AtomicBool,
}

impl SettingsForms {
    /// Create a settings service over one ConfigEditor.
    pub fn new(ctx: Context, editor: Arc<ConfigEditorService>) -> Arc<Self> {
        Arc::new(Self {
            ctx,
            editor,
            revisions: Mutex::new(BTreeMap::new()),
            write_lock: Mutex::new(()),
            disposed: AtomicBool::new(false),
        })
    }

    /// Whether the active profile accepts form edits.
    pub fn writable(&self) -> bool {
        true
    }

    /// Return the profile patch path opened by the native editor.
    pub fn prepare_document(&self) -> String {
        self.editor.document_path().to_string_lossy().into_owned()
    }

    /// Describe every mounted entry that exposes volatile Config fields.
    pub fn describe(&self) -> anyhow::Result<SettingsDescribeValue> {
        if self.disposed.load(Ordering::Acquire) {
            anyhow::bail!("settings service is disposed");
        }
        let mut namespaces = Vec::new();
        let mut active = BTreeMap::new();
        for entry in self.editor.entries() {
            if entry.schema.is_none()
                || entry.volatile_paths.is_empty()
                || !self.editor.has_live_apply(&entry.id)
            {
                continue;
            }
            let view = self.view_for_entry(&entry)?;
            active.insert(entry.id.clone(), view.revision);
            namespaces.push(view);
        }
        let retired: Vec<_> = {
            let mut revisions = self.revisions.lock();
            let mut retired = Vec::new();
            for (ns, (raw, revision)) in revisions.iter_mut() {
                if !active.contains_key(ns) && !raw.is_empty() {
                    *revision += 1;
                    raw.clear();
                    retired.push((ns.clone(), *revision));
                }
            }
            retired
        };
        for (ns, revision) in retired {
            self.ctx
                .emit("settings/document-updated", &json!([ns, revision]));
        }
        Ok(SettingsDescribeValue {
            writable: self.writable(),
            has_document: true,
            namespaces,
        })
    }

    /// Merge a sparse patch into one namespace's user section.
    pub fn update(
        &self,
        ns: &str,
        patch: Map<String, Value>,
        expected_revision: Option<u64>,
    ) -> anyhow::Result<SettingsNamespaceView> {
        let _write_guard = self.write_lock.lock();
        let entry = self.entry(ns)?;
        let current = self.view_for_entry(&entry)?;
        self.check_revision(ns, expected_revision, current.revision)?;
        validate_volatile_paths(&patch, &entry.volatile_paths, &[])?;
        let snapshot = self.snapshot(&entry)?;
        let mut next = snapshot.user;
        merge_objects(&mut next, patch);
        self.write(entry, snapshot.base, next)
    }

    /// Reset volatile fields to their inherited values, then apply a complete section.
    pub fn replace(
        &self,
        ns: &str,
        section: Map<String, Value>,
        expected_revision: Option<u64>,
    ) -> anyhow::Result<SettingsNamespaceView> {
        let _write_guard = self.write_lock.lock();
        let entry = self.entry(ns)?;
        let current = self.view_for_entry(&entry)?;
        self.check_revision(ns, expected_revision, current.revision)?;
        validate_volatile_paths(&section, &entry.volatile_paths, &[])?;
        let snapshot = self.snapshot(&entry)?;
        self.write(entry, snapshot.base, section)
    }

    /// Apply ordered path edits without restating redacted secrets.
    pub fn mutate(
        &self,
        ns: &str,
        ops: Vec<SettingsPathOpView>,
        expected_revision: Option<u64>,
    ) -> anyhow::Result<SettingsNamespaceView> {
        let _write_guard = self.write_lock.lock();
        let entry = self.entry(ns)?;
        let current = self.view_for_entry(&entry)?;
        self.check_revision(ns, expected_revision, current.revision)?;
        let snapshot = self.snapshot(&entry)?;
        let base = snapshot.base;
        let mut next = snapshot.user;
        let mut paths = Vec::new();
        for op in ops {
            let (path, kind, value) = match op {
                SettingsPathOpView::Set { path, value } => (path, "set", Some(value)),
                SettingsPathOpView::Unset { path } => (path, "unset", None),
            };
            let mut next_value = Value::Object(next.clone());
            apply_path_op(&mut next_value, &path, kind, value)?;
            next = match next_value {
                Value::Object(map) => map,
                _ => anyhow::bail!("Config root must be a plain object"),
            };
            paths.push(path);
        }
        validate_volatile_paths(&next, &entry.volatile_paths, &paths)?;
        self.write(entry, base, next)
    }

    /// Stop emitting change events.
    pub fn dispose(&self) {
        self.disposed.store(true, Ordering::Release);
    }

    fn entry(&self, ns: &str) -> anyhow::Result<ConfigEntry> {
        self.editor
            .entry(ns)
            .filter(|entry| {
                entry.schema.is_some()
                    && !entry.volatile_paths.is_empty()
                    && self.editor.has_live_apply(&entry.id)
            })
            .ok_or_else(|| anyhow::anyhow!("No configurable plugin entry \"{ns}\""))
    }

    fn check_revision(&self, ns: &str, expected: Option<u64>, actual: u64) -> anyhow::Result<()> {
        if let Some(expected) = expected
            && expected != actual
        {
            return Err(SettingsConflictError {
                ns: ns.to_string(),
                expected,
                actual,
            }
            .into());
        }
        Ok(())
    }

    fn write(
        &self,
        entry: ConfigEntry,
        base: Map<String, Value>,
        user: Map<String, Value>,
    ) -> anyhow::Result<SettingsNamespaceView> {
        let user = project_paths(&user, &entry.volatile_paths);
        let mut full = base;
        merge_objects(&mut full, user);
        self.editor
            .replace_entry_config(&entry.id, entry.name.as_deref(), full)?;
        let refreshed = self.entry(&entry.id)?;
        self.view_for_entry(&refreshed)
    }

    fn view_for_entry(&self, entry: &ConfigEntry) -> anyhow::Result<SettingsNamespaceView> {
        let snapshot = self.snapshot(entry)?;
        let raw = serde_json::to_string(&(
            &snapshot.schema,
            &snapshot.base,
            &snapshot.user,
            &snapshot.value,
        ))?;
        let (revision, changed) = {
            let mut revisions = self.revisions.lock();
            let (previous_raw, revision) = revisions
                .entry(entry.id.clone())
                .or_insert_with(|| (String::new(), 0));
            let changed = *previous_raw != raw;
            if changed {
                *revision += 1;
                *previous_raw = raw;
            }
            (*revision, changed)
        };
        if changed {
            self.ctx
                .emit("settings/document-updated", &json!([entry.id, revision]));
        }
        let mut secrets = Vec::new();
        let value = redact_secrets(
            &Value::Object(snapshot.value.clone()),
            &snapshot.schema,
            &mut Vec::new(),
            &mut secrets,
        )
        .unwrap_or(Value::Null);
        let base = redact_secrets(
            &Value::Object(snapshot.base.clone()),
            &snapshot.schema,
            &mut Vec::new(),
            &mut Vec::new(),
        );
        let user = if snapshot.user.is_empty() {
            None
        } else {
            Some(
                redact_secrets(
                    &Value::Object(snapshot.user.clone()),
                    &snapshot.schema,
                    &mut Vec::new(),
                    &mut Vec::new(),
                )
                .unwrap_or(Value::Null),
            )
        };
        Ok(SettingsNamespaceView {
            auto_generate: true,
            ns: entry.id.clone(),
            schema: snapshot.schema,
            value,
            base,
            user,
            applies: "live".into(),
            secrets,
            revision,
        })
    }

    fn snapshot(&self, entry: &ConfigEntry) -> anyhow::Result<Snapshot> {
        let schema = entry
            .schema
            .clone()
            .ok_or_else(|| anyhow::anyhow!("entry {} has no Config schema", entry.id))?;
        let value = entry.config.as_object().cloned().unwrap_or_default();
        let patch = self.editor.user_config(&entry.id, entry.name.as_deref());
        let user = project_paths(&patch, &entry.volatile_paths);
        let mut base = value.clone();
        for path in &entry.volatile_paths {
            remove_path(&mut base, path);
            if let Some(default) = schema_default(&schema, path) {
                let segments: Vec<String> = path
                    .split('.')
                    .filter(|segment| !segment.is_empty())
                    .map(ToString::to_string)
                    .collect();
                set_path(&mut base, &segments, default);
            }
        }
        Ok(Snapshot {
            schema,
            base,
            user,
            value,
        })
    }
}

/// Cordis plugin publishing the settings service.
pub struct SettingsFormsPlugin;

impl Plugin for SettingsFormsPlugin {
    fn name(&self) -> &'static str {
        "settings"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["configEditor"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let editor = ctx
                .get::<ConfigEditorService>()
                .ok_or_else(|| anyhow::anyhow!("configEditor service not available"))?;
            let service = SettingsForms::new(ctx.clone(), editor);
            let weak = Arc::downgrade(&service);
            ctx.provide_named("settings", service);
            ctx.effect(move || {
                if let Some(service) = weak.upgrade() {
                    service.dispose();
                }
            });
            Ok(())
        })
    }
}

fn merge_objects(under: &mut Map<String, Value>, over: Map<String, Value>) {
    for (key, value) in over {
        if value.is_null() {
            under.remove(&key);
        } else if let (Some(Value::Object(existing)), Value::Object(overlay)) =
            (under.get_mut(&key), &value)
        {
            merge_objects(existing, overlay.clone());
        } else {
            under.insert(key, value);
        }
    }
}

fn project_paths(root: &Map<String, Value>, paths: &[String]) -> Map<String, Value> {
    let mut out = Map::new();
    for path in paths {
        let segments: Vec<String> = path
            .split('.')
            .filter(|segment| !segment.is_empty())
            .map(ToString::to_string)
            .collect();
        if let Some(value) = get_path(&Value::Object(root.clone()), &segments) {
            set_path(&mut out, &segments, value);
        }
    }
    out
}

fn schema_default(schema: &Value, path: &str) -> Option<Value> {
    let mut current = schema;
    for segment in path.split('.').filter(|segment| !segment.is_empty()) {
        current = current.get("dict")?.get(segment)?;
    }
    current.get("meta")?.get("default").cloned()
}

fn get_path(root: &Value, path: &[String]) -> Option<Value> {
    let mut current = root;
    for segment in path {
        current = match current {
            Value::Object(map) => map.get(segment)?,
            Value::Array(values) => values.get(segment.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(current.clone())
}

fn set_path(root: &mut Map<String, Value>, path: &[String], value: Value) {
    if path.is_empty() {
        return;
    }
    let mut current = root;
    for segment in &path[..path.len() - 1] {
        let entry = current
            .entry(segment.clone())
            .or_insert_with(|| Value::Object(Map::new()));
        if !entry.is_object() {
            *entry = Value::Object(Map::new());
        }
        current = entry.as_object_mut().expect("object path was initialized");
    }
    current.insert(path[path.len() - 1].clone(), value);
}

fn remove_path(root: &mut Map<String, Value>, path: &str) {
    let segments: Vec<String> = path
        .split('.')
        .filter(|part| !part.is_empty())
        .map(ToString::to_string)
        .collect();
    if segments.is_empty() {
        return;
    }
    let mut current = root;
    for segment in &segments[..segments.len() - 1] {
        let Some(entry) = current.get_mut(segment) else {
            return;
        };
        let Some(object) = entry.as_object_mut() else {
            return;
        };
        current = object;
    }
    current.remove(&segments[segments.len() - 1]);
}

fn apply_path_op(
    root: &mut Value,
    path: &[String],
    kind: &str,
    value: Option<Value>,
) -> anyhow::Result<()> {
    if path.is_empty() {
        match kind {
            "set" => {
                let object = value
                    .and_then(|value| value.as_object().cloned())
                    .ok_or_else(|| anyhow::anyhow!("Config root must be a plain object"))?;
                *root = Value::Object(object);
            }
            "unset" => *root = Value::Object(Map::new()),
            other => anyhow::bail!("unsupported settings path op {other}"),
        }
        return Ok(());
    }
    let parent_path = &path[..path.len() - 1];
    let leaf = &path[path.len() - 1];
    let parent = if parent_path.is_empty() {
        root
    } else {
        let mut current = root;
        for segment in parent_path {
            let entry = current
                .as_object_mut()
                .ok_or_else(|| anyhow::anyhow!("Config path parent is not an object"))?
                .entry(segment.clone())
                .or_insert_with(|| Value::Object(Map::new()));
            if !entry.is_object() {
                *entry = Value::Object(Map::new());
            }
            current = entry;
        }
        current
    };
    if let Some(array) = parent.as_array_mut() {
        let index = leaf
            .parse::<usize>()
            .map_err(|_| anyhow::anyhow!("Config array index \"{leaf}\" is invalid"))?;
        if kind == "unset" {
            if index < array.len() {
                array.remove(index);
            }
        } else if index <= array.len() {
            let value = value.ok_or_else(|| anyhow::anyhow!("settings set requires value"))?;
            if index == array.len() {
                array.push(value);
            } else {
                array[index] = value;
            }
        }
        return Ok(());
    }
    let object = parent
        .as_object_mut()
        .ok_or_else(|| anyhow::anyhow!("Config path parent is not an object"))?;
    match kind {
        "set" => {
            let value = value.ok_or_else(|| anyhow::anyhow!("settings set requires value"))?;
            object.insert(leaf.clone(), value);
        }
        "unset" => {
            object.remove(leaf);
        }
        other => anyhow::bail!("unsupported settings path op {other}"),
    }
    Ok(())
}

fn validate_volatile_paths(
    value: &Map<String, Value>,
    volatile: &[String],
    explicit_paths: &[Vec<String>],
) -> anyhow::Result<()> {
    for path in explicit_paths {
        if path.is_empty() {
            continue;
        }
        let dotted = path.join(".");
        if !path_allowed(&dotted, volatile) {
            anyhow::bail!("Config field \"{dotted}\" is not volatile");
        }
    }
    validate_value_paths(&Value::Object(value.clone()), volatile, "")
}

fn path_allowed(path: &str, volatile: &[String]) -> bool {
    volatile.iter().any(|allowed| {
        path == *allowed
            || path.starts_with(&format!("{allowed}."))
            || allowed.starts_with(&format!("{path}."))
    })
}

fn validate_value_paths(value: &Value, volatile: &[String], prefix: &str) -> anyhow::Result<()> {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                if !path_allowed(&path, volatile) {
                    anyhow::bail!("Config field \"{path}\" is not volatile");
                }
                validate_value_paths(child, volatile, &path)?;
            }
        }
        Value::Array(values) => {
            for (index, child) in values.iter().enumerate() {
                let path = format!("{prefix}.{index}");
                if !path_allowed(&path, volatile) {
                    anyhow::bail!("Config field \"{path}\" is not volatile");
                }
                validate_value_paths(child, volatile, &path)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn redact_secrets(
    value: &Value,
    schema: &Value,
    path: &mut Vec<String>,
    secrets: &mut Vec<SettingsSecretView>,
) -> Option<Value> {
    if schema
        .get("meta")
        .and_then(|meta| meta.get("role"))
        .and_then(Value::as_str)
        == Some("secret")
    {
        secrets.push(SettingsSecretView {
            path: path.clone(),
            set: !value.is_null(),
        });
        return None;
    }
    match schema.get("type").and_then(Value::as_str) {
        Some("object") => {
            let properties = schema.get("dict").and_then(Value::as_object);
            let source = value.as_object();
            let mut rebuilt = Map::new();
            if let Some(source) = source {
                for (key, entry) in source {
                    if properties.is_some_and(|properties| properties.contains_key(key)) {
                        continue;
                    }
                    rebuilt.insert(key.clone(), entry.clone());
                }
            }
            if let Some(properties) = properties {
                for (key, child) in properties {
                    path.push(key.clone());
                    let stripped = redact_secrets(
                        source
                            .and_then(|source| source.get(key))
                            .unwrap_or(&Value::Null),
                        child,
                        path,
                        secrets,
                    );
                    path.pop();
                    if let Some(stripped) = stripped {
                        rebuilt.insert(key.clone(), stripped);
                    }
                }
            }
            Some(Value::Object(rebuilt))
        }
        Some("dict") => {
            let Some(source) = value.as_object() else {
                return Some(value.clone());
            };
            let inner = schema.get("inner").unwrap_or(&Value::Null);
            let mut rebuilt = Map::new();
            for (key, entry) in source {
                path.push(key.clone());
                let stripped = redact_secrets(entry, inner, path, secrets);
                path.pop();
                if let Some(stripped) = stripped {
                    rebuilt.insert(key.clone(), stripped);
                }
            }
            Some(Value::Object(rebuilt))
        }
        Some("array") => {
            let Some(source) = value.as_array() else {
                return Some(value.clone());
            };
            let inner = schema.get("inner").unwrap_or(&Value::Null);
            Some(Value::Array(
                source
                    .iter()
                    .enumerate()
                    .filter_map(|(index, entry)| {
                        path.push(index.to_string());
                        let stripped = redact_secrets(entry, inner, path, secrets);
                        path.pop();
                        stripped
                    })
                    .collect(),
            ))
        }
        Some("union") | Some("intersect") => {
            let mut current = Some(value.clone());
            if let Some(children) = schema.get("list").and_then(Value::as_array) {
                for child in children {
                    current =
                        current.and_then(|value| redact_secrets(&value, child, path, secrets));
                }
            }
            current
        }
        Some("transform") => schema
            .get("inner")
            .and_then(|inner| redact_secrets(value, inner, path, secrets)),
        _ => Some(value.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_boot::{ConfigEditorService, ConfigLiveApply};

    fn schema() -> Value {
        json!({
            "type": "object",
            "dict": {
                "apiKey": { "type": "string", "meta": { "role": "secret" } },
                "nested": {
                    "type": "object",
                    "dict": {
                        "count": { "type": "number", "meta": { "default": 1 } },
                        "label": { "type": "string", "meta": { "default": "base" } },
                        "keep": { "type": "string" }
                    }
                },
                "ordinary": { "type": "string" }
            }
        })
    }

    struct TestLiveApply(Mutex<Value>);

    impl ConfigLiveApply for TestLiveApply {
        fn apply(&self, config: &Value) -> anyhow::Result<()> {
            *self.0.lock() = config.clone();
            Ok(())
        }
    }

    fn fixture() -> (
        Arc<ConfigEditorService>,
        Arc<SettingsForms>,
        tempfile::TempDir,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let editor = Arc::new(ConfigEditorService::new(
            dir.path().join("cordis.patch.yml"),
        ));
        editor.record_entry(
            "fixture".into(),
            Some("@fixture/plugin".into()),
            json!({
                "apiKey": "secret-value",
                "nested": { "count": 1, "label": "base", "keep": "kept" },
                "ordinary": "fixed"
            }),
            Some(schema()),
            &["apiKey", "nested.count", "nested.label"],
        );
        editor.register_live_apply("fixture", Arc::new(TestLiveApply(Mutex::new(json!({})))));
        let forms = SettingsForms::new(Context::root(), editor.clone());
        (editor, forms, dir)
    }

    #[test]
    fn describe_redacts_secrets_and_uses_upstream_shape() {
        let (_editor, forms, _dir) = fixture();
        let described = forms.describe().unwrap();
        assert!(described.writable);
        assert!(described.has_document);
        assert_eq!(described.namespaces.len(), 1);
        let view = &described.namespaces[0];
        assert_eq!(view.ns, "fixture");
        assert_eq!(view.applies, "live");
        assert_eq!(view.revision, 1);
        assert!(view.value.get("apiKey").is_none());
        assert_eq!(view.secrets[0].path, vec!["apiKey"]);
        assert!(view.secrets[0].set);
        let wire = serde_json::to_value(&described).unwrap();
        assert!(wire.get("revision").is_none());
    }

    #[test]
    fn writes_merge_replace_mutate_root_and_check_conflicts() {
        let (editor, forms, _dir) = fixture();
        let initial = forms.describe().unwrap().namespaces.remove(0);
        let updated = forms
            .update(
                "fixture",
                json!({ "nested": { "count": 2 } })
                    .as_object()
                    .unwrap()
                    .clone(),
                Some(initial.revision),
            )
            .unwrap();
        assert_eq!(updated.value["nested"]["count"], 2);
        assert_eq!(updated.value["nested"]["keep"], "kept");
        assert_eq!(updated.value["ordinary"], "fixed");
        assert_eq!(
            editor.user_config("fixture", Some("@fixture/plugin"))["nested"]["count"],
            2
        );

        let replaced = forms
            .replace(
                "fixture",
                json!({ "nested": { "label": "reset" } })
                    .as_object()
                    .unwrap()
                    .clone(),
                Some(updated.revision),
            )
            .unwrap();
        assert_eq!(replaced.value["nested"]["count"], 1);
        assert_eq!(replaced.value["nested"]["label"], "reset");

        let mutated = forms
            .mutate(
                "fixture",
                vec![SettingsPathOpView::Unset {
                    path: vec!["nested".into(), "count".into()],
                }],
                Some(replaced.revision),
            )
            .unwrap();
        assert_eq!(mutated.value["nested"]["count"], 1);

        let root = forms
            .mutate(
                "fixture",
                vec![SettingsPathOpView::Set {
                    path: Vec::new(),
                    value: json!({ "nested": { "count": 9, "label": "root" } }),
                }],
                Some(mutated.revision),
            )
            .unwrap();
        assert_eq!(root.value["nested"]["count"], 9);
        assert_eq!(root.value["ordinary"], "fixed");

        let error = forms
            .update(
                "fixture",
                json!({ "nested": { "count": 10 } })
                    .as_object()
                    .unwrap()
                    .clone(),
                Some(root.revision - 1),
            )
            .unwrap_err();
        assert!(error.downcast_ref::<SettingsConflictError>().is_some());
    }
}
