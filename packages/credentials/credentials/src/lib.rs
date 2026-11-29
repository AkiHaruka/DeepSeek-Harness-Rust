//! Layered credential resolution (`$DSH_HOME/.credentials.yaml` > env > `.env`)
//! and `${credential:VAR}` template expansion aligned with `@deepseek-ai/dsh-credentials`.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_util::atomic_write::{DEFAULT_LOCK_WAIT_MS, atomic_write_bytes, with_file_lock};
use dsh_util::resolve_dsh_home;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

mod yaml_patch;

/// The only document layout the JS harness (`@deepseek-ai/dsh-credentials-local`)
/// accepts. It rejects any root without `version` — even one already shaped as
/// `refs`/`records` — as the pre-release flat layout and fails harness boot, so
/// every write here must stamp it. Field order matters: `version` serializes first.
const DOCUMENT_VERSION: u32 = 1;

fn document_version() -> u32 {
    DOCUMENT_VERSION
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CredentialsFile {
    #[serde(default = "document_version")]
    version: u32,
    #[serde(default)]
    refs: BTreeMap<String, String>,
    #[serde(default)]
    records: BTreeMap<String, Value>,
    #[serde(flatten)]
    ignored: BTreeMap<String, Value>,
}

impl Default for CredentialsFile {
    fn default() -> Self {
        Self {
            version: DOCUMENT_VERSION,
            refs: BTreeMap::new(),
            records: BTreeMap::new(),
            ignored: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialResolution {
    pub value: String,
    pub source: String,
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CredentialRefInfo {
    pub name: String,
    pub configured: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}

/// Layered credential provider (`ctx.credentials`).
pub struct CredentialsService {
    file_path: PathBuf,
    dsh_home: PathBuf,
    lock: Mutex<()>,
}

impl CredentialsService {
    pub fn new(ctx: &Context, file_path: Option<PathBuf>, dsh_home: Option<PathBuf>) -> Arc<Self> {
        let home = resolve_dsh_home(dsh_home.as_deref());
        let path = file_path.unwrap_or_else(|| home.join(".credentials.yaml"));
        let svc = Arc::new(Self {
            file_path: path,
            dsh_home: home,
            lock: Mutex::new(()),
        });
        ctx.provide_named("credentials", Arc::clone(&svc));
        svc
    }

    fn read_file(&self) -> CredentialsFile {
        let Ok(raw) = std::fs::read_to_string(&self.file_path) else {
            return CredentialsFile::default();
        };
        serde_yaml_ng::from_str(&raw).unwrap_or_default()
    }

    /// The document exactly as it sits on disk, admitted by the same strict
    /// parser the shared harness uses. `None` means the file is absent.
    fn read_document_text(&self) -> anyhow::Result<Option<String>> {
        match std::fs::read_to_string(&self.file_path) {
            Ok(raw) => {
                serde_yaml_ng::from_str::<CredentialsFile>(&raw)
                    .map_err(|_| anyhow::anyhow!("credentials document is not valid YAML"))?;
                Ok(Some(raw))
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    fn with_document_lock<T>(
        &self,
        wait_ms: u64,
        operation: impl FnOnce() -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        let _guard = self.lock.lock();
        with_file_lock(&self.file_path, wait_ms, || {
            operation().map_err(std::io::Error::other)
        })
        .map_err(anyhow::Error::from)
    }

    /// Persist patched source bytes after admitting them with the shared parser.
    /// A patch that would make the document unreadable never reaches disk.
    fn write_document_text(&self, text: &str) -> anyhow::Result<()> {
        serde_yaml_ng::from_str::<CredentialsFile>(text)
            .map_err(|_| anyhow::anyhow!("credentials document patch is not valid YAML"))?;
        atomic_write_bytes(&self.file_path, text.as_bytes())?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ =
                std::fs::set_permissions(&self.file_path, std::fs::Permissions::from_mode(0o600));
        }
        Ok(())
    }

    /// Resolve a credential reference in precedence order:
    /// `.credentials.yaml` > process env > `<cwd>/.env` > `$DSH_HOME/.env`.
    pub fn resolve(&self, ref_name: &str) -> Option<CredentialResolution> {
        let _guard = self.lock.lock();
        let doc = self.read_file();
        if let Some(v) = doc.refs.get(ref_name).filter(|s| !s.trim().is_empty()) {
            return Some(CredentialResolution {
                value: v.clone(),
                source: "file".to_string(),
            });
        }
        if let Ok(v) = std::env::var(ref_name)
            && !v.trim().is_empty()
        {
            return Some(CredentialResolution {
                value: v,
                source: "env".to_string(),
            });
        }
        if let Ok(cwd) = std::env::current_dir()
            && let Some(v) = lookup_dotenv(&cwd.join(".env"), ref_name)
        {
            return Some(CredentialResolution {
                value: v,
                source: "project-env".to_string(),
            });
        }
        if let Some(v) = lookup_dotenv(&self.dsh_home.join(".env"), ref_name) {
            return Some(CredentialResolution {
                value: v,
                source: "user-env".to_string(),
            });
        }
        None
    }

    pub fn describe(&self, ref_name: &str) -> CredentialRefInfo {
        match self.resolve(ref_name) {
            Some(r) => CredentialRefInfo {
                name: ref_name.to_string(),
                configured: true,
                source: Some(r.source),
            },
            None => CredentialRefInfo {
                name: ref_name.to_string(),
                configured: false,
                source: None,
            },
        }
    }

    pub fn set_ref(&self, ref_name: &str, value: &str) -> anyhow::Result<()> {
        validate_ref_name(ref_name)?;
        if value.trim().is_empty() {
            anyhow::bail!("credential value cannot be empty");
        }
        self.with_document_lock(DEFAULT_LOCK_WAIT_MS, || {
            let text = self.read_document_text()?;
            let out = yaml_patch::render_ref(text.as_deref(), ref_name, Some(value))?;
            self.write_document_text(&out)
        })
    }

    pub fn unset_ref(&self, ref_name: &str) -> anyhow::Result<bool> {
        validate_ref_name(ref_name)?;
        self.with_document_lock(DEFAULT_LOCK_WAIT_MS, || {
            let text = self.read_document_text()?;
            let existed = text
                .as_deref()
                .and_then(|text| serde_yaml_ng::from_str::<CredentialsFile>(text).ok())
                .is_some_and(|doc| doc.refs.contains_key(ref_name));
            if !existed {
                return Ok(false);
            }
            let out = yaml_patch::render_ref(text.as_deref(), ref_name, None)?;
            self.write_document_text(&out)?;
            Ok(true)
        })
    }

    pub fn list_records(&self) -> Vec<Value> {
        let _guard = self.lock.lock();
        let doc = self.read_file();
        doc.records
            .keys()
            .map(|k| json!({ "key": k, "configured": true }))
            .collect()
    }

    pub fn read_record(&self, key: &str) -> Option<Value> {
        let _guard = self.lock.lock();
        self.read_file().records.get(key).cloned()
    }

    pub fn write_record(&self, key: &str, value: Value) -> anyhow::Result<()> {
        validate_record_key(key)?;
        validate_record_value(key, &value)?;
        self.with_document_lock(30_000, || {
            let text = self.read_document_text()?;
            let out = yaml_patch::render_record(text.as_deref(), key, Some(&value))?;
            self.write_document_text(&out)
        })
    }

    /// Drop a record outright. Clearing a record must not leave `null` behind:
    /// the harness reads `records` strictly and rejects a non-mapping value.
    pub fn remove_record(&self, key: &str) -> anyhow::Result<bool> {
        validate_record_key(key)?;
        self.with_document_lock(30_000, || {
            let text = self.read_document_text()?;
            let existed = text
                .as_deref()
                .and_then(|text| serde_yaml_ng::from_str::<CredentialsFile>(text).ok())
                .is_some_and(|doc| doc.records.contains_key(key));
            if !existed {
                return Ok(false);
            }
            let out = yaml_patch::render_record(text.as_deref(), key, None)?;
            self.write_document_text(&out)?;
            Ok(true)
        })
    }

    /// Expand `${credential:VAR_NAME}` placeholders in a string.
    pub fn expand_templates(&self, input: &str) -> anyhow::Result<String> {
        let mut out = String::with_capacity(input.len());
        let mut rest = input;
        while let Some(start) = rest.find("${credential:") {
            out.push_str(&rest[..start]);
            let after_prefix = &rest[start + "${credential:".len()..];
            let Some(end) = after_prefix.find('}') else {
                anyhow::bail!("unterminated credential template in {input:?}");
            };
            let ref_name = after_prefix[..end].trim();
            validate_ref_name(ref_name)?;
            let resolved = self
                .resolve(ref_name)
                .ok_or_else(|| anyhow::anyhow!("missing credential {ref_name:?}"))?;
            out.push_str(&resolved.value);
            rest = &after_prefix[end + 1..];
        }
        out.push_str(rest);
        Ok(out)
    }

    pub fn expand_env_map(
        &self,
        env: &HashMap<String, String>,
    ) -> anyhow::Result<HashMap<String, String>> {
        let mut out = HashMap::with_capacity(env.len());
        for (k, v) in env {
            out.insert(k.clone(), self.expand_templates(v)?);
        }
        Ok(out)
    }
}

fn validate_record_key(key: &str) -> anyhow::Result<()> {
    let mut segments = key.split('/');
    let scope = segments.next().unwrap_or_default();
    let id = segments.next().unwrap_or_default();
    let valid_segment = |segment: &str| {
        let mut chars = segment.chars();
        matches!(chars.next(), Some(first) if first.is_ascii_lowercase())
            && chars.all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-')
    };
    if segments.next().is_some() || !valid_segment(scope) || !valid_segment(id) {
        anyhow::bail!("credential key {key:?} must be \"<scope>/<id>\"");
    }
    Ok(())
}

fn validate_record_value(key: &str, value: &Value) -> anyhow::Result<()> {
    let Some(fields) = value.as_object() else {
        anyhow::bail!("credential record {key:?} must be a mapping");
    };
    let kind = fields
        .get("kind")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow::anyhow!("credential record {key:?} has no kind"))?;
    match kind {
        "api-key" => {
            for field in fields.keys() {
                if !matches!(field.as_str(), "kind" | "key" | "env") {
                    anyhow::bail!("credential record {key:?} has unknown field {field:?}");
                }
            }
            if let Some(key_value) = fields.get("key")
                && !key_value.as_str().is_some_and(|value| !value.is_empty())
            {
                anyhow::bail!("credential record {key:?} has a non-string or empty key");
            }
            if let Some(env) = fields.get("env") {
                let Some(env) = env.as_object() else {
                    anyhow::bail!("credential record {key:?} env must be a mapping");
                };
                for (name, value) in env {
                    validate_ref_name(name)?;
                    if !value.as_str().is_some_and(|value| !value.is_empty()) {
                        anyhow::bail!(
                            "credential record {key:?} env {name:?} must be a non-empty string"
                        );
                    }
                }
            }
        }
        "grant" => {
            for field in fields.keys() {
                if !matches!(field.as_str(), "kind" | "payload") {
                    anyhow::bail!("credential record {key:?} has unknown field {field:?}");
                }
            }
            if !fields.contains_key("payload") {
                anyhow::bail!("credential record {key:?} has no payload");
            }
        }
        other => anyhow::bail!("credential record {key:?} has unknown kind {other:?}"),
    }
    Ok(())
}

fn validate_ref_name(name: &str) -> anyhow::Result<()> {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        anyhow::bail!("credential ref name cannot be empty");
    };
    if !(first.is_ascii_alphabetic() || first == '_')
        || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        anyhow::bail!("invalid credential ref name {name:?}");
    }
    Ok(())
}

fn lookup_dotenv(path: &Path, key: &str) -> Option<String> {
    let content = std::fs::read_to_string(path).ok()?;
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if let Some((k, v)) = trimmed.split_once('=')
            && k.trim() == key
        {
            let val = v.trim().trim_matches('"').trim_matches('\'');
            if !val.is_empty() {
                return Some(val.to_string());
            }
        }
    }
    None
}

pub struct CredentialsPlugin;
impl Plugin for CredentialsPlugin {
    fn name(&self) -> &'static str {
        "credentials"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            if ctx.get_named("credentials").is_none() {
                CredentialsService::new(ctx, None, None);
            }
            Ok(())
        })
    }
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CredentialsLocalConfig {
    path: Option<String>,
    dsh_home: Option<String>,
}

pub struct CredentialsLocalPlugin;
impl Plugin for CredentialsLocalPlugin {
    fn name(&self) -> &'static str {
        "credentials-local"
    }
    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: CredentialsLocalConfig = if config.is_null() {
                CredentialsLocalConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            CredentialsService::new(
                ctx,
                cfg.path.map(PathBuf::from),
                cfg.dsh_home.map(PathBuf::from),
            );
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_overrides_env_and_expands_templates() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let creds = CredentialsService::new(
            &ctx,
            Some(dir.path().join(".credentials.yaml")),
            Some(dir.path().to_path_buf()),
        );
        std::fs::write(dir.path().join(".env"), "TEST_KEY_XYZ=from-dotenv\n").unwrap();
        assert_eq!(creds.resolve("TEST_KEY_XYZ").unwrap().value, "from-dotenv");
        assert_eq!(creds.resolve("TEST_KEY_XYZ").unwrap().source, "user-env");

        creds.set_ref("TEST_KEY_XYZ", "from-yaml").unwrap();
        let res = creds.resolve("TEST_KEY_XYZ").unwrap();
        assert_eq!(res.value, "from-yaml");
        assert_eq!(res.source, "file");

        let expanded = creds
            .expand_templates("Bearer ${credential:TEST_KEY_XYZ}")
            .unwrap();
        assert_eq!(expanded, "Bearer from-yaml");

        let info = creds.describe("TEST_KEY_XYZ");
        assert!(info.configured);
        let serialized = serde_json::to_string(&info).unwrap();
        assert!(!serialized.contains("from-yaml"));
    }

    #[test]
    fn write_stamps_the_document_version() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let path = dir.path().join(".credentials.yaml");
        // A document written by an older build carries no `version`; the harness
        // refuses to boot on that shape, so the next write must stamp it.
        std::fs::write(&path, "refs:\n  LEGACY_KEY: keep-me\n").unwrap();
        let creds =
            CredentialsService::new(&ctx, Some(path.clone()), Some(dir.path().to_path_buf()));
        creds.set_ref("SECOND_KEY", "value").unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(
            text.starts_with("version: 1\n"),
            "document must serialize `version: 1` first, got:\n{text}"
        );
        assert!(
            text.contains("LEGACY_KEY: keep-me"),
            "an unrelated ref was dropped:\n{text}"
        );
    }

    #[test]
    fn record_writes_enforce_the_shared_document_contract() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let path = dir.path().join(".credentials.yaml");
        let creds =
            CredentialsService::new(&ctx, Some(path.clone()), Some(dir.path().to_path_buf()));

        for key in [
            "deepseek-account-platform:default",
            "missing-slash",
            "Upper/scope",
            "scope/id/extra",
        ] {
            assert!(
                creds
                    .write_record(key, json!({ "kind": "grant", "payload": {} }))
                    .is_err()
            );
        }
        for value in [
            json!(null),
            json!({ "id": "legacy-bare-payload" }),
            json!({ "kind": "unknown" }),
            json!({ "kind": "grant" }),
            json!({ "kind": "grant", "payload": {}, "extra": true }),
            json!({ "kind": "api-key", "key": "" }),
            json!({ "kind": "api-key", "env": { "BAD-NAME": "value" } }),
        ] {
            assert!(creds.write_record("scope/id", value).is_err());
        }
        assert!(
            !path.exists(),
            "rejected writes must not create or modify the document"
        );

        creds
            .write_record(
                "scope/grant",
                json!({ "kind": "grant", "payload": { "id": "g" } }),
            )
            .unwrap();
        creds
            .write_record(
                "scope/api-key",
                json!({ "kind": "api-key", "key": "secret", "env": { "VALID_NAME": "value" } }),
            )
            .unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.starts_with("version: 1\n"));
        assert!(text.contains("scope/grant:"));
        assert!(text.contains("kind: grant"));
        assert!(text.contains("payload:"));
    }

    #[test]
    fn remove_record_deletes_the_entry_instead_of_writing_null() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let path = dir.path().join(".credentials.yaml");
        let creds =
            CredentialsService::new(&ctx, Some(path.clone()), Some(dir.path().to_path_buf()));
        creds
            .write_record(
                "scope/id",
                json!({ "kind": "grant", "payload": { "id": "x" } }),
            )
            .unwrap();
        assert!(creds.remove_record("scope/id").unwrap());
        assert!(!creds.remove_record("scope/id").unwrap());
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(!text.contains("scope/id"));
        assert!(!text.contains("null"));
        let doc: CredentialsFile = serde_yaml_ng::from_str(&text).unwrap();
        assert!(doc.records.is_empty());
    }

    #[test]
    fn writes_preserve_unknown_top_level_keys() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let path = dir.path().join(".credentials.yaml");
        std::fs::write(
            &path,
            "version: 1\nrefs:\n  EXISTING: keep\nforeignTool:\n  enabled: true\n",
        )
        .unwrap();
        let creds =
            CredentialsService::new(&ctx, Some(path.clone()), Some(dir.path().to_path_buf()));
        creds.set_ref("ADDED", "value").unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("foreignTool:"));
        assert!(text.contains("enabled: true"));
        assert!(text.contains("EXISTING: keep"));
    }

    #[test]
    fn service_writes_preserve_comments_and_external_edits_take_effect() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let path = dir.path().join(".credentials.yaml");
        let original = "version: 1\n# managed by hand\nrefs:\n  # keep this note\n  EXISTING: old\n\nrecords:\n  scope/one:\n    kind: grant\n    payload:\n      v: 1\n";
        std::fs::write(&path, original).unwrap();
        let creds =
            CredentialsService::new(&ctx, Some(path.clone()), Some(dir.path().to_path_buf()));
        creds.set_ref("ADDED", "value").unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("# managed by hand"));
        assert!(text.contains("# keep this note"));
        assert!(text.contains("EXISTING: old"));
        assert!(text.contains("ADDED: value"));
        assert!(text.contains("scope/one:"));

        // The reader has no cached snapshot: an external edit is visible at once.
        std::fs::write(&path, "version: 1\nrefs:\n  EXTERNAL: outside\n").unwrap();
        assert_eq!(
            creds.resolve("EXTERNAL").map(|resolved| resolved.value),
            Some("outside".to_string())
        );
        assert!(creds.resolve("EXISTING").is_none());
    }

    #[test]
    fn malformed_shared_document_is_never_overwritten_with_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = Context::root();
        let path = dir.path().join(".credentials.yaml");
        let original = "version: 1\nrefs: [unterminated\n";
        std::fs::write(&path, original).unwrap();
        let creds =
            CredentialsService::new(&ctx, Some(path.clone()), Some(dir.path().to_path_buf()));
        assert!(creds.set_ref("VALID_KEY", "value").is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
    }
}
