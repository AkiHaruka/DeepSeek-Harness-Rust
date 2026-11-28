//! Backend-facing storage hub (`StorageHub`, `StorageBackend`, `KvFacet`, `KvUnit`)
//! aligned with `@deepseek-ai/dsh-storage`.

use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context};
use dsh_util::atomic_write::atomic_write_bytes;
use dsh_util::dsh_home_path;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

/// Derive the Cordis lifecycle service key for a named storage backend plugin.
pub fn storage_backend_service_key(name: &str) -> String {
    format!("storage.backend.{name}")
}

/// Validate a KV unit or table identifier (`^[a-z][a-z0-9_]*$`).
pub fn validate_unit_name(name: &str, label: &str) -> Result<(), StorageError> {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return Err(StorageError::new(
            StorageErrorCode::UnsafeKey,
            format!("{label} name must not be empty"),
        ));
    };
    if !first.is_ascii_lowercase()
        || !chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
    {
        return Err(StorageError::new(
            StorageErrorCode::UnsafeKey,
            format!("{label} name {name:?} must match ^[a-z][a-z0-9_]*$"),
        ));
    }
    Ok(())
}

/// Validate a record key for `per-record` layout (`^[a-zA-Z0-9_-]+$`).
pub fn validate_per_record_key(key: &str) -> Result<(), StorageError> {
    if key.is_empty()
        || !key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return Err(StorageError::new(
            StorageErrorCode::UnsafeKey,
            format!("per-record key {key:?} must match ^[a-zA-Z0-9_-]+$"),
        ));
    }
    Ok(())
}

/// Structured error codes aligned with `@deepseek-ai/dsh-storage`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageErrorCode {
    Closed,
    DuplicateBackend,
    BackendNotFound,
    FacetUnsupported,
    DuplicateMount,
    FormNotMounted,
    UnitAlreadyOpen,
    VersionMismatch,
    MalformedMedium,
    UnsafeKey,
    UnknownState,
    InvalidRecord,
    MissingKey,
    AlreadyOpen,
    Io,
}

#[derive(Debug, Error, Clone)]
#[error("{message}")]
pub struct StorageError {
    pub code: StorageErrorCode,
    pub message: String,
}

impl StorageError {
    pub fn new(code: StorageErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl From<anyhow::Error> for StorageError {
    fn from(err: anyhow::Error) -> Self {
        Self::new(StorageErrorCode::Io, err.to_string())
    }
}

impl From<std::io::Error> for StorageError {
    fn from(err: std::io::Error) -> Self {
        Self::new(StorageErrorCode::Io, err.to_string())
    }
}

impl From<serde_json::Error> for StorageError {
    fn from(err: serde_json::Error) -> Self {
        Self::new(StorageErrorCode::MalformedMedium, err.to_string())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum KvLayout {
    #[default]
    Single,
    PerRecord,
}

/// Static identity and shape of one KV unit, projected from a domain spec.
#[derive(Debug, Clone)]
pub struct KvUnitDescriptor {
    pub name: String,
    pub version: u32,
    pub tables: Vec<String>,
    pub has_global: bool,
    pub layout: KvLayout,
    pub compatible_versions: Vec<u32>,
}

impl KvUnitDescriptor {
    pub fn accepts_version(&self, stored: u32) -> bool {
        stored == self.version || self.compatible_versions.contains(&stored)
    }

    pub fn validate(&self) -> Result<(), StorageError> {
        validate_unit_name(&self.name, "unit")?;
        let mut seen = HashSet::new();
        for t in &self.tables {
            validate_unit_name(t, "table")?;
            if !seen.insert(t.as_str()) {
                return Err(StorageError::new(
                    StorageErrorCode::UnsafeKey,
                    format!("duplicate table {t:?} in unit {:?}", self.name),
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default)]
pub struct KvSnapshot {
    pub tables: HashMap<String, HashMap<String, Value>>,
    pub global: Value,
}

/// One opened KV unit over a backend medium.
pub trait KvUnit: Send + Sync {
    fn descriptor(&self) -> &KvUnitDescriptor;

    fn load_all(&self) -> BoxFuture<'_, Result<KvSnapshot, StorageError>>;

    fn put(&self, table: &str, key: &str, value: &Value) -> BoxFuture<'_, Result<(), StorageError>>;

    fn delete(&self, table: &str, key: &str) -> BoxFuture<'_, Result<(), StorageError>>;

    fn delete_batch(&self, table: &str, keys: &[String]) -> BoxFuture<'_, Result<(), StorageError>>;

    fn set_global(&self, value: &Value) -> BoxFuture<'_, Result<(), StorageError>>;

    /// Quarantine an invalid stored record (`backup-and-skip`) if supported, returning optional backup path.
    fn quarantine_record(
        &self,
        _table: &str,
        _key: &str,
        _reason: &str,
    ) -> BoxFuture<'_, Result<Option<PathBuf>, StorageError>> {
        Box::pin(async { Ok(None) })
    }

    fn close(&self) -> BoxFuture<'_, Result<(), StorageError>>;
}

pub trait KvFacet: Send + Sync {
    fn open(&self, descriptor: KvUnitDescriptor)
        -> BoxFuture<'_, Result<Arc<dyn KvUnit>, StorageError>>;
}

pub trait StorageBackend: Send + Sync {
    fn name(&self) -> &str;

    fn kv(&self) -> Option<Arc<dyn KvFacet>> {
        None
    }

    fn close(&self) -> BoxFuture<'_, Result<(), StorageError>> {
        Box::pin(async { Ok(()) })
    }
}

/// Hub service (`ctx.storageHub`) managing registered backends and mounted data-form facilities.
pub struct StorageHub {
    backends: RwLock<HashMap<String, Arc<dyn StorageBackend>>>,
    forms: RwLock<HashMap<String, Arc<dyn Any + Send + Sync>>>,
}

impl StorageHub {
    pub fn new(ctx: &Context) -> Arc<Self> {
        let hub = Arc::new(Self {
            backends: RwLock::new(HashMap::new()),
            forms: RwLock::new(HashMap::new()),
        });
        ctx.provide_named("storageHub", Arc::clone(&hub));
        hub
    }

    pub fn register_backend(
        &self,
        backend: Arc<dyn StorageBackend>,
    ) -> Result<(), StorageError> {
        let name = backend.name().to_string();
        let mut map = self.backends.write();
        if map.contains_key(&name) {
            return Err(StorageError::new(
                StorageErrorCode::DuplicateBackend,
                format!("storage backend {name:?} is already registered"),
            ));
        }
        map.insert(name, backend);
        Ok(())
    }

    pub fn unregister_backend(&self, name: &str, expected: &Arc<dyn StorageBackend>) {
        let mut map = self.backends.write();
        if let Some(cur) = map.get(name)
            && Arc::ptr_eq(cur, expected)
        {
            map.remove(name);
        }
    }

    pub fn get_backend(&self, name: &str) -> Result<Arc<dyn StorageBackend>, StorageError> {
        self.backends.read().get(name).cloned().ok_or_else(|| {
            StorageError::new(
                StorageErrorCode::BackendNotFound,
                format!("storage backend {name:?} is not registered"),
            )
        })
    }

    pub fn mount_form<T: Any + Send + Sync>(
        &self,
        form: &str,
        facility: Arc<T>,
    ) -> Result<(), StorageError> {
        let mut map = self.forms.write();
        if map.contains_key(form) {
            return Err(StorageError::new(
                StorageErrorCode::DuplicateMount,
                format!("storage form {form:?} is already mounted"),
            ));
        }
        map.insert(form.to_string(), facility);
        Ok(())
    }

    pub fn unmount_form(&self, form: &str) {
        self.forms.write().remove(form);
    }

    pub fn form<T: Any + Send + Sync>(&self, form: &str) -> Result<Arc<T>, StorageError> {
        let any_fac = self.forms.read().get(form).cloned().ok_or_else(|| {
            StorageError::new(
                StorageErrorCode::FormNotMounted,
                format!("storage form {form:?} is not mounted"),
            )
        })?;
        any_fac.downcast::<T>().map_err(|_| {
            StorageError::new(
                StorageErrorCode::FormNotMounted,
                format!("storage form {form:?} has mismatched type"),
            )
        })
    }
}

// ── JsonKvBackend ────────────────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SingleUnitFile {
    version: u32,
    tables: HashMap<String, HashMap<String, Value>>,
    global: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PerRecordEnvelope {
    version: u32,
    value: Value,
}

/// JSON filesystem KV backend (`name = "json"`), supporting both `single` and `per-record` layouts.
pub struct JsonKvBackend {
    root: PathBuf,
    open_units: Mutex<HashSet<String>>,
    closed: parking_lot::RwLock<bool>,
}

impl JsonKvBackend {
    pub fn new(root: Option<PathBuf>) -> Arc<Self> {
        Arc::new(Self {
            root: root.unwrap_or_else(|| dsh_home_path(&["storages", "kv"])),
            open_units: Mutex::new(HashSet::new()),
            closed: RwLock::new(false),
        })
    }

    fn unit_single_path(&self, unit: &str) -> PathBuf {
        self.root.join(format!("{unit}.json"))
    }

    fn unit_dir(&self, unit: &str) -> PathBuf {
        self.root.join(unit)
    }
}

struct JsonKvUnit {
    backend: Arc<JsonKvBackend>,
    descriptor: KvUnitDescriptor,
    state: Mutex<SingleUnitFile>,
    closed: RwLock<bool>,
}

impl JsonKvUnit {
    fn ensure_open(&self) -> Result<(), StorageError> {
        if *self.closed.read() || *self.backend.closed.read() {
            return Err(StorageError::new(
                StorageErrorCode::Closed,
                format!("unit {:?} is closed", self.descriptor.name),
            ));
        }
        Ok(())
    }

    fn ensure_table(&self, table: &str) -> Result<(), StorageError> {
        if !self.descriptor.tables.iter().any(|t| t == table) {
            return Err(StorageError::new(
                StorageErrorCode::UnsafeKey,
                format!(
                    "unit {:?} declares no table {table:?}",
                    self.descriptor.name
                ),
            ));
        }
        Ok(())
    }

    fn flush_single(&self, st: &SingleUnitFile) -> Result<(), StorageError> {
        let path = self.backend.unit_single_path(&self.descriptor.name);
        let bytes = serde_json::to_vec_pretty(st)?;
        atomic_write_bytes(&path, &bytes)?;
        Ok(())
    }

    fn per_record_path(&self, table: &str, key: &str) -> PathBuf {
        self.backend
            .unit_dir(&self.descriptor.name)
            .join(table)
            .join(format!("{key}.json"))
    }

    fn per_global_path(&self) -> PathBuf {
        self.backend
            .unit_dir(&self.descriptor.name)
            .join("_global.json")
    }
}

impl KvUnit for JsonKvUnit {
    fn descriptor(&self) -> &KvUnitDescriptor {
        &self.descriptor
    }

    fn load_all(&self) -> BoxFuture<'_, Result<KvSnapshot, StorageError>> {
        Box::pin(async move {
            self.ensure_open()?;
            let st = self.state.lock();
            Ok(KvSnapshot {
                tables: st.tables.clone(),
                global: if self.descriptor.has_global {
                    st.global.clone()
                } else {
                    Value::Null
                },
            })
        })
    }

    fn put(&self, table: &str, key: &str, value: &Value) -> BoxFuture<'_, Result<(), StorageError>> {
        let table = table.to_string();
        let key = key.to_string();
        let value = value.clone();
        Box::pin(async move {
            self.ensure_open()?;
            self.ensure_table(&table)?;
            if self.descriptor.layout == KvLayout::PerRecord {
                validate_per_record_key(&key)?;
                let path = self.per_record_path(&table, &key);
                let env = PerRecordEnvelope {
                    version: self.descriptor.version,
                    value: value.clone(),
                };
                atomic_write_bytes(&path, &serde_json::to_vec_pretty(&env)?)?;
            }
            let mut st = self.state.lock();
            st.version = self.descriptor.version;
            st.tables.entry(table).or_default().insert(key, value);
            if self.descriptor.layout == KvLayout::Single {
                self.flush_single(&st)?;
            }
            Ok(())
        })
    }

    fn delete(&self, table: &str, key: &str) -> BoxFuture<'_, Result<(), StorageError>> {
        let table = table.to_string();
        let key = key.to_string();
        Box::pin(async move {
            self.ensure_open()?;
            self.ensure_table(&table)?;
            if self.descriptor.layout == KvLayout::PerRecord {
                validate_per_record_key(&key)?;
                let path = self.per_record_path(&table, &key);
                if path.exists() {
                    std::fs::remove_file(&path)?;
                }
            }
            let mut st = self.state.lock();
            st.version = self.descriptor.version;
            if let Some(tbl) = st.tables.get_mut(&table) {
                tbl.remove(&key);
            }
            if self.descriptor.layout == KvLayout::Single {
                self.flush_single(&st)?;
            }
            Ok(())
        })
    }

    fn delete_batch(&self, table: &str, keys: &[String]) -> BoxFuture<'_, Result<(), StorageError>> {
        let table = table.to_string();
        let keys = keys.to_vec();
        Box::pin(async move {
            self.ensure_open()?;
            self.ensure_table(&table)?;
            if self.descriptor.layout == KvLayout::PerRecord {
                for key in &keys {
                    validate_per_record_key(key)?;
                    let path = self.per_record_path(&table, key);
                    if path.exists() {
                        std::fs::remove_file(&path)?;
                    }
                }
            }
            let mut st = self.state.lock();
            st.version = self.descriptor.version;
            if let Some(tbl) = st.tables.get_mut(&table) {
                for k in &keys {
                    tbl.remove(k);
                }
            }
            if self.descriptor.layout == KvLayout::Single {
                self.flush_single(&st)?;
            }
            Ok(())
        })
    }

    fn set_global(&self, value: &Value) -> BoxFuture<'_, Result<(), StorageError>> {
        let value = value.clone();
        Box::pin(async move {
            self.ensure_open()?;
            if !self.descriptor.has_global {
                return Err(StorageError::new(
                    StorageErrorCode::UnsafeKey,
                    format!("unit {:?} has no global slot", self.descriptor.name),
                ));
            }
            if self.descriptor.layout == KvLayout::PerRecord {
                let path = self.per_global_path();
                let env = PerRecordEnvelope {
                    version: self.descriptor.version,
                    value: value.clone(),
                };
                atomic_write_bytes(&path, &serde_json::to_vec_pretty(&env)?)?;
            }
            let mut st = self.state.lock();
            st.version = self.descriptor.version;
            st.global = value;
            if self.descriptor.layout == KvLayout::Single {
                self.flush_single(&st)?;
            }
            Ok(())
        })
    }

    fn quarantine_record(
        &self,
        table: &str,
        key: &str,
        reason: &str,
    ) -> BoxFuture<'_, Result<Option<PathBuf>, StorageError>> {
        let table = table.to_string();
        let key = key.to_string();
        let reason = reason.to_string();
        Box::pin(async move {
            self.ensure_open()?;
            let mut st = self.state.lock();
            let raw = st
                .tables
                .get(&table)
                .and_then(|t| t.get(&key))
                .cloned()
                .unwrap_or(Value::Null);
            let quarantine_dir = self
                .backend
                .root
                .join(".quarantine")
                .join(&self.descriptor.name)
                .join(&table);
            let ts = dsh_util::now_millis();
            let safe_key: String = key
                .chars()
                .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
                .collect();
            let backup_path = quarantine_dir.join(format!("{safe_key}.{ts}.invalid.json"));
            let payload = serde_json::json!({
                "domain": self.descriptor.name,
                "table": table,
                "key": key,
                "reason": reason,
                "quarantinedAt": ts,
                "record": raw,
            });
            atomic_write_bytes(&backup_path, &serde_json::to_vec_pretty(&payload)?)?;
            if let Some(tbl) = st.tables.get_mut(&table) {
                tbl.remove(&key);
            }
            if self.descriptor.layout == KvLayout::PerRecord {
                let p = self.per_record_path(&table, &key);
                if p.exists() {
                    let _ = std::fs::remove_file(&p);
                }
            } else {
                self.flush_single(&st)?;
            }
            Ok(Some(backup_path))
        })
    }

    fn close(&self) -> BoxFuture<'_, Result<(), StorageError>> {
        Box::pin(async move {
            let mut closed = self.closed.write();
            if !*closed {
                *closed = true;
                self.backend.open_units.lock().remove(&self.descriptor.name);
            }
            Ok(())
        })
    }
}

impl KvFacet for JsonKvBackend {
    fn open(
        &self,
        descriptor: KvUnitDescriptor,
    ) -> BoxFuture<'_, Result<Arc<dyn KvUnit>, StorageError>> {
        let me_ptr = self as *const JsonKvBackend;
        let _ = me_ptr;
        // Require caller to hold Arc<JsonKvBackend>; use helper trait wrapper below.
        Box::pin(async move {
            let _ = descriptor;
            Err(StorageError::new(
                StorageErrorCode::FacetUnsupported,
                "JsonKvBackend must be opened via Arc<JsonKvBackend>",
            ))
        })
    }
}

struct JsonKvFacet(Arc<JsonKvBackend>);

impl KvFacet for JsonKvFacet {
    fn open(
        &self,
        descriptor: KvUnitDescriptor,
    ) -> BoxFuture<'_, Result<Arc<dyn KvUnit>, StorageError>> {
        let backend = Arc::clone(&self.0);
        Box::pin(async move {
            if *backend.closed.read() {
                return Err(StorageError::new(
                    StorageErrorCode::Closed,
                    "json storage backend is closed",
                ));
            }
            descriptor.validate()?;
            {
                let mut open = backend.open_units.lock();
                if open.contains(&descriptor.name) {
                    return Err(StorageError::new(
                        StorageErrorCode::UnitAlreadyOpen,
                        format!("unit {:?} is already open", descriptor.name),
                    ));
                }
                open.insert(descriptor.name.clone());
            }

            let init_res = (|| -> Result<SingleUnitFile, StorageError> {
                let mut tables: HashMap<String, HashMap<String, Value>> = descriptor
                    .tables
                    .iter()
                    .map(|t| (t.clone(), HashMap::new()))
                    .collect();
                let mut global = Value::Null;
                let mut stored_version = descriptor.version;

                if descriptor.layout == KvLayout::Single {
                    let path = backend.unit_single_path(&descriptor.name);
                    if path.is_file() {
                        let bytes = std::fs::read(&path)?;
                        let parsed: SingleUnitFile = serde_json::from_slice(&bytes)?;
                        if !descriptor.accepts_version(parsed.version) {
                            return Err(StorageError::new(
                                StorageErrorCode::VersionMismatch,
                                format!(
                                    "unit {:?} has version {}, incompatible with {}",
                                    descriptor.name, parsed.version, descriptor.version
                                ),
                            ));
                        }
                        stored_version = parsed.version;
                        for (t, rows) in parsed.tables {
                            if tables.contains_key(&t) {
                                tables.insert(t, rows);
                            }
                        }
                        if descriptor.has_global {
                            global = parsed.global;
                        }
                    }
                } else {
                    let dir = backend.unit_dir(&descriptor.name);
                    for table in &descriptor.tables {
                        let tdir = dir.join(table);
                        if let Ok(entries) = std::fs::read_dir(&tdir) {
                            let map = tables.get_mut(table).expect("table exists");
                            for entry in entries.flatten() {
                                let p = entry.path();
                                if p.extension().and_then(|s| s.to_str()) != Some("json") {
                                    continue;
                                }
                                let Some(stem) = p.file_stem().and_then(|s| s.to_str()) else {
                                    continue;
                                };
                                let bytes = std::fs::read(&p)?;
                                match serde_json::from_slice::<PerRecordEnvelope>(&bytes) {
                                    Ok(env) if descriptor.accepts_version(env.version) => {
                                        map.insert(stem.to_string(), env.value);
                                    }
                                    Ok(_) => {
                                        // Per-record layout treats unaccepted versions as absent per contract.
                                    }
                                    Err(e) => {
                                        return Err(StorageError::new(
                                            StorageErrorCode::MalformedMedium,
                                            format!("malformed per-record file {p:?}: {e}"),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                    if descriptor.has_global {
                        let gp = dir.join("_global.json");
                        if gp.is_file() {
                            let bytes = std::fs::read(&gp)?;
                            let env: PerRecordEnvelope = serde_json::from_slice(&bytes)?;
                            if descriptor.accepts_version(env.version) {
                                global = env.value;
                            }
                        }
                    }
                }

                Ok(SingleUnitFile {
                    version: stored_version,
                    tables,
                    global,
                })
            })();

            let state = match init_res {
                Ok(s) => s,
                Err(e) => {
                    backend.open_units.lock().remove(&descriptor.name);
                    return Err(e);
                }
            };

            Ok(Arc::new(JsonKvUnit {
                backend,
                descriptor,
                state: Mutex::new(state),
                closed: RwLock::new(false),
            }) as Arc<dyn KvUnit>)
        })
    }
}

impl StorageBackend for Arc<JsonKvBackend> {
    fn name(&self) -> &str {
        "json"
    }

    fn kv(&self) -> Option<Arc<dyn KvFacet>> {
        Some(Arc::new(JsonKvFacet(Arc::clone(self))))
    }

    fn close(&self) -> BoxFuture<'_, Result<(), StorageError>> {
        let me = Arc::clone(self);
        Box::pin(async move {
            *me.closed.write() = true;
            Ok(())
        })
    }
}

/// Wrapper implementing `StorageBackend` directly when stored as `Arc<dyn StorageBackend>`.
pub struct JsonBackendAdapter(pub Arc<JsonKvBackend>);

impl JsonBackendAdapter {
    pub fn new(root: Option<PathBuf>) -> Arc<Self> {
        Arc::new(Self(JsonKvBackend::new(root)))
    }
}

impl StorageBackend for JsonBackendAdapter {
    fn name(&self) -> &str {
        "json"
    }

    fn kv(&self) -> Option<Arc<dyn KvFacet>> {
        Some(Arc::new(JsonKvFacet(Arc::clone(&self.0))))
    }

    fn close(&self) -> BoxFuture<'_, Result<(), StorageError>> {
        let me = Arc::clone(&self.0);
        Box::pin(async move {
            *me.closed.write() = true;
            Ok(())
        })
    }
}
