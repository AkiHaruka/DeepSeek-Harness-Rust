#![forbid(unsafe_code)]
//! Domain data form (`ctx.storageDomain` / `"domain"` on `StorageHub`): schema-validated,
//! FIFO-serialized, change-emitting KV domains over `StorageBackend`s aligned with
//! `@deepseek-ai/dsh-storage-domain`.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_storage::{
    KvLayout, KvUnit, KvUnitDescriptor, StorageError, StorageErrorCode, StorageHub,
};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Mutex as AsyncMutex;

pub type RecordValidator = Arc<dyn Fn(&Value) -> Result<(), String> + Send + Sync>;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum InvalidRecordPolicy {
    #[default]
    Fail,
    BackupAndSkip,
}

#[derive(Clone)]
pub struct DomainTableSpec {
    pub name: String,
    pub validator: RecordValidator,
}

#[derive(Clone)]
pub struct DomainGlobalSpec {
    pub initial: Value,
    pub validator: RecordValidator,
}

#[derive(Clone)]
pub struct DomainSpec {
    pub name: String,
    pub version: u32,
    pub compatible_versions: Vec<u32>,
    pub layout: KvLayout,
    pub invalid_records: InvalidRecordPolicy,
    pub tables: Vec<DomainTableSpec>,
    pub global: Option<DomainGlobalSpec>,
}

impl DomainSpec {
    pub fn descriptor(&self) -> KvUnitDescriptor {
        KvUnitDescriptor {
            name: self.name.clone(),
            version: self.version,
            tables: self.tables.iter().map(|t| t.name.clone()).collect(),
            has_global: self.global.is_some(),
            layout: self.layout,
            compatible_versions: self.compatible_versions.clone(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub enum DomainOperation {
    Put,
    Delete,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DomainChanged {
    pub domain: String,
    pub table: String,
    pub key: String,
    pub operation: DomainOperation,
    pub value: Value,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageDomainConfig {
    pub backend: String,
    #[serde(default)]
    pub routes: HashMap<String, String>,
}

impl Default for StorageDomainConfig {
    fn default() -> Self {
        Self {
            backend: "json".to_string(),
            routes: HashMap::new(),
        }
    }
}

struct DomainState {
    tables: HashMap<String, HashMap<String, Value>>,
    validators: HashMap<String, RecordValidator>,
    global: Value,
    global_validator: Option<RecordValidator>,
    disposing: bool,
    closed: bool,
    failure: Option<StorageError>,
}

impl DomainState {
    fn assert_readable(&self, name: &str) -> Result<(), StorageError> {
        if let Some(ref f) = self.failure {
            return Err(f.clone());
        }
        if self.closed {
            return Err(StorageError::new(
                StorageErrorCode::Closed,
                format!("domain {name:?} is closed"),
            ));
        }
        Ok(())
    }
}

/// One open schema-validated KV domain.
pub struct DomainHandle {
    name: String,
    ctx: Context,
    unit: Arc<dyn KvUnit>,
    state: RwLock<DomainState>,
    write_chain: AsyncMutex<()>,
    on_closed: Box<dyn Fn() + Send + Sync>,
}

impl DomainHandle {
    fn emit_changed(&self, table: &str, key: &str, operation: DomainOperation, value: Value) {
        self.ctx.emit(
            "domain/changed",
            &DomainChanged {
                domain: self.name.clone(),
                table: table.to_string(),
                key: key.to_string(),
                operation,
                value,
            },
        );
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn table(&self, name: &str) -> Result<DomainTableHandle, StorageError> {
        if !self.state.read().tables.contains_key(name) {
            return Err(StorageError::new(
                StorageErrorCode::UnsafeKey,
                format!("domain {:?} declares no table {name:?}", self.name),
            ));
        }
        Ok(DomainTableHandle {
            domain_name: self.name.clone(),
            table_name: name.to_string(),
            ctx: self.ctx.clone(),
            unit: Arc::clone(&self.unit),
            // Hold a Weak/Arc handle by cloning raw parts via shared inner if accessed directly via Facility,
            // Wait: callers hold `Arc<DomainHandle>`, so pass `Arc<Self>` via method below.
        })
    }
}

/// Handle returned from `Domain::table_handle(&self)` carrying `Arc<DomainHandle>`.
#[derive(Clone)]
pub struct DomainTable {
    domain: Arc<DomainHandle>,
    table: String,
}

/// Backwards-friendly alias struct retained unused; use `DomainTable` returned by `domain_table(&Arc<DomainHandle>, name)`.
pub struct DomainTableHandle {
    pub domain_name: String,
    pub table_name: String,
    pub ctx: Context,
    pub unit: Arc<dyn KvUnit>,
}

/// Resolve a typed table handle bound to an `Arc<DomainHandle>`.
pub fn domain_table(domain: &Arc<DomainHandle>, table: &str) -> Result<DomainTable, StorageError> {
    if !domain.state.read().tables.contains_key(table) {
        return Err(StorageError::new(
            StorageErrorCode::UnsafeKey,
            format!("domain {:?} declares no table {table:?}", domain.name),
        ));
    }
    Ok(DomainTable {
        domain: Arc::clone(domain),
        table: table.to_string(),
    })
}

impl DomainHandle {
    async fn run_write<F, T>(self: &Arc<Self>, job: F) -> Result<T, StorageError>
    where
        F: FnOnce(Arc<Self>) -> Pin<Box<dyn Future<Output = Result<T, StorageError>> + Send>>,
    {
        {
            let st = self.state.read();
            if let Some(ref f) = st.failure {
                return Err(f.clone());
            }
            if st.disposing || st.closed {
                return Err(StorageError::new(
                    StorageErrorCode::Closed,
                    format!("domain {:?} is closing or closed", self.name),
                ));
            }
        }
        let _guard = self.write_chain.lock().await;
        match job(Arc::clone(self)).await {
            Ok(v) => Ok(v),
            Err(err) => {
                if err.code == StorageErrorCode::UnknownState {
                    self.state.write().failure = Some(err.clone());
                }
                Err(err)
            }
        }
    }

    pub fn global_get(&self) -> Result<Value, StorageError> {
        let st = self.state.read();
        st.assert_readable(&self.name)?;
        if st.global_validator.is_none() {
            return Err(StorageError::new(
                StorageErrorCode::UnsafeKey,
                format!("domain {:?} declares no global", self.name),
            ));
        }
        Ok(st.global.clone())
    }

    pub async fn global_set(self: &Arc<Self>, value: Value) -> Result<(), StorageError> {
        {
            let st = self.state.read();
            let validator = st.global_validator.as_ref().ok_or_else(|| {
                StorageError::new(
                    StorageErrorCode::UnsafeKey,
                    format!("domain {:?} declares no global", self.name),
                )
            })?;
            validator(&value).map_err(|msg| StorageError::new(StorageErrorCode::InvalidRecord, msg))?;
        }
        self.run_write(move |dom| {
            let val = value.clone();
            Box::pin(async move {
                dom.unit.set_global(&val).await?;
                dom.state.write().global = val.clone();
                dom.emit_changed("", "", DomainOperation::Put, val);
                Ok(())
            })
        })
        .await
    }

    pub async fn close(&self) -> Result<(), StorageError> {
        {
            let mut st = self.state.write();
            if st.closed {
                return Ok(());
            }
            st.disposing = true;
        }
        let _drain = self.write_chain.lock().await;
        self.unit.close().await?;
        self.state.write().closed = true;
        (self.on_closed)();
        Ok(())
    }
}

impl DomainTable {
    pub fn get(&self, key: &str) -> Result<Option<Value>, StorageError> {
        let st = self.domain.state.read();
        st.assert_readable(&self.domain.name)?;
        Ok(st.tables.get(&self.table).and_then(|t| t.get(key)).cloned())
    }

    pub fn keys(&self) -> Result<Vec<String>, StorageError> {
        let st = self.domain.state.read();
        st.assert_readable(&self.domain.name)?;
        Ok(st
            .tables
            .get(&self.table)
            .map(|t| t.keys().cloned().collect())
            .unwrap_or_default())
    }

    pub fn list(&self) -> Result<Vec<(String, Value)>, StorageError> {
        let st = self.domain.state.read();
        st.assert_readable(&self.domain.name)?;
        Ok(st
            .tables
            .get(&self.table)
            .map(|t| t.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
            .unwrap_or_default())
    }

    pub async fn put(&self, key: &str, value: Value) -> Result<(), StorageError> {
        {
            let st = self.domain.state.read();
            let vfn = st
                .validators
                .get(&self.table)
                .ok_or_else(|| StorageError::new(StorageErrorCode::UnsafeKey, "missing validator"))?;
            vfn(&value).map_err(|msg| StorageError::new(StorageErrorCode::InvalidRecord, msg))?;
        }
        let table = self.table.clone();
        let key_s = key.to_string();
        self.domain
            .run_write(move |domain| {
                Box::pin(async move {
                    domain.unit.put(&table, &key_s, &value).await?;
                    if let Some(tbl) = domain.state.write().tables.get_mut(&table) {
                        tbl.insert(key_s.clone(), value.clone());
                    }
                    domain.emit_changed(&table, &key_s, DomainOperation::Put, value);
                    Ok(())
                })
            })
            .await
    }

    pub async fn update<F>(&self, key: &str, f: F) -> Result<Value, StorageError>
    where
        F: FnOnce(&Value) -> Result<Value, String> + Send + 'static,
    {
        let table = self.table.clone();
        let key_s = key.to_string();
        self.domain
            .run_write(move |domain| {
                Box::pin(async move {
                    let next = {
                        let st = domain.state.read();
                        st.assert_readable(&domain.name)?;
                        let cur = st
                            .tables
                            .get(&table)
                            .and_then(|t| t.get(&key_s))
                            .ok_or_else(|| {
                                StorageError::new(
                                    StorageErrorCode::MissingKey,
                                    format!("missing key {key_s:?} in table {table:?}"),
                                )
                            })?;
                        let v = f(cur).map_err(|m| StorageError::new(StorageErrorCode::InvalidRecord, m))?;
                        let vfn = st.validators.get(&table).expect("table validator exists");
                        vfn(&v).map_err(|m| StorageError::new(StorageErrorCode::InvalidRecord, m))?;
                        v
                    };
                    domain.unit.put(&table, &key_s, &next).await?;
                    if let Some(tbl) = domain.state.write().tables.get_mut(&table) {
                        tbl.insert(key_s.clone(), next.clone());
                    }
                    domain.emit_changed(&table, &key_s, DomainOperation::Put, next.clone());
                    Ok(next)
                })
            })
            .await
    }

    pub async fn delete(&self, key: &str) -> Result<(), StorageError> {
        let table = self.table.clone();
        let key_s = key.to_string();
        self.domain
            .run_write(move |domain| {
                Box::pin(async move {
                    domain.unit.delete(&table, &key_s).await?;
                    let prev = domain
                        .state
                        .write()
                        .tables
                        .get_mut(&table)
                        .and_then(|t| t.remove(&key_s))
                        .unwrap_or(Value::Null);
                    domain.emit_changed(&table, &key_s, DomainOperation::Delete, prev);
                    Ok(())
                })
            })
            .await
    }

    pub async fn delete_many(&self, keys: Vec<String>) -> Result<(), StorageError> {
        if keys.is_empty() {
            return Ok(());
        }
        let table = self.table.clone();
        self.domain
            .run_write(move |domain| {
                Box::pin(async move {
                    domain.unit.delete_batch(&table, &keys).await?;
                    let removed: Vec<(String, Value)> = {
                        let mut st = domain.state.write();
                        let mut list = Vec::with_capacity(keys.len());
                        if let Some(tbl) = st.tables.get_mut(&table) {
                            for k in &keys {
                                if let Some(v) = tbl.remove(k) {
                                    list.push((k.clone(), v));
                                }
                            }
                        }
                        list
                    };
                    for (k, v) in removed {
                        domain.emit_changed(&table, &k, DomainOperation::Delete, v);
                    }
                    Ok(())
                })
            })
            .await
    }
}

/// Mounted domain facility (`ctx.storageDomain`).
pub struct DomainFacility {
    ctx: Context,
    config: StorageDomainConfig,
    reserved: Arc<Mutex<HashSet<String>>>,
    domains: Arc<Mutex<HashMap<String, Arc<DomainHandle>>>>,
}

impl DomainFacility {
    pub fn new(ctx: &Context, config: StorageDomainConfig) -> Arc<Self> {
        let fac = Arc::new(Self {
            ctx: ctx.clone(),
            config,
            reserved: Arc::new(Mutex::new(HashSet::new())),
            domains: Arc::new(Mutex::new(HashMap::new())),
        });
        ctx.provide_named("storageDomain", Arc::clone(&fac));
        if let Some(hub) = ctx.get::<StorageHub>() {
            let _ = hub.mount_form("domain", Arc::clone(&fac));
        }
        fac
    }

    pub async fn open(&self, spec: DomainSpec) -> Result<Arc<DomainHandle>, StorageError> {
        {
            let mut res = self.reserved.lock();
            if res.contains(&spec.name) || self.domains.lock().contains_key(&spec.name) {
                return Err(StorageError::new(
                    StorageErrorCode::AlreadyOpen,
                    format!("domain {:?} is already open", spec.name),
                ));
            }
            res.insert(spec.name.clone());
        }

        let open_res: Result<Arc<DomainHandle>, StorageError> = async {
            let hub = self.ctx.get::<StorageHub>().ok_or_else(|| {
                StorageError::new(StorageErrorCode::FormNotMounted, "storageHub not mounted")
            })?;
            let backend_name = self
                .config
                .routes
                .get(&spec.name)
                .map(String::as_str)
                .unwrap_or(&self.config.backend);
            let backend = hub.get_backend(backend_name)?;
            let kv = backend.kv().ok_or_else(|| {
                StorageError::new(
                    StorageErrorCode::FacetUnsupported,
                    format!("backend {backend_name:?} does not support kv facet"),
                )
            })?;
            let unit = kv.open(spec.descriptor()).await?;
            let snap = unit.load_all().await?;

            let mut tables: HashMap<String, HashMap<String, Value>> = HashMap::new();
            let mut validators: HashMap<String, RecordValidator> = HashMap::new();
            for tspec in &spec.tables {
                validators.insert(tspec.name.clone(), Arc::clone(&tspec.validator));
                let mut clean_rows = HashMap::new();
                if let Some(rows) = snap.tables.get(&tspec.name) {
                    for (k, val) in rows {
                        match (tspec.validator)(val) {
                            Ok(()) => {
                                clean_rows.insert(k.clone(), val.clone());
                            }
                            Err(reason) => {
                                if spec.invalid_records == InvalidRecordPolicy::BackupAndSkip {
                                    let q = unit.quarantine_record(&tspec.name, k, &reason).await?;
                                    tracing::warn!(
                                        domain = %spec.name,
                                        table = %tspec.name,
                                        key = %k,
                                        quarantine = ?q,
                                        "quarantined invalid stored record: {reason}"
                                    );
                                } else {
                                    let _ = unit.close().await;
                                    return Err(StorageError::new(
                                        StorageErrorCode::InvalidRecord,
                                        format!(
                                            "invalid record in domain {:?} table {:?} key {k:?}: {reason}",
                                            spec.name, tspec.name
                                        ),
                                    ));
                                }
                            }
                        }
                    }
                }
                tables.insert(tspec.name.clone(), clean_rows);
            }

            let (global_val, global_validator) = match &spec.global {
                Some(gspec) => {
                    let candidate = if snap.global.is_null() {
                        gspec.initial.clone()
                    } else {
                        match (gspec.validator)(&snap.global) {
                            Ok(()) => snap.global,
                            Err(reason) => {
                                let _ = unit.close().await;
                                return Err(StorageError::new(
                                    StorageErrorCode::InvalidRecord,
                                    format!("invalid global in domain {:?}: {reason}", spec.name),
                                ));
                            }
                        }
                    };
                    (candidate, Some(Arc::clone(&gspec.validator)))
                }
                None => (Value::Null, None),
            };

            let domains_ref = Arc::clone(&self.domains);
            let reserved_ref = Arc::clone(&self.reserved);
            let dname = spec.name.clone();
            let handle = Arc::new(DomainHandle {
                name: spec.name.clone(),
                ctx: self.ctx.clone(),
                unit,
                state: RwLock::new(DomainState {
                    tables,
                    validators,
                    global: global_val,
                    global_validator,
                    disposing: false,
                    closed: false,
                    failure: None,
                }),
                write_chain: AsyncMutex::new(()),
                on_closed: Box::new(move || {
                    domains_ref.lock().remove(&dname);
                    reserved_ref.lock().remove(&dname);
                }),
            });
            self.domains
                .lock()
                .insert(spec.name.clone(), Arc::clone(&handle));
            Ok(handle)
        }
        .await;

        if open_res.is_err() {
            self.reserved.lock().remove(&spec.name);
        }
        open_res
    }

    pub async fn close_all(&self) {
        let open: Vec<Arc<DomainHandle>> = self.domains.lock().values().cloned().collect();
        for d in open {
            let _ = d.close().await;
        }
    }

    pub fn close_all_sync(&self) {
        let open: Vec<Arc<DomainHandle>> = self.domains.lock().values().cloned().collect();
        for d in open {
            let mut st = d.state.write();
            st.closed = true;
            drop(st);
            (d.on_closed)();
        }
    }
}

pub struct StorageDomainPlugin;

impl Plugin for StorageDomainPlugin {
    fn name(&self) -> &'static str {
        "storage-domain"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["storageHub"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: StorageDomainConfig = if config.is_null() {
                StorageDomainConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let fac = DomainFacility::new(ctx, cfg);
            let fac_c = Arc::clone(&fac);
            let hub_c = ctx.get::<StorageHub>();
            ctx.fiber().add_disposer(Disposer::new(move || {
                fac_c.close_all_sync();
                if let Some(ref hub) = hub_c {
                    hub.unmount_form("domain");
                }
            }));
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_storage_sqlite::{JournalMode, SqliteStorageBackend};

    #[tokio::test]
    async fn domain_routing_backup_and_skip_and_events_work() {
        let dir = std::env::temp_dir().join(format!("dsh_domain_{}", uuid::Uuid::new_v4()));
        let db = dir.join("domain.sqlite");

        let ctx = Context::root();
        let hub = StorageHub::new(&ctx);
        let sqlite_backend =
            SqliteStorageBackend::open_at(Some(db.clone()), JournalMode::Wal).unwrap();
        hub.register_backend(sqlite_backend).unwrap();

        // Pre-seed one invalid record into sqlite directly.
        {
            let facet = hub.get_backend("sqlite").unwrap().kv().unwrap();
            let raw_unit = facet
                .open(KvUnitDescriptor {
                    name: "tasks".into(),
                    version: 1,
                    tables: vec!["items".into()],
                    has_global: false,
                    layout: KvLayout::Single,
                    compatible_versions: vec![],
                })
                .await
                .unwrap();
            raw_unit
                .put("items", "bad", &serde_json::json!({"title": 123}))
                .await
                .unwrap();
            raw_unit
                .put("items", "good", &serde_json::json!({"title": "ok"}))
                .await
                .unwrap();
            raw_unit.close().await.unwrap();
        }

        let facility = DomainFacility::new(
            &ctx,
            StorageDomainConfig {
                backend: "sqlite".into(),
                routes: HashMap::new(),
            },
        );
        let changes: Arc<Mutex<Vec<DomainChanged>>> = Arc::new(Mutex::new(Vec::new()));
        let c_clone = Arc::clone(&changes);
        ctx.on_emit::<DomainChanged, _>("domain/changed", move |ev| {
            c_clone.lock().push(ev.clone());
        });

        let domain = facility
            .open(DomainSpec {
                name: "tasks".into(),
                version: 1,
                compatible_versions: vec![],
                layout: KvLayout::Single,
                invalid_records: InvalidRecordPolicy::BackupAndSkip,
                tables: vec![DomainTableSpec {
                    name: "items".into(),
                    validator: Arc::new(|v| {
                        if v.get("title").and_then(|t| t.as_str()).is_some() {
                            Ok(())
                        } else {
                            Err("title must be string".into())
                        }
                    }),
                }],
                global: None,
            })
            .await
            .unwrap();

        let tbl = domain_table(&domain, "items").unwrap();
        assert!(tbl.get("bad").unwrap().is_none());
        assert_eq!(tbl.get("good").unwrap(), Some(serde_json::json!({"title": "ok"})));

        tbl.put("good2", serde_json::json!({"title": "second"}))
            .await
            .unwrap();
        assert_eq!(changes.lock().len(), 1);
        domain.close().await.unwrap();
        hub.get_backend("sqlite").unwrap().close().await.unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
