#![forbid(unsafe_code)]
//! SQLite KV backend (`"sqlite"`) implementing `dsh_storage::{StorageBackend, KvFacet, KvUnit}`
//! aligned with `@deepseek-ai/dsh-storage-sqlite` (`STORAGE_SQLITE_SCHEMA_VERSION = 1`).

pub mod lease;
pub mod write_behind;

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_storage::{
    validate_unit_name, KvFacet, KvSnapshot, KvUnit, KvUnitDescriptor, StorageBackend,
    StorageError, StorageErrorCode, StorageHub,
};
use dsh_util::atomic_write::atomic_write_bytes;
use dsh_util::{dsh_home_path, now_millis};
use parking_lot::Mutex;
use rusqlite::{params, Connection};
use serde::{Deserialize, Serialize};
use serde_json::Value;

pub use lease::FileLease;

pub const STORAGE_SQLITE_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JournalMode {
    #[default]
    Wal,
    Delete,
    Truncate,
    Persist,
}

impl JournalMode {
    pub fn as_pragma(self) -> &'static str {
        match self {
            Self::Wal => "WAL",
            Self::Delete => "DELETE",
            Self::Truncate => "TRUNCATE",
            Self::Persist => "PERSIST",
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StorageSqliteConfig {
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub journal_mode: JournalMode,
}

fn record_table_name(unit: &str, table: &str) -> String {
    format!("u_{unit}_{table}")
}

struct BackendInner {
    db_path: PathBuf,
    conn: Connection,
    open_units: HashSet<String>,
    closed: bool,
    quarantine_failure: Option<StorageError>,
    _boot_lease: Option<FileLease>,
}

impl BackendInner {
    fn ensure_usable(&self) -> Result<(), StorageError> {
        if self.closed {
            return Err(StorageError::new(
                StorageErrorCode::Closed,
                "SQLite storage backend is closed",
            ));
        }
        if let Some(ref err) = self.quarantine_failure {
            return Err(err.clone());
        }
        Ok(())
    }

    fn map_sql_err(err: rusqlite::Error) -> StorageError {
        StorageError::new(StorageErrorCode::MalformedMedium, err.to_string())
    }
}

/// SQLite storage backend registering under `"sqlite"` on `StorageHub`.
pub struct SqliteStorageBackend {
    inner: Arc<Mutex<BackendInner>>,
    is_memory: bool,
}

impl SqliteStorageBackend {
    pub fn close_sync(&self) {
        let mut guard = self.inner.lock();
        guard.closed = true;
        guard.open_units.clear();
        guard._boot_lease = None;
    }

    pub fn open_at(path: Option<PathBuf>, journal_mode: JournalMode) -> Result<Arc<Self>, StorageError> {
        let (is_memory, resolved) = match path {
            Some(p) if p.as_os_str() == ":memory:" => (true, p),
            Some(p) => (false, p),
            None => (false, dsh_home_path(&["storages", "kv.sqlite"])),
        };

        let lease = if is_memory {
            None
        } else {
            if let Some(parent) = resolved.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let lease_path = PathBuf::from(format!("{}-boot", resolved.display()));
            Some(FileLease::try_acquire(&lease_path).map_err(|e| {
                StorageError::new(StorageErrorCode::AlreadyOpen, e.to_string())
            })?)
        };

        let conn = if is_memory {
            Connection::open_in_memory().map_err(BackendInner::map_sql_err)?
        } else {
            Connection::open(&resolved).map_err(BackendInner::map_sql_err)?
        };

        conn.execute_batch(&format!(
            "PRAGMA foreign_keys = ON;\
             PRAGMA busy_timeout = 5000;\
             PRAGMA journal_mode = {};",
            journal_mode.as_pragma()
        ))
        .map_err(BackendInner::map_sql_err)?;

        let on_disk: u32 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .map_err(BackendInner::map_sql_err)?;
        if on_disk != 0 && on_disk != STORAGE_SQLITE_SCHEMA_VERSION {
            return Err(StorageError::new(
                StorageErrorCode::VersionMismatch,
                format!(
                    "storage database at {:?} has schema version {on_disk}, incompatible with {STORAGE_SQLITE_SCHEMA_VERSION}",
                    resolved
                ),
            ));
        }

        conn.execute_batch(&format!(
            "CREATE TABLE IF NOT EXISTS units (\
                name TEXT PRIMARY KEY,\
                version INTEGER NOT NULL\
             ) STRICT;\
             CREATE TABLE IF NOT EXISTS unit_globals (\
                unit TEXT PRIMARY KEY REFERENCES units(name),\
                value TEXT NOT NULL\
             ) STRICT;\
             PRAGMA user_version = {STORAGE_SQLITE_SCHEMA_VERSION};"
        ))
        .map_err(BackendInner::map_sql_err)?;

        Ok(Arc::new(Self {
            inner: Arc::new(Mutex::new(BackendInner {
                db_path: resolved,
                conn,
                open_units: HashSet::new(),
                closed: false,
                quarantine_failure: None,
                _boot_lease: lease,
            })),
            is_memory,
        }))
    }
}

struct SqliteKvFacet(Arc<Mutex<BackendInner>>, bool);

impl KvFacet for SqliteKvFacet {
    fn open(
        &self,
        descriptor: KvUnitDescriptor,
    ) -> BoxFuture<'_, Result<Arc<dyn KvUnit>, StorageError>> {
        let inner = Arc::clone(&self.0);
        let is_memory = self.1;
        Box::pin(async move {
            descriptor.validate()?;
            let stored_version = {
                let mut guard = inner.lock();
                guard.ensure_usable()?;
                if guard.open_units.contains(&descriptor.name) {
                    return Err(StorageError::new(
                        StorageErrorCode::UnitAlreadyOpen,
                        format!("unit {:?} is already open", descriptor.name),
                    ));
                }

                let existing_ver: Option<u32> = guard
                    .conn
                    .query_row(
                        "SELECT version FROM units WHERE name = ?1",
                        params![&descriptor.name],
                        |r| r.get(0),
                    )
                    .ok();

                if let Some(v) = existing_ver
                    && !descriptor.accepts_version(v)
                {
                    return Err(StorageError::new(
                        StorageErrorCode::VersionMismatch,
                        format!(
                            "unit {:?} has version {v}, incompatible with {}",
                            descriptor.name, descriptor.version
                        ),
                    ));
                }

                for tbl in &descriptor.tables {
                    validate_unit_name(tbl, "table")?;
                    let phys = record_table_name(&descriptor.name, tbl);
                    guard
                        .conn
                        .execute_batch(&format!(
                            "CREATE TABLE IF NOT EXISTS \"{phys}\" (\
                                key TEXT PRIMARY KEY,\
                                value TEXT NOT NULL\
                             ) STRICT;"
                        ))
                        .map_err(BackendInner::map_sql_err)?;
                }

                guard
                    .conn
                    .execute(
                        "INSERT OR IGNORE INTO units (name, version) VALUES (?1, ?2)",
                        params![&descriptor.name, descriptor.version],
                    )
                    .map_err(BackendInner::map_sql_err)?;

                guard.open_units.insert(descriptor.name.clone());
                existing_ver.unwrap_or(descriptor.version)
            };

            Ok(Arc::new(SqliteKvUnit {
                inner,
                descriptor,
                stored_version: Mutex::new(stored_version),
                closed: Mutex::new(false),
                is_memory,
            }) as Arc<dyn KvUnit>)
        })
    }
}

struct SqliteKvUnit {
    inner: Arc<Mutex<BackendInner>>,
    descriptor: KvUnitDescriptor,
    stored_version: Mutex<u32>,
    closed: Mutex<bool>,
    is_memory: bool,
}

impl SqliteKvUnit {
    fn ensure_table(&self, table: &str) -> Result<(), StorageError> {
        if !self.descriptor.tables.iter().any(|t| t == table) {
            return Err(StorageError::new(
                StorageErrorCode::UnsafeKey,
                format!("unit {:?} declares no table {table:?}", self.descriptor.name),
            ));
        }
        Ok(())
    }

    fn ensure_open(&self) -> Result<(), StorageError> {
        if *self.closed.lock() {
            return Err(StorageError::new(
                StorageErrorCode::Closed,
                format!("unit {:?} is closed", self.descriptor.name),
            ));
        }
        Ok(())
    }

    fn stamp_version_if_needed(&self, conn: &Connection) -> Result<(), StorageError> {
        let mut ver = self.stored_version.lock();
        if *ver != self.descriptor.version {
            conn.execute(
                "UPDATE units SET version = ?2 WHERE name = ?1",
                params![&self.descriptor.name, self.descriptor.version],
            )
            .map_err(BackendInner::map_sql_err)?;
            *ver = self.descriptor.version;
        }
        Ok(())
    }
}

impl KvUnit for SqliteKvUnit {
    fn descriptor(&self) -> &KvUnitDescriptor {
        &self.descriptor
    }

    fn load_all(&self) -> BoxFuture<'_, Result<KvSnapshot, StorageError>> {
        Box::pin(async move {
            self.ensure_open()?;
            let guard = self.inner.lock();
            guard.ensure_usable()?;
            let mut tables = HashMap::new();
            for tbl in &self.descriptor.tables {
                let phys = record_table_name(&self.descriptor.name, tbl);
                let mut stmt = guard
                    .conn
                    .prepare(&format!("SELECT key, value FROM \"{phys}\""))
                    .map_err(BackendInner::map_sql_err)?;
                let rows = stmt
                    .query_map([], |row| {
                        let k: String = row.get(0)?;
                        let v: String = row.get(1)?;
                        Ok((k, v))
                    })
                    .map_err(BackendInner::map_sql_err)?;
                let mut map = HashMap::new();
                for pair in rows {
                    let (k, raw) = pair.map_err(BackendInner::map_sql_err)?;
                    let val: Value = serde_json::from_str(&raw).map_err(|e| {
                        StorageError::new(
                            StorageErrorCode::MalformedMedium,
                            format!("table {tbl:?} key {k:?} invalid JSON: {e}"),
                        )
                    })?;
                    map.insert(k, val);
                }
                tables.insert(tbl.clone(), map);
            }

            let global = if self.descriptor.has_global {
                let row: Option<String> = guard
                    .conn
                    .query_row(
                        "SELECT value FROM unit_globals WHERE unit = ?1",
                        params![&self.descriptor.name],
                        |r| r.get(0),
                    )
                    .ok();
                match row {
                    Some(raw) => serde_json::from_str(&raw)?,
                    None => Value::Null,
                }
            } else {
                Value::Null
            };

            Ok(KvSnapshot { tables, global })
        })
    }

    fn put(&self, table: &str, key: &str, value: &Value) -> BoxFuture<'_, Result<(), StorageError>> {
        let table = table.to_string();
        let key = key.to_string();
        let encoded = serde_json::to_string(value);
        Box::pin(async move {
            self.ensure_open()?;
            self.ensure_table(&table)?;
            let encoded = encoded?;
            let phys = record_table_name(&self.descriptor.name, &table);
            let mut guard = self.inner.lock();
            guard.ensure_usable()?;
            let tx = guard
                .conn
                .transaction()
                .map_err(BackendInner::map_sql_err)?;
            self.stamp_version_if_needed(&tx)?;
            tx.execute(
                &format!(
                    "INSERT INTO \"{phys}\" (key, value) VALUES (?1, ?2) \
                     ON CONFLICT(key) DO UPDATE SET value = excluded.value"
                ),
                params![&key, &encoded],
            )
            .map_err(BackendInner::map_sql_err)?;
            if let Err(e) = tx.commit() {
                let err = StorageError::new(
                    StorageErrorCode::UnknownState,
                    format!("SQLite commit outcome unknown: {e}"),
                );
                guard.quarantine_failure = Some(err.clone());
                return Err(err);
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
            let phys = record_table_name(&self.descriptor.name, &table);
            let mut guard = self.inner.lock();
            guard.ensure_usable()?;
            let tx = guard
                .conn
                .transaction()
                .map_err(BackendInner::map_sql_err)?;
            self.stamp_version_if_needed(&tx)?;
            tx.execute(&format!("DELETE FROM \"{phys}\" WHERE key = ?1"), params![&key])
                .map_err(BackendInner::map_sql_err)?;
            if let Err(e) = tx.commit() {
                let err = StorageError::new(
                    StorageErrorCode::UnknownState,
                    format!("SQLite commit outcome unknown: {e}"),
                );
                guard.quarantine_failure = Some(err.clone());
                return Err(err);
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
            if keys.is_empty() {
                return Ok(());
            }
            let phys = record_table_name(&self.descriptor.name, &table);
            let mut guard = self.inner.lock();
            guard.ensure_usable()?;
            let tx = guard
                .conn
                .transaction()
                .map_err(BackendInner::map_sql_err)?;
            self.stamp_version_if_needed(&tx)?;
            {
                let mut stmt = tx
                    .prepare(&format!("DELETE FROM \"{phys}\" WHERE key = ?1"))
                    .map_err(BackendInner::map_sql_err)?;
                for k in &keys {
                    stmt.execute(params![k]).map_err(BackendInner::map_sql_err)?;
                }
            }
            if let Err(e) = tx.commit() {
                let err = StorageError::new(
                    StorageErrorCode::UnknownState,
                    format!("SQLite commit outcome unknown: {e}"),
                );
                guard.quarantine_failure = Some(err.clone());
                return Err(err);
            }
            Ok(())
        })
    }

    fn set_global(&self, value: &Value) -> BoxFuture<'_, Result<(), StorageError>> {
        let encoded = serde_json::to_string(value);
        Box::pin(async move {
            self.ensure_open()?;
            if !self.descriptor.has_global {
                return Err(StorageError::new(
                    StorageErrorCode::UnsafeKey,
                    format!("unit {:?} has no global slot", self.descriptor.name),
                ));
            }
            let encoded = encoded?;
            let mut guard = self.inner.lock();
            guard.ensure_usable()?;
            let tx = guard
                .conn
                .transaction()
                .map_err(BackendInner::map_sql_err)?;
            self.stamp_version_if_needed(&tx)?;
            tx.execute(
                "INSERT INTO unit_globals (unit, value) VALUES (?1, ?2) \
                 ON CONFLICT(unit) DO UPDATE SET value = excluded.value",
                params![&self.descriptor.name, &encoded],
            )
            .map_err(BackendInner::map_sql_err)?;
            if let Err(e) = tx.commit() {
                let err = StorageError::new(
                    StorageErrorCode::UnknownState,
                    format!("SQLite commit outcome unknown: {e}"),
                );
                guard.quarantine_failure = Some(err.clone());
                return Err(err);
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
            self.ensure_table(&table)?;
            let phys = record_table_name(&self.descriptor.name, &table);
            let guard = self.inner.lock();
            guard.ensure_usable()?;
            let raw: Option<String> = guard
                .conn
                .query_row(
                    &format!("SELECT value FROM \"{phys}\" WHERE key = ?1"),
                    params![&key],
                    |r| r.get(0),
                )
                .ok();
            let backup = if !self.is_memory {
                let qdir = guard
                    .db_path
                    .parent()
                    .unwrap_or_else(|| Path::new("."))
                    .join(".quarantine")
                    .join(&self.descriptor.name)
                    .join(&table);
                let ts = now_millis();
                let safe_key: String = key
                    .chars()
                    .map(|c| {
                        if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                            c
                        } else {
                            '_'
                        }
                    })
                    .collect();
                let path = qdir.join(format!("{safe_key}.{ts}.invalid.json"));
                let payload = serde_json::json!({
                    "domain": self.descriptor.name,
                    "table": table,
                    "key": key,
                    "reason": reason,
                    "quarantinedAt": ts,
                    "raw": raw,
                });
                atomic_write_bytes(&path, &serde_json::to_vec_pretty(&payload)?)?;
                Some(path)
            } else {
                None
            };
            guard
                .conn
                .execute(&format!("DELETE FROM \"{phys}\" WHERE key = ?1"), params![&key])
                .map_err(BackendInner::map_sql_err)?;
            Ok(backup)
        })
    }

    fn close(&self) -> BoxFuture<'_, Result<(), StorageError>> {
        Box::pin(async move {
            let mut closed = self.closed.lock();
            if !*closed {
                *closed = true;
                self.inner.lock().open_units.remove(&self.descriptor.name);
            }
            Ok(())
        })
    }
}

impl StorageBackend for SqliteStorageBackend {
    fn name(&self) -> &str {
        "sqlite"
    }

    fn kv(&self) -> Option<Arc<dyn KvFacet>> {
        Some(Arc::new(SqliteKvFacet(
            Arc::clone(&self.inner),
            self.is_memory,
        )))
    }

    fn close(&self) -> BoxFuture<'_, Result<(), StorageError>> {
        let inner = Arc::clone(&self.inner);
        Box::pin(async move {
            let mut guard = inner.lock();
            guard.closed = true;
            guard.open_units.clear();
            guard._boot_lease = None;
            Ok(())
        })
    }
}

pub struct StorageSqlitePlugin;

impl Plugin for StorageSqlitePlugin {
    fn name(&self) -> &'static str {
        "storage-sqlite"
    }

    fn inject(&self) -> &'static [&'static str] {
        &["storageHub"]
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: StorageSqliteConfig = if config.is_null() {
                StorageSqliteConfig::default()
            } else {
                serde_json::from_value(config)?
            };
            let hub = ctx
                .get::<StorageHub>()
                .ok_or_else(|| anyhow::anyhow!("storageHub service not available"))?;
            let path = cfg.path.map(PathBuf::from);
            let concrete = SqliteStorageBackend::open_at(path, cfg.journal_mode)?;
            let backend: Arc<dyn StorageBackend> = Arc::clone(&concrete) as Arc<dyn StorageBackend>;
            hub.register_backend(Arc::clone(&backend))?;
            ctx.provide_named("storage.backend.sqlite", Arc::clone(&concrete));
            let hub_c = Arc::clone(&hub);
            let b_c = Arc::clone(&backend);
            let c_c = Arc::clone(&concrete);
            ctx.fiber().add_disposer(Disposer::new(move || {
                hub_c.unregister_backend("sqlite", &b_c);
                c_c.close_sync();
            }));
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_storage::KvLayout;

    #[tokio::test]
    async fn sqlite_kv_roundtrip_version_and_lease() {
        let dir = std::env::temp_dir().join(format!("dsh_sqlite_kv_{}", uuid::Uuid::new_v4()));
        let db_path = dir.join("store.sqlite");

        let backend = SqliteStorageBackend::open_at(Some(db_path.clone()), JournalMode::Wal).unwrap();
        // Second concurrent open on same path fails lease acquisition cleanly.
        let busy = SqliteStorageBackend::open_at(Some(db_path.clone()), JournalMode::Wal);
        assert!(busy.is_err());

        let kv = backend.kv().unwrap();
        let unit = kv
            .open(KvUnitDescriptor {
                name: "presets".into(),
                version: 1,
                tables: vec!["items".into()],
                has_global: true,
                layout: KvLayout::Single,
                compatible_versions: vec![],
            })
            .await
            .unwrap();
        unit.put("items", "k1", &serde_json::json!({"ok": true}))
            .await
            .unwrap();
        unit.set_global(&serde_json::json!({"active": "k1"}))
            .await
            .unwrap();
        unit.close().await.unwrap();
        backend.close().await.unwrap();

        let backend2 = SqliteStorageBackend::open_at(Some(db_path.clone()), JournalMode::Wal).unwrap();
        let unit2 = backend2
            .kv()
            .unwrap()
            .open(KvUnitDescriptor {
                name: "presets".into(),
                version: 2,
                tables: vec!["items".into()],
                has_global: true,
                layout: KvLayout::Single,
                compatible_versions: vec![1],
            })
            .await
            .unwrap();
        let snap = unit2.load_all().await.unwrap();
        assert_eq!(snap.tables["items"]["k1"], serde_json::json!({"ok": true}));
        assert_eq!(snap.global, serde_json::json!({"active": "k1"}));
        unit2.close().await.unwrap();
        backend2.close().await.unwrap();

        let _ = std::fs::remove_dir_all(&dir);
    }
}
