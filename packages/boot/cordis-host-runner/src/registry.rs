//! Process-local dynamic plugin/package registry.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::Mutex;

use crate::runtime::HostRun;
use crate::types::*;

#[derive(Debug, Clone)]
pub struct PackageDefinition {
    pub package_id: String,
    pub name: String,
    pub purpose: String,
    pub host_code: Option<String>,
    pub client_code: Option<String>,
}

#[derive(Clone)]
pub struct DynamicPlugin {
    pub plugin_id: String,
    pub session_id: String,
    pub packages: Vec<PackageDefinition>,
    pub current_package_id: Option<String>,
    pub next_package_id: Option<String>,
    pub run: Option<Arc<HostRun>>,
    pub latest_run: Option<DynamicCordisRunAttempt>,
    pub approved_client_packages: HashSet<String>,
    pub client_version_updates_approved: bool,
}

#[derive(Debug, Clone)]
pub struct PendingRequest {
    pub request_id: String,
    pub agent_id: String,
    pub plugin_id: String,
    pub package_id: String,
    pub plugin_run_id: String,
    pub mode: CordisDynamicRunMode,
    pub requires_approval: bool,
}

pub struct DynamicCordisRegistry {
    inner: Mutex<RegistryInner>,
}

struct RegistryInner {
    plugins: Vec<DynamicPlugin>,
    pending: HashMap<String, PendingRequest>,
    next_plugin: AtomicU64,
    next_package: AtomicU64,
    next_run: AtomicU64,
    next_approval: AtomicU64,
}

impl DynamicCordisRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(RegistryInner {
                plugins: Vec::new(),
                pending: HashMap::new(),
                next_plugin: AtomicU64::new(1),
                next_package: AtomicU64::new(1),
                next_run: AtomicU64::new(1),
                next_approval: AtomicU64::new(1),
            }),
        })
    }

    pub fn mint_plugin_id(&self, prefix: &str) -> String {
        let inner = self.inner.lock();
        loop {
            let id = format!(
                "{prefix}-{}",
                inner.next_plugin.fetch_add(1, Ordering::Relaxed)
            );
            if !inner.plugins.iter().any(|plugin| plugin.plugin_id == id) {
                return id;
            }
        }
    }

    pub fn mint_package_id(&self) -> String {
        format!(
            "pkg-{}",
            self.inner
                .lock()
                .next_package
                .fetch_add(1, Ordering::Relaxed)
        )
    }

    pub fn mint_run_id(&self) -> String {
        format!(
            "run-{}",
            self.inner.lock().next_run.fetch_add(1, Ordering::Relaxed)
        )
    }

    pub fn mint_approval_id(&self) -> String {
        format!(
            "approval-{}",
            self.inner
                .lock()
                .next_approval
                .fetch_add(1, Ordering::Relaxed)
        )
    }

    pub fn add(&self, plugin: DynamicPlugin) {
        self.inner.lock().plugins.push(plugin);
    }

    pub fn get(&self, id: &str) -> Option<Arc<DynamicPlugin>> {
        self.inner
            .lock()
            .plugins
            .iter()
            .find(|plugin| plugin.plugin_id == id)
            .map(|plugin| Arc::new(plugin.clone()))
    }

    pub fn with_plugin_mut<R>(
        &self,
        id: &str,
        f: impl FnOnce(&mut DynamicPlugin) -> R,
    ) -> Option<R> {
        let mut inner = self.inner.lock();
        inner
            .plugins
            .iter_mut()
            .find(|plugin| plugin.plugin_id == id)
            .map(f)
    }

    pub fn delete(&self, id: &str) -> bool {
        let mut inner = self.inner.lock();
        let before = inner.plugins.len();
        inner.plugins.retain(|plugin| plugin.plugin_id != id);
        before != inner.plugins.len()
    }

    pub fn all(&self) -> Vec<Arc<DynamicPlugin>> {
        self.inner
            .lock()
            .plugins
            .iter()
            .map(|plugin| Arc::new(plugin.clone()))
            .collect()
    }

    pub fn arm_request(&self, request: PendingRequest) {
        self.inner
            .lock()
            .pending
            .insert(request.request_id.clone(), request);
    }

    pub fn peek_request(&self, id: &str) -> Option<PendingRequest> {
        self.inner.lock().pending.get(id).cloned()
    }

    pub fn claim_request(&self, id: &str) -> Option<PendingRequest> {
        self.inner.lock().pending.remove(id)
    }

    pub fn pending_request_for(&self, plugin_id: &str) -> Option<String> {
        self.inner
            .lock()
            .pending
            .iter()
            .find(|(_, request)| request.plugin_id == plugin_id)
            .map(|(id, _)| id.clone())
    }

    pub fn inventory(&self) -> Vec<DynamicCordisInventoryRow> {
        self.inner
            .lock()
            .plugins
            .iter()
            .map(|plugin| DynamicCordisInventoryRow {
                plugin_id: plugin.plugin_id.clone(),
                agent_id: plugin.session_id.clone(),
                packages: plugin
                    .packages
                    .iter()
                    .map(|definition| DynamicCordisInventoryPackage {
                        package_id: definition.package_id.clone(),
                        name: definition.name.clone(),
                        purpose: definition.purpose.clone(),
                        has_host_half: definition.host_code.is_some(),
                        has_client_half: definition.client_code.is_some(),
                    })
                    .collect(),
                current_package_id: plugin.current_package_id.clone(),
                next_package_id: plugin.next_package_id.clone(),
                active_run: plugin.run.as_ref().map(|run| ActiveRun {
                    plugin_run_id: run.plugin_run_id.clone(),
                    package_id: run.package_id.clone(),
                }),
                latest_run: plugin.latest_run.clone(),
            })
            .collect()
    }
}

impl DynamicCordisRegistry {
    /// Define a new plugin or append an immutable package.
    pub fn define(
        &self,
        request: DynamicCordisDefineRequest,
    ) -> anyhow::Result<DynamicCordisDefineReceipt> {
        let name = request.name.trim().to_string();
        let purpose = request.purpose.trim().to_string();
        if name.is_empty() {
            anyhow::bail!("cordis_define needs a non-empty name");
        }
        if purpose.is_empty() {
            anyhow::bail!("cordis_define needs a non-empty purpose");
        }
        if request.code.host.is_none() && request.code.client.is_none() {
            anyhow::bail!("cordis_define needs code.host, code.client, or both");
        }
        let plugin_id = match request.plugin {
            DynamicCordisPluginSelector::New { kind, id_prefix } => {
                if kind != "new" {
                    anyhow::bail!("cordis_define plugin.kind must be new");
                }
                let prefix = id_prefix.trim();
                if prefix.len() < 3
                    || prefix.len() > 6
                    || !prefix.bytes().all(|byte| byte.is_ascii_lowercase())
                {
                    anyhow::bail!(
                        "cordis_define plugin.idPrefix must contain 3–6 lowercase English letters"
                    );
                }
                let id = self.mint_plugin_id(prefix);
                self.add(DynamicPlugin {
                    plugin_id: id.clone(),
                    session_id: request.session_id,
                    packages: Vec::new(),
                    current_package_id: None,
                    next_package_id: None,
                    run: None,
                    latest_run: None,
                    approved_client_packages: HashSet::new(),
                    client_version_updates_approved: false,
                });
                id
            }
            DynamicCordisPluginSelector::Existing { kind, plugin_id } => {
                if kind != "existing" {
                    anyhow::bail!("cordis_define plugin.kind must be existing");
                }
                let owned = self
                    .get(&plugin_id)
                    .is_some_and(|plugin| plugin.session_id == request.session_id);
                if !owned {
                    anyhow::bail!(
                        "no dynamic plugin {plugin_id} in this process — it may have been removed or lost on DSH restart"
                    );
                }
                plugin_id
            }
        };
        let package_id = self.mint_package_id();
        let definition = PackageDefinition {
            package_id: package_id.clone(),
            name: name.clone(),
            purpose: purpose.clone(),
            host_code: request.code.host,
            client_code: request.code.client,
        };
        let has_host_half = definition.host_code.is_some();
        let has_client_half = definition.client_code.is_some();
        self.with_plugin_mut(&plugin_id, |plugin| plugin.packages.push(definition))
            .ok_or_else(|| anyhow::anyhow!("dynamic plugin disappeared during define"))?;
        Ok(DynamicCordisDefineReceipt {
            plugin_id,
            package_id,
            name,
            purpose,
            has_host_half,
            has_client_half,
        })
    }

    pub fn package(&self, plugin_id: &str, package_id: &str) -> Option<PackageDefinition> {
        self.get(plugin_id)?
            .packages
            .iter()
            .find(|definition| definition.package_id == package_id)
            .cloned()
    }

    pub fn create_attempt(
        &self,
        _plugin_id: &str,
        package_id: &str,
        mode: CordisDynamicRunMode,
        has_host: bool,
        has_client: bool,
    ) -> DynamicCordisRunAttempt {
        DynamicCordisRunAttempt {
            plugin_run_id: self.mint_run_id(),
            package_id: package_id.to_string(),
            mode,
            status: "starting-host".into(),
            approval_request_id: None,
            requires_approval: None,
            host: DynamicCordisHalfState {
                status: if has_host { "pending" } else { "absent" }.into(),
                waiting_for: Vec::new(),
                error: None,
            },
            client: DynamicCordisHalfState {
                status: if has_client { "pending" } else { "absent" }.into(),
                waiting_for: Vec::new(),
                error: None,
            },
            error: None,
        }
    }
}
