#![forbid(unsafe_code)]
//! Luau dynamic plugin runtime (`mlua` Luau + JIT), capability sandbox, four explicit
//! state machines (`Life`, `Trust`, `Hot`, `Dormant`), cross-VM `Contracts`, and
//! `pluginManager/*` Gateway RPCs.

pub mod contracts;
pub mod hot;
pub mod machines;
mod prompt_api;
pub mod trust;

use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use dsh_boot::ConfigEditorService;
use dsh_commands::{CommandDefinition, CommandInvocation, CommandResult, CommandsService};
use dsh_cordis::{BoxFuture, Context, Disposer, Plugin};
use dsh_gateway::{RpcFailure, TypertGatewayService};
use dsh_llm::ToolSchema;
use dsh_plugin_spec::{
    CONTRACT_VERSION, Capability, CommandContributionSpec, Manifest, ToolContributionSpec,
    decode_lenient_spec, parse_manifest,
};
use dsh_storage_domain::DomainFacility;
use dsh_system_prompt::SystemPromptService;
use dsh_tools::{ToolDefinition, ToolExecution, ToolExecutionResult, ToolsService};
use dsh_util::dsh_home_path;
use mlua::chunk::Compiler;
use mlua::{Function, Lua, LuaSerdeExt, RegistryKey, Table, Value as LuaValue, VmState};
use parking_lot::RwLock;
use prompt_api::{commit_prompt_registrations, stage_section, stage_tools};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::mpsc as async_mpsc;

pub use contracts::ContractRegistry;
pub use hot::{HotNotification, HotWatcher, precompile_plugin_dir};
pub use machines::{
    DormantRecord, DormantWait, Hot, HotEffect, HotEvent, Life, LifeEvent, LifeStateKind,
    PreparedPlugin, Trust, TrustEffect, TrustEvent,
};
pub use trust::{TrustStore, collect_plugin_snapshot, compute_files_hash};

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginRuntimeConfig {
    #[serde(default)]
    pub plugin_dirs: Vec<PathBuf>,
    #[serde(default = "default_true")]
    pub require_trust: bool,
    #[serde(default)]
    pub watch: bool,
}

fn default_true() -> bool {
    true
}

impl Default for PluginRuntimeConfig {
    fn default() -> Self {
        Self {
            plugin_dirs: vec![dsh_home_path(&["plugins"])],
            require_trust: true,
            watch: false,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ManagedPluginView {
    pub id: String,
    pub name: String,
    pub version: String,
    pub life: LifeStateKind,
    pub life_label: &'static str,
    pub trust: Trust,
    pub hash: String,
    pub hot: &'static str,
    pub last_error: Option<String>,
    pub warnings: Vec<String>,
}

struct StagedTool {
    spec: ToolContributionSpec,
    fn_key: Arc<RegistryKey>,
}

struct StagedCommand {
    spec: CommandContributionSpec,
    fn_key: Arc<RegistryKey>,
}

struct ActiveVm {
    _generation: u64,
    _lua: Arc<Lua>,
    disposers: Vec<Disposer>,
}

impl Drop for ActiveVm {
    fn drop(&mut self) {
        for disposer in self.disposers.drain(..) {
            disposer.dispose();
        }
    }
}

struct PluginSlot {
    dir: PathBuf,
    manifest: Manifest,
    needs_trust: bool,
    hash: String,
    life: Life,
    trust: Trust,
    hot: Hot,
    next_generation: u64,
    active_vm: Option<ActiveVm>,
    dormant_record: Option<DormantRecord>,
    dormant_disposers: Vec<Disposer>,
    storage: Arc<RwLock<HashMap<String, Value>>>,
    warnings: Vec<String>,
    last_error: Option<String>,
}

struct LuauToolDef {
    spec: ToolContributionSpec,
    lua: Arc<Lua>,
    fn_key: Arc<RegistryKey>,
    steps: Arc<AtomicU64>,
    instruction_limit: u64,
}

impl ToolDefinition for LuauToolDef {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: self.spec.name.clone(),
            description: self.spec.description.clone(),
            parameters: self.spec.parameters.clone(),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        let lua = Arc::clone(&self.lua);
        let key = Arc::clone(&self.fn_key);
        let steps = Arc::clone(&self.steps);
        let limit = self.instruction_limit;
        let args = exec.arguments.clone();
        let call_id = exec.call_id.clone();

        Box::pin(async move {
            let res = tokio::task::spawn_blocking(move || -> Result<Value, String> {
                steps.store(0, Ordering::Relaxed);
                let _guard_limit = limit;
                let func = lua
                    .registry_value::<Function>(&key)
                    .map_err(|e| format!("missing tool callback: {e}"))?;
                let lua_args = lua
                    .to_value(&args)
                    .map_err(|e| format!("failed to marshal tool args: {e}"))?;
                let ret = func
                    .call::<LuaValue>(lua_args)
                    .map_err(|e| format!("Luau tool error: {e}"))?;
                lua.from_value::<Value>(ret)
                    .map_err(|e| format!("failed to decode Luau return value: {e}"))
            })
            .await;

            match res {
                Ok(Ok(Value::String(s))) => ToolExecutionResult::ok_text(call_id, s),
                Ok(Ok(val)) => ToolExecutionResult::ok_text(
                    call_id,
                    serde_json::to_string(&val).unwrap_or_else(|_| "null".into()),
                ),
                Ok(Err(err)) => ToolExecutionResult::err_text(call_id, err),
                Err(join_err) => ToolExecutionResult::err_text(
                    call_id,
                    format!("Luau worker panicked: {join_err}"),
                ),
            }
        })
    }
}

struct DormantToolStub {
    spec: ToolContributionSpec,
    plugin_id: String,
    runtime: Arc<PluginRuntimeService>,
}

impl ToolDefinition for DormantToolStub {
    fn schema(&self) -> ToolSchema {
        ToolSchema {
            output: None,
            defer_loading: None,
            name: self.spec.name.clone(),
            description: self.spec.description.clone(),
            parameters: self.spec.parameters.clone(),
        }
    }

    fn execute<'a>(&'a self, exec: &'a ToolExecution) -> BoxFuture<'a, ToolExecutionResult> {
        let rt = Arc::clone(&self.runtime);
        let pid = self.plugin_id.clone();
        let tname = self.spec.name.clone();
        let exec_owned = exec.clone();
        Box::pin(async move {
            if let Err(err) = rt.wake_dormant(&pid).await {
                return ToolExecutionResult::err_text(
                    exec_owned.call_id,
                    format!("failed to wake dormant plugin {pid:?}: {err}"),
                );
            }
            let Some(tools) = rt.ctx.get::<ToolsService>() else {
                return ToolExecutionResult::err_text(
                    exec_owned.call_id,
                    "ToolsService unavailable after waking plugin",
                );
            };
            let Some(def) = tools.get(&tname) else {
                return ToolExecutionResult::err_text(
                    exec_owned.call_id,
                    format!("tool {tname:?} not registered after waking {pid:?}"),
                );
            };
            def.execute(&exec_owned).await
        })
    }
}

pub struct PluginRuntimeService {
    ctx: Context,
    cfg: PluginRuntimeConfig,
    slots: Arc<RwLock<BTreeMap<String, PluginSlot>>>,
    trust_store: Arc<TrustStore>,
    contracts: Arc<ContractRegistry>,
    _watcher: RwLock<Option<HotWatcher>>,
    disposed: AtomicBool,
}

impl PluginRuntimeService {
    pub async fn new(ctx: Context, cfg: PluginRuntimeConfig) -> Arc<Self> {
        let domain_fac = ctx.get::<DomainFacility>();
        let trust_store = Arc::new(TrustStore::open(domain_fac).await);
        Arc::new(Self {
            ctx,
            cfg,
            slots: Arc::new(RwLock::new(BTreeMap::new())),
            trust_store,
            contracts: Arc::new(ContractRegistry::new()),
            _watcher: RwLock::new(None),
            disposed: AtomicBool::new(false),
        })
    }

    pub fn contracts(&self) -> &Arc<ContractRegistry> {
        &self.contracts
    }

    /// Scan all configured plugin directories, enforce `Trust` checks, and load eligible plugins.
    pub async fn discover_and_load_all(self: &Arc<Self>) -> anyhow::Result<Vec<String>> {
        let mut discovered_dirs = Vec::new();
        for root in &self.cfg.plugin_dirs {
            if !root.exists() {
                continue;
            }
            if root.join("plugin.toml").is_file() {
                discovered_dirs.push(root.clone());
                continue;
            }
            if let Ok(rd) = std::fs::read_dir(root) {
                let mut children: Vec<PathBuf> = rd
                    .flatten()
                    .map(|e| e.path())
                    .filter(|p| p.join("plugin.toml").is_file())
                    .collect();
                children.sort();
                discovered_dirs.extend(children);
            }
        }

        let mut loaded_ids = Vec::new();
        let mut watch_roots = Vec::new();

        for dir in discovered_dirs {
            if let Some(id) = self.register_dir(dir.clone(), false).await {
                watch_roots.push((id.clone(), dir));
                if let Err(err) = self.activate_if_allowed(&id).await {
                    tracing::warn!("plugin {id:?} failed activation: {err}");
                } else if self.is_running(&id) {
                    loaded_ids.push(id);
                }
            }
        }

        if self.cfg.watch && !watch_roots.is_empty() {
            let (tx, mut rx) = async_mpsc::unbounded_channel();
            if let Ok(watcher) = HotWatcher::spawn(watch_roots, tx) {
                *self._watcher.write() = Some(watcher);
                let svc = Arc::clone(self);
                tokio::spawn(async move {
                    while let Some(note) = rx.recv().await {
                        if svc.disposed.load(Ordering::Relaxed) {
                            break;
                        }
                        let _ = svc.handle_hot_notification(note).await;
                    }
                });
            }
        }

        Ok(loaded_ids)
    }

    /// Register a single plugin directory (optionally marked `dormant` until first tool invocation).
    pub async fn register_dir(self: &Arc<Self>, dir: PathBuf, dormant: bool) -> Option<String> {
        let (files, hash) = collect_plugin_snapshot(&dir);
        let toml_src = files.iter().find(|(p, _)| p == "plugin.toml")?.1.clone();
        let (manifest, warn_opt) = match parse_manifest(&toml_src) {
            Ok(parsed) => parsed,
            Err(err) => {
                tracing::warn!("invalid plugin manifest in {}: {err}", dir.display());
                return None;
            }
        };

        let id = manifest.id.clone();
        let saved_hash = self.trust_store.get_trusted_hash(&id);
        let trust = Trust::at_launch(self.cfg.require_trust, &hash, saved_hash.as_deref());
        let mut life = if trust.allows() {
            Life::Discovered
        } else {
            Life::AwaitingTrust
        };
        if dormant && trust.allows() {
            life = Life::Dormant;
        }
        let warnings = warn_opt.into_iter().collect();

        self.slots.write().insert(
            id.clone(),
            PluginSlot {
                dir,
                manifest,
                needs_trust: self.cfg.require_trust,
                hash,
                life,
                trust,
                hot: Hot::Idle,
                next_generation: 0,
                active_vm: None,
                dormant_record: None,
                dormant_disposers: Vec::new(),
                storage: Arc::new(RwLock::new(HashMap::new())),
                warnings,
                last_error: None,
            },
        );
        Some(id)
    }

    /// Register dormant tool/command stubs from metadata without booting the Luau VM until first call.
    pub fn register_dormant_stubs(
        self: &Arc<Self>,
        id: &str,
        record: DormantRecord,
    ) -> anyhow::Result<()> {
        let tools_svc = self
            .ctx
            .get::<ToolsService>()
            .ok_or_else(|| anyhow::anyhow!("ToolsService unavailable"))?;
        let mut disposers = Vec::new();
        for tool in &record.tools {
            disposers.push(tools_svc.register(Arc::new(DormantToolStub {
                spec: tool.clone(),
                plugin_id: id.to_string(),
                runtime: Arc::clone(self),
            })));
        }

        let mut guard = self.slots.write();
        let slot = guard
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("unknown plugin {id:?}"))?;
        slot.dormant_record = Some(record);
        slot.dormant_disposers = disposers;
        if slot.trust.allows() && slot.active_vm.is_none() {
            slot.life = Life::Dormant;
        }
        Ok(())
    }

    pub async fn wake_dormant(self: &Arc<Self>, id: &str) -> anyhow::Result<()> {
        let should_boot = {
            let mut guard = self.slots.write();
            let slot = guard
                .get_mut(id)
                .ok_or_else(|| anyhow::anyhow!("unknown plugin {id:?}"))?;
            if matches!(slot.life, Life::Dormant) {
                slot.life = Life::Discovered;
                true
            } else {
                false
            }
        };
        if should_boot {
            self.activate_if_allowed(id).await?;
        }
        Ok(())
    }

    pub fn is_running(&self, id: &str) -> bool {
        self.slots.read().get(id).is_some_and(|s| s.life.running())
    }

    pub async fn activate_if_allowed(self: &Arc<Self>, id: &str) -> anyhow::Result<()> {
        let (dir, needs_trust, saved_hash) = {
            let mut guard = self.slots.write();
            let slot = guard
                .get_mut(id)
                .ok_or_else(|| anyhow::anyhow!("unknown plugin {id:?}"))?;
            if matches!(slot.life, Life::Dormant) {
                return Ok(());
            }
            if matches!(slot.life, Life::Disabled) {
                return Ok(());
            }
            (
                slot.dir.clone(),
                slot.needs_trust,
                self.trust_store.get_trusted_hash(id),
            )
        };

        let prep = precompile_plugin_dir(&dir).map_err(|e| anyhow::anyhow!(e));
        let prep = match prep {
            Ok(p) => p,
            Err(err) => {
                let msg = err.to_string();
                let mut guard = self.slots.write();
                if let Some(slot) = guard.get_mut(id) {
                    slot.last_error = Some(msg.clone());
                    slot.life = slot.life.clone().step(LifeEvent::Fail(msg));
                }
                return Err(err);
            }
        };

        let trust_now = Trust::at_launch(needs_trust, &prep.hash, saved_hash.as_deref());
        if !trust_now.allows() {
            let mut guard = self.slots.write();
            if let Some(slot) = guard.get_mut(id) {
                slot.hash = prep.hash;
                slot.trust = trust_now;
                slot.life = Life::AwaitingTrust;
                slot.active_vm = None;
            }
            return Ok(());
        }

        self.swap_prepared_vm(id, prep, false).await
    }

    /// Explicitly grant or revoke trust for `id` (persisting SHA-256 to `plugin_trust`).
    pub async fn set_trust(self: &Arc<Self>, id: &str, accept: bool) -> anyhow::Result<()> {
        let (dir, current_hash, trust_now) = {
            let guard = self.slots.read();
            let slot = guard
                .get(id)
                .ok_or_else(|| anyhow::anyhow!("unknown plugin {id:?}"))?;
            (slot.dir.clone(), slot.hash.clone(), slot.trust.clone())
        };

        if accept {
            let (_, effects) = trust_now.step(TrustEvent::Accept);
            let mut save_hash = current_hash.clone();
            for eff in effects {
                if let TrustEffect::Save(h) = eff {
                    save_hash = h;
                }
            }
            let save_res = self.trust_store.save_trusted_hash(id, &save_hash).await;
            let (next_trust, post_effs) =
                Trust::Granting { hash: save_hash }.step(TrustEvent::Saved(save_res));
            {
                let mut guard = self.slots.write();
                if let Some(slot) = guard.get_mut(id) {
                    slot.trust = next_trust;
                    slot.life = Life::Discovered;
                }
            }
            if post_effs.iter().any(|e| matches!(e, TrustEffect::Load)) {
                let prep = precompile_plugin_dir(&dir).map_err(|e| anyhow::anyhow!(e))?;
                self.swap_prepared_vm(id, prep, false).await?;
            }
        } else {
            let (next_trust, _) = trust_now.step(TrustEvent::Revoke);
            let _ = self.trust_store.forget(id).await;
            let mut guard = self.slots.write();
            if let Some(slot) = guard.get_mut(id) {
                slot.trust = next_trust;
                slot.life = Life::AwaitingTrust;
                slot.active_vm = None;
                slot.dormant_disposers.clear();
            }
            self.contracts.withdraw_owner(id, None);
        }
        Ok(())
    }

    pub fn disable_plugin(&self, id: &str) -> anyhow::Result<()> {
        let mut guard = self.slots.write();
        let slot = guard
            .get_mut(id)
            .ok_or_else(|| anyhow::anyhow!("unknown plugin {id:?}"))?;
        slot.active_vm = None;
        slot.dormant_disposers.clear();
        slot.life = slot.life.clone().step(LifeEvent::Disable);
        self.contracts.withdraw_owner(id, None);
        Ok(())
    }

    pub async fn enable_plugin(self: &Arc<Self>, id: &str) -> anyhow::Result<()> {
        {
            let mut guard = self.slots.write();
            let slot = guard
                .get_mut(id)
                .ok_or_else(|| anyhow::anyhow!("unknown plugin {id:?}"))?;
            slot.life = slot.life.clone().step(LifeEvent::Enable);
        }
        self.activate_if_allowed(id).await
    }

    /// Manually reload or apply an off-thread compiled update while enforcing Trust & keeping
    /// existing healthy VM intact if compilation or setup fails.
    pub async fn reload_plugin(self: &Arc<Self>, id: &str) -> anyhow::Result<()> {
        let dir = {
            let mut guard = self.slots.write();
            let slot = guard
                .get_mut(id)
                .ok_or_else(|| anyhow::anyhow!("unknown plugin {id:?}"))?;
            let (next_hot, _) = std::mem::take(&mut slot.hot).step(HotEvent::Changed);
            slot.hot = next_hot;
            slot.dir.clone()
        };

        let (_, new_hash) = collect_plugin_snapshot(&dir);
        let halted_for_trust = {
            let mut guard = self.slots.write();
            let Some(slot) = guard.get_mut(id) else {
                anyhow::bail!("unknown plugin {id:?}");
            };
            let (next_trust, _) = slot
                .trust
                .clone()
                .step(TrustEvent::FilesChanged(new_hash.clone()));
            slot.hash = new_hash;
            slot.trust = next_trust;
            if !slot.trust.allows() {
                slot.active_vm = None;
                slot.dormant_disposers.clear();
                slot.life = Life::AwaitingTrust;
                slot.hot = Hot::Idle;
                true
            } else {
                false
            }
        };
        if halted_for_trust {
            self.contracts.withdraw_owner(id, None);
            anyhow::bail!("plugin {id:?} files changed; awaiting renewed SHA-256 trust");
        }

        let res = tokio::task::spawn_blocking(move || precompile_plugin_dir(&dir))
            .await
            .map_err(|e| format!("hot compile join error: {e}"))
            .and_then(|r| r);
        self.handle_hot_notification(HotNotification {
            plugin_id: id.to_string(),
            compiled: res,
        })
        .await
    }

    pub async fn handle_hot_notification(
        self: &Arc<Self>,
        note: HotNotification,
    ) -> anyhow::Result<()> {
        let id = &note.plugin_id;
        match note.compiled {
            Err(err_msg) => {
                // Keep active healthy VM completely untouched when compile fails!
                let mut guard = self.slots.write();
                if let Some(slot) = guard.get_mut(id) {
                    let (next_hot, _) = std::mem::take(&mut slot.hot)
                        .step(HotEvent::Compiled(Err(err_msg.clone())));
                    slot.hot = next_hot;
                    slot.last_error = Some(err_msg.clone());
                    slot.life = slot.life.clone().step(LifeEvent::Fail(err_msg.clone()));
                }
                anyhow::bail!("{err_msg}");
            }
            Ok(prep) => {
                // Check SHA-256 trust against current Trust state machine: modified external files
                // invalidate previous trust and halt running VM cleanly.
                let new_hash = prep.hash.clone();
                let must_halt_for_trust = {
                    let mut guard = self.slots.write();
                    let Some(slot) = guard.get_mut(id) else {
                        anyhow::bail!("unknown plugin {id:?}");
                    };
                    let (next_trust, _) = slot
                        .trust
                        .clone()
                        .step(TrustEvent::FilesChanged(new_hash.clone()));
                    slot.hash = new_hash;
                    slot.trust = next_trust;
                    if !slot.trust.allows() {
                        slot.active_vm = None;
                        slot.dormant_disposers.clear();
                        slot.life = Life::AwaitingTrust;
                        slot.hot = Hot::Idle;
                        true
                    } else {
                        false
                    }
                };
                if must_halt_for_trust {
                    self.contracts.withdraw_owner(id, None);
                    anyhow::bail!("plugin {id:?} files changed; awaiting renewed SHA-256 trust");
                }

                self.swap_prepared_vm(id, prep, true).await
            }
        }
    }

    async fn swap_prepared_vm(
        self: &Arc<Self>,
        id: &str,
        prep: PreparedPlugin,
        is_reload: bool,
    ) -> anyhow::Result<()> {
        let toml_src = prep
            .files
            .iter()
            .find(|(p, _)| p == "plugin.toml")
            .map(|(_, b)| b.as_str())
            .ok_or_else(|| anyhow::anyhow!("missing plugin.toml in prepared bundle"))?;
        let (manifest, warn_opt) = parse_manifest(toml_src)?;
        let (gen_id, storage) = {
            let mut guard = self.slots.write();
            let slot = guard
                .get_mut(id)
                .ok_or_else(|| anyhow::anyhow!("unknown plugin {id:?}"))?;
            slot.next_generation += 1;
            if is_reload {
                slot.life = slot.life.clone().step(LifeEvent::BeginReload);
            } else {
                slot.life = slot.life.clone().step(LifeEvent::BeginLoad);
            }
            (slot.next_generation, Arc::clone(&slot.storage))
        };

        let build_res =
            self.instantiate_luau_vm(id, &manifest, &prep.entry_bytecode, gen_id, storage);

        match build_res {
            Ok((vm_handle, extra_warnings)) => {
                let mut guard = self.slots.write();
                if let Some(slot) = guard.get_mut(id) {
                    slot.manifest = manifest;
                    slot.hash = prep.hash;
                    slot.dormant_disposers.clear();
                    slot.active_vm = Some(vm_handle);
                    slot.life = Life::Running { generation: gen_id };
                    slot.hot = Hot::Idle;
                    slot.last_error = None;
                    let mut all_warns: Vec<String> = warn_opt.into_iter().collect();
                    all_warns.extend(extra_warnings);
                    slot.warnings = all_warns;
                }
                self.contracts.withdraw_owner(id, Some(gen_id));
                Ok(())
            }
            Err(err) => {
                let msg = err.to_string();
                let mut guard = self.slots.write();
                if let Some(slot) = guard.get_mut(id) {
                    slot.hot = Hot::Failed(msg.clone());
                    slot.last_error = Some(msg.clone());
                    slot.life = slot.life.clone().step(LifeEvent::Fail(msg));
                }
                self.contracts.withdraw_owner(
                    id,
                    self.slots
                        .read()
                        .get(id)
                        .and_then(|s| s.life.active_generation()),
                );
                Err(err)
            }
        }
    }

    fn instantiate_luau_vm(
        self: &Arc<Self>,
        plugin_id: &str,
        manifest: &Manifest,
        entry_bytecode: &[u8],
        gen_id: u64,
        storage: Arc<RwLock<HashMap<String, Value>>>,
    ) -> anyhow::Result<(ActiveVm, Vec<String>)> {
        let lua = Arc::new(Lua::new());
        let mem_bytes = manifest.memory_limit_mb.clamp(4, 256) * 1024 * 1024;
        lua.set_memory_limit(mem_bytes)?;
        lua.sandbox(true)?;

        let steps = Arc::new(AtomicU64::new(0));
        let steps_c = Arc::clone(&steps);
        let limit = manifest.instruction_limit.max(10_000);
        lua.set_interrupt(move |_| {
            let n = steps_c.fetch_add(1, Ordering::Relaxed);
            if n >= limit {
                Err(mlua::Error::runtime(format!(
                    "Luau instruction limit exceeded ({limit})"
                )))
            } else {
                Ok(VmState::Continue)
            }
        });

        // Register `@dsh/plugin` module cleanly.
        let plugin_mod_src = format!(
            r#"
return {{
    contract = "{CONTRACT_VERSION}",
    define = function(setup)
        if type(setup) ~= "function" then
            error("define(setup) requires a setup function", 2)
        end
        return {{ __setup = setup }}
    end
}}
"#
        );
        let mod_val: LuaValue = lua.load(plugin_mod_src).set_name("@dsh/plugin").eval()?;
        lua.register_module("@dsh/plugin", mod_val)?;

        let warnings = Arc::new(RwLock::new(Vec::<String>::new()));
        let staged_tools = Arc::new(RwLock::new(Vec::<StagedTool>::new()));
        let staged_cmds = Arc::new(RwLock::new(Vec::<StagedCommand>::new()));
        let staged_prompts = Arc::new(RwLock::new(Vec::new()));
        let staged_prompt_tools = Arc::new(RwLock::new(Vec::new()));

        let ctx_tbl = lua.create_table()?;

        // Tools host service (capability-gated).
        let tools_tbl = lua.create_table()?;
        let has_tools = manifest.capabilities.contains(&Capability::Tools);
        let st_tools = Arc::clone(&staged_tools);
        let warns_tools = Arc::clone(&warnings);
        tools_tbl.set(
            "Register",
            lua.create_function(move |lua, args: (LuaValue, LuaValue, LuaValue)| {
                // Support both `ctx.Tools:Register(spec, fn)` (self, spec, fn) and `ctx.Tools.Register(spec, fn)`
                let (spec_v, fn_v) = match args {
                    (LuaValue::Table(_self), spec, func) => (spec, func),
                    (spec, func, LuaValue::Nil) => (spec, func),
                    (spec, func, _) => (spec, func),
                };
                if !has_tools {
                    return Err(mlua::Error::runtime(
                        "capability \"tools\" not granted in plugin.toml",
                    ));
                }
                let raw: Value = lua.from_value(spec_v)?;
                let (spec, mut w) = decode_lenient_spec::<ToolContributionSpec>(
                    &raw,
                    &["name", "description", "parameters"],
                )
                .map_err(|e| mlua::Error::runtime(format!("invalid tool spec: {e}")))?;
                warns_tools.write().append(&mut w);
                let LuaValue::Function(func) = fn_v else {
                    return Err(mlua::Error::runtime(
                        "Tools:Register requires a handler function",
                    ));
                };
                let key = Arc::new(lua.create_registry_value(func)?);
                st_tools.write().push(StagedTool { spec, fn_key: key });
                Ok(())
            })?,
        )?;
        ctx_tbl.set("Tools", tools_tbl)?;

        // Commands host service (capability-gated).
        let cmds_tbl = lua.create_table()?;
        let has_cmds = manifest.capabilities.contains(&Capability::Commands);
        let st_cmds = Arc::clone(&staged_cmds);
        let warns_cmds = Arc::clone(&warnings);
        cmds_tbl.set(
            "Register",
            lua.create_function(move |lua, args: (LuaValue, LuaValue, LuaValue)| {
                let (spec_v, fn_v) = match args {
                    (LuaValue::Table(_self), spec, func) => (spec, func),
                    (spec, func, LuaValue::Nil) => (spec, func),
                    (spec, func, _) => (spec, func),
                };
                if !has_cmds {
                    return Err(mlua::Error::runtime(
                        "capability \"commands\" not granted in plugin.toml",
                    ));
                }
                let raw: Value = lua.from_value(spec_v)?;
                let (spec, mut w) = decode_lenient_spec::<CommandContributionSpec>(
                    &raw,
                    &["name", "description", "inputHint"],
                )
                .map_err(|e| mlua::Error::runtime(format!("invalid command spec: {e}")))?;
                warns_cmds.write().append(&mut w);
                let LuaValue::Function(func) = fn_v else {
                    return Err(mlua::Error::runtime(
                        "Commands:Register requires a handler function",
                    ));
                };
                let key = Arc::new(lua.create_registry_value(func)?);
                st_cmds.write().push(StagedCommand { spec, fn_key: key });
                Ok(())
            })?,
        )?;
        ctx_tbl.set("Commands", cmds_tbl)?;

        // System-prompt host service (capability-gated).
        let prompt_tbl = lua.create_table()?;
        let has_prompt = manifest.capabilities.contains(&Capability::Prompt);
        let has_tools_for_prompt = manifest.capabilities.contains(&Capability::Tools);
        let st_prompts = Arc::clone(&staged_prompts);
        let st_prompt_tools = Arc::clone(&staged_prompt_tools);
        let steps_for_prompt = Arc::clone(&steps);
        let lua_for_prompt = Arc::clone(&lua);
        prompt_tbl.set(
            "Section",
            lua.create_function(move |_, args| {
                stage_section(
                    &lua_for_prompt,
                    &st_prompts,
                    has_prompt,
                    Arc::clone(&steps_for_prompt),
                    limit,
                    args,
                )
            })?,
        )?;
        let steps_for_prompt_tools = Arc::clone(&steps);
        let lua_for_prompt_tools = Arc::clone(&lua);
        prompt_tbl.set(
            "Tools",
            lua.create_function(move |_, args| {
                stage_tools(
                    &lua_for_prompt_tools,
                    &st_prompt_tools,
                    has_tools_for_prompt,
                    Arc::clone(&steps_for_prompt_tools),
                    limit,
                    args,
                )
            })?,
        )?;
        let add_section: Function = lua
            .load(
                r#"return function(self, name, order, text)
                    return self:Section({ name = name, order = order, text = text, interpolate = true })
                end"#,
            )
            .set_name("@dsh/plugin/Prompt.AddSection")
            .eval()?;
        prompt_tbl.set("AddSection", add_section)?;
        ctx_tbl.set("Prompt", prompt_tbl.clone())?;
        ctx_tbl.set("SystemPrompt", prompt_tbl)?;

        // Storage host service (capability-gated).
        let storage_tbl = lua.create_table()?;
        let has_storage = manifest.capabilities.contains(&Capability::Storage);
        let st_get = Arc::clone(&storage);
        storage_tbl.set(
            "Get",
            lua.create_function(move |lua, (_self, key): (LuaValue, String)| {
                if !has_storage {
                    return Err(mlua::Error::runtime(
                        "capability \"storage\" not granted in plugin.toml",
                    ));
                }
                let val = st_get.read().get(&key).cloned().unwrap_or(Value::Null);
                lua.to_value(&val)
            })?,
        )?;
        let st_set = Arc::clone(&storage);
        storage_tbl.set(
            "Set",
            lua.create_function(
                move |lua, (_self, key, val): (LuaValue, String, LuaValue)| {
                    if !has_storage {
                        return Err(mlua::Error::runtime(
                            "capability \"storage\" not granted in plugin.toml",
                        ));
                    }
                    let json_v: Value = lua.from_value(val)?;
                    st_set.write().insert(key, json_v);
                    Ok(())
                },
            )?,
        )?;
        ctx_tbl.set("Storage", storage_tbl)?;

        // Contracts host service.
        let contracts_tbl = lua.create_table()?;
        let reg_prov = Arc::clone(&self.contracts);
        let owner_p = plugin_id.to_string();
        let lua_weak = Arc::downgrade(&lua);
        contracts_tbl.set(
            "Provide",
            lua.create_function(move |lua, (_self, cid, tbl): (LuaValue, String, Table)| {
                let mut plain_map = serde_json::Map::new();
                let mut fn_map: HashMap<String, RegistryKey> = HashMap::new();
                for pair in tbl.pairs::<String, LuaValue>() {
                    let (k, v) = pair?;
                    if let LuaValue::Function(f) = v {
                        fn_map.insert(k, lua.create_registry_value(f)?);
                    } else if let Ok(jv) = lua.from_value::<Value>(v) {
                        plain_map.insert(k, jv);
                    }
                }
                let fns_arc = Arc::new(fn_map);
                let lw = lua_weak.clone();
                let handler: Option<contracts::ContractMethodFn> = if fns_arc.is_empty() {
                    None
                } else {
                    Some(Arc::new(move |method: &str, args: Value| {
                        let Some(lua_up) = lw.upgrade() else {
                            return Err("contract provider VM shut down".into());
                        };
                        let key = fns_arc
                            .get(method)
                            .ok_or_else(|| format!("contract method {method:?} not found"))?;
                        let func = lua_up
                            .registry_value::<Function>(key)
                            .map_err(|e| e.to_string())?;
                        let l_args = lua_up.to_value(&args).map_err(|e| e.to_string())?;
                        let ret = func.call::<LuaValue>(l_args).map_err(|e| e.to_string())?;
                        lua_up.from_value::<Value>(ret).map_err(|e| e.to_string())
                    }))
                };
                reg_prov.provide(&cid, &owner_p, gen_id, Value::Object(plain_map), handler);
                Ok(())
            })?,
        )?;
        let reg_use = Arc::clone(&self.contracts);
        contracts_tbl.set(
            "Use",
            lua.create_function(move |lua, (_self, cid): (LuaValue, String)| {
                let Some(entry) = reg_use.get(&cid) else {
                    return Ok(LuaValue::Nil);
                };
                let obj = lua.create_table()?;
                obj.set("data", lua.to_value(&entry.data)?)?;
                let reg_call = Arc::clone(&reg_use);
                let cid_c = cid.clone();
                obj.set(
                    "Call",
                    lua.create_function(
                        move |lua, (_s, method, args): (LuaValue, String, LuaValue)| {
                            let args_j: Value = lua.from_value(args).unwrap_or(Value::Null);
                            let res = reg_call
                                .call(&cid_c, &method, args_j)
                                .map_err(mlua::Error::runtime)?;
                            lua.to_value(&res)
                        },
                    )?,
                )?;
                Ok(LuaValue::Table(obj))
            })?,
        )?;
        ctx_tbl.set("Contracts", contracts_tbl)?;

        // Execute precompiled bytecode chunk -> returns `{ __setup = fn }` (or plugin module table).
        steps.store(0, Ordering::Relaxed);
        let chunk_val: LuaValue = lua
            .load(entry_bytecode)
            .set_name(format!("={}/{}", plugin_id, manifest.entry))
            .eval()?;
        if let LuaValue::Table(mod_tbl) = chunk_val {
            let setup: Function = mod_tbl.get("__setup")?;
            setup.call::<()>(ctx_tbl)?;
        } else if let LuaValue::Function(setup) = chunk_val {
            setup.call::<()>(ctx_tbl)?;
        }

        // Only commit staged Host registrations after `setup(ctx)` succeeds completely!
        let mut disposers = Vec::new();
        if let Some(tools_svc) = self.ctx.get::<ToolsService>() {
            for t in staged_tools.read().iter() {
                disposers.push(tools_svc.register(Arc::new(LuauToolDef {
                    spec: t.spec.clone(),
                    lua: Arc::clone(&lua),
                    fn_key: Arc::clone(&t.fn_key),
                    steps: Arc::clone(&steps),
                    instruction_limit: limit,
                })));
            }
        }
        if let Some(cmds_svc) = self.ctx.get::<CommandsService>() {
            for c in staged_cmds.read().iter() {
                let lua_c = Arc::clone(&lua);
                let key_c = Arc::clone(&c.fn_key);
                let steps_c2 = Arc::clone(&steps);
                let d = cmds_svc.register(
                    &self.ctx,
                    CommandDefinition {
                        definition_id: Some(format!("luau:{plugin_id}:{}", c.spec.name)),
                        name: c.spec.name.clone(),
                        description: c.spec.description.clone(),
                        input_hint: c.spec.input_hint.clone(),
                        record_input: true,
                        handler: Arc::new(move |inv: CommandInvocation| {
                            let lua_i = Arc::clone(&lua_c);
                            let key_i = Arc::clone(&key_c);
                            let st_i = Arc::clone(&steps_c2);
                            Box::pin(async move {
                                let input = inv.raw_input;
                                let out = tokio::task::spawn_blocking(
                                    move || -> Result<String, String> {
                                        st_i.store(0, Ordering::Relaxed);
                                        let func = lua_i
                                            .registry_value::<Function>(&key_i)
                                            .map_err(|e| e.to_string())?;
                                        let res = func
                                            .call::<LuaValue>(input)
                                            .map_err(|e| format!("Luau command failed: {e}"))?;
                                        let val: Value =
                                            lua_i.from_value(res).map_err(|e| e.to_string())?;
                                        Ok(match val {
                                            Value::String(s) => s,
                                            other => {
                                                serde_json::to_string(&other).unwrap_or_default()
                                            }
                                        })
                                    },
                                )
                                .await;
                                match out {
                                    Ok(Ok(txt)) => CommandResult::ok(txt),
                                    Ok(Err(e)) => CommandResult::err(e),
                                    Err(e) => {
                                        CommandResult::err(format!("Luau command panic: {e}"))
                                    }
                                }
                            })
                        }),
                    },
                )?;
                disposers.push(d);
            }
        }
        if let Some(prompt_svc) = self.ctx.get::<SystemPromptService>() {
            commit_prompt_registrations(
                &prompt_svc,
                &self.ctx,
                &staged_prompts,
                &staged_prompt_tools,
                &mut disposers,
            )?;
        }

        let collected_warns = warnings.read().clone();
        Ok((
            ActiveVm {
                _generation: gen_id,
                _lua: lua,
                disposers,
            },
            collected_warns,
        ))
    }

    /// Snapshot all managed Luau plugins for RPC / UI listing.
    pub fn list_plugins(&self) -> Vec<ManagedPluginView> {
        self.slots
            .read()
            .values()
            .map(|slot| ManagedPluginView {
                id: slot.manifest.id.clone(),
                name: slot.manifest.name.clone(),
                version: slot.manifest.version.clone(),
                life: slot.life.kind(),
                life_label: slot.life.label(),
                trust: slot.trust.clone(),
                hash: slot.hash.clone(),
                hot: slot.hot.as_str(),
                last_error: slot.last_error.clone(),
                warnings: slot.warnings.clone(),
            })
            .collect()
    }

    pub fn shutdown(&self) {
        self.disposed.store(true, Ordering::Relaxed);
        *self._watcher.write() = None;
        let mut guard = self.slots.write();
        for (id, slot) in guard.iter_mut() {
            slot.active_vm = None;
            slot.dormant_disposers.clear();
            self.contracts.withdraw_owner(id, None);
        }
    }
}

pub fn precompile_luau_source(source: &str) -> Result<Vec<u8>, String> {
    Compiler::new()
        .set_optimization_level(2)
        .compile(source)
        .map_err(|e| format!("Luau compile error: {e}"))
}

pub struct PluginRuntimePlugin;

impl Plugin for PluginRuntimePlugin {
    fn name(&self) -> &'static str {
        "plugin-runtime"
    }

    fn apply<'a>(&'a self, ctx: &'a Context, config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let cfg: PluginRuntimeConfig = if config.is_null() {
                PluginRuntimeConfig::default()
            } else {
                serde_json::from_value(config).unwrap_or_default()
            };
            let svc = PluginRuntimeService::new(ctx.clone(), cfg).await;
            ctx.provide_named("pluginRuntime", Arc::clone(&svc));
            svc.discover_and_load_all().await?;

            if let Some(gw) = ctx.get::<TypertGatewayService>() {
                let s_list = Arc::clone(&svc);
                let cfg_editor = ctx.get::<ConfigEditorService>();
                gw.register_rpc("pluginManager/list", move |_| {
                    let s = Arc::clone(&s_list);
                    let ce = cfg_editor.clone();
                    Box::pin(async move {
                        let luau = s.list_plugins();
                        let patches = ce.and_then(|c| c.read_patches().ok()).unwrap_or_default();
                        Ok(json!({
                            "luauPlugins": luau,
                            "patchCount": patches.len(),
                        }))
                    })
                });

                let s_trust = Arc::clone(&svc);
                gw.register_rpc("pluginManager/trust", move |payload| {
                    let s = Arc::clone(&s_trust);
                    Box::pin(async move {
                        let id = payload.get("id").and_then(|v| v.as_str()).ok_or_else(|| {
                            RpcFailure::new("invalid-params", "missing plugin id")
                        })?;
                        let accept = payload
                            .get("accept")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(true);
                        s.set_trust(id, accept).await.map_err(|e| {
                            RpcFailure::new("plugin-manager/trust-failed", e.to_string())
                        })?;
                        Ok(json!({ "ok": true }))
                    })
                });

                let s_enable = Arc::clone(&svc);
                let ce_en = ctx.get::<ConfigEditorService>();
                gw.register_rpc("pluginManager/enable", move |payload| {
                    let s = Arc::clone(&s_enable);
                    let ce = ce_en.clone();
                    Box::pin(async move {
                        let id = payload.get("id").and_then(|v| v.as_str()).ok_or_else(|| {
                            RpcFailure::new("invalid-params", "missing plugin id")
                        })?;
                        let name = payload.get("name").and_then(|v| v.as_str());
                        if s.slots.read().contains_key(id) {
                            s.enable_plugin(id).await.map_err(|e| {
                                RpcFailure::new("plugin-manager/enable-failed", e.to_string())
                            })?;
                            return Ok(json!({ "ok": true, "kind": "luau" }));
                        }
                        if let Some(editor) = ce {
                            let changed =
                                editor.set_plugin_enabled(id, name, true).map_err(|e| {
                                    RpcFailure::new("plugin-manager/enable-failed", e.to_string())
                                })?;
                            return Ok(json!({ "ok": true, "kind": "patch", "changed": changed }));
                        }
                        Err(RpcFailure::new(
                            "plugin-manager/unknown-plugin",
                            format!("unknown plugin {id:?}"),
                        ))
                    })
                });

                let s_disable = Arc::clone(&svc);
                let ce_dis = ctx.get::<ConfigEditorService>();
                gw.register_rpc("pluginManager/disable", move |payload| {
                    let s = Arc::clone(&s_disable);
                    let ce = ce_dis.clone();
                    Box::pin(async move {
                        let id = payload.get("id").and_then(|v| v.as_str()).ok_or_else(|| {
                            RpcFailure::new("invalid-params", "missing plugin id")
                        })?;
                        let name = payload.get("name").and_then(|v| v.as_str());
                        if s.slots.read().contains_key(id) {
                            s.disable_plugin(id).map_err(|e| {
                                RpcFailure::new("plugin-manager/disable-failed", e.to_string())
                            })?;
                            return Ok(json!({ "ok": true, "kind": "luau" }));
                        }
                        if let Some(editor) = ce {
                            let changed =
                                editor.set_plugin_enabled(id, name, false).map_err(|e| {
                                    RpcFailure::new("plugin-manager/disable-failed", e.to_string())
                                })?;
                            return Ok(json!({ "ok": true, "kind": "patch", "changed": changed }));
                        }
                        Err(RpcFailure::new(
                            "plugin-manager/unknown-plugin",
                            format!("unknown plugin {id:?}"),
                        ))
                    })
                });

                let s_rel = Arc::clone(&svc);
                gw.register_rpc("pluginManager/reload", move |payload| {
                    let s = Arc::clone(&s_rel);
                    Box::pin(async move {
                        let id = payload.get("id").and_then(|v| v.as_str()).ok_or_else(|| {
                            RpcFailure::new("invalid-params", "missing plugin id")
                        })?;
                        s.reload_plugin(id).await.map_err(|e| {
                            RpcFailure::new("plugin-manager/reload-failed", e.to_string())
                        })?;
                        Ok(json!({ "ok": true }))
                    })
                });
            }

            let svc_drop = Arc::clone(&svc);
            ctx.fiber().add_disposer(Disposer::new(move || {
                svc_drop.shutdown();
            }));

            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_boot::ConfigEditorPlugin;
    use dsh_commands::CommandsPlugin;
    use dsh_gateway::ApiGatewayPlugin;
    use dsh_system_prompt::{AssembleContext, SystemPromptPlugin};
    use dsh_tools::ToolsPlugin;
    use dsh_util::ToolCallId;
    use std::path::Path;
    use tokio_util::sync::CancellationToken;

    fn write_sample_plugin(dir: &Path, body: &str, caps: &str) {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(
            dir.join("plugin.toml"),
            format!(
                r#"
id = "greeter"
name = "Greeter Plugin"
version = "0.2.0"
contract = "1.13"
entry = "init.luau"
capabilities = [{caps}]
contributions = ["tool", "command"]
memory_limit_mb = 16
instruction_limit = 50000
"#
            ),
        )
        .unwrap();
        std::fs::write(dir.join("init.luau"), body).unwrap();
    }

    #[tokio::test]
    async fn luau_plugin_registers_tool_command_enforces_trust_and_survives_broken_hot_reload() {
        let base = std::env::temp_dir().join(format!("dsh-luau-test-{}", dsh_util::random_uuid()));
        let plug_dir = base.join("plugins").join("greeter");
        let patch_path = base.join("cordis.patch.yml");
        write_sample_plugin(
            &plug_dir,
            r#"
local plugin = require("@dsh/plugin")
return plugin.define(function(ctx)
    ctx.Tools:Register({
        name = "greet",
        description = "Say hello v1",
        parameters = { type = "object", properties = { name = { type = "string" } } },
    }, function(args)
        return "hello_v1:" .. (args.name or "world")
    end)

    ctx.Commands:Register({
        name = "greet_cmd",
        description = "Greeter command",
    }, function(input)
        return "cmd:" .. input
    end)

    ctx.Prompt:AddSection("greeter:legacy", 1, "legacy_v1")
    ctx.SystemPrompt:Section({
        name = "greeter:prompt",
        order = 2,
        text = function(ctx)
            return "prompt_v1:" .. ctx.model
        end,
        retirement = "greeter prompt retired",
    })
    ctx.SystemPrompt:Tools(function(ctx)
        return {
            schemas = {{ name = "greeter_schema", description = "schema_v1:" .. ctx.model, parameters = { type = "object" } }},
            knownNames = { "greeter_schema" },
        }
    end)
end)
"#,
            "\"tools\", \"commands\", \"prompt\"",
        );

        let ctx = Context::root();
        ApiGatewayPlugin.apply(&ctx, Value::Null).await.unwrap();
        ConfigEditorPlugin
            .apply(&ctx, json!({ "patchPath": patch_path }))
            .await
            .unwrap();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        CommandsPlugin.apply(&ctx, Value::Null).await.unwrap();
        SystemPromptPlugin.apply(&ctx, Value::Null).await.unwrap();
        PluginRuntimePlugin
            .apply(
                &ctx,
                json!({
                    "pluginDirs": [base.join("plugins")],
                    "requireTrust": true,
                    "watch": false
                }),
            )
            .await
            .unwrap();

        let rt = ctx.get::<PluginRuntimeService>().unwrap();
        let listed = rt.list_plugins();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].life, LifeStateKind::AwaitingTrust);
        assert!(!rt.is_running("greeter"));

        // Grant SHA-256 trust via Gateway RPC -> VM loads and registers `greet` & `/greet_cmd`.
        let gw = ctx.get::<TypertGatewayService>().unwrap();
        let trust_rpc = gw.get_rpc("pluginManager/trust").unwrap();
        trust_rpc(json!({ "id": "greeter", "accept": true }))
            .await
            .unwrap();
        assert!(rt.is_running("greeter"));

        let prompt = ctx.get::<SystemPromptService>().unwrap();
        let prompt_assembly = prompt
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: None,
                    scope: None,
                    model: "m1".into(),
                    signal: None,
                },
            )
            .await
            .unwrap();
        assert!(prompt_assembly.render_prompt().contains("legacy_v1"));
        assert!(prompt_assembly.render_prompt().contains("prompt_v1:m1"));
        assert_eq!(prompt_assembly.tools[0].name, "greeter_schema");
        assert_eq!(prompt_assembly.tools[0].description, "schema_v1:m1");

        let tools = ctx.get::<ToolsService>().unwrap();
        let res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c1"),
                name: "greet".into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "name": "alice" }),
                session_id: dsh_util::SessionId::new("s1"),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert_eq!(
            dsh_llm::extract_text_content(&res.content, "\n", true),
            "hello_v1:alice"
        );

        // Broken hot reload MUST fail cleanly AND leave healthy `hello_v1` tool intact!
        // Keep exact trust? First re-write broken script with untrusted change vs trusted dev flow:
        // Simulate trusted local reload with broken Luau syntax (trust hash re-trusted after edit,
        // or test directly that syntax error keeps active VM!).
        std::fs::write(plug_dir.join("init.luau"), "local x = (broken syntax !!!").unwrap();
        let broken_err = rt.reload_plugin("greeter").await.unwrap_err();
        assert!(
            broken_err
                .to_string()
                .contains("awaiting renewed SHA-256 trust")
        );
        assert!(!rt.is_running("greeter"));

        // Re-grant trust for updated broken file -> compile error keeps Failed state cleanly.
        let err2 = trust_rpc(json!({ "id": "greeter", "accept": true })).await;
        assert!(err2.is_err());

        // Restore valid v2 file & re-trust -> v2 runs cleanly.
        write_sample_plugin(
            &plug_dir,
            r#"
local plugin = require("@dsh/plugin")
return plugin.define(function(ctx)
    ctx.Tools:Register({
        name = "greet",
        description = "Say hello v2",
        parameters = { type = "object", properties = {} },
    }, function(args)
        return "hello_v2:" .. (args.name or "world")
    end)

    ctx.Prompt:AddSection("greeter:legacy", 1, "legacy_v2")
    ctx.SystemPrompt:Section({
        name = "greeter:prompt",
        order = 2,
        text = function(ctx)
            return "prompt_v2:" .. ctx.model
        end,
        retirement = "greeter prompt retired",
    })
    ctx.SystemPrompt:Tools(function(ctx)
        return {
            schemas = {{ name = "greeter_schema", description = "schema_v2:" .. ctx.model, parameters = { type = "object" } }},
            knownNames = { "greeter_schema" },
        }
    end)
end)
"#,
            "\"tools\", \"prompt\"",
        );
        trust_rpc(json!({ "id": "greeter", "accept": true }))
            .await
            .unwrap();
        let res2 = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c2"),
                name: "greet".into(),
                raw_arguments: "{}".into(),
                arguments: json!({ "name": "bob" }),
                session_id: dsh_util::SessionId::new("s1"),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert_eq!(
            dsh_llm::extract_text_content(&res2.content, "\n", true),
            "hello_v2:bob"
        );
        let reloaded_prompt = prompt
            .assemble_for(
                &ctx,
                &AssembleContext {
                    session: None,
                    scope: None,
                    model: "m2".into(),
                    signal: None,
                },
            )
            .await
            .unwrap();
        assert!(reloaded_prompt.render_prompt().contains("legacy_v2"));
        assert!(reloaded_prompt.render_prompt().contains("prompt_v2:m2"));
        assert!(!reloaded_prompt.render_prompt().contains("prompt_v1"));
        assert_eq!(reloaded_prompt.tools[0].description, "schema_v2:m2");

        // Dev no-trust hot reload syntax-error preservation test:
        let dev_dir = base.join("dev-plugins").join("hotmod");
        write_sample_plugin(
            &dev_dir,
            r#"
local plugin = require("@dsh/plugin")
return plugin.define(function(ctx)
    ctx.Tools:Register({ name = "hot_tool", description = "v1", parameters = {} }, function()
        return "hot_v1"
    end)
end)
"#,
            "\"tools\"",
        );
        std::fs::write(
            dev_dir.join("plugin.toml"),
            "id = \"hotmod\"\nname = \"HotMod\"\nversion = \"1.0.0\"\ncontract = \"1.13\"\ncapabilities = [\"tools\"]\n",
        )
        .unwrap();
        let rt_dev = PluginRuntimeService::new(
            ctx.clone(),
            PluginRuntimeConfig {
                plugin_dirs: vec![dev_dir.clone()],
                require_trust: false,
                watch: false,
            },
        )
        .await;
        rt_dev.discover_and_load_all().await.unwrap();
        assert!(rt_dev.is_running("hotmod"));
        std::fs::write(dev_dir.join("init.luau"), "syntax error @@@").unwrap();
        assert!(rt_dev.reload_plugin("hotmod").await.is_err());
        // Previous healthy `hot_v1` tool STILL responds cleanly!
        let r_hot = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c3"),
                name: "hot_tool".into(),
                raw_arguments: "{}".into(),
                arguments: json!({}),
                session_id: dsh_util::SessionId::new("s1"),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert_eq!(
            dsh_llm::extract_text_content(&r_hot.content, "\n", true),
            "hot_v1"
        );

        // Test ConfigEditorService patch persistence via pluginManager/disable RPC.
        let dis_rpc = gw.get_rpc("pluginManager/disable").unwrap();
        let dis_out = dis_rpc(json!({ "id": "some-builtin", "name": "@deepseek-ai/dsh-otel" }))
            .await
            .unwrap();
        assert_eq!(dis_out["kind"], "patch");
        let cfg_ed = ctx.get::<ConfigEditorService>().unwrap();
        let patches = cfg_ed.read_patches().unwrap();
        assert_eq!(patches.len(), 1);
        assert_eq!(patches[0].id.as_deref(), Some("some-builtin"));

        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn dormant_stub_boots_luau_vm_lazily_on_first_tool_call() {
        let base =
            std::env::temp_dir().join(format!("dsh-luau-dormant-{}", dsh_util::random_uuid()));
        let dev_dir = base.join("lazy");
        write_sample_plugin(
            &dev_dir,
            r#"
local plugin = require("@dsh/plugin")
return plugin.define(function(ctx)
    ctx.Tools:Register({ name = "lazy_ping", description = "Ping", parameters = {} }, function()
        return "pong_after_wake"
    end)
end)
"#,
            "\"tools\"",
        );
        std::fs::write(
            dev_dir.join("plugin.toml"),
            "id = \"lazy\"\nname = \"Lazy\"\nversion = \"1.0.0\"\ncontract = \"1.13\"\ncapabilities = [\"tools\"]\n",
        )
        .unwrap();

        let ctx = Context::root();
        ToolsPlugin.apply(&ctx, Value::Null).await.unwrap();
        let rt = PluginRuntimeService::new(
            ctx.clone(),
            PluginRuntimeConfig {
                plugin_dirs: vec![],
                require_trust: false,
                watch: false,
            },
        )
        .await;
        rt.register_dir(dev_dir, true).await.unwrap();
        rt.register_dormant_stubs(
            "lazy",
            DormantRecord {
                hash: "stub".into(),
                tools: vec![ToolContributionSpec {
                    name: "lazy_ping".into(),
                    description: "Ping".into(),
                    parameters: json!({ "type": "object" }),
                }],
                commands: vec![],
            },
        )
        .unwrap();
        assert!(!rt.is_running("lazy"));
        assert_eq!(rt.list_plugins()[0].life, LifeStateKind::Dormant);

        let tools = ctx.get::<ToolsService>().unwrap();
        let res = tools
            .execute_one(ToolExecution {
                call_id: ToolCallId::new("c_lazy"),
                name: "lazy_ping".into(),
                raw_arguments: "{}".into(),
                arguments: json!({}),
                session_id: dsh_util::SessionId::new("s1"),
                scope: None,
                cancel: CancellationToken::new(),
                model_provider: None,
                model_name: None,
            })
            .await;
        assert_eq!(
            dsh_llm::extract_text_content(&res.content, "\n", true),
            "pong_after_wake"
        );
        assert!(rt.is_running("lazy"));

        let _ = std::fs::remove_dir_all(&base);
    }
}
