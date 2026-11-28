//! Cross-VM capability contracts (`Contracts:Provide`, `Contracts:Use`, `withdraw_owner`).

use std::collections::HashMap;
use std::sync::Arc;

use dsh_tools::ToolsService;
use parking_lot::RwLock;
use serde_json::Value;

pub type ContractMethodFn = Arc<dyn Fn(&str, Value) -> Result<Value, String> + Send + Sync>;

#[derive(Clone)]
pub struct ProvidedContract {
    pub owner: String,
    pub generation: u64,
    pub data: Value,
    pub handler: Option<ContractMethodFn>,
}

/// Shared contract registry allowing one Luau plugin VM to expose data & callable methods
/// to other VMs and cleanly withdrawing them on reload or uninstall.
#[derive(Default)]
pub struct ContractRegistry {
    contracts: RwLock<HashMap<String, ProvidedContract>>,
}

impl ContractRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn generation(&self, id: &str) -> u64 {
        self.contracts
            .read()
            .get(id)
            .map_or(0, |c| c.generation)
    }

    pub fn provide(
        &self,
        id: &str,
        owner: &str,
        vm_gen: u64,
        data: Value,
        handler: Option<ContractMethodFn>,
    ) {
        let mut map = self.contracts.write();
        map.insert(
            id.to_string(),
            ProvidedContract {
                owner: owner.to_string(),
                generation: vm_gen,
                data,
                handler,
            },
        );
    }

    pub fn get(&self, id: &str) -> Option<ProvidedContract> {
        self.contracts.read().get(id).cloned()
    }

    pub fn call(&self, id: &str, method: &str, args: Value) -> Result<Value, String> {
        let entry = self
            .contracts
            .read()
            .get(id)
            .cloned()
            .ok_or_else(|| format!("contract {id:?} is not provided"))?;
        match entry.handler {
            Some(f) => f(method, args),
            None => Err(format!("contract {id:?} exposes no callable methods")),
        }
    }

    /// Withdraw all contracts provided by `owner` unless their `generation == keep_gen`.
    pub fn withdraw_owner(&self, owner: &str, keep_gen: Option<u64>) -> usize {
        let mut map = self.contracts.write();
        let before = map.len();
        map.retain(|_, c| c.owner != owner || Some(c.generation) == keep_gen);
        before - map.len()
    }

    pub fn summary(&self) -> Vec<(String, String, u64)> {
        self.contracts
            .read()
            .iter()
            .map(|(k, v)| (k.clone(), v.owner.clone(), v.generation))
            .collect()
    }
}

pub fn _check_tools_ref(_t: &ToolsService) {}
