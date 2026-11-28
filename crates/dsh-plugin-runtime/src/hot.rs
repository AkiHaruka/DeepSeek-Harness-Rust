//! File-system hot watcher with off-thread Luau bytecode precompilation.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{Receiver, channel};
use std::time::Duration;

use mlua::chunk::Compiler;
use notify::{RecursiveMode, Watcher as _};
use tokio::sync::mpsc as async_mpsc;

use crate::machines::PreparedPlugin;
use crate::trust::collect_plugin_snapshot;

#[derive(Debug, Clone)]
pub struct HotNotification {
    pub plugin_id: String,
    pub compiled: Result<PreparedPlugin, String>,
}

/// Off-thread precompiler producing validated Luau bytecode without touching running VMs.
pub fn precompile_plugin_dir(plugin_dir: &Path) -> Result<PreparedPlugin, String> {
    let (files, hash) = collect_plugin_snapshot(plugin_dir);
    let manifest_src = files
        .iter()
        .find(|(p, _)| p == "plugin.toml")
        .map(|(_, b)| b.as_str())
        .ok_or_else(|| format!("missing plugin.toml in {}", plugin_dir.display()))?;
    let (manifest, _) =
        dsh_plugin_spec::parse_manifest(manifest_src).map_err(|e| format!("manifest error: {e}"))?;
    let entry_src = files
        .iter()
        .find(|(p, _)| p == &manifest.entry)
        .map(|(_, b)| b.as_str())
        .ok_or_else(|| format!("missing entry script {:?}", manifest.entry))?;

    let compiler = Compiler::new().set_optimization_level(2);
    let entry_bytecode = compiler
        .compile(entry_src)
        .map_err(|e| format!("Luau compile error in {:?}: {e}", manifest.entry))?;

    Ok(PreparedPlugin {
        files,
        hash,
        entry_bytecode,
    })
}

pub struct HotWatcher {
    _watcher: notify::RecommendedWatcher,
}

impl HotWatcher {
    pub fn spawn(
        roots: Vec<(String, PathBuf)>,
        out_tx: async_mpsc::UnboundedSender<HotNotification>,
    ) -> anyhow::Result<Self> {
        let (fs_tx, fs_rx): (_, Receiver<String>) = channel();
        let watched = roots.clone();
        let mut watcher = notify::recommended_watcher(move |res: notify::Result<notify::Event>| {
            let Ok(event) = res else { return };
            if !(event.kind.is_modify() || event.kind.is_create() || event.kind.is_remove()) {
                return;
            }
            for path in event.paths {
                if let Some((id, _)) = watched.iter().find(|(_, dir)| path.starts_with(dir)) {
                    let _ = fs_tx.send(id.clone());
                }
            }
        })?;

        for (_, dir) in &roots {
            if dir.exists() {
                watcher.watch(dir, RecursiveMode::Recursive)?;
            }
        }

        let dir_map = roots;
        std::thread::Builder::new()
            .name("dsh-luau-hot".to_string())
            .spawn(move || {
                while let Ok(first) = fs_rx.recv() {
                    let mut dirty = HashSet::new();
                    dirty.insert(first);
                    std::thread::sleep(Duration::from_millis(60));
                    while let Ok(more) = fs_rx.try_recv() {
                        dirty.insert(more);
                    }
                    for id in dirty {
                        if let Some((_, dir)) = dir_map.iter().find(|(k, _)| k == &id) {
                            let compiled = precompile_plugin_dir(dir);
                            if out_tx
                                .send(HotNotification {
                                    plugin_id: id,
                                    compiled,
                                })
                                .is_err()
                            {
                                return;
                            }
                        }
                    }
                }
            })?;

        Ok(Self { _watcher: watcher })
    }
}
