//! Asset batches for a built Web shell paired with its upstream Host boot manifest.

use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
};

use anyhow::{Context as _, ensure};
use axum::{
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::Value;

use crate::static_files::{ClientPackagesIndex, serve_bytes_with_etag};

const MODULES: &str = "@deepseek-ai/dsh-client-modules";
const QUEUE: &str = r#"<script>(()=>{
const pendingQueue=[];
window.__ModuleLoader__={
  mode:"queue",
  pendingQueue,
  load(registration){pendingQueue.push(registration)},
  create(options){
    if(this.mode!=="queue")throw new Error("Client module system already started");
    const index=pendingQueue.findIndex(reg=>reg.id==="@deepseek-ai/dsh-client-modules");
    if(index<0)throw new Error("Client module bootstrap bundle did not register");
    const [registration]=pendingQueue.splice(index,1);
    const exports=registration.factory(specifier=>{throw new Error("Bootstrap external: "+specifier)});
    if(typeof exports?.createClientModuleSystem!=="function"||typeof exports.apply!=="function")
      throw new Error("Invalid client module bootstrap exports");
    return exports.createClientModuleSystem(this,{id:registration.id,exports},options);
  }
};
})();</script>"#;

#[derive(Deserialize)]
struct Manifest {
    entries: Vec<ManifestEntry>,
    batches: Vec<ManifestBatch>,
}

#[derive(Deserialize)]
struct ManifestEntry {
    id: String,
    url: String,
}

#[derive(Deserialize)]
struct ManifestBatch {
    phase: String,
    url: String,
    entries: Vec<String>,
}

pub(crate) struct UpstreamBoot {
    pub head: String,
    batches: HashMap<String, Vec<PathBuf>>,
}

impl UpstreamBoot {
    pub fn load(path: &Path, assets: &ClientPackagesIndex) -> anyhow::Result<Self> {
        ensure!(
            std::fs::metadata(path)?.len() <= 1024 * 1024,
            "Web boot manifest exceeds 1 MiB"
        );
        let raw = std::fs::read(path)?;
        let wire: Value = serde_json::from_slice(&raw).context("parse Web boot manifest")?;
        let manifest: Manifest =
            serde_json::from_slice(&raw).context("read Web boot entries and batches")?;
        ensure!(
            !manifest.entries.is_empty(),
            "Web boot manifest has no client entries"
        );
        let mut files = HashMap::new();
        let mut batches = HashMap::new();
        for entry in manifest.entries {
            let asset = assets
                .packages
                .get(&entry.id)
                .with_context(|| format!("missing browser package {:?}", entry.id))?;
            let file = asset.client_entry.canonicalize()?;
            ensure!(
                file.starts_with(asset.pkg_dir.canonicalize()?),
                "browser asset is outside its package"
            );
            let key = batch_key(&entry.url, &[entry.id.as_str()])?;
            ensure!(
                files.insert(entry.id.clone(), file.clone()).is_none(),
                "duplicate Web entry {:?}",
                entry.id
            );
            batches.insert(key, vec![file]);
        }

        let mut head = format!("<base href=\"./\">{QUEUE}");
        let mut covered = HashSet::new();
        let mut bootstraps = 0;
        for batch in manifest.batches {
            let ids: Vec<_> = batch.entries.iter().map(String::as_str).collect();
            let key = batch_key(&batch.url, &ids)?;
            let mut paths = Vec::new();
            for id in &batch.entries {
                ensure!(
                    covered.insert(id.clone()),
                    "browser entry {id:?} appears in multiple batches"
                );
                paths.push(
                    files
                        .get(id)
                        .with_context(|| format!("unknown browser entry {id:?}"))?
                        .clone(),
                );
            }
            let url = batch.url.replace('&', "&amp;");
            match batch.phase.as_str() {
                "bootstrap" => {
                    ensure!(ids == [MODULES], "unexpected bootstrap batch");
                    bootstraps += 1;
                    head.push_str(&format!("<script src=\"{url}\"></script>"));
                }
                "application" => head.push_str(&format!(
                    "<link rel=\"preload\" as=\"script\" href=\"{url}\">"
                )),
                phase => anyhow::bail!("unsupported Web batch phase {phase:?}"),
            }
            batches.insert(key, paths);
        }
        ensure!(
            bootstraps == 1 && covered.len() == files.len(),
            "incomplete Web boot batches"
        );
        let json = serde_json::to_string(&wire)?.replace('<', "\\u003c");
        head.push_str(&format!("<script>window.__DSH_BOOT__={json};</script>"));
        Ok(Self { head, batches })
    }

    pub fn serve_batch(&self, query: &str, headers: &HeaderMap) -> Response {
        let Some(paths) = self.batches.get(query) else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let mut bytes = Vec::new();
        for path in paths {
            let Ok(code) = std::fs::read(path) else {
                return StatusCode::NOT_FOUND.into_response();
            };
            bytes.extend_from_slice(&code);
            bytes.extend_from_slice(b"\n;\n");
        }
        serve_bytes_with_etag(Path::new("client.js"), bytes, headers, "no-cache")
    }
}

fn batch_key(url: &str, ids: &[&str]) -> anyhow::Result<String> {
    ensure!(!ids.is_empty(), "empty Web batch");
    for id in ids {
        ensure!(
            id.bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"@/._-".contains(&byte))
                && !id.contains(".."),
            "invalid Web package ID {id:?}"
        );
    }
    let prefix = format!(
        "plugins/??{}&rev=",
        ids.iter()
            .map(|id| format!("{id}/client.js"))
            .collect::<Vec<_>>()
            .join(",")
    );
    let rev = url
        .strip_prefix(&prefix)
        .context("unexpected Web asset URL")?;
    ensure!(
        !rev.is_empty() && rev.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "invalid Web asset revision"
    );
    Ok(url
        .strip_prefix("plugins/?")
        .expect("known prefix")
        .to_owned())
}
