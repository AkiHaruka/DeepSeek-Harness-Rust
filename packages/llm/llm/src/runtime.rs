//! `LlmAdapter` trait and `LlmRuntime` service registered on `ctx.llm`.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::Arc;

use dsh_cordis::{BoxFuture, Context, Disposer};
use futures::Stream;
use parking_lot::RwLock;

use crate::content::project_tool_updates;
use crate::types::{
    GenerateOptions, LlmError, LlmModelInfo, LlmProviderInfo, LlmResolvedModelInfo,
    ResolvedRetryPolicy, StreamChunk,
};

pub type ChunkStream = Pin<Box<dyn Stream<Item = Result<StreamChunk, LlmError>> + Send>>;

pub type StreamResult = Result<ChunkStream, LlmError>;

/// Provider adapter seam (e.g. `deepseek-official`).
pub trait LlmAdapter: Send + Sync + 'static {
    fn info(&self) -> LlmProviderInfo;

    fn retry_policy(&self) -> Option<ResolvedRetryPolicy> {
        Some(ResolvedRetryPolicy::default())
    }

    fn list_models<'a>(&'a self) -> BoxFuture<'a, Result<Vec<LlmModelInfo>, LlmError>>;

    fn resolve_model<'a>(
        &'a self,
        model: &'a str,
    ) -> BoxFuture<'a, Result<LlmResolvedModelInfo, LlmError>>;

    fn stream<'a>(&'a self, options: GenerateOptions) -> BoxFuture<'a, StreamResult>;
}

/// Shared LLM router & adapter registry (`ctx.llm`).
pub struct LlmRuntime {
    ctx: Context,
    adapters: RwLock<HashMap<String, Arc<dyn LlmAdapter>>>,
}

impl LlmRuntime {
    pub fn new(ctx: Context) -> Arc<Self> {
        let rt = Arc::new(Self {
            ctx: ctx.clone(),
            adapters: RwLock::new(HashMap::new()),
        });
        ctx.provide_named("llm", Arc::clone(&rt));
        rt
    }

    pub fn register_adapter(&self, adapter: Arc<dyn LlmAdapter>) -> Result<Disposer, LlmError> {
        let id = adapter.info().id;
        {
            let mut map = self.adapters.write();
            if map.contains_key(&id) {
                return Err(LlmError::new(
                    format!("duplicate LLM adapter for provider {id:?}"),
                    "DUPLICATE_ADAPTER",
                ));
            }
            map.insert(id.clone(), adapter);
        }
        self.ctx.emit("llm/adapters-updated", &());
        let ctx = self.ctx.clone();
        Ok(Disposer::new(move || {
            if let Some(rt) = ctx.get::<LlmRuntime>() {
                rt.adapters.write().remove(&id);
                ctx.emit("llm/adapters-updated", &());
            }
        }))
    }

    /// Atomically replace one registered adapter, optionally moving it to a new provider id.
    pub fn replace_adapter(
        &self,
        previous_provider: &str,
        adapter: Arc<dyn LlmAdapter>,
    ) -> Result<Option<Arc<dyn LlmAdapter>>, LlmError> {
        let next_provider = adapter.info().id;
        let mut map = self.adapters.write();
        if next_provider != previous_provider && map.contains_key(&next_provider) {
            return Err(LlmError::new(
                format!("duplicate LLM adapter for provider {next_provider:?}"),
                "DUPLICATE_ADAPTER",
            ));
        }
        let previous = map.remove(previous_provider);
        map.insert(next_provider, adapter);
        drop(map);
        self.ctx.emit("llm/adapters-updated", &());
        Ok(previous)
    }

    pub fn get_adapter(&self, provider: &str) -> Option<Arc<dyn LlmAdapter>> {
        self.adapters.read().get(provider).cloned()
    }

    pub fn retry_policy_for(&self, provider: &str) -> Option<ResolvedRetryPolicy> {
        self.get_adapter(provider).and_then(|a| a.retry_policy())
    }

    pub fn list_providers(&self) -> Vec<LlmProviderInfo> {
        self.adapters.read().values().map(|a| a.info()).collect()
    }

    pub async fn resolve_model(
        &self,
        provider: &str,
        model: &str,
    ) -> Result<LlmResolvedModelInfo, LlmError> {
        let adapter = self.get_adapter(provider).ok_or_else(|| {
            LlmError::new(
                format!("unknown LLM provider {provider:?}"),
                "UNKNOWN_PROVIDER",
            )
        })?;
        adapter.resolve_model(model).await
    }

    pub async fn stream(&self, options: GenerateOptions) -> StreamResult {
        let adapter = self.get_adapter(&options.provider).ok_or_else(|| {
            LlmError::new(
                format!("unknown LLM provider {:?}", options.provider),
                "UNKNOWN_PROVIDER",
            )
        })?;
        self.ctx
            .waterfall("llm/stream", options, move |mut opts| {
                Box::pin(async move {
                    let model = adapter.resolve_model(&opts.model).await?;
                    let projected = project_tool_updates(
                        &opts.messages,
                        opts.tools.as_deref(),
                        model.tool_update,
                        opts.tool_history.as_ref(),
                    );
                    opts.messages = projected.messages;
                    opts.tools = projected.tools;
                    adapter.stream(opts).await
                })
            })
            .await
    }
}
