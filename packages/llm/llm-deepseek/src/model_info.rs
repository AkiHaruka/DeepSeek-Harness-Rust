//! Model capability resolution against one DeepSeek connection snapshot.

use dsh_llm::{LlmModelContext, LlmModelInfo, LlmResolvedModelInfo};

use crate::types::{DeepSeekCatalogModel, DeepSeekConnectionOptions};

pub fn catalog_model_info(provider: &str, model: &DeepSeekCatalogModel) -> LlmModelInfo {
    LlmModelInfo {
        provider: provider.into(),
        id: model.id.clone(),
        name: model.name.clone().unwrap_or_else(|| model.id.clone()),
        description: model.description.clone(),
        input_modalities: Some(model.input_modalities.clone()),
    }
}

pub fn model_info(
    connection: &DeepSeekConnectionOptions,
    provider: &str,
    model: &str,
) -> LlmResolvedModelInfo {
    let configured = connection.models.iter().find(|entry| entry.id == model);
    LlmResolvedModelInfo {
        provider: provider.into(),
        id: model.into(),
        name: configured
            .and_then(|entry| entry.name.clone())
            .unwrap_or_else(|| model.into()),
        context: Some(LlmModelContext {
            context_window: configured
                .and_then(|entry| entry.context_window)
                .unwrap_or(connection.default_context_window),
        }),
        default_max_tokens: Some(
            configured
                .and_then(|entry| entry.max_tokens)
                .unwrap_or(connection.max_tokens),
        ),
        system_prompt_update: configured.and_then(|entry| entry.system_prompt_update),
        tool_update: configured.and_then(|entry| entry.tool_update),
        input_modalities: configured.map(|entry| entry.input_modalities.clone()),
    }
}
