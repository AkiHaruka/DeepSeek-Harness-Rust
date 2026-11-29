//! Luau bindings for dynamic system-prompt sections and tool-schema providers.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use dsh_cordis::{Context, Disposer};
use dsh_llm::ToolSchema;
use dsh_system_prompt::{
    AssembleContext, PromptSectionProvider, SystemPromptService, ToolProviderResult,
};
use mlua::{Function, Lua, LuaSerdeExt, RegistryKey, Table, Value as LuaValue};
use parking_lot::{Mutex, RwLock};
use serde_json::{Value, json};

pub(crate) type PromptToolProvider =
    Arc<dyn Fn(&AssembleContext) -> ToolProviderResult + Send + Sync>;

#[derive(Default)]
pub(crate) struct RegistrationState {
    cancelled: AtomicBool,
    disposer: Mutex<Option<Disposer>>,
}

impl RegistrationState {
    fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
        if let Some(disposer) = self.disposer.lock().take() {
            disposer.dispose();
        }
    }

    fn bind(&self, disposer: Disposer) {
        if self.cancelled.load(Ordering::Acquire) {
            disposer.dispose();
        } else {
            *self.disposer.lock() = Some(disposer);
        }
    }

    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}

pub(crate) struct StagedPrompt {
    pub spec: PromptSectionProvider,
    pub state: Arc<RegistrationState>,
}

pub(crate) struct StagedToolProvider {
    pub provider: PromptToolProvider,
    pub state: Arc<RegistrationState>,
}

fn runtime_error(message: impl Into<String>) -> mlua::Error {
    mlua::Error::runtime(message.into())
}

fn required_string(table: &Table, key: &str, method: &str) -> mlua::Result<String> {
    match table.get::<LuaValue>(key)? {
        LuaValue::String(value) => Ok(value.to_str()?.to_string()),
        _ => Err(runtime_error(format!("{method}: {key} must be a string"))),
    }
}

fn optional_bool(table: &Table, key: &str, default: bool, method: &str) -> mlua::Result<bool> {
    match table.get::<LuaValue>(key)? {
        LuaValue::Nil => Ok(default),
        LuaValue::Boolean(value) => Ok(value),
        _ => Err(runtime_error(format!("{method}: {key} must be a boolean"))),
    }
}

fn optional_string(table: &Table, key: &str, method: &str) -> mlua::Result<Option<String>> {
    match table.get::<LuaValue>(key)? {
        LuaValue::Nil => Ok(None),
        LuaValue::String(value) => Ok(Some(value.to_str()?.to_string())),
        _ => Err(runtime_error(format!("{method}: {key} must be a string"))),
    }
}

fn context_value(context: &AssembleContext) -> Value {
    json!({
        "session": context.session.as_ref().map(|session| json!({
            "id": session.id().as_str(),
        })),
        "scope": context.scope.map(|scope| format!("{scope:?}")),
        "model": context.model,
    })
}

fn call_lua_function(
    lua: &Lua,
    key: &RegistryKey,
    steps: &AtomicU64,
    _instruction_limit: u64,
    context: &AssembleContext,
) -> mlua::Result<LuaValue> {
    steps.store(0, Ordering::Relaxed);
    let function = lua.registry_value::<Function>(key)?;
    let argument = lua.to_value(&context_value(context))?;
    function.call::<LuaValue>(argument)
}

fn parse_section(
    lua: &Arc<Lua>,
    spec: Table,
    steps: Arc<AtomicU64>,
    instruction_limit: u64,
) -> mlua::Result<PromptSectionProvider> {
    const METHOD: &str = "SystemPrompt:Section";
    let name = required_string(&spec, "name", METHOD)?;
    if name.is_empty() {
        return Err(runtime_error(format!("{METHOD}: name must be nonempty")));
    }
    let order = match spec.get::<LuaValue>("order")? {
        LuaValue::Number(value) => value,
        LuaValue::Integer(value) => value as f64,
        _ => return Err(runtime_error(format!("{METHOD}: order must be a number"))),
    };
    if !order.is_finite() {
        return Err(runtime_error(format!("{METHOD}: order must be finite")));
    }
    let interpolate = optional_bool(&spec, "interpolate", true, METHOD)?;
    let complete = optional_bool(&spec, "complete", false, METHOD)?;
    let replacement = optional_string(&spec, "replacement", METHOD)?;
    let retirement = optional_string(&spec, "retirement", METHOD)?;
    if retirement
        .as_ref()
        .is_some_and(|text| text.trim().is_empty())
    {
        return Err(runtime_error(format!(
            "{METHOD}: retirement must be nonempty literal text"
        )));
    }

    let text = match spec.get::<LuaValue>("text")? {
        LuaValue::String(value) => {
            let text = value.to_str()?.to_string();
            Arc::new(move |_: &AssembleContext| text.clone())
                as Arc<dyn Fn(&AssembleContext) -> String + Send + Sync>
        }
        LuaValue::Function(function) => {
            let key = Arc::new(lua.create_registry_value(function)?);
            let lua_for_provider = Arc::clone(lua);
            Arc::new(move |context: &AssembleContext| {
                match call_lua_function(&lua_for_provider, &key, &steps, instruction_limit, context)
                {
                    Ok(LuaValue::String(value)) => value
                        .to_str()
                        .map(|text| text.to_string())
                        .unwrap_or_default(),
                    Ok(LuaValue::Nil) => String::new(),
                    Ok(_) => {
                        tracing::error!("Luau system-prompt section provider must return a string");
                        String::new()
                    }
                    Err(error) => {
                        tracing::error!(%error, "Luau system-prompt section provider failed");
                        String::new()
                    }
                }
            }) as Arc<dyn Fn(&AssembleContext) -> String + Send + Sync>
        }
        _ => {
            return Err(runtime_error(format!(
                "{METHOD}: text must be a string or function"
            )));
        }
    };

    Ok(PromptSectionProvider {
        name,
        order,
        text,
        interpolate: Some(interpolate),
        complete: Some(complete),
        replacement,
        retirement,
    })
}

fn disposer_handle(lua: &Lua, state: Arc<RegistrationState>) -> mlua::Result<Table> {
    let handle = lua.create_table()?;
    let dispose_state = Arc::clone(&state);
    let dispose = lua.create_function(move |_, ()| {
        dispose_state.cancel();
        Ok(())
    })?;
    handle.set("Dispose", dispose.clone())?;
    handle.set("dispose", dispose)?;
    Ok(handle)
}

pub(crate) fn stage_section(
    lua: &Arc<Lua>,
    staged: &Arc<RwLock<Vec<StagedPrompt>>>,
    has_prompt: bool,
    steps: Arc<AtomicU64>,
    instruction_limit: u64,
    (_self, spec): (LuaValue, Table),
) -> mlua::Result<LuaValue> {
    if !has_prompt {
        return Err(runtime_error(
            "capability \"prompt\" not granted in plugin.toml",
        ));
    }
    let spec = parse_section(lua, spec, steps, instruction_limit)?;
    let state = Arc::new(RegistrationState::default());
    staged.write().push(StagedPrompt {
        spec,
        state: Arc::clone(&state),
    });
    Ok(LuaValue::Table(disposer_handle(lua, state)?))
}

fn parse_tool_schema(lua: &Lua, table: Table) -> mlua::Result<ToolSchema> {
    const METHOD: &str = "SystemPrompt:Tools";
    let name = required_string(&table, "name", METHOD)?;
    if name.is_empty() {
        return Err(runtime_error(format!(
            "{METHOD}: schema name must be nonempty"
        )));
    }
    let description = optional_string(&table, "description", METHOD)?.unwrap_or_default();
    let parameters = match table.get::<LuaValue>("parameters")? {
        LuaValue::Nil => json!({ "type": "object", "properties": {} }),
        value => lua.from_value(value)?,
    };
    let defer_loading = match table.get::<LuaValue>("deferLoading")? {
        LuaValue::Nil => match table.get::<LuaValue>("defer_loading")? {
            LuaValue::Nil => None,
            LuaValue::Boolean(value) => Some(value),
            _ => {
                return Err(runtime_error(format!(
                    "{METHOD}: deferLoading must be a boolean"
                )));
            }
        },
        LuaValue::Boolean(value) => Some(value),
        _ => {
            return Err(runtime_error(format!(
                "{METHOD}: deferLoading must be a boolean"
            )));
        }
    };
    Ok(ToolSchema {
        output: None,
        name,
        description,
        parameters,
        defer_loading,
    })
}

fn parse_tool_result(lua: &Lua, value: LuaValue) -> mlua::Result<ToolProviderResult> {
    const METHOD: &str = "SystemPrompt:Tools";
    let LuaValue::Table(result) = value else {
        return Err(runtime_error(format!(
            "{METHOD}: provider must return a table"
        )));
    };
    let schemas_table = match result.get::<LuaValue>("schemas")? {
        LuaValue::Table(table) => table,
        _ => {
            return Err(runtime_error(format!(
                "{METHOD}: provider result requires schemas"
            )));
        }
    };
    let mut schemas = Vec::with_capacity(schemas_table.raw_len());
    for index in 1..=schemas_table.raw_len() {
        let schema = match schemas_table.raw_get::<LuaValue>(index)? {
            LuaValue::Table(table) => table,
            _ => {
                return Err(runtime_error(format!(
                    "{METHOD}: schemas[{index}] must be a table"
                )));
            }
        };
        schemas.push(parse_tool_schema(lua, schema)?);
    }
    let known_names = match result.get::<LuaValue>("knownNames")? {
        LuaValue::Nil => None,
        LuaValue::Table(table) => {
            let mut names = Vec::with_capacity(table.raw_len());
            for index in 1..=table.raw_len() {
                let name = match table.raw_get::<LuaValue>(index)? {
                    LuaValue::String(value) => value.to_str()?.to_string(),
                    _ => {
                        return Err(runtime_error(format!(
                            "{METHOD}: knownNames[{index}] must be a string"
                        )));
                    }
                };
                names.push(name);
            }
            Some(names)
        }
        _ => {
            return Err(runtime_error(format!(
                "{METHOD}: knownNames must be a table"
            )));
        }
    };
    Ok(ToolProviderResult {
        schemas,
        known_names,
    })
}

pub(crate) fn stage_tools(
    lua: &Arc<Lua>,
    staged: &Arc<RwLock<Vec<StagedToolProvider>>>,
    has_tools: bool,
    steps: Arc<AtomicU64>,
    instruction_limit: u64,
    (_self, provider): (LuaValue, LuaValue),
) -> mlua::Result<LuaValue> {
    if !has_tools {
        return Err(runtime_error(
            "capability \"tools\" not granted in plugin.toml",
        ));
    }
    let LuaValue::Function(provider) = provider else {
        return Err(runtime_error(
            "SystemPrompt:Tools: provider must be a function",
        ));
    };
    let key = Arc::new(lua.create_registry_value(provider)?);
    let lua_for_provider = Arc::clone(lua);
    let provider: PromptToolProvider = Arc::new(move |context: &AssembleContext| {
        match call_lua_function(&lua_for_provider, &key, &steps, instruction_limit, context) {
            Ok(value) => match parse_tool_result(&lua_for_provider, value) {
                Ok(result) => result,
                Err(error) => {
                    tracing::error!(%error, "Luau system-prompt tools provider failed");
                    ToolProviderResult {
                        schemas: Vec::new(),
                        known_names: None,
                    }
                }
            },
            Err(error) => {
                tracing::error!(%error, "Luau system-prompt tools provider failed");
                ToolProviderResult {
                    schemas: Vec::new(),
                    known_names: None,
                }
            }
        }
    });
    let state = Arc::new(RegistrationState::default());
    staged.write().push(StagedToolProvider {
        provider,
        state: Arc::clone(&state),
    });
    Ok(LuaValue::Table(disposer_handle(lua, state)?))
}

pub(crate) fn commit_prompt_registrations(
    prompt: &SystemPromptService,
    ctx: &Context,
    sections: &Arc<RwLock<Vec<StagedPrompt>>>,
    tool_providers: &Arc<RwLock<Vec<StagedToolProvider>>>,
    disposers: &mut Vec<Disposer>,
) -> anyhow::Result<()> {
    let start = disposers.len();
    let result = (|| -> anyhow::Result<()> {
        for section in sections.read().iter() {
            if section.state.is_cancelled() {
                continue;
            }
            let disposer = prompt.add_dynamic_section(ctx, section.spec.clone())?;
            section.state.bind(disposer.clone());
            disposers.push(disposer);
        }
        for provider in tool_providers.read().iter() {
            if provider.state.is_cancelled() {
                continue;
            }
            let provider_arc = provider.provider.clone();
            let disposer = prompt
                .add_tool_provider(ctx, move |context: &AssembleContext| provider_arc(context));
            provider.state.bind(disposer.clone());
            disposers.push(disposer);
        }
        Ok(())
    })();
    if let Err(error) = result {
        for disposer in disposers.drain(start..) {
            disposer.dispose();
        }
        return Err(error);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use dsh_cordis::Context;

    fn context(model: &str) -> AssembleContext {
        AssembleContext {
            session: None,
            scope: None,
            model: model.into(),
            signal: None,
        }
    }

    #[test]
    fn section_validation_and_disposer_are_idempotent() {
        let lua = Arc::new(Lua::new());
        let staged = Arc::new(RwLock::new(Vec::new()));
        let spec = lua.create_table().unwrap();
        spec.set("name", "policy").unwrap();
        spec.set("order", 10).unwrap();
        spec.set("text", "Policy.").unwrap();
        let handle = stage_section(
            &lua,
            &staged,
            true,
            Arc::new(AtomicU64::new(0)),
            50_000,
            (LuaValue::Nil, spec),
        )
        .unwrap();
        assert_eq!(staged.read().len(), 1);
        let dispose: Function = handle.as_table().unwrap().get("Dispose").unwrap();
        dispose.call::<()>(()).unwrap();
        dispose.call::<()>(()).unwrap();
        assert!(staged.read()[0].state.is_cancelled());

        for (name, order, retirement) in [
            ("", 1.0, None),
            ("policy", f64::INFINITY, None),
            ("policy", 1.0, Some("   ")),
        ] {
            let spec = lua.create_table().unwrap();
            spec.set("name", name).unwrap();
            spec.set("order", order).unwrap();
            spec.set("text", "Policy.").unwrap();
            if let Some(retirement) = retirement {
                spec.set("retirement", retirement).unwrap();
            }
            assert!(
                stage_section(
                    &lua,
                    &staged,
                    true,
                    Arc::new(AtomicU64::new(0)),
                    50_000,
                    (LuaValue::Nil, spec),
                )
                .is_err()
            );
        }
    }

    #[tokio::test]
    async fn dynamic_section_and_tools_provider_execute_and_dispose() {
        let lua = Arc::new(Lua::new());
        let sections = Arc::new(RwLock::new(Vec::new()));
        let providers = Arc::new(RwLock::new(Vec::new()));
        let section_fn: Function = lua
            .load(r#"return function(ctx) return "model=" .. ctx.model end"#)
            .eval()
            .unwrap();
        let spec = lua.create_table().unwrap();
        spec.set("name", "dynamic").unwrap();
        spec.set("order", 10).unwrap();
        spec.set("text", section_fn).unwrap();
        let section_handle = stage_section(
            &lua,
            &sections,
            true,
            Arc::new(AtomicU64::new(0)),
            50_000,
            (LuaValue::Nil, spec),
        )
        .unwrap();

        let tools_fn: Function = lua
            .load(
                r#"return function(ctx)
                    return {
                        schemas = {{ name = "dynamic_tool", description = "from " .. ctx.model, parameters = { type = "object" } }},
                        knownNames = { "dynamic_tool" },
                    }
                end"#,
            )
            .eval()
            .unwrap();
        let tools_handle = stage_tools(
            &lua,
            &providers,
            true,
            Arc::new(AtomicU64::new(0)),
            50_000,
            (LuaValue::Nil, LuaValue::Function(tools_fn)),
        )
        .unwrap();

        let ctx = Context::root();
        let prompt = SystemPromptService::standalone();
        let mut disposers = Vec::new();
        commit_prompt_registrations(&prompt, &ctx, &sections, &providers, &mut disposers).unwrap();
        let assembly = prompt.assemble_for(&ctx, &context("alpha")).await.unwrap();
        assert_eq!(assembly.render_prompt(), "model=alpha");
        assert_eq!(assembly.tools[0].name, "dynamic_tool");
        assert_eq!(assembly.tools[0].description, "from alpha");

        for handle in [section_handle, tools_handle] {
            let dispose: Function = handle.as_table().unwrap().get("Dispose").unwrap();
            dispose.call::<()>(()).unwrap();
        }
        let assembly = prompt.assemble_for(&ctx, &context("beta")).await.unwrap();
        assert_eq!(assembly.render_prompt(), "");
        assert!(assembly.tools.is_empty());
    }
}
