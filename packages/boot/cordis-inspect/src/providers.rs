//! First-party Host inspect providers.

use std::sync::Arc;

use dsh_boot::ConfigEditorService;
use dsh_cordis::{BoxFuture, Context, Plugin};
use dsh_cordis_host_runner::{
    CordisInspectMethodManifest, CordisInspectProviderManifest, CordisInspectRegistryService,
    HostCordisInspectProviderRegistration, InspectError,
};
use dsh_tools::ToolsService;
use serde_json::{Value, json};

const EMPTY_INPUT: &str = r#"{"type":"object","properties":{},"additionalProperties":false}"#;
const ANY_OUTPUT: &str = r#"{"description":"JSON data owned by this inspect provider."}"#;

pub fn host_inspect_providers() -> Vec<HostCordisInspectProviderRegistration> {
    vec![
        catalog_registration(
            "Service",
            "Progressive Host Service discovery: compact capability/signature directory, then one exact coding contract.",
            "listService",
            "service",
            "Exact Service key. Omit it for the compact Service and method-signature directory.",
            "Compact Service directory, or one exact Service contract with only its referenced type declarations.",
            crate::catalog::query_service,
        ),
        catalog_registration(
            "Event",
            "Progressive Host Event discovery: compact listener directory, then one exact event contract.",
            "listEvents",
            "event",
            "Exact Event name. Omit it for the compact Event and listener-signature directory.",
            "Compact Event directory, or one exact Event contract with only its referenced type declarations.",
            crate::catalog::query_event,
        ),
        registration(
            "Config",
            "Progressive live plugin Config discovery: paged entry directory with schema status, then one entry's exact JSON Schema.",
            "listConfigs",
            json!({}),
            json!({ "type": "object", "properties": {
                "entry": { "type": "string", "description": "Exact Loader entry id from the directory; returns that entry's projected Config schema." },
                "name": { "type": "string", "description": "Exact plugin package name; limits the directory to its entries." },
                "offset": { "type": "number", "description": "Zero-based directory offset; defaults to 0." },
                "limit": { "type": "number", "description": "Directory page size, from 1 to 100; defaults to 25." }
            }, "additionalProperties": false }),
        ),
        registration(
            "Runtime",
            "Running DSH version, the version that plugin engines.dsh ranges and DSH peer dependencies are checked against.",
            "getVersion",
            json!({ "version": env!("CARGO_PKG_VERSION") }),
            Value::Null,
        ),
        registration(
            "Tool",
            "Tools visible to the requesting Agent, including scoped and dynamic registrations.",
            "listTools",
            json!({}),
            Value::Null,
        ),
    ]
}

fn registration(
    id: &str,
    description: &str,
    method: &str,
    result: Value,
    input_schema: Value,
) -> HostCordisInspectProviderRegistration {
    let manifest = CordisInspectProviderManifest {
        id: id.into(),
        description: description.into(),
        methods: vec![CordisInspectMethodManifest {
            name: method.into(),
            description: description.into(),
            input_schema: if input_schema.is_null() {
                serde_json::from_str(EMPTY_INPUT).unwrap()
            } else {
                input_schema
            },
            output_schema: serde_json::from_str(ANY_OUTPUT).unwrap(),
        }],
    };
    let provider_id = id.to_string();
    let method_name = method.to_string();
    HostCordisInspectProviderRegistration {
        manifest,
        query: Arc::new(move |requested, _input, _agent| {
            let result = result.clone();
            let provider_id = provider_id.clone();
            let method_name = method_name.clone();
            Box::pin(async move {
                if requested != method_name {
                    return Err(InspectError {
                        code: "INSPECT_METHOD_NOT_FOUND",
                        message: format!("unknown {provider_id} inspect method \"{requested}\""),
                    });
                }
                Ok(result)
            })
        }),
    }
}

fn catalog_registration(
    id: &str,
    description: &str,
    method: &str,
    field: &str,
    field_description: &str,
    output_description: &str,
    query: fn(Option<&str>) -> Result<Value, String>,
) -> HostCordisInspectProviderRegistration {
    let manifest = CordisInspectProviderManifest {
        id: id.into(),
        description: description.into(),
        methods: vec![CordisInspectMethodManifest {
            name: method.into(),
            description: description.into(),
            input_schema: json!({
                "type": "object",
                "properties": { (field): { "type": "string", "description": field_description } },
                "additionalProperties": false,
            }),
            output_schema: json!({ "description": output_description }),
        }],
    };
    let provider_id = id.to_string();
    let method_name = method.to_string();
    let field = field.to_string();
    HostCordisInspectProviderRegistration {
        manifest,
        query: Arc::new(move |requested, input, _agent| {
            let provider_id = provider_id.clone();
            let method_name = method_name.clone();
            let field = field.clone();
            Box::pin(async move {
                if requested != method_name {
                    return Err(InspectError {
                        code: "INSPECT_METHOD_NOT_FOUND",
                        message: format!("unknown {provider_id} inspect method \"{requested}\""),
                    });
                }
                let exact = input
                    .as_ref()
                    .and_then(|value| value.get(&field))
                    .and_then(Value::as_str);
                query(exact).map_err(|message| InspectError {
                    code: "INSPECT_FAILED",
                    message,
                })
            })
        }),
    }
}

pub struct CordisInspectProvidersPlugin;

impl Plugin for CordisInspectProvidersPlugin {
    fn name(&self) -> &'static str {
        "cordis-inspect-providers"
    }
    fn inject(&self) -> &'static [&'static str] {
        &["cordisInspect", "tools"]
    }
    fn apply<'a>(&'a self, ctx: &'a Context, _config: Value) -> BoxFuture<'a, anyhow::Result<()>> {
        Box::pin(async move {
            let inspect = ctx
                .get::<CordisInspectRegistryService>()
                .ok_or_else(|| anyhow::anyhow!("cordisInspect service not available"))?;
            let tools = ctx
                .get::<ToolsService>()
                .ok_or_else(|| anyhow::anyhow!("tools service not available"))?;
            let editor = ctx.get::<ConfigEditorService>();
            for mut provider in host_inspect_providers() {
                let id = provider.manifest.id.clone();
                if id == "Config" {
                    let editor = editor.clone();
                    provider.query = Arc::new(move |_method, input, _agent| {
                        let editor = editor.clone();
                        Box::pin(async move { query_config(editor.as_deref(), input) })
                    });
                } else if id == "Tool" {
                    let tools = Arc::clone(&tools);
                    provider.query = Arc::new(move |_method, _input, _agent| {
                        let tools = Arc::clone(&tools);
                        Box::pin(async move { Ok(json!({ "tools": tools.schemas() })) })
                    });
                }
                let disposer = inspect.register(provider)?;
                ctx.fiber().add_disposer(disposer);
            }
            Ok(())
        })
    }
}

fn loader_expression_schema() -> Value {
    json!({
        "type": "object",
        "properties": { "__jsExpr": { "type": "string" } },
        "required": ["__jsExpr"],
        "description": "Inert representation of a YAML !!js scalar from the Cordis entry-list parser. Its result is evaluated and validated only at runtime. Extra marker-object fields are ignored by interpolation.",
    })
}

fn expressions(schema: Value) -> Value {
    expressions_at(schema, true, true)
}

fn expressions_at(schema: Value, value_position: bool, enabled: bool) -> Value {
    let Value::Object(mut object) = schema else {
        return schema;
    };
    if let Some(Value::Object(properties)) = object.get_mut("properties") {
        for child in properties.values_mut() {
            *child = expressions_at(child.clone(), true, enabled);
        }
    }
    for key in ["items", "additionalProperties"] {
        if let Some(child) = object.get_mut(key)
            && child.is_object()
        {
            *child = expressions_at(child.clone(), true, enabled);
        }
    }
    if let Some(child) = object.get_mut("propertyNames") {
        *child = expressions_at(child.clone(), false, false);
    }
    if let Some(Value::Array(items)) = object.get_mut("prefixItems") {
        for child in items {
            *child = expressions_at(child.clone(), true, enabled);
        }
    }
    if let Some(Value::Array(items)) = object.get_mut("anyOf") {
        for child in items {
            *child = expressions_at(child.clone(), false, enabled);
        }
    }
    if let Some(child) = object.get_mut("not") {
        *child = expressions_at(child.clone(), false, false);
    }
    if !value_position || !enabled {
        return Value::Object(object);
    }
    let mut annotations = serde_json::Map::new();
    for key in ["title", "description", "default", "$comment", "x-cordis"] {
        if let Some(value) = object.remove(key) {
            annotations.insert(key.into(), value);
        }
    }
    let mut wrapped = serde_json::Map::new();
    wrapped.extend(annotations);
    wrapped.insert(
        "anyOf".into(),
        json!([Value::Object(object), { "$ref": "#/$defs/loaderExpression" }]),
    );
    Value::Object(wrapped)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_config_projection_retains_required_and_package_metadata() {
        let dir = tempfile::tempdir().unwrap();
        let editor = ConfigEditorService::new(dir.path().join("cordis.patch.yml"));
        editor.record_entry_with_metadata(
            "native".into(),
            Some("@fixture/native".into()),
            json!({}),
            None,
            dsh_boot::ConfigEntryMetadata {
                native: Some(json!({
                    "type": "object",
                    "meta": { "required": true },
                    "dict": {
                        "value": { "type": "string", "meta": { "required": true, "default": "x" } }
                    }
                })),
                status: "schema".into(),
                package_dir: Some("/fixture/package".into()),
                volatile_paths: vec!["value".into()],
            },
        );
        let projected = query_config(Some(&editor), Some(json!({ "entry": "native" }))).unwrap();
        assert_eq!(projected["packageDir"], "/fixture/package");
        assert_eq!(projected["acceptsMissing"], false);
        assert_eq!(projected["schema"]["anyOf"][0]["required"][0], "value");
    }

    #[test]
    fn config_query_projects_loader_expressions_and_validates_fields() {
        let dir = tempfile::tempdir().unwrap();
        let editor = ConfigEditorService::new(dir.path().join("cordis.patch.yml"));
        editor.record_entry(
            "fixture".into(),
            Some("@fixture/plugin".into()),
            json!({}),
            Some(json!({ "type": "object", "properties": { "value": { "type": "string" } } })),
            &["value"],
        );
        let projected = query_config(Some(&editor), Some(json!({ "entry": "fixture" }))).unwrap();
        assert_eq!(projected["status"], "schema");
        assert_eq!(projected["acceptsMissing"], true);
        assert!(projected["schema"]["$defs"]["loaderExpression"].is_object());
        assert!(projected["schema"]["anyOf"].is_array());
        assert_eq!(
            projected["schema"]["anyOf"][1]["$ref"],
            "#/$defs/loaderExpression"
        );
        assert_eq!(
            query_config(Some(&editor), Some(json!({ "limit": 0 })))
                .unwrap_err()
                .code,
            "INSPECT_INVALID_INPUT"
        );
        assert_eq!(
            query_config(Some(&editor), Some(json!({ "offset": 1.5 })))
                .unwrap_err()
                .code,
            "INSPECT_INVALID_INPUT"
        );
        assert_eq!(
            query_config(Some(&editor), Some(json!({ "name": "" })))
                .unwrap_err()
                .code,
            "INSPECT_INVALID_INPUT"
        );
    }
}

#[allow(clippy::items_after_test_module)]
fn query_config(
    editor: Option<&ConfigEditorService>,
    input: Option<Value>,
) -> Result<Value, InspectError> {
    let Some(editor) = editor else {
        return Err(InspectError { code: "INSPECT_FAILED", message: "Config inspection requires the Loader that mounted this profile; this Host was composed without one".into() });
    };
    let input = input
        .filter(|value| value.is_object())
        .unwrap_or_else(|| json!({}));
    let text = |key: &str| -> Result<Option<&str>, InspectError> {
        match input.get(key) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(value)) if !value.is_empty() => Ok(Some(value)),
            Some(_) => Err(InspectError {
                code: "INSPECT_INVALID_INPUT",
                message: format!("{key} must be a non-empty string"),
            }),
        }
    };
    let entry_id = text("entry")?;
    let name = text("name")?;
    let offset = match input.get("offset") {
        None | Some(Value::Null) => 0usize,
        Some(Value::Number(value)) if value.as_u64().is_some() => value.as_u64().unwrap() as usize,
        Some(_) => {
            return Err(InspectError {
                code: "INSPECT_INVALID_INPUT",
                message: "offset must be a non-negative integer".into(),
            });
        }
    };
    let limit = match input.get("limit") {
        None | Some(Value::Null) => 25usize,
        Some(Value::Number(value)) if value.as_u64().is_some() => value.as_u64().unwrap() as usize,
        Some(_) => 0,
    };
    if !(1..=100).contains(&limit) {
        return Err(InspectError {
            code: "INSPECT_INVALID_INPUT",
            message: "limit must be an integer from 1 to 100".into(),
        });
    }
    let entries = editor.entries();
    if let Some(entry_id) = entry_id {
        let found = entries
            .iter()
            .find(|entry| entry.id == entry_id)
            .ok_or_else(|| InspectError {
                code: "INSPECT_TARGET_NOT_FOUND",
                message: format!("unknown entry id {entry_id:?}"),
            })?;
        let mut row = json!({ "id": found.id, "patchId": found.id, "name": found.name.clone(), "status": found.status });
        if let Some(package_dir) = &found.package_dir {
            row["packageDir"] = json!(package_dir);
        }
        if let Some(tree) = &found.tree {
            row["tree"] = json!(tree);
        }
        if let Some(native) = &found.native {
            let projection = crate::native::project_native(native);
            row["acceptsMissing"] = projection.accepts_missing;
            row["limitations"] = json!(projection.limitations);
            let projected = expressions(projection.schema);
            let mut definitions = projection
                .definitions
                .as_object()
                .cloned()
                .unwrap_or_default();
            definitions.insert("loaderExpression".into(), loader_expression_schema());
            let mut document = serde_json::Map::new();
            document.insert(
                "$schema".into(),
                json!("https://json-schema.org/draft/2020-12/schema"),
            );
            document.insert("$defs".into(), Value::Object(definitions));
            if let Value::Object(projected) = projected {
                document.extend(projected);
            }
            row["schema"] = Value::Object(document);
        } else if let Some(schema) = &found.schema {
            let root = schema.as_object().cloned().unwrap_or_default();
            let accepts_missing = root
                .get("required")
                .and_then(Value::as_array)
                .is_none_or(|required| required.is_empty());
            row["acceptsMissing"] = json!(accepts_missing);
            row["limitations"] = json!([]);
            let projected = expressions(Value::Object(root));
            let mut document = serde_json::Map::new();
            document.insert(
                "$schema".into(),
                json!("https://json-schema.org/draft/2020-12/schema"),
            );
            document.insert(
                "$defs".into(),
                json!({ "loaderExpression": loader_expression_schema() }),
            );
            if let Value::Object(projected) = projected {
                document.extend(projected);
            }
            row["schema"] = Value::Object(document);
        }
        return Ok(row);
    }
    let matching: Vec<_> = entries
        .into_iter()
        .filter(|entry| name.is_none_or(|name| entry.name.as_deref() == Some(name)))
        .collect();
    let page: Vec<Value> = matching.iter().skip(offset).take(limit).map(|entry| json!({ "id": entry.id, "patchId": entry.id, "name": entry.name, "status": entry.status })).collect();
    let end = offset + page.len();
    Ok(
        json!({ "entries": page, "total": matching.len(), "nextOffset": if end < matching.len() { json!(end) } else { Value::Null } }),
    )
}
