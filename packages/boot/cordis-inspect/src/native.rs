//! Static projection of retained native Schemastery Config graphs.

use serde_json::{Map, Value, json};

#[derive(Debug, Clone)]
pub struct NativeProjection {
    pub schema: Value,
    pub definitions: Value,
    pub accepts_missing: Value,
    pub limitations: Vec<String>,
}

struct Projected {
    schema: Value,
    accepts_missing: Value,
}

pub fn project_native(root: &Value) -> NativeProjection {
    let mut limitations = Vec::new();
    let mut definitions = Map::new();
    if let Some(declared) = root.get("definitions").and_then(Value::as_object) {
        for (name, node) in declared {
            let projected = visit(node, &format!("$defs.{name}"), &mut limitations);
            definitions.insert(name.clone(), projected.schema);
        }
    }
    let projected = visit(root, "config", &mut limitations);
    NativeProjection {
        schema: projected.schema,
        definitions: Value::Object(definitions),
        accepts_missing: projected.accepts_missing,
        limitations,
    }
}

fn visit(node: &Value, path: &str, limitations: &mut Vec<String>) -> Projected {
    if let Some(reference) = node.get("$ref").and_then(Value::as_str) {
        return Projected {
            schema: json!({ "$ref": reference }),
            accepts_missing: Value::Bool(true),
        };
    }
    let limitation_start = limitations.len();
    let kind = node
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or("unknown");
    let meta = node.get("meta").and_then(Value::as_object);
    let mut core = match kind {
        "const" => json!({ "const": node.get("value").cloned().unwrap_or(Value::Null) }),
        "boolean" => json!({ "type": "boolean" }),
        "string" => {
            let mut schema = json!({ "type": "string" });
            if let Some(min) = meta
                .and_then(|meta| meta.get("min"))
                .and_then(Value::as_f64)
            {
                if min <= 1.0 {
                    schema["minLength"] = json!((min.max(0.0)).ceil());
                } else {
                    limitation(
                        limitations,
                        "UTF-16 minimum length requires native validation",
                    );
                }
            }
            if let Some(max) = meta
                .and_then(|meta| meta.get("max"))
                .and_then(Value::as_f64)
            {
                if max < 0.0 {
                    schema = Value::Bool(false);
                } else {
                    let maximum = max.floor();
                    schema["maxLength"] = json!(maximum);
                    if maximum > 0.0 {
                        limitation(
                            limitations,
                            "UTF-16 maximum length requires native validation",
                        );
                    }
                }
            }
            if let Some(pattern) = meta
                .and_then(|meta| meta.get("pattern"))
                .and_then(|pattern| pattern.get("source"))
                .and_then(Value::as_str)
            {
                if portable_pattern(pattern) {
                    schema["pattern"] = json!(pattern);
                } else {
                    limitation(
                        limitations,
                        "regular-expression syntax or Unicode semantics require native validation",
                    );
                }
            }
            schema
        }
        "number" => {
            let mut schema = json!({ "type": "number" });
            if let Some(min) = meta.and_then(|meta| meta.get("min")) {
                schema["minimum"] = min.clone();
            }
            if let Some(max) = meta.and_then(|meta| meta.get("max")) {
                schema["maximum"] = max.clone();
            }
            if let Some(step) = meta
                .and_then(|meta| meta.get("step"))
                .and_then(Value::as_f64)
            {
                let step = step.abs();
                let origin = meta
                    .and_then(|meta| meta.get("min"))
                    .and_then(Value::as_f64)
                    .unwrap_or(0.0);
                if step.fract() != 0.0 || origin % step != 0.0 {
                    limitation(
                        limitations,
                        "fractional or offset numeric step requires native validation",
                    );
                } else if step == 1.0 {
                    schema["type"] = json!("integer");
                } else {
                    schema["multipleOf"] = json!(step);
                }
            }
            schema
        }
        "object" => {
            let mut properties = Map::new();
            let mut required = Vec::new();
            if let Some(dict) = node.get("dict").and_then(Value::as_object) {
                for (key, child) in dict {
                    let projected = visit(child, &format!("{path}.{key}"), limitations);
                    if projected.accepts_missing == Value::Bool(false) {
                        required.push(key.clone());
                    }
                    properties.insert(key.clone(), projected.schema);
                }
            }
            let mut schema = json!({ "type": "object", "properties": properties });
            if !required.is_empty() {
                schema["required"] = json!(required);
            }
            schema
        }
        "array" => {
            let item = node
                .get("inner")
                .map(|inner| visit(inner, &format!("{path}.items"), limitations).schema)
                .unwrap_or(Value::Bool(true));
            let mut schema = json!({ "type": "array", "items": item });
            if let Some(min) = meta
                .and_then(|meta| meta.get("min"))
                .and_then(Value::as_f64)
            {
                let inner_default = node
                    .get("inner")
                    .and_then(|inner| inner.get("meta"))
                    .and_then(|meta| meta.get("default"));
                if inner_default.is_none_or(Value::is_null) {
                    schema["minItems"] = json!(min.max(0.0).ceil());
                }
            }
            if let Some(max) = meta
                .and_then(|meta| meta.get("max"))
                .and_then(Value::as_f64)
            {
                if max < 0.0 {
                    schema = Value::Bool(false);
                } else {
                    schema["maxItems"] = json!(max.floor());
                }
            }
            schema
        }
        "dict" => {
            let values = node
                .get("inner")
                .map(|inner| visit(inner, &format!("{path}.values"), limitations).schema)
                .unwrap_or(Value::Bool(true));
            let mut schema = json!({ "type": "object", "additionalProperties": values });
            if let Some(key) = node.get("sKey") {
                let key = visit(key, &format!("{path}.keys"), limitations);
                let total_string = key.schema["type"] == "string"
                    && key.schema.get("minLength").is_none()
                    && key.schema.get("maxLength").is_none()
                    && key.schema.get("pattern").is_none();
                if total_string {
                    schema["propertyNames"] = key.schema;
                } else {
                    schema = json!({ "type": "object" });
                    limitation(
                        limitations,
                        "strict dictionary filtering and value validation require native validation",
                    );
                }
            }
            schema
        }
        "tuple" => {
            let values: Vec<Projected> = node
                .get("list")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .enumerate()
                .map(|(index, item)| visit(item, &format!("{path}.{index}"), limitations))
                .collect();
            let minimum = values
                .iter()
                .enumerate()
                .filter(|(_, value)| value.accepts_missing == Value::Bool(false))
                .map(|(index, _)| index + 1)
                .max()
                .unwrap_or(0);
            let mut schema = json!({ "type": "array" });
            if !values.is_empty() {
                schema["prefixItems"] = json!(
                    values
                        .iter()
                        .map(|value| value.schema.clone())
                        .collect::<Vec<_>>()
                );
            }
            if minimum > 0 {
                schema["minItems"] = json!(minimum);
            }
            schema
        }
        "union" => {
            let variants: Vec<Value> = node
                .get("list")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .enumerate()
                .map(|(index, item)| visit(item, &format!("{path}.{index}"), limitations).schema)
                .collect();
            if variants.is_empty() {
                Value::Bool(false)
            } else {
                json!({ "anyOf": variants })
            }
        }
        "transform" => {
            limitation(
                limitations,
                "transform callback validation and normalization are not executed or projected",
            );
            node.get("inner")
                .map(|inner| visit(inner, &format!("{path}.input"), limitations).schema)
                .unwrap_or(Value::Bool(true))
        }
        "lazy" => {
            if let Some(inner) = node.get("inner") {
                visit(inner, path, limitations).schema
            } else {
                limitation(
                    limitations,
                    "lazy schema has no native builder result or resolved inner schema",
                );
                Value::Bool(true)
            }
        }
        _ => {
            limitation(
                limitations,
                &format!("native schema type {kind} is not statically projected"),
            );
            Value::Bool(true)
        }
    };
    if meta
        .and_then(|meta| meta.get("loose"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        core = Value::Bool(true);
        limitation(
            limitations,
            "loose validation can replace invalid values with defaults",
        );
    }
    let unsupported = kind == "transform"
        || !matches!(
            kind,
            "const"
                | "boolean"
                | "string"
                | "number"
                | "object"
                | "array"
                | "dict"
                | "tuple"
                | "union"
                | "lazy"
        );
    let required = meta
        .and_then(|meta| meta.get("required"))
        .and_then(Value::as_bool)
        == Some(true);
    let default = meta.and_then(|meta| meta.get("default"));
    let accepts_missing = if required {
        Value::Bool(false)
    } else if unsupported {
        Value::String("unknown".into())
    } else if default.is_none_or(Value::is_null)
        || (limitations.is_empty() && validates(&core, default.unwrap()))
    {
        Value::Bool(true)
    } else {
        Value::String("unknown".into())
    };
    let mut schema = nullable(core, accepts_missing != Value::Bool(false));
    if let Value::Object(object) = &mut schema {
        let mut native = Map::new();
        if let Some(description) = meta.and_then(|meta| meta.get("description")) {
            if let Some(description) = description.as_str() {
                object.insert("description".into(), json!(description));
            } else if description.is_object() {
                native.insert("descriptions".into(), description.clone());
                if let Some(description) = description
                    .get("en")
                    .or_else(|| description.get(""))
                    .and_then(Value::as_str)
                {
                    object.insert("description".into(), json!(description));
                }
            }
        }
        for key in [
            "role", "extra", "hidden", "disabled", "collapse", "link", "comment", "badges",
            "loose", "volatile",
        ] {
            if let Some(value) = meta.and_then(|meta| meta.get(key)) {
                native.insert(key.into(), value.clone());
            }
        }
        if let Some(flags) = meta
            .and_then(|meta| meta.get("pattern"))
            .and_then(|pattern| pattern.get("flags"))
        {
            native.insert("patternFlags".into(), flags.clone());
        }
        if kind == "union" {
            native.insert("branchSelection".into(), json!("first-success"));
        }
        if accepts_missing == Value::String("unknown".into()) {
            native.insert("omissionValidation".into(), json!("runtime"));
        }
        let own_limitations = &limitations[limitation_start..];
        if !own_limitations.is_empty() {
            native.insert("type".into(), json!(kind));
            for key in ["min", "max", "step", "pattern"] {
                if let Some(value) = meta.and_then(|meta| meta.get(key)) {
                    native.insert(key.into(), value.clone());
                }
            }
            native.insert("limitations".into(), json!(own_limitations));
        }
        if !native.is_empty() {
            object.insert("x-cordis".into(), Value::Object(native));
        }
        if let Some(default) = default.filter(|value| !value.is_null()) {
            object.insert("default".into(), default.clone());
        }
    }
    Projected {
        schema,
        accepts_missing,
    }
}

fn nullable(core: Value, accepts: bool) -> Value {
    match core {
        Value::Bool(true) if accepts => Value::Bool(true),
        Value::Bool(false) if accepts => json!({ "type": "null" }),
        Value::Bool(false) => Value::Bool(false),
        Value::Bool(true) => json!({ "not": { "type": "null" } }),
        Value::Object(mut object) => {
            if let Some(Value::String(kind)) = object.get("type").cloned() {
                if accepts && kind != "null" {
                    object.insert("type".into(), json!([kind, "null"]));
                } else if !accepts && kind == "null" {
                    return Value::Bool(false);
                }
            } else if accepts {
                let core = Value::Object(std::mem::take(&mut object));
                return json!({ "anyOf": [core, { "type": "null" }] });
            } else {
                object.insert("not".into(), json!({ "type": "null" }));
            }
            Value::Object(object)
        }
        other => other,
    }
}

fn validates(schema: &Value, value: &Value) -> bool {
    if let Value::Bool(valid) = schema {
        return *valid;
    }
    let Some(schema) = schema.as_object() else {
        return true;
    };
    if let Some(expected) = schema.get("const")
        && expected != value
    {
        return false;
    }
    if let Some(variants) = schema.get("enum").and_then(Value::as_array)
        && !variants.contains(value)
    {
        return false;
    }
    if let Some(kind) = schema.get("type") {
        let matches = |kind: &str| match kind {
            "null" => value.is_null(),
            "boolean" => value.is_boolean(),
            "string" => value.is_string(),
            "number" => value.is_number(),
            "integer" => {
                value.as_i64().is_some()
                    || value.as_u64().is_some()
                    || value.as_f64().is_some_and(|number| number.fract() == 0.0)
            }
            "array" => value.is_array(),
            "object" => value.is_object(),
            _ => true,
        };
        let valid = match kind {
            Value::String(kind) => matches(kind),
            Value::Array(kinds) => kinds.iter().filter_map(Value::as_str).any(matches),
            _ => true,
        };
        if !valid {
            return false;
        }
    }
    if let Some(any) = schema.get("anyOf").and_then(Value::as_array)
        && !any.iter().any(|item| validates(item, value))
    {
        return false;
    }
    if let Some(all) = schema.get("allOf").and_then(Value::as_array)
        && !all.iter().all(|item| validates(item, value))
    {
        return false;
    }
    if let Some(not) = schema.get("not")
        && validates(not, value)
    {
        return false;
    }
    if let Some(number) = value.as_f64() {
        if schema
            .get("minimum")
            .and_then(Value::as_f64)
            .is_some_and(|minimum| number < minimum)
        {
            return false;
        }
        if schema
            .get("maximum")
            .and_then(Value::as_f64)
            .is_some_and(|maximum| number > maximum)
        {
            return false;
        }
        if schema
            .get("multipleOf")
            .and_then(Value::as_f64)
            .is_some_and(|step| step != 0.0 && (number / step).fract() != 0.0)
        {
            return false;
        }
    }
    if let Some(text) = value.as_str() {
        let length = text.chars().count() as f64;
        if schema
            .get("minLength")
            .and_then(Value::as_f64)
            .is_some_and(|minimum| length < minimum)
        {
            return false;
        }
        if schema
            .get("maxLength")
            .and_then(Value::as_f64)
            .is_some_and(|maximum| length > maximum)
        {
            return false;
        }
    }
    if let Some(values) = value.as_array() {
        if schema
            .get("minItems")
            .and_then(Value::as_u64)
            .is_some_and(|minimum| values.len() < minimum as usize)
        {
            return false;
        }
        if schema
            .get("maxItems")
            .and_then(Value::as_u64)
            .is_some_and(|maximum| values.len() > maximum as usize)
        {
            return false;
        }
        if let Some(items) = schema.get("items")
            && !values.iter().all(|item| validates(items, item))
        {
            return false;
        }
        if let Some(prefix) = schema.get("prefixItems").and_then(Value::as_array) {
            for (item, schema) in values.iter().zip(prefix) {
                if !validates(schema, item) {
                    return false;
                }
            }
        }
    }
    if let Some(object) = value.as_object() {
        if let Some(required) = schema.get("required").and_then(Value::as_array)
            && required
                .iter()
                .any(|key| object.get(key.as_str().unwrap_or_default()).is_none())
        {
            return false;
        }
        if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
            for (key, value) in object {
                if let Some(schema) = properties.get(key)
                    && !validates(schema, value)
                {
                    return false;
                }
            }
        }
        if schema.get("additionalProperties").and_then(Value::as_bool) == Some(false)
            && let Some(properties) = schema.get("properties").and_then(Value::as_object)
            && object.keys().any(|key| !properties.contains_key(key))
        {
            return false;
        }
    }
    true
}

fn portable_pattern(pattern: &str) -> bool {
    !pattern.contains("\\")
        && !pattern.contains("(?")
        && !pattern.contains("\\p{")
        && !pattern.contains("\\P{")
}

fn limitation(limitations: &mut Vec<String>, message: &str) {
    if !limitations.iter().any(|existing| existing == message) {
        limitations.push(message.to_string());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recursive_definitions_metadata_and_defaults_are_projected() {
        let projection = project_native(&json!({
            "type": "object",
            "meta": { "required": true, "role": "config" },
            "definitions": {
                "Node": {
                    "type": "object",
                    "dict": {
                        "value": { "type": "string", "meta": { "required": true, "role": "secret", "default": 1 } },
                        "next": { "$ref": "#/$defs/Node" }
                    }
                }
            },
            "dict": { "root": { "$ref": "#/$defs/Node" } }
        }));
        assert_eq!(
            projection.definitions["Node"]["type"],
            json!(["object", "null"])
        );
        assert_eq!(
            projection.definitions["Node"]["properties"]["next"]["$ref"],
            "#/$defs/Node"
        );
        assert_eq!(
            projection.definitions["Node"]["properties"]["value"]["x-cordis"]["role"],
            "secret"
        );
        assert_eq!(projection.accepts_missing, false);
        assert_eq!(
            project_native(&json!({ "type": "string", "meta": { "default": 1 } })).accepts_missing,
            "unknown"
        );
    }
}
