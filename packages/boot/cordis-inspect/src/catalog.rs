//! Generated upstream Cordis API catalog and progressive Service/Event queries.

use std::collections::HashSet;
use std::sync::OnceLock;

use serde_json::{Value, json};

fn catalog() -> &'static Value {
    static CATALOG: OnceLock<Value> = OnceLock::new();
    CATALOG.get_or_init(|| {
        serde_json::from_str(include_str!("catalog.json"))
            .expect("valid generated Cordis API catalog")
    })
}

fn array(name: &str) -> &'static [Value] {
    catalog()[name].as_array().expect("catalog array")
}

fn references(text: &str, name: &str) -> bool {
    text.split(|ch: char| !(ch.is_alphanumeric() || ch == '_' || ch == '$'))
        .any(|token| token == name)
}

fn referenced_type_closure(seeds: &[String]) -> Vec<Value> {
    let types = array("TYPE_API");
    let mut included = HashSet::new();
    let mut frontier = seeds.to_vec();
    while !frontier.is_empty() {
        let mut next = Vec::new();
        for entry in types {
            let name = entry["name"].as_str().unwrap_or_default();
            if included.contains(name) {
                continue;
            }
            let declaration = entry["declaration"].as_str().unwrap_or_default();
            if frontier.iter().any(|seed| references(seed, name)) {
                included.insert(name.to_string());
                next.push(declaration.to_string());
            }
        }
        frontier = next;
    }
    types
        .iter()
        .filter(|entry| included.contains(entry["name"].as_str().unwrap_or_default()))
        .cloned()
        .collect()
}

fn context_property(key: &str) -> String {
    if key.chars().enumerate().all(|(index, ch)| {
        ch == '_' || ch == '$' || ch.is_alphabetic() || (index > 0 && ch.is_alphanumeric())
    }) {
        format!("ctx.{key}")
    } else {
        format!("ctx[{}]", serde_json::to_string(key).unwrap())
    }
}

pub fn query_service(key: Option<&str>) -> Result<Value, String> {
    let services = array("SERVICE_API");
    if key.is_none() {
        return Ok(json!({
            "mode": "catalog",
            "services": services.iter().map(|service| json!({
                "key": service["key"],
                "description": service["summary"],
                "methods": service["methods"].as_array().unwrap().iter().map(|method| json!({ "signature": method["signature"] })).collect::<Vec<_>>(),
            })).collect::<Vec<_>>(),
        }));
    }
    let key = key.expect("checked above");
    let service = services
        .iter()
        .find(|service| service["key"].as_str() == Some(key))
        .ok_or_else(|| format!("no catalogued Service named \"{key}\""))?;
    let signatures: Vec<String> = service["methods"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|method| method["signature"].as_str().map(ToString::to_string))
        .collect();
    Ok(json!({
        "mode": "service",
        "service": {
            "key": service["key"],
            "description": service["description"],
            "access": {
                "optional": { "expression": format!("ctx.get({})", serde_json::to_string(key).unwrap()), "requiresUndefinedCheck": true },
                "hardDependency": { "inject": [key], "expression": context_property(key) },
            },
            "methods": service["methods"],
        },
        "referencedTypes": referenced_type_closure(&signatures),
    }))
}

pub fn query_event(name: Option<&str>) -> Result<Value, String> {
    let events: Vec<&Value> = array("EVENT_API")
        .iter()
        .filter(|event| {
            !event["name"]
                .as_str()
                .unwrap_or_default()
                .starts_with("cordis/")
        })
        .collect();
    if name.is_none() {
        return Ok(json!({
            "mode": "catalog",
            "events": events.iter().map(|event| json!({
                "name": event["name"],
                "description": event["summary"],
                "mode": event["mode"],
                "signature": event["signature"],
            })).collect::<Vec<_>>(),
        }));
    }
    let name = name.expect("checked above");
    let event = events
        .into_iter()
        .find(|event| event["name"].as_str() == Some(name))
        .ok_or_else(|| format!("no catalogued Event named \"{name}\""))?;
    let signature = event["signature"].as_str().unwrap_or_default().to_string();
    Ok(json!({
        "mode": "event",
        "event": {
            "name": event["name"],
            "description": event["description"],
            "mode": event["mode"],
            "signature": event["signature"],
            "parameters": event["parameters"],
        },
        "referencedTypes": referenced_type_closure(&[signature]),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalogs_match_generated_upstream_counts_and_progressive_queries() {
        assert_eq!(array("SERVICE_API").len(), 120);
        assert_eq!(array("EVENT_API").len(), 100);
        let services = query_service(None).unwrap();
        assert_eq!(services["mode"], "catalog");
        assert_eq!(services["services"].as_array().unwrap().len(), 120);
        let events = query_event(None).unwrap();
        assert_eq!(events["events"].as_array().unwrap().len(), 94);
        let service = query_service(Some("tools")).unwrap();
        assert_eq!(service["mode"], "service");
        assert_eq!(
            service["service"]["access"]["hardDependency"]["expression"],
            "ctx.tools"
        );
        assert!(!service["referencedTypes"].as_array().unwrap().is_empty());
        let event = query_event(Some("session/event")).unwrap();
        assert_eq!(event["mode"], "event");
        assert_eq!(event["event"]["mode"], "emit");
        assert!(!event["referencedTypes"].as_array().unwrap().is_empty());
        assert!(query_event(Some("cordis/request-run")).is_err());
    }
}
