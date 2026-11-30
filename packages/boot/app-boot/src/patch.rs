//! `cordis.patch.yml` parser and layered patch applicator aligned with `vendor/include/src/patch.ts`.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct EntryOptions {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub disabled: Option<Value>,
    #[serde(default)]
    pub inject: Vec<String>,
    #[serde(default)]
    pub group: bool,
    #[serde(default)]
    pub config: Value,
    #[serde(default)]
    pub children: Vec<EntryOptions>,
}

#[derive(Debug, Clone)]
pub struct PatchOptions {
    pub id: Option<String>,
    pub name: Option<String>,
    pub insert: Option<Vec<EntryOptions>>,
    pub overrides: serde_json::Map<String, Value>,
}

/// Sentinel object produced when YAML carries a `!!js` / `!js` tag.
pub const JS_EXPR_KEY: &str = "$dshJsExpr";

/// Rewrite YAML `!!js` secondary tags at value positions into `!js` without touching
/// quoted strings, comments, or literal/folded block scalars (`|` / `>`).
pub fn normalize_js_tags(yaml: &str) -> String {
    let yaml = yaml.strip_prefix('\u{feff}').unwrap_or(yaml);
    let mut out = String::with_capacity(yaml.len());
    let mut block_scalar_indent: Option<usize> = None;

    for raw_line in yaml.split_inclusive('\n') {
        let indent = raw_line.bytes().take_while(|&b| b == b' ').count();
        let trimmed = raw_line.trim();

        if let Some(base_indent) = block_scalar_indent {
            if trimmed.is_empty() || indent > base_indent {
                out.push_str(raw_line);
                continue;
            }
            block_scalar_indent = None;
        }

        let rewritten = rewrite_line_js_tag(raw_line);
        out.push_str(&rewritten);

        // Detect start of a block scalar (`|` or `>` optionally with `-`/`+`) outside comments/quotes.
        let code_part = strip_trailing_comment(raw_line.trim_end_matches(['\r', '\n']));
        let code_trim = code_part.trim_end();
        if (code_trim.ends_with('|')
            || code_trim.ends_with("|-")
            || code_trim.ends_with("|+")
            || code_trim.ends_with('>')
            || code_trim.ends_with(">-")
            || code_trim.ends_with(">+"))
            && let Some(colon_pos) = code_trim.find(':')
                && code_trim[colon_pos + 1..].trim().starts_with(['|', '>']) {
                    block_scalar_indent = Some(indent);
                }
    }

    out
}

fn strip_trailing_comment(line: &str) -> &str {
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let bytes = line.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        if escaped {
            escaped = false;
            continue;
        }
        if in_double && b == b'\\' {
            escaped = true;
            continue;
        }
        if !in_double && b == b'\'' {
            in_single = !in_single;
            continue;
        }
        if !in_single && b == b'"' {
            in_double = !in_double;
            continue;
        }
        if !in_single && !in_double && b == b'#'
            && (i == 0 || bytes[i - 1].is_ascii_whitespace()) {
                return &line[..i];
            }
    }
    line
}

fn rewrite_line_js_tag(line: &str) -> String {
    let bytes = line.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut escaped = false;
    let mut i = 0;

    while i < bytes.len() {
        let b = bytes[i];
        if escaped {
            escaped = false;
            i += 1;
            continue;
        }
        if in_double && b == b'\\' {
            escaped = true;
            i += 1;
            continue;
        }
        if !in_double && b == b'\'' {
            in_single = !in_single;
            i += 1;
            continue;
        }
        if !in_single && b == b'"' {
            in_double = !in_double;
            i += 1;
            continue;
        }
        if b >= 0x80 {
            i += line[i..].chars().next().map_or(1, char::len_utf8);
            continue;
        }
        if !in_single && !in_double {
            if b == b'#' && (i == 0 || bytes[i - 1].is_ascii_whitespace()) {
                break;
            }
            if line[i..].starts_with("!!js") {
                let before_ok = i == 0 || bytes[i - 1].is_ascii_whitespace() || bytes[i - 1] == b':';
                let after = bytes.get(i + 4).copied();
                let after_ok = after.is_none_or(|c| c.is_ascii_whitespace());
                if before_ok && after_ok {
                    let mut res = String::with_capacity(line.len());
                    res.push_str(&line[..i]);
                    res.push_str("!js");
                    res.push_str(&line[i + 4..]);
                    return res;
                }
            }
        }
        i += 1;
    }

    line.to_string()
}

/// Convert a `serde_yaml_ng::Value` into `serde_json::Value`, preserving `!!js` / `!js` tags
/// as `{ "$dshJsExpr": "<expr>" }` for deferred evaluation against `Context`.
pub fn yaml_to_json_preserving_js(val: serde_yaml_ng::Value) -> Value {
    match val {
        serde_yaml_ng::Value::Null => Value::Null,
        serde_yaml_ng::Value::Bool(b) => Value::Bool(b),
        serde_yaml_ng::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                json!(i)
            } else if let Some(u) = n.as_u64() {
                json!(u)
            } else if let Some(f) = n.as_f64() {
                json!(f)
            } else {
                Value::Null
            }
        }
        serde_yaml_ng::Value::String(s) => Value::String(s),
        serde_yaml_ng::Value::Sequence(seq) => {
            Value::Array(seq.into_iter().map(yaml_to_json_preserving_js).collect())
        }
        serde_yaml_ng::Value::Mapping(map) => {
            let mut obj = serde_json::Map::new();
            for (k, v) in map {
                if let Some(ks) = k.as_str() {
                    obj.insert(ks.to_string(), yaml_to_json_preserving_js(v));
                }
            }
            Value::Object(obj)
        }
        serde_yaml_ng::Value::Tagged(tagged) => {
            let tag = tagged.tag.to_string();
            let inner = yaml_to_json_preserving_js(tagged.value);
            if (tag == "!!js" || tag == "!js" || tag == "tag:yaml.org,2002:js")
                && let Some(s) = inner.as_str() {
                    return json!({ JS_EXPR_KEY: s });
                }
            inner
        }
    }
}

pub fn parse_patch_yaml(yaml: &str) -> anyhow::Result<Vec<PatchOptions>> {
    if yaml.trim().is_empty() {
        return Ok(Vec::new());
    }
    let normalized = normalize_js_tags(yaml);
    let doc: serde_yaml_ng::Value = serde_yaml_ng::from_str(&normalized)?;
    let json_val = yaml_to_json_preserving_js(doc);
    let Some(arr) = json_val.as_array() else {
        return Ok(Vec::new());
    };

    let mut patches = Vec::with_capacity(arr.len());
    for item in arr {
        let Some(obj) = item.as_object() else {
            continue;
        };
        let id = obj.get("id").and_then(|v| v.as_str()).map(|s| s.to_string());
        let name = obj
            .get("name")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let insert = obj.get("insert").and_then(|v| v.as_array()).map(|items| {
            items
                .iter()
                .filter_map(parse_entry_value)
                .collect::<Vec<_>>()
        });
        let mut overrides = obj.clone();
        overrides.remove("id");
        overrides.remove("name");
        overrides.remove("insert");
        patches.push(PatchOptions {
            id,
            name,
            insert,
            overrides,
        });
    }
    Ok(patches)
}

fn parse_entry_value(v: &Value) -> Option<EntryOptions> {
    let obj = v.as_object()?;
    let id = obj.get("id").and_then(|x| x.as_str()).map(|s| s.to_string());
    let name = obj
        .get("name")
        .and_then(|x| x.as_str())
        .map(|s| s.to_string());
    let disabled = obj.get("disabled").cloned();
    let inject = obj
        .get("inject")
        .and_then(|x| x.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|s| s.as_str().map(|st| st.to_string()))
                .collect()
        })
        .unwrap_or_default();
    let group = obj.get("group").and_then(|x| x.as_bool()).unwrap_or(false);
    let config = obj.get("config").cloned().unwrap_or(Value::Null);
    let children = if group {
        config
            .as_array()
            .map(|arr| arr.iter().filter_map(parse_entry_value).collect())
            .unwrap_or_default()
    } else {
        Vec::new()
    };
    Some(EntryOptions {
        id,
        name,
        disabled,
        inject,
        group,
        config,
        children,
    })
}

fn find_entry_mut<'a>(list: &'a mut [EntryOptions], id: &str) -> Option<&'a mut EntryOptions> {
    for entry in list.iter_mut() {
        if entry.id.as_deref() == Some(id) {
            return Some(entry);
        }
        if entry.group
            && let Some(found) = find_entry_mut(&mut entry.children, id) {
                return Some(found);
            }
    }
    None
}

fn entry_exists(list: &[EntryOptions], id: &str) -> bool {
    for entry in list {
        if entry.id.as_deref() == Some(id) {
            return true;
        }
        if entry.group && entry_exists(&entry.children, id) {
            return true;
        }
    }
    false
}

/// Apply ordered `patches` over `data` (mirrors `applyPatches` in `vendor/include/src/patch.ts`,
/// including nested `group: true` entries and group-targeted inserts).
pub fn apply_patches(mut data: Vec<EntryOptions>, patches: &[PatchOptions]) -> Vec<EntryOptions> {
    for patch in patches {
        if let Some(ref insert_list) = patch.insert {
            if let Some(ref target_id) = patch.id {
                if let Some(target) = find_entry_mut(&mut data, target_id) {
                    if target.group {
                        target.children.extend(insert_list.iter().cloned());
                    } else {
                        tracing::warn!("patch insert: entry {target_id:?} is not a group");
                    }
                } else {
                    tracing::warn!("patch insert: entry {target_id:?} not found");
                }
            } else {
                data.extend(insert_list.iter().cloned());
            }
            continue;
        }

        let Some(ref id) = patch.id else {
            tracing::warn!("patch: id is required for non-insert patches");
            continue;
        };
        if !entry_exists(&data, id) {
            tracing::warn!("patch: entry {id:?} not found");
            continue;
        }
        let Some(target) = find_entry_mut(&mut data, id) else {
            continue;
        };
        if let Some(ref expected_name) = patch.name
            && target.name.as_deref() != Some(expected_name.as_str()) {
                tracing::warn!(
                    "patch: name mismatch for {id:?} (expected {:?}, got {expected_name:?})",
                    target.name
                );
                continue;
            }
        for (k, v) in &patch.overrides {
            match k.as_str() {
                "disabled" => target.disabled = Some(v.clone()),
                "config" => {
                    target.config = v.clone();
                    if target.group {
                        target.children = v
                            .as_array()
                            .map(|arr| arr.iter().filter_map(parse_entry_value).collect())
                            .unwrap_or_default();
                    }
                }
                "inject" => {
                    if let Some(arr) = v.as_array() {
                        target.inject = arr
                            .iter()
                            .filter_map(|x| x.as_str().map(|s| s.to_string()))
                            .collect();
                    }
                }
                "group" => target.group = v.as_bool().unwrap_or(false),
                _ => {}
            }
        }
    }

    data
}

/// Flatten active tree entries (expanding `group: true` containers) in mount order.
pub fn flatten_entries(entries: &[EntryOptions], ctx: &ContextLike) -> Vec<EntryOptions> {
    let _ = ctx;
    let mut out = Vec::new();
    for e in entries {
        if e.group {
            out.extend(flatten_entries(&e.children, ctx));
        } else {
            out.push(e.clone());
        }
    }
    out
}

pub struct ContextLike;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_js_tags_strips_utf8_bom_and_handles_multibyte_chars() {
        let input = "\u{feff}# 中文注释\nfoo: !!js ctx.bar # 尾部中文\nbaz: 中文\n";
        let out = normalize_js_tags(input);
        assert_eq!(out, "# 中文注释\nfoo: !js ctx.bar # 尾部中文\nbaz: 中文\n");
    }
}
