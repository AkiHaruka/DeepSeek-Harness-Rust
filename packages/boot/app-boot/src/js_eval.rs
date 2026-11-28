//! Fail-loud evaluator for the `!!js` expression subset used in
//! official `cordis.patch.yml` bundles.

use dsh_cordis::Context;
use dsh_util::dsh_home_path;
use serde_json::Value;
use std::path::Path;

use crate::patch::JS_EXPR_KEY;

pub(crate) const JS_SOURCE_KEY: &str = "$dshPatchSource";
pub(crate) const SDK_PRESET_SKILLS_EXPR: &str = "process.getBuiltinModule('node:path').join(process.getBuiltinModule('node:path').dirname(process.getBuiltinModule('node:module').createRequire(baseUrl).resolve('@deepseek-ai/dsh-agent-preset/package.json')), 'skills')";

pub fn eval_js_value(val: &Value, ctx: &Context) -> anyhow::Result<Value> {
    match val {
        Value::Object(map) => {
            if map.get(JS_EXPR_KEY).and_then(Value::as_str) == Some(SDK_PRESET_SKILLS_EXPR)
                && let Some(source) = map.get(JS_SOURCE_KEY).and_then(Value::as_str)
            {
                return preset_skills_directory(Path::new(source));
            }
            if map.len() == 1
                && let Some(expr) = map.get(JS_EXPR_KEY).and_then(Value::as_str)
            {
                return eval_js_expr(expr.trim(), ctx);
            }
            let mut out = serde_json::Map::new();
            for (k, v) in map {
                out.insert(k.clone(), eval_js_value(v, ctx)?);
            }
            Ok(Value::Object(out))
        }
        Value::Array(arr) => {
            let mut out = Vec::with_capacity(arr.len());
            for v in arr {
                out.push(eval_js_value(v, ctx)?);
            }
            Ok(Value::Array(out))
        }
        other => Ok(other.clone()),
    }
}

fn preset_skills_directory(patch: &Path) -> anyhow::Result<Value> {
    let source = patch.canonicalize()?;
    for ancestor in source.ancestors().skip(1) {
        for root in [
            ancestor.join("node_modules/@deepseek-ai/dsh-agent-preset"),
            ancestor.join("packages/preset/agent-preset"),
        ] {
            let Ok(manifest) = std::fs::read(root.join("package.json")) else {
                continue;
            };
            let Ok(package) = serde_json::from_slice::<Value>(&manifest) else {
                continue;
            };
            let skills = root.join("skills");
            if package["name"] == "@deepseek-ai/dsh-agent-preset" && skills.is_dir() {
                let canonical = skills.canonicalize()?;
                return Ok(Value::String(canonical.to_string_lossy().into_owned()));
            }
        }
    }
    anyhow::bail!("could not resolve @deepseek-ai/dsh-agent-preset skills from patch {}", patch.display())
}

pub fn eval_js_expr(expr: &str, ctx: &Context) -> anyhow::Result<Value> {
    let expr = strip_outer_parens(expr.trim());

    // 0. String / number / boolean literals (used in ternary branches or wrappers)
    if expr == "true" {
        return Ok(Value::Bool(true));
    }
    if expr == "false" {
        return Ok(Value::Bool(false));
    }
    if expr == "null" || expr == "undefined" {
        return Ok(Value::Null);
    }
    if expr == "[]" {
        return Ok(Value::Array(Vec::new()));
    }
    if is_quoted_literal(expr) {
        return Ok(Value::String(strip_quotes(expr).to_string()));
    }
    if let Ok(n) = expr.parse::<i64>() {
        return Ok(Value::Number(n.into()));
    }

    // 0b. Top-level ternary: `cond ? a : b`
    if let Some((cond_s, t_s, f_s)) = split_top_level_ternary(expr) {
        let cond = eval_js_expr(cond_s, ctx)?;
        return if is_truthy(&cond) {
            eval_js_expr(t_s, ctx)
        } else {
            eval_js_expr(f_s, ctx)
        };
    }

    // 0c. Top-level nullish coalescing: `lhs ?? rhs`
    if let Some((lhs, rhs)) = split_top_level_operator(expr, "??") {
        let lv = eval_js_expr(lhs, ctx)?;
        return if lv.is_null() {
            eval_js_expr(rhs, ctx)
        } else {
            Ok(lv)
        };
    }

    for (operator, require_truthy) in [("||", false), ("&&", true)] {
        if let Some((lhs, rhs)) = split_top_level_operator(expr, operator) {
            let value = eval_js_expr(lhs, ctx)?;
            return if is_truthy(&value) == require_truthy {
                eval_js_expr(rhs, ctx)
            } else {
                Ok(value)
            };
        }
    }

    // 0c. Top-level strict equality: `lhs === rhs` or `lhs !== rhs`
    if let Some((lhs, rhs, negate)) = split_top_level_eq(expr) {
        let lv = eval_js_expr(lhs, ctx)?;
        let rv = eval_js_expr(rhs, ctx)?;
        let eq = lv == rv;
        return Ok(Value::Bool(if negate { !eq } else { eq }));
    }

    // 1. process.cwd()
    if expr == "process.cwd()" {
        let cwd = std::env::current_dir()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|_| ".".to_string());
        return Ok(Value::String(cwd));
    }

    if let Some(inner) = expr.strip_prefix("process.getBuiltinModule('node:path').resolve(")
        .and_then(|rest| rest.strip_suffix(')'))
    {
        let value = eval_js_expr(inner, ctx)?;
        let path = value.as_str().ok_or_else(|| anyhow::anyhow!("node:path.resolve requires a string"))?;
        let absolute = if path.is_empty() { std::env::current_dir()? } else { std::path::absolute(path)? };
        return Ok(Value::String(absolute.to_string_lossy().into_owned()));
    }

    // 2. process.platform comparisons
    let platform = current_node_platform();
    if expr == "process.platform" {
        return Ok(Value::String(platform.to_string()));
    }
    if let Some(rhs) = expr.strip_prefix("process.platform ===").map(str::trim) {
        return Ok(Value::Bool(platform == strip_quotes(rhs)));
    }
    if let Some(rhs) = expr.strip_prefix("process.platform !==").map(str::trim) {
        return Ok(Value::Bool(platform != strip_quotes(rhs)));
    }

    // 3. !ctx.get('service')
    if let Some(inner) = expr.strip_prefix("!ctx.get(").and_then(|s| s.strip_suffix(')')) {
        let svc = strip_quotes(inner.trim());
        return Ok(Value::Bool(!ctx.has_service(svc)));
    }

    if let Some((source, field)) = expr.strip_prefix("ctx.get(")
        .and_then(|rest| rest.split_once(")?."))
        && is_quoted_literal(source.trim())
        && !field.is_empty()
        && field.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        let service = strip_quotes(source.trim());
        return Ok(ctx.get_named(service)
            .and_then(|entry| entry.downcast::<serde_json::Map<String, Value>>().ok())
            .and_then(|entry| entry.get(field).cloned())
            .unwrap_or(Value::Null));
    }

    // 4. dshHomePath('a', 'b', ...)
    if let Some(inner) = expr
        .strip_prefix("dshHomePath(")
        .and_then(|s| s.strip_suffix(')'))
    {
        let segs: Vec<&str> = inner
            .split(',')
            .map(|s| strip_quotes(s.trim()))
            .filter(|s| !s.is_empty())
            .collect();
        return Ok(Value::String(
            dsh_home_path(&segs).to_string_lossy().into_owned(),
        ));
    }

    // 5. Number(inner)
    if let Some(inner) = expr.strip_prefix("Number(").and_then(|s| s.strip_suffix(')')) {
        let v = eval_js_expr(inner.trim(), ctx)?;
        return match v {
            Value::Number(_) => Ok(v),
            Value::String(s) => s
                .trim()
                .parse::<i64>()
                .map(|n| Value::Number(n.into()))
                .or_else(|_| {
                    s.trim()
                        .parse::<f64>()
                        .ok()
                        .and_then(serde_json::Number::from_f64)
                        .map(Value::Number)
                        .ok_or_else(|| anyhow::anyhow!("invalid Number() !!js argument: {s:?}"))
                }),
            other => anyhow::bail!("Number() !!js cannot convert {other}"),
        };
    }

    if let Some(inner) = expr.strip_prefix("JSON.parse(").and_then(|s| s.strip_suffix(')')) {
        let value = eval_js_expr(inner, ctx)?;
        let json = value.as_str().ok_or_else(|| anyhow::anyhow!("JSON.parse() requires a string"))?;
        return serde_json::from_str(json).map_err(|err| anyhow::anyhow!("invalid JSON.parse() input: {err}"));
    }

    // 6. process.env.VAR ?? 'default' or process.env.VAR || 'default'
    if let Some(rest) = expr.strip_prefix("process.env.") {
        if let Some((var, fallback)) = rest.split_once("??").or_else(|| rest.split_once("||")) {
            let var = var.trim();
            let env_val = std::env::var(var).ok().filter(|s| !s.is_empty());
            return match env_val {
                Some(s) => Ok(Value::String(s)),
                None => eval_js_expr(fallback.trim(), ctx),
            };
        }
        if rest.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Ok(match std::env::var(rest.trim()).ok() {
                Some(s) => Value::String(s),
                None => Value::Null,
            });
        }
    }

    // 7. !process.env.VAR
    if let Some(var) = expr.strip_prefix("!process.env.")
        && var.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            let present = std::env::var(var.trim())
                .map(|s| !s.is_empty())
                .unwrap_or(false);
            return Ok(Value::Bool(!present));
        }

    // 8. ctx.<service>.<field> (e.g. ctx.headlessStartup.task)
    if let Some(rest) = expr.strip_prefix("ctx.")
        && let Some((svc_name, field)) = rest.split_once('.')
            && svc_name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '_')
                && field.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            {
                if let Some(svc) = ctx.get_named(svc_name)
                    && let Some(map) = svc.downcast_ref::<serde_json::Map<String, Value>>() {
                        return Ok(map.get(field).cloned().unwrap_or(Value::Null));
                    }
                return Ok(Value::Null);
            }

    // 9. Fail loud on unsupported !!js expression instead of silently returning null.
    anyhow::bail!("unsupported !!js expression in config: {expr:?}")
}

fn current_node_platform() -> &'static str {
    if cfg!(target_os = "windows") {
        "win32"
    } else if cfg!(target_os = "macos") {
        "darwin"
    } else {
        "linux"
    }
}

fn strip_quotes(s: &str) -> &str {
    if is_quoted_literal(s) {
        &s[1..s.len() - 1]
    } else {
        s
    }
}

fn is_quoted_literal(s: &str) -> bool {
    if s.len() < 2 {
        return false;
    }
    let quote = s.as_bytes()[0];
    if (quote != b'\'' && quote != b'"') || s.as_bytes()[s.len() - 1] != quote {
        return false;
    }
    let mut escaped = false;
    for (i, b) in s.bytes().enumerate().skip(1).take(s.len() - 2) {
        if escaped {
            escaped = false;
            continue;
        }
        if b == b'\\' {
            escaped = true;
            continue;
        }
        if b == quote && i < s.len() - 1 {
            return false;
        }
    }
    !escaped
}

fn strip_outer_parens(mut s: &str) -> &str {
    loop {
        if !(s.starts_with('(') && s.ends_with(')')) {
            return s;
        }
        let mut depth = 0usize;
        let mut in_quote: Option<u8> = None;
        let mut escaped = false;
        let mut wraps_all = true;
        let bytes = s.as_bytes();
        for (i, &b) in bytes.iter().enumerate() {
            if let Some(q) = in_quote {
                if escaped {
                    escaped = false;
                } else if b == b'\\' {
                    escaped = true;
                } else if b == q {
                    in_quote = None;
                }
                continue;
            }
            match b {
                b'\'' | b'"' => in_quote = Some(b),
                b'(' => depth += 1,
                b')' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 && i + 1 < bytes.len() {
                        wraps_all = false;
                        break;
                    }
                }
                _ => {}
            }
        }
        if wraps_all && depth == 0 {
            s = s[1..s.len() - 1].trim();
        } else {
            return s;
        }
    }
}

fn is_truthy(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(b) => *b,
        Value::Number(n) => n.as_f64().is_some_and(|x| x != 0.0 && !x.is_nan()),
        Value::String(s) => !s.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

fn split_top_level_ternary(s: &str) -> Option<(&str, &str, &str)> {
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut in_quote: Option<u8> = None;
    let mut escaped = false;
    let mut q_pos: Option<usize> = None;
    let mut ternary_depth = 0usize;

    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = in_quote {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == q {
                in_quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' => in_quote = Some(b),
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth = depth.saturating_sub(1),
            b'?' if depth == 0 => {
                // Skip nullish coalescing and optional property access.
                if matches!(bytes.get(i + 1), Some(b'?' | b'.')) {
                    i += 2;
                    continue;
                }
                if q_pos.is_none() {
                    q_pos = Some(i);
                } else {
                    ternary_depth += 1;
                }
            }
            b':' if depth == 0 && q_pos.is_some() => {
                if ternary_depth == 0 {
                    let q = q_pos?;
                    return Some((s[..q].trim(), s[q + 1..i].trim(), s[i + 1..].trim()));
                }
                ternary_depth -= 1;
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn split_top_level_eq(s: &str) -> Option<(&str, &str, bool)> {
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut in_quote: Option<u8> = None;
    let mut escaped = false;
    let mut i = 0;
    while i + 2 < bytes.len() {
        let b = bytes[i];
        if let Some(q) = in_quote {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == q {
                in_quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' => in_quote = Some(b),
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth = depth.saturating_sub(1),
            b'=' if depth == 0 && &bytes[i..i + 3] == b"===" => {
                return Some((s[..i].trim(), s[i + 3..].trim(), false));
            }
            b'!' if depth == 0 && &bytes[i..i + 3] == b"!==" => {
                return Some((s[..i].trim(), s[i + 3..].trim(), true));
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn split_top_level_operator<'a>(s: &'a str, operator: &str) -> Option<(&'a str, &'a str)> {
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut in_quote: Option<u8> = None;
    let mut escaped = false;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = in_quote {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == q {
                in_quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' => in_quote = Some(b),
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth = depth.saturating_sub(1),
            _ if depth == 0 && bytes[i..].starts_with(operator.as_bytes()) => {
                let lhs = s[..i].trim();
                let rhs = s[i + operator.len()..].trim();
                if !lhs.is_empty() && !rhs.is_empty() {
                    return Some((lhs, rhs));
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

#[cfg(test)]
mod js_eval_unit_tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn official_profile_conditions_short_circuit_unavailable_branches() {
        let ctx = Context::root();
        let desktop = "ctx.get('profileContext')?.name === 'desktop' && unavailable() ? 'desktop' : null";
        assert_eq!(eval_js_expr(desktop, &ctx).unwrap(), Value::Null);
        let mut profile = serde_json::Map::new();
        profile.insert("name".into(), Value::String("web".into()));
        ctx.provide_named("profileContext", Arc::new(profile));
        assert_eq!(eval_js_expr(desktop, &ctx).unwrap(), Value::Null);
        assert_eq!(
            eval_js_expr("ctx.get('profileContext')?.name || 'headless'", &ctx).unwrap(),
            Value::String("web".into())
        );
        assert_eq!(
            eval_js_expr("undefined === undefined ? JSON.parse('true') : false", &ctx).unwrap(),
            Value::Bool(true)
        );
    }

    #[test]
    fn evaluates_nullish_coalescing_and_empty_array() {
        let ctx = Context::root();
        let mut startup = serde_json::Map::new();
        startup.insert("host".into(), Value::Null);
        startup.insert("port".into(), Value::Number(8080.into()));
        ctx.provide_named("webStartup", Arc::new(startup));

        assert_eq!(
            eval_js_expr("ctx.webStartup.host ?? '127.0.0.1'", &ctx).unwrap(),
            Value::String("127.0.0.1".into())
        );
        assert_eq!(
            eval_js_expr("ctx.webStartup.port ?? 3080", &ctx).unwrap(),
            Value::Number(8080.into())
        );
        assert_eq!(
            eval_js_expr("ctx.webStartup.trustedHosts ?? []", &ctx).unwrap(),
            Value::Array(Vec::new())
        );
    }
}
