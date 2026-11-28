//! Fail-loud evaluator for the `!!js` expression subset used in
//! official `cordis.patch.yml` bundles.

use dsh_cordis::Context;
use dsh_util::dsh_home_path;
use serde_json::Value;

use crate::patch::JS_EXPR_KEY;

pub fn eval_js_value(val: &Value, ctx: &Context) -> anyhow::Result<Value> {
    match val {
        Value::Object(map) => {
            if map.len() == 1
                && let Some(expr) = map.get(JS_EXPR_KEY).and_then(|v| v.as_str()) {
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

pub fn eval_js_expr(expr: &str, ctx: &Context) -> anyhow::Result<Value> {
    // 0. String / number / boolean literals (used in ternary branches or wrappers)
    if expr == "true" {
        return Ok(Value::Bool(true));
    }
    if expr == "false" {
        return Ok(Value::Bool(false));
    }
    if expr == "null" {
        return Ok(Value::Null);
    }
    if (expr.starts_with('\'') && expr.ends_with('\''))
        || (expr.starts_with('"') && expr.ends_with('"'))
    {
        return Ok(Value::String(strip_quotes(expr).to_string()));
    }
    if let Ok(n) = expr.parse::<i64>() {
        return Ok(Value::Number(n.into()));
    }

    // 1. process.cwd()
    if expr == "process.cwd()" {
        let cwd = std::env::current_dir()
            .map(|p| p.to_string_lossy().into_owned())
            .unwrap_or_else(|_| ".".to_string());
        return Ok(Value::String(cwd));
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
    if s.len() >= 2
        && ((s.starts_with('\'') && s.ends_with('\'')) || (s.starts_with('"') && s.ends_with('"')))
    {
        &s[1..s.len() - 1]
    } else {
        s
    }
}
