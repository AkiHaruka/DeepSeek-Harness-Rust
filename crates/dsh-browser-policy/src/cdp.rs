//! DevTools Protocol 22-method allowlist and parameter guards
//! aligned with `opencode-rune/crates/browser-policy/src/{cdp.rs, agent.rs}`.

use std::path::Path;

use serde_json::Value;

use crate::workspace_root::resolve_under_workspace_root;

pub const CORE_CDP_ALLOWLIST: &[&str] = &[
    "Accessibility.getFullAXTree",
    "DOM.describeNode",
    "DOM.enable",
    "DOM.focus",
    "DOM.getBoxModel",
    "DOM.getContentQuads",
    "DOM.getDocument",
    "DOM.getFrameOwner",
    "DOM.querySelector",
    "DOM.querySelectorAll",
    "DOM.resolveNode",
    "DOM.scrollIntoViewIfNeeded",
    "Input.dispatchKeyEvent",
    "Input.dispatchMouseEvent",
    "Input.insertText",
    "Page.captureScreenshot",
    "Page.getFrameTree",
    "Page.getLayoutMetrics",
    "Page.handleJavaScriptDialog",
    "Runtime.callFunctionOn",
    "Runtime.evaluate",
    "Runtime.releaseObject",
];

/// Checks core 22-method browser CDP policy.
pub fn check_cdp(method: &str, params: &Value, engine_has_policy: bool) -> Result<(), String> {
    if !engine_has_policy {
        return match method {
            "Accessibility.getFullAXTree" | "Page.captureScreenshot" => Ok(()),
            "Runtime.evaluate" => check_runtime_params(method, params),
            _ => Err(format!(
                "DevTools method '{method}' requires an updated browser engine that enforces URL policy."
            )),
        };
    }
    match method {
        "DOM.getDocument" | "DOM.describeNode" => check_no_pierce(method, params),
        "Accessibility.getFullAXTree"
        | "DOM.enable"
        | "DOM.getBoxModel"
        | "DOM.getContentQuads"
        | "DOM.scrollIntoViewIfNeeded"
        | "DOM.focus"
        | "DOM.getFrameOwner"
        | "DOM.querySelector"
        | "DOM.querySelectorAll"
        | "Input.insertText"
        | "Page.getFrameTree"
        | "Page.getLayoutMetrics"
        | "Page.captureScreenshot"
        | "Page.handleJavaScriptDialog"
        | "Runtime.releaseObject" => Ok(()),
        "DOM.resolveNode" => check_no_context_params(method, params),
        "Input.dispatchMouseEvent" => check_mouse_params(params),
        "Runtime.evaluate" | "Runtime.callFunctionOn" => check_runtime_params(method, params),
        "Input.dispatchKeyEvent" => check_key_params(params),
        _ => Err(format!(
            "DevTools method '{method}' is not permitted in the built-in browser."
        )),
    }
}

/// Extended agent DevTools policy (including workspace-confined `DOM.setFileInputFiles`).
pub fn check_agent_cdp(
    method: &str,
    params: &Value,
    engine_has_policy: bool,
    workspace_root: Option<&Path>,
) -> Result<(), String> {
    if method == "DOM.setFileInputFiles" {
        let Some(root) = workspace_root else {
            return Err(
                "DevTools method 'DOM.setFileInputFiles' requires an active confined workspace root."
                    .into(),
            );
        };
        let Some(files) = params.get("files").and_then(Value::as_array) else {
            return Err("DevTools method 'DOM.setFileInputFiles' requires a 'files' array.".into());
        };
        for item in files {
            let Some(raw) = item.as_str() else {
                return Err("DOM.setFileInputFiles entries must be string paths.".into());
            };
            resolve_under_workspace_root(root, raw).map_err(|e| e.to_string())?;
        }
        return Ok(());
    }
    if matches!(method, "Runtime.evaluate" | "Runtime.callFunctionOn") {
        for flag in [
            "includeCommandLineAPI",
            "userGesture",
            "allowUnsafeEvalBlockedByCSP",
        ] {
            if let Some(v) = params.get(flag)
                && !v.is_null()
                && v != &Value::Bool(false)
            {
                return Err(format!("DevTools method '{method}' cannot enable {flag}."));
            }
        }
        for forbidden in ["executionContextId", "uniqueContextId"] {
            if params.get(forbidden).is_some_and(|v| !v.is_null()) {
                return Err(format!(
                    "DevTools method '{method}' cannot target '{forbidden}'."
                ));
            }
        }
        if method == "Runtime.evaluate"
            && let Some(cid) = params.get("contextId")
            && !cid.is_null()
        {
            if !engine_has_policy {
                return Err(
                    "DevTools method 'Runtime.evaluate' with contextId requires an updated browser engine that enforces URL policy."
                        .into(),
                );
            }
            if cid.as_i64().is_none_or(|n| n <= 0) {
                return Err(
                    "DevTools method 'Runtime.evaluate' requires a positive integer contextId."
                        .into(),
                );
            }
            return Ok(());
        }
    }
    if check_cdp(method, params, engine_has_policy).is_ok() {
        return Ok(());
    }
    if !engine_has_policy {
        return Err(format!(
            "DevTools method '{method}' requires an updated browser engine that enforces URL policy."
        ));
    }
    match method {
        "Page.enable"
        | "Accessibility.getPartialAXTree"
        | "Runtime.enable"
        | "Runtime.releaseObjectGroup"
        | "Log.enable"
        | "Network.enable"
        | "Network.getResponseBody"
        | "DOM.getNodeForLocation"
        | "Target.setAutoAttach"
        | "Target.detachFromTarget"
        | "Input.setInterceptDrags"
        | "Profiler.enable"
        | "Profiler.start"
        | "Profiler.stop"
        | "Profiler.disable"
        | "Tracing.end"
        | "HeapProfiler.enable"
        | "HeapProfiler.takeHeapSnapshot"
        | "HeapProfiler.disable" => Ok(()),
        "Tracing.start" => {
            if params.get("transferMode").and_then(Value::as_str) != Some("ReportEvents") {
                return Err(
                    "DevTools method 'Tracing.start' only permits transferMode 'ReportEvents'."
                        .into(),
                );
            }
            Ok(())
        }
        "Input.dispatchDragEvent" => {
            if params
                .get("data")
                .and_then(|d| d.get("files"))
                .and_then(Value::as_array)
                .is_some_and(|a| !a.is_empty())
            {
                return Err(
                    "DevTools method 'Input.dispatchDragEvent' cannot pass arbitrary host file paths."
                        .into(),
                );
            }
            Ok(())
        }
        _ => Err(format!(
            "DevTools method '{method}' is not permitted in the built-in browser."
        )),
    }
}

fn check_mouse_params(params: &Value) -> Result<(), String> {
    if let Some(btn) = params.get("button").and_then(Value::as_str)
        && btn.eq_ignore_ascii_case("middle")
    {
        return Err(
            "DevTools method 'Input.dispatchMouseEvent' does not permit middle-click paste.".into(),
        );
    }
    if let Some(btns) = params.get("buttons").and_then(Value::as_i64)
        && (btns & 4) != 0
    {
        return Err(
            "DevTools method 'Input.dispatchMouseEvent' does not permit middle-button paste."
                .into(),
        );
    }
    Ok(())
}

fn check_no_context_params(method: &str, params: &Value) -> Result<(), String> {
    for field in ["contextId", "executionContextId", "uniqueContextId"] {
        if params.get(field).is_some_and(|v| !v.is_null()) {
            return Err(format!(
                "DevTools method '{method}' cannot target an explicit execution context ('{field}')."
            ));
        }
    }
    Ok(())
}

fn check_no_pierce(method: &str, params: &Value) -> Result<(), String> {
    match params.get("pierce") {
        None | Some(Value::Null | Value::Bool(false)) => Ok(()),
        Some(_) => Err(format!(
            "DevTools method '{method}' cannot pierce frames or shadow roots."
        )),
    }
}

fn check_runtime_params(method: &str, params: &Value) -> Result<(), String> {
    for flag in [
        "includeCommandLineAPI",
        "userGesture",
        "allowUnsafeEvalBlockedByCSP",
    ] {
        if let Some(v) = params.get(flag)
            && !v.is_null()
            && v != &Value::Bool(false)
        {
            return Err(format!("DevTools method '{method}' cannot enable {flag}."));
        }
    }
    check_no_context_params(method, params)
}

fn check_bounded_key_int(params: &Value, field: &str, max: i64) -> Result<u64, String> {
    let Some(val) = params.get(field) else {
        return Ok(0);
    };
    if val.is_null() {
        return Ok(0);
    }
    let Some(n) = val.as_i64() else {
        return Err(format!(
            "DevTools method 'Input.dispatchKeyEvent' requires '{field}' to be an integer in 0..={max}."
        ));
    };
    if !(0..=max).contains(&n) {
        return Err(format!(
            "DevTools method 'Input.dispatchKeyEvent' requires '{field}' in 0..={max}."
        ));
    }
    Ok(n as u64)
}

fn check_key_params(params: &Value) -> Result<(), String> {
    if params.get("commands").is_some_and(|v| !v.is_null()) {
        return Err(
            "DevTools method 'Input.dispatchKeyEvent' does not permit editing commands.".into(),
        );
    }
    let modifiers = check_bounded_key_int(params, "modifiers", 15)?;
    let wvk = check_bounded_key_int(params, "windowsVirtualKeyCode", 255)?;
    let nvk = check_bounded_key_int(params, "nativeVirtualKeyCode", 255)?;
    let shortcuts = (modifiers & 6) != 0;
    let ctrl = (modifiers & 2) != 0;
    let shift = (modifiers & 8) != 0;
    let key = params.get("key").and_then(Value::as_str).unwrap_or("");
    let code = params.get("code").and_then(Value::as_str).unwrap_or("");
    let is_cvx = matches!(key, "c" | "C" | "v" | "V" | "x" | "X")
        || code.eq_ignore_ascii_case("KeyC")
        || code.eq_ignore_ascii_case("KeyV")
        || code.eq_ignore_ascii_case("KeyX")
        || matches!(wvk, 67 | 86 | 88)
        || matches!(nvk, 67 | 86 | 88);
    let is_insert = key.eq_ignore_ascii_case("Insert")
        || code.eq_ignore_ascii_case("Insert")
        || wvk == 45
        || nvk == 45;
    let is_del_or_f10 = key.eq_ignore_ascii_case("Delete")
        || code.eq_ignore_ascii_case("Delete")
        || key.eq_ignore_ascii_case("F10")
        || code.eq_ignore_ascii_case("F10")
        || matches!(wvk, 46 | 121)
        || matches!(nvk, 46 | 121);
    let is_menu = key.eq_ignore_ascii_case("ContextMenu")
        || code.eq_ignore_ascii_case("ContextMenu")
        || wvk == 93
        || nvk == 93;
    if (shortcuts && is_cvx) || (is_insert && (shift || ctrl)) || (shift && is_del_or_f10) || is_menu {
        return Err(
            "DevTools method 'Input.dispatchKeyEvent' cannot send clipboard or context-menu shortcuts."
                .into(),
        );
    }
    Ok(())
}
