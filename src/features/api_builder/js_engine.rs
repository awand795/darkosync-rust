use rquickjs::{Context, Runtime};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::time::{Duration, Instant};

fn run_js_blocking(code: String, call_expr: String, timeout_ms: u64) -> Result<Value, String> {
    let rt = Runtime::new().map_err(|e| format!("QuickJS init error: {e}"))?;
    rt.set_memory_limit(32 * 1024 * 1024);
    let deadline = Instant::now() + Duration::from_millis(timeout_ms.max(200));
    rt.set_interrupt_handler(Some(Box::new(move || Instant::now() > deadline)));

    let ctx = Context::full(&rt).map_err(|e| format!("QuickJS context error: {e}"))?;
    ctx.with(|ctx| {
        let full_script = format!(
            r#"{code}
;(() => {{
    var __res = {call_expr};
    return JSON.stringify(__res === undefined ? null : __res);
}})()"#
        );
        let res_str: String = ctx
            .eval(full_script.as_bytes())
            .map_err(|e| format!("JS execution error: {e}"))?;
        serde_json::from_str(&res_str).map_err(|e| format!("JS JSON parse error: {e}"))
    })
}

pub async fn run_request_script(
    script: &str,
    params: &HashMap<String, Value>,
    req_obj: Value,
) -> Result<Option<Value>, String> {
    let trimmed = script.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let p_json = serde_json::to_string(params).unwrap_or_else(|_| "{}".into());
    let r_json = req_obj.to_string();
    let code = trimmed.to_string();
    let call = format!(
        "(typeof transformRequest === 'function' ? transformRequest({p_json}, {r_json}) : {r_json})"
    );
    let val = tokio::task::spawn_blocking(move || run_js_blocking(code, call, 3000))
        .await
        .map_err(|e| format!("JS join error: {e}"))??;
    Ok(if val.is_null() { None } else { Some(val) })
}

pub async fn run_response_script(
    script: &str,
    data: &Value,
    params: &HashMap<String, Value>,
    extra: Value,
) -> Result<Value, String> {
    let trimmed = script.trim();
    if trimmed.is_empty() {
        return Ok(data.clone());
    }
    let d_json = serde_json::to_string(data).unwrap_or_else(|_| "null".into());
    let p_json = serde_json::to_string(params).unwrap_or_else(|_| "{}".into());
    let e_json = if extra.is_null() { json!({}) } else { extra }.to_string();
    let code = trimmed.to_string();
    let call = format!(
        "(typeof transformResponse === 'function' ? transformResponse({d_json}, {p_json}, {e_json}) : {d_json})"
    );
    tokio::task::spawn_blocking(move || run_js_blocking(code, call, 3000))
        .await
        .map_err(|e| format!("JS join error: {e}"))?
}
