use base64::{engine::general_purpose::STANDARD as B64_STD, Engine};
use futures_util::future::join_all;
use regex::Regex;
use reqwest::Method;
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::infra::db_drivers;
use crate::features::AppState;

#[derive(Clone, Debug)]
pub struct GatewayResult {
    pub status_code: u16,
    pub body: Value,
    pub debug_trace: Vec<Value>,
    pub duration_ms: i64,
    pub error: Option<String>,
}

pub async fn execute_gateway(
    state: &AppState,
    gateway_config_raw: Option<&str>,
    incoming_params: &HashMap<String, Value>,
    debug_mode: bool,
) -> GatewayResult {
    let start_all = Instant::now();
    let mut params = incoming_params.clone();

    let Some(raw_cfg) = gateway_config_raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return GatewayResult {
            status_code: 400,
            body: json!({ "success": false, "error": "Gateway configuration is empty" }),
            debug_trace: Vec::new(),
            duration_ms: start_all.elapsed().as_millis() as i64,
            error: Some("Gateway configuration is empty".to_string()),
        };
    };

    let config: Value = match serde_json::from_str(raw_cfg) {
        Ok(v) => v,
        Err(e) => {
            return GatewayResult {
                status_code: 500,
                body: json!({ "success": false, "error": format!("Invalid gatewayConfig JSON: {e}") }),
                debug_trace: Vec::new(),
                duration_ms: start_all.elapsed().as_millis() as i64,
                error: Some(e.to_string()),
            };
        }
    };

    let execution_mode = config
        .get("executionMode")
        .and_then(|v| v.as_str())
        .unwrap_or("SWITCH")
        .trim()
        .to_ascii_uppercase();

    let routes = config
        .get("routes")
        .and_then(|v| v.as_array())
        .cloned()
        .unwrap_or_default();

    if routes.is_empty() {
        return GatewayResult {
            status_code: 400,
            body: json!({ "success": false, "error": "No routes configured in API Gateway" }),
            debug_trace: Vec::new(),
            duration_ms: start_all.elapsed().as_millis() as i64,
            error: Some("No routes configured in API Gateway".to_string()),
        };
    }

    let mut selected_routes: Vec<Value> = Vec::new();
    if execution_mode == "SWITCH" {
        let mut default_route: Option<Value> = None;
        for r in &routes {
            if !r.get("enabled").and_then(|v| v.as_bool()).unwrap_or(true) {
                continue;
            }
            let cond = r.get("condition").and_then(|v| v.as_str()).unwrap_or("").trim();
            if cond.is_empty() {
                if default_route.is_none() {
                    default_route = Some(r.clone());
                }
            } else if evaluate_condition(cond, &params) {
                selected_routes.push(r.clone());
                break;
            }
        }
        if selected_routes.is_empty() {
            if let Some(dr) = default_route {
                selected_routes.push(dr);
            }
        }
    } else {
        for r in &routes {
            if !r.get("enabled").and_then(|v| v.as_bool()).unwrap_or(true) {
                continue;
            }
            let cond = r.get("condition").and_then(|v| v.as_str()).unwrap_or("").trim();
            if cond.is_empty() || evaluate_condition(cond, &params) {
                selected_routes.push(r.clone());
            }
        }
    }

    if selected_routes.is_empty() {
        return GatewayResult {
            status_code: 404,
            body: json!({ "success": false, "error": "No matching route found" }),
            debug_trace: Vec::new(),
            duration_ms: start_all.elapsed().as_millis() as i64,
            error: Some("No matching route found for incoming request parameters".to_string()),
        };
    }

    let mut route_outputs: Vec<RouteExecOutput> = Vec::new();
    if execution_mode == "SEQUENTIAL" {
        for (idx, route) in selected_routes.iter().enumerate() {
            let out = execute_single_route(state, route, &params, idx).await;
            let ok = out.success;
            let err_policy = out.error_policy.clone();
            let transformed = out.transformed.clone();
            let rkey = out.response_key.clone();
            route_outputs.push(out);

            if !ok && err_policy.eq_ignore_ascii_case("FAIL_FAST") {
                break;
            }
            if ok {
                params.insert(rkey, transformed.clone());
                params.insert("prev".to_string(), transformed.clone());
                if let Some(tmap) = transformed.as_object() {
                    for (ek, ev) in tmap {
                        params.insert(format!("prev_{ek}"), ev.clone());
                        params.entry(ek.clone()).or_insert_with(|| ev.clone());
                    }
                }
            }
        }
    } else if selected_routes.len() == 1 {
        route_outputs.push(execute_single_route(state, &selected_routes[0], &params, 0).await);
    } else {
        let futs: Vec<_> = selected_routes
            .iter()
            .enumerate()
            .map(|(i, r)| execute_single_route(state, r, &params, i))
            .collect();
        route_outputs = join_all(futs).await;
    }

    let mut results_by_key = Map::new();
    let mut trace_list = Vec::new();
    let mut has_fatal = false;
    let mut fatal_err = String::new();
    let mut fatal_status = 502u16;
    let mut first_output = Value::Null;

    for (i, exec_out) in route_outputs.into_iter().enumerate() {
        if debug_mode {
            trace_list.push(exec_out.trace.clone());
        } else {
            trace_list.push(exec_out.trace.clone());
        }
        if !exec_out.success
            && exec_out.error_policy.eq_ignore_ascii_case("FAIL_FAST")
            && !has_fatal
        {
            has_fatal = true;
            fatal_err = exec_out
                .trace
                .get("error")
                .and_then(|v| v.as_str())
                .unwrap_or("Upstream route failed")
                .to_string();
            if exec_out.http_status >= 400 {
                fatal_status = exec_out.http_status;
            }
        }
        if i == 0 {
            first_output = exec_out.transformed.clone();
        }
        if exec_out.success {
            results_by_key.insert(exec_out.response_key, exec_out.transformed);
        } else {
            results_by_key.insert(
                exec_out.response_key,
                json!({
                    "_error": true,
                    "message": exec_out.trace.get("error").and_then(|v| v.as_str()).unwrap_or("Error"),
                    "status": exec_out.http_status
                }),
            );
        }
    }

    if has_fatal {
        return GatewayResult {
            status_code: fatal_status,
            body: json!({
                "success": false,
                "error": fatal_err,
                "routes": Value::Object(results_by_key)
            }),
            debug_trace: trace_list,
            duration_ms: start_all.elapsed().as_millis() as i64,
            error: Some(fatal_err),
        };
    }

    let global_tpl = config
        .get("responseTemplate")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();
    let global_script = config
        .get("responseScript")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();

    let final_body = if !global_script.is_empty() {
        let base_input = if execution_mode == "SWITCH" {
            first_output
        } else {
            Value::Object(results_by_key.clone())
        };
        match super::js_engine::run_response_script(
            global_script,
            &base_input,
            &params,
            Value::Object(results_by_key),
        )
        .await
        {
            Ok(script_out) => script_out,
            Err(e) => {
                return GatewayResult {
                    status_code: 500,
                    body: json!({ "success": false, "error": format!("Gateway global responseScript error: {e}") }),
                    debug_trace: trace_list,
                    duration_ms: start_all.elapsed().as_millis() as i64,
                    error: Some(e),
                };
            }
        }
    } else if !global_tpl.is_empty() {
        let mut ctx = params.clone();
        ctx.insert("routes".to_string(), Value::Object(results_by_key.clone()));
        ctx.insert("data".to_string(), first_output.clone());
        render_json_template(global_tpl, &ctx)
    } else if execution_mode == "SWITCH" {
        first_output
    } else {
        Value::Object(results_by_key)
    };

    GatewayResult {
        status_code: 200,
        body: final_body,
        debug_trace: trace_list,
        duration_ms: start_all.elapsed().as_millis() as i64,
        error: None,
    }
}

struct RouteExecOutput {
    response_key: String,
    success: bool,
    error_policy: String,
    http_status: u16,
    transformed: Value,
    trace: Value,
}

async fn execute_single_route(
    state: &AppState,
    route: &Value,
    params: &HashMap<String, Value>,
    idx: usize,
) -> RouteExecOutput {
    let started = Instant::now();
    let rname = route
        .get("name")
        .and_then(|v| v.as_str())
        .unwrap_or("Route")
        .to_string();
    let rkey = route
        .get("responseKey")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .unwrap_or_else(|| format!("route_{}", idx + 1));
    let target_type = route
        .get("targetType")
        .and_then(|v| v.as_str())
        .unwrap_or("HTTP")
        .trim()
        .to_ascii_uppercase();
    let error_policy = route
        .get("errorPolicy")
        .and_then(|v| v.as_str())
        .unwrap_or("FAIL_FAST")
        .trim()
        .to_string();
    let response_mapping = route
        .get("responseMapping")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();
    let req_script = route
        .get("requestScript")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();
    let resp_script = route
        .get("responseScript")
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim();

    if target_type == "SQL" {
        let conn_id = route
            .get("connectionId")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim();
        let sql = route
            .get("sqlQuery")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim();

        let mut rendered_sql = render_string_template(sql, params);
        if !req_script.is_empty() {
            if let Ok(Some(ov)) = super::js_engine::run_request_script(
                req_script,
                params,
                json!({ "targetType": "SQL", "sqlQuery": rendered_sql }),
            )
            .await
            {
                if let Some(s) = ov.get("sqlQuery").and_then(|v| v.as_str()) {
                    rendered_sql = s.to_string();
                }
            }
        }
        let upper = rendered_sql.trim_start().to_ascii_uppercase();
        let is_mut = upper.starts_with("INSERT")
            || upper.starts_with("UPDATE")
            || upper.starts_with("DELETE");

        let spec = match db_drivers::load_conn_spec_by_id(&state.pg, conn_id).await {
            Ok(s) => s,
            Err(e) => {
                return RouteExecOutput {
                    response_key: rkey,
                    success: false,
                    error_policy,
                    http_status: 500,
                    transformed: Value::Null,
                    trace: json!({
                        "route": rname, "targetType": "SQL", "success": false, "httpStatus": 500, "error": e,
                        "durationMs": started.elapsed().as_millis() as i64
                    }),
                };
            }
        };

        match db_drivers::execute_named_sql(&spec, &state.ssh, &rendered_sql, params, is_mut).await {
            Ok(res) => {
                let raw_val = if res.has_result_set {
                    Value::Array(res.rows.into_iter().map(Value::Object).collect())
                } else {
                    json!({ "affectedRows": res.rows_affected })
                };
                let transformed = if !resp_script.is_empty() {
                    match super::js_engine::run_response_script(
                        resp_script,
                        &raw_val,
                        params,
                        json!({ "route": route, "status": 200, "targetType": "SQL" }),
                    )
                    .await
                    {
                        Ok(sv) => sv,
                        Err(e) => {
                            return RouteExecOutput {
                                response_key: rkey,
                                success: false,
                                error_policy,
                                http_status: 500,
                                transformed: raw_val,
                                trace: json!({
                                    "route": rname, "targetType": "SQL", "success": false, "httpStatus": 500,
                                    "error": format!("Response transform error: {e}"),
                                    "durationMs": started.elapsed().as_millis() as i64
                                }),
                            };
                        }
                    }
                } else {
                    apply_response_mapping(response_mapping, &raw_val, params)
                };
                RouteExecOutput {
                    response_key: rkey,
                    success: true,
                    error_policy,
                    http_status: 200,
                    transformed,
                    trace: json!({
                        "route": rname, "targetType": "SQL", "success": true, "httpStatus": 200,
                        "durationMs": started.elapsed().as_millis() as i64
                    }),
                }
            }
            Err(e) => RouteExecOutput {
                response_key: rkey,
                success: false,
                error_policy,
                http_status: 500,
                transformed: Value::Null,
                trace: json!({
                    "route": rname, "targetType": "SQL", "success": false, "httpStatus": 500, "error": e,
                    "durationMs": started.elapsed().as_millis() as i64
                }),
            },
        }
    } else {
        // HTTP target
        let method_str = route
            .get("method")
            .and_then(|v| v.as_str())
            .unwrap_or("GET")
            .trim()
            .to_ascii_uppercase();
        let raw_url = route.get("url").and_then(|v| v.as_str()).unwrap_or("").trim();
        let mut final_url = render_string_template(raw_url, params);

        let mut query_map = Map::new();
        if let Some(qp) = route.get("queryParams").and_then(|v| v.as_object()) {
            for (k, v) in qp {
                let sv = render_string_template(v.as_str().unwrap_or(""), params);
                query_map.insert(k.clone(), Value::String(sv));
            }
        }

        let mut headers_map = Map::new();
        if let Some(hdrs) = route.get("headers").and_then(|v| v.as_object()) {
            for (hk, hv) in hdrs {
                let val = render_string_template(hv.as_str().unwrap_or(""), params);
                headers_map.insert(hk.clone(), Value::String(val));
            }
        }

        let timeout_ms = route
            .get("timeoutMs")
            .and_then(|v| v.as_u64())
            .unwrap_or(15000)
            .clamp(500, 120000);
        let retry_count = route.get("retryCount").and_then(|v| v.as_u64()).unwrap_or(0).min(5);
        let content_type = route
            .get("contentType")
            .and_then(|v| v.as_str())
            .unwrap_or("JSON")
            .to_ascii_uppercase();
        let body_tpl = route.get("bodyTemplate").and_then(|v| v.as_str()).unwrap_or("");
        let mut rendered_body = render_string_template(body_tpl, params);
        let mut final_method_str = method_str.clone();
        if !req_script.is_empty() {
            match super::js_engine::run_request_script(
                req_script,
                params,
                json!({
                    "targetType": "HTTP",
                    "method": final_method_str,
                    "url": final_url,
                    "headers": Value::Object(headers_map.clone()),
                    "queryParams": Value::Object(query_map.clone()),
                    "body": rendered_body
                }),
            )
            .await
            {
                Ok(Some(ov)) => {
                    if let Some(u) = ov.get("url").and_then(|v| v.as_str()) {
                        final_url = u.to_string();
                    }
                    if let Some(m) = ov.get("method").and_then(|v| v.as_str()) {
                        final_method_str = m.to_ascii_uppercase();
                    }
                    if let Some(h) = ov.get("headers").and_then(|v| v.as_object()) {
                        headers_map = h.clone();
                    }
                    if let Some(q) = ov.get("queryParams").and_then(|v| v.as_object()) {
                        query_map = q.clone();
                    }
                    if let Some(b) = ov.get("body") {
                        rendered_body = b.as_str().map(str::to_string).unwrap_or_else(|| b.to_string());
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    tracing::warn!("Gateway requestScript error for route '{}': {}", rname, e);
                }
            }
        }

        if !query_map.is_empty() {
            let pairs: Vec<String> = query_map
                .iter()
                .map(|(k, v)| {
                    let sv = v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string());
                    format!("{}={}", urlencoding::encode(k), urlencoding::encode(&sv))
                })
                .collect();
            if !pairs.is_empty() {
                final_url.push(if final_url.contains('?') { '&' } else { '?' });
                final_url.push_str(&pairs.join("&"));
            }
        }

        let method = Method::from_bytes(final_method_str.as_bytes()).unwrap_or(Method::GET);

        let auth_type = route
            .get("authType")
            .and_then(|v| v.as_str())
            .unwrap_or("NONE")
            .to_ascii_uppercase();
        let auth_val = render_string_template(
            route.get("authValue").and_then(|v| v.as_str()).unwrap_or(""),
            params,
        );

        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(timeout_ms))
            .build()
            .unwrap_or_else(|_| state.http.clone());

        let mut last_err = String::new();
        let mut last_status = 502u16;

        for attempt in 0..=retry_count {
            let mut req = client.request(method.clone(), &final_url);
            let mut has_content_type = false;
            for (hk, hv) in &headers_map {
                let val = hv.as_str().map(str::to_string).unwrap_or_else(|| hv.to_string());
                if hk.eq_ignore_ascii_case("content-type") {
                    has_content_type = true;
                }
                req = req.header(hk, val);
            }
            match auth_type.as_str() {
                "BEARER" if !auth_val.is_empty() => {
                    let hdr = if auth_val.len() >= 7 && auth_val[..7].eq_ignore_ascii_case("Bearer ") {
                        auth_val.clone()
                    } else {
                        format!("Bearer {auth_val}")
                    };
                    req = req.header("Authorization", hdr);
                }
                "BASIC" if !auth_val.is_empty() => {
                    req = req.header(
                        "Authorization",
                        format!("Basic {}", B64_STD.encode(auth_val.as_bytes())),
                    );
                }
                "API_KEY" if !auth_val.is_empty() => {
                    if let Some((hname, hval)) = auth_val.split_once(':') {
                        let hn = hname.trim();
                        let hv = hval.trim();
                        if !hn.is_empty() {
                            req = req.header(hn, hv);
                        } else {
                            req = req.header("X-API-Key", &auth_val);
                        }
                    } else {
                        req = req.header("X-API-Key", &auth_val);
                    }
                }
                _ => {}
            }

            if matches!(method, Method::POST | Method::PUT | Method::PATCH) && !rendered_body.trim().is_empty() {
                if content_type == "FORM_URLENCODED" {
                    if !has_content_type {
                        req = req.header("Content-Type", "application/x-www-form-urlencoded");
                    }
                    if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&rendered_body) {
                        let pairs: Vec<(String, String)> = map
                            .into_iter()
                            .map(|(k, v)| {
                                let sv = match v {
                                    Value::String(s) => s,
                                    Value::Null => String::new(),
                                    other => other.to_string(),
                                };
                                (k, sv)
                            })
                            .collect();
                        let encoded = pairs
                            .iter()
                            .map(|(k, v)| format!("{}={}", urlencoding::encode(k), urlencoding::encode(v)))
                            .collect::<Vec<_>>()
                            .join("&");
                        req = req.body(encoded);
                    } else {
                        req = req.body(rendered_body.clone());
                    }
                } else if content_type != "NONE" {
                    if !has_content_type {
                        req = req.header("Content-Type", "application/json");
                    }
                    req = req.body(rendered_body.clone());
                }
            }

            match req.send().await {
                Ok(resp) => {
                    let st = resp.status().as_u16();
                    last_status = st;
                    let text = resp.text().await.unwrap_or_default();
                    if (200..300).contains(&st) {
                        let parsed = serde_json::from_str::<Value>(&text)
                            .unwrap_or(Value::String(text));
                        let transformed = if !resp_script.is_empty() {
                            match super::js_engine::run_response_script(
                                resp_script,
                                &parsed,
                                params,
                                json!({ "route": route, "status": st, "targetType": "HTTP" }),
                            )
                            .await
                            {
                                Ok(sv) => sv,
                                Err(e) => {
                                    return RouteExecOutput {
                                        response_key: rkey,
                                        success: false,
                                        error_policy,
                                        http_status: st,
                                        transformed: parsed,
                                        trace: json!({
                                            "route": rname, "targetType": "HTTP", "url": final_url, "success": false, "httpStatus": st,
                                            "error": format!("Response transform error: {e}"),
                                            "durationMs": started.elapsed().as_millis() as i64
                                        }),
                                    };
                                }
                            }
                        } else {
                            apply_response_mapping(response_mapping, &parsed, params)
                        };
                        return RouteExecOutput {
                            response_key: rkey,
                            success: true,
                            error_policy,
                            http_status: st,
                            transformed,
                            trace: json!({
                                "route": rname, "targetType": "HTTP", "url": final_url, "success": true, "httpStatus": st,
                                "durationMs": started.elapsed().as_millis() as i64
                            }),
                        };
                    }
                    last_err = format!("HTTP {st}: {text}");
                }
                Err(e) => {
                    last_err = e.to_string();
                }
            }

            if attempt < retry_count {
                tokio::time::sleep(Duration::from_millis(300 * (attempt + 1))).await;
            }
        }

        RouteExecOutput {
            response_key: rkey,
            success: false,
            error_policy,
            http_status: last_status,
            transformed: Value::Null,
            trace: json!({
                "route": rname, "targetType": "HTTP", "url": final_url, "success": false, "httpStatus": last_status, "error": last_err,
                "durationMs": started.elapsed().as_millis() as i64
            }),
        }
    }
}

fn apply_response_mapping(mapping: &str, raw_val: &Value, params: &HashMap<String, Value>) -> Value {
    if mapping.is_empty() {
        return raw_val.clone();
    }
    let mut ctx = params.clone();
    ctx.insert("raw".to_string(), raw_val.clone());
    ctx.insert("data".to_string(), raw_val.clone());
    render_json_template(mapping, &ctx)
}

pub fn render_json_template(template: &str, ctx: &HashMap<String, Value>) -> Value {
    let rendered = render_string_template(template, ctx);
    serde_json::from_str::<Value>(&rendered).unwrap_or(Value::String(rendered))
}

pub fn render_string_template(template: &str, ctx: &HashMap<String, Value>) -> String {
    if template.is_empty() {
        return String::new();
    }
    let re = Regex::new(r"\{\{\s*([a-zA-Z0-9_.\-]+)\s*\}\}").unwrap();
    re.replace_all(template, |caps: &regex::Captures| {
        let path = caps.get(1).map(|m| m.as_str()).unwrap_or("");
        resolve_dot_path(path, ctx)
            .map(|v| match v {
                Value::Null => "".to_string(),
                Value::String(s) => s,
                other => other.to_string(),
            })
            .unwrap_or_default()
    })
    .to_string()
}

pub fn resolve_dot_path(path: &str, ctx: &HashMap<String, Value>) -> Option<Value> {
    let mut parts = path.split('.');
    let first = parts.next()?;
    let mut cur = ctx.get(first)?.clone();
    for part in parts {
        cur = match cur {
            Value::Object(map) => map.get(part)?.clone(),
            Value::Array(arr) => {
                let idx: usize = part.parse().ok()?;
                arr.get(idx)?.clone()
            }
            _ => return None,
        };
    }
    Some(cur)
}

/// Evaluates simple SpEL-compatible expressions used in API Gateway conditions & pre-validation rules.
pub fn evaluate_condition(expr: &str, params: &HashMap<String, Value>) -> bool {
    let e = expr.trim();
    if e.is_empty() || e.eq_ignore_ascii_case("true") {
        return true;
    }
    if e.eq_ignore_ascii_case("false") {
        return false;
    }

    if let Some((left, right)) = split_logical(e, "||") {
        return evaluate_condition(left, params) || evaluate_condition(right, params);
    }
    if let Some((left, right)) = split_logical(e, "&&") {
        return evaluate_condition(left, params) && evaluate_condition(right, params);
    }
    if let Some(inner) = e.strip_prefix('!') {
        return !evaluate_condition(inner, params);
    }

    for op in ["==", "!=", ">=", "<=", ">", "<"] {
        if let Some((lhs, rhs)) = e.split_once(op) {
            let lv = eval_operand(lhs.trim(), params);
            let rv = eval_operand(rhs.trim(), params);
            return compare_values(&lv, &rv, op);
        }
    }

    if e.contains(".contains(") {
        if let Some((obj_part, rest)) = e.split_once(".contains(") {
            let arg = rest.trim_end_matches(')').trim().trim_matches(|c| c == '\'' || c == '"');
            let val = eval_operand(obj_part.trim(), params);
            return val.as_str().map(|s| s.contains(arg)).unwrap_or(false);
        }
    }

    // Truthiness check on single operand
    let v = eval_operand(e, params);
    match v {
        Value::Bool(b) => b,
        Value::Null => false,
        Value::String(s) => !s.is_empty() && !s.eq_ignore_ascii_case("false"),
        Value::Number(n) => n.as_f64().map(|f| f != 0.0).unwrap_or(false),
        _ => true,
    }
}

fn split_logical<'a>(expr: &'a str, sep: &str) -> Option<(&'a str, &'a str)> {
    let mut in_sq = false;
    let mut in_dq = false;
    let bytes = expr.as_bytes();
    let sep_b = sep.as_bytes();
    let mut i = 0;
    while i + sep_b.len() <= bytes.len() {
        match bytes[i] {
            b'\'' if !in_dq => in_sq = !in_sq,
            b'"' if !in_sq => in_dq = !in_dq,
            _ => {}
        }
        if !in_sq && !in_dq && &bytes[i..i + sep_b.len()] == sep_b {
            return Some((&expr[..i], &expr[i + sep_b.len()..]));
        }
        i += 1;
    }
    None
}

fn eval_operand(raw: &str, params: &HashMap<String, Value>) -> Value {
    let s = raw.trim();
    if (s.starts_with('\'') && s.ends_with('\'')) || (s.starts_with('"') && s.ends_with('"')) {
        return Value::String(s[1..s.len() - 1].to_string());
    }
    if s.eq_ignore_ascii_case("null") {
        return Value::Null;
    }
    if s.eq_ignore_ascii_case("true") {
        return Value::Bool(true);
    }
    if s.eq_ignore_ascii_case("false") {
        return Value::Bool(false);
    }
    if let Ok(n) = s.parse::<f64>() {
        return json!(n);
    }

    // SpEL #p['key'] or #key or bare key
    if let Some(rest) = s.strip_prefix("#p[") {
        let key = rest.trim_end_matches(']').trim_matches(|c| c == '\'' || c == '"');
        return params.get(key).cloned().unwrap_or(Value::Null);
    }
    if let Some(rest) = s.strip_prefix('#') {
        if let Some(v) = params.get(rest) {
            return v.clone();
        }
        return resolve_dot_path(rest, params).unwrap_or(Value::Null);
    }
    params
        .get(s)
        .cloned()
        .or_else(|| resolve_dot_path(s, params))
        .unwrap_or(Value::Null)
}

fn compare_values(a: &Value, b: &Value, op: &str) -> bool {
    let an = as_num(a);
    let bn = as_num(b);
    if let (Some(fa), Some(fb)) = (an, bn) {
        return match op {
            "==" => (fa - fb).abs() < 1e-9,
            "!=" => (fa - fb).abs() >= 1e-9,
            ">" => fa > fb,
            "<" => fa < fb,
            ">=" => fa >= fb,
            "<=" => fa <= fb,
            _ => false,
        };
    }
    let sa = val_to_cmp_str(a);
    let sb = val_to_cmp_str(b);
    match op {
        "==" => sa == sb,
        "!=" => sa != sb,
        ">" => sa > sb,
        "<" => sa < sb,
        ">=" => sa >= sb,
        "<=" => sa <= sb,
        _ => false,
    }
}

fn as_num(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        _ => None,
    }
}

fn val_to_cmp_str(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

