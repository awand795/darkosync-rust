use axum::{body::Bytes, extract::{FromRequest, Multipart, Path, Query, Request, State}, http::{header, HeaderMap, Method, StatusCode}, response::{IntoResponse, Response}, Json};
use regex::Regex;
use serde_json::{json, Value};
use sqlx::Row;
use std::collections::HashMap;
use uuid::Uuid;
use super::crud::normalize_path;
use super::gateway;
use super::models::{ApiEndpointDto, SELECT_ALL_COLS};
use super::upload::extract_multipart_into_params;
use crate::features::core::broadcast_realtime_event;
use crate::features::AppState;
use crate::infra::{db_drivers, jwt_auth, mailer};

pub(super) async fn dynamic_data_handler(
    State(state): State<AppState>,
    method: Method,
    headers: HeaderMap,
    Path(sub_path): Path<String>,
    Query(query_params): Query<HashMap<String, String>>,
    req: Request,
) -> Response {
    let norm_path = normalize_path(&sub_path);
    let m_str = method.as_str().to_ascii_uppercase();

    let is_multipart = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_ascii_lowercase().contains("multipart/form-data"))
        .unwrap_or(false);

    let (raw_body, multipart_opt): (Bytes, Option<Multipart>) = if is_multipart {
        match Multipart::from_request(req, &state).await {
            Ok(mp) => (Bytes::new(), Some(mp)),
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "success": false, "error": "Bad Request", "message": format!("Invalid multipart body: {e}") })),
                ).into_response();
            }
        }
    } else {
        let bytes = axum::body::to_bytes(req.into_body(), 50 * 1024 * 1024)
            .await
            .unwrap_or_default();
        (bytes, None)
    };

    if m_str == "POST" {
        let q = crate::features::auth::VerifyEmailQuery {
            token: None,
            endpoint_id: query_params.get("endpoint_id").cloned(),
        };
        let body_val = serde_json::from_slice::<Value>(&raw_body).unwrap_or(json!({}));
        match norm_path.as_str() {
            "/kim3/auth/forgot-password" => {
                return crate::features::auth::forgot_password(State(state), Query(q), Json(body_val))
                    .await
                    .into_response();
            }
            "/kim3/auth/verify-otp" => {
                return crate::features::auth::verify_otp(State(state), Query(q), Json(body_val))
                    .await
                    .into_response();
            }
            "/kim3/auth/reset-password" => {
                return crate::features::auth::reset_password(State(state), Query(q), Json(body_val))
                    .await
                    .into_response();
            }
            _ => {}
        }
    }

    let ep_opt = sqlx::query_as::<_, ApiEndpointDto>(&format!(
        "{SELECT_ALL_COLS} WHERE endpoint_path = $1 AND UPPER(method) = $2"
    ))
    .bind(&norm_path)
    .bind(&m_str)
    .fetch_optional(&state.pg)
    .await
    .ok()
    .flatten();

    let Some(ep) = ep_opt else {
        if m_str == "GET" {
            let full_data_path = format!("/api/data{norm_path}");
            if let Ok(Some(row)) = sqlx::query(
                "SELECT id FROM api_endpoints WHERE (enable_email_verification = TRUE OR auth_action = 'REGISTER') AND (verification_endpoint_path = $1 OR verification_endpoint_path = $2) LIMIT 1",
            )
            .bind(&norm_path)
            .bind(&full_data_path)
            .fetch_optional(&state.pg)
            .await
            {
                let eid: String = row.try_get("id").unwrap_or_default();
                let tok = query_params.get("token").map(String::as_str).unwrap_or("");
                return crate::features::auth::execute_verify_email_for_token(&state, tok, Some(&eid))
                    .await
                    .into_response();
            }
        }
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": format!("Endpoint not found: {m_str} {norm_path}") })),
        )
            .into_response();
    };

    let client_ip = super::upload::extract_client_ip(&headers);

    // 1. IP Allowlist check
    if let Some(ref allowlist) = ep.ip_allowlist {
        if !super::upload::is_ip_allowed(&client_ip, allowlist) {
            return (
                StatusCode::FORBIDDEN,
                Json(json!({
                    "error": "Forbidden",
                    "message": format!("Access denied: Client IP [{client_ip}] is not in the allowed IP list for this endpoint.")
                })),
            )
                .into_response();
        }
    }

    // 2. Auth Token / JWT check
    let mut provided_token: Option<String> = None;
    if let Some(auth) = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) {
        let t = auth.trim();
        if t.len() > 7 && t[..7].eq_ignore_ascii_case("bearer ") {
            provided_token = Some(t[7..].trim().to_string());
        }
    }
    if provided_token.is_none() {
        if let Some(k) = headers.get("x-api-key").and_then(|v| v.to_str().ok()) {
            if !k.trim().is_empty() {
                provided_token = Some(k.trim().to_string());
            }
        }
    }

    let jwt_claims = provided_token
        .as_deref()
        .and_then(|t| jwt_auth::validate_access_token(t, &state.config.jwt_secret).ok());
    let is_valid_jwt = jwt_claims.is_some();

    let auth_action = ep.auth_action.to_ascii_uppercase();
    let is_auth_action = matches!(
        auth_action.as_str(),
        "LOGIN" | "REGISTER" | "REFRESH_TOKEN" | "FORGOT_PASSWORD" | "VERIFY_OTP" | "RESET_PASSWORD" | "VERIFY_EMAIL" | "RESEND_VERIFICATION"
    );

    if !ep.is_public && !ep.security_mode.eq_ignore_ascii_case("PUBLIC") && !is_auth_action {
        let mode = ep.security_mode.to_ascii_uppercase();
        let authorized = match mode.as_str() {
            "JWT_AUTH" => is_valid_jwt,
            "API_KEY" => {
                let expected = ep.auth_token.as_deref().unwrap_or("").trim();
                !expected.is_empty()
                    && provided_token.as_deref().map(str::trim) == Some(expected)
            }
            _ => {
                // HYBRID
                let expected = ep.auth_token.as_deref().unwrap_or("").trim();
                is_valid_jwt
                    || (!expected.is_empty()
                        && provided_token.as_deref().map(str::trim) == Some(expected))
            }
        };
        if !authorized {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "success": false,
                    "error": "Unauthorized",
                    "message": "Token/API Key tidak valid atau tidak disediakan.",
                    "errors": ["Token/API Key tidak valid atau tidak disediakan."]
                })),
            )
                .into_response();
        }
    }

    // 3. Required App ID & RBAC
    if !is_auth_action && !ep.is_public && !ep.security_mode.eq_ignore_ascii_case("PUBLIC") {
        if let Some(req_app) = ep.required_app_id.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            let tok_app = jwt_claims
                .as_ref()
                .and_then(|c| c.get("appId"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if !is_valid_jwt || !tok_app.eq_ignore_ascii_case(req_app) {
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({
                        "success": false,
                        "error": "Forbidden",
                        "message": "Token tidak valid untuk endpoint ini",
                        "errors": ["Token tidak valid untuk endpoint ini"]
                    })),
                )
                    .into_response();
            }
        }
        if let Some(roles_str) = ep.allowed_roles.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
            let tok_role = jwt_claims
                .as_ref()
                .and_then(|c| c.get("role"))
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let allowed: Vec<&str> = roles_str
                .split(|c: char| c == ',' || c == ';' || c.is_whitespace())
                .filter(|s| !s.is_empty())
                .collect();
            if !is_valid_jwt || !allowed.iter().any(|r| r.eq_ignore_ascii_case(tok_role)) {
                return (
                    StatusCode::FORBIDDEN,
                    Json(json!({
                        "success": false,
                        "error": "Forbidden",
                        "message": "Role Anda tidak memiliki akses ke endpoint ini.",
                        "errors": ["Role Anda tidak memiliki akses ke endpoint ini."]
                    })),
                )
                    .into_response();
            }
        }
    }

    // 4. Parse Query + JSON Body or Multipart Upload
    let mut all_params: HashMap<String, Value> = HashMap::new();
    for (k, v) in query_params {
        all_params.insert(k, Value::String(v));
    }
    if let Some(mp) = multipart_opt {
        if let Err(err_resp) = extract_multipart_into_params(mp, &ep, &mut all_params).await {
            return err_resp.into_response();
        }
    } else if !raw_body.is_empty() {
        if let Ok(Value::Object(map)) = serde_json::from_slice::<Value>(&raw_body) {
            for (k, v) in map {
                all_params.insert(k, v);
            }
        }
    }

    all_params.insert("sys_client_ip".into(), Value::String(client_ip));
    if let Some(ref claims) = jwt_claims {
        let uid = claims.get("sub").and_then(|v| v.as_str()).unwrap_or("");
        all_params.insert("sys_user".into(), Value::String(if uid.is_empty() { "anonymous".into() } else { uid.to_string() }));
        all_params.entry("sys_user_id".into()).or_insert_with(|| Value::String(uid.to_string()));
        all_params.entry("sys_app_id".into()).or_insert_with(|| claims.get("appId").cloned().unwrap_or(Value::String(String::new())));
        all_params.entry("sys_role".into()).or_insert_with(|| claims.get("role").cloned().unwrap_or(Value::String(String::new())));
        all_params.entry("sys_company_id".into()).or_insert_with(|| claims.get("companyId").cloned().unwrap_or(Value::String(String::new())));
    } else {
        all_params
            .entry("sys_user".into())
            .or_insert_with(|| Value::String(provided_token.unwrap_or_else(|| "anonymous".to_string())));
        all_params.entry("sys_user_id".into()).or_insert_with(|| Value::String(String::new()));
        all_params.entry("sys_app_id".into()).or_insert_with(|| Value::String(String::new()));
        all_params.entry("sys_role".into()).or_insert_with(|| Value::String(String::new()));
        all_params.entry("sys_company_id".into()).or_insert_with(|| Value::String(String::new()));
    }

    let host = headers.get(header::HOST).and_then(|v| v.to_str().ok()).unwrap_or("localhost:5176");
    let proto = headers.get("x-forwarded-proto").and_then(|v| v.to_str().ok()).unwrap_or("http");
    let base_url = format!("{proto}://{host}");

    execute_endpoint_pipeline(&state, &ep, all_params, &headers, &base_url, false).await
}

pub(super) async fn execute_endpoint_pipeline(
    state: &AppState,
    ep: &ApiEndpointDto,
    mut all_params: HashMap<String, Value>,
    _headers: &HeaderMap,
    _base_url: &str,
    debug_mode: bool,
) -> Response {
    // 1. Auto-inject system timestamps
    let now_jkt = chrono::Utc::now().with_timezone(&chrono::FixedOffset::east_opt(7 * 3600).unwrap());
    let now_ts = now_jkt.format("%Y-%m-%d %H:%M:%S").to_string();
    let today_str = now_jkt.format("%Y-%m-%d").to_string();
    all_params.entry("sys_now".into()).or_insert_with(|| Value::String(now_ts.clone()));
    all_params.entry("sys_today".into()).or_insert_with(|| Value::String(today_str.clone()));
    all_params.entry("current_timestamp".into()).or_insert_with(|| Value::String(now_ts.clone()));
    all_params.entry("current_date".into()).or_insert_with(|| Value::String(today_str));

    // 1b. Parameter schema validation & defaults BEFORE S3 upload (matches Spring Boot)
    if let Some(param_defs) = ep.parameters.as_deref().filter(|s| !s.trim().is_empty()) {
        if let Ok(Value::Array(defs)) = serde_json::from_str::<Value>(param_defs) {
            for def in defs {
                let pname = def["name"].as_str().unwrap_or("").trim();
                if pname.is_empty() { continue; }
                let is_missing = match all_params.get(pname) {
                    None | Some(Value::Null) => true,
                    Some(Value::String(s)) => s.trim().is_empty(),
                    _ => false,
                };
                if is_missing {
                    if let Some(dval) = def.get("defaultValue").filter(|v| !v.is_null() && v.as_str().map(|s| !s.is_empty()).unwrap_or(true)) {
                        all_params.insert(pname.to_string(), dval.clone());
                    }
                }
                let reqd = def["required"].as_bool().unwrap_or(false);
                let val_opt = all_params.get(pname);
                let still_missing = match val_opt {
                    None | Some(Value::Null) => true,
                    Some(Value::String(s)) => s.trim().is_empty(),
                    _ => false,
                };
                if reqd && still_missing {
                    return (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": "Validation Error", "message": format!("Parameter '{pname}' wajib diisi.") }))).into_response();
                }
                if !still_missing {
                    if let Some(v) = val_opt {
                        let ptype = def["type"].as_str().unwrap_or("").to_ascii_lowercase();
                        if (ptype == "integer" || ptype == "int") && v.as_i64().is_none() && v.as_str().and_then(|s| s.parse::<i64>().ok()).is_none() {
                            return (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": "Validation Error", "message": format!("Parameter '{pname}' harus berupa integer.") }))).into_response();
                        }
                        if (ptype == "number" || ptype == "float" || ptype == "decimal") && v.as_f64().is_none() && v.as_str().and_then(|s| s.parse::<f64>().ok()).is_none() {
                            return (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": "Validation Error", "message": format!("Parameter '{pname}' harus berupa angka.") }))).into_response();
                        }
                        if let Some(pat) = def["regex"].as_str().filter(|s| !s.is_empty()) {
                            if let Ok(re) = Regex::new(pat) {
                                let s = match v { Value::String(x) => x.clone(), other => other.to_string() };
                                if !re.is_match(&s) {
                                    return (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": "Validation Error", "message": format!("Parameter '{pname}' tidak sesuai format.") }))).into_response();
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    // 2. Process Base64 File Upload + S3 Target if enabled
    let mut upload_meta: Option<Value> = None;
    if ep.enable_file_upload {
        match super::upload::process_file_upload_and_s3(state, ep, &mut all_params).await {
            Ok(meta) => upload_meta = meta,
            Err(err) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({
                        "success": false,
                        "error": "Upload Error",
                        "message": err
                    })),
                )
                    .into_response();
            }
        }
    }

    // 3. REFRESH_TOKEN Auth Action
    if ep.auth_action.eq_ignore_ascii_case("REFRESH_TOKEN") {
        let raw_rt = all_params
            .get("refresh_token")
            .or_else(|| all_params.get("refreshToken"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim()
            .to_string();
        if raw_rt.is_empty() {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "success": false,
                    "error": "Bad Request",
                    "message": "Parameter 'refresh_token' wajib diisi."
                })),
            )
                .into_response();
        }
        return match jwt_auth::refresh_dynamic_token(
            &state.pg,
            &state.config.jwt_secret,
            &raw_rt,
            ep.required_app_id.as_deref(),
        )
        .await
        {
            Ok(pair) => (
                StatusCode::OK,
                Json(json!({
                    "success": true,
                    "message": ep.success_message.as_deref().filter(|s| !s.is_empty()).unwrap_or("Token berhasil diperbarui."),
                    "access_token": pair.access_token,
                    "refresh_token": pair.refresh_token,
                    "token_type": "Bearer",
                    "expires_in": pair.expires_in,
                    "user": pair.user,
                    "timestamp": now_ts
                })),
            )
                .into_response(),
            Err((code, msg)) => (
                StatusCode::from_u16(code).unwrap_or(StatusCode::UNAUTHORIZED),
                Json(json!({ "success": false, "error": msg, "message": msg })),
            )
                .into_response(),
        };
    }

    // 4. GATEWAY Mode
    if ep.endpoint_type.eq_ignore_ascii_case("GATEWAY") {
        let gw = gateway::execute_gateway(state, ep.gateway_config.as_deref(), &all_params, debug_mode).await;
        if debug_mode {
            return (
                StatusCode::OK,
                Json(json!({
                    "success": gw.error.is_none() && (200..300).contains(&gw.status_code),
                    "statusCode": gw.status_code,
                    "durationMs": gw.duration_ms,
                    "data": gw.body,
                    "debugTrace": gw.debug_trace,
                    "error": gw.error
                })),
            )
                .into_response();
        }
        return (
            StatusCode::from_u16(gw.status_code).unwrap_or(StatusCode::OK),
            Json(gw.body),
        )
            .into_response();
    }

    // 4b. VERIFY_EMAIL / RESEND_VERIFICATION authAction dispatch BEFORE loading connection_id / validation_rules
    if ep.auth_action.eq_ignore_ascii_case("VERIFY_EMAIL") {
        let tok = all_params.get("token").and_then(|v| v.as_str()).unwrap_or("");
        return crate::features::auth::execute_verify_email_for_token(state, tok, Some(&ep.id)).await.into_response();
    }
    if ep.auth_action.eq_ignore_ascii_case("RESEND_VERIFICATION") {
        return crate::features::auth::resend_verification_post(
            State(state.clone()),
            Json(json!({ "email": all_params.get("email").cloned().unwrap_or(Value::Null), "endpoint_id": ep.id, "endpointId": ep.id })),
        ).await.into_response();
    }

    // 5. Load Target Connection
    let spec = match db_drivers::load_conn_spec_by_id(&state.pg, &ep.connection_id).await {
        Ok(s) => s,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "error": e })),
            )
                .into_response();
        }
    };

    // 6. Pre-Validation Business Rules
    if let Some(rules_raw) = ep.validation_rules.as_deref().map(str::trim).filter(|s| !s.is_empty() && *s != "[]") {
        if let Ok(Value::Array(rules)) = serde_json::from_str::<Value>(rules_raw) {
            for rule in rules {
                let rname = rule.get("name").and_then(|v| v.as_str()).unwrap_or("Business Rule");
                let custom_err = rule.get("customErrorMessage").and_then(|v| v.as_str()).filter(|s| !s.is_empty());
                if let Some(expr) = rule.get("expression").and_then(|v| v.as_str()).filter(|s| !s.trim().is_empty()) {
                    if !gateway::evaluate_condition(expr, &all_params) {
                        let msg = custom_err.unwrap_or(rname);
                        return (
                            StatusCode::BAD_REQUEST,
                            Json(json!({ "success": false, "error": "Bad Request", "message": msg, "errors": [msg] })),
                        )
                            .into_response();
                    }
                }
                if let Some(rsql) = rule.get("sqlQuery").and_then(|v| v.as_str()).filter(|s| !s.trim().is_empty()) {
                    let cond = rule.get("condition").and_then(|v| v.as_str()).unwrap_or("EQ_0");
                    if let Ok(res) = db_drivers::execute_named_sql(&spec, &state.ssh, rsql, &all_params, false).await {
                        let cnt = res
                            .rows
                            .first()
                            .and_then(|r| r.values().next())
                            .and_then(|v| v.as_i64())
                            .unwrap_or(0);
                        let pass = match cond {
                            "GT_0" => cnt > 0,
                            "EQ_1" => cnt == 1,
                            _ => cnt == 0,
                        };
                        if !pass {
                            let msg = custom_err.unwrap_or(rname);
                            return (
                                StatusCode::BAD_REQUEST,
                                Json(json!({ "success": false, "error": "Bad Request", "message": msg, "errors": [msg] })),
                            )
                                .into_response();
                        }
                    }
                }
            }
        }
    }

    // 7. Raw SQL & Filters substitution
    let mut sql = ep.sql_query.clone();
    let raw_cond_opt = all_params
        .remove("where_condition")
        .or_else(|| all_params.remove("raw_sql"))
        .or_else(|| all_params.remove("condition"))
        .or_else(|| all_params.remove("whereCondition"))
        .and_then(|v| v.as_str().map(|s| s.trim().to_string()))
        .filter(|s| !s.is_empty());
    let has_raw_placeholder = sql.contains(":where_condition")
        || sql.contains("{{where_condition}}")
        || sql.contains(":raw_sql")
        || sql.contains("{{raw_sql}}");
    if has_raw_placeholder {
        let rep = raw_cond_opt.unwrap_or_else(|| "1=1".to_string());
        sql = sql
            .replace(":where_condition", &rep)
            .replace("{{where_condition}}", &rep)
            .replace(":raw_sql", &rep)
            .replace("{{raw_sql}}", &rep);
    } else if ep.allow_raw_sql {
        if let Some(raw_cond) = raw_cond_opt {
            let trimmed = sql.trim_end_matches(';').trim();
            if trimmed.to_ascii_uppercase().contains(" WHERE ") {
                sql = format!("{trimmed} AND ({raw_cond})");
            } else {
                sql = format!("{trimmed} WHERE {raw_cond}");
            }
        }
    }

    // Structured {{filters}}
    if sql.contains("{{filters}}") {
        let mut clauses = Vec::new();
        if let Some(Value::Array(arr)) = all_params.remove("filters") {
            let ident_re = Regex::new(r"^[a-zA-Z_][a-zA-Z0-9_.]*$").unwrap();
            const ALLOWED_OPS: &[&str] = &[
                "=", "!=", "<>", ">", "<", ">=", "<=",
                "LIKE", "ILIKE", "NOT LIKE", "NOT ILIKE",
                "IN", "NOT IN", "IS NULL", "IS NOT NULL",
            ];
            for (idx, f) in arr.into_iter().enumerate() {
                let field = f.get("field").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
                let op = f.get("op").and_then(|v| v.as_str()).unwrap_or("=").trim().to_ascii_uppercase();
                if !ident_re.is_match(&field) || !ALLOWED_OPS.contains(&op.as_str()) {
                    continue;
                }
                if op == "IS NULL" || op == "IS NOT NULL" {
                    clauses.push(format!("{field} {op}"));
                } else if op == "IN" || op == "NOT IN" {
                    if let Some(Value::Array(vals)) = f.get("value") {
                        if vals.is_empty() {
                            clauses.push(if op == "IN" { "1=0".to_string() } else { "1=1".to_string() });
                        } else {
                            let mut placeholders = Vec::with_capacity(vals.len());
                            for (vi, vv) in vals.iter().enumerate() {
                                let pname = format!("f_{}_{}_{}", field.replace('.', "_"), idx, vi);
                                all_params.insert(pname.clone(), vv.clone());
                                placeholders.push(format!(":{pname}"));
                            }
                            clauses.push(format!("{field} {op} ({})", placeholders.join(", ")));
                        }
                    } else if let Some(val) = f.get("value") {
                        let pname = format!("f_{}_{}", field.replace('.', "_"), idx);
                        all_params.insert(pname.clone(), val.clone());
                        clauses.push(format!("{field} {op} (:{pname})"));
                    }
                } else if let Some(val) = f.get("value") {
                    let pname = format!("f_{}_{}", field.replace('.', "_"), idx);
                    all_params.insert(pname.clone(), val.clone());
                    clauses.push(format!("{field} {op} :{pname}"));
                }
            }
        }
        let rep = if clauses.is_empty() {
            "1=1".to_string()
        } else {
            clauses.join(" AND ")
        };
        sql = sql.replace("{{filters}}", &rep);
    }

    // Auto-bind omitted named parameters as NULL (ignore 'literals' and ::casts)
    let param_re = Regex::new(r"(?s)'[^']*'|::[a-zA-Z0-9_]+|:([a-zA-Z_][a-zA-Z0-9_]*)").unwrap();
    for cap in param_re.captures_iter(&sql) {
        if let Some(m) = cap.get(1) {
            all_params.entry(m.as_str().to_string()).or_insert(Value::Null);
        }
    }

    // 8a. Parameter schema validation from ep.parameters
    if let Some(param_defs) = ep.parameters.as_deref().filter(|s| !s.trim().is_empty()) {
        if let Ok(Value::Array(defs)) = serde_json::from_str::<Value>(param_defs) {
            for def in defs {
                let pname = def["name"].as_str().unwrap_or("").trim();
                if pname.is_empty() { continue; }
                let reqd = def["required"].as_bool().unwrap_or(false);
                let val_opt = all_params.get(pname);
                let is_missing = match val_opt {
                    None | Some(Value::Null) => true,
                    Some(Value::String(s)) => s.trim().is_empty(),
                    _ => false,
                };
                if reqd && is_missing {
                    return (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": "Validation Error", "message": format!("Parameter '{pname}' wajib diisi.") }))).into_response();
                }
                if !is_missing {
                    if let Some(v) = val_opt {
                        let ptype = def["type"].as_str().unwrap_or("").to_ascii_lowercase();
                        if (ptype == "integer" || ptype == "int") && v.as_i64().is_none() && v.as_str().and_then(|s| s.parse::<i64>().ok()).is_none() {
                            return (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": "Validation Error", "message": format!("Parameter '{pname}' harus berupa integer.") }))).into_response();
                        }
                        if (ptype == "number" || ptype == "float" || ptype == "decimal") && v.as_f64().is_none() && v.as_str().and_then(|s| s.parse::<f64>().ok()).is_none() {
                            return (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": "Validation Error", "message": format!("Parameter '{pname}' harus berupa angka.") }))).into_response();
                        }
                        if let Some(pat) = def["regex"].as_str().filter(|s| !s.is_empty()) {
                            if let Ok(re) = Regex::new(pat) {
                                let s = match v { Value::String(x) => x.clone(), other => other.to_string() };
                                if !re.is_match(&s) {
                                    return (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": "Validation Error", "message": format!("Parameter '{pname}' tidak sesuai format.") }))).into_response();
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    // 8b. (VERIFY_EMAIL / RESEND_VERIFICATION already dispatched in step 4b)

    // 8. REGISTER / RESET_PASSWORD BCrypt hashing + Verification Token + Real SMTP
    let mut generated_verify_token: Option<String> = None;
    if ep.auth_action.eq_ignore_ascii_case("REGISTER")
        || ep.auth_action.eq_ignore_ascii_case("RESET_PASSWORD")
    {
        let pparam = ep.password_param.trim();
        if let Some(pw) = all_params.get(pparam).and_then(|v| v.as_str()).filter(|s| !s.is_empty()) {
            if let Ok(hashed) = jwt_auth::hash_password(pw) {
                all_params.insert(pparam.to_string(), Value::String(hashed.clone()));
                all_params.insert("password_hash".into(), Value::String(hashed.clone()));
                all_params.insert(ep.password_hash_column.clone(), Value::String(hashed));
            }
        }
        if ep.auth_action.eq_ignore_ascii_case("RESET_PASSWORD") {
            if let Some(pw_baru) = all_params.get("password_baru").and_then(|v| v.as_str()).filter(|s| !s.is_empty()) {
                if !pw_baru.starts_with("$2") {
                    if let Ok(hashed) = jwt_auth::hash_password(pw_baru) {
                        all_params.insert("password_baru".into(), Value::String(hashed));
                    }
                }
            }
        }
        if ep.auth_action.eq_ignore_ascii_case("REGISTER") && ep.enable_email_verification {
            let vtok = format!("{}{}", Uuid::new_v4().to_string().replace('-', ""), Uuid::new_v4().to_string().replace('-', ""));
            let tok_col = ep.verification_token_column.as_deref().filter(|s| !s.trim().is_empty()).unwrap_or("verification_token");
            let st_col = ep.verification_status_column.as_deref().filter(|s| !s.trim().is_empty()).unwrap_or("is_verified");
            all_params.insert(tok_col.to_string(), Value::String(vtok.clone()));
            all_params.insert(st_col.to_string(), Value::Bool(false));
            generated_verify_token = Some(vtok);
        }
    }

    // 9. LOGIN Auth Action
    if ep.auth_action.eq_ignore_ascii_case("LOGIN") {
        let pparam = ep.password_param.trim();
        let input_pw = all_params
            .get(pparam)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        if input_pw.trim().is_empty() {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "success": false,
                    "error": "Bad Request",
                    "message": format!("Parameter password '{pparam}' wajib diisi.")
                })),
            )
                .into_response();
        }
        let res = match db_drivers::execute_named_sql(&spec, &state.ssh, &sql, &all_params, false).await {
            Ok(r) => r,
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({ "success": false, "error": e })),
                )
                    .into_response();
            }
        };
        let Some(mut user_row) = res.rows.into_iter().next() else {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "success": false,
                    "error": "Unauthorized",
                    "message": "User tidak ditemukan atau kredensial salah."
                })),
            )
                .into_response();
        };

        let stored_hash = user_row
            .get(ep.password_hash_column.trim())
            .or_else(|| user_row.get("password_hash"))
            .or_else(|| user_row.get("password"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();

        let pw_ok = jwt_auth::verify_password(&input_pw, &stored_hash)
            || (!stored_hash.starts_with("$2") && !stored_hash.is_empty() && stored_hash == input_pw);
        if !pw_ok {
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({
                    "success": false,
                    "error": "Unauthorized",
                    "message": "User tidak ditemukan atau kredensial salah."
                })),
            )
                .into_response();
        }

        for secret_k in [
            "password_hash",
            "password",
            "passwordHash",
            "passwd",
            "email_verification_token",
            "verification_token",
        ] {
            user_row.remove(secret_k);
        }
        if !ep.password_hash_column.trim().is_empty() {
            user_row.remove(ep.password_hash_column.trim());
        }
        if let Some(vtcol) = ep.verification_token_column.as_deref().filter(|s| !s.trim().is_empty()) {
            user_row.remove(vtcol.trim());
        }

        return match jwt_auth::issue_dynamic_token_pair(
            &state.pg,
            &state.config.jwt_secret,
            &user_row,
            ep.required_app_id.as_deref(),
            ep.token_ttl_minutes as i64,
            ep.refresh_token_ttl_days as i64,
        )
        .await
        {
            Ok(pair) => (
                StatusCode::OK,
                Json(json!({
                    "success": true,
                    "message": ep.success_message.as_deref().filter(|s| !s.is_empty()).unwrap_or("Login berhasil."),
                    "access_token": pair.access_token,
                    "refresh_token": pair.refresh_token,
                    "token_type": "Bearer",
                    "expires_in": pair.expires_in,
                    "user": pair.user,
                    "timestamp": now_ts
                })),
            )
                .into_response(),
            Err(e) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "success": false, "error": e })),
            )
                .into_response(),
        };
    }

    // 10. Detect Mutation vs SELECT
    let upper = sql.trim_start().to_ascii_uppercase();
    let is_mutation = upper.starts_with("INSERT")
        || upper.starts_with("UPDATE")
        || upper.starts_with("DELETE")
        || (upper.starts_with("WITH")
            && (upper.contains("INSERT") || upper.contains("UPDATE") || upper.contains("DELETE")));

    if is_mutation {
        let mut stmts: Vec<String> = Vec::new();
        let mut cur = String::new();
        let mut in_single_quote = false;
        let mut chars = sql.chars().peekable();
        while let Some(ch) = chars.next() {
            if ch == '\'' {
                cur.push(ch);
                if in_single_quote && chars.peek() == Some(&'\'') {
                    cur.push(chars.next().unwrap());
                } else {
                    in_single_quote = !in_single_quote;
                }
            } else if ch == ';' && !in_single_quote {
                let s = cur.trim().to_string();
                if !s.is_empty() {
                    stmts.push(s);
                }
                cur.clear();
            } else {
                cur.push(ch);
            }
        }
        let tail = cur.trim().to_string();
        if !tail.is_empty() {
            stmts.push(tail);
        }
        let (total_affected, returned_rows) = match db_drivers::execute_named_statements_in_tx(&spec, &state.ssh, &stmts, &all_params).await {
            Ok(r) => (r.rows_affected, r.rows.into_iter().map(Value::Object).collect::<Vec<Value>>()),
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "success": false, "error": "SQL Error", "message": e })),
                )
                    .into_response();
            }
        };

        let op = if upper.starts_with("INSERT") {
            "INSERT"
        } else if upper.starts_with("UPDATE") {
            "UPDATE"
        } else {
            "DELETE"
        };

        let ev_payload = json!({
            "operation": op,
            "path": ep.endpoint_path,
            "name": ep.name,
            "rows_affected": total_affected,
            "timestamp": now_ts
        });
        let _ = broadcast_realtime_event(state, &ep.endpoint_path, "DATA_MUTATION", ev_payload.clone()).await;
        let _ = broadcast_realtime_event(state, "general", "DATA_MUTATION", ev_payload).await;

        if let Some(vtok) = generated_verify_token {
            let em_param = ep.email_param.trim();
            if let Some(to_email) = all_params.get(em_param).and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty()) {
                let vpath = ep.verification_endpoint_path.as_deref().filter(|s| !s.trim().is_empty()).unwrap_or("/api/auth/verify-email");
                let link = format!("{}{vpath}?token={vtok}&endpoint_id={}", _base_url.trim_end_matches('/'), ep.id);
                let rec_name = ["nama_lengkap", "nama", "name", "username"]
                    .iter()
                    .find_map(|k| all_params.get(*k).and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty()))
                    .unwrap_or("");
                let (subj, html) = mailer::render_verification_email(
                    ep.verification_email_subject.as_deref(),
                    ep.verification_email_template.as_deref(),
                    "Darkosync",
                    rec_name,
                    to_email,
                    &link,
                    &vtok,
                );
                let cfg_c = state.config.clone();
                let to_c = to_email.to_string();
                let from_ov = ep.verification_mail_from.clone();
                tokio::spawn(async move {
                    let _ = mailer::send_html_email(&cfg_c, &to_c, &subj, &html, from_ov.as_deref()).await;
                });
            }
        }

        let mut resp = json!({
            "success": true,
            "operation": op,
            "rows_affected": total_affected,
            "message": ep.success_message.as_deref().filter(|s| !s.is_empty()).unwrap_or("Operation successful"),
            "timestamp": now_ts
        });
        if let Some(meta) = upload_meta {
            resp["upload"] = meta;
        }
        if !returned_rows.is_empty() {
            resp["data"] = if returned_rows.len() == 1 {
                returned_rows.into_iter().next().unwrap()
            } else {
                Value::Array(returned_rows)
            };
        }
        return (StatusCode::OK, Json(resp)).into_response();
    }

    // 11. SELECT Query (Paginated vs Flat Array)
    if ep.enable_pagination {
        let limit = all_params
            .get("limit")
            .or_else(|| all_params.get("size"))
            .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .unwrap_or(10)
            .clamp(1, 5000);
        let page = all_params
            .get("page")
            .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .unwrap_or(1)
            .max(1);
        let offset = all_params
            .get("offset")
            .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
            .unwrap_or((page - 1) * limit)
            .max(0);

        let clean_sql = sql.trim().trim_end_matches(';');
        let count_sql = format!("SELECT COUNT(*) AS _cnt FROM ({clean_sql}) AS _total_count_subquery");
        let total_records = match db_drivers::execute_named_sql(&spec, &state.ssh, &count_sql, &all_params, false).await {
            Ok(r) => r
                .rows
                .first()
                .and_then(|m| m.values().next())
                .and_then(|v| v.as_i64())
                .unwrap_or(0),
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "success": false, "error": e })),
                )
                    .into_response();
            }
        };

        let paged_sql = if db_drivers::normalized_driver(&spec.db_type) == "sqlserver" {
            if clean_sql.to_ascii_uppercase().contains("ORDER BY") {
                format!("{clean_sql} OFFSET {offset} ROWS FETCH NEXT {limit} ROWS ONLY")
            } else {
                format!("{clean_sql} ORDER BY (SELECT NULL) OFFSET {offset} ROWS FETCH NEXT {limit} ROWS ONLY")
            }
        } else {
            format!("{clean_sql} LIMIT {limit} OFFSET {offset}")
        };
        match db_drivers::execute_named_sql(&spec, &state.ssh, &paged_sql, &all_params, false).await {
            Ok(r) => {
                let data: Vec<Value> = r.rows.into_iter().map(Value::Object).collect();
                let total_pages = if total_records == 0 { 0 } else { (total_records + limit - 1) / limit };
                (
                    StatusCode::OK,
                    Json(json!({
                        "pagination": {
                            "current_page": page,
                            "limit": limit,
                            "offset": offset,
                            "total_records": total_records,
                            "total_pages": total_pages
                        },
                        "data": data
                    })),
                )
                    .into_response()
            }
            Err(e) => (
                StatusCode::BAD_REQUEST,
                Json(json!({ "success": false, "error": e })),
            )
                .into_response(),
        }
    } else {
        match db_drivers::execute_named_sql(&spec, &state.ssh, &sql, &all_params, false).await {
            Ok(r) => {
                let data: Vec<Value> = r.rows.into_iter().map(Value::Object).collect();
                (StatusCode::OK, Json(Value::Array(data))).into_response()
            }
            Err(e) => (
                StatusCode::BAD_REQUEST,
                Json(json!({ "success": false, "error": e })),
            )
                .into_response(),
        }
    }
}

