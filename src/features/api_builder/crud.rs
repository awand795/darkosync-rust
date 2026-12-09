use axum::{extract::{Path, State}, http::{header, HeaderMap, StatusCode}, response::{IntoResponse, Response}, Json};
use serde_json::{json, Value};
use sqlx::{PgPool, Row};
use std::collections::HashMap;
use std::time::Instant;
use uuid::Uuid;
use super::models::{ApiEndpointDto, SELECT_ALL_COLS};
use crate::features::core::{ensure_app_group, send_notification_to_channels};
use crate::features::AppState;
use crate::infra::db_drivers;

fn normalize_security_flags(ep: &mut ApiEndpointDto) {
    if ep.security_mode.trim().is_empty() {
        ep.security_mode = if ep.is_public {
            "PUBLIC".to_string()
        } else {
            "API_KEY".to_string()
        };
    }
    ep.is_public = ep.security_mode.eq_ignore_ascii_case("PUBLIC");
}

pub(super) async fn list_endpoints(State(state): State<AppState>) -> impl IntoResponse {
    match sqlx::query_as::<_, ApiEndpointDto>(&format!("{SELECT_ALL_COLS} ORDER BY created_at DESC"))
        .fetch_all(&state.pg)
        .await
    {
        Ok(mut rows) => {
            for r in &mut rows {
                normalize_security_flags(r);
            }
            (StatusCode::OK, Json(json!(rows)))
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn get_endpoint(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    match sqlx::query_as::<_, ApiEndpointDto>(&format!("{SELECT_ALL_COLS} WHERE id = $1"))
        .bind(&id)
        .fetch_optional(&state.pg)
        .await
    {
        Ok(Some(mut row)) => {
            normalize_security_flags(&mut row);
            (StatusCode::OK, Json(json!(row)))
        }
        Ok(None) => (StatusCode::NOT_FOUND, Json(json!({ "error": "Not found" }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) fn normalize_path(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    }
}

pub(super) async fn create_endpoint(
    State(state): State<AppState>,
    Json(mut ep): Json<ApiEndpointDto>,
) -> impl IntoResponse {
    if ep.id.trim().is_empty() {
        ep.id = Uuid::new_v4().to_string();
    }
    ep.endpoint_path = normalize_path(&ep.endpoint_path);
    ep.method = ep.method.trim().to_ascii_uppercase();
    normalize_security_flags(&mut ep);
    ensure_app_group(&state.pg, "API_BUILDER", &ep.group_name).await;

    match insert_endpoint(&state.pg, &ep).await {
        Ok(saved) => (StatusCode::OK, Json(json!(saved))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    }
}

pub(super) async fn update_endpoint(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(mut ep): Json<ApiEndpointDto>,
) -> impl IntoResponse {
    ep.id = id;
    ep.endpoint_path = normalize_path(&ep.endpoint_path);
    ep.method = ep.method.trim().to_ascii_uppercase();
    normalize_security_flags(&mut ep);
    ensure_app_group(&state.pg, "API_BUILDER", &ep.group_name).await;

    match update_endpoint_db(&state.pg, &ep).await {
        Ok(saved) => (StatusCode::OK, Json(json!(saved))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    }
}

async fn insert_endpoint(pg: &PgPool, ep: &ApiEndpointDto) -> Result<ApiEndpointDto, String> {
    sqlx::query(
        r#"
        INSERT INTO api_endpoints (
            id, name, method, endpoint_path, connection_id, sql_query, parameters,
            enable_pagination, is_public, allow_raw_sql, ip_allowlist, group_name,
            auth_token, required_app_id, security_mode, allowed_roles, success_message,
            validation_rules, auth_action, password_param, password_hash_column,
            token_ttl_minutes, refresh_token_ttl_days, enable_email_verification,
            email_param, verification_token_column, verification_status_column,
            verification_user_table, verification_mail_from, verification_email_subject,
            verification_email_template, verification_success_url, verification_endpoint_path,
            enable_file_upload, file_param_name, allowed_extensions, max_file_size_mb,
            auto_compress_image, image_quality_percent, image_max_width, image_max_height,
            file_storage_target, s3_token_id, s3_folder, s3_file_name_template,
            cron_enabled, cron_expression, target_endpoint_id, target_url, target_method,
            target_headers, notification_channel_id, notify_on_success, notify_on_failure,
            endpoint_type, gateway_config
        ) VALUES (
            $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,
            $22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32,$33,$34,$35,$36,$37,$38,$39,$40,$41,
            $42,$43,$44,$45,$46,$47,$48,$49,$50,$51,$52,$53,$54,$55,$56
        )
        "#,
    )
    .bind(&ep.id)
    .bind(&ep.name)
    .bind(&ep.method)
    .bind(&ep.endpoint_path)
    .bind(&ep.connection_id)
    .bind(&ep.sql_query)
    .bind(&ep.parameters)
    .bind(ep.enable_pagination)
    .bind(ep.is_public)
    .bind(ep.allow_raw_sql)
    .bind(&ep.ip_allowlist)
    .bind(&ep.group_name)
    .bind(&ep.auth_token)
    .bind(&ep.required_app_id)
    .bind(&ep.security_mode)
    .bind(&ep.allowed_roles)
    .bind(&ep.success_message)
    .bind(&ep.validation_rules)
    .bind(&ep.auth_action)
    .bind(&ep.password_param)
    .bind(&ep.password_hash_column)
    .bind(ep.token_ttl_minutes)
    .bind(ep.refresh_token_ttl_days)
    .bind(ep.enable_email_verification)
    .bind(&ep.email_param)
    .bind(&ep.verification_token_column)
    .bind(&ep.verification_status_column)
    .bind(&ep.verification_user_table)
    .bind(&ep.verification_mail_from)
    .bind(&ep.verification_email_subject)
    .bind(&ep.verification_email_template)
    .bind(&ep.verification_success_url)
    .bind(&ep.verification_endpoint_path)
    .bind(ep.enable_file_upload)
    .bind(&ep.file_param_name)
    .bind(&ep.allowed_extensions)
    .bind(ep.max_file_size_mb)
    .bind(ep.auto_compress_image)
    .bind(ep.image_quality_percent)
    .bind(ep.image_max_width)
    .bind(ep.image_max_height)
    .bind(&ep.file_storage_target)
    .bind(&ep.s3_token_id)
    .bind(&ep.s3_folder)
    .bind(&ep.s3_file_name_template)
    .bind(ep.cron_enabled)
    .bind(&ep.cron_expression)
    .bind(&ep.target_endpoint_id)
    .bind(&ep.target_url)
    .bind(&ep.target_method)
    .bind(&ep.target_headers)
    .bind(&ep.notification_channel_id)
    .bind(ep.notify_on_success)
    .bind(ep.notify_on_failure)
    .bind(&ep.endpoint_type)
    .bind(&ep.gateway_config)
    .execute(pg)
    .await
    .map_err(|e| format!("{e}"))?;

    sqlx::query_as::<_, ApiEndpointDto>(&format!("{SELECT_ALL_COLS} WHERE id = $1"))
        .bind(&ep.id)
        .fetch_one(pg)
        .await
        .map_err(|e| format!("{e}"))
}

pub(super) async fn update_endpoint_db(pg: &PgPool, ep: &ApiEndpointDto) -> Result<ApiEndpointDto, String> {
    sqlx::query(
        r#"
        UPDATE api_endpoints SET
            name=$2, method=$3, endpoint_path=$4, connection_id=$5, sql_query=$6, parameters=$7,
            enable_pagination=$8, is_public=$9, allow_raw_sql=$10, ip_allowlist=$11, group_name=$12,
            auth_token=$13, required_app_id=$14, security_mode=$15, allowed_roles=$16, success_message=$17,
            validation_rules=$18, auth_action=$19, password_param=$20, password_hash_column=$21,
            token_ttl_minutes=$22, refresh_token_ttl_days=$23, enable_email_verification=$24,
            email_param=$25, verification_token_column=$26, verification_status_column=$27,
            verification_user_table=$28, verification_mail_from=$29, verification_email_subject=$30,
            verification_email_template=$31, verification_success_url=$32, verification_endpoint_path=$33,
            enable_file_upload=$34, file_param_name=$35, allowed_extensions=$36, max_file_size_mb=$37,
            auto_compress_image=$38, image_quality_percent=$39, image_max_width=$40, image_max_height=$41,
            file_storage_target=$42, s3_token_id=$43, s3_folder=$44, s3_file_name_template=$45,
            cron_enabled=$46, cron_expression=$47, target_endpoint_id=$48, target_url=$49, target_method=$50,
            target_headers=$51, notification_channel_id=$52, notify_on_success=$53, notify_on_failure=$54,
            endpoint_type=$55, gateway_config=$56, updated_at=CURRENT_TIMESTAMP
        WHERE id=$1
        "#,
    )
    .bind(&ep.id)
    .bind(&ep.name)
    .bind(&ep.method)
    .bind(&ep.endpoint_path)
    .bind(&ep.connection_id)
    .bind(&ep.sql_query)
    .bind(&ep.parameters)
    .bind(ep.enable_pagination)
    .bind(ep.is_public)
    .bind(ep.allow_raw_sql)
    .bind(&ep.ip_allowlist)
    .bind(&ep.group_name)
    .bind(&ep.auth_token)
    .bind(&ep.required_app_id)
    .bind(&ep.security_mode)
    .bind(&ep.allowed_roles)
    .bind(&ep.success_message)
    .bind(&ep.validation_rules)
    .bind(&ep.auth_action)
    .bind(&ep.password_param)
    .bind(&ep.password_hash_column)
    .bind(ep.token_ttl_minutes)
    .bind(ep.refresh_token_ttl_days)
    .bind(ep.enable_email_verification)
    .bind(&ep.email_param)
    .bind(&ep.verification_token_column)
    .bind(&ep.verification_status_column)
    .bind(&ep.verification_user_table)
    .bind(&ep.verification_mail_from)
    .bind(&ep.verification_email_subject)
    .bind(&ep.verification_email_template)
    .bind(&ep.verification_success_url)
    .bind(&ep.verification_endpoint_path)
    .bind(ep.enable_file_upload)
    .bind(&ep.file_param_name)
    .bind(&ep.allowed_extensions)
    .bind(ep.max_file_size_mb)
    .bind(ep.auto_compress_image)
    .bind(ep.image_quality_percent)
    .bind(ep.image_max_width)
    .bind(ep.image_max_height)
    .bind(&ep.file_storage_target)
    .bind(&ep.s3_token_id)
    .bind(&ep.s3_folder)
    .bind(&ep.s3_file_name_template)
    .bind(ep.cron_enabled)
    .bind(&ep.cron_expression)
    .bind(&ep.target_endpoint_id)
    .bind(&ep.target_url)
    .bind(&ep.target_method)
    .bind(&ep.target_headers)
    .bind(&ep.notification_channel_id)
    .bind(ep.notify_on_success)
    .bind(ep.notify_on_failure)
    .bind(&ep.endpoint_type)
    .bind(&ep.gateway_config)
    .execute(pg)
    .await
    .map_err(|e| format!("{e}"))?;

    sqlx::query_as::<_, ApiEndpointDto>(&format!("{SELECT_ALL_COLS} WHERE id = $1"))
        .bind(&ep.id)
        .fetch_one(pg)
        .await
        .map_err(|e| format!("{e}"))
}

pub(super) async fn delete_endpoint(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    match sqlx::query("DELETE FROM api_endpoints WHERE id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await
    {
        Ok(_) => (StatusCode::OK, String::new()),
        Err(e) => (StatusCode::BAD_REQUEST, format!("Error: {e}")),
    }
}

pub(super) async fn patch_ip_allowlist(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let val = body.get("ipAllowlist").and_then(|v| v.as_str()).map(|s| s.to_string());
    match sqlx::query_as::<_, ApiEndpointDto>(&format!(
        "UPDATE api_endpoints SET ip_allowlist = $2, updated_at = CURRENT_TIMESTAMP WHERE id = $1 RETURNING *"
    ))
    .bind(&id)
    .bind(&val)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(row)) => (StatusCode::OK, Json(json!(row))),
        Ok(None) => (StatusCode::NOT_FOUND, Json(json!({ "error": "Not found" }))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn patch_group(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let grp = body
        .get("groupName")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("General")
        .to_string();
    ensure_app_group(&state.pg, "API_BUILDER", &grp).await;
    match sqlx::query_as::<_, ApiEndpointDto>(
        "UPDATE api_endpoints SET group_name = $2, updated_at = CURRENT_TIMESTAMP WHERE id = $1 RETURNING *",
    )
    .bind(&id)
    .bind(&grp)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(row)) => (StatusCode::OK, Json(json!(row))),
        Ok(None) => (StatusCode::NOT_FOUND, Json(json!({ "error": "Not found" }))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn rename_endpoint_group(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let old_n = body.get("oldName").and_then(|v| v.as_str()).unwrap_or("").trim();
    let new_n = body.get("newName").and_then(|v| v.as_str()).unwrap_or("").trim();
    ensure_app_group(&state.pg, "API_BUILDER", new_n).await;
    let res = sqlx::query("UPDATE api_endpoints SET group_name = $2 WHERE group_name = $1")
        .bind(old_n)
        .bind(new_n)
        .execute(&state.pg)
        .await;
    let _ = sqlx::query("UPDATE app_groups SET name = $2 WHERE module = 'API_BUILDER' AND name = $1")
        .bind(old_n)
        .bind(new_n)
        .execute(&state.pg)
        .await;
    let affected = res.map(|r| r.rows_affected()).unwrap_or(0);
    Json(json!({ "success": true, "message": "Renamed group successfully", "affected": affected }))
}

pub(super) async fn delete_endpoint_group(
    State(state): State<AppState>,
    Path(group_name): Path<String>,
) -> impl IntoResponse {
    let res = sqlx::query("UPDATE api_endpoints SET group_name = 'General' WHERE group_name = $1")
        .bind(&group_name)
        .execute(&state.pg)
        .await;
    let _ = sqlx::query("DELETE FROM app_groups WHERE module = 'API_BUILDER' AND name = $1")
        .bind(&group_name)
        .execute(&state.pg)
        .await;
    let affected = res.map(|r| r.rows_affected()).unwrap_or(0);
    Json(json!({
        "success": true,
        "message": "Group deleted successfully and items moved to General",
        "affected": affected
    }))
}

pub(super) async fn create_share_token(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let exists: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM api_endpoints WHERE id = $1")
        .bind(&id)
        .fetch_one(&state.pg)
        .await
        .unwrap_or(0);
    if exists == 0 {
        return (StatusCode::NOT_FOUND, Json(json!({ "error": "Not found" })));
    }
    let _ = sqlx::query("DELETE FROM api_share_tokens WHERE api_endpoint_id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await;
    let tok = Uuid::new_v4().to_string();
    let _ = sqlx::query(
        "INSERT INTO api_share_tokens (id, api_endpoint_id, token, is_used) VALUES ($1, $2, $1, FALSE)",
    )
    .bind(&tok)
    .bind(&id)
    .execute(&state.pg)
    .await;

    (
        StatusCode::OK,
        Json(json!({
            "token": tok,
            "shareUrl": format!("/share/{tok}")
        })),
    )
}

pub(super) async fn consume_share_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(token): Path<String>,
) -> impl IntoResponse {
    let row_opt = sqlx::query("SELECT api_endpoint_id, is_used FROM api_share_tokens WHERE token = $1")
        .bind(&token)
        .fetch_optional(&state.pg)
        .await
        .ok()
        .flatten();

    let Some(row) = row_opt else {
        return Json(json!({
            "valid": false,
            "message": "This share link has already been used or has expired."
        }));
    };
    let is_used: bool = row.try_get("is_used").unwrap_or(true);
    if is_used {
        return Json(json!({
            "valid": false,
            "message": "This share link has already been used or has expired."
        }));
    }
    let ep_id: String = row.try_get("api_endpoint_id").unwrap_or_default();
    let ep_opt = sqlx::query_as::<_, ApiEndpointDto>(&format!("{SELECT_ALL_COLS} WHERE id = $1"))
        .bind(&ep_id)
        .fetch_optional(&state.pg)
        .await
        .ok()
        .flatten();
    let Some(ep) = ep_opt else {
        return Json(json!({
            "valid": false,
            "message": "The requested API endpoint no longer exists or the link has expired."
        }));
    };

    let sec_purpose = headers
        .get("sec-purpose")
        .or_else(|| headers.get("purpose"))
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_ascii_lowercase();
    if !sec_purpose.contains("prefetch") && !sec_purpose.contains("prerender") {
        let _ = sqlx::query(
            "UPDATE api_share_tokens SET is_used = TRUE, used_at = CURRENT_TIMESTAMP WHERE token = $1",
        )
        .bind(&token)
        .execute(&state.pg)
        .await;
    }

    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("localhost:5176");
    let proto = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("http");

    Json(json!({
        "valid": true,
        "endpoint": ep,
        "baseUrl": format!("{proto}://{host}")
    }))
}

pub async fn execute_endpoint_push_by_id(state: &AppState, id: &str) {
    if let Ok(Some(ep)) = sqlx::query_as::<_, ApiEndpointDto>(&format!("{SELECT_ALL_COLS} WHERE id = $1"))
        .bind(id)
        .fetch_optional(&state.pg)
        .await
    {
        let _ = execute_endpoint_push(state, &ep, HashMap::new()).await;
    }
}

pub async fn execute_endpoint_push(
    state: &AppState,
    ep: &ApiEndpointDto,
    mut params: HashMap<String, Value>,
) -> Value {
    let started = Instant::now();
    if let Some(param_defs) = ep.parameters.as_deref().filter(|s| !s.trim().is_empty()) {
        if let Ok(Value::Array(defs)) = serde_json::from_str::<Value>(param_defs) {
            for def in defs {
                if let Some(pname) = def["name"].as_str().map(str::trim).filter(|s| !s.is_empty()) {
                    params.entry(pname.to_string()).or_insert_with(|| {
                        def.get("defaultValue").cloned().unwrap_or_else(|| Value::String(String::new()))
                    });
                }
            }
        }
    }
    let spec = match db_drivers::load_conn_spec_by_id(&state.pg, &ep.connection_id).await {
        Ok(s) => s,
        Err(e) => {
            update_push_status(&state.pg, &ep.id, "FAILED", &e).await;
            return json!({
                "success": false,
                "durationMs": started.elapsed().as_millis() as i64,
                "error": e
            });
        }
    };

    let res = match db_drivers::execute_named_sql(&spec, &state.ssh, &ep.sql_query, &params, false).await {
        Ok(r) => r,
        Err(e) => {
            let msg = format!("SQL execution failed: {e}");
            update_push_status(&state.pg, &ep.id, "FAILED", &msg).await;
            if ep.notify_on_failure {
                if let Some(ch) = ep.notification_channel_id.as_deref() {
                    let esc = crate::features::core::notifications::escape_html;
                    let now_wib = (chrono::Utc::now() + chrono::Duration::hours(7)).format("%Y-%m-%d %H:%M:%S WIB").to_string();
                    let html = format!(
                        "🚨 <b>[API Builder Alert] Jadwal Eksekusi Gagal</b>\n\n• <b>API Endpoint:</b> {} (<code>{}</code>)\n• <b>Baris:</b> 0 baris\n• <b>Waktu:</b> {now_wib}\n• <b>Status / Error:</b> <pre>{}</pre>\n\n<i>Mohon periksa sintaks SQL atau status target endpoint Anda.</i>",
                        esc(&ep.name), esc(&ep.endpoint_path), esc(&msg.chars().take(800).collect::<String>())
                    );
                    let md = crate::features::core::notifications::html_to_discord_md(&html);
                    let _ = send_notification_to_channels(&state.pg, &state.http, ch, &html, &md).await;
                }
            }
            return json!({
                "success": false,
                "durationMs": started.elapsed().as_millis() as i64,
                "error": msg
            });
        }
    };

    let row_count = res.rows.len();
    let rows_val: Vec<Value> = res.rows.into_iter().map(Value::Object).collect();
    let preview_json = serde_json::to_string_pretty(&rows_val.iter().take(3).collect::<Vec<_>>()).unwrap_or_else(|_| "[]".into());
    let preview_short: String = preview_json.chars().take(700).collect();
    let target_url = ep.target_url.as_deref().unwrap_or("").trim();

    if target_url.is_empty() {
        let dur = started.elapsed().as_millis() as i64;
        let msg = format!("Executed directly ({row_count} rows)");
        update_push_status(&state.pg, &ep.id, "SUCCESS", &msg).await;
        if ep.notify_on_success {
            if let Some(ch) = ep.notification_channel_id.as_deref() {
                let esc = crate::features::core::notifications::escape_html;
                let now_wib = (chrono::Utc::now() + chrono::Duration::hours(7)).format("%Y-%m-%d %H:%M:%S WIB").to_string();
                let html = format!(
                    "✅ <b>[API Builder] Jadwal Eksekusi Berhasil</b>\n\n• <b>API Endpoint:</b> {} (<code>{}</code>)\n• <b>Jumlah Baris:</b> {row_count} baris\n• <b>Durasi:</b> {dur} ms\n• <b>Waktu:</b> {now_wib}\n\n<b>Preview Hasil:</b>\n<pre>{}</pre>",
                    esc(&ep.name), esc(&ep.endpoint_path), esc(&preview_short)
                );
                let md = crate::features::core::notifications::html_to_discord_md(&html);
                let _ = send_notification_to_channels(&state.pg, &state.http, ch, &html, &md).await;
            }
        }
        return json!({
            "success": true,
            "durationMs": dur,
            "rowCount": row_count,
            "message": msg,
            "data": rows_val.into_iter().take(50).collect::<Vec<_>>()
        });
    }

    let method = reqwest::Method::from_bytes(ep.target_method.trim().to_ascii_uppercase().as_bytes())
        .unwrap_or(reqwest::Method::POST);
    let mut req = state.http.request(method, target_url);
    if let Some(hstr) = ep.target_headers.as_deref() {
        if let Ok(Value::Object(map)) = serde_json::from_str::<Value>(hstr) {
            for (k, v) in map {
                if let Some(vs) = v.as_str() {
                    req = req.header(k, vs);
                }
            }
        }
    }
    match req.json(&Value::Array(rows_val)).send().await {
        Ok(resp) => {
            let st = resp.status().as_u16() as i32;
            let body_txt = resp.text().await.unwrap_or_default();
            let short = if body_txt.len() > 500 {
                body_txt[..500].to_string()
            } else {
                body_txt
            };
            let dur = started.elapsed().as_millis() as i64;
            let ok = (200..300).contains(&st);
            let msg = format!("HTTP {st} ({row_count} rows in {dur}ms)");
            update_push_status(&state.pg, &ep.id, if ok { "SUCCESS" } else { "FAILED" }, &msg).await;
            let esc = crate::features::core::notifications::escape_html;
            let now_wib = (chrono::Utc::now() + chrono::Duration::hours(7)).format("%Y-%m-%d %H:%M:%S WIB").to_string();
            if ok && ep.notify_on_success {
                if let Some(ch) = ep.notification_channel_id.as_deref() {
                    let html = format!(
                        "✅ <b>[API Builder] Jadwal Eksekusi Berhasil</b>\n\n• <b>API Endpoint:</b> {} (<code>{}</code>)\n• <b>Target URL:</b> <code>{}</code>\n• <b>Jumlah Baris:</b> {row_count} baris\n• <b>Durasi:</b> {dur} ms\n• <b>Waktu:</b> {now_wib}\n\n<b>Preview Hasil:</b>\n<pre>{}</pre>",
                        esc(&ep.name), esc(&ep.endpoint_path), esc(target_url), esc(&preview_short)
                    );
                    let md = crate::features::core::notifications::html_to_discord_md(&html);
                    let _ = send_notification_to_channels(&state.pg, &state.http, ch, &html, &md).await;
                }
            } else if !ok && ep.notify_on_failure {
                if let Some(ch) = ep.notification_channel_id.as_deref() {
                    let html = format!(
                        "🚨 <b>[API Builder Alert] Jadwal Eksekusi Gagal</b>\n\n• <b>API Endpoint:</b> {} (<code>{}</code>)\n• <b>Target URL:</b> <code>{}</code>\n• <b>Baris:</b> {row_count} baris\n• <b>Waktu:</b> {now_wib}\n• <b>Status / Error:</b> <pre>{msg}\n{}</pre>\n\n<i>Mohon periksa sintaks SQL atau status target endpoint Anda.</i>",
                        esc(&ep.name), esc(&ep.endpoint_path), esc(target_url), esc(&short)
                    );
                    let md = crate::features::core::notifications::html_to_discord_md(&html);
                    let _ = send_notification_to_channels(&state.pg, &state.http, ch, &html, &md).await;
                }
            }
            if ok {
                json!({
                    "success": true,
                    "statusCode": st,
                    "durationMs": dur,
                    "rowCount": row_count,
                    "message": msg,
                    "responseBody": short
                })
            } else {
                json!({
                    "success": false,
                    "statusCode": st,
                    "durationMs": dur,
                    "rowCount": row_count,
                    "error": msg,
                    "responseBody": short
                })
            }
        }
        Err(e) => {
            let dur = started.elapsed().as_millis() as i64;
            let msg = e.to_string();
            update_push_status(&state.pg, &ep.id, "FAILED", &msg).await;
            if ep.notify_on_failure {
                if let Some(ch) = ep.notification_channel_id.as_deref() {
                    let esc = crate::features::core::notifications::escape_html;
                    let now_wib = (chrono::Utc::now() + chrono::Duration::hours(7)).format("%Y-%m-%d %H:%M:%S WIB").to_string();
                    let html = format!(
                        "🚨 <b>[API Builder Alert] Jadwal Eksekusi Gagal</b>\n\n• <b>API Endpoint:</b> {} (<code>{}</code>)\n• <b>Target URL:</b> <code>{}</code>\n• <b>Baris:</b> {row_count} baris\n• <b>Waktu:</b> {now_wib}\n• <b>Status / Error:</b> <pre>{}</pre>\n\n<i>Mohon periksa sintaks SQL atau status target endpoint Anda.</i>",
                        esc(&ep.name), esc(&ep.endpoint_path), esc(target_url), esc(&msg.chars().take(800).collect::<String>())
                    );
                    let md = crate::features::core::notifications::html_to_discord_md(&html);
                    let _ = send_notification_to_channels(&state.pg, &state.http, ch, &html, &md).await;
                }
            }
            json!({
                "success": false,
                "durationMs": dur,
                "rowCount": row_count,
                "error": msg
            })
        }
    }
}

pub(super) async fn update_push_status(pg: &PgPool, id: &str, status: &str, msg: &str) {
    let _ = sqlx::query(
        "UPDATE api_endpoints SET last_push_at = CURRENT_TIMESTAMP, last_push_status = $2, last_push_message = $3 WHERE id = $1",
    )
    .bind(id)
    .bind(status)
    .bind(msg)
    .execute(pg)
    .await;
}

pub(super) async fn run_cron_now(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    let ep_opt = sqlx::query_as::<_, ApiEndpointDto>(&format!("{SELECT_ALL_COLS} WHERE id = $1"))
        .bind(&id)
        .fetch_optional(&state.pg)
        .await
        .ok()
        .flatten();
    let Some(ep) = ep_opt else {
        return (StatusCode::NOT_FOUND, Json(json!({ "success": false, "error": "Not found" })));
    };
    let out = execute_endpoint_push(&state, &ep, HashMap::new()).await;
    (StatusCode::OK, Json(out))
}

pub(super) async fn test_push(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let ep_val = if let Some(api) = body.get("api") {
        api.clone()
    } else {
        body.clone()
    };
    let ep: ApiEndpointDto = match serde_json::from_value(ep_val) {
        Ok(e) => e,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": e.to_string() }))),
    };
    let params = extract_map_from_value(body.get("params").or_else(|| body.get("extraParams")));
    let out = execute_endpoint_push(&state, &ep, params).await;
    (StatusCode::OK, Json(out))
}

pub(super) async fn test_query(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let ep: ApiEndpointDto = match serde_json::from_value(body.get("api").cloned().unwrap_or(Value::Null)) {
        Ok(e) => e,
        Err(e) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": e.to_string() }))).into_response()
        }
    };
    let mut params = extract_map_from_value(body.get("params"));
    params.insert("sys_client_ip".into(), Value::String("127.0.0.1".into()));
    params.insert("sys_user".into(), Value::String("test-console".into()));
    super::runtime::execute_endpoint_pipeline(&state, &ep, params, &HeaderMap::new(), "http://localhost", true).await
}

fn extract_map_from_value(val: Option<&Value>) -> HashMap<String, Value> {
    match val.and_then(|v| v.as_object()) {
        Some(obj) => obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
        None => HashMap::new(),
    }
}

// â”€â”€ Dynamic /api/data/*path Runtime Engine â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

