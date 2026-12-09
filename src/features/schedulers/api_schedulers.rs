use axum::{extract::{Path, State}, http::StatusCode, response::IntoResponse, Json};
use base64::{engine::general_purpose::STANDARD as B64_STD, Engine};
use chrono::{NaiveDateTime, Utc};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::Sha256;
use sqlx::Row;
use std::collections::HashMap;
use std::time::Instant;
use uuid::Uuid;
use crate::features::core::{ensure_app_group, send_notification_to_channels};
use crate::features::AppState;
use crate::infra::db_drivers;
use crate::infra::s3_service::S3Service;

type HmacSha256 = Hmac<Sha256>;
pub const TRIGGER_RETRY_ZSET_KEY: &str = "darkosync:triggers:retry_zset";
pub const TRIGGER_DLQ_KEY: &str = "darkosync:triggers:dlq";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApiSchedulerDto {
    #[serde(default)]
    pub id: String,
    pub name: String,
    #[serde(default = "default_get")]
    pub method: String,
    pub url: String,
    pub query_params: Option<String>,
    pub headers: Option<String>,
    pub auth_type: Option<String>,
    pub auth_username: Option<String>,
    pub auth_password: Option<String>,
    pub auth_token: Option<String>,
    pub body_type: Option<String>,
    pub body_content: Option<String>,
    pub target_connection_id: Option<String>,
    pub target_table: Option<String>,
    pub kode_data: Option<String>,
    pub cron_expression: Option<String>,
    pub notification_channel_id: Option<String>,
    #[serde(default = "default_group")]
    pub group_name: Option<String>,
    #[serde(default = "default_true", alias = "isActive")]
    pub active: bool,
    pub created_at: Option<NaiveDateTime>,
    pub updated_at: Option<NaiveDateTime>,
    pub last_run_at: Option<NaiveDateTime>,
    pub last_run_status: Option<String>,
    pub last_run_message: Option<String>,
}

fn default_get() -> String {
    "GET".to_string()
}
fn default_group() -> Option<String> {
    Some("General".to_string())
}
fn default_true() -> bool {
    true
}

fn row_to_api_scheduler(r: &sqlx::postgres::PgRow) -> ApiSchedulerDto {
    ApiSchedulerDto {
        id: r.try_get("id").unwrap_or_default(),
        name: r.try_get("name").unwrap_or_default(),
        method: r.try_get("method").unwrap_or_else(|_| "GET".into()),
        url: r.try_get("url").unwrap_or_default(),
        query_params: r.try_get("query_params").ok().flatten(),
        headers: r.try_get("headers").ok().flatten(),
        auth_type: r.try_get("auth_type").ok().flatten(),
        auth_username: r.try_get("auth_username").ok().flatten(),
        auth_password: r.try_get("auth_password").ok().flatten(),
        auth_token: r.try_get("auth_token").ok().flatten(),
        body_type: r.try_get("body_type").ok().flatten(),
        body_content: r.try_get("body_content").ok().flatten(),
        target_connection_id: r.try_get("target_connection_id").ok().flatten(),
        target_table: r.try_get("target_table").ok().flatten(),
        kode_data: r.try_get("kode_data").ok().flatten(),
        cron_expression: r.try_get("cron_expression").ok().flatten(),
        notification_channel_id: r.try_get("notification_channel_id").ok().flatten(),
        group_name: Some(
            r.try_get::<Option<String>, _>("group_name")
                .ok()
                .flatten()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "General".into()),
        ),
        active: r.try_get("is_active").unwrap_or(true),
        created_at: r.try_get("created_at").ok().flatten(),
        updated_at: r.try_get("updated_at").ok().flatten(),
        last_run_at: r.try_get("last_run_at").ok().flatten(),
        last_run_status: r.try_get("last_run_status").ok().flatten(),
        last_run_message: r.try_get("last_run_message").ok().flatten(),
    }
}

pub(super) async fn list_api_schedulers(State(state): State<AppState>) -> impl IntoResponse {
    let rows = sqlx::query("SELECT * FROM api_scheduler_configs ORDER BY created_at DESC")
        .fetch_all(&state.pg)
        .await;
    match rows {
        Ok(list) => Json(list.iter().map(row_to_api_scheduler).collect::<Vec<_>>()).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn get_api_scheduler(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    match sqlx::query("SELECT * FROM api_scheduler_configs WHERE id = $1")
        .bind(&id)
        .fetch_optional(&state.pg)
        .await
    {
        Ok(Some(r)) => Json(row_to_api_scheduler(&r)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn create_api_scheduler(
    State(state): State<AppState>,
    Json(mut body): Json<ApiSchedulerDto>,
) -> impl IntoResponse {
    if body.id.trim().is_empty() {
        body.id = Uuid::new_v4().to_string();
    }
    let grp = body
        .group_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("General")
        .to_string();
    body.group_name = Some(grp.clone());
    ensure_app_group(&state.pg, "API_SCHEDULER", &grp).await;

    let res = sqlx::query(
        r#"
        INSERT INTO api_scheduler_configs (
            id, name, method, url, query_params, headers, auth_type, auth_username, auth_password,
            auth_token, body_type, body_content, target_connection_id, target_table, kode_data,
            cron_expression, notification_channel_id, group_name, is_active, created_at, updated_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)
        RETURNING *
        "#,
    )
    .bind(&body.id)
    .bind(&body.name)
    .bind(body.method.to_ascii_uppercase())
    .bind(&body.url)
    .bind(&body.query_params)
    .bind(&body.headers)
    .bind(&body.auth_type)
    .bind(&body.auth_username)
    .bind(&body.auth_password)
    .bind(&body.auth_token)
    .bind(&body.body_type)
    .bind(&body.body_content)
    .bind(&body.target_connection_id)
    .bind(&body.target_table)
    .bind(&body.kode_data)
    .bind(&body.cron_expression)
    .bind(&body.notification_channel_id)
    .bind(&grp)
    .bind(body.active)
    .fetch_one(&state.pg)
    .await;

    match res {
        Ok(r) => Json(row_to_api_scheduler(&r)).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn update_api_scheduler(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<ApiSchedulerDto>,
) -> impl IntoResponse {
    let grp = body
        .group_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("General")
        .to_string();
    ensure_app_group(&state.pg, "API_SCHEDULER", &grp).await;

    let res = sqlx::query(
        r#"
        UPDATE api_scheduler_configs SET
            name = $2, method = $3, url = $4, query_params = $5, headers = $6, auth_type = $7,
            auth_username = $8, auth_password = $9, auth_token = $10, body_type = $11, body_content = $12,
            target_connection_id = $13, target_table = $14, kode_data = $15, cron_expression = $16,
            notification_channel_id = $17, group_name = $18, is_active = $19, updated_at = CURRENT_TIMESTAMP
        WHERE id = $1
        RETURNING *
        "#,
    )
    .bind(&id)
    .bind(&body.name)
    .bind(body.method.to_ascii_uppercase())
    .bind(&body.url)
    .bind(&body.query_params)
    .bind(&body.headers)
    .bind(&body.auth_type)
    .bind(&body.auth_username)
    .bind(&body.auth_password)
    .bind(&body.auth_token)
    .bind(&body.body_type)
    .bind(&body.body_content)
    .bind(&body.target_connection_id)
    .bind(&body.target_table)
    .bind(&body.kode_data)
    .bind(&body.cron_expression)
    .bind(&body.notification_channel_id)
    .bind(&grp)
    .bind(body.active)
    .fetch_optional(&state.pg)
    .await;

    match res {
        Ok(Some(r)) => Json(row_to_api_scheduler(&r)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn patch_api_scheduler_group(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let grp = body["groupName"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("General")
        .to_string();
    ensure_app_group(&state.pg, "API_SCHEDULER", &grp).await;

    match sqlx::query(
        "UPDATE api_scheduler_configs SET group_name = $2, updated_at = CURRENT_TIMESTAMP WHERE id = $1 RETURNING *",
    )
    .bind(&id)
    .bind(&grp)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(r)) => Json(row_to_api_scheduler(&r)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn rename_api_scheduler_group(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let from = body["oldName"].as_str().map(str::trim).filter(|s| !s.is_empty()).unwrap_or("General");
    let to = body["newName"].as_str().map(str::trim).filter(|s| !s.is_empty()).unwrap_or("General");
    let _ = sqlx::query("UPDATE app_groups SET name = $1 WHERE module = 'API_SCHEDULER' AND name = $2")
        .bind(to)
        .bind(from)
        .execute(&state.pg)
        .await;
    let res = sqlx::query(
        "UPDATE api_scheduler_configs SET group_name = $1, updated_at = CURRENT_TIMESTAMP WHERE group_name = $2",
    )
    .bind(to)
    .bind(from)
    .execute(&state.pg)
    .await;
    let affected = res.map(|r| r.rows_affected()).unwrap_or(0);
    Json(json!({ "success": true, "message": "Renamed group successfully", "affected": affected }))
}

pub(super) async fn delete_api_scheduler_group(
    State(state): State<AppState>,
    Path(group_name): Path<String>,
) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM app_groups WHERE module = 'API_SCHEDULER' AND name = $1")
        .bind(&group_name)
        .execute(&state.pg)
        .await;
    let res = sqlx::query(
        "UPDATE api_scheduler_configs SET group_name = 'General', updated_at = CURRENT_TIMESTAMP WHERE group_name = $1",
    )
    .bind(&group_name)
    .execute(&state.pg)
    .await;
    let affected = res.map(|r| r.rows_affected()).unwrap_or(0);
    Json(json!({ "success": true, "message": "Group deleted successfully and items moved to General", "affected": affected }))
}

pub(super) async fn delete_api_scheduler(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match sqlx::query("DELETE FROM api_scheduler_configs WHERE id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await
    {
        Ok(_) => Json(json!({ "success": true })).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

fn sign_ginee_hmac(method: &str, raw_path: &str, secret_key: &str) -> String {
    let msg = format!("{}${}$", method.to_ascii_uppercase(), raw_path);
    let mut mac = HmacSha256::new_from_slice(secret_key.as_bytes()).expect("HMAC");
    mac.update(msg.as_bytes());
    B64_STD.encode(mac.finalize().into_bytes())
}

fn substitute_template_params(s: &str, params: &HashMap<String, String>) -> String {
    let mut out = s.to_string();
    for (k, v) in params {
        out = out.replace(&format!("{{{{{k}}}}}"), v);
        out = out.replace(&format!("{{{k}}}"), v);
    }
    out
}

pub async fn execute_scheduler_http(
    state: &AppState,
    cfg: &ApiSchedulerDto,
    dynamic_params: Option<&HashMap<String, String>>,
) -> Result<(u16, i64, String, Value), String> {
    let started = Instant::now();
    let method_str = cfg.method.trim().to_ascii_uppercase();
    let mut url_str = cfg.url.trim().to_string();
    let mut headers_map: Map<String, Value> = cfg
        .headers
        .as_deref()
        .and_then(|s| serde_json::from_str::<Map<String, Value>>(s).ok())
        .unwrap_or_default();
    let mut query_map: Map<String, Value> = cfg
        .query_params
        .as_deref()
        .and_then(|s| serde_json::from_str::<Map<String, Value>>(s).ok())
        .unwrap_or_default();
    let mut body_str = cfg.body_content.clone().unwrap_or_default();

    if let Some(dp) = dynamic_params {
        url_str = substitute_template_params(&url_str, dp);
        body_str = substitute_template_params(&body_str, dp);
        for (qk, qv) in query_map.iter_mut() {
            if let Some(s) = qv.as_str() {
                let sub = substitute_template_params(s, dp);
                if sub == s {
                    if let Some(direct) = dp.iter().find(|(dk, _)| dk.eq_ignore_ascii_case(qk)).map(|(_, dv)| dv) {
                        *qv = Value::String(direct.clone());
                        continue;
                    }
                }
                *qv = Value::String(sub);
            }
        }
        if let Ok(Value::Object(mut bmap)) = serde_json::from_str::<Value>(&body_str) {
            let mut modified = false;
            for (dk, dv) in dp {
                let plural = format!("{dk}s");
                for (bk, bv) in bmap.iter_mut() {
                    if bk.eq_ignore_ascii_case(dk) && bv.is_string() {
                        *bv = Value::String(dv.clone());
                        modified = true;
                    } else if bk.eq_ignore_ascii_case(&plural) && bv.is_array() {
                        *bv = Value::Array(vec![Value::String(dv.clone())]);
                        modified = true;
                    }
                }
            }
            if modified {
                if let Ok(s) = serde_json::to_string(&Value::Object(bmap)) {
                    body_str = s;
                }
            }
        }
        for v in headers_map.values_mut() {
            if let Some(s) = v.as_str() {
                *v = Value::String(substitute_template_params(s, dp));
            }
        }
    }

    if let Ok(mut parsed_url) = reqwest::Url::parse(&url_str) {
        {
            let mut pairs = parsed_url.query_pairs_mut();
            for (k, v) in &query_map {
                let vs = match v {
                    Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                if !k.trim().is_empty() {
                    pairs.append_pair(k, &vs);
                }
            }
        }
        url_str = parsed_url.to_string();
    }

    let raw_path = reqwest::Url::parse(&url_str)
        .map(|u| u.path().to_string())
        .unwrap_or_else(|_| "/".into());

    let auth_type = cfg.auth_type.as_deref().unwrap_or("none").to_ascii_lowercase();
    let is_ginee = auth_type == "ginee"
        || url_str.contains("api.ginee.com")
        || headers_map.contains_key("X-Ginee-Secret-Key")
        || headers_map.contains_key("X-Advai-Secret-Key");

    let max_attempts = 4usize;
    let mut last_err = String::new();
    for attempt in 1..=max_attempts {
        let method = reqwest::Method::from_bytes(method_str.as_bytes()).unwrap_or(reqwest::Method::GET);
        let mut req = state.http.request(method, &url_str);
        if auth_type == "basic" {
            req = req.basic_auth(
                cfg.auth_username.as_deref().unwrap_or(""),
                cfg.auth_password.as_deref(),
            );
        } else if auth_type == "bearer" {
            if let Some(tok) = cfg.auth_token.as_deref().filter(|s| !s.is_empty()) {
                req = req.bearer_auth(tok);
            }
        }

        let mut ginee_access = cfg.auth_username.clone().unwrap_or_default();
        let mut ginee_secret = cfg.auth_password.clone().unwrap_or_default();
        for (k, v) in &headers_map {
            let val_s = v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string());
            if k.eq_ignore_ascii_case("X-Ginee-Access-Key") || k.eq_ignore_ascii_case("X-Advai-Access-Key") {
                if ginee_access.is_empty() {
                    ginee_access = val_s.clone();
                }
            } else if k.eq_ignore_ascii_case("X-Ginee-Secret-Key") || k.eq_ignore_ascii_case("X-Advai-Secret-Key") {
                if ginee_secret.is_empty() {
                    ginee_secret = val_s.clone();
                }
            } else {
                req = req.header(k.as_str(), val_s);
            }
        }
        if is_ginee && !ginee_access.is_empty() && !ginee_secret.is_empty() {
            let sig = sign_ginee_hmac(&method_str, &raw_path, &ginee_secret);
            let country = headers_map
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("X-Advai-Country"))
                .and_then(|(_, v)| v.as_str())
                .filter(|s| !s.trim().is_empty())
                .map(str::to_string)
                .or_else(|| std::env::var("GINEE_COUNTRY").ok().filter(|s| !s.trim().is_empty()))
                .unwrap_or_else(|| "ID".to_string());
            req = req
                .header("Authorization", format!("{ginee_access}:{sig}"))
                .header("X-Advai-Country", country);
        }

        if !body_str.trim().is_empty() && !matches!(method_str.as_str(), "GET" | "HEAD") {
            let bt = cfg.body_type.as_deref().unwrap_or("json").to_ascii_lowercase();
            if bt == "json" {
                req = req.header("Content-Type", "application/json");
            }
            req = req.body(body_str.clone());
        }

        match req.send().await {
            Ok(resp) => {
                let status = resp.status().as_u16();
                let mut hdr_obj = Map::new();
                for (k, v) in resp.headers() {
                    if let Ok(vs) = v.to_str() {
                        hdr_obj.insert(k.to_string(), Value::String(vs.to_string()));
                    }
                }
                let text = resp.text().await.unwrap_or_default();
                let lower_txt = text.to_ascii_lowercase();
                let busy = status == 429
                    || status == 502
                    || status == 503
                    || status == 504
                    || text.contains("SERVICE_BUSY")
                    || lower_txt.contains("request rate limitation");
                if busy && attempt < max_attempts {
                    let delay = (1500u64 * (1u64 << (attempt - 1))).min(8000);
                    tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                    continue;
                }
                return Ok((
                    status,
                    started.elapsed().as_millis() as i64,
                    text,
                    Value::Object(hdr_obj),
                ));
            }
            Err(e) => {
                last_err = format!("{e}");
                if attempt < max_attempts {
                    let delay = (1500u64 * (1u64 << (attempt - 1))).min(8000);
                    tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                    continue;
                }
            }
        }
    }
    Err(last_err)
}

pub(super) async fn test_api_scheduler(
    State(state): State<AppState>,
    Json(cfg): Json<ApiSchedulerDto>,
) -> impl IntoResponse {
    match execute_scheduler_http(&state, &cfg, None).await {
        Ok((status, duration_ms, body, headers)) => Json(json!({
            "statusCode": status,
            "durationMs": duration_ms,
            "body": body,
            "headers": headers,
        }))
        .into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response(),
    }
}

pub fn bundle_payload_as_rows(raw: &str) -> Vec<Value> {
    let trimmed = raw.trim();
    if let Ok(mut parsed) = serde_json::from_str::<Value>(trimmed) {
        if let Some(inner) = parsed.as_str() {
            if let Ok(unwrapped) = serde_json::from_str::<Value>(inner) {
                parsed = unwrapped;
            }
        }
        return match parsed {
            Value::Array(arr) => vec![Value::Array(arr)],
            other => vec![Value::Array(vec![other])],
        };
    }
    vec![json!([{ "raw": trimmed }])]
}

pub async fn ingest_rows_to_target(
    state: &AppState,
    conn_id: &str,
    target_table: &str,
    kode_data: &str,
    rows: &[Value],
) -> Result<usize, String> {
    let spec = db_drivers::load_conn_spec_by_id(&state.pg, conn_id).await?;
    let drv = db_drivers::normalized_driver(&spec.db_type);
    let cols = db_drivers::get_table_columns_detailed(&spec, &state.ssh, "", target_table).await?;
    let col_map: HashMap<String, String> = cols
        .iter()
        .map(|c| (c.name.to_ascii_lowercase(), c.data_type.to_ascii_lowercase()))
        .collect();
    for req in ["seq", "kode_data", "detail_data", "input_by", "input_dt"] {
        if !col_map.contains_key(req) {
            return Err(format!(
                "INVALID_SCHEMA: Target table '{target_table}' missing required column '{req}'"
            ));
        }
    }

    let clean_table = target_table.trim().trim_matches('`').trim_matches('"');
    let now_str = Utc::now()
        .with_timezone(&S3Service::jakarta_offset())
        .format("%Y-%m-%d %H:%M:%S")
        .to_string();

    if drv == "clickhouse" {
        let base_seq = Utc::now().timestamp_millis() * 1000;
        let detail_type = col_map.get("detail_data").map(String::as_str).unwrap_or("string");
        let is_json_col = detail_type.contains("json") || detail_type.contains("object");
        let mut ndjson = String::new();
        for (i, row) in rows.iter().enumerate() {
            let detail_val = if is_json_col {
                if row.is_object() {
                    row.clone()
                } else {
                    json!({ "value": row })
                }
            } else {
                Value::String(row.to_string())
            };
            let rec = json!({
                "seq": base_seq + i as i64,
                "kode_data": kode_data,
                "detail_data": detail_val,
                "input_by": "darkosync",
                "input_dt": now_str,
            });
            ndjson.push_str(&rec.to_string());
            ndjson.push('\n');
        }
        db_drivers::clickhouse_insert_json_each_row(&spec, &state.ssh, clean_table, &ndjson).await?;
        Ok(rows.len())
    } else if drv == "postgresql" {
        let pool = db_drivers::connect_pg(&spec, &state.ssh).await?;
        let (schema, tbl) = db_drivers::split_schema_table(&spec, "", clean_table);
        let q = format!(
            "INSERT INTO \"{}\".\"{}\" (kode_data, detail_data, input_by, input_dt) VALUES ($1, $2, 'darkosync', CURRENT_TIMESTAMP)",
            schema.replace('"', "\"\""),
            tbl.replace('"', "\"\"")
        );
        for row in rows {
            sqlx::query(&q)
                .bind(kode_data)
                .bind(row.to_string())
                .execute(&pool)
                .await
                .map_err(|e| format!("{e}"))?;
        }
        Ok(rows.len())
    } else {
        for row in rows {
            let mut params = HashMap::new();
            params.insert("kode_data".into(), Value::String(kode_data.to_string()));
            params.insert("detail_data".into(), Value::String(row.to_string()));
            let sql = format!(
                "INSERT INTO {clean_table} (kode_data, detail_data, input_by, input_dt) VALUES (:kode_data, :detail_data, 'darkosync', CURRENT_TIMESTAMP)"
            );
            db_drivers::execute_named_sql(&spec, &state.ssh, &sql, &params, true).await?;
        }
        Ok(rows.len())
    }
}

pub async fn execute_api_scheduler_and_save(
    state: &AppState,
    id: &str,
) -> Result<ApiSchedulerDto, String> {
    let row = sqlx::query("SELECT * FROM api_scheduler_configs WHERE id = $1")
        .bind(id)
        .fetch_optional(&state.pg)
        .await
        .map_err(|e| format!("{e}"))?
        .ok_or_else(|| "Scheduler not found".to_string())?;
    let cfg = row_to_api_scheduler(&row);

    let (status_label, msg) = match execute_scheduler_http(state, &cfg, None).await {
        Ok((code, ms, body, _)) if (200..300).contains(&code) => {
            if let (Some(cid), Some(tbl)) = (
                cfg.target_connection_id.as_deref().filter(|s| !s.trim().is_empty()),
                cfg.target_table.as_deref().filter(|s| !s.trim().is_empty()),
            ) {
                let rows = bundle_payload_as_rows(&body);
                let kd = cfg.kode_data.as_deref().unwrap_or("API_SCHEDULER");
                match ingest_rows_to_target(state, cid, tbl, kd, &rows).await {
                    Ok(cnt) => ("SUCCESS", format!("HTTP {code} ({ms}ms) -> {cnt} row(s) ingested")),
                    Err(e) => ("FAILED", format!("DB ingestion failed: {e}")),
                }
            } else {
                ("SUCCESS", format!("HTTP {code} ({ms}ms) OK"))
            }
        }
        Ok((code, ms, body, _)) => (
            "FAILED",
            format!("HTTP {code} ({ms}ms): {}", body.chars().take(300).collect::<String>()),
        ),
        Err(e) => ("FAILED", e),
    };

    if status_label == "FAILED" && !msg.contains("DB_OFFLINE") {
        if let Some(ch) = cfg.notification_channel_id.as_deref().filter(|s| !s.trim().is_empty()) {
            let esc = crate::features::core::notifications::escape_html;
            let now_wib = (chrono::Utc::now() + chrono::Duration::hours(7)).format("%Y-%m-%d %H:%M:%S").to_string();
            let grp_suffix = cfg.group_name.as_deref().filter(|g| !g.trim().is_empty())
                .map(|g| format!(" (Grup: {})", esc(g)))
                .unwrap_or_default();
            let tgt_line = cfg.target_table.as_deref().filter(|t| !t.trim().is_empty())
                .map(|t| format!("• <b>Target Table:</b> <code>{}</code>\n", esc(t)))
                .unwrap_or_default();
            let kode_line = cfg.kode_data.as_deref().filter(|k| !k.trim().is_empty())
                .map(|k| format!("• <b>Kode Data:</b> <code>{}</code>\n", esc(k)))
                .unwrap_or_default();
            let err_short: String = msg.chars().take(800).collect();
            let html = format!(
                "🚨 <b>[API Scheduler Alert] Jadwal Eksekusi Gagal</b>\n\n• <b>Job Name:</b> {}{}\n• <b>Target API:</b> [<code>{}</code>] {}\n{}{}• <b>Waktu:</b> {} WIB\n• <b>Status / Error:</b>\n<pre>{}</pre>\n\n<i>Mohon periksa status target service atau koneksi database Anda.</i>",
                esc(&cfg.name),
                grp_suffix,
                esc(&cfg.method),
                esc(&cfg.url),
                tgt_line,
                kode_line,
                now_wib,
                esc(&err_short)
            );
            let md = crate::features::core::notifications::html_to_discord_md(&html);
            let _ = send_notification_to_channels(&state.pg, &state.http, ch, &html, &md).await;
        }
    }

    let updated = sqlx::query(
        r#"
        UPDATE api_scheduler_configs
        SET last_run_at = CURRENT_TIMESTAMP, last_run_status = $2, last_run_message = $3, updated_at = CURRENT_TIMESTAMP
        WHERE id = $1
        RETURNING *
        "#,
    )
    .bind(id)
    .bind(status_label)
    .bind(&msg)
    .fetch_one(&state.pg)
    .await
    .map_err(|e| format!("{e}"))?;

    Ok(row_to_api_scheduler(&updated))
}

pub async fn push_trigger_retry_zset(
    state: &AppState,
    scheduler_id: &str,
    dynamic_params: &HashMap<String, String>,
    raw_payload: &str,
    round: i32,
    err: &str,
) {
    let Ok(mut con) = state.redis.get_multiplexed_async_connection().await else {
        return;
    };
    let now_ms = Utc::now().timestamp_millis();
    let retry_at = now_ms + 60_000;
    let task = json!({
        "id": Uuid::new_v4().to_string(),
        "schedulerId": scheduler_id,
        "dynamicParams": dynamic_params,
        "rawPayload": raw_payload,
        "round": round,
        "maxRounds": 3,
        "scheduledAt": Utc::now().to_rfc3339(),
        "retryAt": retry_at,
        "lastError": err,
    });
    if round > 3 {
        let dlq_task = json!({
            "id": task["id"],
            "schedulerId": scheduler_id,
            "dynamicParams": dynamic_params,
            "rawPayload": raw_payload,
            "round": round,
            "failedPermanentlyAt": Utc::now().to_rfc3339(),
            "finalError": err,
        });
        let _: Result<(), _> = redis::cmd("LPUSH")
            .arg(TRIGGER_DLQ_KEY)
            .arg(dlq_task.to_string())
            .query_async(&mut con)
            .await;
    } else {
        let _: Result<(), _> = redis::cmd("ZADD")
            .arg(TRIGGER_RETRY_ZSET_KEY)
            .arg(retry_at)
            .arg(task.to_string())
            .query_async(&mut con)
            .await;
    }
}

pub async fn execute_trigger_with_params(
    state: &AppState,
    scheduler_id: &str,
    dynamic_params: &HashMap<String, String>,
    raw_payload: &str,
    round: i32,
) -> Result<bool, String> {
    let Some(row) = sqlx::query("SELECT * FROM api_scheduler_configs WHERE id = $1")
        .bind(scheduler_id)
        .fetch_optional(&state.pg)
        .await
        .map_err(|e| format!("{e}"))?
    else {
        return Err(format!("Scheduler {scheduler_id} not found"));
    };
    let cfg = row_to_api_scheduler(&row);
    match execute_scheduler_http(state, &cfg, Some(dynamic_params)).await {
        Ok((code, ms, body, _)) if (200..300).contains(&code) => {
            if let (Some(cid), Some(tbl)) = (
                cfg.target_connection_id.as_deref().filter(|s| !s.trim().is_empty()),
                cfg.target_table.as_deref().filter(|s| !s.trim().is_empty()),
            ) {
                let rows = bundle_payload_as_rows(&body);
                let kd = cfg.kode_data.as_deref().unwrap_or("WEBHOOK_TRIGGER");
                ingest_rows_to_target(state, cid, tbl, kd, &rows).await?;
            }
            let _ = sqlx::query(
                "UPDATE api_scheduler_configs SET last_run_at = CURRENT_TIMESTAMP, last_run_status = $2, last_run_message = $3 WHERE id = $1",
            )
            .bind(scheduler_id)
            .bind(if round > 0 { "SUCCESS_RECOVERED_DLQ" } else { "SUCCESS" })
            .bind(format!("Trigger HTTP {code} ({ms}ms)"))
            .execute(&state.pg)
            .await;
            Ok(true)
        }
        Ok((code, _, body, _)) => {
            let err = format!("HTTP {code}: {}", body.chars().take(200).collect::<String>());
            let lower_b = body.to_ascii_lowercase();
            let retryable = code == 429
                || code == 502
                || code == 503
                || code == 504
                || body.contains("SERVICE_BUSY")
                || lower_b.contains("request rate limitation");
            if round == 0 && retryable {
                push_trigger_retry_zset(state, scheduler_id, dynamic_params, raw_payload, 1, &err).await;
            }
            Ok(false)
        }
        Err(e) => {
            if round == 0 {
                push_trigger_retry_zset(state, scheduler_id, dynamic_params, raw_payload, 1, &e).await;
            }
            Err(e)
        }
    }
}

pub async fn execute_dlq_replay(state: &AppState, task: &Value) -> Result<bool, String> {
    let sid = task["schedulerId"].as_str().ok_or("Missing schedulerId")?;
    let mut dp = HashMap::new();
    if let Some(obj) = task["dynamicParams"].as_object() {
        for (k, v) in obj {
            dp.insert(k.clone(), db_drivers::json_scalar_to_string(v));
        }
    }
    let raw = task["rawPayload"].as_str().unwrap_or("");
    let round = task["round"].as_i64().unwrap_or(1) as i32;
    execute_trigger_with_params(state, sid, &dp, raw, round).await
}

pub(super) async fn run_api_scheduler_now(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match execute_api_scheduler_and_save(&state, &id).await {
        Ok(dto) => Json(dto).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response(),
    }
}

