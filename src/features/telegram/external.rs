use axum::{extract::{Path, Query, State}, http::{HeaderMap, StatusCode}, response::IntoResponse, Json};
use chrono::NaiveDateTime;
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::{PgPool, Row};
use std::collections::HashSet;
use uuid::Uuid;
use super::sender::*;
use crate::features::AppState;
use crate::infra::db_drivers;


#[derive(Deserialize)]
pub(super) struct TokenQuery {
    token: Option<String>,
}

async fn authenticate_external_token(pg: &PgPool, headers: &HeaderMap, q_tok: Option<&str>) -> bool {
    let mut provided = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer ").or_else(|| s.strip_prefix("bearer ")))
        .map(str::trim)
        .unwrap_or("")
        .to_string();
    if provided.is_empty() {
        provided = headers
            .get("x-api-key")
            .and_then(|v| v.to_str().ok())
            .map(str::trim)
            .unwrap_or("")
            .to_string();
    }
    if provided.is_empty() {
        provided = q_tok.map(str::trim).unwrap_or("").to_string();
    }
    if provided.is_empty() {
        return false;
    }
    if let Ok(Some(r)) = sqlx::query("SELECT id FROM telegram_api_tokens WHERE token = $1 AND is_active = TRUE")
        .bind(&provided)
        .fetch_optional(pg)
        .await
    {
        let tid: String = r.try_get("id").unwrap_or_default();
        let _ = sqlx::query("UPDATE telegram_api_tokens SET last_used_at = CURRENT_TIMESTAMP WHERE id = $1")
            .bind(&tid)
            .execute(pg)
            .await;
        true
    } else {
        false
    }
}

fn unauth_external() -> axum::response::Response {
    (
        StatusCode::UNAUTHORIZED,
        Json(json!({ "success": false, "error": "Unauthorized", "message": "Invalid or missing Telegram External API token" })),
    )
        .into_response()
}

pub(super) async fn list_api_tokens(State(state): State<AppState>) -> impl IntoResponse {
    let rows = sqlx::query("SELECT * FROM telegram_api_tokens ORDER BY created_at DESC")
        .fetch_all(&state.pg)
        .await
        .unwrap_or_default();
    let list: Vec<Value> = rows
        .iter()
        .map(|r| {
            json!({
                "id": r.try_get::<String, _>("id").unwrap_or_default(),
                "name": r.try_get::<String, _>("name").unwrap_or_default(),
                "token": r.try_get::<String, _>("token").unwrap_or_default(),
                "active": r.try_get::<bool, _>("is_active").unwrap_or(true),
                "createdAt": r.try_get::<Option<NaiveDateTime>, _>("created_at").ok().flatten(),
                "updatedAt": r.try_get::<Option<NaiveDateTime>, _>("updated_at").ok().flatten(),
                "lastUsedAt": r.try_get::<Option<NaiveDateTime>, _>("last_used_at").ok().flatten(),
            })
        })
        .collect();
    Json(list)
}

pub(super) async fn generate_api_token(State(state): State<AppState>, body: Option<Json<Value>>) -> impl IntoResponse {
    let name = body
        .and_then(|b| b.0["name"].as_str().map(str::to_string))
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "API Token".into());
    let id = Uuid::new_v4().to_string();
    let tok = format!("dks_live_{}", Uuid::new_v4().to_string().replace('-', ""));
    match sqlx::query(
        "INSERT INTO telegram_api_tokens (id, name, token, is_active) VALUES ($1,$2,$3,TRUE) RETURNING *",
    )
    .bind(&id)
    .bind(&name)
    .bind(&tok)
    .fetch_one(&state.pg)
    .await
    {
        Ok(r) => Json(json!({
            "id": r.try_get::<String, _>("id").unwrap_or_default(),
            "name": r.try_get::<String, _>("name").unwrap_or_default(),
            "token": r.try_get::<String, _>("token").unwrap_or_default(),
            "active": r.try_get::<bool, _>("is_active").unwrap_or(true),
            "createdAt": r.try_get::<Option<NaiveDateTime>, _>("created_at").ok().flatten(),
        })).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn toggle_api_token(State(state): State<AppState>, Path(id): Path<String>, Json(body): Json<Value>) -> impl IntoResponse {
    let active = body["active"].as_bool().unwrap_or(true);
    let _ = sqlx::query("UPDATE telegram_api_tokens SET is_active=$2, updated_at=CURRENT_TIMESTAMP WHERE id=$1")
        .bind(&id)
        .bind(active)
        .execute(&state.pg)
        .await;
    Json(json!({ "success": true, "active": active }))
}

pub(super) async fn delete_api_token(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM telegram_api_tokens WHERE id = $1").bind(&id).execute(&state.pg).await;
    Json(json!({ "success": true }))
}

async fn execute_external_send_core(state: &AppState, body: &Value) -> impl IntoResponse {
    let db_ref = body["database"].as_str().or(body["connection_id"].as_str()).or(body["connection"].as_str()).unwrap_or("").trim();
    let bot_ref = body["bot"].as_str().or(body["bot_id"].as_str()).unwrap_or("").trim();
    let mut sql = body["query"].as_str().or(body["sql"].as_str()).unwrap_or("").trim().to_string();
    if sql.is_empty() {
        if let Some(vw) = body["view"].as_str().filter(|s| !s.trim().is_empty()) {
            let sc = body["schema"].as_str().unwrap_or("").trim();
            sql = if sc.is_empty() { format!("SELECT * FROM {vw}") } else { format!("SELECT * FROM {sc}.{vw}") };
        }
    }
    let upper = sql.trim_start().to_ascii_uppercase();
    if !(upper.starts_with("SELECT") || upper.starts_with("WITH")) {
        return (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": "Only SELECT/WITH queries are allowed" }))).into_response();
    }
    let blocked_re = regex::Regex::new(r"(?i)\b(DROP|DELETE|UPDATE|INSERT|ALTER|TRUNCATE|GRANT|REVOKE|CREATE)\b").unwrap();
    if blocked_re.is_match(&sql) {
        return (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": "Modification SQL keywords are not allowed" }))).into_response();
    }
    if let Some(pobj) = body["params"].as_object() {
        for (pk, pv) in pobj {
            let clean_pk: String = pk.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '_').collect();
            if clean_pk.is_empty() {
                continue;
            }
            let lit = db_drivers::value_to_sql_literal(pv);
            let pat = format!(r":({})\b", regex::escape(&clean_pk));
            if let Ok(re) = regex::Regex::new(&pat) {
                sql = re.replace_all(&sql, lit.as_str()).into_owned();
            }
        }
    }
    if let Some(fobj) = body["filters"].as_object() {
        let mut conds = Vec::new();
        for (k, v) in fobj {
            let clean_k: String = k.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '.').collect();
            if clean_k.is_empty() { continue; }
            if v.is_null() {
                conds.push(format!("{clean_k} IS NULL"));
            } else {
                conds.push(format!("{clean_k} = {}", db_drivers::value_to_sql_literal(v)));
            }
        }
        if !conds.is_empty() {
            let trimmed = sql.trim_end_matches(';').trim();
            sql = format!("SELECT * FROM ({trimmed}) _ext_f WHERE {}", conds.join(" AND "));
        }
    }
    let cid = if let Ok(Some(r)) = sqlx::query(
        "SELECT id FROM connections WHERE id=$1 OR LOWER(name)=LOWER($1) OR LOWER(database_name)=LOWER($1) OR LOWER(name) LIKE '%' || LOWER($1) || '%' LIMIT 1",
    )
    .bind(db_ref)
    .fetch_optional(&state.pg)
    .await
    {
        r.try_get::<String, _>("id").unwrap_or_else(|_| db_ref.to_string())
    } else {
        db_ref.to_string()
    };
    let resolved_bot = if !bot_ref.is_empty() {
        if let Ok(Some(r)) = sqlx::query(
            "SELECT id FROM telegram_bot_configs WHERE id=$1 OR LOWER(name)=LOWER($1) OR LOWER(COALESCE(bot_username,''))=LOWER($1) OR LOWER(name) LIKE '%' || LOWER($1) || '%' LIMIT 1",
        )
        .bind(bot_ref)
        .fetch_optional(&state.pg)
        .await
        {
            r.try_get::<String, _>("id").unwrap_or_else(|_| bot_ref.to_string())
        } else {
            bot_ref.to_string()
        }
    } else {
        let all_ids: Vec<String> = sqlx::query_scalar::<_, String>("SELECT id FROM telegram_bot_configs")
            .fetch_all(&state.pg)
            .await
            .unwrap_or_default();
        if all_ids.len() == 1 {
            all_ids[0].clone()
        } else {
            String::new()
        }
    };

    let mut masters = Vec::new();
    let mut mode = "DYNAMIC_COLUMN".to_string();
    if let Some(arr) = body["recipients"].as_array() {
        if !arr.is_empty() {
            mode = "MASTER".into();
            for v in arr {
                if let Some(s) = v.as_str() {
                    masters.push(s.to_string());
                }
            }
        }
    }

    let default_tpl = body["message_column"]
        .as_str()
        .filter(|s| !s.trim().is_empty())
        .map(|col| format!("{{{{{col}}}}}"))
        .unwrap_or_else(|| "{{pesan}}".to_string());
    let req = SendExecutionRequest {
        bot_id: resolved_bot,
        connection_id: cid,
        sql_query: sql,
        template_message: body["template"].as_str().filter(|s| !s.trim().is_empty()).map(str::to_string).unwrap_or(default_tpl),
        recipient_mode: mode,
        master_recipient_ids: masters,
        phone_column_name: body["recipient_column"].as_str().or(body["phone_column"].as_str()).unwrap_or("user_hp").to_string(),
        max_rows: body["max_rows"].as_u64().unwrap_or(50).min(1000) as usize,
        schedule_id: None,
        schedule_name: Some("External API".into()),
        trigger_type: "EXTERNAL_API".into(),
    };
    let rc = if state.config.scheduling_enabled { Some(&state.redis) } else { None };
    match execute_send_job(&state.pg, &state.http, &state.ssh, &state.tg_rate_limiter, rc, req).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": e }))).into_response(),
    }
}

pub(super) async fn external_test_send(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    execute_external_send_core(&state, &body).await
}

pub(super) async fn external_send(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(tq): Query<TokenQuery>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    if !authenticate_external_token(&state.pg, &headers, tq.token.as_deref()).await {
        return unauth_external();
    }
    execute_external_send_core(&state, &body).await.into_response()
}

pub(super) async fn external_trigger_watcher(
    State(state): State<AppState>,
    Path(watcher_id): Path<String>,
    headers: HeaderMap,
    Query(tq): Query<TokenQuery>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    if !authenticate_external_token(&state.pg, &headers, tq.token.as_deref()).await {
        return unauth_external();
    }
    let Ok(Some(row)) = sqlx::query("SELECT * FROM telegram_watchers WHERE id = $1").bind(&watcher_id).fetch_optional(&state.pg).await else {
        return (StatusCode::NOT_FOUND, Json(json!({ "success": false, "error": "Watcher not found" }))).into_response();
    };
    let w = super::watchers::row_to_watcher(&row);
    if !w.active {
        return Json(json!({ "success": false, "error": "Watcher is inactive" })).into_response();
    }
    let Ok(Some(bot_row)) = sqlx::query("SELECT name, bot_token FROM telegram_bot_configs WHERE id = $1").bind(&w.bot_id).fetch_optional(&state.pg).await else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": "Bot not found" }))).into_response();
    };
    let bot_name: String = bot_row.try_get("name").unwrap_or_default();
    let bot_token: String = bot_row.try_get("bot_token").unwrap_or_default();
    let rows_arr: Vec<Value> = if let Some(a) = body.as_array() {
        a.clone()
    } else if let Some(a) = body["rows"].as_array() {
        a.clone()
    } else if body["data"].is_object() {
        vec![body["data"].clone()]
    } else {
        vec![body.clone()]
    };
    let masters: Vec<String> = w
        .master_recipient_ids
        .as_deref()
        .unwrap_or("")
        .split(|c: char| c == ',' || c == ';' || c == '\n')
        .map(str::trim)
        .filter(|x| !x.is_empty())
        .map(str::to_string)
        .collect();
    let exec_id = format!("tgw-{}", &Uuid::new_v4().to_string()[..8]);
    let sched_label = format!("[Watcher] {}", w.name);
    let pcol = w.phone_column_name.as_deref().unwrap_or("user_hp");
    let enrich_spec = if let (Some(cid), Some(_)) = (
        w.connection_id.as_deref().filter(|s| !s.trim().is_empty()),
        w.sql_query.as_deref().filter(|s| !s.trim().is_empty()),
    ) {
        db_drivers::load_conn_spec_by_id(&state.pg, cid).await.ok()
    } else {
        None
    };
    let mut sent = 0i32;
    let mut failed = 0i32;
    let mut total_rows = 0usize;
    for item in rows_arr.iter() {
        let Some(raw_obj) = item.as_object() else { continue };
        let final_rows = if let (Some(spec), Some(esql)) = (
            enrich_spec.as_ref(),
            w.sql_query.as_deref().filter(|s| !s.trim().is_empty()),
        ) {
            let p: std::collections::HashMap<String, Value> = raw_obj.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
            match db_drivers::execute_named_sql(spec, &state.ssh, esql, &p, false).await {
                Ok(r) => r.rows,
                Err(_) => Vec::new(),
            }
        } else {
            vec![raw_obj.clone()]
        };
        for (idx, obj) in final_rows.iter().enumerate() {
            total_rows += 1;
            let msg = render_telegram_template(&w.template_message, obj);
            let targets = resolve_recipient_targets(&state.pg, &w.bot_id, &w.recipient_mode, &masters, obj, pcol, idx).await;
            for t in targets {
                let Some(cid) = t.chat_id else {
                    let err_msg = t.error.unwrap_or_else(|| "Belum klik START pada bot Telegram ini".into());
                    failed += 1;
                    insert_telegram_log(&state.pg, &exec_id, Some(&w.id), Some(&sched_label), &w.bot_id, &bot_name, &w.watcher_type, 1, 0, 1, "GAGAL", &err_msg, &t.name, &t.phone, &msg).await;
                    continue;
                };
                let task = json!({
                    "id": Uuid::new_v4().to_string(),
                    "executionId": exec_id,
                    "botToken": bot_token,
                    "chatId": cid,
                    "message": msg,
                    "scheduleId": w.id,
                    "scheduleName": sched_label,
                    "botId": w.bot_id,
                    "botName": bot_name,
                    "triggerType": w.watcher_type,
                    "recipientName": t.name,
                    "recipientPhone": t.phone,
                    "round": 0,
                });
                if state.config.scheduling_enabled && enqueue_telegram_task(&state.redis, &task).await {
                    sent += 1;
                } else {
                    match send_telegram_message_with_outcome(&state.http, &state.tg_rate_limiter, &bot_token, &cid, &msg, 3).await {
                        SendOutcome::Success => {
                            sent += 1;
                            let det = format!("Terkirim ke Telegram (chat_id: {cid})");
                            insert_telegram_log(&state.pg, &exec_id, Some(&w.id), Some(&sched_label), &w.bot_id, &bot_name, &w.watcher_type, 1, 1, 0, "BERHASIL", &det, &t.name, &t.phone, &msg).await;
                        }
                        SendOutcome::RetryableFailure(e) | SendOutcome::PermanentFailure(e) => {
                            failed += 1;
                            insert_telegram_log(&state.pg, &exec_id, Some(&w.id), Some(&sched_label), &w.bot_id, &bot_name, &w.watcher_type, 1, 0, 1, "GAGAL", &e, &t.name, &t.phone, &msg).await;
                        }
                    }
                }
            }
        }
    }
    let st_label = if sent > 0 && failed == 0 {
        "SUCCESS"
    } else if sent > 0 {
        "PARTIAL"
    } else if failed > 0 {
        "FAILED"
    } else {
        "SUCCESS"
    };
    let _ = sqlx::query(
        "UPDATE telegram_watchers SET total_sent_count=COALESCE(total_sent_count,0)+$2, last_triggered_at=CURRENT_TIMESTAMP, last_status=$3, last_message=$4 WHERE id=$1",
    )
    .bind(&w.id)
    .bind(sent as i64)
    .bind(st_label)
    .bind(format!("Webhook processed {total_rows} row(s), sent {sent}, failed {failed}"))
    .execute(&state.pg)
    .await;
    Json(json!({ "success": failed == 0, "rowsProcessed": total_rows, "messagesSent": sent, "messagesFailed": failed })).into_response()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ExtFilterQuery {
    token: Option<String>,
    active_only: Option<bool>,
    group_name: Option<String>,
    bot_id: Option<String>,
}

pub(super) async fn ext_list_watchers(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<ExtFilterQuery>) -> impl IntoResponse {
    if !authenticate_external_token(&state.pg, &headers, q.token.as_deref()).await {
        return unauth_external();
    }
    let rows = sqlx::query("SELECT * FROM telegram_watchers ORDER BY created_at DESC").fetch_all(&state.pg).await.unwrap_or_default();
    let list: Vec<super::watchers::TelegramWatcherDto> = rows.iter().map(super::watchers::row_to_watcher).filter(|w| {
        if q.active_only == Some(true) && !w.active { return false; }
        if let Some(g) = q.group_name.as_deref().filter(|s| !s.is_empty()) {
            if !w.group_name.as_deref().unwrap_or("").eq_ignore_ascii_case(g) { return false; }
        }
        true
    }).collect();
    Json(list).into_response()
}

pub(super) async fn ext_create_watcher(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<TokenQuery>, Json(body): Json<super::watchers::TelegramWatcherDto>) -> impl IntoResponse {
    if !authenticate_external_token(&state.pg, &headers, q.token.as_deref()).await {
        return unauth_external();
    }
    super::watchers::create_watcher(State(state), Json(body)).await.into_response()
}

pub(super) async fn ext_update_watcher(State(state): State<AppState>, Path(id): Path<String>, headers: HeaderMap, Query(q): Query<TokenQuery>, Json(body): Json<super::watchers::TelegramWatcherDto>) -> impl IntoResponse {
    if !authenticate_external_token(&state.pg, &headers, q.token.as_deref()).await {
        return unauth_external();
    }
    super::watchers::update_watcher(State(state), Path(id), Json(body)).await.into_response()
}

pub(super) async fn ext_toggle_watcher(State(state): State<AppState>, Path(id): Path<String>, headers: HeaderMap, Query(q): Query<TokenQuery>) -> impl IntoResponse {
    if !authenticate_external_token(&state.pg, &headers, q.token.as_deref()).await {
        return unauth_external();
    }
    super::watchers::toggle_watcher(State(state), Path(id)).await.into_response()
}

pub(super) async fn ext_delete_watcher(State(state): State<AppState>, Path(id): Path<String>, headers: HeaderMap, Query(q): Query<TokenQuery>) -> impl IntoResponse {
    if !authenticate_external_token(&state.pg, &headers, q.token.as_deref()).await {
        return unauth_external();
    }
    super::watchers::delete_watcher(State(state), Path(id)).await.into_response()
}

pub(super) async fn ext_overview(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<TokenQuery>) -> impl IntoResponse {
    if !authenticate_external_token(&state.pg, &headers, q.token.as_deref()).await {
        return unauth_external();
    }
    let bots = sqlx::query("SELECT * FROM telegram_bot_configs WHERE is_polling_active = TRUE").fetch_all(&state.pg).await.unwrap_or_default();
    let watchers = sqlx::query("SELECT * FROM telegram_watchers WHERE is_active = TRUE").fetch_all(&state.pg).await.unwrap_or_default();
    let scheds = sqlx::query("SELECT * FROM telegram_schedules WHERE is_active = TRUE").fetch_all(&state.pg).await.unwrap_or_default();
    let contacts_cnt: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM telegram_contacts WHERE is_active = TRUE").fetch_one(&state.pg).await.unwrap_or(0);

    let active_bots: Vec<Value> = bots.iter().map(|b| json!({
        "id": b.try_get::<String, _>("id").unwrap_or_default(),
        "name": b.try_get::<String, _>("name").unwrap_or_default(),
        "botUsername": b.try_get::<Option<String>, _>("bot_username").ok().flatten(),
        "isPollingActive": b.try_get::<bool, _>("is_polling_active").unwrap_or(true),
    })).collect();
    let w_dtos: Vec<super::watchers::TelegramWatcherDto> = watchers.iter().map(super::watchers::row_to_watcher).collect();
    let s_dtos: Vec<super::schedules::TelegramScheduleDto> = scheds.iter().map(super::schedules::row_to_schedule).collect();
    let mut groups = HashSet::new();
    for w in &w_dtos { if let Some(g) = &w.group_name { groups.insert(g.clone()); } }
    for s in &s_dtos { if let Some(g) = &s.group_name { groups.insert(g.clone()); } }

    Json(json!({
        "success": true,
        "activeBotsCount": active_bots.len(),
        "activeWatchersCount": w_dtos.len(),
        "activeSchedulesCount": s_dtos.len(),
        "activeContactsCount": contacts_cnt,
        "groups": groups.into_iter().collect::<Vec<_>>(),
        "activeBots": active_bots,
        "activeWatchers": w_dtos,
        "activeSchedules": s_dtos,
    })).into_response()
}

pub(super) async fn ext_contacts(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<ExtFilterQuery>) -> impl IntoResponse {
    if !authenticate_external_token(&state.pg, &headers, q.token.as_deref()).await {
        return unauth_external();
    }
    let rows = sqlx::query("SELECT * FROM telegram_contacts ORDER BY registered_at DESC").fetch_all(&state.pg).await.unwrap_or_default();
    let contacts: Vec<Value> = rows.iter().filter(|r| {
        if let Some(bid) = q.bot_id.as_deref().filter(|s| !s.is_empty()) {
            if r.try_get::<String, _>("bot_id").unwrap_or_default() != bid { return false; }
        }
        if q.active_only == Some(true) && !r.try_get::<bool, _>("is_active").unwrap_or(true) { return false; }
        true
    }).map(super::bots_contacts::row_to_contact).collect();
    Json(json!({ "success": true, "total": contacts.len(), "contacts": contacts })).into_response()
}

pub(super) async fn ext_connections(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<TokenQuery>) -> impl IntoResponse {
    if !authenticate_external_token(&state.pg, &headers, q.token.as_deref()).await {
        return unauth_external();
    }
    let rows = sqlx::query("SELECT id, name, type AS db_type, host, port, database_name FROM connections ORDER BY name ASC").fetch_all(&state.pg).await.unwrap_or_default();
    let list: Vec<Value> = rows.iter().map(|r| json!({
        "id": r.try_get::<String, _>("id").unwrap_or_default(),
        "name": r.try_get::<String, _>("name").unwrap_or_default(),
        "type": r.try_get::<String, _>("db_type").unwrap_or_default(),
        "host": r.try_get::<String, _>("host").unwrap_or_default(),
        "port": r.try_get::<i32, _>("port").unwrap_or(0),
        "database": r.try_get::<String, _>("database_name").unwrap_or_default(),
    })).collect();
    Json(json!({ "success": true, "total": list.len(), "connections": list })).into_response()
}

pub(super) async fn ext_bots(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<ExtFilterQuery>) -> impl IntoResponse {
    if !authenticate_external_token(&state.pg, &headers, q.token.as_deref()).await {
        return unauth_external();
    }
    let rows = sqlx::query("SELECT * FROM telegram_bot_configs ORDER BY created_at ASC").fetch_all(&state.pg).await.unwrap_or_default();
    let bots: Vec<Value> = rows.iter().filter(|b| {
        !(q.active_only == Some(true) && !b.try_get::<bool, _>("is_polling_active").unwrap_or(true))
    }).map(|b| json!({
        "id": b.try_get::<String, _>("id").unwrap_or_default(),
        "name": b.try_get::<String, _>("name").unwrap_or_default(),
        "botUsername": b.try_get::<Option<String>, _>("bot_username").ok().flatten(),
        "isPollingActive": b.try_get::<bool, _>("is_polling_active").unwrap_or(true),
    })).collect();
    Json(json!({ "success": true, "total": bots.len(), "bots": bots })).into_response()
}

pub(super) async fn ext_list_schedules(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<ExtFilterQuery>) -> impl IntoResponse {
    if !authenticate_external_token(&state.pg, &headers, q.token.as_deref()).await {
        return unauth_external();
    }
    let rows = sqlx::query("SELECT * FROM telegram_schedules ORDER BY created_at DESC").fetch_all(&state.pg).await.unwrap_or_default();
    let scheds: Vec<super::schedules::TelegramScheduleDto> = rows.iter().map(super::schedules::row_to_schedule).filter(|s| !(q.active_only == Some(true) && !s.active)).collect();
    Json(json!({ "success": true, "total": scheds.len(), "schedules": scheds })).into_response()
}

pub(super) async fn ext_create_schedule(State(state): State<AppState>, headers: HeaderMap, Query(q): Query<TokenQuery>, Json(body): Json<Value>) -> impl IntoResponse {
    if !authenticate_external_token(&state.pg, &headers, q.token.as_deref()).await {
        return unauth_external();
    }
    let name = body["name"].as_str().unwrap_or("").trim();
    let cron = body["cronExpression"].as_str().or(body["cron"].as_str()).unwrap_or("").trim();
    let bot_ref = body["botId"].as_str().or(body["bot"].as_str()).unwrap_or("").trim();
    let db_ref = body["connectionId"].as_str().or(body["database"].as_str()).unwrap_or("").trim();
    let sql = body["sqlQuery"].as_str().or(body["query"].as_str()).unwrap_or("");
    let view = body["viewName"].as_str().or(body["view"].as_str());
    if name.is_empty() || cron.is_empty() || bot_ref.is_empty() || db_ref.is_empty() || (sql.trim().is_empty() && view.unwrap_or("").trim().is_empty()) {
        return (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": "Required fields missing" }))).into_response();
    }
    let bot_id = sqlx::query_scalar::<_, String>("SELECT id FROM telegram_bot_configs WHERE id=$1 OR LOWER(name)=LOWER($1) LIMIT 1")
        .bind(bot_ref)
        .fetch_optional(&state.pg)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| bot_ref.to_string());
    let cid = sqlx::query_scalar::<_, String>("SELECT id FROM connections WHERE id=$1 OR LOWER(name)=LOWER($1) LIMIT 1")
        .bind(db_ref)
        .fetch_optional(&state.pg)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| db_ref.to_string());
    let id = Uuid::new_v4().to_string();
    match sqlx::query(
        r#"
        INSERT INTO telegram_schedules (id, name, bot_id, connection_id, sql_query, template_message, recipient_mode, phone_column_name, view_name, cron_expression, max_rows, is_active)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) RETURNING *
        "#,
    )
    .bind(&id)
    .bind(name)
    .bind(&bot_id)
    .bind(&cid)
    .bind(sql)
    .bind(body["templateMessage"].as_str().or(body["template"].as_str()).unwrap_or("{{pesan}}"))
    .bind(body["recipientMode"].as_str().unwrap_or("DYNAMIC_COLUMN"))
    .bind(body["phoneColumnName"].as_str().or(body["recipient_column"].as_str()).unwrap_or("user_hp"))
    .bind(view)
    .bind(cron)
    .bind(body["maxRows"].as_i64().or(body["max_rows"].as_i64()).unwrap_or(100) as i32)
    .bind(body["active"].as_bool().unwrap_or(true))
    .fetch_one(&state.pg)
    .await
    {
        Ok(r) => Json(json!({ "success": true, "message": "Schedule created", "schedule": super::schedules::row_to_schedule(&r) })).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn ext_toggle_schedule(State(state): State<AppState>, Path(id): Path<String>, headers: HeaderMap, Query(q): Query<TokenQuery>, Json(body): Json<Value>) -> impl IntoResponse {
    if !authenticate_external_token(&state.pg, &headers, q.token.as_deref()).await {
        return unauth_external();
    }
    let active = body["active"].as_bool().unwrap_or(true);
    match sqlx::query("UPDATE telegram_schedules SET is_active=$2, updated_at=CURRENT_TIMESTAMP WHERE id=$1")
        .bind(&id)
        .bind(active)
        .execute(&state.pg)
        .await
    {
        Ok(res) if res.rows_affected() > 0 => Json(json!({ "success": true, "id": id, "active": active, "message": "Schedule toggled" })).into_response(),
        _ => (StatusCode::NOT_FOUND, Json(json!({ "success": false, "error": "Schedule not found" }))).into_response(),
    }
}

pub(super) async fn ext_run_schedule(State(state): State<AppState>, Path(id): Path<String>, headers: HeaderMap, Query(q): Query<TokenQuery>) -> impl IntoResponse {
    if !authenticate_external_token(&state.pg, &headers, q.token.as_deref()).await {
        return unauth_external();
    }
    match super::schedules::run_telegram_schedule_now(&state, &id).await {
        Ok(log) => Json(json!({ "success": true, "message": "Schedule executed on demand", "log": log })).into_response(),
        Err(e) if e.to_ascii_lowercase().contains("not found") => (StatusCode::NOT_FOUND, Json(json!({ "success": false, "error": e }))).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": e }))).into_response(),
    }
}

pub(super) async fn ext_delete_schedule(State(state): State<AppState>, Path(id): Path<String>, headers: HeaderMap, Query(q): Query<TokenQuery>) -> impl IntoResponse {
    if !authenticate_external_token(&state.pg, &headers, q.token.as_deref()).await {
        return unauth_external();
    }
    match sqlx::query("DELETE FROM telegram_schedules WHERE id = $1").bind(&id).execute(&state.pg).await {
        Ok(res) if res.rows_affected() > 0 => Json(json!({ "success": true, "message": "Schedule deleted" })).into_response(),
        _ => (StatusCode::NOT_FOUND, Json(json!({ "success": false, "error": "Schedule not found" }))).into_response(),
    }
}
