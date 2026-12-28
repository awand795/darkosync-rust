use axum::{extract::{Path, State}, http::StatusCode, response::IntoResponse, Json};
use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::Row;
use uuid::Uuid;
use super::sender::*;
use crate::features::AppState;
use crate::infra::db_drivers;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramWatcherDto {
    #[serde(default)]
    pub id: String,
    pub name: String,
    pub bot_id: String,
    pub connection_id: Option<String>,
    #[serde(default = "default_wm_type")]
    pub watcher_type: String,
    pub sql_query: Option<String>,
    #[serde(default = "default_wm_col")]
    pub watermark_column: Option<String>,
    pub last_watermark: Option<String>,
    #[serde(default = "default_poll_sec")]
    pub poll_interval_seconds: i32,
    pub flag_update_sql: Option<String>,
    pub pg_channel_name: Option<String>,
    #[serde(default)]
    pub template_message: String,
    #[serde(default = "super::schedules::default_master")]
    pub recipient_mode: String,
    pub master_recipient_ids: Option<String>,
    pub phone_column_name: Option<String>,
    #[serde(default = "super::bots_contacts::default_true", alias = "isActive")]
    pub active: bool,
    #[serde(default = "super::schedules::default_group")]
    pub group_name: Option<String>,
    #[serde(default)]
    pub total_sent_count: i64,
    pub last_triggered_at: Option<NaiveDateTime>,
    pub last_status: Option<String>,
    pub last_message: Option<String>,
    pub created_at: Option<NaiveDateTime>,
    pub updated_at: Option<NaiveDateTime>,
}

pub fn default_wm_type() -> String { "POLLING_WATERMARK".into() }
pub fn default_wm_col() -> Option<String> { Some("id".into()) }
pub fn default_poll_sec() -> i32 { 5 }
pub fn row_to_watcher(r: &sqlx::postgres::PgRow) -> TelegramWatcherDto {
    TelegramWatcherDto {
        id: r.try_get("id").unwrap_or_default(),
        name: r.try_get("name").unwrap_or_default(),
        bot_id: r.try_get("bot_id").unwrap_or_default(),
        connection_id: r.try_get("connection_id").ok().flatten(),
        watcher_type: r.try_get("watcher_type").unwrap_or_else(|_| "POLLING_WATERMARK".into()),
        sql_query: r.try_get("sql_query").ok().flatten(),
        watermark_column: r.try_get("watermark_column").ok().flatten(),
        last_watermark: r.try_get("last_watermark").ok().flatten(),
        poll_interval_seconds: r.try_get("poll_interval_seconds").unwrap_or(5),
        flag_update_sql: r.try_get("flag_update_sql").ok().flatten(),
        pg_channel_name: r.try_get("pg_channel_name").ok().flatten(),
        template_message: r.try_get("template_message").unwrap_or_default(),
        recipient_mode: r.try_get("recipient_mode").unwrap_or_else(|_| "MASTER".into()),
        master_recipient_ids: r.try_get("master_recipient_ids").ok().flatten(),
        phone_column_name: r.try_get("phone_column_name").ok().flatten(),
        active: r.try_get("is_active").unwrap_or(true),
        group_name: Some(r.try_get::<Option<String>, _>("group_name").ok().flatten().unwrap_or_else(|| "General".into())),
        total_sent_count: r.try_get("total_sent_count").unwrap_or(0),
        last_triggered_at: r.try_get("last_triggered_at").ok().flatten(),
        last_status: r.try_get("last_status").ok().flatten(),
        last_message: r.try_get("last_message").ok().flatten(),
        created_at: r.try_get("created_at").ok().flatten(),
        updated_at: r.try_get("updated_at").ok().flatten(),
    }
}

pub(super) async fn list_watchers(State(state): State<AppState>) -> impl IntoResponse {
    let rows = sqlx::query("SELECT * FROM telegram_watchers ORDER BY created_at DESC")
        .fetch_all(&state.pg)
        .await
        .unwrap_or_default();
    Json(rows.iter().map(row_to_watcher).collect::<Vec<_>>())
}

pub(super) async fn create_watcher(State(state): State<AppState>, Json(mut body): Json<TelegramWatcherDto>) -> impl IntoResponse {
    if body.id.trim().is_empty() {
        body.id = format!("tgw-{}", &Uuid::new_v4().to_string()[..8]);
    }
    let grp = body.group_name.as_deref().filter(|s| !s.trim().is_empty()).unwrap_or("General");
    match sqlx::query(
        r#"
        INSERT INTO telegram_watchers (
            id, name, bot_id, connection_id, watcher_type, sql_query, watermark_column,
            last_watermark, poll_interval_seconds, flag_update_sql, pg_channel_name,
            template_message, recipient_mode, master_recipient_ids, phone_column_name, is_active, group_name
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17) RETURNING *
        "#,
    )
    .bind(&body.id)
    .bind(&body.name)
    .bind(&body.bot_id)
    .bind(&body.connection_id)
    .bind(&body.watcher_type)
    .bind(&body.sql_query)
    .bind(body.watermark_column.as_deref().unwrap_or("id"))
    .bind(&body.last_watermark)
    .bind(body.poll_interval_seconds.max(2))
    .bind(&body.flag_update_sql)
    .bind(&body.pg_channel_name)
    .bind(&body.template_message)
    .bind(&body.recipient_mode)
    .bind(&body.master_recipient_ids)
    .bind(&body.phone_column_name)
    .bind(body.active)
    .bind(grp)
    .fetch_one(&state.pg)
    .await
    {
        Ok(r) => Json(row_to_watcher(&r)).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn update_watcher(State(state): State<AppState>, Path(id): Path<String>, Json(body): Json<TelegramWatcherDto>) -> impl IntoResponse {
    let grp = body.group_name.as_deref().filter(|s| !s.trim().is_empty()).unwrap_or("General");
    match sqlx::query(
        r#"
        UPDATE telegram_watchers SET
            name=$2, bot_id=$3, connection_id=$4, watcher_type=$5, sql_query=$6,
            watermark_column=$7, last_watermark=$8, poll_interval_seconds=$9, flag_update_sql=$10,
            pg_channel_name=$11, template_message=$12, recipient_mode=$13, master_recipient_ids=$14,
            phone_column_name=$15, is_active=$16, group_name=$17, updated_at=CURRENT_TIMESTAMP
        WHERE id=$1 RETURNING *
        "#,
    )
    .bind(&id)
    .bind(&body.name)
    .bind(&body.bot_id)
    .bind(&body.connection_id)
    .bind(&body.watcher_type)
    .bind(&body.sql_query)
    .bind(body.watermark_column.as_deref().unwrap_or("id"))
    .bind(&body.last_watermark)
    .bind(body.poll_interval_seconds.max(2))
    .bind(&body.flag_update_sql)
    .bind(&body.pg_channel_name)
    .bind(&body.template_message)
    .bind(&body.recipient_mode)
    .bind(&body.master_recipient_ids)
    .bind(&body.phone_column_name)
    .bind(body.active)
    .bind(grp)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(r)) => Json(row_to_watcher(&r)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn toggle_watcher(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    match sqlx::query("UPDATE telegram_watchers SET is_active = NOT is_active, updated_at = CURRENT_TIMESTAMP WHERE id = $1 RETURNING *")
        .bind(&id)
        .fetch_optional(&state.pg)
        .await
    {
        Ok(Some(r)) => Json(row_to_watcher(&r)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub async fn execute_watcher_polling_cycle(state: &AppState, id: &str, manual: bool) -> Result<Value, String> {
    let row = sqlx::query("SELECT * FROM telegram_watchers WHERE id = $1")
        .bind(id)
        .fetch_optional(&state.pg)
        .await
        .map_err(|e| format!("{e}"))?
        .ok_or_else(|| "Watcher not found".to_string())?;
    let w = row_to_watcher(&row);
    let Some(cid) = w.connection_id.as_deref().filter(|s| !s.trim().is_empty()) else {
        return Err("Watcher connectionId missing".into());
    };
    let Some(raw_sql) = w.sql_query.as_deref().filter(|s| !s.trim().is_empty()) else {
        return Err("Watcher sqlQuery missing".into());
    };
    let sql = raw_sql.trim().trim_end_matches(';').trim();
    let wm_col = w.watermark_column.as_deref().unwrap_or("").trim();
    let spec = db_drivers::load_conn_spec_by_id(&state.pg, cid).await?;

    if !manual && !wm_col.is_empty() && !sql.contains(":last_watermark") && w.last_watermark.as_deref().unwrap_or("").trim().is_empty() {
        let init_sql = format!("SELECT MAX(_w.{wm_col}) AS max_wm FROM ({sql}) _w");
        if let Ok((_, rows)) = db_drivers::execute_query_rows(&spec, &state.ssh, &init_sql).await {
            let wm = rows
                .first()
                .and_then(|first| first.values().next())
                .map(db_drivers::json_scalar_to_string)
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "0".into());
            let _ = sqlx::query("UPDATE telegram_watchers SET last_watermark=$2, last_status='INIT', last_triggered_at=CURRENT_TIMESTAMP WHERE id=$1")
                .bind(id)
                .bind(&wm)
                .execute(&state.pg)
                .await;
        }
        return Ok(json!({ "success": true, "rowsProcessed": 0, "messagesSent": 0, "messagesFailed": 0 }));
    }

    let rows = if sql.contains(":last_watermark") {
        let mut p = std::collections::HashMap::new();
        let wm_val = w.last_watermark.as_deref().filter(|s| !s.trim().is_empty()).unwrap_or("0");
        if let Ok(n) = wm_val.parse::<i64>() {
            p.insert("last_watermark".to_string(), json!(n));
        } else {
            p.insert("last_watermark".to_string(), json!(wm_val));
        }
        db_drivers::execute_named_sql(&spec, &state.ssh, sql, &p, false).await?.rows
    } else if wm_col.is_empty() {
        db_drivers::execute_query_rows(&spec, &state.ssh, sql).await?.1
    } else {
        let query_sql = if let Some(wm) = w.last_watermark.as_deref().filter(|s| !s.trim().is_empty()) {
            if wm.chars().all(|c| c.is_ascii_digit()) {
                format!("SELECT * FROM ({sql}) _w WHERE _w.{wm_col} > {wm} ORDER BY _w.{wm_col} ASC LIMIT 100")
            } else {
                format!("SELECT * FROM ({sql}) _w WHERE _w.{wm_col} > '{}' ORDER BY _w.{wm_col} ASC LIMIT 100", wm.replace('\'', "''"))
            }
        } else {
            format!("SELECT * FROM ({sql}) _w ORDER BY _w.{wm_col} ASC LIMIT 100")
        };
        db_drivers::execute_query_rows(&spec, &state.ssh, &query_sql).await?.1
    };
    if rows.is_empty() {
        return Ok(json!({ "success": true, "rowsProcessed": 0, "messagesSent": 0, "messagesFailed": 0 }));
    }

    let masters: Vec<String> = w
        .master_recipient_ids
        .as_deref()
        .unwrap_or("")
        .split(|c: char| c == ',' || c == ';' || c == '\n')
        .map(str::trim)
        .filter(|x| !x.is_empty())
        .map(str::to_string)
        .collect();
    let bot_row = sqlx::query("SELECT id, name, bot_token FROM telegram_bot_configs WHERE id = $1 LIMIT 1")
        .bind(&w.bot_id)
        .fetch_optional(&state.pg)
        .await
        .map_err(|e| format!("{e}"))?
        .ok_or_else(|| "Bot not found".to_string())?;
    let bot_token: String = bot_row.try_get("bot_token").unwrap_or_default();
    let bot_name: String = bot_row.try_get("name").unwrap_or_default();

    let mut sent = 0i32;
    let mut failed = 0i32;
    let mut new_wm = w.last_watermark.clone();

    let exec_id = format!("tgw-{}", &Uuid::new_v4().to_string()[..8]);
    let sched_label = format!("[Watcher] {}", w.name);
    let pcol = w.phone_column_name.as_deref().unwrap_or("user_hp");

    for (idx, row_map) in rows.iter().enumerate() {
        if !wm_col.is_empty() {
            if let Some(v) = row_map.iter().find(|(k, _)| k.eq_ignore_ascii_case(wm_col)).map(|(_, v)| v) {
                let s = db_drivers::json_scalar_to_string(v);
                if !s.trim().is_empty() {
                    new_wm = Some(s);
                }
            }
        }
        let msg = render_telegram_template(&w.template_message, row_map);
        let targets = resolve_recipient_targets(&state.pg, &w.bot_id, &w.recipient_mode, &masters, row_map, pcol, idx).await;
        let mut row_sent_any = false;
        for t in targets {
            let Some(cid) = t.chat_id else {
                let err_msg = t.error.unwrap_or_else(|| "Belum klik START pada bot Telegram ini".into());
                failed += 1;
                insert_telegram_log(&state.pg, &exec_id, Some(&w.id), Some(&sched_label), &w.bot_id, &bot_name, &w.watcher_type, 1, 0, 1, "GAGAL", &err_msg, &t.name, &t.phone, &msg).await;
                continue;
            };
            let reply_markup = crate::features::telegram::sender::prepare_interactive_reply_markup(
                &state.pg,
                &w.bot_id,
                &cid,
                &msg,
                row_map,
                w.connection_id.as_deref(),
            )
            .await;
            let mut task = json!({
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
            if let Some(rm) = &reply_markup {
                task["replyMarkup"] = rm.clone();
            }
            if state.config.scheduling_enabled && enqueue_telegram_task(&state.redis, &task).await {
                sent += 1;
                row_sent_any = true;
            } else {
                match crate::features::telegram::sender::send_telegram_message_with_markup(&state.http, &state.tg_rate_limiter, &bot_token, &cid, &msg, reply_markup.as_ref(), 3).await {
                    SendOutcome::Success => {
                        sent += 1;
                        row_sent_any = true;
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
        if row_sent_any {
            if let Some(fsql) = w.flag_update_sql.as_deref().filter(|s| !s.trim().is_empty()) {
                let p: std::collections::HashMap<String, Value> = row_map.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                let _ = db_drivers::execute_named_sql(&spec, &state.ssh, fsql, &p, true).await;
            }
        }
    }

    let final_status = if sent > 0 && failed == 0 {
        "SUCCESS"
    } else if sent > 0 && failed > 0 {
        "PARTIAL"
    } else if failed > 0 {
        "FAILED"
    } else {
        "SUCCESS"
    };
    let _ = sqlx::query(
        "UPDATE telegram_watchers SET last_watermark=$2, total_sent_count=COALESCE(total_sent_count,0)+$3, last_triggered_at=CURRENT_TIMESTAMP, last_status=$4, last_message=$5 WHERE id=$1",
    )
    .bind(id)
    .bind(&new_wm)
    .bind(sent as i64)
    .bind(final_status)
    .bind(format!("Processed {} row(s), sent {sent}, failed {failed}", rows.len()))
    .execute(&state.pg)
    .await;

    Ok(json!({ "success": failed == 0, "rowsProcessed": rows.len(), "messagesSent": sent, "messagesFailed": failed }))
}

pub(super) async fn run_watcher_now(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    match execute_watcher_polling_cycle(&state, &id, true).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => Json(json!({ "success": false, "message": e })).into_response(),
    }
}

pub(super) async fn reset_watcher_watermark(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Option<Json<Value>>,
) -> impl IntoResponse {
    let wm = body.and_then(|b| b.0["lastWatermark"].as_str().map(str::to_string));
    match sqlx::query("UPDATE telegram_watchers SET last_watermark=$2, updated_at=CURRENT_TIMESTAMP WHERE id=$1 RETURNING *")
        .bind(&id)
        .bind(&wm)
        .fetch_optional(&state.pg)
        .await
    {
        Ok(Some(r)) => Json(row_to_watcher(&r)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn delete_watcher(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM telegram_watchers WHERE id = $1").bind(&id).execute(&state.pg).await;
    Json(json!({ "success": true }))
}

