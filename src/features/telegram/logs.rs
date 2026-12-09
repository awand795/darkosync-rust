use axum::{extract::{Query, State}, response::IntoResponse, Json};
use chrono::NaiveDateTime;
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::Row;
use crate::features::AppState;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct LogsFilter {
    search: Option<String>,
    status: Option<String>,
    #[serde(alias = "start_date")]
    start_date: Option<String>,
    #[serde(alias = "end_date")]
    end_date: Option<String>,
}

pub(super) async fn list_logs(State(state): State<AppState>, Query(q): Query<LogsFilter>) -> impl IntoResponse {
    let search = q.search.as_deref().unwrap_or("").trim().to_ascii_lowercase();
    let st_filter = q.status.as_deref().unwrap_or("ALL").trim().to_ascii_uppercase();
    let sd = q.start_date.as_deref().map(str::trim).filter(|s| !s.is_empty()).unwrap_or("");
    let ed = q.end_date.as_deref().map(str::trim).filter(|s| !s.is_empty()).unwrap_or("");

    let mut sql = String::from("SELECT * FROM telegram_logs WHERE 1=1");
    let mut binds: Vec<String> = Vec::new();
    if st_filter != "ALL" && !st_filter.is_empty() {
        if st_filter == "BERHASIL" || st_filter == "SUCCESS" {
            sql.push_str(" AND UPPER(COALESCE(status,'')) IN ('BERHASIL','SUCCESS')");
        } else if st_filter == "GAGAL" || st_filter == "FAILED" {
            sql.push_str(" AND UPPER(COALESCE(status,'')) IN ('GAGAL','FAILED')");
        } else {
            binds.push(st_filter.clone());
            sql.push_str(&format!(" AND UPPER(COALESCE(status,'')) = ${}", binds.len()));
        }
    }
    if !sd.is_empty() {
        binds.push(sd.to_string());
        sql.push_str(&format!(" AND TO_CHAR(created_at, 'YYYY-MM-DD') >= ${}", binds.len()));
    }
    if !ed.is_empty() {
        binds.push(ed.to_string());
        sql.push_str(&format!(" AND TO_CHAR(created_at, 'YYYY-MM-DD') <= ${}", binds.len()));
    }
    if !search.is_empty() {
        binds.push(format!("%{search}%"));
        let idx = binds.len();
        sql.push_str(&format!(
            " AND (LOWER(COALESCE(bot_name,'')) LIKE ${idx} OR LOWER(COALESCE(schedule_name,'')) LIKE ${idx} OR LOWER(COALESCE(recipient_name,'')) LIKE ${idx} OR LOWER(COALESCE(recipient_phone,'')) LIKE ${idx} OR LOWER(COALESCE(message_text,'')) LIKE ${idx} OR LOWER(COALESCE(details,'')) LIKE ${idx})"
        ));
    }
    sql.push_str(" ORDER BY created_at DESC LIMIT 1000");

    let mut query = sqlx::query(&sql);
    for b in &binds {
        query = query.bind(b);
    }
    let rows = query.fetch_all(&state.pg).await.unwrap_or_default();
    let list: Vec<Value> = rows
        .iter()
        .map(|r| {
            json!({
                "id": r.try_get::<String, _>("id").unwrap_or_default(),
                "executionId": r.try_get::<Option<String>, _>("execution_id").ok().flatten(),
                "scheduleId": r.try_get::<Option<String>, _>("schedule_id").ok().flatten(),
                "scheduleName": r.try_get::<Option<String>, _>("schedule_name").ok().flatten(),
                "botId": r.try_get::<Option<String>, _>("bot_id").ok().flatten(),
                "botName": r.try_get::<Option<String>, _>("bot_name").ok().flatten(),
                "triggerType": r.try_get::<Option<String>, _>("trigger_type").ok().flatten(),
                "totalRows": r.try_get::<i32, _>("total_rows").unwrap_or(0),
                "messagesSent": r.try_get::<i32, _>("messages_sent").unwrap_or(0),
                "messagesFailed": r.try_get::<i32, _>("messages_failed").unwrap_or(0),
                "status": r.try_get::<Option<String>, _>("status").ok().flatten(),
                "details": r.try_get::<Option<String>, _>("details").ok().flatten(),
                "recipientName": r.try_get::<Option<String>, _>("recipient_name").ok().flatten(),
                "recipientPhone": r.try_get::<Option<String>, _>("recipient_phone").ok().flatten(),
                "messageText": r.try_get::<Option<String>, _>("message_text").ok().flatten(),
                "createdAt": r.try_get::<Option<NaiveDateTime>, _>("created_at").ok().flatten(),
            })
        })
        .collect();
    Json(list)
}

pub(super) async fn clear_logs(State(state): State<AppState>) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM telegram_logs").execute(&state.pg).await;
    Json(json!({ "success": true }))
}

