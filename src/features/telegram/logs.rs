use axum::{extract::{Query, State}, response::IntoResponse, Json};
use chrono::NaiveDateTime;
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::Row;
use crate::features::AppState;

#[derive(Deserialize)]
pub(super) struct LogsFilter {
    search: Option<String>,
    status: Option<String>,
    start_date: Option<String>,
    end_date: Option<String>,
}

pub(super) async fn list_logs(State(state): State<AppState>, Query(q): Query<LogsFilter>) -> impl IntoResponse {
    let rows = sqlx::query("SELECT * FROM telegram_logs ORDER BY created_at DESC LIMIT 1000")
        .fetch_all(&state.pg)
        .await
        .unwrap_or_default();
    let search = q.search.as_deref().unwrap_or("").trim().to_ascii_lowercase();
    let st_filter = q.status.as_deref().unwrap_or("ALL").trim().to_ascii_uppercase();
    let list: Vec<Value> = rows
        .iter()
        .filter(|r| {
            let st: String = r.try_get::<Option<String>, _>("status").ok().flatten().unwrap_or_default().to_ascii_uppercase();
            if st_filter != "ALL" && !st_filter.is_empty() {
                let st_norm = match st.as_str() { "SUCCESS" => "BERHASIL", "FAILED" => "GAGAL", other => other };
                let flt_norm = match st_filter.as_str() { "SUCCESS" => "BERHASIL", "FAILED" => "GAGAL", other => other };
                if st_norm != flt_norm {
                    return false;
                }
            }
            if let Some(created) = r.try_get::<Option<NaiveDateTime>, _>("created_at").ok().flatten() {
                let dstr = created.format("%Y-%m-%d").to_string();
                if let Some(sd) = q.start_date.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    if dstr.as_str() < sd { return false; }
                }
                if let Some(ed) = q.end_date.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                    if dstr.as_str() > ed { return false; }
                }
            }
            if !search.is_empty() {
                let sname = r.try_get::<Option<String>, _>("schedule_name").ok().flatten().unwrap_or_default().to_ascii_lowercase();
                let rname = r.try_get::<Option<String>, _>("recipient_name").ok().flatten().unwrap_or_default().to_ascii_lowercase();
                let phone = r.try_get::<Option<String>, _>("recipient_phone").ok().flatten().unwrap_or_default().to_ascii_lowercase();
                let msg = r.try_get::<Option<String>, _>("message_text").ok().flatten().unwrap_or_default().to_ascii_lowercase();
                if !sname.contains(&search) && !rname.contains(&search) && !phone.contains(&search) && !msg.contains(&search) {
                    return false;
                }
            }
            true
        })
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

