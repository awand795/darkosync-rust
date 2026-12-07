use axum::{extract::{Path, Query, State}, http::StatusCode, response::IntoResponse, Json};
use chrono::{NaiveDateTime, Utc};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::Row;
use uuid::Uuid;
use super::models::*;
use crate::features::core::{ensure_app_group, send_notification_to_channels};
use crate::features::schedulers::{execute_dlq_replay, TRIGGER_DLQ_KEY, TRIGGER_RETRY_ZSET_KEY};
use crate::features::AppState;

pub(super) async fn list_webhooks(State(state): State<AppState>) -> impl IntoResponse {
    match sqlx::query("SELECT * FROM webhook_configs ORDER BY created_at DESC")
        .fetch_all(&state.pg)
        .await
    {
        Ok(list) => Json(list.iter().map(row_to_webhook).collect::<Vec<_>>()).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn get_webhook(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    match sqlx::query("SELECT * FROM webhook_configs WHERE id = $1")
        .bind(&id)
        .fetch_optional(&state.pg)
        .await
    {
        Ok(Some(r)) => Json(row_to_webhook(&r)).into_response(),
        Ok(None) => (StatusCode::NOT_FOUND, Json(json!({ "error": "Webhook not found" }))).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn create_webhook(
    State(state): State<AppState>,
    Json(mut body): Json<WebhookConfigDto>,
) -> impl IntoResponse {
    if body.name.trim().is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "Webhook name is required" }))).into_response();
    }
    if body.id.trim().is_empty() {
        body.id = Uuid::new_v4().to_string();
    }
    let mut slug = sanitize_slug(if body.slug.trim().is_empty() { &body.name } else { &body.slug });
    if slug.is_empty() {
        slug = format!("webhook-{}", &Uuid::new_v4().to_string()[..8]);
    }
    let grp = body
        .group_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("General")
        .to_string();
    ensure_app_group(&state.pg, "WEBHOOK", &grp).await;

    let res = sqlx::query(
        r#"
        INSERT INTO webhook_configs (
            id, name, slug, description, group_name, secret_header_name, secret_header_value,
            ip_allowlist, target_connection_id, target_table, kode_data, enable_enrichment,
            enrichment_filter_status, enrichment_target_connection_id, enrichment_target_table,
            enrichment_kode_data, enrichment_ginee_access_key, enrichment_ginee_secret_key,
            trigger_api_scheduler_id, trigger_filter_key, trigger_filter_value,
            trigger_param_key, trigger_param_target, trigger_filter_rules, trigger_param_mapping,
            notification_channel_id, is_active, created_at, updated_at
        ) VALUES (
            $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP
        ) RETURNING *
        "#,
    )
    .bind(&body.id)
    .bind(&body.name)
    .bind(&slug)
    .bind(&body.description)
    .bind(&grp)
    .bind(&body.secret_header_name)
    .bind(&body.secret_header_value)
    .bind(&body.ip_allowlist)
    .bind(&body.target_connection_id)
    .bind(&body.target_table)
    .bind(body.kode_data.as_deref().unwrap_or("WEBHOOK"))
    .bind(body.enable_enrichment)
    .bind(body.enrichment_filter_status.as_deref().unwrap_or("READY_TO_SHIP"))
    .bind(&body.enrichment_target_connection_id)
    .bind(&body.enrichment_target_table)
    .bind(body.enrichment_kode_data.as_deref().unwrap_or("GINEE_READY_TO_SHIP"))
    .bind(&body.enrichment_ginee_access_key)
    .bind(&body.enrichment_ginee_secret_key)
    .bind(&body.trigger_api_scheduler_id)
    .bind(body.trigger_filter_key.as_deref().unwrap_or("orderStatus"))
    .bind(body.trigger_filter_value.as_deref().unwrap_or("READY_TO_SHIP"))
    .bind(body.trigger_param_key.as_deref().unwrap_or("orderId"))
    .bind(body.trigger_param_target.as_deref().unwrap_or("{{orderId}}"))
    .bind(&body.trigger_filter_rules)
    .bind(&body.trigger_param_mapping)
    .bind(&body.notification_channel_id)
    .bind(body.active)
    .fetch_one(&state.pg)
    .await;

    match res {
        Ok(r) => Json(row_to_webhook(&r)).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn update_webhook(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<WebhookConfigDto>,
) -> impl IntoResponse {
    if body.name.trim().is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "Webhook name is required" }))).into_response();
    }
    let slug = sanitize_slug(if body.slug.trim().is_empty() { &body.name } else { &body.slug });
    let grp = body
        .group_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("General")
        .to_string();
    ensure_app_group(&state.pg, "WEBHOOK", &grp).await;

    let res = sqlx::query(
        r#"
        UPDATE webhook_configs SET
            name = $2, slug = $3, description = $4, group_name = $5,
            secret_header_name = $6, secret_header_value = $7, ip_allowlist = $8,
            target_connection_id = $9, target_table = $10, kode_data = $11,
            enable_enrichment = $12, enrichment_filter_status = $13,
            enrichment_target_connection_id = $14, enrichment_target_table = $15,
            enrichment_kode_data = $16, enrichment_ginee_access_key = $17,
            enrichment_ginee_secret_key = $18, trigger_api_scheduler_id = $19,
            trigger_filter_key = $20, trigger_filter_value = $21,
            trigger_param_key = $22, trigger_param_target = $23,
            trigger_filter_rules = $24, trigger_param_mapping = $25,
            notification_channel_id = $26, is_active = $27, updated_at = CURRENT_TIMESTAMP
        WHERE id = $1
        RETURNING *
        "#,
    )
    .bind(&id)
    .bind(&body.name)
    .bind(&slug)
    .bind(&body.description)
    .bind(&grp)
    .bind(&body.secret_header_name)
    .bind(&body.secret_header_value)
    .bind(&body.ip_allowlist)
    .bind(&body.target_connection_id)
    .bind(&body.target_table)
    .bind(body.kode_data.as_deref().unwrap_or("WEBHOOK"))
    .bind(body.enable_enrichment)
    .bind(body.enrichment_filter_status.as_deref().unwrap_or("READY_TO_SHIP"))
    .bind(&body.enrichment_target_connection_id)
    .bind(&body.enrichment_target_table)
    .bind(body.enrichment_kode_data.as_deref().unwrap_or("GINEE_READY_TO_SHIP"))
    .bind(&body.enrichment_ginee_access_key)
    .bind(&body.enrichment_ginee_secret_key)
    .bind(&body.trigger_api_scheduler_id)
    .bind(body.trigger_filter_key.as_deref().unwrap_or("orderStatus"))
    .bind(body.trigger_filter_value.as_deref().unwrap_or("READY_TO_SHIP"))
    .bind(body.trigger_param_key.as_deref().unwrap_or("orderId"))
    .bind(body.trigger_param_target.as_deref().unwrap_or("{{orderId}}"))
    .bind(&body.trigger_filter_rules)
    .bind(&body.trigger_param_mapping)
    .bind(&body.notification_channel_id)
    .bind(body.active)
    .fetch_optional(&state.pg)
    .await;

    match res {
        Ok(Some(r)) => Json(row_to_webhook(&r)).into_response(),
        Ok(None) => (StatusCode::NOT_FOUND, Json(json!({ "error": "Webhook not found" }))).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn delete_webhook(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM webhook_logs WHERE webhook_id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await;
    let _ = sqlx::query("DELETE FROM webhook_configs WHERE id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await;
    Json(json!({ "message": "Webhook deleted successfully", "id": id }))
}

pub(super) async fn toggle_active(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let Some(active) = body["active"].as_bool() else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "active field required" }))).into_response();
    };
    match sqlx::query("UPDATE webhook_configs SET is_active = $2, updated_at = CURRENT_TIMESTAMP WHERE id = $1 RETURNING *")
        .bind(&id)
        .bind(active)
        .fetch_optional(&state.pg)
        .await
    {
        Ok(Some(r)) => Json(row_to_webhook(&r)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn patch_group(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let grp = body["groupName"].as_str().map(str::trim).filter(|s| !s.is_empty()).unwrap_or("General").to_string();
    ensure_app_group(&state.pg, "WEBHOOK", &grp).await;
    match sqlx::query("UPDATE webhook_configs SET group_name = $2, updated_at = CURRENT_TIMESTAMP WHERE id = $1 RETURNING *")
        .bind(&id)
        .bind(&grp)
        .fetch_optional(&state.pg)
        .await
    {
        Ok(Some(r)) => Json(row_to_webhook(&r)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn rename_webhook_group(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let from = body["oldName"].as_str().map(str::trim).filter(|s| !s.is_empty()).unwrap_or("General");
    let to = body["newName"].as_str().map(str::trim).filter(|s| !s.is_empty()).unwrap_or("General");
    let _ = sqlx::query("UPDATE app_groups SET name = $1 WHERE module = 'WEBHOOK' AND name = $2")
        .bind(to)
        .bind(from)
        .execute(&state.pg)
        .await;
    let res = sqlx::query("UPDATE webhook_configs SET group_name = $1, updated_at = CURRENT_TIMESTAMP WHERE group_name = $2")
        .bind(to)
        .bind(from)
        .execute(&state.pg)
        .await;
    let affected = res.map(|r| r.rows_affected()).unwrap_or(0);
    Json(json!({ "message": "Group renamed successfully", "affectedRows": affected }))
}

#[derive(Deserialize)]
pub(super) struct LogsQuery {
    limit: Option<i64>,
}

pub(super) async fn get_logs(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(q): Query<LogsQuery>,
) -> impl IntoResponse {
    let limit = q.limit.unwrap_or(50).clamp(1, 500);
    let rows = sqlx::query("SELECT * FROM webhook_logs WHERE webhook_id = $1 ORDER BY received_at DESC LIMIT $2")
        .bind(&id)
        .bind(limit)
        .fetch_all(&state.pg)
        .await
        .unwrap_or_default();
    let list: Vec<Value> = rows
        .iter()
        .map(|r| {
            json!({
                "id": r.try_get::<String, _>("id").unwrap_or_default(),
                "webhookId": r.try_get::<String, _>("webhook_id").unwrap_or_default(),
                "webhookSlug": r.try_get::<Option<String>, _>("webhook_slug").ok().flatten(),
                "receivedAt": r.try_get::<Option<NaiveDateTime>, _>("received_at").ok().flatten(),
                "sourceIp": r.try_get::<Option<String>, _>("source_ip").ok().flatten(),
                "httpMethod": r.try_get::<Option<String>, _>("http_method").ok().flatten(),
                "headers": r.try_get::<Option<String>, _>("headers").ok().flatten(),
                "payload": r.try_get::<Option<String>, _>("payload").ok().flatten(),
                "status": r.try_get::<Option<String>, _>("status").ok().flatten(),
                "statusCode": r.try_get::<Option<i32>, _>("status_code").ok().flatten(),
                "errorMessage": r.try_get::<Option<String>, _>("error_message").ok().flatten(),
                "durationMs": r.try_get::<Option<i64>, _>("duration_ms").ok().flatten(),
                "targetTable": r.try_get::<Option<String>, _>("target_table").ok().flatten(),
                "rowsInserted": r.try_get::<Option<i32>, _>("rows_inserted").ok().flatten(),
            })
        })
        .collect();
    Json(list)
}

pub(super) async fn clear_logs(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM webhook_logs WHERE webhook_id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await;
    Json(json!({ "message": "Logs cleared successfully" }))
}

pub(super) async fn test_alert(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    let Ok(Some(r)) = sqlx::query("SELECT * FROM webhook_configs WHERE id = $1")
        .bind(&id)
        .fetch_optional(&state.pg)
        .await
    else {
        return (StatusCode::NOT_FOUND, Json(json!({ "error": "Webhook not found" }))).into_response();
    };
    let wh = row_to_webhook(&r);
    let ch = wh.notification_channel_id.as_deref().unwrap_or("");
    if ch.trim().is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "No notification channel configured" }))).into_response();
    }
    let html = format!("<b>ðŸ”” Test Webhook Alert</b>\nWebhook: <code>{}</code> (/{})", wh.name, wh.slug);
    let md = format!("**ðŸ”” Test Webhook Alert**\nWebhook: `{}` (/{})", wh.name, wh.slug);
    match send_notification_to_channels(&state.pg, &state.http, ch, &html, &md).await {
        Ok(n) if n > 0 => Json(json!({ "message": "Test alert successfully sent to configured Telegram/Discord channels" })).into_response(),
        Ok(_) => (StatusCode::BAD_REQUEST, Json(json!({ "error": "No valid channel found" }))).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response(),
    }
}

pub(super) async fn get_queue_stats(State(state): State<AppState>) -> impl IntoResponse {
    if let Ok(mut con) = state.redis.get_multiplexed_async_connection().await {
        let ping_ok = redis::cmd("PING").query_async::<String>(&mut con).await.map(|s| s == "PONG").unwrap_or(false);
        if ping_ok {
            let wh_q: i64 = redis::cmd("LLEN").arg(WEBHOOK_QUEUE_KEY).query_async(&mut con).await.unwrap_or(0);
            let zset: i64 = redis::cmd("ZCARD").arg(TRIGGER_RETRY_ZSET_KEY).query_async(&mut con).await.unwrap_or(0);
            let dlq: i64 = redis::cmd("LLEN").arg(TRIGGER_DLQ_KEY).query_async(&mut con).await.unwrap_or(0);
            return Json(json!({
                "redisAvailable": true,
                "webhookQueueSize": wh_q,
                "delayedRetryZSetSize": zset,
                "triggerDlqSize": dlq
            }));
        }
    }
    Json(json!({
        "redisAvailable": false,
        "webhookQueueSize": 0,
        "delayedRetryZSetSize": 0,
        "triggerDlqSize": 0
    }))
}

#[derive(Deserialize)]
pub(super) struct ReplayQuery {
    limit: Option<usize>,
}

pub(super) async fn replay_dlq(
    State(state): State<AppState>,
    Query(q): Query<ReplayQuery>,
) -> impl IntoResponse {
    let limit = q.limit.unwrap_or(50);
    let Ok(mut con) = state.redis.get_multiplexed_async_connection().await else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "Redis Queue Service is not available" }))).into_response();
    };
    let mut success_count = 0usize;
    let mut fail_count = 0usize;
    for _ in 0..limit {
        let raw: Option<String> = redis::cmd("RPOP").arg(TRIGGER_DLQ_KEY).query_async(&mut con).await.unwrap_or(None);
        let Some(item_str) = raw else { break };
        if let Ok(mut task) = serde_json::from_str::<Value>(&item_str) {
            match execute_dlq_replay(&state, &task).await {
                Ok(true) => success_count += 1,
                Ok(false) | Err(_) => {
                    fail_count += 1;
                    let cnt = task["dlqReplayCount"].as_i64().unwrap_or(0) + 1;
                    task["dlqReplayCount"] = json!(cnt);
                    task["lastDlqReplayAt"] = json!(Utc::now().to_rfc3339());
                    let _: Result<(), _> = redis::cmd("LPUSH").arg(TRIGGER_DLQ_KEY).arg(task.to_string()).query_async(&mut con).await;
                }
            }
        }
    }
    let remaining: i64 = redis::cmd("LLEN").arg(TRIGGER_DLQ_KEY).query_async(&mut con).await.unwrap_or(0);
    Json(json!({
        "successCount": success_count,
        "failCount": fail_count,
        "remainingInDlq": remaining
    })).into_response()
}

pub(super) async fn probe_webhook(State(state): State<AppState>, Path(slug): Path<String>) -> impl IntoResponse {
    let Ok(Some(r)) = sqlx::query("SELECT * FROM webhook_configs WHERE LOWER(slug) = LOWER($1)")
        .bind(&slug)
        .fetch_optional(&state.pg)
        .await
    else {
        return (StatusCode::NOT_FOUND, Json(json!({ "error": format!("Webhook '{slug}' not found") }))).into_response();
    };
    let wh = row_to_webhook(&r);
    Json(json!({
        "status": if wh.active { "active" } else { "inactive" },
        "name": wh.name,
        "slug": wh.slug,
        "message": "Darkosync Webhook listener endpoint is ready to receive POST requests"
    })).into_response()
}

