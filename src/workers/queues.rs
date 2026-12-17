use chrono::Utc;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::time::Instant;

use crate::features::schedulers::{
    execute_dlq_replay, execute_trigger_with_params, push_trigger_retry_zset,
    TRIGGER_DLQ_KEY, TRIGGER_RETRY_ZSET_KEY,
};
use crate::features::telegram::{
    schedule_telegram_retry_or_dlq, send_telegram_message_with_markup,
    send_telegram_message_with_outcome, SendOutcome,
    TELEGRAM_QUEUE_KEY, TELEGRAM_RETRY_ZSET_KEY,
};
use crate::features::webhooks::{
    process_webhook_ingestion, row_to_webhook, WEBHOOK_DLQ_KEY, WEBHOOK_QUEUE_KEY,
};
use crate::features::AppState;

pub(super) async fn webhook_queue_loop(state: AppState) {
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let Ok(mut con) = state.redis.get_multiplexed_async_connection().await else {
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            continue;
        };
        for _ in 0..50 {
            let raw: Option<String> = redis::cmd("RPOP")
                .arg(WEBHOOK_QUEUE_KEY)
                .query_async(&mut con)
                .await
                .unwrap_or(None);
            let Some(item) = raw else { break };
            let Ok(ev) = serde_json::from_str::<Value>(&item) else {
                continue;
            };
            let slug = ev["slug"].as_str().unwrap_or("");
            let payload = ev["payload"].as_str().unwrap_or("");
            let headers_json = ev["headersJson"].as_str().unwrap_or("{}");
            let client_ip = ev["clientIp"].as_str().unwrap_or("127.0.0.1");
            let method = ev["httpMethod"].as_str().unwrap_or("POST");

            match sqlx::query("SELECT * FROM webhook_configs WHERE LOWER(slug) = LOWER($1)")
                .bind(slug)
                .fetch_optional(&state.pg)
                .await
            {
                Ok(Some(r)) => {
                    let wh = row_to_webhook(&r);
                    let (code, _) = process_webhook_ingestion(
                        &state,
                        &wh,
                        client_ip,
                        method,
                        headers_json,
                        payload,
                        Instant::now(),
                    )
                    .await;
                    if code >= 500 {
                        push_webhook_dlq(&mut con, &ev, &format!("HTTP {code}")).await;
                    }
                }
                Ok(None) => {}
                Err(e) => {
                    push_webhook_dlq(&mut con, &ev, &format!("{e}")).await;
                }
            }
        }
    }
}

async fn push_webhook_dlq(con: &mut redis::aio::MultiplexedConnection, ev: &Value, err: &str) {
    let mut dlq = ev.clone();
    dlq["failedAt"] = json!(Utc::now().to_rfc3339());
    dlq["errorMessage"] = json!(err);
    let _: Result<(), _> = redis::cmd("LPUSH")
        .arg(WEBHOOK_DLQ_KEY)
        .arg(dlq.to_string())
        .query_async(con)
        .await;
}

pub(super) async fn trigger_retry_loop(state: AppState) {
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        let Ok(mut con) = state.redis.get_multiplexed_async_connection().await else {
            continue;
        };
        let now_ms = Utc::now().timestamp_millis();
        let due: Vec<String> = redis::cmd("ZRANGEBYSCORE")
            .arg(TRIGGER_RETRY_ZSET_KEY)
            .arg("-inf")
            .arg(now_ms)
            .arg("LIMIT")
            .arg(0)
            .arg(10)
            .query_async(&mut con)
            .await
            .unwrap_or_default();

        for raw in due {
            let removed: i64 = redis::cmd("ZREM")
                .arg(TRIGGER_RETRY_ZSET_KEY)
                .arg(&raw)
                .query_async(&mut con)
                .await
                .unwrap_or(0);
            if removed == 0 {
                continue;
            }
            if let Ok(task) = serde_json::from_str::<Value>(&raw) {
                let sid = task["schedulerId"].as_str().unwrap_or("");
                let round = task["round"].as_i64().unwrap_or(1) as i32;
                let max_r = task["maxRounds"].as_i64().unwrap_or(3) as i32;
                let mut dp = HashMap::new();
                if let Some(obj) = task["dynamicParams"].as_object() {
                    for (k, v) in obj {
                        dp.insert(k.clone(), v.as_str().map(str::to_string).unwrap_or_else(|| v.to_string()));
                    }
                }
                let raw_payload = task["rawPayload"].as_str().unwrap_or("");
                match execute_trigger_with_params(&state, sid, &dp, raw_payload, round).await {
                    Ok(true) => {}
                    Ok(false) | Err(_) => {
                        let next_r = round + 1;
                        if next_r > max_r {
                            let _: Result<(), _> = redis::cmd("LPUSH").arg(TRIGGER_DLQ_KEY).arg(&raw).query_async(&mut con).await;
                        } else {
                            push_trigger_retry_zset(&state, sid, &dp, raw_payload, next_r, "Retry failed").await;
                        }
                    }
                }
            }
        }
    }
}

pub(super) async fn trigger_dlq_loop(state: AppState) {
    tokio::time::sleep(std::time::Duration::from_secs(120)).await;
    loop {
        if let Ok(mut con) = state.redis.get_multiplexed_async_connection().await {
            for _ in 0..20 {
                let raw: Option<String> = redis::cmd("RPOP").arg(TRIGGER_DLQ_KEY).query_async(&mut con).await.unwrap_or(None);
                let Some(item) = raw else { break };
                if let Ok(mut task) = serde_json::from_str::<Value>(&item) {
                    if !matches!(execute_dlq_replay(&state, &task).await, Ok(true)) {
                        let cnt = task["dlqReplayCount"].as_i64().unwrap_or(0) + 1;
                        task["dlqReplayCount"] = json!(cnt);
                        task["lastDlqReplayAt"] = json!(Utc::now().to_rfc3339());
                        let _: Result<(), _> = redis::cmd("LPUSH").arg(TRIGGER_DLQ_KEY).arg(task.to_string()).query_async(&mut con).await;
                    }
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(600)).await;
    }
}

pub(super) async fn telegram_queue_loop(state: AppState) {
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        let Ok(mut con) = state.redis.get_multiplexed_async_connection().await else {
            tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            continue;
        };
        for _ in 0..50 {
            let raw: Option<String> = redis::cmd("RPOP")
                .arg(TELEGRAM_QUEUE_KEY)
                .query_async(&mut con)
                .await
                .unwrap_or(None);
            let Some(item) = raw else { break };
            let Ok(task) = serde_json::from_str::<Value>(&item) else {
                continue;
            };
            let tok = task["botToken"].as_str().unwrap_or("");
            let cid = task["chatId"].as_str().unwrap_or("");
            let msg = task["message"].as_str().unwrap_or("");
            if tok.is_empty() || cid.is_empty() {
                continue;
            }
            let reply_markup = task.get("replyMarkup").filter(|v| !v.is_null());
            match send_telegram_message_with_markup(&state.http, &state.tg_rate_limiter, tok, cid, msg, reply_markup, 5).await {
                SendOutcome::Success => {
                    let det = format!("Terkirim ke Telegram (chat_id: {cid})");
                    record_tg_worker_log(&state.pg, &task, "BERHASIL", &det).await;
                }
                SendOutcome::RetryableFailure(err) => {
                    schedule_telegram_retry_or_dlq(&state.pg, &state.redis, task, &err).await;
                }
                SendOutcome::PermanentFailure(err) => {
                    record_tg_worker_log(&state.pg, &task, "GAGAL", &err).await;
                }
            }
        }
    }
}

async fn record_tg_worker_log(pg: &sqlx::PgPool, task: &Value, status: &str, details: &str) {
    let _ = sqlx::query(
        r#"
        INSERT INTO telegram_logs (
            id, execution_id, schedule_id, schedule_name, bot_id, bot_name,
            trigger_type, total_rows, messages_sent, messages_failed, status,
            details, recipient_name, recipient_phone, message_text
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,1,$8,$9,$10,$11,$12,$13,$14)
        "#,
    )
    .bind(uuid::Uuid::new_v4().to_string())
    .bind(task["executionId"].as_str().unwrap_or(""))
    .bind(task["scheduleId"].as_str())
    .bind(task["scheduleName"].as_str().unwrap_or("Worker"))
    .bind(task["botId"].as_str().unwrap_or(""))
    .bind(task["botName"].as_str().unwrap_or(""))
    .bind(task["triggerType"].as_str().unwrap_or("QUEUE_WORKER"))
    .bind(if status == "BERHASIL" { 1i32 } else { 0i32 })
    .bind(if status == "BERHASIL" { 0i32 } else { 1i32 })
    .bind(status)
    .bind(details)
    .bind(task["recipientName"].as_str().unwrap_or(""))
    .bind(task["recipientPhone"].as_str().unwrap_or(""))
    .bind(task["message"].as_str().unwrap_or(""))
    .execute(pg)
    .await;
}

pub(super) async fn telegram_retry_loop(state: AppState) {
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        let Ok(mut con) = state.redis.get_multiplexed_async_connection().await else {
            continue;
        };
        let now_ms = Utc::now().timestamp_millis();
        let due: Vec<String> = redis::cmd("ZRANGEBYSCORE")
            .arg(TELEGRAM_RETRY_ZSET_KEY)
            .arg("-inf")
            .arg(now_ms)
            .arg("LIMIT")
            .arg(0)
            .arg(20)
            .query_async(&mut con)
            .await
            .unwrap_or_default();
        for raw in due {
            let removed: i64 = redis::cmd("ZREM").arg(TELEGRAM_RETRY_ZSET_KEY).arg(&raw).query_async(&mut con).await.unwrap_or(0);
            if removed == 0 { continue; }
            if let Ok(task) = serde_json::from_str::<Value>(&raw) {
                let tok = task["botToken"].as_str().unwrap_or("");
                let cid = task["chatId"].as_str().unwrap_or("");
                let msg = task["message"].as_str().unwrap_or("");
                match send_telegram_message_with_outcome(&state.http, &state.tg_rate_limiter, tok, cid, msg, 3).await {
                    SendOutcome::Success => {
                        record_tg_worker_log(&state.pg, &task, "BERHASIL", "Sent via retry worker").await;
                    }
                    SendOutcome::RetryableFailure(err) => {
                        schedule_telegram_retry_or_dlq(&state.pg, &state.redis, task, &err).await;
                    }
                    SendOutcome::PermanentFailure(err) => {
                        record_tg_worker_log(&state.pg, &task, "GAGAL", &err).await;
                    }
                }
            }
        }
    }
}
