use chrono::Utc;
use regex::Regex;
use serde_json::{json, Map, Value};
use sqlx::{PgPool, Row};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tokio::sync::Mutex;
use uuid::Uuid;

use crate::infra::db_drivers;
use crate::infra::ssh_tunnel::SshTunnelManager;

pub const TELEGRAM_QUEUE_KEY: &str = "darkosync:telegram:queue";
pub const TELEGRAM_RETRY_ZSET_KEY: &str = "darkosync:telegram:retry_zset";
pub const TELEGRAM_DLQ_KEY: &str = "darkosync:telegram:dlq";

#[derive(Default)]
struct RateBuckets {
    bot_last_ms: HashMap<String, i64>,
    chat_cooldown_until_ms: HashMap<String, i64>,
    group_window_ms: HashMap<String, VecDeque<i64>>,
}

#[derive(Clone, Default)]
pub struct TelegramRateLimiter {
    inner: Arc<Mutex<RateBuckets>>,
}

impl TelegramRateLimiter {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn acquire(&self, bot_token: &str, chat_id: &str) {
        loop {
            let now = Utc::now().timestamp_millis();
            let is_group = chat_id.trim().starts_with('-');
            let wait_ms = {
                let mut g = self.inner.lock().await;
                let mut wait = 0i64;
                if let Some(&last) = g.bot_last_ms.get(bot_token) {
                    let need = last + 40;
                    if need > now {
                        wait = wait.max(need - now);
                    }
                }
                let chat_key = format!("{bot_token}:{chat_id}");
                if let Some(&until) = g.chat_cooldown_until_ms.get(&chat_key) {
                    if until > now {
                        wait = wait.max(until - now);
                    }
                }
                if is_group {
                    let q = g.group_window_ms.entry(chat_key.clone()).or_default();
                    while let Some(&front) = q.front() {
                        if now - front > 60_000 {
                            q.pop_front();
                        } else {
                            break;
                        }
                    }
                    if q.len() >= 18 {
                        if let Some(&oldest) = q.front() {
                            wait = wait.max((oldest + 60_050) - now);
                        }
                    }
                }
                if wait == 0 {
                    g.bot_last_ms.insert(bot_token.to_string(), now);
                    let spacing = if is_group { 350 } else { 1050 };
                    g.chat_cooldown_until_ms.insert(chat_key.clone(), now + spacing);
                    if is_group {
                        g.group_window_ms.entry(chat_key).or_default().push_back(now);
                    }
                }
                wait
            };

            if wait_ms <= 0 {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(wait_ms.min(5000) as u64)).await;
        }
    }

    pub async fn pushback_cooldown(&self, bot_token: &str, chat_id: &str, delay_secs: u64) {
        let now = Utc::now().timestamp_millis();
        let capped = delay_secs.min(90) as i64 * 1000;
        let mut g = self.inner.lock().await;
        let key = format!("{bot_token}:{chat_id}");
        let until = now + capped;
        g.chat_cooldown_until_ms
            .entry(key)
            .and_modify(|e| {
                if until > *e {
                    *e = until;
                }
            })
            .or_insert(until);
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SendOutcome {
    Success,
    RetryableFailure(String),
    PermanentFailure(String),
}

pub fn normalize_phone_candidates(raw: &str) -> Vec<String> {
    let digits: String = raw.chars().filter(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        return vec![raw.trim().to_string()];
    }
    let core = if let Some(rest) = digits.strip_prefix("62") {
        rest.to_string()
    } else if let Some(rest) = digits.strip_prefix('0') {
        rest.to_string()
    } else {
        digits.clone()
    };
    vec![
        digits,
        format!("0{core}"),
        format!("62{core}"),
        format!("+62{core}"),
        core,
    ]
}

pub fn chunk_telegram_message(text: &str) -> Vec<String> {
    if text.chars().count() <= 4000 {
        return vec![text.to_string()];
    }
    let mut parts = Vec::new();
    let mut remaining = text;
    while !remaining.is_empty() {
        if remaining.chars().count() <= 3900 {
            parts.push(remaining.to_string());
            break;
        }
        let mut split_byte = remaining
            .char_indices()
            .nth(3900)
            .map(|(idx, _)| idx)
            .unwrap_or(remaining.len());
        let slice = &remaining[..split_byte];
        if let Some(pos) = slice.rfind('\n').or_else(|| slice.rfind(' ')) {
            if pos > 100 {
                split_byte = pos;
            }
        }
        parts.push(remaining[..split_byte].trim_end().to_string());
        remaining = remaining[split_byte..].trim_start();
    }
    let total = parts.len();
    parts
        .into_iter()
        .enumerate()
        .map(|(i, p)| {
            if total > 1 {
                format!("{p}\n\n<i>[Bagian {}/{total}]</i>", i + 1)
            } else {
                p
            }
        })
        .collect()
}

pub fn render_telegram_template(template: &str, row: &Map<String, Value>) -> String {
    let trimmed = template.trim();
    if trimmed.is_empty() || trimmed == "{{pesan}}" {
        for (k, v) in row {
            if k.eq_ignore_ascii_case("pesan") {
                return db_drivers::json_scalar_to_string(v);
            }
        }
    }
    let re = Regex::new(r"\{\{\s*([a-zA-Z0-9_.-]+)\s*\}\}").expect("regex");
    let lower_map: HashMap<String, String> = row
        .iter()
        .map(|(k, v)| (k.to_ascii_lowercase(), db_drivers::json_scalar_to_string(v)))
        .collect();
    re.replace_all(template, |caps: &regex::Captures| {
        let key = caps.get(1).map(|m| m.as_str()).unwrap_or("").to_ascii_lowercase();
        lower_map.get(&key).cloned().unwrap_or_default()
    })
    .to_string()
}

pub fn detect_parse_mode(text: &str) -> Option<&'static str> {
    if text.contains("<b>")
        || text.contains("<i>")
        || text.contains("<code>")
        || text.contains("<pre>")
        || text.contains("<a ")
    {
        Some("HTML")
    } else {
        Some("Markdown")
    }
}

pub async fn send_telegram_chunk_raw(
    http: &reqwest::Client,
    limiter: &TelegramRateLimiter,
    bot_token: &str,
    chat_id: &str,
    chunk: &str,
    max_attempts: usize,
) -> SendOutcome {
    let url = format!("https://api.telegram.org/bot{bot_token}/sendMessage");
    let mut use_parse_mode = detect_parse_mode(chunk);

    for attempt in 1..=max_attempts.max(1) {
        limiter.acquire(bot_token, chat_id).await;
        let mut payload = json!({
            "chat_id": chat_id,
            "text": chunk,
        });
        if let Some(pm) = use_parse_mode {
            payload["parse_mode"] = Value::String(pm.to_string());
        }
        match http.post(&url).json(&payload).send().await {
            Ok(resp) => {
                let status = resp.status().as_u16();
                let body = resp.text().await.unwrap_or_default();
                if (200..300).contains(&status) {
                    return SendOutcome::Success;
                }
                if status == 400 && use_parse_mode.is_some() {
                    use_parse_mode = None;
                    continue;
                }
                if status == 429 {
                    let retry_after = serde_json::from_str::<Value>(&body)
                        .ok()
                        .and_then(|v| v["parameters"]["retry_after"].as_u64())
                        .unwrap_or(5)
                        .min(90);
                    limiter.pushback_cooldown(bot_token, chat_id, retry_after).await;
                    if attempt < max_attempts {
                        tokio::time::sleep(std::time::Duration::from_secs(retry_after)).await;
                        continue;
                    }
                    return SendOutcome::RetryableFailure(format!("HTTP 429: {body}"));
                }
                if matches!(status, 500 | 502 | 503 | 504) {
                    if attempt < max_attempts {
                        tokio::time::sleep(std::time::Duration::from_millis(500 * attempt as u64)).await;
                        continue;
                    }
                    return SendOutcome::RetryableFailure(format!("HTTP {status}: {body}"));
                }
                return SendOutcome::PermanentFailure(format!("HTTP {status}: {body}"));
            }
            Err(e) => {
                if attempt < max_attempts {
                    tokio::time::sleep(std::time::Duration::from_millis(500 * attempt as u64)).await;
                    continue;
                }
                return SendOutcome::RetryableFailure(format!("{e}"));
            }
        }
    }
    SendOutcome::RetryableFailure("Exhausted attempts".into())
}

pub async fn send_telegram_message_with_outcome(
    http: &reqwest::Client,
    limiter: &TelegramRateLimiter,
    bot_token: &str,
    chat_id: &str,
    message: &str,
    max_attempts: usize,
) -> SendOutcome {
    for chunk in chunk_telegram_message(message) {
        let out = send_telegram_chunk_raw(http, limiter, bot_token, chat_id, &chunk, max_attempts).await;
        if out != SendOutcome::Success {
            return out;
        }
    }
    SendOutcome::Success
}

pub async fn enqueue_telegram_task(
    redis: &redis::Client,
    task: &Value,
) -> bool {
    let Ok(mut con) = redis.get_multiplexed_async_connection().await else {
        return false;
    };
    redis::cmd("LPUSH")
        .arg(TELEGRAM_QUEUE_KEY)
        .arg(task.to_string())
        .query_async::<()>(&mut con)
        .await
        .is_ok()
}

pub async fn schedule_telegram_retry_or_dlq(
    pg: &PgPool,
    redis: &redis::Client,
    mut task: Value,
    err: &str,
) {
    let Ok(mut con) = redis.get_multiplexed_async_connection().await else {
        return;
    };
    let round = task["round"].as_i64().unwrap_or(0) as i32 + 1;
    let delays = [60_000i64, 180_000i64, 300_000i64];
    if (round as usize) <= delays.len() {
        let retry_at = Utc::now().timestamp_millis() + delays[(round - 1) as usize];
        task["round"] = json!(round);
        task["retryAt"] = json!(retry_at);
        task["lastError"] = json!(err);
        task["scheduledAt"] = json!(Utc::now().to_rfc3339());
        let _: Result<(), _> = redis::cmd("ZADD")
            .arg(TELEGRAM_RETRY_ZSET_KEY)
            .arg(retry_at)
            .arg(task.to_string())
            .query_async(&mut con)
            .await;
    } else {
        task["failedPermanentlyAt"] = json!(Utc::now().to_rfc3339());
        task["finalError"] = json!(err);
        let _: Result<(), _> = redis::cmd("LPUSH")
            .arg(TELEGRAM_DLQ_KEY)
            .arg(task.to_string())
            .query_async(&mut con)
            .await;

        if let Some(sched_id) = task["scheduleId"].as_str().filter(|s| !s.is_empty()) {
            let _ = sqlx::query(
                r#"
                INSERT INTO telegram_logs (
                    id, execution_id, schedule_id, schedule_name, bot_id, bot_name,
                    trigger_type, total_rows, messages_sent, messages_failed, status,
                    details, recipient_name, recipient_phone, message_text
                ) VALUES ($1,$2,$3,$4,$5,$6,$7,1,0,1,'GAGAL',$8,$9,$10,$11)
                "#,
            )
            .bind(Uuid::new_v4().to_string())
            .bind(task["executionId"].as_str().unwrap_or(""))
            .bind(sched_id)
            .bind(task["scheduleName"].as_str().unwrap_or(""))
            .bind(task["botId"].as_str().unwrap_or(""))
            .bind(task["botName"].as_str().unwrap_or(""))
            .bind(task["triggerType"].as_str().unwrap_or("SCHEDULER"))
            .bind(err)
            .bind(task["recipientName"].as_str().unwrap_or(""))
            .bind(task["recipientPhone"].as_str().unwrap_or(""))
            .bind(task["message"].as_str().unwrap_or(""))
            .execute(pg)
            .await;
        }
    }
}

#[derive(Clone, Debug)]
pub struct RecipientTarget {
    pub chat_id: Option<String>,
    pub name: String,
    pub phone: String,
    pub error: Option<String>,
}

pub fn looks_like_phone_number(raw: &str) -> bool {
    let t = raw.trim();
    if t.starts_with('-') {
        return false;
    }
    let digits: String = t.chars().filter(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        return false;
    }
    t.starts_with('+')
        || digits.starts_with("08")
        || (digits.starts_with("62") && digits.len() >= 10)
        || digits.len() > 11
}

pub async fn insert_telegram_log(
    pg: &PgPool,
    execution_id: &str,
    schedule_id: Option<&str>,
    schedule_name: Option<&str>,
    bot_id: &str,
    bot_name: &str,
    trigger_type: &str,
    total_rows: i32,
    messages_sent: i32,
    messages_failed: i32,
    status: &str,
    details: &str,
    recipient_name: &str,
    recipient_phone: &str,
    message_text: &str,
) -> String {
    let log_id = Uuid::new_v4().to_string();
    let _ = sqlx::query(
        r#"
        INSERT INTO telegram_logs (
            id, execution_id, schedule_id, schedule_name, bot_id, bot_name, trigger_type,
            total_rows, messages_sent, messages_failed, status, details,
            recipient_name, recipient_phone, message_text, created_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,CURRENT_TIMESTAMP)
        "#,
    )
    .bind(&log_id)
    .bind(execution_id)
    .bind(schedule_id)
    .bind(schedule_name)
    .bind(bot_id)
    .bind(bot_name)
    .bind(trigger_type)
    .bind(total_rows)
    .bind(messages_sent)
    .bind(messages_failed)
    .bind(status)
    .bind(details)
    .bind(recipient_name)
    .bind(recipient_phone)
    .bind(message_text)
    .execute(pg)
    .await;
    log_id
}

#[allow(dead_code)]
pub async fn resolve_chat_id_for_phone(pg: &PgPool, bot_id: &str, phone_or_chat: &str) -> Option<(String, String)> {
    let trimmed = phone_or_chat.trim();
    if trimmed.is_empty() {
        return None;
    }
    let digits: String = trimmed.chars().filter(|c| c.is_ascii_digit()).collect();
    let candidates = normalize_phone_candidates(&digits);
    let rows = sqlx::query(
        "SELECT id, chat_id, COALESCE(first_name,'') || ' ' || COALESCE(last_name,'') AS full_name, phone_number FROM telegram_contacts WHERE bot_id = $1 AND is_active = TRUE",
    )
    .bind(bot_id)
    .fetch_all(pg)
    .await
    .unwrap_or_default();
    for r in &rows {
        let id: String = r.try_get("id").unwrap_or_default();
        let cid: String = r.try_get("chat_id").unwrap_or_default();
        let phone: String = r.try_get::<Option<String>, _>("phone_number").ok().flatten().unwrap_or_default();
        let fname: String = r.try_get::<Option<String>, _>("full_name").ok().flatten().unwrap_or_default();
        if id == trimmed
            || cid == trimmed
            || (!candidates.is_empty() && !phone.is_empty() && candidates.iter().any(|c| normalize_phone_candidates(&phone).contains(c)))
        {
            let clean_name = if fname.trim().is_empty() { cid.clone() } else { fname.trim().to_string() };
            return Some((cid, clean_name));
        }
    }
    if (trimmed.starts_with('-') && trimmed[1..].chars().all(|c| c.is_ascii_digit()))
        || (trimmed.chars().all(|c| c.is_ascii_digit()) && !looks_like_phone_number(trimmed))
    {
        return Some((trimmed.to_string(), trimmed.to_string()));
    }
    None
}

fn extract_row_user_label(row: &Map<String, Value>, idx: usize) -> String {
    for key in ["user_name", "nama", "customer", "name"] {
        if let Some(v) = row.iter().find(|(k, _)| k.eq_ignore_ascii_case(key)).map(|(_, v)| db_drivers::json_scalar_to_string(v)) {
            if !v.trim().is_empty() {
                return v.trim().to_string();
            }
        }
    }
    format!("Row {}", idx + 1)
}

pub async fn resolve_recipient_targets(
    pg: &PgPool,
    bot_id: &str,
    recipient_mode: &str,
    master_ids: &[String],
    row: &Map<String, Value>,
    phone_col: &str,
    row_idx: usize,
) -> Vec<RecipientTarget> {
    let rows = sqlx::query(
        "SELECT id, chat_id, COALESCE(first_name,'') || ' ' || COALESCE(last_name,'') AS full_name, phone_number FROM telegram_contacts WHERE bot_id = $1 AND is_active = TRUE",
    )
    .bind(bot_id)
    .fetch_all(pg)
    .await
    .unwrap_or_default();

    let find_contact = |needle: &str| -> Option<(String, String, String)> {
        let t = needle.trim();
        let digits: String = t.chars().filter(|c| c.is_ascii_digit()).collect();
        let cands = normalize_phone_candidates(&digits);
        for r in &rows {
            let id: String = r.try_get("id").unwrap_or_default();
            let cid: String = r.try_get("chat_id").unwrap_or_default();
            let phone: String = r.try_get::<Option<String>, _>("phone_number").ok().flatten().unwrap_or_default();
            let fname: String = r.try_get::<Option<String>, _>("full_name").ok().flatten().unwrap_or_default();
            if id == t
                || cid == t
                || (!cands.is_empty() && !phone.is_empty() && cands.iter().any(|c| normalize_phone_candidates(&phone).contains(c)))
            {
                let disp = if fname.trim().is_empty() { cid.clone() } else { fname.trim().to_string() };
                return Some((cid, disp, phone));
            }
        }
        None
    };

    if recipient_mode.eq_ignore_ascii_case("DYNAMIC_COLUMN") {
        let raw_val = row
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(phone_col))
            .map(|(_, v)| db_drivers::json_scalar_to_string(v))
            .unwrap_or_default();
        let user_label = extract_row_user_label(row, row_idx);
        let parts: Vec<String> = raw_val
            .split(|c: char| c == ',' || c == ';' || c.is_whitespace())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        if parts.is_empty() {
            return vec![RecipientTarget {
                chat_id: None,
                name: user_label,
                phone: "-".into(),
                error: Some("Nomor HP kosong di data view".into()),
            }];
        }
        return parts
            .into_iter()
            .map(|p| {
                if let Some((cid, cname, cphone)) = find_contact(&p) {
                    RecipientTarget {
                        chat_id: Some(cid),
                        name: if cname.is_empty() { user_label.clone() } else { cname },
                        phone: if cphone.is_empty() { p } else { cphone },
                        error: None,
                    }
                } else if (p.starts_with('-') && p[1..].chars().all(|c| c.is_ascii_digit()))
                    || (p.chars().all(|c| c.is_ascii_digit()) && !looks_like_phone_number(&p))
                {
                    RecipientTarget {
                        chat_id: Some(p.clone()),
                        name: user_label.clone(),
                        phone: p,
                        error: None,
                    }
                } else {
                    RecipientTarget {
                        chat_id: None,
                        name: user_label.clone(),
                        phone: p,
                        error: Some("Belum klik START pada bot Telegram ini".into()),
                    }
                }
            })
            .collect();
    }

    if master_ids.is_empty() {
        return vec![RecipientTarget {
            chat_id: None,
            name: "Master Mode".into(),
            phone: "-".into(),
            error: Some("Tidak ada penerima master yang dipilih".into()),
        }];
    }
    master_ids
        .iter()
        .map(|m| {
            let t = m.trim();
            if let Some((cid, cname, cphone)) = find_contact(t) {
                RecipientTarget {
                    chat_id: Some(cid),
                    name: cname,
                    phone: if cphone.is_empty() { "-".into() } else { cphone },
                    error: None,
                }
            } else if (t.starts_with('-') && t[1..].chars().all(|c| c.is_ascii_digit()))
                || (t.chars().all(|c| c.is_ascii_digit()) && !looks_like_phone_number(t))
            {
                RecipientTarget {
                    chat_id: Some(t.to_string()),
                    name: format!("Direct: {t}"),
                    phone: "-".into(),
                    error: None,
                }
            } else {
                RecipientTarget {
                    chat_id: None,
                    name: format!("Master ({t})"),
                    phone: t.to_string(),
                    error: Some("Belum klik START pada bot Telegram ini".into()),
                }
            }
        })
        .collect()
}

#[derive(Clone, Debug)]
pub struct SendExecutionRequest {
    pub bot_id: String,
    pub connection_id: String,
    pub sql_query: String,
    pub template_message: String,
    pub recipient_mode: String,
    pub master_recipient_ids: Vec<String>,
    pub phone_column_name: String,
    pub max_rows: usize,
    pub schedule_id: Option<String>,
    pub schedule_name: Option<String>,
    pub trigger_type: String,
}

pub async fn execute_send_job(
    pg: &PgPool,
    http: &reqwest::Client,
    ssh: &SshTunnelManager,
    limiter: &TelegramRateLimiter,
    redis: Option<&redis::Client>,
    req: SendExecutionRequest,
) -> Result<Value, String> {
    let bot_row = sqlx::query("SELECT id, name, bot_token FROM telegram_bot_configs WHERE id = $1 OR LOWER(name) = LOWER($1) LIMIT 1")
        .bind(&req.bot_id)
        .fetch_optional(pg)
        .await
        .map_err(|e| format!("{e}"))?
        .ok_or_else(|| format!("Bot '{}' not found", req.bot_id))?;
    let bot_id: String = bot_row.try_get("id").unwrap_or_default();
    let bot_name: String = bot_row.try_get("name").unwrap_or_default();
    let bot_token: String = bot_row.try_get("bot_token").unwrap_or_default();

    let spec = db_drivers::load_conn_spec_by_id(pg, &req.connection_id).await?;
    let (_, mut rows) = db_drivers::execute_query_rows(&spec, ssh, &req.sql_query).await?;
    if rows.len() > req.max_rows.max(1) {
        rows.truncate(req.max_rows.max(1));
    }

    let execution_id = Uuid::new_v4().to_string();
    let mut sent = 0i32;
    let mut failed = 0i32;
    let mut details = Vec::new();
    let mut last_recipient = String::new();
    let mut last_phone = String::new();
    let mut last_msg = String::new();

    let mut any_queued = false;
    for (idx, row) in rows.iter().enumerate() {
        let msg = render_telegram_template(&req.template_message, row);
        last_msg = msg.clone();

        let targets = resolve_recipient_targets(
            pg,
            &bot_id,
            &req.recipient_mode,
            &req.master_recipient_ids,
            row,
            &req.phone_column_name,
            idx,
        )
        .await;

        for t in targets {
            last_recipient = t.name.clone();
            last_phone = t.phone.clone();
            let Some(chat_id) = t.chat_id else {
                let err_msg = t.error.unwrap_or_else(|| "Belum klik START pada bot Telegram ini".into());
                failed += 1;
                details.push(json!({
                    "row_index": idx,
                    "recipient": t.phone,
                    "status": "GAGAL",
                    "error": err_msg
                }));
                insert_telegram_log(
                    pg,
                    &execution_id,
                    req.schedule_id.as_deref(),
                    req.schedule_name.as_deref(),
                    &bot_id,
                    &bot_name,
                    &req.trigger_type,
                    1,
                    0,
                    1,
                    "GAGAL",
                    &err_msg,
                    &t.name,
                    &t.phone,
                    &msg,
                )
                .await;
                continue;
            };

            let mut queued = false;
            if let Some(rc) = redis {
                let task = json!({
                    "id": Uuid::new_v4().to_string(),
                    "botToken": bot_token,
                    "chatId": chat_id,
                    "message": msg,
                    "executionId": execution_id,
                    "scheduleId": req.schedule_id,
                    "scheduleName": req.schedule_name,
                    "botId": bot_id,
                    "botName": bot_name,
                    "triggerType": req.trigger_type,
                    "recipientName": t.name,
                    "recipientPhone": t.phone,
                    "round": 0,
                    "queuedAt": Utc::now().to_rfc3339(),
                });
                queued = enqueue_telegram_task(rc, &task).await;
            }
            if queued {
                any_queued = true;
                sent += 1;
                details.push(json!({
                    "row_index": idx,
                    "recipient": t.phone,
                    "chat_id": chat_id,
                    "status": "BERHASIL",
                    "error": null
                }));
            } else {
                match send_telegram_message_with_outcome(http, limiter, &bot_token, &chat_id, &msg, 3).await {
                    SendOutcome::Success => {
                        sent += 1;
                        let det = format!("Terkirim ke Telegram (chat_id: {chat_id})");
                        details.push(json!({
                            "row_index": idx,
                            "recipient": t.phone,
                            "chat_id": chat_id,
                            "status": "BERHASIL",
                            "error": null
                        }));
                        insert_telegram_log(
                            pg,
                            &execution_id,
                            req.schedule_id.as_deref(),
                            req.schedule_name.as_deref(),
                            &bot_id,
                            &bot_name,
                            &req.trigger_type,
                            1,
                            1,
                            0,
                            "BERHASIL",
                            &det,
                            &t.name,
                            &t.phone,
                            &msg,
                        )
                        .await;
                    }
                    SendOutcome::RetryableFailure(e) | SendOutcome::PermanentFailure(e) => {
                        failed += 1;
                        details.push(json!({
                            "row_index": idx,
                            "recipient": t.phone,
                            "chat_id": chat_id,
                            "status": "GAGAL",
                            "error": e
                        }));
                        insert_telegram_log(
                            pg,
                            &execution_id,
                            req.schedule_id.as_deref(),
                            req.schedule_name.as_deref(),
                            &bot_id,
                            &bot_name,
                            &req.trigger_type,
                            1,
                            0,
                            1,
                            "GAGAL",
                            &e,
                            &t.name,
                            &t.phone,
                            &msg,
                        )
                        .await;
                    }
                }
            }
        }
    }

    let status = if failed == 0 && sent > 0 {
        "BERHASIL"
    } else if sent > 0 && failed > 0 {
        "PARTIAL"
    } else if rows.is_empty() {
        "BERHASIL"
    } else {
        "GAGAL"
    };

    let mut log_id = execution_id.clone();
    if rows.is_empty() || (!any_queued && sent == 0 && failed == 0) {
        log_id = insert_telegram_log(
            pg,
            &execution_id,
            req.schedule_id.as_deref(),
            req.schedule_name.as_deref(),
            &bot_id,
            &bot_name,
            &req.trigger_type,
            rows.len() as i32,
            0,
            0,
            "BERHASIL",
            "Query dieksekusi berhasil, namun tidak ada baris data (0 baris). Tidak ada pesan yang dikirim.",
            "-",
            "-",
            "-",
        )
        .await;
    }

    Ok(json!({
        "id": log_id,
        "executionId": execution_id,
        "execution_id": execution_id,
        "scheduleId": req.schedule_id,
        "scheduleName": req.schedule_name,
        "botId": bot_id,
        "botName": bot_name,
        "bot_name": bot_name,
        "database": spec.database,
        "triggerType": req.trigger_type,
        "totalRows": rows.len(),
        "total_rows": rows.len(),
        "messagesSent": sent,
        "messages_sent": sent,
        "messagesFailed": failed,
        "messages_failed": failed,
        "status": status,
        "success": failed == 0,
        "details": details,
        "recipientName": last_recipient,
        "recipientPhone": last_phone,
        "messageText": last_msg,
    }))
}

