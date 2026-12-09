use axum::{extract::{Path, State}, http::StatusCode, response::IntoResponse, Json};
use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{PgPool, Row};
use uuid::Uuid;
use crate::features::AppState;

// ── Shared Notification Helper ──────────────────────────────────────────────

pub fn escape_html(s: &str) -> String {
    s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

pub fn html_to_discord_md(html: &str) -> String {
    let mut s = html
        .replace("<b>", "**")
        .replace("</b>", "**")
        .replace("<strong>", "**")
        .replace("</strong>", "**")
        .replace("<i>", "*")
        .replace("</i>", "*")
        .replace("<em>", "*")
        .replace("</em>", "*")
        .replace("<u>", "__")
        .replace("</u>", "__")
        .replace("<s>", "~~")
        .replace("</s>", "~~")
        .replace("<strike>", "~~")
        .replace("</strike>", "~~")
        .replace("<del>", "~~")
        .replace("</del>", "~~")
        .replace("<code>", "`")
        .replace("</code>", "`")
        .replace("<pre>", "```\n")
        .replace("</pre>", "\n```")
        .replace("<br>", "\n")
        .replace("<br/>", "\n")
        .replace("<br />", "\n")
        .replace("</p>", "\n")
        .replace("<p>", "")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&amp;", "&");
    if s.chars().count() > 1900 {
        let mut cut: String = s.chars().take(1850).collect();
        let fence_count = cut.matches("```").count();
        if fence_count % 2 == 1 {
            cut.push_str("\n```");
        }
        s = format!("{cut}...\n*(truncated)*");
    }
    s
}

pub async fn send_notification_to_channels(
    pg: &PgPool,
    http: &reqwest::Client,
    channel_ids_csv: &str,
    html_msg: &str,
    md_msg: &str,
) -> Result<usize, String> {
    let ids: Vec<&str> = channel_ids_csv
        .split(|c: char| c == ',' || c == ';' || c == '\n')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if ids.is_empty() {
        return Ok(0);
    }

    let mut sent = 0usize;
    for cid in ids {
        let row_opt = sqlx::query(
            "SELECT type, bot_token, chat_id, webhook_url FROM notification_channels WHERE id = $1",
        )
        .bind(cid)
        .fetch_optional(pg)
        .await
        .map_err(|e| format!("{e}"))?;

        let Some(row) = row_opt else { continue };
        let ctype: String = row.try_get("type").unwrap_or_default();
        if ctype.eq_ignore_ascii_case("TELEGRAM") {
            let token: String = row.try_get::<Option<String>, _>("bot_token").ok().flatten().unwrap_or_default();
            let chat_id: String = row.try_get::<Option<String>, _>("chat_id").ok().flatten().unwrap_or_default();
            if !token.is_empty() && !chat_id.is_empty() {
                let url = format!("https://api.telegram.org/bot{token}/sendMessage");
                let res = http
                    .post(&url)
                    .json(&json!({
                        "chat_id": chat_id,
                        "text": html_msg,
                        "parse_mode": "HTML"
                    }))
                    .send()
                    .await
                    .map_err(|e| format!("Telegram send error: {e}"))?;
                if res.status().is_success() {
                    sent += 1;
                }
            }
        } else if ctype.eq_ignore_ascii_case("DISCORD") {
            let webhook: String = row.try_get::<Option<String>, _>("webhook_url").ok().flatten().unwrap_or_default();
            if !webhook.is_empty() {
                let text: String = if md_msg.chars().count() > 1950 {
                    let mut cut: String = md_msg.chars().take(1900).collect();
                    if cut.matches("```").count() % 2 == 1 {
                        cut.push_str("\n```");
                    }
                    format!("{cut}...")
                } else {
                    md_msg.to_string()
                };
                let res = http
                    .post(&webhook)
                    .json(&json!({ "content": text }))
                    .send()
                    .await
                    .map_err(|e| format!("Discord send error: {e}"))?;
                if res.status().is_success() {
                    sent += 1;
                }
            }
        }
    }
    Ok(sent)
}

// â”€â”€ Notification Channels â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

#[derive(Clone, Debug, Serialize, Deserialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct NotificationChannelDto {
    #[serde(default)]
    pub id: String,
    pub name: String,
    #[serde(rename = "type")]
    #[sqlx(rename = "type")]
    pub channel_type: String,
    pub bot_token: Option<String>,
    pub chat_id: Option<String>,
    pub webhook_url: Option<String>,
    pub created_at: Option<NaiveDateTime>,
}

pub(super) async fn list_channels(State(state): State<AppState>) -> impl IntoResponse {
    match sqlx::query_as::<_, NotificationChannelDto>(
        "SELECT id, name, type, bot_token, chat_id, webhook_url, created_at FROM notification_channels ORDER BY created_at DESC",
    )
    .fetch_all(&state.pg)
    .await
    {
        Ok(rows) => (StatusCode::OK, Json(json!(rows))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn create_channel(
    State(state): State<AppState>,
    Json(mut body): Json<NotificationChannelDto>,
) -> impl IntoResponse {
    if body.id.trim().is_empty() {
        body.id = Uuid::new_v4().to_string();
    }
    match sqlx::query_as::<_, NotificationChannelDto>(
        r#"
        INSERT INTO notification_channels (id, name, type, bot_token, chat_id, webhook_url)
        VALUES ($1,$2,$3,$4,$5,$6)
        RETURNING id, name, type, bot_token, chat_id, webhook_url, created_at
        "#,
    )
    .bind(&body.id)
    .bind(&body.name)
    .bind(&body.channel_type)
    .bind(&body.bot_token)
    .bind(&body.chat_id)
    .bind(&body.webhook_url)
    .fetch_one(&state.pg)
    .await
    {
        Ok(saved) => (StatusCode::OK, Json(json!(saved))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn update_channel(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<NotificationChannelDto>,
) -> impl IntoResponse {
    match sqlx::query_as::<_, NotificationChannelDto>(
        r#"
        UPDATE notification_channels
        SET name = $2, type = $3, bot_token = $4, chat_id = $5, webhook_url = $6
        WHERE id = $1
        RETURNING id, name, type, bot_token, chat_id, webhook_url, created_at
        "#,
    )
    .bind(&id)
    .bind(&body.name)
    .bind(&body.channel_type)
    .bind(&body.bot_token)
    .bind(&body.chat_id)
    .bind(&body.webhook_url)
    .fetch_one(&state.pg)
    .await
    {
        Ok(saved) => (StatusCode::OK, Json(json!(saved))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn delete_channel(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM notification_channels WHERE id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await;
    StatusCode::OK
}

