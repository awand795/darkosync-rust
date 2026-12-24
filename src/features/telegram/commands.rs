use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
    Json,
};
use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{PgPool, Row};
use std::collections::HashSet;
use uuid::Uuid;

use crate::features::AppState;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramBotCommandDto {
    #[serde(default)]
    pub id: String,
    pub bot_id: String,
    pub watcher_id: Option<String>,
    pub command: String,
    pub description: String,
    pub connection_id: Option<String>,
    pub sql_query: String,
    pub template_message: Option<String>,
    pub allowed_chat_ids: Option<String>,
    #[serde(default = "default_true")]
    pub active: bool,
    pub created_at: Option<NaiveDateTime>,
    pub updated_at: Option<NaiveDateTime>,
}

fn default_true() -> bool {
    true
}

pub fn normalize_command_name(raw: &str) -> String {
    raw.trim()
        .trim_start_matches('/')
        .to_lowercase()
        .chars()
        .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == '_')
        .take(32)
        .collect()
}

pub fn parse_allowed_chat_ids(raw: Option<&str>) -> Vec<String> {
    raw.unwrap_or("")
        .split(|c: char| c == ',' || c == ';' || c.is_whitespace())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect()
}

fn row_to_command(r: &sqlx::postgres::PgRow) -> TelegramBotCommandDto {
    TelegramBotCommandDto {
        id: r.try_get("id").unwrap_or_default(),
        bot_id: r.try_get("bot_id").unwrap_or_default(),
        watcher_id: r.try_get("watcher_id").ok().flatten(),
        command: r.try_get("command").unwrap_or_default(),
        description: r.try_get("description").unwrap_or_default(),
        connection_id: r.try_get("connection_id").ok().flatten(),
        sql_query: r.try_get("sql_query").unwrap_or_default(),
        template_message: r.try_get("template_message").ok().flatten(),
        allowed_chat_ids: r.try_get("allowed_chat_ids").ok().flatten(),
        active: r.try_get("is_active").unwrap_or(true),
        created_at: r.try_get("created_at").ok().flatten(),
        updated_at: r.try_get("updated_at").ok().flatten(),
    }
}

pub async fn sync_bot_commands_for_bot(pg: &PgPool, http: &reqwest::Client, bot_id: &str) {
    let Ok(Some(bot_row)) = sqlx::query("SELECT bot_token FROM telegram_bot_configs WHERE id = $1 LIMIT 1")
        .bind(bot_id)
        .fetch_optional(pg)
        .await
    else {
        return;
    };
    let bot_token: String = bot_row.try_get("bot_token").unwrap_or_default();
    if bot_token.trim().is_empty() {
        return;
    }

    let custom_rows = sqlx::query(
        "SELECT command, description, allowed_chat_ids FROM telegram_bot_commands WHERE bot_id = $1 AND is_active = TRUE ORDER BY command ASC",
    )
    .bind(bot_id)
    .fetch_all(pg)
    .await
    .unwrap_or_default();

    let base_cmds = vec![
        json!({ "command": "start", "description": "Daftar / verifikasi email OTP atau cek info akun" }),
        json!({ "command": "setting", "description": "Pengaturan notifikasi, email, nomor HP & bahasa" }),
        json!({ "command": "language", "description": "Pilih bahasa bot (Indonesia / English)" }),
        json!({ "command": "unregister", "description": "Nonaktifkan / hapus registrasi notifikasi" }),
        json!({ "command": "help", "description": "Panduan penggunaan & daftar perintah bot" }),
    ];

    let mut default_cmds = base_cmds.clone();
    let mut restricted_users: HashSet<String> = HashSet::new();
    let mut parsed_customs: Vec<(String, String, Vec<String>)> = Vec::new();

    for r in &custom_rows {
        let cmd = normalize_command_name(&r.try_get::<String, _>("command").unwrap_or_default());
        let desc: String = r.try_get("description").unwrap_or_default();
        let desc_clean = if desc.trim().is_empty() {
            format!("Jalankan /{cmd}")
        } else {
            desc.trim().chars().take(250).collect()
        };
        if cmd.is_empty() {
            continue;
        }
        let allowed_raw: Option<String> = r.try_get("allowed_chat_ids").ok().flatten();
        let allowed = parse_allowed_chat_ids(allowed_raw.as_deref());
        if allowed.is_empty() {
            default_cmds.push(json!({ "command": cmd, "description": desc_clean }));
        } else {
            for cid in &allowed {
                restricted_users.insert(cid.clone());
            }
        }
        parsed_customs.push((cmd, desc_clean, allowed));
    }

    let url = format!("https://api.telegram.org/bot{bot_token}/setMyCommands");
    let _ = http.post(&url).json(&json!({ "commands": default_cmds })).send().await;

    for cid_str in restricted_users {
        let Ok(cid_num) = cid_str.parse::<i64>() else { continue };
        let mut user_cmds = base_cmds.clone();
        for (cmd, desc, allowed) in &parsed_customs {
            if allowed.is_empty() || allowed.iter().any(|a| a == &cid_str) {
                user_cmds.push(json!({ "command": cmd, "description": desc }));
            }
        }
        let payload = json!({
            "commands": user_cmds,
            "scope": { "type": "chat", "chat_id": cid_num }
        });
        let _ = http.post(&url).json(&payload).send().await;
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct CommandsQuery {
    bot_id: Option<String>,
    watcher_id: Option<String>,
}

pub(super) async fn list_commands(
    State(state): State<AppState>,
    Query(q): Query<CommandsQuery>,
) -> impl IntoResponse {
    let rows = sqlx::query(
        r#"
        SELECT * FROM telegram_bot_commands
        WHERE ($1 = '' OR bot_id = $1)
          AND ($2 = '' OR watcher_id = $2)
        ORDER BY command ASC
        "#,
    )
    .bind(q.bot_id.as_deref().unwrap_or("").trim())
    .bind(q.watcher_id.as_deref().unwrap_or("").trim())
    .fetch_all(&state.pg)
    .await
    .unwrap_or_default();

    Json(rows.iter().map(row_to_command).collect::<Vec<_>>())
}

pub(super) async fn create_command(
    State(state): State<AppState>,
    Json(mut body): Json<TelegramBotCommandDto>,
) -> impl IntoResponse {
    body.command = normalize_command_name(&body.command);
    if body.bot_id.trim().is_empty() || body.command.is_empty() || body.sql_query.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "botId, command (huruf kecil/angka/_), dan sqlQuery wajib diisi" })),
        )
            .into_response();
    }
    if matches!(
        body.command.as_str(),
        "start" | "setting" | "language" | "languange" | "unregister" | "help" | "resend" | "cancel"
    ) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("Command /{} adalah command bawaan sistem.", body.command) })),
        )
            .into_response();
    }
    if body.id.trim().is_empty() {
        body.id = format!("tgc-{}", &Uuid::new_v4().to_string()[..8]);
    }
    let tpl = body
        .template_message
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("{{pesan}}");
    let desc = if body.description.trim().is_empty() {
        format!("Jalankan /{}", body.command)
    } else {
        body.description.trim().to_string()
    };

    match sqlx::query(
        r#"
        INSERT INTO telegram_bot_commands (
            id, bot_id, watcher_id, command, description, connection_id,
            sql_query, template_message, allowed_chat_ids, is_active, updated_at
        )
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,CURRENT_TIMESTAMP)
        RETURNING *
        "#,
    )
    .bind(&body.id)
    .bind(body.bot_id.trim())
    .bind(body.watcher_id.as_deref().map(str::trim).filter(|s| !s.is_empty()))
    .bind(&body.command)
    .bind(&desc)
    .bind(body.connection_id.as_deref().map(str::trim).filter(|s| !s.is_empty()))
    .bind(&body.sql_query)
    .bind(tpl)
    .bind(body.allowed_chat_ids.as_deref().map(str::trim).filter(|s| !s.is_empty()))
    .bind(body.active)
    .fetch_one(&state.pg)
    .await
    {
        Ok(r) => {
            let dto = row_to_command(&r);
            let pg = state.pg.clone();
            let http = state.http.clone();
            let bid = dto.bot_id.clone();
            tokio::spawn(async move {
                sync_bot_commands_for_bot(&pg, &http, &bid).await;
            });
            Json(dto).into_response()
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("{e}") })),
        )
            .into_response(),
    }
}

pub(super) async fn update_command(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(mut body): Json<TelegramBotCommandDto>,
) -> impl IntoResponse {
    body.command = normalize_command_name(&body.command);
    if body.command.is_empty() || body.sql_query.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "command dan sqlQuery wajib diisi" })),
        )
            .into_response();
    }
    let tpl = body
        .template_message
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("{{pesan}}");
    let desc = if body.description.trim().is_empty() {
        format!("Jalankan /{}", body.command)
    } else {
        body.description.trim().to_string()
    };

    match sqlx::query(
        r#"
        UPDATE telegram_bot_commands SET
            command = $2,
            description = $3,
            connection_id = $4,
            sql_query = $5,
            template_message = $6,
            allowed_chat_ids = $7,
            is_active = $8,
            updated_at = CURRENT_TIMESTAMP
        WHERE id = $1
        RETURNING *
        "#,
    )
    .bind(&id)
    .bind(&body.command)
    .bind(&desc)
    .bind(body.connection_id.as_deref().map(str::trim).filter(|s| !s.is_empty()))
    .bind(&body.sql_query)
    .bind(tpl)
    .bind(body.allowed_chat_ids.as_deref().map(str::trim).filter(|s| !s.is_empty()))
    .bind(body.active)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(r)) => {
            let dto = row_to_command(&r);
            let pg = state.pg.clone();
            let http = state.http.clone();
            let bid = dto.bot_id.clone();
            tokio::spawn(async move {
                sync_bot_commands_for_bot(&pg, &http, &bid).await;
            });
            Json(dto).into_response()
        }
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": format!("{e}") })),
        )
            .into_response(),
    }
}

pub(super) async fn delete_command(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let bid_opt: Option<String> = sqlx::query_scalar(
        "DELETE FROM telegram_bot_commands WHERE id = $1 RETURNING bot_id",
    )
    .bind(&id)
    .fetch_optional(&state.pg)
    .await
    .ok()
    .flatten();

    if let Some(bid) = bid_opt {
        let pg = state.pg.clone();
        let http = state.http.clone();
        tokio::spawn(async move {
            sync_bot_commands_for_bot(&pg, &http, &bid).await;
        });
    }
    Json(json!({ "success": true }))
}

pub(super) async fn sync_commands_now(
    State(state): State<AppState>,
    Path(bot_id): Path<String>,
) -> impl IntoResponse {
    sync_bot_commands_for_bot(&state.pg, &state.http, &bot_id).await;
    Json(json!({ "success": true, "message": "Menu command berhasil disinkronkan ke Telegram." }))
}
