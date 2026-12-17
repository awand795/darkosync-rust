use axum::{extract::{Path, Query, State}, http::StatusCode, response::IntoResponse, Json};
use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::Row;
use uuid::Uuid;
use crate::features::AppState;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramBotDto {
    #[serde(default)]
    pub id: String,
    pub name: String,
    pub bot_token: String,
    pub bot_username: Option<String>,
    #[serde(default = "default_true", alias = "isPollingActive")]
    pub polling_active: bool,
    pub created_at: Option<NaiveDateTime>,
    pub updated_at: Option<NaiveDateTime>,
}

pub fn default_true() -> bool { true }
pub fn row_to_bot(r: &sqlx::postgres::PgRow) -> TelegramBotDto {
    TelegramBotDto {
        id: r.try_get("id").unwrap_or_default(),
        name: r.try_get("name").unwrap_or_default(),
        bot_token: r.try_get("bot_token").unwrap_or_default(),
        bot_username: r.try_get("bot_username").ok().flatten(),
        polling_active: r.try_get("is_polling_active").unwrap_or(true),
        created_at: r.try_get("created_at").ok().flatten(),
        updated_at: r.try_get("updated_at").ok().flatten(),
    }
}

pub fn row_to_contact(r: &sqlx::postgres::PgRow) -> Value {
    json!({
        "id": r.try_get::<String, _>("id").unwrap_or_default(),
        "botId": r.try_get::<String, _>("bot_id").unwrap_or_default(),
        "chatId": r.try_get::<String, _>("chat_id").unwrap_or_default(),
        "phoneNumber": r.try_get::<Option<String>, _>("phone_number").ok().flatten(),
        "email": r.try_get::<Option<String>, _>("email").ok().flatten(),
        "emailVerified": r.try_get::<Option<bool>, _>("email_verified").ok().flatten().unwrap_or(false),
        "firstName": r.try_get::<Option<String>, _>("first_name").ok().flatten(),
        "lastName": r.try_get::<Option<String>, _>("last_name").ok().flatten(),
        "username": r.try_get::<Option<String>, _>("username").ok().flatten(),
        "active": r.try_get::<bool, _>("is_active").unwrap_or(true),
        "registeredAt": r.try_get::<Option<NaiveDateTime>, _>("registered_at").ok().flatten(),
        "updatedAt": r.try_get::<Option<NaiveDateTime>, _>("updated_at").ok().flatten(),
    })
}

pub(super) async fn list_bots(State(state): State<AppState>) -> impl IntoResponse {
    let rows = sqlx::query("SELECT * FROM telegram_bot_configs ORDER BY created_at ASC")
        .fetch_all(&state.pg)
        .await
        .unwrap_or_default();
    Json(rows.iter().map(row_to_bot).collect::<Vec<_>>())
}

async fn fetch_bot_info(http: &reqwest::Client, bot_token: &str) -> Result<Value, String> {
    let url = format!("https://api.telegram.org/bot{bot_token}/getMe");
    let resp = http.get(&url).send().await.map_err(|e| format!("{e}"))?;
    let val: Value = resp.json().await.map_err(|e| format!("{e}"))?;
    if val["ok"].as_bool() == Some(true) {
        Ok(val["result"].clone())
    } else {
        Err(val["description"].as_str().unwrap_or("Invalid bot token").to_string())
    }
}

pub(super) async fn create_bot(State(state): State<AppState>, Json(mut body): Json<TelegramBotDto>) -> impl IntoResponse {
    if body.bot_token.trim().is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": "Bot Token is required" }))).into_response();
    }
    if body.id.trim().is_empty() {
        body.id = Uuid::new_v4().to_string();
    }
    if body.bot_username.as_deref().unwrap_or("").trim().is_empty() {
        if let Ok(info) = fetch_bot_info(&state.http, body.bot_token.trim()).await {
            body.bot_username = info["username"].as_str().map(str::to_string);
        }
    }
    match sqlx::query(
        "INSERT INTO telegram_bot_configs (id, name, bot_token, bot_username, is_polling_active, created_at, updated_at) VALUES ($1,$2,$3,$4,$5,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP) RETURNING *",
    )
    .bind(&body.id)
    .bind(&body.name)
    .bind(body.bot_token.trim())
    .bind(&body.bot_username)
    .bind(body.polling_active)
    .fetch_one(&state.pg)
    .await
    {
        Ok(r) => Json(row_to_bot(&r)).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn update_bot(State(state): State<AppState>, Path(id): Path<String>, Json(body): Json<TelegramBotDto>) -> impl IntoResponse {
    match sqlx::query(
        "UPDATE telegram_bot_configs SET name=$2, bot_token=$3, bot_username=$4, is_polling_active=$5, updated_at=CURRENT_TIMESTAMP WHERE id=$1 RETURNING *",
    )
    .bind(&id)
    .bind(&body.name)
    .bind(body.bot_token.trim())
    .bind(&body.bot_username)
    .bind(body.polling_active)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(r)) => Json(row_to_bot(&r)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn test_bot_token(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let tok = body["botToken"].as_str().unwrap_or("").trim();
    if tok.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "message": "botToken is required" }))).into_response();
    }
    match fetch_bot_info(&state.http, tok).await {
        Ok(info) => Json(json!({
            "success": true,
            "info": {
                "id": info["id"],
                "firstName": info["first_name"],
                "username": info["username"],
                "canJoinGroups": info["can_join_groups"]
            }
        })).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "message": e }))).into_response(),
    }
}

pub(super) async fn toggle_bot_polling(State(state): State<AppState>, Path(id): Path<String>, Json(body): Json<Value>) -> impl IntoResponse {
    let active = body["active"].as_bool().unwrap_or(true);
    let _ = sqlx::query("UPDATE telegram_bot_configs SET is_polling_active = $2, updated_at = CURRENT_TIMESTAMP WHERE id = $1")
        .bind(&id)
        .bind(active)
        .execute(&state.pg)
        .await;
    Json(json!({ "success": true, "active": active }))
}

pub(super) async fn delete_bot(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM telegram_bot_configs WHERE id = $1").bind(&id).execute(&state.pg).await;
    Json(json!({ "success": true }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ContactsQuery {
    bot_id: Option<String>,
    active_only: Option<bool>,
}

pub(super) async fn list_contacts(State(state): State<AppState>, Query(q): Query<ContactsQuery>) -> impl IntoResponse {
    let rows = if let Some(bid) = q.bot_id.as_deref().filter(|s| !s.trim().is_empty()) {
        sqlx::query("SELECT * FROM telegram_contacts WHERE bot_id = $1 ORDER BY registered_at DESC")
            .bind(bid)
            .fetch_all(&state.pg)
            .await
    } else {
        sqlx::query("SELECT * FROM telegram_contacts ORDER BY registered_at DESC")
            .fetch_all(&state.pg)
            .await
    }
    .unwrap_or_default();
    Json(rows.iter().filter(|r| {
        !(q.active_only == Some(true) && !r.try_get::<bool, _>("is_active").unwrap_or(true))
    }).map(row_to_contact).collect::<Vec<_>>())
}

pub(super) async fn upsert_contact(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let bot_id = body["botId"].as_str().unwrap_or("").trim();
    let chat_id = body["chatId"].as_str().unwrap_or("").trim();
    if bot_id.is_empty() || chat_id.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": "botId and chatId are required" }))).into_response();
    }
    let id = body["id"].as_str().filter(|s| !s.is_empty()).map(str::to_string).unwrap_or_else(|| Uuid::new_v4().to_string());
    let active = body["active"].as_bool().unwrap_or(true);
    let email_opt = body["email"].as_str().map(str::trim).filter(|s| !s.is_empty()).map(|s| s.to_lowercase());
    let email_verified = email_opt.is_some();
    match sqlx::query(
        r#"
        INSERT INTO telegram_contacts (id, bot_id, chat_id, phone_number, email, email_verified, first_name, last_name, username, is_active, registered_at, updated_at)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,CURRENT_TIMESTAMP,CURRENT_TIMESTAMP)
        ON CONFLICT (bot_id, chat_id) DO UPDATE SET
            phone_number = COALESCE(EXCLUDED.phone_number, telegram_contacts.phone_number),
            email = COALESCE(EXCLUDED.email, telegram_contacts.email),
            email_verified = CASE WHEN EXCLUDED.email IS NOT NULL THEN TRUE ELSE telegram_contacts.email_verified END,
            first_name = COALESCE(EXCLUDED.first_name, telegram_contacts.first_name),
            last_name = COALESCE(EXCLUDED.last_name, telegram_contacts.last_name),
            username = COALESCE(EXCLUDED.username, telegram_contacts.username),
            updated_at = CURRENT_TIMESTAMP
        RETURNING *
        "#,
    )
    .bind(&id)
    .bind(bot_id)
    .bind(chat_id)
    .bind(body["phoneNumber"].as_str())
    .bind(&email_opt)
    .bind(email_verified)
    .bind(body["firstName"].as_str())
    .bind(body["lastName"].as_str())
    .bind(body["username"].as_str())
    .bind(active)
    .fetch_one(&state.pg)
    .await
    {
        Ok(r) => Json(row_to_contact(&r)).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn update_contact(State(state): State<AppState>, Path(id): Path<String>, Json(body): Json<Value>) -> impl IntoResponse {
    let email_opt = body["email"].as_str().map(str::trim).filter(|s| !s.is_empty()).map(|s| s.to_lowercase());
    match sqlx::query(
        "UPDATE telegram_contacts SET phone_number=$2, email=COALESCE($3, email), email_verified=CASE WHEN $3 IS NOT NULL THEN TRUE ELSE email_verified END, first_name=$4, last_name=$5, updated_at=CURRENT_TIMESTAMP WHERE id=$1 RETURNING *",
    )
    .bind(&id)
    .bind(body["phoneNumber"].as_str())
    .bind(&email_opt)
    .bind(body["firstName"].as_str())
    .bind(body["lastName"].as_str())
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(r)) => Json(row_to_contact(&r)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn toggle_contact(State(state): State<AppState>, Path(id): Path<String>, Json(body): Json<Value>) -> impl IntoResponse {
    let active = body["active"].as_bool().unwrap_or(true);
    let _ = sqlx::query("UPDATE telegram_contacts SET is_active = $2, updated_at = CURRENT_TIMESTAMP WHERE id = $1")
        .bind(&id)
        .bind(active)
        .execute(&state.pg)
        .await;
    Json(json!({ "success": true, "active": active }))
}

pub(super) async fn delete_contact(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM telegram_contacts WHERE id = $1").bind(&id).execute(&state.pg).await;
    Json(json!({ "success": true }))
}

