use axum::{extract::{Path, State}, http::StatusCode, response::IntoResponse, Json};
use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::{PgPool, Row};
use crate::features::AppState;

pub struct AuthAppRow {
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub allowed_roles: String,
    pub access_token_ttl_minutes: i32,
    pub refresh_token_ttl_days: i32,
    pub is_active: bool,
    pub created_at: Option<NaiveDateTime>,
    pub updated_at: Option<NaiveDateTime>,
}

pub(crate) fn auth_app_to_json(a: &AuthAppRow) -> Value {
    let roles_list: Vec<&str> = a
        .allowed_roles
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    json!({
        "id": a.id,
        "name": a.name,
        "description": a.description,
        "allowedRoles": a.allowed_roles,
        "allowedRolesList": roles_list,
        "accessTokenTtlMinutes": a.access_token_ttl_minutes,
        "refreshTokenTtlDays": a.refresh_token_ttl_days,
        "isActive": a.is_active,
        "createdAt": a.created_at,
        "updatedAt": a.updated_at
    })
}

pub(crate) async fn load_auth_app(pg: &PgPool, app_id: &str) -> Result<AuthAppRow, (StatusCode, Json<Value>)> {
    match sqlx::query_as::<_, AuthAppRow>(
        "SELECT id, name, description, allowed_roles, access_token_ttl_minutes, refresh_token_ttl_days, is_active, created_at, updated_at FROM sch_sync.auth_apps WHERE LOWER(id) = LOWER($1)",
    )
    .bind(app_id.trim())
    .fetch_optional(pg)
    .await
    {
        Ok(Some(a)) => Ok(a),
        Ok(None) => Err((
            StatusCode::NOT_FOUND,
            Json(json!({ "success": false, "error": format!("Auth App '{app_id}' tidak ditemukan") })),
        )),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "success": false, "error": e.to_string() })),
        )),
    }
}

pub(crate) async fn list_auth_apps(State(state): State<AppState>) -> impl IntoResponse {
    match sqlx::query_as::<_, AuthAppRow>(
        "SELECT id, name, description, allowed_roles, access_token_ttl_minutes, refresh_token_ttl_days, is_active, created_at, updated_at FROM sch_sync.auth_apps ORDER BY created_at ASC",
    )
    .fetch_all(&state.pg)
    .await
    {
        Ok(rows) => {
            let list: Vec<Value> = rows.iter().map(auth_app_to_json).collect();
            (StatusCode::OK, Json(json!(list)))
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "error": e.to_string() }))),
    }
}

pub(crate) async fn get_auth_app(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    match load_auth_app(&state.pg, &id).await {
        Ok(app) => (StatusCode::OK, Json(auth_app_to_json(&app))),
        Err(err) => err,
    }
}

pub(crate) fn slugify(raw: &str) -> String {
    let mut s: String = raw
        .trim()
        .to_ascii_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    while s.contains("--") {
        s = s.replace("--", "-");
    }
    s.trim_matches('-').to_string()
}

pub(crate) async fn upsert_auth_app(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let name = body.get("name").and_then(|v| v.as_str()).unwrap_or("").trim().to_string();
    if name.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "error": "Nama Auth App wajib diisi" })),
        );
    }
    let raw_id = body.get("id").and_then(|v| v.as_str()).unwrap_or("").trim();
    let id = if raw_id.is_empty() { slugify(&name) } else { slugify(raw_id) };
    if id.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "error": "ID Auth App tidak valid" })),
        );
    }
    let desc = body.get("description").and_then(|v| v.as_str()).unwrap_or("").to_string();
    let roles = body
        .get("allowedRoles")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("CUSTOMER,SECURITY,SA,FOREMAN,MEKANIK,WAREHOUSE,ADMIN_INVOICE,ADMIN")
        .to_ascii_uppercase();
    let attl = body.get("accessTokenTtlMinutes").and_then(|v| v.as_i64()).unwrap_or(15).max(1) as i32;
    let rttl = body.get("refreshTokenTtlDays").and_then(|v| v.as_i64()).unwrap_or(30).max(1) as i32;
    let active = body.get("isActive").and_then(|v| v.as_bool()).unwrap_or(true);

    match sqlx::query_as::<_, AuthAppRow>(
        r#"
        INSERT INTO sch_sync.auth_apps (id, name, description, allowed_roles, access_token_ttl_minutes, refresh_token_ttl_days, is_active)
        VALUES ($1,$2,$3,$4,$5,$6,$7)
        ON CONFLICT (id) DO UPDATE SET
            name = EXCLUDED.name,
            description = EXCLUDED.description,
            allowed_roles = EXCLUDED.allowed_roles,
            access_token_ttl_minutes = EXCLUDED.access_token_ttl_minutes,
            refresh_token_ttl_days = EXCLUDED.refresh_token_ttl_days,
            is_active = EXCLUDED.is_active,
            updated_at = NOW()
        RETURNING id, name, description, allowed_roles, access_token_ttl_minutes, refresh_token_ttl_days, is_active, created_at, updated_at
        "#,
    )
    .bind(&id)
    .bind(&name)
    .bind(&desc)
    .bind(&roles)
    .bind(attl)
    .bind(rttl)
    .bind(active)
    .fetch_one(&state.pg)
    .await
    {
        Ok(row) => (StatusCode::OK, Json(auth_app_to_json(&row))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "error": e.to_string() }))),
    }
}

pub(crate) async fn delete_auth_app(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    match sqlx::query("DELETE FROM sch_sync.auth_apps WHERE LOWER(id) = LOWER($1)")
        .bind(&id)
        .execute(&state.pg)
        .await
    {
        Ok(res) if res.rows_affected() > 0 => {
            (StatusCode::OK, Json(json!({ "success": true, "message": "Auth App deleted" })))
        }
        Ok(_) => (StatusCode::NOT_FOUND, Json(json!({ "success": false, "error": "Not found" }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "success": false, "error": e.to_string() }))),
    }
}

// â”€â”€ Auth Controllers â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

