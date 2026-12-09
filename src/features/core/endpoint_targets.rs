use axum::{extract::{Path, State}, http::StatusCode, response::IntoResponse, Json};
use chrono::NaiveDateTime;
use reqwest::Method;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Instant;
use uuid::Uuid;
use crate::features::AppState;

// â”€â”€ Endpoint Targets â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

#[derive(Clone, Debug, Serialize, Deserialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct EndpointTargetDto {
    #[serde(default)]
    pub id: String,
    pub name: String,
    pub url: String,
    #[serde(default = "def_post")]
    pub method: String,
    pub headers: Option<String>,
    pub description: Option<String>,
    pub created_at: Option<NaiveDateTime>,
    pub updated_at: Option<NaiveDateTime>,
}

fn def_post() -> String {
    "POST".to_string()
}

pub(super) async fn list_targets(State(state): State<AppState>) -> impl IntoResponse {
    match sqlx::query_as::<_, EndpointTargetDto>(
        "SELECT id, name, url, method, headers, description, created_at, updated_at FROM endpoint_targets ORDER BY name ASC",
    )
    .fetch_all(&state.pg)
    .await
    {
        Ok(rows) => (StatusCode::OK, Json(json!(rows))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn get_target(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    match sqlx::query_as::<_, EndpointTargetDto>(
        "SELECT id, name, url, method, headers, description, created_at, updated_at FROM endpoint_targets WHERE id = $1",
    )
    .bind(&id)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(row)) => (StatusCode::OK, Json(json!(row))),
        Ok(None) => (StatusCode::NOT_FOUND, Json(json!({ "error": "Not found" }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn create_target(
    State(state): State<AppState>,
    Json(mut body): Json<EndpointTargetDto>,
) -> impl IntoResponse {
    if body.name.trim().is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "Name is required" })));
    }
    if body.url.trim().is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "URL is required" })));
    }
    if body.id.trim().is_empty() {
        body.id = Uuid::new_v4().to_string();
    }
    let method = if body.method.trim().is_empty() {
        "POST".to_string()
    } else {
        body.method.trim().to_ascii_uppercase()
    };
    match sqlx::query_as::<_, EndpointTargetDto>(
        r#"
        INSERT INTO endpoint_targets (id, name, url, method, headers, description)
        VALUES ($1,$2,$3,$4,$5,$6)
        RETURNING id, name, url, method, headers, description, created_at, updated_at
        "#,
    )
    .bind(&body.id)
    .bind(body.name.trim())
    .bind(body.url.trim())
    .bind(&method)
    .bind(&body.headers)
    .bind(&body.description)
    .fetch_one(&state.pg)
    .await
    {
        Ok(saved) => (StatusCode::OK, Json(json!(saved))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn update_target(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<EndpointTargetDto>,
) -> impl IntoResponse {
    if body.name.trim().is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "Name is required" })));
    }
    if body.url.trim().is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "URL is required" })));
    }
    let method = if body.method.trim().is_empty() {
        "POST".to_string()
    } else {
        body.method.trim().to_ascii_uppercase()
    };
    match sqlx::query_as::<_, EndpointTargetDto>(
        r#"
        UPDATE endpoint_targets
        SET name=$2, url=$3, method=$4, headers=$5, description=$6, updated_at=CURRENT_TIMESTAMP
        WHERE id=$1
        RETURNING id, name, url, method, headers, description, created_at, updated_at
        "#,
    )
    .bind(&id)
    .bind(body.name.trim())
    .bind(body.url.trim())
    .bind(&method)
    .bind(&body.headers)
    .bind(&body.description)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(saved)) => (StatusCode::OK, Json(json!(saved))),
        Ok(None) => (StatusCode::NOT_FOUND, Json(json!({ "error": "Not found" }))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn delete_target(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM endpoint_targets WHERE id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await;
    Json(json!({ "message": "Endpoint target deleted successfully" }))
}

pub(super) async fn test_target(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let url = body.get("url").and_then(|v| v.as_str()).unwrap_or("").trim();
    if url.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "URL is required" })));
    }
    let method_str = body
        .get("method")
        .and_then(|v| v.as_str())
        .unwrap_or("GET")
        .trim()
        .to_ascii_uppercase();
    let method = Method::from_bytes(method_str.as_bytes()).unwrap_or(Method::GET);

    let started = Instant::now();
    let mut req = state.http.request(method.clone(), url);
    if matches!(method, Method::POST | Method::PUT) {
        req = req.header("Content-Type", "application/json").body("{}");
    }
    if let Some(hdrs) = body.get("headers") {
        if let Some(obj) = hdrs.as_object() {
            for (k, v) in obj {
                if let Some(vs) = v.as_str() {
                    req = req.header(k, vs);
                }
            }
        } else if let Some(hstr) = hdrs.as_str() {
            if let Ok(Value::Object(obj)) = serde_json::from_str::<Value>(hstr) {
                for (k, v) in obj {
                    if let Some(vs) = v.as_str() {
                        req = req.header(k, vs);
                    }
                }
            }
        }
    }

    match req.send().await {
        Ok(resp) => {
            let code = resp.status().as_u16() as i32;
            let text = resp.text().await.unwrap_or_default();
            let truncated = if text.chars().count() > 500 {
                format!("{}...", text.chars().take(500).collect::<String>())
            } else {
                text
            };
            let dur = started.elapsed().as_millis() as i64;
            (
                StatusCode::OK,
                Json(json!({
                    "statusCode": code,
                    "durationMs": dur,
                    "body": truncated,
                    "success": (200..400).contains(&code)
                })),
            )
        }
        Err(e) => {
            let dur = started.elapsed().as_millis() as i64;
            (
                StatusCode::OK,
                Json(json!({
                    "statusCode": 500,
                    "durationMs": dur,
                    "error": e.to_string(),
                    "success": false
                })),
            )
        }
    }
}

