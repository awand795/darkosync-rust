use axum::{extract::{Query, State}, http::StatusCode, response::IntoResponse, Json};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::PgPool;
use crate::features::AppState;

// â”€â”€ App Groups â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

#[derive(Deserialize)]
pub(super) struct GroupModuleQuery {
    #[serde(default = "def_all")]
    module: String,
    name: Option<String>,
}

fn def_all() -> String {
    "ALL".to_string()
}

pub async fn ensure_app_group(pg: &PgPool, module: &str, name: &str) {
    let n = name.trim();
    if n.is_empty() || n.eq_ignore_ascii_case("General") {
        return;
    }
    let _ = sqlx::query(
        "INSERT INTO app_groups (module, name) VALUES ($1, $2) ON CONFLICT (module, name) DO NOTHING",
    )
    .bind(module)
    .bind(n)
    .execute(pg)
    .await;
}

pub(super) async fn list_groups(
    State(state): State<AppState>,
    Query(q): Query<GroupModuleQuery>,
) -> impl IntoResponse {
    let res = if q.module.eq_ignore_ascii_case("ALL") || q.module.trim().is_empty() {
        sqlx::query_scalar::<_, String>("SELECT DISTINCT name FROM app_groups ORDER BY name ASC")
            .fetch_all(&state.pg)
            .await
    } else {
        sqlx::query_scalar::<_, String>(
            "SELECT DISTINCT name FROM app_groups WHERE module = $1 ORDER BY name ASC",
        )
        .bind(q.module.trim())
        .fetch_all(&state.pg)
        .await
    };
    match res {
        Ok(list) => (StatusCode::OK, Json(json!(list))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn create_group(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let module = body.get("module").and_then(|v| v.as_str()).unwrap_or("").trim();
    let name = body.get("name").and_then(|v| v.as_str()).unwrap_or("").trim();
    if module.is_empty() || name.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Module and Name are required" })),
        );
    }
    ensure_app_group(&state.pg, module, name).await;
    (StatusCode::OK, Json(json!({ "success": true, "name": name })))
}

pub(super) async fn rename_group(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let module = body.get("module").and_then(|v| v.as_str()).unwrap_or("").trim();
    let old_name = body.get("oldName").and_then(|v| v.as_str()).unwrap_or("").trim();
    let new_name = body.get("newName").and_then(|v| v.as_str()).unwrap_or("").trim();
    if module.is_empty() || old_name.is_empty() || new_name.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Module, oldName, and newName are required" })),
        );
    }
    let _ = sqlx::query("DELETE FROM app_groups WHERE module = $1 AND name = $2")
        .bind(module)
        .bind(old_name)
        .execute(&state.pg)
        .await;
    if !new_name.eq_ignore_ascii_case("General") {
        ensure_app_group(&state.pg, module, new_name).await;
    }
    if module.eq_ignore_ascii_case("TELEGRAM") {
        let _ = sqlx::query("UPDATE telegram_schedules SET group_name = $2 WHERE group_name = $1")
            .bind(old_name)
            .bind(new_name)
            .execute(&state.pg)
            .await;
        let _ = sqlx::query("UPDATE telegram_watchers SET group_name = $2 WHERE group_name = $1")
            .bind(old_name)
            .bind(new_name)
            .execute(&state.pg)
            .await;
    }
    (
        StatusCode::OK,
        Json(json!({ "success": true, "oldName": old_name, "newName": new_name })),
    )
}

pub(super) async fn assign_telegram_group(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let grp = body
        .get("groupName")
        .and_then(|v| v.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("General");
    ensure_app_group(&state.pg, "TELEGRAM", grp).await;

    if let Some(arr) = body.get("scheduleIds").and_then(|v| v.as_array()) {
        for sid in arr.iter().filter_map(|v| v.as_str()) {
            let _ = sqlx::query("UPDATE telegram_schedules SET group_name = $2 WHERE id = $1")
                .bind(sid)
                .bind(grp)
                .execute(&state.pg)
                .await;
        }
    }
    if let Some(arr) = body.get("watcherIds").and_then(|v| v.as_array()) {
        for wid in arr.iter().filter_map(|v| v.as_str()) {
            let _ = sqlx::query("UPDATE telegram_watchers SET group_name = $2 WHERE id = $1")
                .bind(wid)
                .bind(grp)
                .execute(&state.pg)
                .await;
        }
    }
    Json(json!({ "success": true, "groupName": grp }))
}

pub(super) async fn delete_group(
    State(state): State<AppState>,
    Query(q): Query<GroupModuleQuery>,
) -> impl IntoResponse {
    let module = q.module.trim();
    let name = q.name.as_deref().unwrap_or("").trim();
    if module.is_empty() || name.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Module and Name are required" })),
        );
    }
    let _ = sqlx::query("DELETE FROM app_groups WHERE module = $1 AND name = $2")
        .bind(module)
        .bind(name)
        .execute(&state.pg)
        .await;
    if module.eq_ignore_ascii_case("TELEGRAM") {
        let _ = sqlx::query("UPDATE telegram_schedules SET group_name = 'General' WHERE group_name = $1")
            .bind(name)
            .execute(&state.pg)
            .await;
        let _ = sqlx::query("UPDATE telegram_watchers SET group_name = 'General' WHERE group_name = $1")
            .bind(name)
            .execute(&state.pg)
            .await;
    }
    (
        StatusCode::OK,
        Json(json!({ "success": true, "message": "Group deleted from database" })),
    )
}

