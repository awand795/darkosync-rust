use axum::{extract::{Path, State}, http::StatusCode, response::IntoResponse, Json};
use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::PgPool;
use uuid::Uuid;
use crate::features::AppState;

// â”€â”€ Templates â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

#[derive(Clone, Debug, Serialize, Deserialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct TemplateDto {
    #[serde(default)]
    pub id: String,
    pub name: String,
    #[serde(default = "def_table_mode")]
    pub app_mode: String,
    pub source_connection_id: Option<String>,
    pub target_connection_id: Option<String>,
    pub table_mappings: Option<String>,
    pub custom_query_source: Option<String>,
    pub custom_query_target: Option<String>,
    pub query_primary_keys: Option<String>,
    pub created_at: Option<NaiveDateTime>,
}

fn def_table_mode() -> String {
    "TABLE".to_string()
}

pub(super) async fn list_templates(State(state): State<AppState>) -> impl IntoResponse {
    match sqlx::query_as::<_, TemplateDto>(
        "SELECT id, name, app_mode, source_connection_id, target_connection_id, table_mappings, custom_query_source, custom_query_target, query_primary_keys, created_at FROM templates ORDER BY created_at DESC",
    )
    .fetch_all(&state.pg)
    .await
    {
        Ok(rows) => (StatusCode::OK, Json(json!(rows))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

async fn upsert_template(pg: &PgPool, mut t: TemplateDto) -> Result<TemplateDto, String> {
    if t.id.trim().is_empty() {
        t.id = format!("tpl_{}", &Uuid::new_v4().to_string()[..8]);
    }
    sqlx::query(
        r#"
        INSERT INTO templates (id, name, app_mode, source_connection_id, target_connection_id, table_mappings, custom_query_source, custom_query_target, query_primary_keys)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
        ON CONFLICT (id) DO UPDATE SET
            name = EXCLUDED.name,
            app_mode = EXCLUDED.app_mode,
            source_connection_id = EXCLUDED.source_connection_id,
            target_connection_id = EXCLUDED.target_connection_id,
            table_mappings = EXCLUDED.table_mappings,
            custom_query_source = EXCLUDED.custom_query_source,
            custom_query_target = EXCLUDED.custom_query_target,
            query_primary_keys = EXCLUDED.query_primary_keys
        "#,
    )
    .bind(&t.id)
    .bind(&t.name)
    .bind(&t.app_mode)
    .bind(&t.source_connection_id)
    .bind(&t.target_connection_id)
    .bind(&t.table_mappings)
    .bind(&t.custom_query_source)
    .bind(&t.custom_query_target)
    .bind(&t.query_primary_keys)
    .execute(pg)
    .await
    .map_err(|e| format!("{e}"))?;

    sqlx::query_as::<_, TemplateDto>(
        "SELECT id, name, app_mode, source_connection_id, target_connection_id, table_mappings, custom_query_source, custom_query_target, query_primary_keys, created_at FROM templates WHERE id = $1",
    )
    .bind(&t.id)
    .fetch_one(pg)
    .await
    .map_err(|e| format!("{e}"))
}

async fn sync_template_to_schedules(pg: &PgPool, t: &TemplateDto) {
    let tid_dash = format!("template-{}", t.id);
    let tid_under = format!("tpl_{}", t.id);
    let Ok(rows) = sqlx::query("SELECT id, mappings FROM schedules WHERE mappings IS NOT NULL AND mappings <> ''")
        .fetch_all(pg)
        .await
    else {
        return;
    };
    let pk_list: Vec<String> = t
        .query_primary_keys
        .as_deref()
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    for r in rows {
        let sid: String = sqlx::Row::try_get(&r, "id").unwrap_or_default();
        let raw_map: String = sqlx::Row::try_get::<Option<String>, _>(&r, "mappings").ok().flatten().unwrap_or_default();
        if let Ok(mut arr) = serde_json::from_str::<Vec<serde_json::Value>>(&raw_map) {
            let mut changed = false;
            for item in arr.iter_mut() {
                let mid = item["id"].as_str().unwrap_or("");
                let mtid = item["templateId"].as_str().unwrap_or("");
                if mid == tid_dash || mid == tid_under || mtid == t.id {
                    if let Some(obj) = item.as_object_mut() {
                        obj.insert("name".into(), json!(t.name));
                        obj.insert("label".into(), json!(t.name));
                        if let Some(ref qs) = t.custom_query_source {
                            obj.insert("customQuerySource".into(), json!(qs));
                        }
                        if let Some(ref qt) = t.custom_query_target {
                            obj.insert("customQueryTarget".into(), json!(qt));
                        }
                        if !pk_list.is_empty() {
                            obj.insert("primaryKeys".into(), json!(pk_list));
                        }
                        changed = true;
                    }
                }
            }
            if changed {
                if let Ok(updated) = serde_json::to_string(&arr) {
                    let _ = sqlx::query("UPDATE schedules SET mappings = $2 WHERE id = $1")
                        .bind(&sid)
                        .bind(&updated)
                        .execute(pg)
                        .await;
                }
            }
        }
    }
}

pub(super) async fn create_template(
    State(state): State<AppState>,
    Json(body): Json<TemplateDto>,
) -> impl IntoResponse {
    match upsert_template(&state.pg, body).await {
        Ok(saved) => {
            sync_template_to_schedules(&state.pg, &saved).await;
            (StatusCode::OK, Json(json!(saved)))
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    }
}

pub(super) async fn update_template(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(mut body): Json<TemplateDto>,
) -> impl IntoResponse {
    body.id = id;
    match upsert_template(&state.pg, body).await {
        Ok(saved) => {
            sync_template_to_schedules(&state.pg, &saved).await;
            (StatusCode::OK, Json(json!(saved)))
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    }
}

pub(super) async fn delete_template(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM templates WHERE id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await;
    StatusCode::OK
}

