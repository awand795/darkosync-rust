use axum::{extract::{Path, State}, http::StatusCode, response::IntoResponse, Json};
use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::Row;
use uuid::Uuid;
use super::sender::*;
use crate::features::AppState;
use crate::infra::db_drivers;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelegramScheduleDto {
    #[serde(default)]
    pub id: String,
    pub name: String,
    pub bot_id: String,
    pub connection_id: String,
    #[serde(default)]
    pub sql_query: String,
    #[serde(default)]
    pub template_message: String,
    #[serde(default = "default_master")]
    pub recipient_mode: String,
    pub master_recipient_ids: Option<String>,
    pub phone_column_name: Option<String>,
    pub schema_name: Option<String>,
    pub view_name: Option<String>,
    pub filter_schedule: Option<String>,
    pub filter_kode_notifikasi: Option<String>,
    pub filter_kode_cabang: Option<String>,
    pub cron_expression: Option<String>,
    #[serde(default = "default_max_rows")]
    pub max_rows: i32,
    #[serde(default = "super::bots_contacts::default_true", alias = "isActive")]
    pub active: bool,
    #[serde(default = "default_group")]
    pub group_name: Option<String>,
    pub created_at: Option<NaiveDateTime>,
    pub updated_at: Option<NaiveDateTime>,
    pub last_run_at: Option<NaiveDateTime>,
    pub last_run_status: Option<String>,
    pub last_run_message: Option<String>,
}

pub fn default_master() -> String { "MASTER".into() }
pub fn default_max_rows() -> i32 { 50 }
pub fn default_group() -> Option<String> { Some("General".into()) }
pub fn row_to_schedule(r: &sqlx::postgres::PgRow) -> TelegramScheduleDto {
    TelegramScheduleDto {
        id: r.try_get("id").unwrap_or_default(),
        name: r.try_get("name").unwrap_or_default(),
        bot_id: r.try_get("bot_id").unwrap_or_default(),
        connection_id: r.try_get("connection_id").unwrap_or_default(),
        sql_query: r.try_get("sql_query").unwrap_or_default(),
        template_message: r.try_get("template_message").unwrap_or_default(),
        recipient_mode: r.try_get("recipient_mode").unwrap_or_else(|_| "MASTER".into()),
        master_recipient_ids: r.try_get("master_recipient_ids").ok().flatten(),
        phone_column_name: r.try_get("phone_column_name").ok().flatten(),
        schema_name: r.try_get("schema_name").ok().flatten(),
        view_name: r.try_get("view_name").ok().flatten(),
        filter_schedule: r.try_get("filter_schedule").ok().flatten(),
        filter_kode_notifikasi: r.try_get("filter_kode_notifikasi").ok().flatten(),
        filter_kode_cabang: r.try_get("filter_kode_cabang").ok().flatten(),
        cron_expression: r.try_get("cron_expression").ok().flatten(),
        max_rows: r.try_get("max_rows").unwrap_or(50),
        active: r.try_get("is_active").unwrap_or(true),
        group_name: Some(r.try_get::<Option<String>, _>("group_name").ok().flatten().unwrap_or_else(|| "General".into())),
        created_at: r.try_get("created_at").ok().flatten(),
        updated_at: r.try_get("updated_at").ok().flatten(),
        last_run_at: r.try_get("last_run_at").ok().flatten(),
        last_run_status: r.try_get("last_run_status").ok().flatten(),
        last_run_message: r.try_get("last_run_message").ok().flatten(),
    }
}

pub(super) async fn preview_message(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let cid = body["connectionId"].as_str().unwrap_or("");
    let sql = body["sqlQuery"].as_str().unwrap_or("");
    let tmpl = body["templateMessage"].as_str().unwrap_or("");
    let spec = match db_drivers::load_conn_spec_by_id(&state.pg, cid).await {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "message": e }))).into_response(),
    };
    match db_drivers::execute_query_rows(&spec, &state.ssh, sql).await {
        Ok((cols, rows)) => {
            if let Some(first) = rows.first() {
                let rendered = render_telegram_template(tmpl, first);
                let chunks = chunk_telegram_message(&rendered);
                let chunk_count = chunks.len();
                Json(json!({
                    "success": true,
                    "rowCount": rows.len(),
                    "renderedPreview": rendered,
                    "chunks": chunks,
                    "chunkCount": chunk_count,
                    "columns": cols,
                    "sampleRow": first
                }))
                .into_response()
            } else {
                Json(json!({
                    "success": true,
                    "rowCount": 0,
                    "renderedPreview": "(Query berhasil dijalankan tetapi menghasilkan 0 baris data)",
                    "sampleRow": {}
                }))
                .into_response()
            }
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "message": e }))).into_response(),
    }
}

pub(super) async fn send_manual(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let masters: Vec<String> = body["masterRecipientIds"]
        .as_str()
        .unwrap_or("")
        .split(|c: char| c == ',' || c == ';' || c == '\n')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    let req = SendExecutionRequest {
        bot_id: body["botId"].as_str().unwrap_or("").to_string(),
        connection_id: body["connectionId"].as_str().unwrap_or("").to_string(),
        sql_query: body["sqlQuery"].as_str().unwrap_or("").to_string(),
        template_message: body["templateMessage"].as_str().unwrap_or("").to_string(),
        recipient_mode: body["recipientMode"].as_str().unwrap_or("MASTER").to_string(),
        master_recipient_ids: masters,
        phone_column_name: body["phoneColumnName"].as_str().unwrap_or("").to_string(),
        max_rows: body["maxRows"].as_u64().unwrap_or(50) as usize,
        schedule_id: None,
        schedule_name: Some("Manual Send".into()),
        trigger_type: "MANUAL".into(),
    };
    let rc = if state.config.scheduling_enabled { Some(&state.redis) } else { None };
    match execute_send_job(&state.pg, &state.http, &state.ssh, &state.tg_rate_limiter, rc, req).await {
        Ok(res) => Json(res).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "message": e }))).into_response(),
    }
}

pub(super) async fn list_schedules(State(state): State<AppState>) -> impl IntoResponse {
    let rows = sqlx::query("SELECT * FROM telegram_schedules ORDER BY created_at DESC")
        .fetch_all(&state.pg)
        .await
        .unwrap_or_default();
    Json(rows.iter().map(row_to_schedule).collect::<Vec<_>>())
}

pub(super) async fn create_schedule(State(state): State<AppState>, Json(mut body): Json<TelegramScheduleDto>) -> impl IntoResponse {
    if body.id.trim().is_empty() {
        body.id = Uuid::new_v4().to_string();
    }
    let max_rows = if body.max_rows <= 0 { 50 } else { body.max_rows };
    let grp = body.group_name.as_deref().filter(|s| !s.trim().is_empty()).unwrap_or("General");
    match sqlx::query(
        r#"
        INSERT INTO telegram_schedules (
            id, name, bot_id, connection_id, sql_query, template_message, recipient_mode,
            master_recipient_ids, phone_column_name, cron_expression, max_rows, is_active,
            schema_name, view_name, filter_schedule, filter_kode_notifikasi, filter_kode_cabang, group_name
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)
        RETURNING *
        "#,
    )
    .bind(&body.id)
    .bind(&body.name)
    .bind(&body.bot_id)
    .bind(&body.connection_id)
    .bind(&body.sql_query)
    .bind(&body.template_message)
    .bind(&body.recipient_mode)
    .bind(&body.master_recipient_ids)
    .bind(&body.phone_column_name)
    .bind(&body.cron_expression)
    .bind(max_rows)
    .bind(body.active)
    .bind(&body.schema_name)
    .bind(&body.view_name)
    .bind(&body.filter_schedule)
    .bind(&body.filter_kode_notifikasi)
    .bind(&body.filter_kode_cabang)
    .bind(grp)
    .fetch_one(&state.pg)
    .await
    {
        Ok(r) => Json(row_to_schedule(&r)).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn update_schedule(State(state): State<AppState>, Path(id): Path<String>, Json(body): Json<TelegramScheduleDto>) -> impl IntoResponse {
    let max_rows = if body.max_rows <= 0 { 50 } else { body.max_rows };
    let grp = body.group_name.as_deref().filter(|s| !s.trim().is_empty()).unwrap_or("General");
    match sqlx::query(
        r#"
        UPDATE telegram_schedules SET
            name=$2, bot_id=$3, connection_id=$4, sql_query=$5, template_message=$6,
            recipient_mode=$7, master_recipient_ids=$8, phone_column_name=$9, cron_expression=$10,
            max_rows=$11, is_active=$12, schema_name=$13, view_name=$14, filter_schedule=$15,
            filter_kode_notifikasi=$16, filter_kode_cabang=$17, group_name=$18, updated_at=CURRENT_TIMESTAMP
        WHERE id=$1 RETURNING *
        "#,
    )
    .bind(&id)
    .bind(&body.name)
    .bind(&body.bot_id)
    .bind(&body.connection_id)
    .bind(&body.sql_query)
    .bind(&body.template_message)
    .bind(&body.recipient_mode)
    .bind(&body.master_recipient_ids)
    .bind(&body.phone_column_name)
    .bind(&body.cron_expression)
    .bind(max_rows)
    .bind(body.active)
    .bind(&body.schema_name)
    .bind(&body.view_name)
    .bind(&body.filter_schedule)
    .bind(&body.filter_kode_notifikasi)
    .bind(&body.filter_kode_cabang)
    .bind(grp)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(r)) => Json(row_to_schedule(&r)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn toggle_schedule(State(state): State<AppState>, Path(id): Path<String>, Json(body): Json<Value>) -> impl IntoResponse {
    let active = body["active"].as_bool().unwrap_or(true);
    let _ = sqlx::query("UPDATE telegram_schedules SET is_active=$2, updated_at=CURRENT_TIMESTAMP WHERE id=$1")
        .bind(&id)
        .bind(active)
        .execute(&state.pg)
        .await;
    Json(json!({ "success": true, "active": active }))
}

pub async fn run_telegram_schedule_now(state: &AppState, id: &str) -> Result<Value, String> {
    let row = sqlx::query("SELECT * FROM telegram_schedules WHERE id = $1")
        .bind(id)
        .fetch_optional(&state.pg)
        .await
        .map_err(|e| format!("{e}"))?
        .ok_or_else(|| "Schedule not found".to_string())?;
    let s = row_to_schedule(&row);
    let mut sql = s.sql_query.clone();
    if sql.trim().is_empty() {
        if let Some(vw) = s.view_name.as_deref().filter(|v| !v.is_empty()) {
            let mut tbl = if let Some(sc) = s.schema_name.as_deref().filter(|x| !x.is_empty()) {
                format!("{sc}.{vw}")
            } else {
                vw.to_string()
            };
            let mut conds = Vec::new();
            if let Some(fs) = s.filter_schedule.as_deref().filter(|x| !x.is_empty() && !x.eq_ignore_ascii_case("ALL")) {
                conds.push(format!("schedule = '{}'", fs.replace('\'', "''")));
            }
            if let Some(fk) = s.filter_kode_notifikasi.as_deref().filter(|x| !x.is_empty()) {
                conds.push(format!("kode_notifikasi = '{}'", fk.replace('\'', "''")));
            }
            if let Some(fc) = s.filter_kode_cabang.as_deref().filter(|x| !x.is_empty()) {
                conds.push(format!("kode_cabang = '{}'", fc.replace('\'', "''")));
            }
            if !conds.is_empty() {
                tbl.push_str(&format!(" WHERE {}", conds.join(" AND ")));
            }
            sql = format!("SELECT * FROM {tbl}");
        }
    }
    let masters: Vec<String> = s
        .master_recipient_ids
        .as_deref()
        .unwrap_or("")
        .split(|c: char| c == ',' || c == ';' || c == '\n')
        .map(str::trim)
        .filter(|x| !x.is_empty())
        .map(str::to_string)
        .collect();
    let req = SendExecutionRequest {
        bot_id: s.bot_id,
        connection_id: s.connection_id,
        sql_query: sql,
        template_message: s.template_message,
        recipient_mode: s.recipient_mode,
        master_recipient_ids: masters,
        phone_column_name: s.phone_column_name.unwrap_or_else(|| "user_hp".into()),
        max_rows: s.max_rows.max(1) as usize,
        schedule_id: Some(s.id.clone()),
        schedule_name: Some(s.name.clone()),
        trigger_type: "SCHEDULER".into(),
    };
    let rc = if state.config.scheduling_enabled { Some(&state.redis) } else { None };
    let res = execute_send_job(&state.pg, &state.http, &state.ssh, &state.tg_rate_limiter, rc, req).await;
    let (st_str, msg_str) = match &res {
        Ok(v) => {
            let st = v["status"].as_str().unwrap_or("BERHASIL").to_string();
            let det = v["details"]
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| format!("Terkirim: {}, Gagal: {}", v["sentCount"].as_i64().unwrap_or(0), v["failedCount"].as_i64().unwrap_or(0)));
            (st, det)
        }
        Err(e) => ("GAGAL".to_string(), e.clone()),
    };
    let _ = sqlx::query(
        "UPDATE telegram_schedules SET last_run_at=CURRENT_TIMESTAMP, last_run_status=$2, last_run_message=$3, updated_at=CURRENT_TIMESTAMP WHERE id=$1",
    )
    .bind(id)
    .bind(&st_str)
    .bind(&msg_str)
    .execute(&state.pg)
    .await;
    res
}

pub(super) async fn run_schedule_now(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    match run_telegram_schedule_now(&state, &id).await {
        Ok(v) => Json(v).into_response(),
        Err(e) => Json(json!({ "success": false, "message": e })).into_response(),
    }
}

pub(super) async fn delete_schedule(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM telegram_schedules WHERE id = $1").bind(&id).execute(&state.pg).await;
    Json(json!({ "success": true }))
}
