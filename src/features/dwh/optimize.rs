use axum::{extract::{Path, State}, http::StatusCode, response::IntoResponse, Json};
use chrono::{NaiveDateTime, Utc};
use cron::Schedule as CronSchedule;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::Row;
use std::str::FromStr;
use std::time::Instant;
use uuid::Uuid;

use crate::features::AppState;
use crate::infra::db_drivers;
use crate::infra::s3_service::S3Service;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OptimizeScheduleDto {
    #[serde(default)]
    pub id: String,
    pub name: String,
    pub connection_id: Option<String>,
    #[serde(default = "default_dw_erp")]
    pub database_name: String,
    #[serde(default = "default_true")]
    pub include_cdc_tables: bool,
    pub table_pattern: Option<String>,
    #[serde(default = "default_opt_cron")]
    pub cron_expression: String,
    #[serde(default = "default_true", alias = "isActive")]
    pub active: bool,
    pub last_run: Option<NaiveDateTime>,
    pub last_status: Option<String>,
    pub last_summary: Option<String>,
    pub created_at: Option<NaiveDateTime>,
    #[serde(default)]
    pub next_run: String,
}

fn default_dw_erp() -> String { "dw_erp".into() }
fn default_true() -> bool { true }
fn default_opt_cron() -> String { "0 0 3 1 */5 *".into() }

fn normalize_6_cron(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.split_whitespace().count() == 5 {
        format!("0 {trimmed}")
    } else {
        trimmed.to_string()
    }
}

fn compute_next_run_wib(cron_raw: &str, active: bool) -> String {
    if !active {
        return "Paused".into();
    }
    let norm = normalize_6_cron(cron_raw);
    let norm7 = if norm.split_whitespace().count() == 6 {
        format!("{norm} *")
    } else {
        norm
    };
    let Ok(sched) = CronSchedule::from_str(&norm7) else {
        return "Invalid cron".into();
    };
    let now_wib = Utc::now().with_timezone(&S3Service::jakarta_offset());
    sched
        .after(&now_wib)
        .next()
        .map(|dt| format!("{} WIB", dt.format("%Y-%m-%d %H:%M:%S")))
        .unwrap_or_else(|| "-".into())
}

fn row_to_optimize(r: &sqlx::postgres::PgRow) -> OptimizeScheduleDto {
    let cron: String = r.try_get("cron_expression").unwrap_or_else(|_| "0 0 3 1 */5 *".into());
    let active: bool = r.try_get("is_active").unwrap_or(true);
    let next_run = compute_next_run_wib(&cron, active);
    OptimizeScheduleDto {
        id: r.try_get("id").unwrap_or_default(),
        name: r.try_get("name").unwrap_or_default(),
        connection_id: r.try_get("connection_id").ok().flatten(),
        database_name: r.try_get("database_name").unwrap_or_else(|_| "dw_erp".into()),
        include_cdc_tables: r.try_get("include_cdc_tables").unwrap_or(true),
        table_pattern: r.try_get("table_pattern").ok().flatten(),
        cron_expression: cron,
        active,
        last_run: r.try_get("last_run").ok().flatten(),
        last_status: r.try_get("last_status").ok().flatten(),
        last_summary: r.try_get("last_summary").ok().flatten(),
        created_at: r.try_get("created_at").ok().flatten(),
        next_run,
    }
}

pub(super) async fn list_optimize_schedules(State(state): State<AppState>) -> impl IntoResponse {
    let rows = sqlx::query("SELECT * FROM clickhouse_optimize_schedules ORDER BY created_at DESC")
        .fetch_all(&state.pg)
        .await
        .unwrap_or_default();
    Json(rows.iter().map(row_to_optimize).collect::<Vec<_>>())
}

pub(super) async fn create_optimize_schedule(State(state): State<AppState>, Json(mut body): Json<OptimizeScheduleDto>) -> impl IntoResponse {
    let norm = normalize_6_cron(&body.cron_expression);
    let norm7 = format!("{norm} *");
    if CronSchedule::from_str(&norm7).is_err() && CronSchedule::from_str(&norm).is_err() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "Invalid schedule/cron expression" }))).into_response();
    }
    if body.id.trim().is_empty() {
        body.id = Uuid::new_v4().to_string();
    }
    match sqlx::query(
        r#"
        INSERT INTO clickhouse_optimize_schedules (id, name, connection_id, database_name, include_cdc_tables, table_pattern, cron_expression, is_active)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING *
        "#,
    )
    .bind(&body.id)
    .bind(&body.name)
    .bind(&body.connection_id)
    .bind(&body.database_name)
    .bind(body.include_cdc_tables)
    .bind(&body.table_pattern)
    .bind(&norm)
    .bind(body.active)
    .fetch_one(&state.pg)
    .await
    {
        Ok(r) => Json(row_to_optimize(&r)).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn update_optimize_schedule(State(state): State<AppState>, Path(id): Path<String>, Json(body): Json<OptimizeScheduleDto>) -> impl IntoResponse {
    let norm = normalize_6_cron(&body.cron_expression);
    match sqlx::query(
        r#"
        UPDATE clickhouse_optimize_schedules SET
            name=$2, connection_id=$3, database_name=$4, include_cdc_tables=$5,
            table_pattern=$6, cron_expression=$7, is_active=$8
        WHERE id=$1 RETURNING *
        "#,
    )
    .bind(&id)
    .bind(&body.name)
    .bind(&body.connection_id)
    .bind(&body.database_name)
    .bind(body.include_cdc_tables)
    .bind(&body.table_pattern)
    .bind(&norm)
    .bind(body.active)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(r)) => Json(row_to_optimize(&r)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn toggle_optimize_schedule(State(state): State<AppState>, Path(id): Path<String>, Json(body): Json<Value>) -> impl IntoResponse {
    let active = body["active"].as_bool().unwrap_or(true);
    match sqlx::query("UPDATE clickhouse_optimize_schedules SET is_active=$2 WHERE id=$1 RETURNING *")
        .bind(&id)
        .bind(active)
        .fetch_optional(&state.pg)
        .await
    {
        Ok(Some(r)) => Json(row_to_optimize(&r)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn delete_optimize_schedule(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM clickhouse_optimize_schedules WHERE id = $1").bind(&id).execute(&state.pg).await;
    Json(json!({ "status": "deleted" }))
}

pub async fn run_clickhouse_optimize(state: AppState, id: String) {
    let Ok(Some(r)) = sqlx::query("SELECT * FROM clickhouse_optimize_schedules WHERE id = $1").bind(&id).fetch_optional(&state.pg).await else {
        return;
    };
    let s = row_to_optimize(&r);
    let _ = sqlx::query("UPDATE clickhouse_optimize_schedules SET last_status='RUNNING', last_run=CURRENT_TIMESTAMP WHERE id=$1").bind(&id).execute(&state.pg).await;
    let started = Instant::now();
    let cid = match s.connection_id.as_deref().filter(|c| !c.trim().is_empty()) {
        Some(c) => c.to_string(),
        None => sqlx::query_scalar::<_, String>("SELECT id FROM connections WHERE LOWER(type)='clickhouse' LIMIT 1")
            .fetch_optional(&state.pg)
            .await
            .ok()
            .flatten()
            .unwrap_or_default(),
    };
    let Ok(spec) = db_drivers::load_conn_spec_by_id(&state.pg, &cid).await else {
        let _ = sqlx::query("UPDATE clickhouse_optimize_schedules SET last_status='FAILED', last_summary='ClickHouse connection not found' WHERE id=$1").bind(&id).execute(&state.pg).await;
        return;
    };
    let q = format!(
        "SELECT name FROM system.tables WHERE database = '{}' AND engine LIKE '%ReplacingMergeTree%' ORDER BY total_bytes DESC",
        s.database_name.replace('\'', "''")
    );
    let Ok(val) = db_drivers::clickhouse_query_json(&spec, &state.ssh, &q).await else {
        let _ = sqlx::query("UPDATE clickhouse_optimize_schedules SET last_status='FAILED', last_summary='Query system.tables failed' WHERE id=$1").bind(&id).execute(&state.pg).await;
        return;
    };
    let pat = s.table_pattern.as_deref().unwrap_or("").trim().to_ascii_lowercase();
    let tables: Vec<String> = val["data"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v["name"].as_str().map(str::to_string))
                .filter(|t| s.include_cdc_tables || !t.starts_with("cdc_"))
                .filter(|t| pat.is_empty() || t.to_ascii_lowercase().contains(&pat.replace('%', "")))
                .collect()
        })
        .unwrap_or_default();
    let mut ok_cnt = 0usize;
    for t in &tables {
        if db_drivers::clickhouse_execute_raw(&spec, &state.ssh, &format!("OPTIMIZE TABLE `{}`.`{t}` FINAL", s.database_name)).await.is_ok() {
            ok_cnt += 1;
        }
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    }
    let summary = format!("Optimized {ok_cnt}/{} tables in {} ({}s).", tables.len(), s.database_name, started.elapsed().as_secs());
    let status = if ok_cnt == tables.len() { "SUCCESS" } else { "PARTIAL_ERROR" };
    let _ = sqlx::query("UPDATE clickhouse_optimize_schedules SET last_status=$2, last_summary=$3 WHERE id=$1")
        .bind(&id)
        .bind(status)
        .bind(&summary)
        .execute(&state.pg)
        .await;
}

pub(super) async fn run_optimize_schedule_now(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    tokio::spawn(run_clickhouse_optimize(state, id));
    Json(json!({ "status": "started", "message": "ClickHouse Version Cleanup started in background." }))
}
