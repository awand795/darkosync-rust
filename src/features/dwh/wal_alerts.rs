use axum::{extract::{Path, Query, State}, http::StatusCode, response::IntoResponse, Json};
use chrono::NaiveDateTime;
use futures_util::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sqlx::Row;
use uuid::Uuid;

use crate::features::core::send_notification_to_channels;
use crate::features::AppState;
use crate::infra::db_drivers;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SlotQuery {
    pub connection_id: Option<String>,
    pub slot_name: Option<String>,
    pub inactive_only: Option<bool>,
}

pub async fn scan_pg_replication_slots(state: &AppState, conn_id: Option<&str>) -> Vec<Value> {
    let conns: Vec<(String, db_drivers::TargetConnSpec)> = if let Some(cid) = conn_id.map(str::trim).filter(|s| !s.is_empty()) {
        let cname = sqlx::query_scalar::<_, String>("SELECT name FROM connections WHERE id = $1")
            .bind(cid)
            .fetch_optional(&state.pg)
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| cid.to_string());
        db_drivers::load_conn_spec_by_id(&state.pg, cid)
            .await
            .map(|s| vec![(cname, s)])
            .unwrap_or_default()
    } else {
        let rows = sqlx::query("SELECT id, name FROM connections WHERE LOWER(type) IN ('postgresql', 'postgres')")
            .fetch_all(&state.pg)
            .await
            .unwrap_or_default();
        let mut out = Vec::new();
        for r in rows {
            if let Ok(id) = r.try_get::<String, _>("id") {
                let cname: String = r.try_get("name").unwrap_or_else(|_| id.clone());
                if let Ok(s) = db_drivers::load_conn_spec_by_id(&state.pg, &id).await {
                    out.push((cname, s));
                }
            }
        }
        out
    };

    let sql = r#"
        SELECT slot_name, plugin, slot_type, database, temporary, active, active_pid,
               COALESCE(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn), 0)::BIGINT AS wal_bytes,
               COALESCE(pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)), '0 bytes') AS wal_retained
        FROM pg_replication_slots
    "#;
    let per_conn_results: Vec<Vec<Value>> = stream::iter(conns)
        .map(|(cname, spec)| async move {
            let mut out = Vec::new();
            let fut = db_drivers::execute_query_rows(&spec, &state.ssh, sql);
            if let Ok(Ok((_, rows))) = tokio::time::timeout(std::time::Duration::from_secs(6), fut).await {
                for r in rows {
                    let mut m = Map::new();
                    m.insert("connection_id".into(), json!(spec.id));
                    m.insert("connection_name".into(), json!(cname));
                    for (k, v) in r {
                        m.insert(k, v);
                    }
                    out.push(Value::Object(m));
                }
            }
            out
        })
        .buffer_unordered(12)
        .collect()
        .await;

    let mut results = Vec::new();
    for batch in per_conn_results {
        results.extend(batch);
    }
    results
}

pub(super) async fn list_replication_slots(State(state): State<AppState>, Query(q): Query<SlotQuery>) -> impl IntoResponse {
    Json(scan_pg_replication_slots(&state, q.connection_id.as_deref()).await)
}

pub(super) async fn cleanup_replication_slots(State(state): State<AppState>, Query(q): Query<SlotQuery>) -> impl IntoResponse {
    let inactive_only = q.inactive_only.unwrap_or(true);
    let slots = scan_pg_replication_slots(&state, q.connection_id.as_deref()).await;
    let mut dropped = Vec::new();
    for sl in slots {
        let sname = sl["slot_name"].as_str().unwrap_or("");
        let cid = sl["connection_id"].as_str().unwrap_or("");
        let active = sl["active"].as_bool().unwrap_or(false);
        if let Some(target_sn) = q.slot_name.as_deref().filter(|s| !s.is_empty()) {
            if sname != target_sn { continue; }
        } else if inactive_only && active {
            continue;
        }
        if let Ok(spec) = db_drivers::load_conn_spec_by_id(&state.pg, cid).await {
            if active {
                if let Some(pid) = sl["active_pid"].as_i64() {
                    let _ = db_drivers::execute_statement(&spec, &state.ssh, &format!("SELECT pg_terminate_backend({pid})")).await;
                    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                }
            }
            if db_drivers::execute_statement(&spec, &state.ssh, &format!("SELECT pg_drop_replication_slot('{}')", sname.replace('\'', "''"))).await.is_ok() {
                dropped.push(sname.to_string());
            }
        }
    }
    Json(json!({ "status": "success", "droppedSlots": dropped }))
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WalScheduleDto {
    #[serde(default)]
    pub id: String,
    pub name: String,
    pub connection_id: Option<String>,
    #[serde(default)]
    pub connection_name: Option<String>,
    #[serde(default = "default_threshold")]
    pub threshold_mb: i32,
    #[serde(default = "default_wal_cron")]
    pub cron_expression: String,
    pub channel_ids: Option<String>,
    #[serde(default = "default_true", alias = "isActive")]
    pub active: bool,
    pub last_run: Option<NaiveDateTime>,
    pub last_status: Option<String>,
    pub last_alert_time: Option<NaiveDateTime>,
    pub created_at: Option<NaiveDateTime>,
}

fn default_threshold() -> i32 { 500 }
fn default_wal_cron() -> String { "0 */10 * * * *".into() }
fn default_true() -> bool { true }

fn row_to_wal(r: &sqlx::postgres::PgRow) -> WalScheduleDto {
    WalScheduleDto {
        id: r.try_get("id").unwrap_or_default(),
        name: r.try_get("name").unwrap_or_default(),
        connection_id: r.try_get("connection_id").ok().flatten(),
        connection_name: r.try_get::<Option<String>, _>("conn_name").ok().flatten(),
        threshold_mb: r.try_get("threshold_mb").unwrap_or(500),
        cron_expression: r.try_get("cron_expression").unwrap_or_else(|_| "0 */10 * * * *".into()),
        channel_ids: r.try_get("channel_ids").ok().flatten(),
        active: r.try_get("is_active").unwrap_or(true),
        last_run: r.try_get("last_run").ok().flatten(),
        last_status: r.try_get("last_status").ok().flatten(),
        last_alert_time: r.try_get("last_alert_time").ok().flatten(),
        created_at: r.try_get("created_at").ok().flatten(),
    }
}

pub(super) async fn list_wal_schedules(State(state): State<AppState>) -> impl IntoResponse {
    let rows = sqlx::query("SELECT w.*, c.name AS conn_name FROM wal_alert_schedules w LEFT JOIN connections c ON w.connection_id = c.id ORDER BY w.created_at DESC")
        .fetch_all(&state.pg).await.unwrap_or_default();
    Json(rows.iter().map(row_to_wal).collect::<Vec<_>>())
}

pub(super) async fn get_wal_schedule(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    match sqlx::query("SELECT w.*, c.name AS conn_name FROM wal_alert_schedules w LEFT JOIN connections c ON w.connection_id = c.id WHERE w.id = $1")
        .bind(&id).fetch_optional(&state.pg).await {
        Ok(Some(r)) => Json(row_to_wal(&r)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn create_wal_schedule(State(state): State<AppState>, Json(mut body): Json<WalScheduleDto>) -> impl IntoResponse {
    if body.id.trim().is_empty() {
        body.id = Uuid::new_v4().to_string();
    }
    match sqlx::query(
        "INSERT INTO wal_alert_schedules (id, name, connection_id, threshold_mb, cron_expression, channel_ids, is_active) VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING *",
    )
    .bind(&body.id)
    .bind(&body.name)
    .bind(&body.connection_id)
    .bind(body.threshold_mb)
    .bind(&body.cron_expression)
    .bind(&body.channel_ids)
    .bind(body.active)
    .fetch_one(&state.pg)
    .await
    {
        Ok(r) => Json(row_to_wal(&r)).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn update_wal_schedule(State(state): State<AppState>, Path(id): Path<String>, Json(body): Json<WalScheduleDto>) -> impl IntoResponse {
    match sqlx::query(
        "UPDATE wal_alert_schedules SET name=$2, connection_id=$3, threshold_mb=$4, cron_expression=$5, channel_ids=$6, is_active=$7 WHERE id=$1 RETURNING *",
    )
    .bind(&id)
    .bind(&body.name)
    .bind(&body.connection_id)
    .bind(body.threshold_mb)
    .bind(&body.cron_expression)
    .bind(&body.channel_ids)
    .bind(body.active)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(r)) => Json(row_to_wal(&r)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn toggle_wal_schedule(State(state): State<AppState>, Path(id): Path<String>, Json(body): Json<Value>) -> impl IntoResponse {
    let active = body["active"].as_bool().unwrap_or(true);
    let _ = sqlx::query("UPDATE wal_alert_schedules SET is_active=$2 WHERE id=$1").bind(&id).bind(active).execute(&state.pg).await;
    StatusCode::OK
}

pub(super) async fn delete_wal_schedule(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM wal_alert_schedules WHERE id = $1").bind(&id).execute(&state.pg).await;
    StatusCode::OK
}

pub async fn evaluate_wal_schedule(state: &AppState, id: &str, force_send: bool) -> Result<bool, String> {
    let r = sqlx::query("SELECT * FROM wal_alert_schedules WHERE id = $1")
        .bind(id)
        .fetch_optional(&state.pg)
        .await
        .map_err(|e| format!("{e}"))?
        .ok_or_else(|| "Schedule not found".to_string())?;
    let s = row_to_wal(&r);
    let slots = scan_pg_replication_slots(state, s.connection_id.as_deref()).await;
    let thresh_bytes = (s.threshold_mb.max(1) as i64) * 1024 * 1024;
    let critical: Vec<&Value> = slots
        .iter()
        .filter(|sl| {
            let b = sl["wal_bytes"].as_i64().unwrap_or(0);
            let active = sl["active"].as_bool().unwrap_or(true);
            b >= thresh_bytes || (!active && b > 10 * 1024 * 1024)
        })
        .collect();

    if force_send || !critical.is_empty() {
        if let Some(ch) = s.channel_ids.as_deref().filter(|c| !c.trim().is_empty()) {
            let now_wib = (chrono::Utc::now() + chrono::Duration::hours(7)).format("%Y-%m-%d %H:%M:%S WIB").to_string();
            let esc = crate::features::core::notifications::escape_html;
            let (html_hdr, md_hdr) = if force_send {
                ("🧪 <b>[TEST NOTIFICATION] POSTGRESQL WAL SLOTS ALERT</b>", "🧪 **[TEST] POSTGRESQL WAL SLOTS ALERT**")
            } else if !critical.is_empty() {
                ("🚨 <b>[ALERT] POSTGRESQL REPLICATION WAL BLOAT WARNING!</b>", "🚨 **[ALERT] POSTGRESQL REPLICATION WAL BLOAT WARNING!**")
            } else {
                ("ℹ️ <b>[STATUS] WAL REPLICATION SLOTS OK</b>", "ℹ️ **[STATUS] WAL REPLICATION SLOTS OK**")
            };
            let target_slots: Vec<&Value> = if critical.is_empty() { slots.iter().collect() } else { critical.clone() };
            let mut html_lines = Vec::new();
            let mut md_lines = Vec::new();
            for sl in &target_slots {
                let sname = sl["slot_name"].as_str().unwrap_or("");
                let cname = sl["connection_name"].as_str().unwrap_or("");
                let db = sl["database"].as_str().unwrap_or("-");
                let retained = sl["wal_retained"].as_str().unwrap_or("0");
                let st_txt = if sl["active"].as_bool().unwrap_or(false) { "ACTIVE" } else { "INACTIVE (BERBAHAYA BAGI DISK)" };
                html_lines.push(format!(
                    "• <b>[{}]</b> <code>{}</code> (DB: {})\n   └ WAL Retained: <b>{}</b> | Status: <b>{st_txt}</b>",
                    esc(cname), esc(sname), esc(db), esc(retained)
                ));
                md_lines.push(format!(
                    "• **[{}]** `{}` (DB: {})\n   └ WAL Retained: **{}** | Status: **{st_txt}**",
                    cname, sname, db, retained
                ));
            }
            let html_body = if html_lines.is_empty() { "Tidak ada replication slot aktif.".to_string() } else { html_lines.join("\n") };
            let md_body = if md_lines.is_empty() { "Tidak ada replication slot aktif.".to_string() } else { md_lines.join("\n") };
            let html = format!(
                "{html_hdr}\n\n<b>Rule:</b> {}\n<b>Threshold:</b> {} MB\n<b>Waktu:</b> {now_wib}\n\n<b>Detail Slot ({} total):</b>\n{html_body}\n\n<i>Segera periksa konektor Debezium atau bersihkan slot yang inactive agar disk PostgreSQL tidak penuh.</i>",
                esc(&s.name), s.threshold_mb, slots.len()
            );
            let md = format!(
                "{md_hdr}\n\n**Rule:** {}\n**Threshold:** {} MB\n**Waktu:** {now_wib}\n\n**Detail Slot ({} total):**\n{md_body}\n\n*Segera periksa konektor Debezium atau bersihkan slot yang inactive agar disk PostgreSQL tidak penuh.*",
                s.name, s.threshold_mb, slots.len()
            );
            let _ = send_notification_to_channels(&state.pg, &state.http, ch, &html, &md).await;
        }
        if !force_send {
            let _ = sqlx::query("UPDATE wal_alert_schedules SET last_run=CURRENT_TIMESTAMP, last_alert_time=CURRENT_TIMESTAMP, last_status='ALERT_SENT' WHERE id=$1")
                .bind(id).execute(&state.pg).await;
        }
        Ok(true)
    } else {
        if !force_send {
            let _ = sqlx::query("UPDATE wal_alert_schedules SET last_run=CURRENT_TIMESTAMP, last_status='OK' WHERE id=$1")
                .bind(id).execute(&state.pg).await;
        }
        Ok(false)
    }
}

pub(super) async fn test_wal_schedule(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    match evaluate_wal_schedule(&state, &id, true).await {
        Ok(_) => Json(json!({ "success": true, "message": "Test WAL alert notification sent successfully!" })).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "success": false, "error": e }))).into_response(),
    }
}
