use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::sse::{Event, KeepAlive, Sse},
    response::IntoResponse,
    Json,
};
use futures_util::stream::Stream;
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::Row;
use std::collections::{HashMap, HashSet};
use std::convert::Infallible;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use super::deploy::{deploy_single_source_pipeline, register_connector, send_sse};
use super::kafka_client::{get_consumer_group_lag, peek_topic_last_records};
use crate::features::AppState;
use crate::infra::db_drivers;

pub(super) async fn list_pipelines(State(state): State<AppState>) -> impl IntoResponse {
    let base = state.config.debezium_base_url.trim_end_matches('/');
    let url = format!("{base}/connectors?expand=status&expand=info");
    let meta_rows = sqlx::query("SELECT * FROM data_warehouse_pipelines").fetch_all(&state.pg).await.unwrap_or_default();
    let mut meta_by_id = HashMap::new();
    for r in &meta_rows {
        let did: String = r.try_get("deploy_id").unwrap_or_default();
        meta_by_id.insert(did, json!({
            "query": r.try_get::<Option<String>, _>("query").ok().flatten(),
            "targetTable": r.try_get::<Option<String>, _>("target_table").ok().flatten(),
            "targetDatabase": r.try_get::<Option<String>, _>("target_database").ok().flatten(),
            "sourceConnectionId": r.try_get::<Option<String>, _>("source_connection_id").ok().flatten(),
            "sourceConnectionIds": r.try_get::<Option<String>, _>("source_connection_ids").ok().flatten(),
        }));
    }

    let Ok(resp) = state.http.get(&url).send().await else {
        return Json(json!([])).into_response();
    };
    let Ok(val) = resp.json::<Value>().await else {
        return Json(json!([])).into_response();
    };
    let mut list = Vec::new();
    if let Some(obj) = val.as_object() {
        for (name, detail) in obj {
            let status = &detail["status"];
            let c_state = status["connector"]["state"].as_str().unwrap_or("UNKNOWN");
            let worker_id = status["connector"]["worker_id"].as_str().unwrap_or("");
            let first_task = status["tasks"].as_array().and_then(|a| a.first());
            let task_state = first_task.and_then(|t| t["state"].as_str());
            let trace = first_task.and_then(|t| t["trace"].as_str());
            let ctype = if name.starts_with("sink-") { "SINK" } else { "SOURCE" };

            let mut lag = Value::Null;
            if ctype == "SINK" && c_state == "RUNNING" {
                let topics: Vec<String> = detail["info"]["config"]["topics"]
                    .as_str()
                    .unwrap_or("")
                    .split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .collect();
                if let Some(l) = get_consumer_group_lag(
                    &state.config.kafka_bootstrap_servers,
                    &format!("connect-{name}"),
                    &topics,
                ).await {
                    lag = json!(l);
                }
            }

            let mut item = json!({
                "name": name,
                "type": ctype,
                "state": c_state,
                "worker_id": worker_id,
                "task_state": task_state,
                "trace": trace,
                "lag": lag,
            });
            for (did, m) in &meta_by_id {
                if name.ends_with(&format!("-{did}")) {
                    item["deployId"] = Value::String(did.clone());
                    item["query"] = m["query"].clone();
                    item["targetTable"] = m["targetTable"].clone();
                    item["targetDatabase"] = m["targetDatabase"].clone();
                    item["sourceConnectionId"] = m["sourceConnectionId"].clone();
                    item["sourceConnectionIds"] = m["sourceConnectionIds"].clone();
                }
            }
            list.push(item);
        }
    }
    Json(list).into_response()
}

#[derive(Deserialize)]
pub(super) struct ActionQuery {
    action: String,
}

pub(super) async fn connector_action(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(q): Query<ActionQuery>,
) -> impl IntoResponse {
    let base = state.config.debezium_base_url.trim_end_matches('/');
    let res = match q.action.to_ascii_lowercase().as_str() {
        "restart" => state.http.post(format!("{base}/connectors/{name}/restart?includeTasks=true&onlyFailed=true")).send().await,
        "pause" => state.http.put(format!("{base}/connectors/{name}/pause")).send().await,
        "resume" => state.http.put(format!("{base}/connectors/{name}/resume")).send().await,
        _ => return (StatusCode::BAD_REQUEST, Json(json!({ "error": "Unsupported action" }))).into_response(),
    };
    match res {
        Ok(r) if r.status().is_success() => Json(json!({ "status": "success", "action": q.action })).into_response(),
        Ok(r) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("Debezium returned {}", r.status()) }))).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn delete_connector(State(state): State<AppState>, Path(name): Path<String>) -> impl IntoResponse {
    let base = state.config.debezium_base_url.trim_end_matches('/');
    if let Ok(resp) = state.http.get(format!("{base}/connectors/{name}/config")).send().await {
        if let Ok(cfg) = resp.json::<Value>().await {
            let slot = cfg["slot.name"].as_str().unwrap_or("").trim().to_string();
            let pub_name = cfg["publication.name"].as_str().unwrap_or("").trim().to_string();
            let db_host = cfg["database.hostname"].as_str().unwrap_or("");
            let db_name = cfg["database.dbname"].as_str().unwrap_or("");
            if !slot.is_empty() && !db_host.is_empty() && !db_name.is_empty() {
                if let Ok(Some(cid)) = sqlx::query_scalar::<_, String>(
                    "SELECT id FROM connections WHERE host = $1 AND database_name = $2 LIMIT 1",
                )
                .bind(db_host)
                .bind(db_name)
                .fetch_optional(&state.pg)
                .await
                {
                    if let Ok(spec) = db_drivers::load_conn_spec_by_id(&state.pg, &cid).await {
                        let _ = db_drivers::execute_statement(
                            &spec,
                            &state.ssh,
                            &format!("SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '{}' AND active_pid IS NOT NULL", slot.replace('\'', "''")),
                        ).await;
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                        let _ = db_drivers::execute_statement(
                            &spec,
                            &state.ssh,
                            &format!("SELECT pg_drop_replication_slot('{}')", slot.replace('\'', "''")),
                        ).await;
                        if !pub_name.is_empty() {
                            let _ = db_drivers::execute_statement(&spec, &state.ssh, &format!("DROP PUBLICATION IF EXISTS {pub_name}")).await;
                        }
                    }
                }
            }
        }
    }
    let _ = state.http.delete(format!("{base}/connectors/{name}")).send().await;
    Json(json!({ "status": "deleted" }))
}

pub(super) async fn get_pipeline_query(State(state): State<AppState>, Path(deploy_id): Path<String>) -> impl IntoResponse {
    if let Ok(Some(q)) = sqlx::query_scalar::<_, Option<String>>("SELECT query FROM data_warehouse_pipelines WHERE deploy_id = $1")
        .bind(&deploy_id)
        .fetch_optional(&state.pg)
        .await
    {
        if let Some(q_str) = q.filter(|s| !s.trim().is_empty()) {
            return Json(json!({ "query": q_str })).into_response();
        }
    }
    (StatusCode::NOT_FOUND, Json(json!({ "error": "Query not found" }))).into_response()
}

pub(super) async fn get_pipeline_metadata(State(state): State<AppState>, Path(deploy_id): Path<String>) -> impl IntoResponse {
    match sqlx::query("SELECT * FROM data_warehouse_pipelines WHERE deploy_id = $1")
        .bind(&deploy_id)
        .fetch_optional(&state.pg)
        .await
    {
        Ok(Some(r)) => Json(json!({
            "deploy_id": r.try_get::<String, _>("deploy_id").unwrap_or_default(),
            "query": r.try_get::<Option<String>, _>("query").ok().flatten(),
            "source_connection_id": r.try_get::<Option<String>, _>("source_connection_id").ok().flatten(),
            "target_table": r.try_get::<Option<String>, _>("target_table").ok().flatten(),
            "target_connection_id": r.try_get::<Option<String>, _>("target_connection_id").ok().flatten(),
            "target_database": r.try_get::<Option<String>, _>("target_database").ok().flatten(),
            "source_connection_ids": r.try_get::<Option<String>, _>("source_connection_ids").ok().flatten(),
        })).into_response(),
        _ => (StatusCode::NOT_FOUND, Json(json!({ "error": "Not found" }))).into_response(),
    }
}

pub(super) async fn get_pipeline_sources(State(state): State<AppState>, Path(deploy_id): Path<String>) -> impl IntoResponse {
    let Ok(Some(r)) = sqlx::query("SELECT * FROM data_warehouse_pipelines WHERE deploy_id = $1").bind(&deploy_id).fetch_optional(&state.pg).await else {
        return (StatusCode::NOT_FOUND, Json(json!({ "error": "Pipeline not found" }))).into_response();
    };
    let target_table: String = r.try_get::<Option<String>, _>("target_table").ok().flatten().unwrap_or_default();
    let sids_csv: String = r.try_get::<Option<String>, _>("source_connection_ids").ok().flatten()
        .or_else(|| r.try_get::<Option<String>, _>("source_connection_id").ok().flatten())
        .unwrap_or_default();
    let active_set: HashSet<String> = sids_csv.split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect();

    let conns = sqlx::query("SELECT id, name, type AS db_type, database_name, is_dwh_source FROM connections").fetch_all(&state.pg).await.unwrap_or_default();
    let mut active_sources = Vec::new();
    let mut available_sources = Vec::new();
    for c in &conns {
        let cid: String = c.try_get("id").unwrap_or_default();
        let db_type: String = c.try_get("db_type").unwrap_or_default();
        let is_dwh: bool = c.try_get("is_dwh_source").unwrap_or(false);
        let item = json!({
            "id": cid,
            "name": c.try_get::<String, _>("name").unwrap_or_default(),
            "type": db_type,
            "database": c.try_get::<String, _>("database_name").unwrap_or_default(),
        });
        if active_set.contains(&cid) {
            active_sources.push(item);
        } else if !db_type.eq_ignore_ascii_case("clickhouse") && (is_dwh || db_type.eq_ignore_ascii_case("postgresql")) {
            available_sources.push(item);
        }
    }
    Json(json!({
        "deployId": deploy_id,
        "targetTable": target_table,
        "activeSources": active_sources,
        "availableSources": available_sources
    })).into_response()
}

pub(super) async fn add_source_to_pipeline(
    State(state): State<AppState>,
    Path(deploy_id): Path<String>,
    Json(body): Json<Value>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let (tx, rx) = mpsc::channel::<Result<Event, Infallible>>(32);
    tokio::spawn(async move {
        let ids: Vec<String> = if let Some(arr) = body["sourceConnectionIds"].as_array() {
            arr.iter().filter_map(|v| v.as_str().map(str::to_string)).collect()
        } else if let Some(s) = body["sourceConnectionIds"].as_str() {
            s.split(',').map(str::trim).filter(|x| !x.is_empty()).map(str::to_string).collect()
        } else {
            vec![]
        };
        send_sse(&tx, format!("Adding {} source connection(s) to pipeline {deploy_id}...", ids.len()));
        if let Ok(Some(r)) = sqlx::query("SELECT * FROM data_warehouse_pipelines WHERE deploy_id = $1").bind(&deploy_id).fetch_optional(&state.pg).await {
            let query: String = r.try_get::<Option<String>, _>("query").ok().flatten().unwrap_or_default();
            let target_table: String = r.try_get::<Option<String>, _>("target_table").ok().flatten().unwrap_or_default();
            let ch_db: String = r.try_get::<Option<String>, _>("target_database").ok().flatten().unwrap_or_else(|| "default".into());
            let tgt_id: String = r.try_get::<Option<String>, _>("target_connection_id").ok().flatten().unwrap_or_default();
            let existing: String = r.try_get::<Option<String>, _>("source_connection_ids").ok().flatten().unwrap_or_default();
            let mut merged: HashSet<String> = existing.split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect();
            for id in &ids { merged.insert(id.clone()); }
            let csv = merged.into_iter().collect::<Vec<_>>().join(",");
            let _ = sqlx::query("UPDATE data_warehouse_pipelines SET source_connection_ids=$2 WHERE deploy_id=$1").bind(&deploy_id).bind(&csv).execute(&state.pg).await;
            let mut failed = 0usize;
            if let Ok(tgt) = db_drivers::load_conn_spec_by_id(&state.pg, &tgt_id).await {
                for id in &ids {
                    match db_drivers::load_conn_spec_by_id(&state.pg, id).await {
                        Ok(src) => {
                            if let Err(e) = deploy_single_source_pipeline(&state, &src, &tgt, &query, &target_table, &ch_db, &deploy_id, &csv, &[], &tx).await {
                                failed += 1;
                                tracing::error!("add_source_to_pipeline failed for {} ({}): {}", src.database, src.id, e);
                                send_sse(&tx, format!("ERROR: Failed adding source [{}] ({}): {e}", src.database, src.id));
                            }
                        }
                        Err(e) => {
                            failed += 1;
                            tracing::error!("add_source_to_pipeline failed loading connection {}: {}", id, e);
                            send_sse(&tx, format!("ERROR: Failed loading source connection {id}: {e}"));
                        }
                    }
                }
            } else {
                failed += 1;
                send_sse(&tx, format!("ERROR: Target connection {tgt_id} not found."));
            }
            if failed == 0 {
                send_sse(&tx, "✅ All selected source database(s) added to pipeline.");
            } else {
                send_sse(&tx, format!("⚠️ Completed with {failed} error(s). Please check the ERROR lines above."));
            }
        } else {
            send_sse(&tx, "ERROR: Pipeline metadata not found");
        }
    });
    Sse::new(ReceiverStream::new(rx)).keep_alive(KeepAlive::default())
}

pub(super) async fn get_connector_config(State(state): State<AppState>, Path(name): Path<String>) -> impl IntoResponse {
    let base = state.config.debezium_base_url.trim_end_matches('/');
    match state.http.get(format!("{base}/connectors/{name}/config")).send().await {
        Ok(r) if r.status().is_success() => Json(r.json::<Value>().await.unwrap_or(json!({}))).into_response(),
        Ok(r) => (StatusCode::from_u16(r.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY), Json(json!({ "error": "Failed" }))).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn update_connector_config(State(state): State<AppState>, Path(name): Path<String>, Json(body): Json<Value>) -> impl IntoResponse {
    match register_connector(&state, &name, &body).await {
        Ok(_) => Json(json!({ "status": "success" })).into_response(),
        Err(e) => (StatusCode::BAD_GATEWAY, Json(json!({ "error": e }))).into_response(),
    }
}

pub(super) async fn peek_topic(State(state): State<AppState>, Path(name): Path<String>) -> impl IntoResponse {
    let base = state.config.debezium_base_url.trim_end_matches('/');
    let mut target_topic = name.clone();
    if let Ok(resp) = state.http.get(format!("{base}/connectors/{name}/config")).send().await {
        if let Ok(cfg) = resp.json::<Value>().await {
            if let Some(t) = cfg["topics"].as_str().and_then(|s| s.split(',').next()).map(str::trim).filter(|s| !s.is_empty()) {
                target_topic = t.to_string();
            } else if let (Some(repl), Some(first_tbl)) = (
                cfg["transforms.route.replacement"].as_str().map(str::trim).filter(|s| !s.is_empty()),
                cfg["table.include.list"].as_str().and_then(|s| s.split(',').find(|x| !x.trim().is_empty() && !x.contains("_dbz_heartbeat"))),
            ) {
                let (sc, tb) = first_tbl.trim().split_once('.').unwrap_or(("public", first_tbl.trim()));
                target_topic = repl.replace("$2", sc).replace("$3", tb);
            } else if let Some(tp) = cfg["topic.prefix"].as_str().map(str::trim).filter(|s| !s.is_empty()) {
                target_topic = tp.to_string();
            }
        }
    }
    match peek_topic_last_records(&state.config.kafka_bootstrap_servers, &target_topic, 10).await {
        Ok(recs) => Json(recs).into_response(),
        Err(e) => Json(json!([{ "error": e }])).into_response(),
    }
}

pub(super) async fn get_pipeline_progress(State(state): State<AppState>, Path(deploy_id): Path<String>) -> impl IntoResponse {
    let Ok(Some(r)) = sqlx::query("SELECT * FROM data_warehouse_pipelines WHERE deploy_id = $1").bind(&deploy_id).fetch_optional(&state.pg).await else {
        return Json(json!({ "error": "Pipeline not found" })).into_response();
    };
    let query: String = r.try_get::<Option<String>, _>("query").ok().flatten().unwrap_or_default();
    let tgt_tbl: String = r.try_get::<Option<String>, _>("target_table").ok().flatten().unwrap_or_default();
    let ch_db: String = r.try_get::<Option<String>, _>("target_database").ok().flatten().unwrap_or_else(|| "default".into());
    let src_id: String = r.try_get::<Option<String>, _>("source_connection_id").ok().flatten().unwrap_or_default();
    let tgt_id: String = r.try_get::<Option<String>, _>("target_connection_id").ok().flatten().unwrap_or_default();
    let mut src_cnt = 0i64;
    let mut tgt_cnt = 0i64;
    if let Ok(spec) = db_drivers::load_conn_spec_by_id(&state.pg, &src_id).await {
        if let Ok((_, rows)) = db_drivers::execute_query_rows(&spec, &state.ssh, &format!("SELECT COUNT(*) AS cnt FROM ({}) _c", query.trim().trim_end_matches(';'))).await {
            src_cnt = rows.first().and_then(|m| m.values().next()).and_then(|v| v.as_i64()).unwrap_or(0);
        }
    }
    if let Ok(spec) = db_drivers::load_conn_spec_by_id(&state.pg, &tgt_id).await {
        if let Ok(val) = db_drivers::clickhouse_query_json(&spec, &state.ssh, &format!("SELECT count() AS cnt FROM `{ch_db}`.`{tgt_tbl}` FINAL WHERE is_deleted = 0")).await {
            tgt_cnt = val["data"][0]["cnt"].as_i64().or_else(|| val["data"][0]["cnt"].as_str().and_then(|s| s.parse().ok())).unwrap_or(0);
        }
    }
    let pct = if src_cnt > 0 { ((tgt_cnt as f64 / src_cnt as f64) * 100.0).min(100.0) } else { 100.0 };
    Json(json!({
        "sourceCount": src_cnt,
        "targetCount": tgt_cnt,
        "percentage": pct,
        "snapshotCompleted": tgt_cnt >= src_cnt
    })).into_response()
}
