use axum::{
    extract::{Path, Query, State},
    response::sse::{Event, KeepAlive, Sse},
    response::IntoResponse,
    Json,
};
use futures_util::stream::Stream;
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::Row;
use std::collections::HashSet;
use std::convert::Infallible;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

use super::deploy::{
    clean_ident, deploy_single_source_pipeline, extract_query_tables, load_source_base_name, send_sse,
};
use crate::features::AppState;
use crate::infra::db_drivers;

pub(super) async fn delete_pipeline_group(
    State(state): State<AppState>,
    Path(deploy_id): Path<String>,
) -> impl IntoResponse {
    let base = state.config.debezium_base_url.trim_end_matches('/');

    let meta = sqlx::query("SELECT * FROM data_warehouse_pipelines WHERE deploy_id = $1")
        .bind(&deploy_id)
        .fetch_optional(&state.pg)
        .await
        .ok()
        .flatten();

    if let Some(ref m) = meta {
        let target_table: String = m.try_get::<Option<String>, _>("target_table").ok().flatten().unwrap_or_default();
        let ch_db: String = m.try_get::<Option<String>, _>("target_database").ok().flatten().unwrap_or_else(|| "default".into());
        let tgt_id: String = m.try_get::<Option<String>, _>("target_connection_id").ok().flatten().unwrap_or_default();
        let src_id: String = m.try_get::<Option<String>, _>("source_connection_id").ok().flatten().unwrap_or_default();

        let src_ids_csv: String = m.try_get::<Option<String>, _>("source_connection_ids").ok().flatten().unwrap_or_default();
        let mut affected_src_ids: HashSet<String> = src_ids_csv
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        if !src_id.trim().is_empty() {
            affected_src_ids.insert(src_id.clone());
        }
        let mut this_base_names: Vec<String> = Vec::new();
        for sid in &affected_src_ids {
            if let Ok(s_spec) = db_drivers::load_conn_spec_by_id(&state.pg, sid).await {
                this_base_names.push(load_source_base_name(&state.pg, &s_spec).await);
            }
        }

        let other_refs: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM data_warehouse_pipelines WHERE target_table = $1 AND deploy_id <> $2",
        )
        .bind(&target_table)
        .bind(&deploy_id)
        .fetch_one(&state.pg)
        .await
        .unwrap_or(0);

        if let Ok(tgt_spec) = db_drivers::load_conn_spec_by_id(&state.pg, &tgt_id).await {
            if !target_table.is_empty() && db_drivers::normalized_driver(&tgt_spec.db_type) == "clickhouse" {
                // Find & drop MVs mv_<target>_* (if shared table, only drop MVs belonging to this pipeline's sources)
                if let Ok(mv_res) = db_drivers::clickhouse_query_json(
                    &tgt_spec,
                    &state.ssh,
                    &format!("SELECT name, dependencies_table FROM system.tables WHERE database = '{ch_db}' AND engine = 'MaterializedView'"),
                ).await {
                    if let Some(arr) = mv_res["data"].as_array() {
                        for mv in arr {
                            let mv_name = mv["name"].as_str().unwrap_or("");
                            if mv_name.starts_with(&format!("mv_{target_table}_")) {
                                let should_drop = if other_refs == 0 {
                                    true
                                } else {
                                    this_base_names.iter().any(|bn| mv_name.contains(&format!("cdc_{bn}_")))
                                };
                                if should_drop {
                                    let _ = db_drivers::clickhouse_execute_raw(&tgt_spec, &state.ssh, &format!("DROP VIEW IF EXISTS `{ch_db}`.`{mv_name}`")).await;
                                }
                            }
                        }
                    }
                }
                if other_refs == 0 {
                    let _ = db_drivers::clickhouse_execute_raw(&tgt_spec, &state.ssh, &format!("DROP VIEW IF EXISTS `{ch_db}`.`v_{target_table}`")).await;
                    let _ = db_drivers::clickhouse_execute_raw(&tgt_spec, &state.ssh, &format!("DROP TABLE IF EXISTS `{ch_db}`.`{target_table}`")).await;
                }

                // Cleanup unreferenced cdc_* landing tables (when dependencies_table is empty)
                if let Ok(cdc_res) = db_drivers::clickhouse_query_json(
                    &tgt_spec,
                    &state.ssh,
                    &format!("SELECT name, dependencies_table FROM system.tables WHERE database = '{ch_db}' AND name LIKE 'cdc_%'"),
                ).await {
                    if let Some(arr) = cdc_res["data"].as_array() {
                        for tbl in arr {
                            let tname = tbl["name"].as_str().unwrap_or("");
                            let deps_empty = tbl["dependencies_table"].as_array().map(|d| d.is_empty()).unwrap_or(true);
                            if deps_empty && (this_base_names.is_empty() || this_base_names.iter().any(|bn| tname.starts_with(&format!("cdc_{bn}_")))) {
                                let _ = db_drivers::clickhouse_execute_raw(&tgt_spec, &state.ssh, &format!("DROP TABLE IF EXISTS `{ch_db}`.`{tname}`")).await;
                            }
                        }
                    }
                }
            }
        }

        // Delete Debezium sink/source connectors ending with -{deploy_id}
        if let Ok(resp) = state.http.get(format!("{base}/connectors")).send().await {
            if let Ok(names) = resp.json::<Vec<String>>().await {
                for n in names {
                    if n.ends_with(&format!("-{deploy_id}")) {
                        let _ = state.http.delete(format!("{base}/connectors/{n}")).send().await;
                    }
                }
            }
        }

        let _ = sqlx::query("DELETE FROM data_warehouse_pipelines WHERE deploy_id = $1")
            .bind(&deploy_id)
            .execute(&state.pg)
            .await;

        // Shared source connector ref-counting & slot cleanup across ALL affected sources
        for sid in &affected_src_ids {
            if let Ok(src_spec) = db_drivers::load_conn_spec_by_id(&state.pg, sid).await {
                let bname = load_source_base_name(&state.pg, &src_spec).await;
                let remaining: Vec<String> = sqlx::query_scalar(
                    "SELECT query FROM data_warehouse_pipelines WHERE source_connection_id = $1 OR source_connection_ids LIKE $2",
                )
                .bind(sid)
                .bind(format!("%{sid}%"))
                .fetch_all(&state.pg)
                .await
                .unwrap_or_default();

                let shared_conn = format!("source-{bname}-shared");
                if remaining.is_empty() {
                    let _ = state.http.delete(format!("{base}/connectors/{shared_conn}")).send().await;
                    let _ = db_drivers::execute_statement(
                        &src_spec,
                        &state.ssh,
                        &format!("SELECT pg_drop_replication_slot('slot_{bname}_shared')"),
                    ).await;
                } else {
                    let mut active_tbls = HashSet::new();
                    for q in remaining {
                        active_tbls.extend(extract_query_tables(&q));
                    }
                    if !active_tbls.is_empty() {
                        if db_drivers::normalized_driver(&src_spec.db_type) == "postgresql" {
                            active_tbls.insert("public._dbz_heartbeat".to_string());
                        }
                        if let Ok(cfg_resp) = state.http.get(format!("{base}/connectors/{shared_conn}/config")).send().await {
                            if let Ok(mut cfg) = cfg_resp.json::<Value>().await {
                                let csv = active_tbls.into_iter().collect::<Vec<_>>().join(",");
                                cfg["table.include.list"] = Value::String(csv);
                                let _ = state.http.put(format!("{base}/connectors/{shared_conn}/config")).json(&cfg).send().await;
                            }
                        }
                    }
                }
            }
        }
    } else {
        let _ = sqlx::query("DELETE FROM data_warehouse_pipelines WHERE deploy_id = $1").bind(&deploy_id).execute(&state.pg).await;
    }

    Json(json!({ "status": "deleted" }))
}

pub(super) async fn resync_pipeline(
    State(state): State<AppState>,
    Path(deploy_id): Path<String>,
    body: Option<Json<Value>>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let (tx, rx) = mpsc::channel::<Result<Event, Infallible>>(32);
    tokio::spawn(async move {
        let mode = body.as_ref().and_then(|b| b.0["mode"].as_str()).unwrap_or("full");
        let explicit_pks: Vec<String> = body
            .as_ref()
            .and_then(|b| b.0["primaryKeys"].as_str())
            .unwrap_or("")
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        let is_full = mode.eq_ignore_ascii_case("full");
        send_sse(&tx, format!("Memulai Resync Pipeline (Deploy ID: {deploy_id}, Mode: {mode})..."));
        if let Ok(Some(r)) = sqlx::query("SELECT * FROM data_warehouse_pipelines WHERE deploy_id = $1").bind(&deploy_id).fetch_optional(&state.pg).await {
            let query: String = r.try_get::<Option<String>, _>("query").ok().flatten().unwrap_or_default();
            let target_table: String = r.try_get::<Option<String>, _>("target_table").ok().flatten().unwrap_or_default();
            let ch_db: String = r.try_get::<Option<String>, _>("target_database").ok().flatten().unwrap_or_else(|| "default".into());
            let src_id: String = r.try_get::<Option<String>, _>("source_connection_id").ok().flatten().unwrap_or_default();
            let tgt_id: String = r.try_get::<Option<String>, _>("target_connection_id").ok().flatten().unwrap_or_default();
            let all_ids: String = r.try_get::<Option<String>, _>("source_connection_ids").ok().flatten().unwrap_or_else(|| src_id.clone());
            let mut all_src_ids: Vec<String> = all_ids
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect();
            if !src_id.trim().is_empty() && !all_src_ids.iter().any(|x| x == &src_id) {
                all_src_ids.insert(0, src_id.clone());
            }
            if let Ok(tgt) = db_drivers::load_conn_spec_by_id(&state.pg, &tgt_id).await {
                let mut effective_pks = explicit_pks.clone();
                if is_full && db_drivers::normalized_driver(&tgt.db_type) == "clickhouse" && !target_table.is_empty() {
                    if effective_pks.is_empty() {
                        if let Ok(sk_res) = db_drivers::clickhouse_query_json(
                            &tgt,
                            &state.ssh,
                            &format!("SELECT sorting_key FROM system.tables WHERE database = '{ch_db}' AND name = '{target_table}' LIMIT 1"),
                        ).await {
                            if let Some(sk) = sk_res["data"][0]["sorting_key"].as_str() {
                                effective_pks = sk
                                    .split(',')
                                    .map(|s| s.trim().trim_matches('`').to_string())
                                    .filter(|s| !s.is_empty() && s != "tuple()")
                                    .collect();
                            }
                        }
                    }
                    send_sse(&tx, format!("🧹 Full clean ClickHouse objects for `{ch_db}`.`{target_table}`..."));
                    if let Ok(mv_res) = db_drivers::clickhouse_query_json(
                        &tgt,
                        &state.ssh,
                        &format!("SELECT name FROM system.tables WHERE database = '{ch_db}' AND engine = 'MaterializedView' AND name LIKE 'mv_{target_table}_%'"),
                    ).await {
                        if let Some(arr) = mv_res["data"].as_array() {
                            for mv in arr {
                                if let Some(mv_name) = mv["name"].as_str() {
                                    let _ = db_drivers::clickhouse_execute_raw(&tgt, &state.ssh, &format!("DROP VIEW IF EXISTS `{ch_db}`.`{mv_name}`")).await;
                                }
                            }
                        }
                    }
                    let _ = db_drivers::clickhouse_execute_raw(&tgt, &state.ssh, &format!("DROP VIEW IF EXISTS `{ch_db}`.`v_{target_table}`")).await;
                    let _ = db_drivers::clickhouse_execute_raw(&tgt, &state.ssh, &format!("DROP TABLE IF EXISTS `{ch_db}`.`{target_table}`")).await;
                    // Also drop unused cdc_* landing tables (dependencies_table empty)
                    if let Ok(cdc_res) = db_drivers::clickhouse_query_json(
                        &tgt,
                        &state.ssh,
                        &format!("SELECT name, dependencies_table FROM system.tables WHERE database = '{ch_db}' AND name LIKE 'cdc_%'"),
                    ).await {
                        if let Some(arr) = cdc_res["data"].as_array() {
                            for tbl in arr {
                                let tname = tbl["name"].as_str().unwrap_or("");
                                let deps_empty = tbl["dependencies_table"].as_array().map(|d| d.is_empty()).unwrap_or(true);
                                if deps_empty && !tname.is_empty() {
                                    let _ = db_drivers::clickhouse_execute_raw(&tgt, &state.ssh, &format!("DROP TABLE IF EXISTS `{ch_db}`.`{tname}`")).await;
                                }
                            }
                        }
                    }
                    let base_dbz = state.config.debezium_base_url.trim_end_matches('/');
                    if let Ok(resp) = state.http.get(format!("{base_dbz}/connectors")).send().await {
                        if let Ok(names) = resp.json::<Vec<String>>().await {
                            for n in names {
                                if n.starts_with("sink-") && n.ends_with(&format!("-{deploy_id}")) {
                                    let _ = state.http.delete(format!("{base_dbz}/connectors/{n}")).send().await;
                                }
                            }
                        }
                    }
                    for sid in &all_src_ids {
                        if let Ok(src) = db_drivers::load_conn_spec_by_id(&state.pg, sid).await {
                            let _ = deploy_single_source_pipeline(&state, &src, &tgt, &query, &target_table, &ch_db, &deploy_id, &all_ids, &effective_pks, &tx).await;
                        }
                    }
                } else {
                    // Non-destructive RESUME mode: backfill landing tables (version=0) + reconcile connectors with snapshot.mode=never
                    send_sse(&tx, format!("🔄 Resume resync (non-destructive) for `{ch_db}`.`{target_table}`..."));
                    let base_dbz = state.config.debezium_base_url.trim_end_matches('/');
                    let tables = extract_query_tables(&query);
                    for sid in &all_src_ids {
                        if let Ok(src) = db_drivers::load_conn_spec_by_id(&state.pg, sid).await {
                            let bname = load_source_base_name(&state.pg, &src).await;
                            if db_drivers::normalized_driver(&tgt.db_type) == "clickhouse"
                                && db_drivers::normalized_driver(&src.db_type) == "postgresql"
                            {
                                let (src_host, src_port) = if src.use_ssh {
                                    let ssh_cfg = crate::infra::ssh_tunnel::SshTunnelConfig {
                                        ssh_host: src.ssh_host.clone(),
                                        ssh_port: src.ssh_port as u16,
                                        ssh_username: src.ssh_username.clone(),
                                        ssh_password: src.ssh_password.clone(),
                                        ssh_key_file: src.ssh_key_file.clone(),
                                        remote_host: src.host.clone(),
                                        remote_port: src.port as u16,
                                    };
                                    let lp = state.ssh.get_or_open_tunnel(&src.id, &ssh_cfg).await.unwrap_or(src.port as u16);
                                    ("172.17.0.1".to_string(), lp as i32)
                                } else if src.host == "localhost" || src.host == "127.0.0.1" {
                                    ("host.docker.internal".to_string(), src.port)
                                } else {
                                    (src.host.clone(), src.port)
                                };
                                for tbl in &tables {
                                    let (sc, raw_t) = tbl.split_once('.').unwrap_or(("public", tbl.as_str()));
                                    let landing = format!("cdc_{bname}_{}_{}", clean_ident(sc), clean_ident(raw_t));
                                    if let Ok(dcols) = db_drivers::get_table_columns_detailed(&src, &state.ssh, sc, raw_t).await {
                                        if !dcols.is_empty() {
                                            let cols_csv: String = dcols.iter().map(|c| format!("`{}`", c.name)).collect::<Vec<_>>().join(", ");
                                            let bf_sql = format!(
                                                "INSERT INTO `{ch_db}`.`{landing}` ({cols_csv}, `version`, `is_deleted`) SELECT {cols_csv}, 0, 0 FROM postgresql('{}:{}', '{}', '{}', '{}', '{}', '{}') SETTINGS session_timezone = 'UTC', max_block_size = 2000, postgresql_connection_pool_size = 1",
                                                src_host, src_port,
                                                src.database.replace('\'', "''"), raw_t.replace('\'', "''"),
                                                src.username.replace('\'', "''"), src.password.replace('\'', "''"),
                                                sc.replace('\'', "''")
                                            );
                                            let _ = db_drivers::clickhouse_execute_raw(&tgt, &state.ssh, &bf_sql).await;
                                        }
                                    }
                                }
                            }
                            let shared_conn = format!("source-{bname}-shared");
                            if let Ok(cfg_resp) = state.http.get(format!("{base_dbz}/connectors/{shared_conn}/config")).send().await {
                                if cfg_resp.status().is_success() {
                                    if let Ok(mut cfg) = cfg_resp.json::<Value>().await {
                                        if let Some(obj) = cfg.as_object_mut() {
                                            obj.remove("name");
                                            obj.insert("snapshot.mode".into(), Value::String("never".into()));
                                        }
                                        let _ = state.http.put(format!("{base_dbz}/connectors/{shared_conn}/config")).json(&cfg).send().await;
                                        let _ = state.http.post(format!("{base_dbz}/connectors/{shared_conn}/restart?includeTasks=true&onlyFailed=true")).send().await;
                                    }
                                } else {
                                    let _ = deploy_single_source_pipeline(&state, &src, &tgt, &query, &target_table, &ch_db, &deploy_id, &all_ids, &effective_pks, &tx).await;
                                }
                            }
                        }
                    }
                    send_sse(&tx, "✅ Resume resync completed (snapshot.mode=never).");
                }
                if db_drivers::normalized_driver(&tgt.db_type) == "clickhouse" && !target_table.is_empty() {
                    let _ = db_drivers::clickhouse_execute_raw(&tgt, &state.ssh, &format!("OPTIMIZE TABLE `{ch_db}`.`{target_table}` FINAL DEDUPLICATE")).await;
                }
            }
        } else {
            send_sse(&tx, "ERROR: Pipeline metadata not found");
        }
    });
    Sse::new(ReceiverStream::new(rx)).keep_alive(KeepAlive::default())
}

pub(super) async fn backfill_cdc_pipeline(
    State(state): State<AppState>,
    Path(deploy_id): Path<String>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let (tx, rx) = mpsc::channel::<Result<Event, Infallible>>(16);
    tokio::spawn(async move {
        let Some(r) = sqlx::query("SELECT * FROM data_warehouse_pipelines WHERE deploy_id = $1")
            .bind(&deploy_id)
            .fetch_optional(&state.pg)
            .await
            .ok()
            .flatten()
        else {
            send_sse(&tx, "ERROR: Pipeline metadata not found");
            return;
        };
        let query: String = r.try_get::<Option<String>, _>("query").ok().flatten().unwrap_or_default();
        let target_table: String = r.try_get::<Option<String>, _>("target_table").ok().flatten().unwrap_or_default();
        let ch_db: String = r.try_get::<Option<String>, _>("target_database").ok().flatten().unwrap_or_else(|| "default".into());
        let src_id: String = r.try_get::<Option<String>, _>("source_connection_id").ok().flatten().unwrap_or_default();
        let tgt_id: String = r.try_get::<Option<String>, _>("target_connection_id").ok().flatten().unwrap_or_default();

        if let (Ok(src), Ok(tgt)) = (
            db_drivers::load_conn_spec_by_id(&state.pg, &src_id).await,
            db_drivers::load_conn_spec_by_id(&state.pg, &tgt_id).await,
        ) {
            send_sse(&tx, format!("Starting direct PostgreSQL -> ClickHouse backfill for `{target_table}`..."));
            let bname = load_source_base_name(&state.pg, &src).await;
            let tables = extract_query_tables(&query);
            for tbl in tables {
                let (schema, raw_t) = tbl.split_once('.').unwrap_or(("public", &tbl));
                let landing = format!("cdc_{bname}_{}_{}", clean_ident(schema), clean_ident(raw_t));
                let dest_tbl = if db_drivers::clickhouse_query_json(
                    &tgt,
                    &state.ssh,
                    &format!("EXISTS TABLE `{ch_db}`.`{landing}`"),
                ).await.ok().and_then(|v| v["data"][0]["result"].as_u64()).unwrap_or(0) == 1 {
                    landing
                } else {
                    target_table.clone()
                };
                let pg_fn = format!(
                    "postgresql('{}:{}', '{}', '{}', '{}', '{}', '{}')",
                    src.host, src.port, src.database, raw_t, src.username, src.password, schema
                );
                let sql = format!(
                    "INSERT INTO `{ch_db}`.`{dest_tbl}` SELECT *, now64(3) AS sync_dt, 0 AS version, 0 AS is_deleted FROM {pg_fn} SETTINGS session_timezone = 'UTC', max_block_size = 2000, postgresql_connection_pool_size = 1"
                );
                match db_drivers::clickhouse_execute_raw(&tgt, &state.ssh, &sql).await {
                    Ok(_) => send_sse(&tx, format!("Backfilled table `{schema}.{raw_t}` -> `{dest_tbl}` OK.")),
                    Err(_) => {
                        let fallback_sql = format!("INSERT INTO `{ch_db}`.`{dest_tbl}` SELECT *, 0 AS version, 0 AS is_deleted FROM {pg_fn} SETTINGS session_timezone = 'UTC', max_block_size = 2000, postgresql_connection_pool_size = 1");
                        match db_drivers::clickhouse_execute_raw(&tgt, &state.ssh, &fallback_sql).await {
                            Ok(_) => send_sse(&tx, format!("Backfilled `{schema}.{raw_t}` -> `{dest_tbl}` OK.")),
                            Err(e2) => send_sse(&tx, format!("Note on `{schema}.{raw_t}`: {e2}")),
                        }
                    }
                }
            }
            let _ = db_drivers::clickhouse_execute_raw(&tgt, &state.ssh, &format!("OPTIMIZE TABLE `{ch_db}`.`{target_table}` FINAL")).await;
        }
        send_sse(&tx, "DONE");
    });
    Sse::new(ReceiverStream::new(rx)).keep_alive(KeepAlive::default())
}

pub(super) async fn update_pipeline_query(
    State(state): State<AppState>,
    Path(deploy_id): Path<String>,
    Json(body): Json<Value>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let (tx, rx) = mpsc::channel::<Result<Event, Infallible>>(16);
    tokio::spawn(async move {
        let new_q = body["query"].as_str().unwrap_or("");
        send_sse(&tx, format!("Updating query & ClickHouse schema for pipeline {deploy_id}..."));
        let _ = sqlx::query("UPDATE data_warehouse_pipelines SET query=$2 WHERE deploy_id=$1")
            .bind(&deploy_id)
            .bind(new_q)
            .execute(&state.pg)
            .await;
        if let Ok(Some(r)) = sqlx::query("SELECT * FROM data_warehouse_pipelines WHERE deploy_id = $1").bind(&deploy_id).fetch_optional(&state.pg).await {
            let target_table: String = r.try_get::<Option<String>, _>("target_table").ok().flatten().unwrap_or_default();
            let ch_db: String = r.try_get::<Option<String>, _>("target_database").ok().flatten().unwrap_or_else(|| "default".into());
            let src_id: String = r.try_get::<Option<String>, _>("source_connection_id").ok().flatten().unwrap_or_default();
            let tgt_id: String = r.try_get::<Option<String>, _>("target_connection_id").ok().flatten().unwrap_or_default();
            let all_ids: String = r.try_get::<Option<String>, _>("source_connection_ids").ok().flatten().unwrap_or_else(|| src_id.clone());
            let mut all_src_ids: Vec<String> = all_ids
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect();
            if !src_id.trim().is_empty() && !all_src_ids.iter().any(|x| x == &src_id) {
                all_src_ids.insert(0, src_id.clone());
            }
            if let Ok(tgt) = db_drivers::load_conn_spec_by_id(&state.pg, &tgt_id).await {
                if db_drivers::normalized_driver(&tgt.db_type) == "clickhouse" && !target_table.is_empty() {
                    // Diff existing ClickHouse columns vs new query columns and ALTER TABLE ADD/DROP
                    if let Some(first_sid) = all_src_ids.first() {
                        if let Ok(first_src) = db_drivers::load_conn_spec_by_id(&state.pg, first_sid).await {
                            let preview_sql = format!("SELECT * FROM ({}) _upd_q LIMIT 1", new_q.trim().trim_end_matches(';'));
                            if let Ok((new_cols, _)) = db_drivers::execute_query_rows(&first_src, &state.ssh, &preview_sql).await {
                                if let Ok(desc_res) = db_drivers::clickhouse_query_json(
                                    &tgt,
                                    &state.ssh,
                                    &format!("DESCRIBE TABLE `{ch_db}`.`{target_table}`"),
                                ).await {
                                    let existing_cols: HashSet<String> = desc_res["data"]
                                        .as_array()
                                        .map(|arr| {
                                            arr.iter()
                                                .filter_map(|c| c["name"].as_str().map(|s| s.to_ascii_lowercase()))
                                                .collect()
                                        })
                                        .unwrap_or_default();
                                    let new_col_set: HashSet<String> = new_cols.iter().map(|c| c.to_ascii_lowercase()).collect();
                                    for c in &new_cols {
                                        if !existing_cols.contains(&c.to_ascii_lowercase()) {
                                            send_sse(&tx, format!("➕ ALTER TABLE ADD COLUMN `{c}`..."));
                                            let _ = db_drivers::clickhouse_execute_raw(
                                                &tgt,
                                                &state.ssh,
                                                &format!("ALTER TABLE `{ch_db}`.`{target_table}` ADD COLUMN IF NOT EXISTS `{c}` Nullable(String)"),
                                            ).await;
                                        }
                                    }
                                    for ec in &existing_cols {
                                        if !new_col_set.contains(ec) && !matches!(ec.as_str(), "sync_dt" | "version" | "is_deleted" | "id") {
                                            send_sse(&tx, format!("➖ ALTER TABLE DROP COLUMN `{ec}`..."));
                                            let _ = db_drivers::clickhouse_execute_raw(
                                                &tgt,
                                                &state.ssh,
                                                &format!("ALTER TABLE `{ch_db}`.`{target_table}` DROP COLUMN IF EXISTS `{ec}`"),
                                            ).await;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    // Drop old MVs so they are recreated with the updated query
                    if let Ok(mv_res) = db_drivers::clickhouse_query_json(
                        &tgt,
                        &state.ssh,
                        &format!("SELECT name FROM system.tables WHERE database = '{ch_db}' AND engine = 'MaterializedView' AND name LIKE 'mv_{target_table}_%'"),
                    ).await {
                        if let Some(arr) = mv_res["data"].as_array() {
                            for mv in arr {
                                if let Some(mv_name) = mv["name"].as_str() {
                                    let _ = db_drivers::clickhouse_execute_raw(&tgt, &state.ssh, &format!("DROP VIEW IF EXISTS `{ch_db}`.`{mv_name}`")).await;
                                }
                            }
                        }
                    }
                }
                for sid in &all_src_ids {
                    if let Ok(src) = db_drivers::load_conn_spec_by_id(&state.pg, sid).await {
                        let _ = deploy_single_source_pipeline(&state, &src, &tgt, new_q, &target_table, &ch_db, &deploy_id, &all_ids, &[], &tx).await;
                    }
                }
                if db_drivers::normalized_driver(&tgt.db_type) == "clickhouse" && !target_table.is_empty() {
                    let _ = db_drivers::clickhouse_execute_raw(&tgt, &state.ssh, &format!("OPTIMIZE TABLE `{ch_db}`.`{target_table}` FINAL DEDUPLICATE")).await;
                }
            }
        }
        send_sse(&tx, "Query updated and saved.");
    });
    Sse::new(ReceiverStream::new(rx)).keep_alive(KeepAlive::default())
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct RenameQuery {
    new_name: String,
}

pub(super) async fn rename_pipeline(
    State(state): State<AppState>,
    Path(deploy_id): Path<String>,
    Query(q): Query<RenameQuery>,
) -> impl IntoResponse {
    let new_clean = clean_ident(q.new_name.trim());
    if let Ok(Some(r)) = sqlx::query("SELECT target_table, target_database, target_connection_id FROM data_warehouse_pipelines WHERE deploy_id = $1")
        .bind(&deploy_id)
        .fetch_optional(&state.pg)
        .await
    {
        let old_tbl: String = r.try_get::<Option<String>, _>("target_table").ok().flatten().unwrap_or_default();
        let ch_db: String = r.try_get::<Option<String>, _>("target_database").ok().flatten().unwrap_or_else(|| "default".into());
        let tgt_id: String = r.try_get::<Option<String>, _>("target_connection_id").ok().flatten().unwrap_or_default();
        if !old_tbl.is_empty() && old_tbl != new_clean {
            if let Ok(tgt) = db_drivers::load_conn_spec_by_id(&state.pg, &tgt_id).await {
                if db_drivers::normalized_driver(&tgt.db_type) == "clickhouse" {
                    let _ = db_drivers::clickhouse_execute_raw(&tgt, &state.ssh, &format!("RENAME TABLE `{ch_db}`.`{old_tbl}` TO `{ch_db}`.`{new_clean}`")).await;
                    let _ = db_drivers::clickhouse_execute_raw(&tgt, &state.ssh, &format!("DROP VIEW IF EXISTS `{ch_db}`.`v_{old_tbl}`")).await;
                    let _ = db_drivers::clickhouse_execute_raw(&tgt, &state.ssh, &format!("CREATE OR REPLACE VIEW `{ch_db}`.`v_{new_clean}` AS SELECT * FROM `{ch_db}`.`{new_clean}` FINAL WHERE is_deleted = 0")).await;
                    // Rename/recreate any Materialized Views mv_{old_tbl}_* pointing to the renamed table
                    if let Ok(mv_res) = db_drivers::clickhouse_query_json(
                        &tgt,
                        &state.ssh,
                        &format!("SELECT name, create_table_query FROM system.tables WHERE database = '{ch_db}' AND engine = 'MaterializedView' AND name LIKE 'mv_{old_tbl}_%'"),
                    ).await {
                        if let Some(arr) = mv_res["data"].as_array() {
                            for mv in arr {
                                let old_mv = mv["name"].as_str().unwrap_or("");
                                let create_sql = mv["create_table_query"].as_str().unwrap_or("");
                                if !old_mv.is_empty() && !create_sql.is_empty() {
                                    let new_mv = old_mv.replacen(&format!("mv_{old_tbl}_"), &format!("mv_{new_clean}_"), 1);
                                    let updated_sql = create_sql
                                        .replace(old_mv, &new_mv)
                                        .replace(&format!("TO {ch_db}.{old_tbl}"), &format!("TO {ch_db}.{new_clean}"))
                                        .replace(&format!("TO `{ch_db}`.`{old_tbl}`"), &format!("TO `{ch_db}`.`{new_clean}`"));
                                    let _ = db_drivers::clickhouse_execute_raw(&tgt, &state.ssh, &format!("DROP VIEW IF EXISTS `{ch_db}`.`{old_mv}`")).await;
                                    let _ = db_drivers::clickhouse_execute_raw(&tgt, &state.ssh, &updated_sql).await;
                                }
                            }
                        }
                    }
                    let base_dbz = state.config.debezium_base_url.trim_end_matches('/');
                    if let Ok(list_resp) = state.http.get(format!("{base_dbz}/connectors")).send().await {
                        if let Ok(names) = list_resp.json::<Vec<String>>().await {
                            for old_sink in names {
                                if old_sink.starts_with("sink-") && old_sink.ends_with(&format!("-{deploy_id}")) {
                                    let new_sink = old_sink.replace(&format!("-{old_tbl}-{deploy_id}"), &format!("-{new_clean}-{deploy_id}"));
                                    if let Ok(resp) = state.http.get(format!("{base_dbz}/connectors/{old_sink}/config")).send().await {
                                        if resp.status().is_success() {
                                            if let Ok(mut cfg) = resp.json::<Value>().await {
                                                if let Some(obj) = cfg.as_object_mut() {
                                                    obj.remove("name");
                                                }
                                                if let Some(tmap) = cfg["topic2TableMap"].as_str() {
                                                    cfg["topic2TableMap"] = Value::String(tmap.replace(&format!("={old_tbl}"), &format!("={new_clean}")));
                                                }
                                                let _ = state.http.delete(format!("{base_dbz}/connectors/{old_sink}")).send().await;
                                                let _ = super::deploy::register_connector(&state, &new_sink, &cfg).await;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    let _ = sqlx::query("UPDATE data_warehouse_pipelines SET target_table=$2 WHERE deploy_id=$1")
        .bind(&deploy_id)
        .bind(&new_clean)
        .execute(&state.pg)
        .await;
    Json(json!({ "status": "success", "newName": new_clean }))
}
