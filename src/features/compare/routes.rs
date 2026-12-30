use axum::{
    extract::{Multipart, Path, Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use calamine::{open_workbook_from_rs, Data, Reader, Xls, Xlsx};
use regex::Regex;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::io::Cursor;
use std::time::Instant;
use uuid::Uuid;

use super::{engine, export};
use crate::infra::db_drivers;
use crate::features::AppState;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/ping", get(ping))
        .route("/api/warmup", post(warmup))
        .route("/api/schemas", post(post_schemas))
        .route("/api/tables", post(post_tables))
        .route("/api/columns", post(post_columns))
        .route("/api/primary-keys", post(post_primary_keys))
        .route("/api/table-info", post(post_table_info))
        .route("/api/execute-query", post(execute_query))
        .route("/api/compare", post(compare_stream))
        .route("/api/compare-batch", post(compare_batch))
        .route("/api/compare-count", post(compare_count))
        .route("/api/data-sync", post(data_sync))
        .route("/api/schema-compare", post(schema_compare))
        .route("/api/schema-compare-all", post(schema_compare_all))
        .route("/api/export-excel", post(export_excel))
        .route("/api/export-pdf", post(export_pdf))
        .route("/api/excel/upload", post(excel_upload))
        .route("/api/excel/drop", post(excel_drop))
        .route("/api/connections/:id/schemas/:schema/views", get(explorer_views))
        .route(
            "/api/connections/:id/schemas/:schema/tables/:table/indexes",
            get(explorer_indexes),
        )
        .route(
            "/api/connections/:id/schemas/:schema/tables/:table/foreign-keys",
            get(explorer_fks),
        )
        .route(
            "/api/connections/:id/schemas/:schema/tables/:table/ddl",
            get(explorer_ddl),
        )
        .route(
            "/api/connections/:id/schemas/:schema/tables/:table/stats",
            get(explorer_stats),
        )
        .route(
            "/api/connections/:id/schemas/:schema/tables/:table/preview",
            post(explorer_preview),
        )
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExportQuery {
    #[serde(default = "default_all")]
    filter_status: String,
}

fn default_all() -> String {
    "ALL".to_string()
}

async fn ping() -> impl IntoResponse {
    Json(json!({
        "status": "UP",
        "timestamp": chrono::Utc::now().timestamp_millis()
    }))
}

async fn warmup(
    State(state): State<AppState>,
    Json(conns): Json<Vec<Value>>,
) -> impl IntoResponse {
    for c in conns {
        if let Ok(spec) = db_drivers::resolve_conn_from_json(&state.pg, &c).await {
            let _ = db_drivers::test_connection(&spec, &state.ssh).await;
        }
    }
    Json(json!({ "success": true }))
}

async fn post_schemas(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let spec = match db_drivers::resolve_conn_from_json(&state.pg, &body).await {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    };
    match db_drivers::list_schemas(&spec, &state.ssh).await {
        Ok(list) => (StatusCode::OK, Json(json!(list))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    }
}

async fn post_tables(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let spec = match db_drivers::resolve_conn_from_json(&state.pg, &body).await {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    };
    let schema = spec.schema.clone();
    match db_drivers::list_tables(&spec, &state.ssh, &schema).await {
        Ok(list) => (StatusCode::OK, Json(json!(list))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    }
}

async fn post_columns(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let conn_val = body.get("connection").unwrap_or(&Value::Null);
    let tbl = body.get("tableName").and_then(|v| v.as_str()).unwrap_or("");
    let spec = match db_drivers::resolve_conn_from_json(&state.pg, conn_val).await {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    };
    match db_drivers::get_table_columns_detailed(&spec, &state.ssh, "", tbl).await {
        Ok(cols) => {
            let names: Vec<String> = cols.into_iter().map(|c| c.name).collect();
            (StatusCode::OK, Json(json!(names)))
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    }
}

async fn post_primary_keys(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let conn_val = body.get("connection").unwrap_or(&Value::Null);
    let tbl = body.get("tableName").and_then(|v| v.as_str()).unwrap_or("");
    let spec = match db_drivers::resolve_conn_from_json(&state.pg, conn_val).await {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    };
    match db_drivers::get_primary_keys(&spec, &state.ssh, "", tbl).await {
        Ok(pks) => (StatusCode::OK, Json(json!(pks))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    }
}

async fn post_table_info(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let conn_val = body.get("connection").unwrap_or(&Value::Null);
    let tbl = body.get("tableName").and_then(|v| v.as_str()).unwrap_or("");
    let spec = match db_drivers::resolve_conn_from_json(&state.pg, conn_val).await {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    };
    match db_drivers::get_table_columns_detailed(&spec, &state.ssh, "", tbl).await {
        Ok(cols) => {
            let list: Vec<Value> = cols
                .into_iter()
                .map(|c| {
                    json!({
                        "columnName": c.name,
                        "status": "IDENTICAL",
                        "sourceType": c.data_type,
                        "targetType": c.data_type,
                        "sourceNullable": if c.nullable { "YES" } else { "NO" },
                        "targetNullable": if c.nullable { "YES" } else { "NO" },
                        "sourceSize": c.column_size,
                        "targetSize": c.column_size,
                        "primaryKeySource": c.is_pk,
                        "primaryKeyTarget": c.is_pk
                    })
                })
                .collect();
            (StatusCode::OK, Json(json!(list)))
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    }
}

async fn explorer_views(
    State(state): State<AppState>,
    Path((id, schema)): Path<(String, String)>,
) -> impl IntoResponse {
    let spec = match db_drivers::load_conn_spec_by_id(&state.pg, &id).await {
        Ok(s) => s,
        Err(e) => return (StatusCode::NOT_FOUND, Json(json!({ "error": e }))),
    };
    match db_drivers::list_views(&spec, &state.ssh, &schema).await {
        Ok(rows) => (StatusCode::OK, Json(json!(rows))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    }
}

async fn explorer_indexes(
    State(state): State<AppState>,
    Path((id, schema, table)): Path<(String, String, String)>,
) -> impl IntoResponse {
    let spec = match db_drivers::load_conn_spec_by_id(&state.pg, &id).await {
        Ok(s) => s,
        Err(e) => return (StatusCode::NOT_FOUND, Json(json!({ "error": e }))),
    };
    match db_drivers::list_indexes(&spec, &state.ssh, &schema, &table).await {
        Ok(rows) => (StatusCode::OK, Json(json!(rows))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    }
}

async fn explorer_fks(
    State(state): State<AppState>,
    Path((id, schema, table)): Path<(String, String, String)>,
) -> impl IntoResponse {
    let spec = match db_drivers::load_conn_spec_by_id(&state.pg, &id).await {
        Ok(s) => s,
        Err(e) => return (StatusCode::NOT_FOUND, Json(json!({ "error": e }))),
    };
    match db_drivers::list_foreign_keys(&spec, &state.ssh, &schema, &table).await {
        Ok(rows) => (StatusCode::OK, Json(json!(rows))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    }
}

async fn explorer_ddl(
    State(state): State<AppState>,
    Path((id, schema, table)): Path<(String, String, String)>,
) -> impl IntoResponse {
    let spec = match db_drivers::load_conn_spec_by_id(&state.pg, &id).await {
        Ok(s) => s,
        Err(e) => return (StatusCode::NOT_FOUND, Json(json!({ "error": e }))),
    };
    match db_drivers::get_table_ddl(&spec, &state.ssh, &schema, &table).await {
        Ok(ddl) => (StatusCode::OK, Json(json!({ "ddl": ddl }))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    }
}

async fn explorer_stats(
    State(state): State<AppState>,
    Path((id, schema, table)): Path<(String, String, String)>,
) -> impl IntoResponse {
    let spec = match db_drivers::load_conn_spec_by_id(&state.pg, &id).await {
        Ok(s) => s,
        Err(e) => return (StatusCode::NOT_FOUND, Json(json!({ "error": e }))),
    };
    match db_drivers::get_table_stats(&spec, &state.ssh, &schema, &table).await {
        Ok(rows) => (StatusCode::OK, Json(json!(rows))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    }
}

async fn explorer_preview(
    State(state): State<AppState>,
    Path((id, schema, table)): Path<(String, String, String)>,
) -> impl IntoResponse {
    let spec = match db_drivers::load_conn_spec_by_id(&state.pg, &id).await {
        Ok(s) => s,
        Err(e) => return (StatusCode::NOT_FOUND, Json(json!({ "error": e }))),
    };
    let qualified = db_drivers::format_qualified_table(&spec, &schema, &table);
    let sql = if db_drivers::normalized_driver(&spec.db_type) == "sqlserver" {
        format!("SELECT TOP 200 * FROM {qualified}")
    } else {
        format!("SELECT * FROM {qualified} LIMIT 200")
    };
    match db_drivers::execute_query_rows(&spec, &state.ssh, &sql).await {
        Ok((_, rows)) => (StatusCode::OK, Json(json!(rows))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    }
}

async fn execute_query(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    let conn_val = body.get("connection").unwrap_or(&Value::Null);
    let sql = body.get("query").and_then(|v| v.as_str()).unwrap_or("").trim();
    let mut ndjson = String::new();

    if sql.is_empty() {
        ndjson.push_str(&json!({ "type": "error", "message": "Query cannot be empty" }).to_string());
        ndjson.push('\n');
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/event-stream;charset=UTF-8")],
            ndjson,
        )
            .into_response();
    }

    let spec = match db_drivers::resolve_conn_from_json(&state.pg, conn_val).await {
        Ok(s) => s,
        Err(e) => {
            ndjson.push_str(&json!({ "type": "error", "message": e }).to_string());
            ndjson.push('\n');
            return (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "text/event-stream;charset=UTF-8")],
                ndjson,
            )
                .into_response();
        }
    };

    let stripped_sql = {
        let mut s = sql.trim_start();
        loop {
            if let Some(rest) = s.strip_prefix("--") {
                s = rest.split_once('\n').map(|(_, after)| after).unwrap_or("").trim_start();
            } else if let Some(rest) = s.strip_prefix("/*") {
                s = rest.split_once("*/").map(|(_, after)| after).unwrap_or("").trim_start();
            } else {
                break;
            }
        }
        s
    };
    let upper = stripped_sql.to_ascii_uppercase();
    let is_select = upper.starts_with("SELECT")
        || upper.starts_with("WITH")
        || upper.starts_with("SHOW")
        || upper.starts_with("DESCRIBE")
        || upper.starts_with("EXPLAIN")
        || upper.contains(" RETURNING ");

    if is_select {
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<String, std::io::Error>>(256);
        let ssh_c = state.ssh.clone();
        let sql_owned = sql.to_string();
        tokio::spawn(async move {
            db_drivers::stream_query_ndjson(&spec, &ssh_c, &sql_owned, tx).await;
        });
        let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "text/event-stream;charset=UTF-8")],
            axum::body::Body::from_stream(stream),
        )
            .into_response();
    } else {
        match db_drivers::execute_statement(&spec, &state.ssh, sql).await {
            Ok(affected) => {
                ndjson.push_str(&json!({ "type": "columns", "data": ["rowsAffected"] }).to_string());
                ndjson.push('\n');
                ndjson.push_str(
                    &json!({ "type": "row", "data": { "rowsAffected": affected } }).to_string(),
                );
                ndjson.push('\n');
                ndjson.push_str(
                    &json!({ "type": "summary", "data": { "totalRows": 1 } }).to_string(),
                );
                ndjson.push('\n');
            }
            Err(e) => {
                ndjson.push_str(&json!({ "type": "error", "message": e }).to_string());
                ndjson.push('\n');
            }
        }
    }

    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/event-stream;charset=UTF-8")],
        ndjson,
    )
        .into_response()
}

fn str_list(body: &Value, key: &str) -> Vec<String> {
    body.get(key)
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|x| x.as_str().map(|s| s.trim().to_string()))
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

async fn run_compare_internal(
    state: &AppState,
    body: &Value,
    limit_override: Option<(usize, usize)>,
) -> Result<(engine::CompareOutput, db_drivers::TargetConnSpec, db_drivers::TargetConnSpec), String> {
    let mut src_specs: Vec<db_drivers::TargetConnSpec> = Vec::new();
    if let Some(arr) = body.get("sourceConnections").and_then(|v| v.as_array()) {
        for item in arr {
            if !item.is_null() {
                src_specs.push(db_drivers::resolve_conn_from_json(&state.pg, item).await?);
            }
        }
    }
    if src_specs.is_empty() {
        let src_val = body.get("sourceConnection").unwrap_or(&Value::Null);
        if let Some(id_str) = src_val.get("id").and_then(|v| v.as_str()).filter(|s| s.contains(',')) {
            for sid in id_str.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                src_specs.push(db_drivers::load_conn_spec_by_id(&state.pg, sid).await?);
            }
        } else {
            src_specs.push(db_drivers::resolve_conn_from_json(&state.pg, src_val).await?);
        }
    }
    let src_spec = src_specs[0].clone();
    let tgt_spec = db_drivers::resolve_conn_from_json(
        &state.pg,
        body.get("targetConnection").unwrap_or(&Value::Null),
    )
    .await?;

    let table_name = body.get("tableName").and_then(|v| v.as_str());
    let custom_src = body.get("customQuerySource").and_then(|v| v.as_str());
    let custom_tgt = body.get("customQueryTarget").and_then(|v| v.as_str());
    let mut pks = str_list(body, "primaryKeys");
    let excludes = str_list(body, "excludeColumns");
    let sorts = str_list(body, "sortColumns");
    if pks.is_empty() {
        if let Some(tbl) = table_name.map(str::trim).filter(|s| !s.is_empty()) {
            if let Ok(auto_pks) = db_drivers::get_primary_keys(&src_spec, &state.ssh, &src_spec.schema, tbl).await {
                if !auto_pks.is_empty() {
                    pks = auto_pks;
                }
            }
        }
    }
    if pks.is_empty() && !sorts.is_empty() {
        pks = sorts.clone();
    }
    if limit_override.is_some() && pks.is_empty() && sorts.is_empty() {
        return Err("primaryKeys atau sortColumns wajib diisi untuk compare-batch.".to_string());
    }
    let return_matched = body
        .get("returnMatchedRows")
        .and_then(|v| v.as_bool())
        .unwrap_or(true);

    let mut q_src = engine::build_query_for_compare(&src_spec, table_name, custom_src, &sorts)?;
    let mut q_tgt = engine::build_query_for_compare(&tgt_spec, table_name, custom_tgt, &sorts)?;

    let (src_cols, src_rows, tgt_cols, tgt_rows) = if let Some((limit, offset)) = limit_override {
        q_src = wrap_paginated_query(&src_spec, &q_src, limit, offset);
        let (sc, sr) = db_drivers::execute_query_rows(&src_spec, &state.ssh, &q_src).await?;
        let (tc, tr) = if !pks.is_empty() && !sr.is_empty() {
            let clean_tgt = q_tgt.trim().trim_end_matches(';');
            let in_q = if pks.len() == 1 {
                let pk = &pks[0];
                let vals: Vec<String> = sr
                    .iter()
                    .filter_map(|r| {
                        r.iter()
                            .find(|(k, _)| k.eq_ignore_ascii_case(pk))
                            .map(|(_, v)| db_drivers::value_to_sql_literal(v))
                    })
                    .collect();
                if vals.is_empty() {
                    None
                } else {
                    let qpk = match db_drivers::normalized_driver(&tgt_spec.db_type).as_str() {
                        "mysql" | "mariadb" | "clickhouse" => format!("`{}`", pk.replace('`', "``")),
                        "sqlserver" => format!("[{}]", pk.replace(']', "]]")),
                        _ => format!("\"{}\"", pk.replace('"', "\"\"")),
                    };
                    Some(format!("SELECT * FROM ({clean_tgt}) _tgt_batch WHERE {qpk} IN ({})", vals.join(", ")))
                }
            } else {
                let conds: Vec<String> = sr
                    .iter()
                    .map(|r| {
                        let parts: Vec<String> = pks
                            .iter()
                            .map(|pk| {
                                let v = r
                                    .iter()
                                    .find(|(k, _)| k.eq_ignore_ascii_case(pk))
                                    .map(|(_, v)| v)
                                    .unwrap_or(&Value::Null);
                                let qpk = match db_drivers::normalized_driver(&tgt_spec.db_type).as_str() {
                                    "mysql" | "mariadb" | "clickhouse" => format!("`{}`", pk.replace('`', "``")),
                                    "sqlserver" => format!("[{}]", pk.replace(']', "]]")),
                                    _ => format!("\"{}\"", pk.replace('"', "\"\"")),
                                };
                                format!("{qpk} = {}", db_drivers::value_to_sql_literal(v))
                            })
                            .collect();
                        format!("({})", parts.join(" AND "))
                    })
                    .collect();
                if conds.is_empty() {
                    None
                } else {
                    Some(format!("SELECT * FROM ({clean_tgt}) _tgt_batch WHERE {}", conds.join(" OR ")))
                }
            };
            if let Some(tq) = in_q {
                db_drivers::execute_query_rows(&tgt_spec, &state.ssh, &tq).await?
            } else {
                (sc.clone(), Vec::new())
            }
        } else {
            q_tgt = wrap_paginated_query(&tgt_spec, &q_tgt, limit, offset);
            db_drivers::execute_query_rows(&tgt_spec, &state.ssh, &q_tgt).await?
        };
        (sc, sr, tc, tr)
    } else {
        let src_fut = async {
            if src_specs.len() == 1 {
                db_drivers::execute_query_rows(&src_specs[0], &state.ssh, &q_src).await
            } else {
                let mut datasets = Vec::with_capacity(src_specs.len());
                for spec in &src_specs {
                    let res = db_drivers::execute_query_rows(spec, &state.ssh, &q_src)
                        .await
                        .map_err(|e| format!("[{}] {}", spec.database, e))?;
                    datasets.push(res);
                }
                Ok(engine::merge_multi_source_rows(datasets, &pks))
            }
        };
        let (src_res, tgt_res) = tokio::join!(
            src_fut,
            db_drivers::execute_query_rows(&tgt_spec, &state.ssh, &q_tgt)
        );
        let (sc, sr) = src_res?;
        let (tc, tr) = tgt_res?;
        (sc, sr, tc, tr)
    };

    let out = engine::compare_datasets(
        src_cols,
        src_rows,
        tgt_cols,
        tgt_rows,
        &pks,
        &excludes,
        return_matched,
    );
    Ok((out, src_spec, tgt_spec))
}

fn wrap_paginated_query(spec: &db_drivers::TargetConnSpec, sql: &str, limit: usize, offset: usize) -> String {
    let clean = sql.trim().trim_end_matches(';');
    if db_drivers::normalized_driver(&spec.db_type) == "sqlserver" {
        if clean.to_ascii_uppercase().contains("ORDER BY") {
            format!("{clean} OFFSET {offset} ROWS FETCH NEXT {limit} ROWS ONLY")
        } else {
            format!("SELECT * FROM ({clean}) AS _sub ORDER BY (SELECT NULL) OFFSET {offset} ROWS FETCH NEXT {limit} ROWS ONLY")
        }
    } else {
        format!("SELECT * FROM ({clean}) AS _sub LIMIT {limit} OFFSET {offset}")
    }
}

async fn compare_stream(State(state): State<AppState>, Json(body): Json<Value>) -> Response {
    match run_compare_internal(&state, &body, None).await {
        Ok((out, _, _)) => {
            let (tx, rx) = tokio::sync::mpsc::channel::<Result<String, std::io::Error>>(256);
            tokio::spawn(async move {
                if tx.send(Ok(format!("{}\n", json!({ "type": "columns", "data": out.columns })))).await.is_err() {
                    return;
                }
                for row in &out.rows {
                    let line = if row.status == "MATCH" {
                        let vals: Vec<Value> = out
                            .columns
                            .iter()
                            .map(|c| {
                                row.cells
                                    .get(c)
                                    .and_then(|v| v.get("sourceValue"))
                                    .cloned()
                                    .unwrap_or(Value::Null)
                            })
                            .collect();
                        format!("{}\n", json!({ "type": "m", "k": row.row_key, "v": vals }))
                    } else {
                        format!("{}\n", json!({ "type": "row", "data": row }))
                    };
                    if tx.send(Ok(line)).await.is_err() {
                        return;
                    }
                }
                let total_diffs = out.different_count + out.source_only_count + out.target_only_count;
                let _ = tx.send(Ok(format!(
                    "{}\n",
                    json!({
                        "type": "summary",
                        "data": {
                            "totalSourceRows": out.total_source_rows,
                            "totalTargetRows": out.total_target_rows,
                            "totalDifferences": total_diffs
                        }
                    })
                ))).await;
            });
            let stream = tokio_stream::wrappers::ReceiverStream::new(rx);
            (
                StatusCode::OK,
                [(header::CONTENT_TYPE, "application/octet-stream")],
                axum::body::Body::from_stream(stream),
            )
                .into_response()
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))).into_response(),
    }
}

async fn compare_batch(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let started = Instant::now();
    let batch_size = body
        .get("batchSize")
        .and_then(|v| v.as_u64())
        .unwrap_or(5000)
        .clamp(1, 5000) as usize;
    let offset = body.get("offset").and_then(|v| v.as_u64()).unwrap_or(0) as usize;

    match run_compare_internal(&state, &body, Some((batch_size, offset))).await {
        Ok((out, src_spec, tgt_spec)) => {
            let eff_limit = batch_size.min(3000);
            let has_more = out.total_source_rows >= eff_limit;
            let mut resp = json!({
                "columns": out.columns,
                "rows": out.rows,
                "matchCount": out.match_count,
                "differentCount": out.different_count,
                "sourceOnlyCount": out.source_only_count,
                "targetOnlyCount": out.target_only_count,
                "hasMore": has_more,
                "nextOffset": offset + out.total_source_rows,
                "sourceBatchRows": out.total_source_rows,
                "targetBatchRows": out.total_target_rows,
                "elapsedMs": started.elapsed().as_millis() as i64
            });
            if !src_spec.db_type.eq_ignore_ascii_case(&tgt_spec.db_type) {
                resp["warning"] = Value::String(format!(
                    "Cross-database compare ({} vs {})",
                    src_spec.db_type, tgt_spec.db_type
                ));
            }
            (StatusCode::OK, Json(resp))
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    }
}

async fn compare_count(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let Ok(src_spec) = db_drivers::resolve_conn_from_json(
        &state.pg,
        body.get("sourceConnection").unwrap_or(&Value::Null),
    )
    .await
    else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": "Invalid sourceConnection" })));
    };
    let Ok(tgt_spec) = db_drivers::resolve_conn_from_json(
        &state.pg,
        body.get("targetConnection").unwrap_or(&Value::Null),
    )
    .await
    else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": "Invalid targetConnection" })));
    };

    let table_name = body.get("tableName").and_then(|v| v.as_str());
    let custom_src = body.get("customQuerySource").and_then(|v| v.as_str());
    let custom_tgt = body.get("customQueryTarget").and_then(|v| v.as_str());

    let q_src = match engine::build_query_for_compare(&src_spec, table_name, custom_src, &[]) {
        Ok(q) => format!("SELECT COUNT(*) AS cnt FROM ({q}) AS _c"),
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    };
    let q_tgt = match engine::build_query_for_compare(&tgt_spec, table_name, custom_tgt, &[]) {
        Ok(q) => format!("SELECT COUNT(*) AS cnt FROM ({q}) AS _c"),
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    };

    let (r1, r2) = tokio::join!(
        db_drivers::execute_query_rows(&src_spec, &state.ssh, &q_src),
        db_drivers::execute_query_rows(&tgt_spec, &state.ssh, &q_tgt)
    );
    match (r1, r2) {
        (Ok((_, rows1)), Ok((_, rows2))) => {
            let sc = rows1
                .first()
                .and_then(|r| r.values().next())
                .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
                .unwrap_or(0);
            let tc = rows2
                .first()
                .and_then(|r| r.values().next())
                .and_then(|v| v.as_i64().or_else(|| v.as_str().and_then(|s| s.parse().ok())))
                .unwrap_or(0);
            (StatusCode::OK, Json(json!({ "sourceCount": sc, "targetCount": tc })))
        }
        (Err(e), _) | (_, Err(e)) => {
            (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e })))
        }
    }
}

async fn data_sync(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let pks = str_list(&body, "primaryKeys");
    if pks.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "message": "primaryKeys wajib diisi untuk data-sync." })),
        );
    }
    let table_name = body.get("tableName").and_then(|v| v.as_str()).unwrap_or("");
    if table_name.trim().is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "message": "tableName wajib diisi untuk data-sync." })),
        );
    }

    match run_compare_internal(&state, &body, None).await {
        Ok((out, _, tgt_spec)) => {
            let (stmts, ins, upd, del) =
                match export::build_sync_statements(&tgt_spec, table_name, &pks, &out) {
                    Ok(v) => v,
                    Err(e) => {
                        return (
                            StatusCode::BAD_REQUEST,
                            Json(json!({ "success": false, "message": e })),
                        )
                    }
                };
            const MAX_SYNC_ROWS: usize = 3000;
            if stmts.len() > MAX_SYNC_ROWS {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({
                        "success": false,
                        "message": format!("Terlalu banyak baris untuk sync ({} > batas maksimum {}).", stmts.len(), MAX_SYNC_ROWS)
                    })),
                );
            }
            if let Err(e) = db_drivers::execute_statements_in_tx(&tgt_spec, &state.ssh, &stmts).await {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(json!({ "success": false, "message": format!("Sync gagal (rolled back): {e}") })),
                );
            }
            (
                StatusCode::OK,
                Json(json!({
                    "success": true,
                    "inserted": ins,
                    "updated": upd,
                    "deleted": del
                })),
            )
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "message": e })),
        ),
    }
}

async fn schema_compare(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let Ok(src_spec) = db_drivers::resolve_conn_from_json(
        &state.pg,
        body.get("sourceConnection").unwrap_or(&Value::Null),
    )
    .await
    else {
        return Json(json!({ "success": false, "message": "Invalid sourceConnection" }));
    };
    let Ok(tgt_spec) = db_drivers::resolve_conn_from_json(
        &state.pg,
        body.get("targetConnection").unwrap_or(&Value::Null),
    )
    .await
    else {
        return Json(json!({ "success": false, "message": "Invalid targetConnection" }));
    };
    let tbl = body.get("tableName").and_then(|v| v.as_str()).unwrap_or("");
    match engine::schema_compare_table(&src_spec, &tgt_spec, &state.ssh, tbl).await {
        Ok(res) => Json(json!(res)),
        Err(e) => Json(json!({ "success": false, "message": e })),
    }
}

async fn schema_compare_all(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let src_spec = match db_drivers::resolve_conn_from_json(
        &state.pg,
        body.get("sourceConnection").unwrap_or(&Value::Null),
    )
    .await
    {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    };
    let tgt_spec = match db_drivers::resolve_conn_from_json(
        &state.pg,
        body.get("targetConnection").unwrap_or(&Value::Null),
    )
    .await
    {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    };

    let src_tables = match db_drivers::list_tables(&src_spec, &state.ssh, &src_spec.schema).await {
        Ok(v) => v,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    };
    let tgt_tables = match db_drivers::list_tables(&tgt_spec, &state.ssh, &tgt_spec.schema).await {
        Ok(v) => v,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": true, "message": e }))),
    };

    let src_set: HashSet<String> = src_tables.iter().filter_map(|i| i.get("name").and_then(|v| v.as_str()).map(|s| s.to_ascii_lowercase())).collect();
    let tgt_set: HashSet<String> = tgt_tables.iter().filter_map(|i| i.get("name").and_then(|v| v.as_str()).map(|s| s.to_ascii_lowercase())).collect();
    let mut names = Vec::new();
    let mut seen = HashSet::new();
    for item in src_tables.iter().chain(tgt_tables.iter()) {
        if let Some(n) = item.get("name").and_then(|v| v.as_str()) {
            if seen.insert(n.to_ascii_lowercase()) {
                names.push(n.to_string());
            }
        }
    }

    let mut results = Vec::new();
    for t in names {
        let lower = t.to_ascii_lowercase();
        let in_src = src_set.contains(&lower);
        let in_tgt = tgt_set.contains(&lower);
        if in_src && !in_tgt {
            results.push(json!({ "tableName": t, "status": "SOURCE_ONLY", "columns": [] }));
        } else if !in_src && in_tgt {
            results.push(json!({ "tableName": t, "status": "TARGET_ONLY", "columns": [] }));
        } else if let Ok(r) = engine::schema_compare_table(&src_spec, &tgt_spec, &state.ssh, &t).await {
            if let Ok(v) = serde_json::to_value(r) {
                results.push(v);
            }
        }
    }
    (StatusCode::OK, Json(json!(results)))
}

async fn export_excel(
    State(state): State<AppState>,
    Query(q): Query<ExportQuery>,
    Json(body): Json<Value>,
) -> Response {
    match run_compare_internal(&state, &body, None).await {
        Ok((out, _, _)) => match export::export_excel_bytes(&out, &q.filter_status) {
            Ok(bytes) => (
                StatusCode::OK,
                [
                    (
                        header::CONTENT_TYPE,
                        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    ),
                    (
                        header::CONTENT_DISPOSITION,
                        "attachment; filename=\"data-compare-export.xlsx\"",
                    ),
                ],
                bytes,
            )
                .into_response(),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e }))).into_response(),
        },
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response(),
    }
}

async fn export_pdf(
    State(state): State<AppState>,
    Query(q): Query<ExportQuery>,
    Json(body): Json<Value>,
) -> Response {
    match run_compare_internal(&state, &body, None).await {
        Ok((out, _, _)) => {
            let bytes = export::export_pdf_bytes(&out, &q.filter_status);
            (
                StatusCode::OK,
                [
                    (header::CONTENT_TYPE, "application/pdf"),
                    (
                        header::CONTENT_DISPOSITION,
                        "attachment; filename=\"data-compare-export.pdf\"",
                    ),
                ],
                bytes,
            )
                .into_response()
        }
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response(),
    }
}

async fn excel_upload(State(state): State<AppState>, mut multipart: Multipart) -> impl IntoResponse {
    let mut file_bytes: Option<Vec<u8>> = None;
    let mut file_name = String::new();
    let mut connection_id = String::new();

    while let Ok(Some(field)) = multipart.next_field().await {
        let name = field.name().unwrap_or("").to_string();
        if name == "file" {
            file_name = field.file_name().unwrap_or("upload.xlsx").to_string();
            if let Ok(b) = field.bytes().await {
                file_bytes = Some(b.to_vec());
            }
        } else if name == "connectionId" {
            if let Ok(t) = field.text().await {
                connection_id = t.trim().to_string();
            }
        }
    }

    let Some(bytes) = file_bytes else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "File wajib diupload" })));
    };
    if bytes.len() > 10 * 1024 * 1024 {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "Ukuran file maksimal 10MB" })));
    }
    if connection_id.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "connectionId wajib diisi" })));
    }

    let spec = match db_drivers::load_conn_spec_by_id(&state.pg, &connection_id).await {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    };

    let (cols, rows) = match parse_spreadsheet_or_csv(&file_name, &bytes) {
        Ok(v) => v,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    };

    if rows.len() > 50_000 {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "Maksimal 50.000 baris per upload" })));
    }

    let tbl_name = format!("excel_import_{}", &Uuid::new_v4().to_string().replace('-', "")[..12]);
    let qual = db_drivers::format_qualified_table(&spec, "", &tbl_name);
    let col_defs: Vec<String> = cols.iter().map(|c| format!("\"{}\" TEXT", c.replace('"', ""))).collect();
    let create_sql = format!("CREATE TABLE {qual} ({})", col_defs.join(", "));
    if let Err(e) = db_drivers::execute_statement(&spec, &state.ssh, &create_sql).await {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": e })));
    }

    let col_list: Vec<String> = cols.iter().map(|c| format!("\"{}\"", c.replace('"', ""))).collect();
    for chunk in rows.chunks(200) {
        let vals: Vec<String> = chunk
            .iter()
            .map(|r| {
                let cells: Vec<String> = (0..cols.len())
                    .map(|i| {
                        let s = r.get(i).map(String::as_str).unwrap_or("");
                        format!("'{}'", s.replace('\'', "''"))
                    })
                    .collect();
                format!("({})", cells.join(", "))
            })
            .collect();
        let ins_sql = format!("INSERT INTO {qual} ({}) VALUES {}", col_list.join(", "), vals.join(", "));
        if let Err(e) = db_drivers::execute_statement(&spec, &state.ssh, &ins_sql).await {
            let _ = db_drivers::execute_statement(&spec, &state.ssh, &format!("DROP TABLE IF EXISTS {qual}")).await;
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": e })));
        }
    }

    (StatusCode::OK, Json(json!({ "success": true, "tableName": tbl_name })))
}

async fn excel_drop(State(state): State<AppState>, Json(body): Json<Value>) -> impl IntoResponse {
    let conn_id = body.get("connectionId").and_then(|v| v.as_str()).unwrap_or("").trim();
    let tbl = body.get("tableName").and_then(|v| v.as_str()).unwrap_or("").trim();
    let re = Regex::new(r"^excel_import_[a-z0-9]+$").unwrap();
    if !re.is_match(tbl) {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "Nama tabel harus berpola excel_import_*" })),
        );
    }
    let spec = match db_drivers::load_conn_spec_by_id(&state.pg, conn_id).await {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    };
    let qual = db_drivers::format_qualified_table(&spec, "", tbl);
    match db_drivers::execute_statement(&spec, &state.ssh, &format!("DROP TABLE IF EXISTS {qual}")).await {
        Ok(_) => (StatusCode::OK, Json(json!({ "success": true }))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))),
    }
}

pub fn parse_spreadsheet_or_csv(
    file_name: &str,
    bytes: &[u8],
) -> Result<(Vec<String>, Vec<Vec<String>>), String> {
    let lower = file_name.to_ascii_lowercase();
    if lower.ends_with(".csv") {
        let mut rdr = csv::ReaderBuilder::new()
            .flexible(true)
            .from_reader(Cursor::new(bytes));
        let headers: Vec<String> = rdr
            .headers()
            .map_err(|e| format!("CSV header error: {e}"))?
            .iter()
            .enumerate()
            .map(|(i, h)| sanitize_col_name(h, i))
            .collect();
        let mut rows = Vec::new();
        for rec in rdr.records() {
            let rec = rec.map_err(|e| format!("CSV row error: {e}"))?;
            rows.push(rec.iter().map(|s| s.to_string()).collect());
        }
        return Ok((headers, rows));
    }

    if lower.ends_with(".xls") {
        let mut wb: Xls<_> =
            open_workbook_from_rs(Cursor::new(bytes)).map_err(|e| format!("XLS open error: {e}"))?;
        let sheet_name = wb
            .sheet_names()
            .first()
            .cloned()
            .ok_or_else(|| "Workbook kosong".to_string())?;
        let range = wb
            .worksheet_range(&sheet_name)
            .map_err(|e| format!("XLS range error: {e}"))?;
        return extract_calamine_range(&range);
    }

    let mut wb: Xlsx<_> =
        open_workbook_from_rs(Cursor::new(bytes)).map_err(|e| format!("XLSX open error: {e}"))?;
    let sheet_name = wb
        .sheet_names()
        .first()
        .cloned()
        .ok_or_else(|| "Workbook kosong".to_string())?;
    let range = wb
        .worksheet_range(&sheet_name)
        .map_err(|e| format!("XLSX range error: {e}"))?;
    extract_calamine_range(&range)
}

fn extract_calamine_range(
    range: &calamine::Range<Data>,
) -> Result<(Vec<String>, Vec<Vec<String>>), String> {
    let mut iter = range.rows();
    let Some(first) = iter.next() else {
        return Err("Sheet kosong".to_string());
    };
    let mut used: HashMap<String, usize> = HashMap::new();
    let headers: Vec<String> = first
        .iter()
        .enumerate()
        .map(|(i, cell)| {
            let base = sanitize_col_name(&cell.to_string(), i);
            let cnt = used.entry(base.clone()).or_insert(0);
            *cnt += 1;
            if *cnt == 1 {
                base
            } else {
                format!("{base}_{}", *cnt)
            }
        })
        .collect();

    let mut rows = Vec::new();
    for row in iter {
        let vals: Vec<String> = (0..headers.len())
            .map(|i| row.get(i).map(|d| d.to_string()).unwrap_or_default())
            .collect();
        rows.push(vals);
    }
    Ok((headers, rows))
}

fn sanitize_col_name(raw: &str, idx: usize) -> String {
    let mut s: String = raw
        .trim()
        .to_ascii_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    while s.contains("__") {
        s = s.replace("__", "_");
    }
    let s = s.trim_matches('_').to_string();
    if s.is_empty() {
        format!("col_{}", idx + 1)
    } else if s.chars().next().map(|c| c.is_ascii_digit()).unwrap_or(false) {
        format!("c_{s}")
    } else {
        s
    }
}

