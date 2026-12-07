use axum::{extract::{Path, Query, State}, http::StatusCode, response::IntoResponse, Json};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::Row;
use std::collections::BTreeMap;
use crate::features::AppState;
use crate::infra::db_drivers;

async fn resolve_clickhouse_spec(
    state: &AppState,
    connection_id: Option<&str>,
) -> Result<db_drivers::TargetConnSpec, String> {
    if let Some(cid) = connection_id.map(str::trim).filter(|s| !s.is_empty()) {
        return db_drivers::load_conn_spec_by_id(&state.pg, cid).await;
    }
    let row = sqlx::query(
        "SELECT id FROM connections WHERE LOWER(db_type) = 'clickhouse' LIMIT 1",
    )
    .fetch_optional(&state.pg)
    .await
    .map_err(|e| format!("{e}"))?
    .ok_or_else(|| "No ClickHouse connection found".to_string())?;
    let cid: String = row.try_get("id").map_err(|e| format!("{e}"))?;
    db_drivers::load_conn_spec_by_id(&state.pg, &cid).await
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct MvConnQuery {
    connection_id: Option<String>,
    source_table: Option<String>,
    kode_data: Option<String>,
}

pub(super) async fn list_mv_tables(
    State(state): State<AppState>,
    Query(q): Query<MvConnQuery>,
) -> impl IntoResponse {
    let Ok(spec) = resolve_clickhouse_spec(&state, q.connection_id.as_deref()).await else {
        return Json(json!([])).into_response();
    };
    match db_drivers::list_tables(&spec, &state.ssh, "").await {
        Ok(tbls) => Json(tbls).into_response(),
        Err(_) => Json(json!([])).into_response(),
    }
}

pub(super) async fn inspect_mv_source(
    State(state): State<AppState>,
    Query(q): Query<MvConnQuery>,
) -> impl IntoResponse {
    let source_table = q.source_table.as_deref().unwrap_or("api_test");
    let kode_data = q.kode_data.as_deref().unwrap_or("");
    let Ok(spec) = resolve_clickhouse_spec(&state, q.connection_id.as_deref()).await else {
        return Json(json!({
            "fields": [],
            "existingTables": [],
            "suggestedTargetTable": "",
            "sampleCount": 0
        }))
        .into_response();
    };
    let existing = db_drivers::list_tables(&spec, &state.ssh, "")
        .await
        .unwrap_or_default();
    let where_clause = if kode_data.trim().is_empty() {
        String::new()
    } else {
        format!(" WHERE kode_data = '{}'", kode_data.replace('\'', "''"))
    };
    let sql = format!(
        "SELECT detail_data FROM {source_table}{where_clause} ORDER BY seq DESC LIMIT 10"
    );
    let (_, rows) = db_drivers::execute_query_rows(&spec, &state.ssh, &sql)
        .await
        .unwrap_or_default();

    let mut fields_map: BTreeMap<String, String> = BTreeMap::new();
    for r in &rows {
        if let Some(dd) = r.get("detail_data") {
            let parsed = if let Some(s) = dd.as_str() {
                serde_json::from_str::<Value>(s).ok()
            } else {
                Some(dd.clone())
            };
            if let Some(Value::Object(obj)) = parsed {
                for (k, v) in obj {
                    let ch_type = match v {
                        Value::Number(n) if n.is_i64() => "Int64",
                        Value::Number(_) => "Float64",
                        Value::Bool(_) => "UInt8",
                        _ => "String",
                    };
                    fields_map.entry(k).or_insert_with(|| ch_type.to_string());
                }
            }
        }
    }

    let fields: Vec<Value> = fields_map
        .into_iter()
        .map(|(k, t)| json!({ "name": k.to_ascii_lowercase(), "type": t, "jsonKey": k }))
        .collect();
    let suggested = if kode_data.trim().is_empty() {
        format!("{source_table}_flat")
    } else {
        kode_data
            .trim()
            .to_ascii_lowercase()
            .replace(|c: char| !c.is_ascii_alphanumeric(), "_")
    };

    Json(json!({
        "fields": fields,
        "existingTables": existing,
        "suggestedTargetTable": suggested,
        "sampleCount": rows.len()
    }))
    .into_response()
}

pub(super) async fn deploy_mv_pipeline(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let source_table = body["sourceTable"].as_str().unwrap_or("api_test");
    let kode_data = body["kodeData"].as_str().unwrap_or("").trim();
    let target_table = body["targetTable"].as_str().unwrap_or("").trim();
    let create_new = body["createNewTable"].as_bool().unwrap_or(true);
    let backfill = body["backfillHistorical"].as_bool().unwrap_or(false);
    let conn_id = body["connectionId"].as_str();
    let Some(fields) = body["fields"].as_array() else {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "fields required" }))).into_response();
    };
    if target_table.is_empty() || kode_data.is_empty() {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": "kodeData and targetTable required" }))).into_response();
    }
    let spec = match resolve_clickhouse_spec(&state, conn_id).await {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response(),
    };
    let clean_target: String = target_table
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' })
        .collect();
    let clean_source: String = source_table
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' })
        .collect();
    let clean_kd: String = kode_data
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' })
        .collect();
    let mv_name = format!("mv_{clean_target}_{clean_kd}");

    let mut col_defs = vec![
        "`seq` UInt64".to_string(),
        "`kode_data` String".to_string(),
        "`input_dt` String".to_string(),
    ];
    let mut select_exprs = vec![
        "seq".to_string(),
        "kode_data".to_string(),
        "toString(input_dt) AS input_dt".to_string(),
    ];

    for f in fields {
        let name = f["name"].as_str().unwrap_or("").trim();
        let ftype = f["type"].as_str().unwrap_or("String").trim();
        let jkey = f["jsonKey"].as_str().unwrap_or(name).trim();
        if name.is_empty() {
            continue;
        }
        col_defs.push(format!("`{name}` Nullable({ftype})"));
        let expr = if ftype.contains("Int") {
            format!("JSONExtractInt(toString(detail_data), '{jkey}') AS `{name}`")
        } else if ftype.contains("Float") {
            format!("JSONExtractFloat(toString(detail_data), '{jkey}') AS `{name}`")
        } else {
            format!("JSONExtractString(toString(detail_data), '{jkey}') AS `{name}`")
        };
        select_exprs.push(expr);
    }

    let order_by = body["orderBy"]
        .as_array()
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "seq".into());

    if create_new {
        let ddl = format!(
            "CREATE TABLE IF NOT EXISTS default.`{clean_target}` ({}) ENGINE = ReplacingMergeTree() ORDER BY ({order_by})",
            col_defs.join(", ")
        );
        if let Err(e) = db_drivers::clickhouse_execute_raw(&spec, &state.ssh, &ddl).await {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response();
        }
    }

    let mv_sql = format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS default.`{mv_name}` TO default.`{clean_target}` AS SELECT {} FROM default.`{clean_source}` WHERE kode_data = '{}'",
        select_exprs.join(", "),
        kode_data.replace('\'', "''")
    );
    if let Err(e) = db_drivers::clickhouse_execute_raw(&spec, &state.ssh, &mv_sql).await {
        return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response();
    }

    let mut backfilled = 0usize;
    if backfill {
        let ins_sql = format!(
            "INSERT INTO default.`{clean_target}` SELECT {} FROM default.`{clean_source}` WHERE kode_data = '{}'",
            select_exprs.join(", "),
            kode_data.replace('\'', "''")
        );
        if db_drivers::clickhouse_execute_raw(&spec, &state.ssh, &ins_sql).await.is_ok() {
            if let Ok(cnt_v) = db_drivers::clickhouse_query_json(
                &spec,
                &state.ssh,
                &format!("SELECT count() AS cnt FROM default.`{clean_target}`"),
            )
            .await
            {
                backfilled = cnt_v["data"][0]["cnt"].as_u64().unwrap_or(0) as usize;
            }
        }
    }

    Json(json!({
        "success": true,
        "targetTable": clean_target,
        "mvName": mv_name,
        "backfilledRecords": backfilled,
        "message": format!("Materialized View [{mv_name}] deployed successfully")
    }))
    .into_response()
}

pub(super) async fn list_mv_pipelines(
    State(state): State<AppState>,
    Query(q): Query<MvConnQuery>,
) -> impl IntoResponse {
    let Ok(spec) = resolve_clickhouse_spec(&state, q.connection_id.as_deref()).await else {
        return Json(json!([])).into_response();
    };
    let Ok(val) = db_drivers::clickhouse_query_json(
        &spec,
        &state.ssh,
        "SELECT name, create_table_query FROM system.tables WHERE engine = 'MaterializedView'",
    )
    .await
    else {
        return Json(json!([])).into_response();
    };

    let mut list = Vec::new();
    if let Some(arr) = val["data"].as_array() {
        for item in arr {
            let mv_name = item["name"].as_str().unwrap_or("").to_string();
            let ddl = item["create_table_query"].as_str().unwrap_or("").to_string();
            let mut target_table = String::new();
            let upper = ddl.to_ascii_uppercase();
            if let Some(idx) = upper.find(" TO ") {
                let rest = ddl[idx + 4..].trim();
                if let Some(tok) = rest.split_whitespace().next() {
                    target_table = tok.replace("default.", "").replace('`', "");
                }
            }
            let mut row_count = 0u64;
            if !target_table.is_empty() {
                if let Ok(cnt) = db_drivers::clickhouse_query_json(
                    &spec,
                    &state.ssh,
                    &format!("SELECT count() AS c FROM default.`{target_table}`"),
                )
                .await
                {
                    row_count = cnt["data"][0]["c"].as_u64().unwrap_or(0);
                }
            }
            list.push(json!({
                "mvName": mv_name,
                "targetTable": target_table,
                "query": ddl,
                "syncedRecords": row_count
            }));
        }
    }
    Json(list).into_response()
}

pub(super) async fn delete_mv_pipeline(
    State(state): State<AppState>,
    Path(mv_name): Path<String>,
    Query(q): Query<MvConnQuery>,
) -> impl IntoResponse {
    let clean_mv: String = mv_name
        .trim()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '_' { c } else { '_' })
        .collect();
    let spec = match resolve_clickhouse_spec(&state, q.connection_id.as_deref()).await {
        Ok(s) => s,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response(),
    };
    match db_drivers::clickhouse_execute_raw(&spec, &state.ssh, &format!("DROP VIEW IF EXISTS default.`{clean_mv}`")).await {
        Ok(_) => Json(json!({ "success": true, "message": format!("Materialized View [{clean_mv}] deleted successfully") })).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e }))).into_response(),
    }
}

