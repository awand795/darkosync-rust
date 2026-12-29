use chrono::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};
use futures_util::TryStreamExt;
use rust_decimal::Decimal;
use serde_json::{json, Map, Value};
use sqlx::mysql::MySqlRow;
use sqlx::postgres::PgRow;
use sqlx::{Column, Row, TypeInfo, ValueRef};
use std::collections::HashMap;
use tiberius::ColumnData;
use uuid::Uuid;
use super::{clickhouse::*, spec::*};
use crate::infra::ssh_tunnel::SshTunnelManager;

pub async fn stream_query_ndjson(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    sql: &str,
    tx: tokio::sync::mpsc::Sender<Result<String, std::io::Error>>,
) {
    let trimmed = sql.trim();
    match normalized_driver(&spec.db_type).as_str() {
        "postgresql" => {
            let pool = match connect_pg(spec, ssh_mgr).await {
                Ok(p) => p,
                Err(e) => {
                    let _ = tx.send(Ok(format!("{}\n", json!({ "type": "error", "message": e })))).await;
                    return;
                }
            };
            let mut stream = sqlx::query(trimmed).fetch(&pool);
            let mut cols_sent = false;
            let mut total = 0usize;
            loop {
                match stream.try_next().await {
                    Ok(Some(row)) => {
                        let (cols, mut decoded) = decode_pg_rows(&[row]);
                        if !cols_sent {
                            if tx.send(Ok(format!("{}\n", json!({ "type": "columns", "data": cols })))).await.is_err() {
                                return;
                            }
                            cols_sent = true;
                        }
                        if let Some(obj) = decoded.pop() {
                            total += 1;
                            if tx.send(Ok(format!("{}\n", json!({ "type": "row", "data": obj })))).await.is_err() {
                                return;
                            }
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        let _ = tx.send(Ok(format!("{}\n", json!({ "type": "error", "message": format!("{e}") })))).await;
                        return;
                    }
                }
            }
            if !cols_sent {
                let _ = tx.send(Ok(format!("{}\n", json!({ "type": "columns", "data": [] })))).await;
            }
            let _ = tx.send(Ok(format!("{}\n", json!({ "type": "summary", "data": { "totalRows": total } })))).await;
        }
        "mysql" | "mariadb" => {
            let pool = match connect_mysql(spec, ssh_mgr).await {
                Ok(p) => p,
                Err(e) => {
                    let _ = tx.send(Ok(format!("{}\n", json!({ "type": "error", "message": e })))).await;
                    return;
                }
            };
            let mut stream = sqlx::query(trimmed).fetch(&pool);
            let mut cols_sent = false;
            let mut total = 0usize;
            loop {
                match stream.try_next().await {
                    Ok(Some(row)) => {
                        let (cols, mut decoded) = decode_mysql_rows(&[row]);
                        if !cols_sent {
                            if tx.send(Ok(format!("{}\n", json!({ "type": "columns", "data": cols })))).await.is_err() {
                                return;
                            }
                            cols_sent = true;
                        }
                        if let Some(obj) = decoded.pop() {
                            total += 1;
                            if tx.send(Ok(format!("{}\n", json!({ "type": "row", "data": obj })))).await.is_err() {
                                return;
                            }
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        let _ = tx.send(Ok(format!("{}\n", json!({ "type": "error", "message": format!("{e}") })))).await;
                        return;
                    }
                }
            }
            if !cols_sent {
                let _ = tx.send(Ok(format!("{}\n", json!({ "type": "columns", "data": [] })))).await;
            }
            let _ = tx.send(Ok(format!("{}\n", json!({ "type": "summary", "data": { "totalRows": total } })))).await;
        }
        _ => match execute_query_rows(spec, ssh_mgr, trimmed).await {
            Ok((cols, rows)) => {
                if tx.send(Ok(format!("{}\n", json!({ "type": "columns", "data": cols })))).await.is_err() {
                    return;
                }
                let total = rows.len();
                for r in rows {
                    if tx.send(Ok(format!("{}\n", json!({ "type": "row", "data": r })))).await.is_err() {
                        return;
                    }
                }
                let _ = tx.send(Ok(format!("{}\n", json!({ "type": "summary", "data": { "totalRows": total } })))).await;
            }
            Err(e) => {
                let _ = tx.send(Ok(format!("{}\n", json!({ "type": "error", "message": e })))).await;
            }
        },
    }
}

pub async fn execute_query_rows(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    sql: &str,
) -> Result<(Vec<String>, Vec<Map<String, Value>>), String> {
    let trimmed = sql.trim();
    match normalized_driver(&spec.db_type).as_str() {
        "postgresql" => {
            let pool = connect_pg(spec, ssh_mgr).await?;
            let rows = sqlx::query(trimmed)
                .fetch_all(&pool)
                .await
                .map_err(|e| format!("{e}"))?;
            Ok(decode_pg_rows(&rows))
        }
        "mysql" | "mariadb" => {
            let pool = connect_mysql(spec, ssh_mgr).await?;
            let rows = sqlx::query(trimmed)
                .fetch_all(&pool)
                .await
                .map_err(|e| format!("{e}"))?;
            Ok(decode_mysql_rows(&rows))
        }
        "clickhouse" => {
            let val = clickhouse_query_json(spec, ssh_mgr, trimmed).await?;
            let mut cols = Vec::new();
            if let Some(meta) = val["meta"].as_array() {
                for m in meta {
                    if let Some(n) = m["name"].as_str() {
                        cols.push(n.to_string());
                    }
                }
            }
            let mut out_rows = Vec::new();
            if let Some(arr) = val["data"].as_array() {
                for r in arr {
                    if let Some(obj) = r.as_object() {
                        if cols.is_empty() {
                            cols = obj.keys().cloned().collect();
                        }
                        out_rows.push(obj.clone());
                    }
                }
            }
            Ok((cols, out_rows))
        }
        "sqlserver" => {
            let mut client = connect_mssql(spec, ssh_mgr).await?;
            let stream = client.query(trimmed, &[]).await.map_err(|e| format!("{e}"))?;
            let rows = stream.into_first_result().await.map_err(|e| format!("{e}"))?;
            Ok(decode_mssql_rows(&rows))
        }
        other => Err(format!("Driver '{other}' tidak dikenali.")),
    }
}

pub async fn execute_statement(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    sql: &str,
) -> Result<u64, String> {
    let trimmed = sql.trim();
    match normalized_driver(&spec.db_type).as_str() {
        "postgresql" => {
            let pool = connect_pg(spec, ssh_mgr).await?;
            let res = sqlx::query(trimmed)
                .execute(&pool)
                .await
                .map_err(|e| format!("{e}"))?;
            Ok(res.rows_affected())
        }
        "mysql" | "mariadb" => {
            let pool = connect_mysql(spec, ssh_mgr).await?;
            let res = sqlx::query(trimmed)
                .execute(&pool)
                .await
                .map_err(|e| format!("{e}"))?;
            Ok(res.rows_affected())
        }
        "clickhouse" => {
            let _ = clickhouse_execute_raw(spec, ssh_mgr, trimmed).await?;
            Ok(1)
        }
        "sqlserver" => {
            let mut client = connect_mssql(spec, ssh_mgr).await?;
            let res = client.execute(trimmed, &[]).await.map_err(|e| format!("{e}"))?;
            Ok(res.total())
        }
        other => Err(format!("Driver '{other}' tidak dikenali.")),
    }
}

pub async fn execute_statements_in_tx(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    stmts: &[String],
) -> Result<u64, String> {
    if stmts.is_empty() {
        return Ok(0);
    }
    match normalized_driver(&spec.db_type).as_str() {
        "postgresql" => {
            let pool = connect_pg(spec, ssh_mgr).await?;
            let mut tx = pool.begin().await.map_err(|e| format!("{e}"))?;
            let mut total = 0u64;
            for sql in stmts {
                let res = sqlx::query(sql.trim())
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| format!("{e}"))?;
                total += res.rows_affected();
            }
            tx.commit().await.map_err(|e| format!("{e}"))?;
            Ok(total)
        }
        "mysql" | "mariadb" => {
            let pool = connect_mysql(spec, ssh_mgr).await?;
            let mut tx = pool.begin().await.map_err(|e| format!("{e}"))?;
            let mut total = 0u64;
            for sql in stmts {
                let res = sqlx::query(sql.trim())
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| format!("{e}"))?;
                total += res.rows_affected();
            }
            tx.commit().await.map_err(|e| format!("{e}"))?;
            Ok(total)
        }
        _ => {
            let mut total = 0u64;
            for sql in stmts {
                total += execute_statement(spec, ssh_mgr, sql).await?;
            }
            Ok(total)
        }
    }
}

pub async fn execute_named_statements_in_tx(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    stmts: &[String],
    params: &HashMap<String, Value>,
) -> Result<NamedExecResult, String> {
    let drv = normalized_driver(&spec.db_type);
    if drv == "postgresql" && stmts.len() > 1 {
        let pool = connect_pg(spec, ssh_mgr).await?;
        let mut tx = pool.begin().await.map_err(|e| format!("{e}"))?;
        let mut total_affected = 0u64;
        let mut all_rows: Vec<Map<String, Value>> = Vec::new();
        for stmt in stmts {
            let (rendered_sql, bound_values) = bind_named_parameters(stmt, params, &drv);
            if !rendered_sql.to_ascii_uppercase().contains("RETURNING") {
                let mut q = sqlx::query(&rendered_sql);
                for v in &bound_values {
                    q = bind_pg_val(q, v);
                }
                let res = q.execute(&mut *tx).await.map_err(|e| format!("{e}"))?;
                total_affected += res.rows_affected();
            } else {
                let mut q = sqlx::query(&rendered_sql);
                for v in &bound_values {
                    q = bind_pg_val(q, v);
                }
                let rows = q.fetch_all(&mut *tx).await.map_err(|e| format!("{e}"))?;
                let (_, decoded) = decode_pg_rows(&rows);
                total_affected += decoded.len() as u64;
                all_rows.extend(decoded);
            }
        }
        tx.commit().await.map_err(|e| format!("{e}"))?;
        let has_rs = !all_rows.is_empty();
        return Ok(NamedExecResult {
            rows: all_rows,
            rows_affected: total_affected,
            has_result_set: has_rs,
        });
    }
    if (drv == "mysql" || drv == "mariadb") && stmts.len() > 1 {
        let pool = connect_mysql(spec, ssh_mgr).await?;
        let mut tx = pool.begin().await.map_err(|e| format!("{e}"))?;
        let mut total_affected = 0u64;
        for stmt in stmts {
            let (rendered_sql, bound_values) = bind_named_parameters(stmt, params, &drv);
            let mut q = sqlx::query(&rendered_sql);
            for v in &bound_values {
                q = bind_mysql_val(q, v);
            }
            let res = q.execute(&mut *tx).await.map_err(|e| format!("{e}"))?;
            total_affected += res.rows_affected();
        }
        tx.commit().await.map_err(|e| format!("{e}"))?;
        return Ok(NamedExecResult {
            rows: Vec::new(),
            rows_affected: total_affected,
            has_result_set: false,
        });
    }
    let mut total_affected = 0u64;
    let mut all_rows = Vec::new();
    for stmt in stmts {
        let r = execute_named_sql(spec, ssh_mgr, stmt, params, true).await?;
        total_affected += r.rows_affected;
        all_rows.extend(r.rows);
    }
    let has_rs = !all_rows.is_empty();
    Ok(NamedExecResult {
        rows: all_rows,
        rows_affected: total_affected,
        has_result_set: has_rs,
    })
}

/// Replaces `:param_name` (skipping PostgreSQL `::type` casts and `'quoted'` strings) safely across all 5 drivers.
pub async fn execute_named_sql(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    sql: &str,
    params: &HashMap<String, Value>,
    is_mutation: bool,
) -> Result<NamedExecResult, String> {
    let (rendered_sql, bound_values) = bind_named_parameters(sql, params, &normalized_driver(&spec.db_type));
    match normalized_driver(&spec.db_type).as_str() {
        "postgresql" => {
            let pool = connect_pg(spec, ssh_mgr).await?;
            if is_mutation && !rendered_sql.to_ascii_uppercase().contains("RETURNING") {
                let mut q = sqlx::query(&rendered_sql);
                for v in &bound_values {
                    q = bind_pg_val(q, v);
                }
                let res = q.execute(&pool).await.map_err(|e| format!("{e}"))?;
                Ok(NamedExecResult {
                    rows: Vec::new(),
                    rows_affected: res.rows_affected(),
                    has_result_set: false,
                })
            } else {
                let mut q = sqlx::query(&rendered_sql);
                for v in &bound_values {
                    q = bind_pg_val(q, v);
                }
                let rows = q.fetch_all(&pool).await.map_err(|e| format!("{e}"))?;
                let (_cols, decoded) = decode_pg_rows(&rows);
                Ok(NamedExecResult {
                                        rows_affected: decoded.len() as u64,
                    rows: decoded,
                    has_result_set: true,
                })
            }
        }
        "mysql" | "mariadb" => {
            let pool = connect_mysql(spec, ssh_mgr).await?;
            if is_mutation {
                let mut q = sqlx::query(&rendered_sql);
                for v in &bound_values {
                    q = bind_mysql_val(q, v);
                }
                let res = q.execute(&pool).await.map_err(|e| format!("{e}"))?;
                Ok(NamedExecResult {
                    rows: Vec::new(),
                    rows_affected: res.rows_affected(),
                    has_result_set: false,
                })
            } else {
                let mut q = sqlx::query(&rendered_sql);
                for v in &bound_values {
                    q = bind_mysql_val(q, v);
                }
                let rows = q.fetch_all(&pool).await.map_err(|e| format!("{e}"))?;
                let (_cols, decoded) = decode_mysql_rows(&rows);
                Ok(NamedExecResult {
                                        rows_affected: decoded.len() as u64,
                    rows: decoded,
                    has_result_set: true,
                })
            }
        }
        _ => {
            // ClickHouse & SQL Server fallback: inline safe escaped literals
            let inlined = inline_named_literals(sql, params);
            if is_mutation {
                let aff = execute_statement(spec, ssh_mgr, &inlined).await?;
                Ok(NamedExecResult {
                    rows: Vec::new(),
                    rows_affected: aff,
                    has_result_set: false,
                })
            } else {
                let (_cols, decoded) = execute_query_rows(spec, ssh_mgr, &inlined).await?;
                Ok(NamedExecResult {
                                        rows_affected: decoded.len() as u64,
                    rows: decoded,
                    has_result_set: true,
                })
            }
        }
    }
}

/// Replaces `:param_name` while safely skipping single-quoted strings (`'...'`),
/// PostgreSQL dollar-quoted strings (`$tag$...$tag$` / `$$...$$`), and `::type` casts.
fn scan_replace_named_params<F>(sql: &str, mut on_param: F) -> String
where
    F: FnMut(&str, &mut String),
{
    let bytes = sql.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut out = String::with_capacity(len);

    while i < len {
        let b = bytes[i];
        // Single-quoted string literal (handles '' escapes)
        if b == b'\'' {
            let start = i;
            i += 1;
            while i < len {
                if bytes[i] == b'\'' {
                    if i + 1 < len && bytes[i + 1] == b'\'' {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        // PostgreSQL dollar-quoted string literal ($tag$...$tag$ or $$...$$)
        if b == b'$' {
            let mut j = i + 1;
            if j < len && (bytes[j].is_ascii_alphabetic() || bytes[j] == b'_') {
                j += 1;
                while j < len && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
                    j += 1;
                }
            }
            if j < len && bytes[j] == b'$' {
                let tag = &sql[i..=j];
                if let Some(rel_end) = sql[j + 1..].find(tag) {
                    let end = j + 1 + rel_end + tag.len();
                    out.push_str(&sql[i..end]);
                    i = end;
                    continue;
                }
            }
        }
        // PostgreSQL ::type cast
        if b == b':' && i + 1 < len && bytes[i + 1] == b':' {
            let start = i;
            i += 2;
            while i < len && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        // Named parameter :param_name
        if b == b':' && i + 1 < len && (bytes[i + 1].is_ascii_alphabetic() || bytes[i + 1] == b'_') {
            let name_start = i + 1;
            let mut j = name_start + 1;
            while j < len && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_') {
                j += 1;
            }
            let name = &sql[name_start..j];
            on_param(name, &mut out);
            i = j;
            continue;
        }
        // Advance by one UTF-8 char
        let ch = sql[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn bind_named_parameters(sql: &str, params: &HashMap<String, Value>, driver: &str) -> (String, Vec<Value>) {
    let mut bound = Vec::new();
    let mut param_indices: HashMap<String, usize> = HashMap::new();
    let out = scan_replace_named_params(sql, |name, out| {
        let val = params.get(name).cloned().unwrap_or(Value::Null);
        if driver == "postgresql" {
            let idx = if let Some(&existing) = param_indices.get(name) {
                existing
            } else {
                bound.push(val);
                let new_idx = bound.len();
                param_indices.insert(name.to_string(), new_idx);
                new_idx
            };
            out.push_str(&format!("${idx}"));
        } else {
            bound.push(val);
            out.push('?');
        }
    });
    (out, bound)
}

pub fn inline_named_literals(sql: &str, params: &HashMap<String, Value>) -> String {
    scan_replace_named_params(sql, |name, out| {
        let val = params.get(name).cloned().unwrap_or(Value::Null);
        out.push_str(&value_to_sql_literal(&val));
    })
}

pub fn value_to_sql_literal(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => if *b { "TRUE".to_string() } else { "FALSE".to_string() },
        Value::Number(n) => n.to_string(),
        Value::String(s) => format!("'{}'", s.replace('\'', "''")),
        other => format!("'{}'", other.to_string().replace('\'', "''")),
    }
}

fn bind_pg_val<'q>(
    q: sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments>,
    v: &'q Value,
) -> sqlx::query::Query<'q, sqlx::Postgres, sqlx::postgres::PgArguments> {
    match v {
        Value::Null => q.bind(Option::<String>::None),
        Value::Bool(b) => q.bind(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                q.bind(i)
            } else if let Some(f) = n.as_f64() {
                q.bind(f)
            } else {
                q.bind(n.to_string())
            }
        }
        Value::String(s) => q.bind(s.as_str()),
        other => q.bind(other.to_string()),
    }
}

fn bind_mysql_val<'q>(
    q: sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments>,
    v: &'q Value,
) -> sqlx::query::Query<'q, sqlx::MySql, sqlx::mysql::MySqlArguments> {
    match v {
        Value::Null => q.bind(Option::<String>::None),
        Value::Bool(b) => q.bind(*b),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                q.bind(i)
            } else if let Some(f) = n.as_f64() {
                q.bind(f)
            } else {
                q.bind(n.to_string())
            }
        }
        Value::String(s) => q.bind(s.as_str()),
        other => q.bind(other.to_string()),
    }
}

pub fn decode_pg_rows(rows: &[PgRow]) -> (Vec<String>, Vec<Map<String, Value>>) {
    let cols: Vec<String> = rows
        .first()
        .map(|r| r.columns().iter().map(|c| c.name().to_string()).collect())
        .unwrap_or_default();

    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let mut map = Map::new();
        for (i, c) in r.columns().iter().enumerate() {
            let val = match r.try_get_raw(i) {
                Ok(raw) if raw.is_null() => Value::Null,
                _ => {
                    let tname = c.type_info().name().to_ascii_uppercase();
                    match tname.as_str() {
                        "BOOL" => r.try_get::<bool, _>(i).map(Value::Bool).unwrap_or(Value::Null),
                        "INT2" => r.try_get::<i16, _>(i).map(|v| json!(v)).unwrap_or(Value::Null),
                        "INT4" | "OID" => r.try_get::<i32, _>(i).map(|v| json!(v)).unwrap_or(Value::Null),
                        "INT8" => r.try_get::<i64, _>(i).map(|v| json!(v)).unwrap_or(Value::Null),
                        "FLOAT4" => r.try_get::<f32, _>(i).map(|v| json!(v)).unwrap_or(Value::Null),
                        "FLOAT8" => r.try_get::<f64, _>(i).map(|v| json!(v)).unwrap_or(Value::Null),
                        "NUMERIC" => r
                            .try_get::<Decimal, _>(i)
                            .map(|d| json!(d.to_string().parse::<f64>().unwrap_or(0.0)))
                            .unwrap_or_else(|_| {
                                r.try_get::<String, _>(i).map(Value::String).unwrap_or(Value::Null)
                            }),
                        "UUID" => r
                            .try_get::<Uuid, _>(i)
                            .map(|u| Value::String(u.to_string()))
                            .unwrap_or(Value::Null),
                        "DATE" => r
                            .try_get::<NaiveDate, _>(i)
                            .map(|d| Value::String(d.format("%Y-%m-%d").to_string()))
                            .unwrap_or(Value::Null),
                        "TIME" => r
                            .try_get::<NaiveTime, _>(i)
                            .map(|t| Value::String(t.format("%H:%M:%S").to_string()))
                            .unwrap_or(Value::Null),
                        "TIMESTAMP" => r
                            .try_get::<NaiveDateTime, _>(i)
                            .map(|dt| Value::String(dt.format("%Y-%m-%d %H:%M:%S").to_string()))
                            .unwrap_or(Value::Null),
                        "TIMESTAMPTZ" => r
                            .try_get::<DateTime<Utc>, _>(i)
                            .map(|dt| Value::String(dt.to_rfc3339()))
                            .unwrap_or(Value::Null),
                        "JSON" | "JSONB" => r.try_get::<Value, _>(i).unwrap_or(Value::Null),
                        "BYTEA" => r
                            .try_get::<Vec<u8>, _>(i)
                            .map(|b| Value::String(format!("\\x{}", hex::encode(b))))
                            .unwrap_or(Value::Null),
                        _ => r
                            .try_get::<String, _>(i)
                            .map(Value::String)
                            .or_else(|_| r.try_get::<i64, _>(i).map(|v| json!(v)))
                            .or_else(|_| r.try_get::<f64, _>(i).map(|v| json!(v)))
                            .or_else(|_| r.try_get::<bool, _>(i).map(Value::Bool))
                            .unwrap_or(Value::Null),
                    }
                }
            };
            map.insert(c.name().to_string(), val);
        }
        out.push(map);
    }
    (cols, out)
}

fn decode_mysql_rows(rows: &[MySqlRow]) -> (Vec<String>, Vec<Map<String, Value>>) {
    let cols: Vec<String> = rows
        .first()
        .map(|r| r.columns().iter().map(|c| c.name().to_string()).collect())
        .unwrap_or_default();

    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let mut map = Map::new();
        for (i, c) in r.columns().iter().enumerate() {
            let val = match r.try_get_raw(i) {
                Ok(raw) if raw.is_null() => Value::Null,
                _ => {
                    let tname = c.type_info().name().to_ascii_uppercase();
                    match tname.as_str() {
                        "BOOLEAN" | "TINYINT(1)" => r.try_get::<bool, _>(i).map(Value::Bool).unwrap_or(Value::Null),
                        "TINYINT" | "SMALLINT" | "INT" | "MEDIUMINT" | "BIGINT" => {
                            r.try_get::<i64, _>(i).map(|v| json!(v)).unwrap_or(Value::Null)
                        }
                        "FLOAT" | "DOUBLE" => r.try_get::<f64, _>(i).map(|v| json!(v)).unwrap_or(Value::Null),
                        "DECIMAL" | "NUMERIC" => r
                            .try_get::<Decimal, _>(i)
                            .map(|d| json!(d.to_string().parse::<f64>().unwrap_or(0.0)))
                            .unwrap_or(Value::Null),
                        "DATE" => r
                            .try_get::<NaiveDate, _>(i)
                            .map(|d| Value::String(d.format("%Y-%m-%d").to_string()))
                            .unwrap_or(Value::Null),
                        "DATETIME" | "TIMESTAMP" => r
                            .try_get::<NaiveDateTime, _>(i)
                            .map(|dt| Value::String(dt.format("%Y-%m-%d %H:%M:%S").to_string()))
                            .unwrap_or(Value::Null),
                        _ => r
                            .try_get::<String, _>(i)
                            .map(Value::String)
                            .or_else(|_| r.try_get::<i64, _>(i).map(|v| json!(v)))
                            .or_else(|_| r.try_get::<f64, _>(i).map(|v| json!(v)))
                            .unwrap_or(Value::Null),
                    }
                }
            };
            map.insert(c.name().to_string(), val);
        }
        out.push(map);
    }
    (cols, out)
}

fn decode_mssql_rows(rows: &[tiberius::Row]) -> (Vec<String>, Vec<Map<String, Value>>) {
    let cols: Vec<String> = rows
        .first()
        .map(|r| r.columns().iter().map(|c| c.name().to_string()).collect())
        .unwrap_or_default();

    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let mut map = Map::new();
        for (i, c) in r.columns().iter().enumerate() {
            let val = match r.try_get::<&str, _>(i) {
                Ok(Some(s)) => Value::String(s.to_string()),
                _ => match r.try_get::<i64, _>(i) {
                    Ok(Some(n)) => json!(n),
                    _ => match r.try_get::<i32, _>(i) {
                        Ok(Some(n)) => json!(n),
                        _ => match r.try_get::<f64, _>(i) {
                            Ok(Some(f)) => json!(f),
                            _ => match r.try_get::<bool, _>(i) {
                                Ok(Some(b)) => Value::Bool(b),
                                _ => {
                                    // Fallback inspect ColumnData
                                    let _ = ColumnData::I32(None);
                                    Value::Null
                                }
                            },
                        },
                    },
                },
            };
            map.insert(c.name().to_string(), val);
        }
        out.push(map);
    }
    (cols, out)
}

