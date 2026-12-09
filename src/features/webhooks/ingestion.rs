use axum::{extract::{Path, State}, http::{HeaderMap, Method, StatusCode}, response::IntoResponse, Json};
use base64::{engine::general_purpose::STANDARD as B64_STD, Engine};
use chrono::Utc;
use hmac::{Hmac, Mac};
use serde_json::{json, Map, Value};
use sha2::Sha256;
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use std::time::Instant;
use uuid::Uuid;
use super::models::*;
use crate::features::api_builder::{extract_client_ip, is_ip_allowed};
use crate::features::core::send_notification_to_channels;
use crate::features::schedulers::{bundle_payload_as_rows, execute_trigger_with_params, ingest_rows_to_target};
use crate::features::AppState;
use crate::infra::db_drivers;

type HmacSha256 = Hmac<Sha256>;

async fn record_webhook_log(
    pg: &PgPool,
    wh: &WebhookConfigDto,
    client_ip: &str,
    method: &str,
    headers_json: &str,
    payload: &str,
    status_label: &str,
    status_code: i32,
    err_msg: Option<&str>,
    duration_ms: i64,
    rows_inserted: i32,
) {
    let truncated_payload = if payload.chars().count() > 50_000 {
        let prefix: String = payload.chars().take(50_000).collect();
        format!("{prefix}... [truncated]")
    } else {
        payload.to_string()
    };
    let _ = sqlx::query(
        r#"
        INSERT INTO webhook_logs (
            id, webhook_id, webhook_slug, received_at, source_ip, http_method,
            headers, payload, status, status_code, error_message, duration_ms, target_table, rows_inserted
        ) VALUES ($1,$2,$3,CURRENT_TIMESTAMP,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
        "#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&wh.id)
    .bind(&wh.slug)
    .bind(client_ip)
    .bind(method)
    .bind(headers_json)
    .bind(&truncated_payload)
    .bind(status_label)
    .bind(status_code)
    .bind(err_msg)
    .bind(duration_ms)
    .bind(&wh.target_table)
    .bind(rows_inserted)
    .execute(pg)
    .await;

    let ok_inc = if status_label == "SUCCESS" { 1 } else { 0 };
    let fail_inc = if status_label != "SUCCESS" { 1 } else { 0 };
    let _ = sqlx::query(
        r#"
        UPDATE webhook_configs SET
            last_triggered_at = CURRENT_TIMESTAMP, last_status = $2, last_message = $3,
            total_requests = COALESCE(total_requests, 0) + 1,
            success_count = COALESCE(success_count, 0) + $4,
            failure_count = COALESCE(failure_count, 0) + $5
        WHERE id = $1
        "#,
    )
    .bind(&wh.id)
    .bind(status_label)
    .bind(err_msg.unwrap_or("OK"))
    .bind(ok_inc)
    .bind(fail_inc)
    .execute(pg)
    .await;
}

fn json_path_direct<'a>(val: &'a Value, path: &str) -> Option<&'a Value> {
    let mut cur = val;
    for part in path.split('.') {
        let p = part.trim();
        if p.is_empty() {
            continue;
        }
        cur = match cur {
            Value::Object(m) => {
                if let Some(v) = m.get(p) {
                    v
                } else {
                    let p_norm: String = p.chars().filter(|c| *c != '_').collect::<String>().to_ascii_lowercase();
                    m.iter()
                        .find(|(k, _)| {
                            k.eq_ignore_ascii_case(p)
                                || k.chars().filter(|c| *c != '_').collect::<String>().to_ascii_lowercase() == p_norm
                        })
                        .map(|(_, v)| v)?
                }
            }
            Value::Array(a) => a.get(p.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(cur)
}

fn expand_trigger_items(rows: &[Value]) -> Vec<Value> {
    let mut out = Vec::new();
    for r in rows {
        match r {
            Value::Array(arr) => out.extend(expand_trigger_items(arr)),
            Value::Object(map) => {
                let mut pushed_nested = false;
                for container in ["orders", "data"] {
                    if let Some(Value::Array(sub)) = map.get(container) {
                        if !sub.is_empty() {
                            out.extend(expand_trigger_items(sub));
                            pushed_nested = true;
                        }
                    }
                }
                if !pushed_nested {
                    out.push(r.clone());
                }
            }
            _ => {}
        }
    }
    out
}

fn json_path_lookup(val: &Value, path: &str) -> Option<Value> {
    let clean = path.trim();
    if clean.is_empty() {
        return None;
    }
    if let Some(v) = json_path_direct(val, clean) {
        return Some(v.clone());
    }
    for container in ["payload", "data"] {
        if let Some(sub) = val.get(container) {
            if sub.is_object() {
                if let Some(v) = json_path_direct(sub, clean) {
                    return Some(v.clone());
                }
            } else if let Some(s) = sub.as_str() {
                if let Ok(parsed) = serde_json::from_str::<Value>(s) {
                    if let Some(v) = json_path_lookup(&parsed, clean) {
                        return Some(v);
                    }
                }
            }
        }
    }
    None
}

async fn run_enrichment_if_enabled(state: AppState, wh: WebhookConfigDto, rows: Vec<Value>, raw_payload: String) {
    if !wh.enable_enrichment {
        return;
    }
    if !wh.trigger_api_scheduler_id_list.is_empty() {
        let rules: Vec<(String, String)> = wh
            .trigger_filter_rules
            .as_deref()
            .and_then(|s| serde_json::from_str::<Vec<Value>>(s).ok())
            .map(|arr| {
                arr.into_iter()
                    .filter_map(|v| {
                        let k = v["key"].as_str()?.trim().to_string();
                        let val = v["value"].as_str().unwrap_or("").trim().to_string();
                        if k.is_empty() { None } else { Some((k, val)) }
                    })
                    .collect()
            })
            .unwrap_or_else(|| {
                if let (Some(k), Some(v)) = (
                    wh.trigger_filter_key.as_deref().filter(|s| !s.trim().is_empty()),
                    wh.trigger_filter_value.as_deref().filter(|s| !s.trim().is_empty()),
                ) {
                    vec![(k.to_string(), v.to_string())]
                } else {
                    vec![]
                }
            });

        let mappings: Vec<(String, String)> = wh
            .trigger_param_mapping
            .as_deref()
            .and_then(|s| serde_json::from_str::<Vec<Value>>(s).ok())
            .map(|arr| {
                arr.into_iter()
                    .filter_map(|v| {
                        let t = v["targetParam"].as_str()?.trim().to_string();
                        let src = v["sourceJsonPath"].as_str()?.trim().to_string();
                        if t.is_empty() || src.is_empty() { None } else { Some((t, src)) }
                    })
                    .collect()
            })
            .unwrap_or_else(|| {
                let k = wh.trigger_param_key.as_deref().unwrap_or("orderId").to_string();
                let t = wh.trigger_param_target.as_deref().unwrap_or("{{orderId}}")
                    .trim_matches('{')
                    .trim_matches('}')
                    .to_string();
                vec![(t, k)]
            });

        let expanded_items = expand_trigger_items(&rows);
        let mut seen = HashSet::new();
        for item in &expanded_items {
            let matched = rules.iter().all(|(fk, fv)| {
                let expected = fv.trim();
                if expected == "*" {
                    return json_path_lookup(item, fk).is_some();
                }
                json_path_lookup(item, fk)
                    .map(|v| {
                        let actual = db_drivers::json_scalar_to_string(&v);
                        expected
                            .split(',')
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .any(|cand| cand == "*" || actual.eq_ignore_ascii_case(cand))
                    })
                    .unwrap_or(false)
            });
            if !matched {
                continue;
            }
            let mut dp = HashMap::new();
            for (tp, src_path) in &mappings {
                if let Some(v) = json_path_lookup(item, src_path) {
                    let s = db_drivers::json_scalar_to_string(&v);
                    dp.insert(tp.clone(), s.clone());
                    dp.entry("pk".into()).or_insert_with(|| s.clone());
                    dp.entry("value".into()).or_insert_with(|| s.clone());
                    dp.entry("orderId".into()).or_insert(s);
                }
            }
            let sig = serde_json::to_string(&dp).unwrap_or_default();
            if seen.insert(sig) {
                for sid in &wh.trigger_api_scheduler_id_list {
                    let _ = execute_trigger_with_params(&state, sid, &dp, &raw_payload, 0).await;
                }
            }
        }
        return;
    }

    // Legacy Ginee enrichment fallback
    let env_acc = std::env::var("GINEE_ACCESS_KEY").ok().filter(|s| !s.trim().is_empty());
    let env_sec = std::env::var("GINEE_SECRET_KEY").ok().filter(|s| !s.trim().is_empty());
    let env_country = std::env::var("GINEE_COUNTRY").ok().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "ID".into());
    let acc_opt = wh.enrichment_ginee_access_key.as_deref().filter(|s| !s.is_empty()).or(env_acc.as_deref());
    let sec_opt = wh.enrichment_ginee_secret_key.as_deref().filter(|s| !s.is_empty()).or(env_sec.as_deref());
    if let (Some(acc), Some(sec), Some(cid), Some(tbl)) = (
        acc_opt,
        sec_opt,
        wh.enrichment_target_connection_id.as_deref().filter(|s| !s.is_empty()),
        wh.enrichment_target_table.as_deref().filter(|s| !s.is_empty()),
    ) {
        let filter_status = wh.enrichment_filter_status.as_deref().unwrap_or("READY_TO_SHIP");
        let expanded_items = expand_trigger_items(&rows);
        let order_ids: Vec<String> = expanded_items
            .iter()
            .filter(|r| {
                ["orderStatus", "status", "order_status"]
                    .iter()
                    .filter_map(|k| json_path_lookup(r, k))
                    .any(|v| db_drivers::json_scalar_to_string(&v).eq_ignore_ascii_case(filter_status))
            })
            .filter_map(|r| {
                ["orderId", "order_id", "id"]
                    .iter()
                    .filter_map(|k| json_path_lookup(r, k))
                    .map(|v| db_drivers::json_scalar_to_string(&v))
                    .find(|s| !s.is_empty())
            })
            .collect();
        if order_ids.is_empty() {
            return;
        }
        let path = "/openapi/order/v1/batch-get";
        let url = format!("{}{path}", state.config.ginee_base_url.trim_end_matches('/'));
        let mut mac = HmacSha256::new_from_slice(sec.as_bytes()).expect("HMAC");
        mac.update(format!("POST${path}$").as_bytes());
        let sig = B64_STD.encode(mac.finalize().into_bytes());
        for chunk in order_ids.chunks(50) {
            let body = json!({ "orderIds": chunk });
            for attempt in 0..4u64 {
                if let Ok(resp) = state
                    .http
                    .post(&url)
                    .header("Authorization", format!("{acc}:{sig}"))
                    .header("X-Advai-Country", &env_country)
                    .json(&body)
                    .send()
                    .await
                {
                    let st = resp.status().as_u16();
                    let txt = resp.text().await.unwrap_or_default();
                    let lower_txt = txt.to_ascii_lowercase();
                    if st == 429 || st >= 500 || txt.contains("SERVICE_BUSY") || lower_txt.contains("request rate limitation") {
                        tokio::time::sleep(std::time::Duration::from_secs(2u64.pow(attempt as u32))).await;
                        continue;
                    }
                    if st == 200 {
                        let code_ok = serde_json::from_str::<Value>(&txt)
                            .ok()
                            .and_then(|v| v["code"].as_str().map(|c| c.eq_ignore_ascii_case("SUCCESS")))
                            .unwrap_or(false);
                        if code_ok {
                            let enriched_rows = bundle_payload_as_rows(&txt);
                            let kd = wh.enrichment_kode_data.as_deref().unwrap_or("GINEE_READY_TO_SHIP");
                            let _ = ingest_rows_to_target(&state, cid, tbl, kd, &enriched_rows).await;
                        }
                    }
                    break;
                }
            }
        }
    }
}

pub async fn process_webhook_ingestion(
    state: &AppState,
    wh: &WebhookConfigDto,
    client_ip: &str,
    method: &str,
    headers_json: &str,
    payload: &str,
    started: Instant,
) -> (u16, Value) {
    let rows = bundle_payload_as_rows(payload);
    let mut rows_inserted = 0i32;

    if let (Some(cid), Some(tbl)) = (
        wh.target_connection_id.as_deref().filter(|s| !s.trim().is_empty()),
        wh.target_table.as_deref().filter(|s| !s.trim().is_empty()),
    ) {
        let kd = wh.kode_data.as_deref().unwrap_or("WEBHOOK");
        match ingest_rows_to_target(state, cid, tbl, kd, &rows).await {
            Ok(cnt) => rows_inserted = cnt as i32,
            Err(e) => {
                let dur = started.elapsed().as_millis() as i64;
                let st_label = if e.starts_with("INVALID_SCHEMA") { "INVALID_SCHEMA" } else { "FAILED" };
                record_webhook_log(&state.pg, wh, client_ip, method, headers_json, payload, st_label, 400, Some(&e), dur, 0).await;
                if let Some(ch) = wh.notification_channel_id.as_deref().filter(|s| !s.trim().is_empty()) {
                    let html = format!("<b>âŒ Webhook Error: {}</b>\n<pre>{}</pre>", wh.name, e);
                    let md = format!("**âŒ Webhook Error: {}**\n`{}`", wh.name, e);
                    let _ = send_notification_to_channels(&state.pg, &state.http, ch, &html, &md).await;
                }
                return (
                    400,
                    json!({ "success": false, "statusCode": 400, "message": e, "rowsInserted": 0, "durationMs": dur }),
                );
            }
        }
    }

    let dur = started.elapsed().as_millis() as i64;
    record_webhook_log(&state.pg, wh, client_ip, method, headers_json, payload, "SUCCESS", 200, None, dur, rows_inserted).await;

    let st_clone = state.clone();
    let wh_clone = wh.clone();
    let p_clone = payload.to_string();
    tokio::spawn(async move {
        run_enrichment_if_enabled(st_clone, wh_clone, rows, p_clone).await;
    });

    (
        200,
        json!({ "success": true, "statusCode": 200, "message": "Webhook processed successfully", "rowsInserted": rows_inserted, "durationMs": dur }),
    )
}

pub(super) async fn catch_webhook(
    State(state): State<AppState>,
    Path(slug): Path<String>,
    method: Method,
    headers: HeaderMap,
    body: String,
) -> impl IntoResponse {
    let started = Instant::now();
    let client_ip = extract_client_ip(&headers);
    let mut hdr_map = Map::new();
    for (k, v) in &headers {
        if let Ok(vs) = v.to_str() {
            hdr_map.insert(k.to_string(), Value::String(vs.to_string()));
        }
    }
    let headers_json = Value::Object(hdr_map).to_string();

    let Ok(Some(r)) = sqlx::query("SELECT * FROM webhook_configs WHERE LOWER(slug) = LOWER($1)")
        .bind(&slug)
        .fetch_optional(&state.pg)
        .await
    else {
        return (
            StatusCode::NOT_FOUND,
            Json(json!({ "success": false, "statusCode": 404, "message": format!("Webhook '{slug}' not found"), "rowsInserted": 0, "durationMs": started.elapsed().as_millis() as i64 })),
        );
    };
    let wh = row_to_webhook(&r);

    if !wh.active {
        let dur = started.elapsed().as_millis() as i64;
        record_webhook_log(&state.pg, &wh, &client_ip, method.as_str(), &headers_json, &body, "INACTIVE", 403, Some("Webhook is inactive"), dur, 0).await;
        return (
            StatusCode::FORBIDDEN,
            Json(json!({ "success": false, "statusCode": 403, "message": "Webhook is inactive", "rowsInserted": 0, "durationMs": dur })),
        );
    }

    if let Some(allow) = wh.ip_allowlist.as_deref().filter(|s| !s.trim().is_empty()) {
        if !is_ip_allowed(&client_ip, allow) {
            let dur = started.elapsed().as_millis() as i64;
            record_webhook_log(&state.pg, &wh, &client_ip, method.as_str(), &headers_json, &body, "UNAUTHORIZED", 403, Some("IP not allowed"), dur, 0).await;
            return (
                StatusCode::FORBIDDEN,
                Json(json!({ "success": false, "statusCode": 403, "message": format!("IP {client_ip} is not allowed"), "rowsInserted": 0, "durationMs": dur })),
            );
        }
    }

    if let Some(hname) = wh.secret_header_name.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        let expected = wh.secret_header_value.as_deref().unwrap_or("").trim();
        let provided = headers
            .iter()
            .find(|(k, _)| k.as_str().eq_ignore_ascii_case(hname))
            .and_then(|(_, v)| v.to_str().ok())
            .unwrap_or("")
            .trim();
        if provided != expected {
            let dur = started.elapsed().as_millis() as i64;
            record_webhook_log(&state.pg, &wh, &client_ip, method.as_str(), &headers_json, &body, "UNAUTHORIZED", 401, Some("Invalid secret header"), dur, 0).await;
            return (
                StatusCode::UNAUTHORIZED,
                Json(json!({ "success": false, "statusCode": 401, "message": "Invalid secret header", "rowsInserted": 0, "durationMs": dur })),
            );
        }
    }

    // Try pushing to Redis FIFO queue first
    if let Ok(mut con) = state.redis.get_multiplexed_async_connection().await {
        let ev = json!({
            "id": Uuid::new_v4().to_string(),
            "slug": slug,
            "payload": body,
            "headersJson": headers_json,
            "clientIp": client_ip,
            "httpMethod": method.as_str(),
            "queuedAt": Utc::now().to_rfc3339(),
        });
        if redis::cmd("LPUSH").arg(WEBHOOK_QUEUE_KEY).arg(ev.to_string()).query_async::<()>(&mut con).await.is_ok() {
            let dur = started.elapsed().as_millis() as i64;
            return (
                StatusCode::OK,
                Json(json!({ "success": true, "statusCode": 200, "message": "Queued in Redis FIFO", "rowsInserted": 1, "durationMs": dur })),
            );
        }
    }

    let (code, resp_val) = process_webhook_ingestion(
        &state,
        &wh,
        &client_ip,
        method.as_str(),
        &headers_json,
        &body,
        started,
    )
    .await;
    (
        StatusCode::from_u16(code).unwrap_or(StatusCode::OK),
        Json(resp_val),
    )
}
