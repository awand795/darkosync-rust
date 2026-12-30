use axum::{extract::{Path, Query, State}, http::StatusCode, response::IntoResponse, Json};
use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sqlx::Row;
use uuid::Uuid;
use crate::features::compare::engine as compare_engine;
use crate::features::core::{ensure_app_group, send_notification_to_channels};
use crate::features::AppState;
use crate::infra::db_drivers;

fn default_cmp_group() -> Option<String> { Some("General".into()) }
fn default_cmp_true() -> bool { true }

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleConfigDto {
    #[serde(default)]
    pub id: String,
    pub name: String,
    pub source_connection_id: String,
    pub target_connection_id: String,
    pub source_table: Option<String>,
    pub target_table: Option<String>,
    pub custom_query_source: Option<String>,
    pub custom_query_target: Option<String>,
    pub primary_keys: Option<String>,
    pub exclude_columns: Option<String>,
    pub sort_columns: Option<String>,
    pub cron_expression: String,
    pub telegram_bot_token: Option<String>,
    pub telegram_chat_id: Option<String>,
    pub discord_webhook_url: Option<String>,
    pub telegram_channel_id: Option<String>,
    pub discord_channel_id: Option<String>,
    #[serde(default)]
    pub save_full_data: bool,
    #[serde(default)]
    pub notify_only_on_diff: bool,
    #[serde(default)]
    pub disable_on_error: bool,
    #[serde(rename = "isActive", alias = "active", default = "default_cmp_true")]
    pub is_active: bool,
    pub mappings: Option<String>,
    #[serde(default = "default_cmp_group")]
    pub group_name: Option<String>,
    pub created_at: Option<NaiveDateTime>,
    pub last_run: Option<NaiveDateTime>,
}

fn row_to_schedule(r: &sqlx::postgres::PgRow) -> ScheduleConfigDto {
    ScheduleConfigDto {
        id: r.try_get("id").unwrap_or_default(),
        name: r.try_get("name").unwrap_or_default(),
        source_connection_id: r.try_get("source_connection_id").unwrap_or_default(),
        target_connection_id: r.try_get("target_connection_id").unwrap_or_default(),
        source_table: r.try_get("source_table").ok().flatten(),
        target_table: r.try_get("target_table").ok().flatten(),
        custom_query_source: r.try_get("custom_query_source").ok().flatten(),
        custom_query_target: r.try_get("custom_query_target").ok().flatten(),
        primary_keys: r.try_get("primary_keys").ok().flatten(),
        exclude_columns: r.try_get("exclude_columns").ok().flatten(),
        sort_columns: r.try_get("sort_columns").ok().flatten(),
        cron_expression: r.try_get("cron_expression").unwrap_or_default(),
        telegram_bot_token: r.try_get("telegram_bot_token").ok().flatten(),
        telegram_chat_id: r.try_get("telegram_chat_id").ok().flatten(),
        discord_webhook_url: r.try_get("discord_webhook_url").ok().flatten(),
        telegram_channel_id: r.try_get("telegram_channel_id").ok().flatten(),
        discord_channel_id: r.try_get("discord_channel_id").ok().flatten(),
        save_full_data: r.try_get("save_full_data").unwrap_or(false),
        notify_only_on_diff: r.try_get("notify_only_on_diff").unwrap_or(false),
        disable_on_error: r.try_get("disable_on_error").unwrap_or(false),
        is_active: r.try_get("is_active").unwrap_or(true),
        mappings: r.try_get("mappings").ok().flatten(),
        group_name: Some(
            r.try_get::<Option<String>, _>("group_name")
                .ok()
                .flatten()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "General".into()),
        ),
        created_at: r.try_get("created_at").ok().flatten(),
        last_run: r.try_get("last_run").ok().flatten(),
    }
}

pub(super) async fn list_schedules(State(state): State<AppState>) -> impl IntoResponse {
    match sqlx::query("SELECT * FROM schedules ORDER BY created_at DESC")
        .fetch_all(&state.pg)
        .await
    {
        Ok(list) => Json(list.iter().map(row_to_schedule).collect::<Vec<_>>()).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn create_schedule(
    State(state): State<AppState>,
    Json(mut body): Json<ScheduleConfigDto>,
) -> impl IntoResponse {
    if body.id.trim().is_empty() {
        body.id = Uuid::new_v4().to_string();
    }
    let grp = body
        .group_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("General")
        .to_string();
    ensure_app_group(&state.pg, "SCHEDULE_JOB", &grp).await;

    let res = sqlx::query(
        r#"
        INSERT INTO schedules (
            id, name, source_connection_id, target_connection_id, source_table, target_table,
            cron_expression, telegram_bot_token, telegram_chat_id, discord_webhook_url,
            telegram_channel_id, discord_channel_id, custom_query_source, custom_query_target,
            primary_keys, exclude_columns, sort_columns, mappings, save_full_data,
            notify_only_on_diff, disable_on_error, is_active, group_name, created_at
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,CURRENT_TIMESTAMP)
        RETURNING *
        "#,
    )
    .bind(&body.id)
    .bind(&body.name)
    .bind(&body.source_connection_id)
    .bind(&body.target_connection_id)
    .bind(&body.source_table)
    .bind(&body.target_table)
    .bind(&body.cron_expression)
    .bind(&body.telegram_bot_token)
    .bind(&body.telegram_chat_id)
    .bind(&body.discord_webhook_url)
    .bind(&body.telegram_channel_id)
    .bind(&body.discord_channel_id)
    .bind(&body.custom_query_source)
    .bind(&body.custom_query_target)
    .bind(&body.primary_keys)
    .bind(&body.exclude_columns)
    .bind(&body.sort_columns)
    .bind(&body.mappings)
    .bind(body.save_full_data)
    .bind(body.notify_only_on_diff)
    .bind(body.disable_on_error)
    .bind(body.is_active)
    .bind(&grp)
    .fetch_one(&state.pg)
    .await;

    match res {
        Ok(r) => Json(row_to_schedule(&r)).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn update_schedule(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<ScheduleConfigDto>,
) -> impl IntoResponse {
    let grp = body
        .group_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("General")
        .to_string();
    ensure_app_group(&state.pg, "SCHEDULE_JOB", &grp).await;

    let res = sqlx::query(
        r#"
        UPDATE schedules SET
            name = $2, source_connection_id = $3, target_connection_id = $4,
            source_table = $5, target_table = $6, cron_expression = $7,
            telegram_bot_token = $8, telegram_chat_id = $9, discord_webhook_url = $10,
            telegram_channel_id = $11, discord_channel_id = $12, custom_query_source = $13,
            custom_query_target = $14, primary_keys = $15, exclude_columns = $16,
            sort_columns = $17, mappings = $18, save_full_data = $19,
            notify_only_on_diff = $20, disable_on_error = $21, is_active = $22, group_name = $23
        WHERE id = $1
        RETURNING *
        "#,
    )
    .bind(&id)
    .bind(&body.name)
    .bind(&body.source_connection_id)
    .bind(&body.target_connection_id)
    .bind(&body.source_table)
    .bind(&body.target_table)
    .bind(&body.cron_expression)
    .bind(&body.telegram_bot_token)
    .bind(&body.telegram_chat_id)
    .bind(&body.discord_webhook_url)
    .bind(&body.telegram_channel_id)
    .bind(&body.discord_channel_id)
    .bind(&body.custom_query_source)
    .bind(&body.custom_query_target)
    .bind(&body.primary_keys)
    .bind(&body.exclude_columns)
    .bind(&body.sort_columns)
    .bind(&body.mappings)
    .bind(body.save_full_data)
    .bind(body.notify_only_on_diff)
    .bind(body.disable_on_error)
    .bind(body.is_active)
    .bind(&grp)
    .fetch_optional(&state.pg)
    .await;

    match res {
        Ok(Some(r)) => Json(row_to_schedule(&r)).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn delete_schedule(State(state): State<AppState>, Path(id): Path<String>) -> impl IntoResponse {
    match sqlx::query("DELETE FROM schedules WHERE id = $1").bind(&id).execute(&state.pg).await {
        Ok(_) => Json(json!({ "success": true })).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn patch_schedule_group(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let grp = body["groupName"].as_str().map(str::trim).filter(|s| !s.is_empty()).unwrap_or("General").to_string();
    ensure_app_group(&state.pg, "SCHEDULE_JOB", &grp).await;
    match sqlx::query("UPDATE schedules SET group_name = $2 WHERE id = $1")
        .bind(&id)
        .bind(&grp)
        .execute(&state.pg)
        .await
    {
        Ok(_) => Json(json!({ "success": true, "message": "Group updated successfully", "groupName": grp })).into_response(),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": format!("{e}") }))).into_response(),
    }
}

pub(super) async fn rename_schedule_group(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let from = body["oldName"].as_str().map(str::trim).filter(|s| !s.is_empty()).unwrap_or("General");
    let to = body["newName"].as_str().map(str::trim).filter(|s| !s.is_empty()).unwrap_or("General");
    let _ = sqlx::query("UPDATE app_groups SET name = $1 WHERE module = 'SCHEDULE_JOB' AND name = $2")
        .bind(to)
        .bind(from)
        .execute(&state.pg)
        .await;
    let res = sqlx::query("UPDATE schedules SET group_name = $1 WHERE group_name = $2")
        .bind(to)
        .bind(from)
        .execute(&state.pg)
        .await;
    let affected = res.map(|r| r.rows_affected()).unwrap_or(0);
    Json(json!({ "success": true, "message": "Renamed group successfully", "affected": affected }))
}

pub(super) async fn delete_schedule_group(
    State(state): State<AppState>,
    Path(group_name): Path<String>,
) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM app_groups WHERE module = 'SCHEDULE_JOB' AND name = $1")
        .bind(&group_name)
        .execute(&state.pg)
        .await;
    let res = sqlx::query("UPDATE schedules SET group_name = 'General' WHERE group_name = $1")
        .bind(&group_name)
        .execute(&state.pg)
        .await;
    let affected = res.map(|r| r.rows_affected()).unwrap_or(0);
    Json(json!({ "success": true, "message": "Group deleted successfully and jobs moved to General", "affected": affected }))
}

pub(super) async fn get_schedule_results(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let rows = sqlx::query("SELECT * FROM schedule_results WHERE schedule_id = $1 ORDER BY run_time DESC LIMIT 50")
        .bind(&id)
        .fetch_all(&state.pg)
        .await
        .unwrap_or_default();
    let list: Vec<Value> = rows
        .iter()
        .map(|r| {
            json!({
                "id": r.try_get::<String, _>("id").unwrap_or_default(),
                "scheduleId": r.try_get::<String, _>("schedule_id").unwrap_or_default(),
                "runTime": r.try_get::<Option<NaiveDateTime>, _>("run_time").ok().flatten(),
                "matchCount": r.try_get::<i32, _>("match_count").unwrap_or(0),
                "differentCount": r.try_get::<i32, _>("different_count").unwrap_or(0),
                "sourceOnlyCount": r.try_get::<i32, _>("source_only_count").unwrap_or(0),
                "targetOnlyCount": r.try_get::<i32, _>("target_only_count").unwrap_or(0),
                "errorMessage": r.try_get::<Option<String>, _>("error_message").ok().flatten(),
                "details": r.try_get::<Option<String>, _>("details").ok().flatten(),
            })
        })
        .collect();
    Json(list)
}

pub(super) async fn clear_schedule_results(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM schedule_results WHERE schedule_id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await;
    Json(json!({ "success": true }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ResultRowsQuery {
    table_name: Option<String>,
}

pub(super) async fn get_schedule_result_rows(
    State(state): State<AppState>,
    Path(result_id): Path<String>,
    Query(q): Query<ResultRowsQuery>,
) -> impl IntoResponse {
    let rows = if let Some(tn) = q.table_name.as_deref().filter(|s| !s.trim().is_empty()) {
        sqlx::query("SELECT * FROM schedule_result_rows WHERE result_id = $1 AND table_name = $2 ORDER BY id ASC")
            .bind(&result_id)
            .bind(tn)
            .fetch_all(&state.pg)
            .await
    } else {
        sqlx::query("SELECT * FROM schedule_result_rows WHERE result_id = $1 ORDER BY id ASC")
            .bind(&result_id)
            .fetch_all(&state.pg)
            .await
    }
    .unwrap_or_default();

    let list: Vec<Value> = rows
        .iter()
        .map(|r| {
            json!({
                "id": r.try_get::<i64, _>("id").or_else(|_| r.try_get::<i32, _>("id").map(|v| v as i64)).unwrap_or(0),
                "resultId": r.try_get::<String, _>("result_id").unwrap_or_default(),
                "rowKey": r.try_get::<Option<String>, _>("row_key").ok().flatten(),
                "status": r.try_get::<Option<String>, _>("status").ok().flatten(),
                "dataJson": r.try_get::<Option<String>, _>("data_json").ok().flatten(),
                "tableName": r.try_get::<Option<String>, _>("table_name").ok().flatten(),
            })
        })
        .collect();
    Json(list)
}

fn parse_str_array(raw: Option<&str>) -> Vec<String> {
    let Some(s) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return vec![];
    };
    if let Ok(arr) = serde_json::from_str::<Vec<String>>(s) {
        return arr;
    }
    s.split(',').map(str::trim).filter(|x| !x.is_empty()).map(str::to_string).collect()
}

async fn execute_multi_source_query(
    src_specs: &[db_drivers::TargetConnSpec],
    ssh_mgr: &crate::infra::ssh_tunnel::SshTunnelManager,
    sql: &str,
    pks: &[String],
) -> Result<(Vec<String>, Vec<serde_json::Map<String, Value>>), String> {
    if src_specs.len() == 1 {
        return db_drivers::execute_query_rows(&src_specs[0], ssh_mgr, sql).await;
    }
    let mut datasets = Vec::with_capacity(src_specs.len());
    for spec in src_specs {
        let res = db_drivers::execute_query_rows(spec, ssh_mgr, sql)
            .await
            .map_err(|e| format!("[{}] {}", spec.database, e))?;
        datasets.push(res);
    }
    Ok(compare_engine::merge_multi_source_rows(datasets, pks))
}

pub async fn execute_compare_job(state: AppState, schedule_id: String) {
    let Ok(Some(row)) = sqlx::query("SELECT * FROM schedules WHERE id = $1")
        .bind(&schedule_id)
        .fetch_optional(&state.pg)
        .await
    else {
        return;
    };
    let sched = row_to_schedule(&row);

    // Self-heal stale running jobs (>30 min)
    let _ = sqlx::query(
        "UPDATE schedule_results SET error_message = 'Killed by server restart (timeout)' WHERE schedule_id = $1 AND error_message = 'RUNNING...' AND run_time < NOW() - INTERVAL '30 minutes'",
    )
    .bind(&schedule_id)
    .execute(&state.pg)
    .await;

    let running_cnt: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM schedule_results WHERE schedule_id = $1 AND error_message = 'RUNNING...'",
    )
    .bind(&schedule_id)
    .fetch_one(&state.pg)
    .await
    .unwrap_or(0);
    if running_cnt > 0 {
        return;
    }

    let lock_res = sqlx::query(
        "UPDATE schedules SET last_run = NOW() WHERE id = $1 AND (last_run IS NULL OR last_run < NOW() - INTERVAL '15 seconds')",
    )
    .bind(&schedule_id)
    .execute(&state.pg)
    .await;
    if lock_res.map(|r| r.rows_affected()).unwrap_or(0) == 0 {
        return;
    }

    let result_id = Uuid::new_v4().to_string();
    let _ = sqlx::query(
        "INSERT INTO schedule_results (id, schedule_id, run_time, error_message) VALUES ($1, $2, NOW(), 'RUNNING...')",
    )
    .bind(&result_id)
    .bind(&schedule_id)
    .execute(&state.pg)
    .await;

    let mut total_match = 0i32;
    let mut total_diff = 0i32;
    let mut total_src_only = 0i32;
    let mut total_tgt_only = 0i32;
    let mut details = Vec::new();
    let mut job_err: Option<String> = None;

    let src_ids: Vec<String> = sched
        .source_connection_id
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    let mut src_specs: Vec<db_drivers::TargetConnSpec> = Vec::new();
    if src_ids.is_empty() {
        job_err = Some("source_connection_id kosong.".to_string());
    } else {
        for sid in &src_ids {
            match db_drivers::load_conn_spec_by_id(&state.pg, sid).await {
                Ok(s) => src_specs.push(s),
                Err(e) => {
                    job_err = Some(e);
                    break;
                }
            }
        }
    }
    let tgt_spec = if job_err.is_none() {
        match db_drivers::load_conn_spec_by_id(&state.pg, &sched.target_connection_id).await {
            Ok(s) => Some(s),
            Err(e) => {
                job_err = Some(e);
                None
            }
        }
    } else {
        None
    };

    if job_err.is_none() {
        let src_spec = &src_specs[0];
        let tgt_spec = tgt_spec.unwrap();
        let mappings: Vec<Value> = sched
            .mappings
            .as_deref()
            .and_then(|s| serde_json::from_str::<Vec<Value>>(s).ok())
            .unwrap_or_else(|| {
                vec![json!({
                    "sourceTable": sched.source_table,
                    "targetTable": sched.target_table,
                    "customQuerySource": sched.custom_query_source,
                    "customQueryTarget": sched.custom_query_target,
                    "primaryKeys": parse_str_array(sched.primary_keys.as_deref()),
                    "excludeColumns": parse_str_array(sched.exclude_columns.as_deref()),
                })]
            });

        for mut m in mappings {
            // Dynamic runtime template resolution if mapping references template-{id} / tpl_{id} / templateId
            let tpl_id_opt = m["templateId"]
                .as_str()
                .map(str::to_string)
                .or_else(|| {
                    m["id"].as_str().and_then(|s| {
                        s.strip_prefix("template-")
                            .or_else(|| s.strip_prefix("tpl_"))
                            .map(str::to_string)
                    })
                });
            if let Some(tid) = tpl_id_opt.filter(|s| !s.trim().is_empty()) {
                if let Ok(Some(trow)) = sqlx::query(
                    "SELECT name, custom_query_source, custom_query_target, query_primary_keys FROM templates WHERE id = $1",
                )
                .bind(&tid)
                .fetch_optional(&state.pg)
                .await
                {
                    if let Some(obj) = m.as_object_mut() {
                        if let Ok(Some(qs)) = trow.try_get::<Option<String>, _>("custom_query_source") {
                            if !qs.trim().is_empty() {
                                obj.insert("customQuerySource".into(), json!(qs));
                            }
                        }
                        if let Ok(Some(qt)) = trow.try_get::<Option<String>, _>("custom_query_target") {
                            if !qt.trim().is_empty() {
                                obj.insert("customQueryTarget".into(), json!(qt));
                            }
                        }
                        if let Ok(Some(pks_s)) = trow.try_get::<Option<String>, _>("query_primary_keys") {
                            let pk_arr: Vec<String> = pks_s.split(',').map(str::trim).filter(|s| !s.is_empty()).map(str::to_string).collect();
                            if !pk_arr.is_empty() {
                                obj.insert("primaryKeys".into(), json!(pk_arr));
                            }
                        }
                        if let Ok(tn) = trow.try_get::<String, _>("name") {
                            if !tn.trim().is_empty() {
                                obj.insert("label".into(), json!(tn));
                            }
                        }
                    }
                }
            }
            let tbl_name = m["label"]
                .as_str()
                .or(m["sourceTable"].as_str())
                .or(m["name"].as_str())
                .unwrap_or("custom_query")
                .to_string();
            let q_src = m["customQuerySource"].as_str().filter(|s| !s.trim().is_empty()).map(str::to_string).unwrap_or_else(|| {
                let st = m["sourceTable"].as_str().unwrap_or("");
                compare_engine::build_query_for_compare(&src_spec, Some(st), None, &[]).unwrap_or_default()
            });
            let q_tgt = m["customQueryTarget"].as_str().filter(|s| !s.trim().is_empty()).map(str::to_string).unwrap_or_else(|| {
                let tt = m["targetTable"].as_str().or(m["sourceTable"].as_str()).unwrap_or("");
                compare_engine::build_query_for_compare(&tgt_spec, Some(tt), None, &[]).unwrap_or_default()
            });

            let pks: Vec<String> = m["primaryKeys"].as_array()
                .map(|a| a.iter().filter_map(|v| v.as_str().map(str::to_string)).collect())
                .filter(|v: &Vec<String>| !v.is_empty())
                .unwrap_or_else(|| parse_str_array(sched.primary_keys.as_deref()));
            let excl: Vec<String> = m["excludeColumns"].as_array()
                .map(|a| a.iter().filter_map(|v| v.as_str().map(str::to_string)).collect())
                .unwrap_or_else(|| parse_str_array(sched.exclude_columns.as_deref()));

            let mut res_pair = (
                execute_multi_source_query(&src_specs, &state.ssh, &q_src, &pks).await,
                db_drivers::execute_query_rows(&tgt_spec, &state.ssh, &q_tgt).await,
            );
            if res_pair.0.is_err() || res_pair.1.is_err() {
                tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                res_pair = (
                    execute_multi_source_query(&src_specs, &state.ssh, &q_src, &pks).await,
                    db_drivers::execute_query_rows(&tgt_spec, &state.ssh, &q_tgt).await,
                );
            }
            match res_pair {
                (Ok((sc, sr)), Ok((tc, tr))) => {
                    let out = compare_engine::compare_datasets(sc, sr, tc, tr, &pks, &excl, false);
                    total_match += out.match_count as i32;
                    total_diff += out.different_count as i32;
                    total_src_only += out.source_only_count as i32;
                    total_tgt_only += out.target_only_count as i32;
                    details.push(json!({
                        "tableName": tbl_name,
                        "match": out.match_count,
                        "different": out.different_count,
                        "sourceOnly": out.source_only_count,
                        "targetOnly": out.target_only_count,
                        "totalSourceRows": out.total_source_rows,
                    }));
                    if sched.save_full_data {
                        for dr in &out.rows {
                            let clean_json = serde_json::to_string(&dr.cells).unwrap_or_default().replace('\0', "");
                            let _ = sqlx::query(
                                "INSERT INTO schedule_result_rows (result_id, row_key, status, data_json, table_name) VALUES ($1, $2, $3, $4, $5)",
                            )
                            .bind(&result_id)
                            .bind(&dr.row_key)
                            .bind(&dr.status)
                            .bind(&clean_json)
                            .bind(&tbl_name)
                            .execute(&state.pg)
                            .await;
                        }
                    }
                }
                (Err(e), _) | (_, Err(e)) => {
                    details.push(json!({ "tableName": tbl_name, "error": e }));
                    if job_err.is_none() {
                        job_err = Some(e);
                    }
                }
            }
        }
    }

    let details_str = serde_json::to_string(&details).unwrap_or_else(|_| "[]".into());
    let _ = sqlx::query(
        "UPDATE schedule_results SET match_count = $2, different_count = $3, source_only_count = $4, target_only_count = $5, error_message = $6, details = $7 WHERE id = $1",
    )
    .bind(&result_id)
    .bind(total_match)
    .bind(total_diff)
    .bind(total_src_only)
    .bind(total_tgt_only)
    .bind(&job_err)
    .bind(&details_str)
    .execute(&state.pg)
    .await;

    let has_diff = (total_diff + total_src_only + total_tgt_only) > 0;
    if job_err.is_some() || has_diff {
        let mut channels = Vec::new();
        if let Some(c) = sched.telegram_channel_id.as_deref().filter(|s| !s.trim().is_empty()) {
            channels.push(c.to_string());
        }
        if let Some(c) = sched.discord_channel_id.as_deref().filter(|s| !s.trim().is_empty()) {
            channels.push(c.to_string());
        }
        if !channels.is_empty() {
            let csv = channels.join(",");
            let now_wib = (chrono::Utc::now() + chrono::Duration::hours(7)).format("%Y-%m-%d %H:%M:%S WIB").to_string();
            let esc = crate::features::core::notifications::escape_html;
            let html = if let Some(err) = job_err.as_deref() {
                format!(
                    "<b>❌ Job Fatal Error!</b>\n\n<b>Job:</b> <i>{}</i>\n<b>Run Time:</b> {}\n<b>Status:</b> ❌ ERROR\n\n<b>Error Message:</b>\n<pre>{}</pre>",
                    esc(&sched.name),
                    now_wib,
                    esc(&err.chars().take(800).collect::<String>())
                )
            } else {
                let has_table_err = details.iter().any(|td| td.get("error").is_some());
                let (title, status_txt) = if has_table_err {
                    ("<b>❌ Job Finished with Errors!</b>", "❌ ERROR")
                } else if has_diff {
                    ("<b>🚨 Data Mismatch Detected!</b>", "⚠️ DIFF FOUND")
                } else {
                    ("<b>✅ All Data Match!</b>", "✅ MATCH")
                };
                let mut breakdown = String::new();
                for td in details.iter().take(20) {
                    let tname = td["tableName"].as_str().or_else(|| td["table"].as_str()).unwrap_or("-");
                    if let Some(e) = td.get("error").and_then(|v| v.as_str()) {
                        breakdown.push_str(&format!("  ❌ <i>{}</i>: ERROR - {}\n", esc(tname), esc(e)));
                    } else {
                        let m = td["match"].as_i64().unwrap_or(0);
                        let d = td["different"].as_i64().unwrap_or(0);
                        let s = td["sourceOnly"].as_i64().unwrap_or(0);
                        let g = td["targetOnly"].as_i64().unwrap_or(0);
                        if d + s + g > 0 {
                            breakdown.push_str(&format!("  🔴 <i>{}</i> — {d} different, {s} source-only, {g} target-only (match: {m})\n", esc(tname)));
                        } else {
                            breakdown.push_str(&format!("  ✅ <i>{}</i> — {m} rows match, no differences\n", esc(tname)));
                        }
                    }
                }
                if details.len() > 20 {
                    breakdown.push_str(&format!("  ... and {} more table(s)\n", details.len() - 20));
                }
                let mut msg = format!(
                    "{title}\n\n<b>Job:</b> <i>{}</i>\n<b>Run Time:</b> {now_wib}\n<b>Status:</b> {status_txt}\n\n<b>📊 Total Summary:</b>\n  ✅ Match: {total_match}\n  🔴 Different: {total_diff}\n  🔵 Source Only: {total_src_only}\n  🟡 Target Only: {total_tgt_only}\n\n<b>📋 Per-Table Breakdown:</b>\n{breakdown}━━━━━━━━━━━━━━━━━━━\n<i>Check the Dashboard for full details.</i>",
                    esc(&sched.name)
                );
                if msg.chars().count() > 3900 {
                    let cut: String = msg.chars().take(3850).collect();
                    msg = format!("{cut}...\n<i>(Truncated, check Dashboard)</i>");
                }
                msg
            };
            let md = crate::features::core::notifications::html_to_discord_md(&html);
            let _ = send_notification_to_channels(&state.pg, &state.http, &csv, &html, &md).await;
        }
    }
}

pub(super) async fn trigger_schedule_job(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    tokio::spawn(execute_compare_job(state, id));
    Json(json!({ "success": true, "message": "Job triggered successfully" }))
}
