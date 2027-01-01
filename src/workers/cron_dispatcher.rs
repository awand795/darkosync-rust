use chrono::Utc;
use cron::Schedule as CronSchedule;
use serde_json::Value;
use sqlx::Row;
use std::str::FromStr;

use crate::features::api_builder::execute_endpoint_push_by_id;
use crate::features::core::{collect_system_metrics, send_notification_to_channels};
use crate::features::dwh::{evaluate_wal_schedule, run_clickhouse_optimize};
use crate::features::schedulers::{execute_api_scheduler_and_save, execute_compare_job};
use crate::features::telegram::run_telegram_schedule_now;
use crate::features::AppState;
use crate::infra::s3_service::S3Service;

async fn ensure_debezium_tunnels(state: &AppState) {
    let base = state.config.debezium_base_url.trim_end_matches('/');
    let Ok(resp) = state.http.get(format!("{base}/connectors?expand=info&expand=status")).send().await else {
        return;
    };
    let Ok(Value::Object(all)) = resp.json::<Value>().await else {
        return;
    };

    let conns = sqlx::query("SELECT id, name FROM connections WHERE use_ssh = TRUE")
        .fetch_all(&state.pg)
        .await
        .unwrap_or_default();

    for (conn_name, wrapper) in all {
        if !conn_name.starts_with("source-") || !conn_name.ends_with("-shared") {
            continue;
        }
        let cfg = &wrapper["info"]["config"];
        let db_host = cfg["database.hostname"].as_str().unwrap_or("");
        let db_port_opt = cfg["database.port"]
            .as_str()
            .and_then(|s| s.trim().parse::<u16>().ok())
            .or_else(|| cfg["database.port"].as_u64().and_then(|n| u16::try_from(n).ok()));
        let is_local = matches!(
            db_host,
            "127.0.0.1" | "localhost" | "backend" | "tasks.backend" | "172.21.0.1" | "host.docker.internal"
        );
        let Some(assigned_port) = db_port_opt.filter(|_| is_local) else {
            continue;
        };

        let base_name = &conn_name["source-".len()..conn_name.len() - "-shared".len()];
        for row in &conns {
            let cid: String = row.try_get("id").unwrap_or_default();
            let cname: String = row.try_get("name").unwrap_or_default();
            let c_base: String = cname
                .chars()
                .map(|ch| {
                    if ch.is_ascii_alphanumeric() || ch == '_' {
                        ch.to_ascii_lowercase()
                    } else {
                        '_'
                    }
                })
                .collect();
            if c_base != base_name {
                continue;
            }
            if let Ok(spec) = crate::infra::db_drivers::load_conn_spec_by_id(&state.pg, &cid).await {
                if spec.use_ssh {
                    let ssh_cfg = crate::infra::ssh_tunnel::SshTunnelConfig {
                        ssh_host: spec.ssh_host.clone(),
                        ssh_port: spec.ssh_port as u16,
                        ssh_username: spec.ssh_username.clone(),
                        ssh_password: spec.ssh_password.clone(),
                        ssh_key_file: spec.ssh_key_file.clone(),
                        remote_host: spec.host.clone(),
                        remote_port: spec.port as u16,
                    };
                    match state
                        .ssh
                        .get_or_open_tunnel_on_port(&cid, &ssh_cfg, Some(assigned_port))
                        .await
                    {
                        Ok(p) => tracing::info!(
                            "Debezium SSH tunnel ready for {} ({}) on port {}",
                            cname,
                            conn_name,
                            p
                        ),
                        Err(e) => tracing::warn!(
                            "Failed Debezium SSH tunnel for {} ({}) on port {}: {}",
                            cname,
                            conn_name,
                            assigned_port,
                            e
                        ),
                    }
                }
            }
        }
    }
}

pub(super) async fn debezium_auto_heal_loop(state: AppState) {
    ensure_debezium_tunnels(&state).await;
    loop {
        let base = state.config.debezium_base_url.trim_end_matches('/');
        if let Ok(resp) = state.http.get(format!("{base}/connectors")).send().await {
            if let Ok(names) = resp.json::<Vec<String>>().await {
                let mut ensured = false;
                for name in names {
                    if let Ok(st_resp) = state.http.get(format!("{base}/connectors/{name}/status")).send().await {
                        if let Ok(st_val) = st_resp.json::<Value>().await {
                            let c_failed = st_val["connector"]["state"]
                                .as_str()
                                .map(|s| s.eq_ignore_ascii_case("FAILED"))
                                .unwrap_or(false);
                            let t_failed = st_val["tasks"]
                                .as_array()
                                .map(|arr| {
                                    arr.iter().any(|t| {
                                        t["state"]
                                            .as_str()
                                            .map(|s| s.eq_ignore_ascii_case("FAILED"))
                                            .unwrap_or(false)
                                    })
                                })
                                .unwrap_or(false);
                            if c_failed || t_failed {
                                if !ensured {
                                    ensure_debezium_tunnels(&state).await;
                                    ensured = true;
                                }
                                let _ = state
                                    .http
                                    .post(format!("{base}/connectors/{name}/restart?includeTasks=true&onlyFailed=true"))
                                    .send()
                                    .await;
                            }
                        }
                    }
                }
            }
        }
        tokio::time::sleep(std::time::Duration::from_secs(60)).await;
    }
}

fn expand_cron_preset(raw: &str) -> String {
    match raw.trim().to_ascii_uppercase().as_str() {
        "EVERY_1M" => "0 * * * * *".into(),
        "EVERY_5M" => "0 */5 * * * *".into(),
        "EVERY_15M" => "0 */15 * * * *".into(),
        "EVERY_30M" => "0 */30 * * * *".into(),
        "EVERY_1H" => "0 0 * * * *".into(),
        "EVERY_1D" => "0 0 0 * * *".into(),
        _ => {
            let t = raw.trim();
            if t.split_whitespace().count() == 5 {
                format!("0 {t}")
            } else {
                t.to_string()
            }
        }
    }
}

fn map_unix_dow_to_quartz(val: &str) -> String {
    match val {
        "0" | "7" => "1".to_string(),
        "1" => "2".to_string(),
        "2" => "3".to_string(),
        "3" => "4".to_string(),
        "4" => "5".to_string(),
        "5" => "6".to_string(),
        "6" => "7".to_string(),
        other => other.to_string(),
    }
}

/// Convert Spring Boot / Unix day-of-week numbering (0/7=SUN, 1=MON..6=SAT)
/// to Quartz numbering used by the `cron` crate (1=SUN, 2=MON..7=SAT).
pub(crate) fn normalize_cron_for_quartz(expr_6_or_7: &str) -> String {
    let mut parts: Vec<String> = expr_6_or_7
        .split_whitespace()
        .map(|s| s.to_string())
        .collect();
    if parts.len() == 6 {
        parts.push("*".to_string());
    }
    if parts.len() == 7 {
        let dow = &parts[5];
        if dow != "*" && dow != "?" {
            let mapped = dow
                .split(',')
                .map(|tok| {
                    let (base, step_opt) = match tok.split_once('/') {
                        Some((b, s)) => (b, Some(s)),
                        None => (tok, None),
                    };
                    let mapped_base = if let Some((a, b)) = base.split_once('-') {
                        let ma = map_unix_dow_to_quartz(a);
                        let mb = map_unix_dow_to_quartz(b);
                        format!("{ma}-{mb}")
                    } else {
                        map_unix_dow_to_quartz(base)
                    };
                    match step_opt {
                        Some(s) => format!("{mapped_base}/{s}"),
                        None => mapped_base,
                    }
                })
                .collect::<Vec<_>>()
                .join(",");
            parts[5] = mapped;
        }
    }
    parts.join(" ")
}

fn cron_matches_minute(expr_csv: &str, now_wib: chrono::DateTime<chrono::FixedOffset>) -> bool {
    let win_start = now_wib - chrono::Duration::seconds(59);
    for raw in expr_csv.split(|c: char| c == ';' || c == '\n') {
        let expanded = expand_cron_preset(raw);
        let norm7 = normalize_cron_for_quartz(&expanded);
        if let Ok(sched) = CronSchedule::from_str(&norm7) {
            if let Some(next) = sched.after(&win_start).next() {
                if next <= now_wib {
                    return true;
                }
            }
        }
    }
    false
}

pub(super) async fn cron_dispatcher_loop(state: AppState) {
    let mut last_tick_minute = String::new();
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(15)).await;
        let now_wib = Utc::now().with_timezone(&S3Service::jakarta_offset());
        let minute_key = now_wib.format("%Y-%m-%d %H:%M").to_string();
        if minute_key == last_tick_minute {
            continue;
        }
        last_tick_minute = minute_key;

        // 1. API Endpoints Cron Push
        if let Ok(rows) = sqlx::query("SELECT id, cron_expression FROM api_endpoints WHERE cron_enabled = TRUE AND cron_expression IS NOT NULL").fetch_all(&state.pg).await {
            for r in rows {
                let id: String = r.try_get("id").unwrap_or_default();
                let expr: String = r.try_get("cron_expression").unwrap_or_default();
                if cron_matches_minute(&expr, now_wib) {
                    let st = state.clone();
                    tokio::spawn(async move { execute_endpoint_push_by_id(&st, &id).await; });
                }
            }
        }

        // 2. API Schedulers
        if let Ok(rows) = sqlx::query("SELECT id, cron_expression FROM api_scheduler_configs WHERE is_active = TRUE AND cron_expression IS NOT NULL").fetch_all(&state.pg).await {
            for r in rows {
                let id: String = r.try_get("id").unwrap_or_default();
                let expr: String = r.try_get("cron_expression").unwrap_or_default();
                if cron_matches_minute(&expr, now_wib) {
                    let st = state.clone();
                    tokio::spawn(async move { let _ = execute_api_scheduler_and_save(&st, &id).await; });
                }
            }
        }

        // 3. Compare Schedules
        if let Ok(rows) = sqlx::query("SELECT id, cron_expression FROM schedules WHERE is_active = TRUE").fetch_all(&state.pg).await {
            for r in rows {
                let id: String = r.try_get("id").unwrap_or_default();
                let expr: String = r.try_get("cron_expression").unwrap_or_default();
                if cron_matches_minute(&expr, now_wib) {
                    tokio::spawn(execute_compare_job(state.clone(), id));
                }
            }
        }

        // 4. Telegram Schedules
        if let Ok(rows) = sqlx::query("SELECT id, cron_expression FROM telegram_schedules WHERE is_active = TRUE AND cron_expression IS NOT NULL").fetch_all(&state.pg).await {
            for r in rows {
                let id: String = r.try_get("id").unwrap_or_default();
                let expr: String = r.try_get("cron_expression").unwrap_or_default();
                if cron_matches_minute(&expr, now_wib) {
                    let st = state.clone();
                    tokio::spawn(async move { let _ = run_telegram_schedule_now(&st, &id).await; });
                }
            }
        }

        // 5. ClickHouse Optimize Schedules
        if let Ok(rows) = sqlx::query("SELECT id, cron_expression FROM clickhouse_optimize_schedules WHERE is_active = TRUE").fetch_all(&state.pg).await {
            for r in rows {
                let id: String = r.try_get("id").unwrap_or_default();
                let expr: String = r.try_get("cron_expression").unwrap_or_default();
                if cron_matches_minute(&expr, now_wib) {
                    tokio::spawn(run_clickhouse_optimize(state.clone(), id));
                }
            }
        }

        // 6. WAL Alert Schedules
        if let Ok(rows) = sqlx::query("SELECT id, cron_expression FROM wal_alert_schedules WHERE is_active = TRUE").fetch_all(&state.pg).await {
            for r in rows {
                let id: String = r.try_get("id").unwrap_or_default();
                let expr: String = r.try_get("cron_expression").unwrap_or_default();
                if cron_matches_minute(&expr, now_wib) {
                    let st = state.clone();
                    tokio::spawn(async move { let _ = evaluate_wal_schedule(&st, &id, false).await; });
                }
            }
        }

        // 6b. S3 Remote Folder Sync Schedules (SSH -> S3)
        if let Ok(rows) = sqlx::query("SELECT id, cron_expression FROM s3_sync_jobs WHERE is_active = TRUE AND TRIM(cron_expression) <> ''").fetch_all(&state.pg).await {
            for r in rows {
                let id: String = r.try_get("id").unwrap_or_default();
                let expr: String = r.try_get("cron_expression").unwrap_or_default();
                if cron_matches_minute(&expr, now_wib) {
                    let st = state.clone();
                    tokio::spawn(async move {
                        crate::features::s3_gallery::folder_sync::run_s3_sync_job(st, id, false).await;
                    });
                }
            }
        }

        // 7. System Alert Schedules
        if let Ok(rows) = sqlx::query("SELECT * FROM system_alert_schedules WHERE is_active = TRUE").fetch_all(&state.pg).await {
            for r in rows {
                let id: String = r.try_get("id").unwrap_or_default();
                let name: String = r.try_get("name").unwrap_or_default();
                let expr: String = r.try_get("cron_expression").unwrap_or_default();
                if cron_matches_minute(&expr, now_wib) {
                    let metrics = collect_system_metrics();
                    let target_disk = r.try_get::<Option<String>, _>("target_disk").ok().flatten().unwrap_or_default();
                    let disk_thresh = r.try_get::<i32, _>("disk_threshold_percent").unwrap_or(70) as f64;
                    let ram_thresh = r.try_get::<i32, _>("ram_threshold_percent").unwrap_or(80) as f64;
                    let check_ram = r.try_get::<bool, _>("check_ram").unwrap_or(true);
                    let check_disk = r.try_get::<bool, _>("check_disk").unwrap_or(true);
                    let cooldown_mins = r.try_get::<i32, _>("cooldown_minutes").unwrap_or(60) as i64;
                    let last_alert = r.try_get::<Option<chrono::NaiveDateTime>, _>("last_alert_time").ok().flatten();
                    let now_wib_naive = now_wib.naive_local();
                    let in_cooldown = last_alert
                        .map(|la| (now_wib_naive - la).num_minutes() < cooldown_mins)
                        .unwrap_or(false);
                    let ch = r.try_get::<Option<String>, _>("channel_ids").ok().flatten().unwrap_or_default();
                    if let Some((html, md)) = crate::features::core::system_monitor::evaluate_and_format_system_alert(
                        &name, &target_disk, disk_thresh, ram_thresh, check_disk, check_ram, &metrics, false,
                    ) {
                        if !ch.trim().is_empty() {
                            if in_cooldown {
                                let _ = sqlx::query("UPDATE system_alert_schedules SET last_run=CURRENT_TIMESTAMP, last_status='COOLDOWN' WHERE id=$1").bind(&id).execute(&state.pg).await;
                            } else {
                                let _ = send_notification_to_channels(&state.pg, &state.http, &ch, &html, &md).await;
                                let _ = sqlx::query("UPDATE system_alert_schedules SET last_run=CURRENT_TIMESTAMP, last_alert_time=CURRENT_TIMESTAMP, last_status='ALERT_SENT' WHERE id=$1").bind(&id).execute(&state.pg).await;
                            }
                        } else {
                            let _ = sqlx::query("UPDATE system_alert_schedules SET last_run=CURRENT_TIMESTAMP, last_status='OK' WHERE id=$1").bind(&id).execute(&state.pg).await;
                        }
                    } else {
                        let _ = sqlx::query("UPDATE system_alert_schedules SET last_run=CURRENT_TIMESTAMP, last_status='OK' WHERE id=$1").bind(&id).execute(&state.pg).await;
                    }
                }
            }
        }
    }
}

pub(super) async fn token_cleanup_loop(state: AppState) {
    let mut ticks: u64 = 0;
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(240)).await;
        // DB keep-alive ping every 4 minutes (matching KeepAliveService.java)
        let _ = sqlx::query("SELECT 1").execute(&state.pg).await;
        ticks += 1;
        if ticks % 15 == 0 {
            let _ = sqlx::query("DELETE FROM sch_sync.refresh_tokens WHERE expires_at < NOW() AND revoked = TRUE")
                .execute(&state.pg)
                .await;
            let _ = sqlx::query("DELETE FROM api_share_tokens WHERE is_used = TRUE OR created_at < NOW() - INTERVAL '7 days'")
                .execute(&state.pg)
                .await;
        }
    }
}
