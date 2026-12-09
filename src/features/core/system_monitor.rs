use axum::{extract::{Path, State}, http::StatusCode, response::IntoResponse, Json};
use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sysinfo::{Disks, System};
use uuid::Uuid;
use super::notifications::send_notification_to_channels;
use crate::features::AppState;

// â”€â”€ System Monitor & Alert Schedules â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

#[derive(Clone, Debug, Serialize, Deserialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct SystemAlertScheduleDto {
    #[serde(default)]
    pub id: String,
    pub name: String,
    #[serde(default = "def_all_disk")]
    pub target_disk: String,
    #[serde(default = "def_70")]
    pub disk_threshold_percent: i32,
    #[serde(default = "def_80")]
    pub ram_threshold_percent: i32,
    #[serde(default = "def_true")]
    pub check_disk: bool,
    #[serde(default = "def_true")]
    pub check_ram: bool,
    #[serde(default = "def_cron5")]
    pub cron_expression: String,
    pub channel_ids: Option<String>,
    #[serde(rename = "active", alias = "isActive", default = "def_true")]
    #[sqlx(rename = "is_active")]
    pub is_active: bool,
    #[serde(default = "def_30")]
    pub cooldown_minutes: i32,
    pub last_run: Option<NaiveDateTime>,
    pub last_status: Option<String>,
    pub last_alert_time: Option<NaiveDateTime>,
    pub created_at: Option<NaiveDateTime>,
}

fn def_all_disk() -> String {
    "all".to_string()
}
fn def_70() -> i32 {
    70
}
fn def_80() -> i32 {
    80
}
fn def_30() -> i32 {
    30
}
fn def_true() -> bool {
    true
}
fn def_cron5() -> String {
    "0 */5 * * * *".to_string()
}

pub fn collect_system_metrics() -> Value {
    let mut sys = System::new_all();
    sys.refresh_all();
    let disks = Disks::new_with_refreshed_list();

    let total_mem = sys.total_memory();
    let used_mem = sys.used_memory();
    let free_mem = sys.free_memory();
    let avail_mem = sys.available_memory();
    let mem_pct = if total_mem > 0 {
        (used_mem as f64 / total_mem as f64) * 100.0
    } else {
        0.0
    };
    let swap_total = sys.total_swap();
    let swap_used = sys.used_swap();
    let swap_pct = if swap_total > 0 {
        (swap_used as f64 / swap_total as f64) * 100.0
    } else {
        0.0
    };
    let load = System::load_average();

    let mut disk_by_mount: std::collections::BTreeMap<String, (String, u64, u64, u64, f64)> =
        std::collections::BTreeMap::new();

    for d in disks.iter() {
        let fs = d.name().to_string_lossy().to_string();
        let raw_mount = d.mount_point().to_string_lossy().to_string();

        // Skip Docker internal overlayfs snapshots & container bind-mount files
        if raw_mount.contains("/var/lib/docker/rootfs")
            || raw_mount.contains("/containerd/io.containerd")
            || fs.eq_ignore_ascii_case("overlay")
            || raw_mount.starts_with("/app/")
            || raw_mount == "/etc/hostname"
            || raw_mount == "/etc/hosts"
            || raw_mount == "/etc/resolv.conf"
            || raw_mount == "/etc/timezone"
            || raw_mount.starts_with("/usr/share/zoneinfo")
        {
            continue;
        }

        // Normalize /host mounts back to original host mount points
        let mount = if raw_mount == "/host" {
            "/".to_string()
        } else if let Some(stripped) = raw_mount.strip_prefix("/host/") {
            format!("/{stripped}")
        } else {
            raw_mount
        };

        let is_relevant = fs.starts_with("/dev/")
            || mount == "/"
            || fs.contains("sda")
            || fs.contains("vda")
            || fs.contains("vdb")
            || fs.contains("vdc")
            || fs.contains("nvme");

        if !is_relevant {
            continue;
        }

        let tot = d.total_space();
        let avail = d.available_space();
        let used = tot.saturating_sub(avail);
        let pct = if tot > 0 {
            (used as f64 / tot as f64) * 100.0
        } else {
            0.0
        };

        let prefer_new = match disk_by_mount.get(&mount) {
            None => true,
            Some((existing_fs, _, _, _, _)) => {
                fs.starts_with("/dev/") && !existing_fs.starts_with("/dev/")
            }
        };
        if prefer_new {
            disk_by_mount.insert(mount, (fs, tot, used, avail, pct));
        }
    }

    let disk_list: Vec<Value> = disk_by_mount
        .into_iter()
        .map(|(mount, (fs, tot, used, avail, pct))| {
            let is_primary = mount == "/" || fs.contains("sda2") || fs.contains("vda2");
            json!({
                "filesystem": fs,
                "mount": mount,
                "totalBytes": tot,
                "usedBytes": used,
                "freeBytes": avail,
                "usagePercent": (pct * 100.0).round() / 100.0,
                "targetMatch": is_primary
            })
        })
        .collect();

    json!({
        "hostName": System::host_name().unwrap_or_else(|| "darkosync-rust".to_string()),
        "osName": System::long_os_version().unwrap_or_else(|| "Linux".to_string()),
        "cpuCores": sys.cpus().len(),
        "cpuUsagePercent": (sys.global_cpu_usage() as f64 * 100.0).round() / 100.0,
        "systemLoad1m": load.one,
        "systemLoad5m": load.five,
        "systemLoad15m": load.fifteen,
        "uptimeSeconds": System::uptime(),
        "memory": {
            "totalBytes": total_mem,
            "usedBytes": used_mem,
            "freeBytes": free_mem,
            "availableBytes": avail_mem,
            "usagePercent": (mem_pct * 100.0).round() / 100.0,
            "swapTotalBytes": swap_total,
            "swapUsedBytes": swap_used,
            "swapUsagePercent": (swap_pct * 100.0).round() / 100.0
        },
        "disks": disk_list
    })
}

pub(super) async fn system_metrics() -> impl IntoResponse {
    Json(collect_system_metrics())
}

pub(super) async fn list_system_alerts(State(state): State<AppState>) -> impl IntoResponse {
    match sqlx::query_as::<_, SystemAlertScheduleDto>(
        "SELECT id, name, target_disk, disk_threshold_percent, ram_threshold_percent, check_disk, check_ram, cron_expression, channel_ids, is_active, cooldown_minutes, last_run, last_status, last_alert_time, created_at FROM system_alert_schedules ORDER BY created_at DESC",
    )
    .fetch_all(&state.pg)
    .await
    {
        Ok(rows) => (StatusCode::OK, Json(json!(rows))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn get_system_alert(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    match sqlx::query_as::<_, SystemAlertScheduleDto>(
        "SELECT id, name, target_disk, disk_threshold_percent, ram_threshold_percent, check_disk, check_ram, cron_expression, channel_ids, is_active, cooldown_minutes, last_run, last_status, last_alert_time, created_at FROM system_alert_schedules WHERE id = $1",
    )
    .bind(&id)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(row)) => (StatusCode::OK, Json(json!(row))),
        Ok(None) => (StatusCode::NOT_FOUND, Json(json!({ "error": "Not found" }))),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn create_system_alert(
    State(state): State<AppState>,
    Json(mut body): Json<SystemAlertScheduleDto>,
) -> impl IntoResponse {
    if body.id.trim().is_empty() {
        body.id = Uuid::new_v4().to_string();
    }
    match sqlx::query_as::<_, SystemAlertScheduleDto>(
        r#"
        INSERT INTO system_alert_schedules
            (id, name, target_disk, disk_threshold_percent, ram_threshold_percent, check_disk, check_ram, cron_expression, channel_ids, is_active, cooldown_minutes)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
        RETURNING id, name, target_disk, disk_threshold_percent, ram_threshold_percent, check_disk, check_ram, cron_expression, channel_ids, is_active, cooldown_minutes, last_run, last_status, last_alert_time, created_at
        "#,
    )
    .bind(&body.id)
    .bind(&body.name)
    .bind(&body.target_disk)
    .bind(body.disk_threshold_percent)
    .bind(body.ram_threshold_percent)
    .bind(body.check_disk)
    .bind(body.check_ram)
    .bind(&body.cron_expression)
    .bind(&body.channel_ids)
    .bind(body.is_active)
    .bind(body.cooldown_minutes)
    .fetch_one(&state.pg)
    .await
    {
        Ok(saved) => (StatusCode::OK, Json(json!(saved))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn update_system_alert(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<SystemAlertScheduleDto>,
) -> impl IntoResponse {
    match sqlx::query_as::<_, SystemAlertScheduleDto>(
        r#"
        UPDATE system_alert_schedules
        SET name=$2, target_disk=$3, disk_threshold_percent=$4, ram_threshold_percent=$5,
            check_disk=$6, check_ram=$7, cron_expression=$8, channel_ids=$9, is_active=$10, cooldown_minutes=$11
        WHERE id=$1
        RETURNING id, name, target_disk, disk_threshold_percent, ram_threshold_percent, check_disk, check_ram, cron_expression, channel_ids, is_active, cooldown_minutes, last_run, last_status, last_alert_time, created_at
        "#,
    )
    .bind(&id)
    .bind(&body.name)
    .bind(&body.target_disk)
    .bind(body.disk_threshold_percent)
    .bind(body.ram_threshold_percent)
    .bind(body.check_disk)
    .bind(body.check_ram)
    .bind(&body.cron_expression)
    .bind(&body.channel_ids)
    .bind(body.is_active)
    .bind(body.cooldown_minutes)
    .fetch_one(&state.pg)
    .await
    {
        Ok(saved) => (StatusCode::OK, Json(json!(saved))),
        Err(e) => (StatusCode::BAD_REQUEST, Json(json!({ "error": e.to_string() }))),
    }
}

pub(super) async fn toggle_system_alert(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    let active = body.get("active").and_then(|v| v.as_bool()).unwrap_or(true);
    let _ = sqlx::query("UPDATE system_alert_schedules SET is_active = $2 WHERE id = $1")
        .bind(&id)
        .bind(active)
        .execute(&state.pg)
        .await;
    StatusCode::OK
}

pub(super) async fn delete_system_alert(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let _ = sqlx::query("DELETE FROM system_alert_schedules WHERE id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await;
    StatusCode::OK
}

fn format_bytes_human(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    const TB: f64 = GB * 1024.0;
    let b = bytes as f64;
    if b >= TB {
        format!("{:.2} TB", b / TB)
    } else if b >= GB {
        format!("{:.2} GB", b / GB)
    } else if b >= MB {
        format!("{:.1} MB", b / MB)
    } else if b >= KB {
        format!("{:.1} KB", b / KB)
    } else {
        format!("{bytes} B")
    }
}

pub fn evaluate_and_format_system_alert(
    rule_name: &str,
    target_disk: &str,
    disk_thresh: f64,
    ram_thresh: f64,
    check_disk: bool,
    check_ram: bool,
    metrics: &Value,
    force_send: bool,
) -> Option<(String, String)> {
    let esc = crate::features::core::notifications::escape_html;
    let ram_pct = metrics["memory"]["usagePercent"].as_f64().unwrap_or(0.0);
    let ram_used = metrics["memory"]["usedBytes"]
        .as_u64()
        .map(format_bytes_human)
        .unwrap_or_else(|| "-".to_string());
    let ram_total = metrics["memory"]["totalBytes"]
        .as_u64()
        .map(format_bytes_human)
        .unwrap_or_else(|| "-".to_string());
    let cpu_pct = metrics["cpuUsagePercent"]
        .as_f64()
        .or_else(|| metrics["cpu"]["usagePercent"].as_f64())
        .unwrap_or(0.0);
    let host = metrics["hostName"].as_str().unwrap_or("-");

    let disks = metrics["disks"].as_array().cloned().unwrap_or_default();
    let td_clean = target_disk.trim().to_ascii_lowercase();
    let match_all = td_clean.is_empty() || td_clean == "all" || td_clean == "semua";
    let is_root_alias = matches!(td_clean.as_str(), "/" | "root" | "sda2" | "vda2" | "sda" | "vda");
    let mut matched_disks: Vec<&Value> = if match_all {
        disks.iter().collect()
    } else {
        disks
            .iter()
            .filter(|d| {
                let fs = d["filesystem"].as_str().unwrap_or("").to_ascii_lowercase();
                let mp = d["mount"]
                    .as_str()
                    .or_else(|| d["mountPoint"].as_str())
                    .unwrap_or("")
                    .to_ascii_lowercase();
                let tmatch = d["targetMatch"].as_bool().unwrap_or(false);
                fs.contains(&td_clean)
                    || mp == td_clean
                    || (is_root_alias && (mp == "/" || tmatch))
            })
            .collect()
    };
    if matched_disks.is_empty() {
        matched_disks = disks.iter().collect();
    }

    let over_ram = check_ram && ram_pct >= ram_thresh;
    let mut over_disk = false;
    let mut reasons_html = Vec::new();
    let mut reasons_md = Vec::new();

    if over_ram {
        reasons_html.push(format!("• <b>RAM Usage:</b> <b>{ram_pct:.1}%</b> (Threshold: {ram_thresh:.0}%, {ram_used} / {ram_total})"));
        reasons_md.push(format!("• **RAM Usage:** **{ram_pct:.1}%** (Threshold: {ram_thresh:.0}%, {ram_used} / {ram_total})"));
    }
    if check_disk {
        for d in &matched_disks {
            let dp = d["usagePercent"].as_f64().unwrap_or(0.0);
            if dp >= disk_thresh {
                over_disk = true;
                let mp = d["mount"]
                    .as_str()
                    .or_else(|| d["mountPoint"].as_str())
                    .unwrap_or("/");
                let free_h = d["freeBytes"]
                    .as_u64()
                    .map(format_bytes_human)
                    .unwrap_or_else(|| "-".to_string());
                reasons_html.push(format!("• <b>Disk <code>{}</code>:</b> <b>{dp:.1}%</b> (Threshold: {disk_thresh:.0}%, Free: {free_h})", esc(mp)));
                reasons_md.push(format!("• **Disk `{}`:** **{dp:.1}%** (Threshold: {disk_thresh:.0}%, Free: {free_h})", mp));
            }
        }
    }

    let is_critical = over_ram || over_disk;
    if !force_send && !is_critical {
        return None;
    }

    let (hdr_html, hdr_md) = if force_send && !is_critical {
        ("🧪 <b>[TEST NOTIFICATION] SYSTEM MONITOR ALERT</b>", "🧪 **[TEST] SYSTEM MONITOR ALERT**")
    } else if is_critical {
        ("🚨 <b>[ALERT] SYSTEM RESOURCE CRITICAL WARNING!</b>", "🚨 **[CRITICAL ALERT] SYSTEM RESOURCE WARNING!**")
    } else {
        ("ℹ️ <b>[STATUS] SYSTEM HEALTH REPORT</b>", "ℹ️ **[STATUS] SYSTEM HEALTH REPORT**")
    };

    let now_wib = (chrono::Utc::now() + chrono::Duration::hours(7)).format("%Y-%m-%d %H:%M:%S WIB").to_string();
    let detail_html = if reasons_html.is_empty() { "Semua metrik berada di bawah ambang batas.".to_string() } else { reasons_html.join("\n") };
    let detail_md = if reasons_md.is_empty() { "Semua metrik berada di bawah ambang batas.".to_string() } else { reasons_md.join("\n") };

    let mut disk_html = Vec::new();
    let mut disk_md = Vec::new();
    let summary_disks: Vec<&Value> = if matched_disks.is_empty() { disks.iter().collect() } else { matched_disks };
    for d in &summary_disks {
        let fs = d["filesystem"].as_str().unwrap_or("-");
        let mp = d["mount"]
            .as_str()
            .or_else(|| d["mountPoint"].as_str())
            .unwrap_or("-");
        let dp = d["usagePercent"].as_f64().unwrap_or(0.0);
        let free_h = d["freeBytes"]
            .as_u64()
            .map(format_bytes_human)
            .unwrap_or_else(|| "-".to_string());
        disk_html.push(format!("  • <code>{}</code> ({}) : <b>{dp:.1}%</b> (Free: {free_h})", esc(mp), esc(fs)));
        disk_md.push(format!("  • `{mp}` ({fs}) : **{dp:.1}%** (Free: {free_h})"));
    }

    let cpu_line_html = if cpu_pct > 0.0 { format!("\n  • CPU Usage: <b>{cpu_pct:.1}%</b>") } else { String::new() };
    let cpu_line_md = if cpu_pct > 0.0 { format!("\n  • CPU Usage: **{cpu_pct:.1}%**") } else { String::new() };

    let html = format!(
        "{hdr_html}\n\n<b>Rule:</b> {}\n<b>Server Host:</b> <code>{}</code>\n<b>Waktu:</b> {now_wib}\n\n<b>Detail Peringatan:</b>\n{detail_html}\n\n<b>📊 Ringkasan Metrik Saat Ini:</b>\n  • RAM: <b>{ram_pct:.1}%</b> ({ram_used} / {ram_total}){cpu_line_html}\n\n<b>💾 Ringkasan Partisi Disk:</b>\n{}",
        esc(rule_name), esc(host), disk_html.join("\n")
    );
    let md = format!(
        "{hdr_md}\n\n**Rule:** {rule_name}\n**Server Host:** `{host}`\n**Waktu:** {now_wib}\n\n**Detail Peringatan:**\n{detail_md}\n\n**📊 Metrik Server:**\n  • RAM: **{ram_pct:.1}%** ({ram_used} / {ram_total}){cpu_line_md}\n\n**💾 Partisi Disk:**\n{}",
        disk_md.join("\n")
    );
    Some((html, md))
}

pub(super) async fn test_system_alert(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let row = match sqlx::query_as::<_, SystemAlertScheduleDto>(
        "SELECT id, name, target_disk, disk_threshold_percent, ram_threshold_percent, check_disk, check_ram, cron_expression, channel_ids, is_active, cooldown_minutes, last_run, last_status, last_alert_time, created_at FROM system_alert_schedules WHERE id = $1",
    )
    .bind(&id)
    .fetch_optional(&state.pg)
    .await
    {
        Ok(Some(r)) => r,
        _ => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "success": false, "error": "Schedule not found" })),
            )
        }
    };
    let metrics = collect_system_metrics();
    let (html, md) = evaluate_and_format_system_alert(
        &row.name,
        &row.target_disk,
        row.disk_threshold_percent as f64,
        row.ram_threshold_percent as f64,
        row.check_disk,
        row.check_ram,
        &metrics,
        true,
    )
    .unwrap_or_default();
    let cids = row.channel_ids.unwrap_or_default();
    match send_notification_to_channels(&state.pg, &state.http, &cids, &html, &md).await {
        Ok(_) => (
            StatusCode::OK,
            Json(json!({ "success": true, "message": "Test alert notification sent successfully!" })),
        ),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "error": e })),
        ),
    }
}

