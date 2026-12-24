use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post, put},
    Json, Router,
};
use futures_util::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use tokio::process::Command;
use tokio::sync::Mutex;
use uuid::Uuid;

use super::admin::find_profile;
use crate::features::AppState;
use crate::infra::s3_service::{is_supported_key, normalize_folder_prefix};

static RUNNING_SYNC_JOBS: OnceLock<Mutex<HashMap<String, Arc<AtomicBool>>>> = OnceLock::new();

fn running_jobs_map() -> &'static Mutex<HashMap<String, Arc<AtomicBool>>> {
    RUNNING_SYNC_JOBS.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/s3/sync-jobs", get(list_sync_jobs).post(create_sync_job))
        .route("/api/s3/sync-jobs/test", post(test_sync_connection))
        .route("/api/s3/sync-jobs/:id", put(update_sync_job).delete(delete_sync_job))
        .route("/api/s3/sync-jobs/:id/run", post(trigger_sync_job))
        .route("/api/s3/sync-jobs/:id/pause", post(pause_sync_job))
        .route("/api/s3/sync-jobs/:id/logs", get(get_sync_job_logs))
}

#[derive(Serialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct S3SyncJobDto {
    pub id: String,
    pub name: String,
    pub profile_id: String,
    pub bucket: String,
    pub base_prefix: String,
    pub ssh_host: String,
    pub ssh_port: i32,
    pub ssh_username: String,
    pub ssh_password: String,
    pub ssh_key_file: String,
    pub has_password: bool,
    pub has_key_file: bool,
    pub source_path: String,
    pub allowed_extensions: String,
    pub concurrency: i32,
    pub overwrite: bool,
    pub cron_expression: String,
    pub is_active: bool,
    pub status: String,
    pub total_files: i64,
    pub uploaded_count: i64,
    pub skipped_count: i64,
    pub failed_count: i64,
    pub last_message: String,
    pub last_run_at: Option<chrono::NaiveDateTime>,
    pub created_at: Option<chrono::NaiveDateTime>,
    pub updated_at: Option<chrono::NaiveDateTime>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncJobInput {
    pub name: Option<String>,
    pub profile_id: Option<String>,
    pub bucket: Option<String>,
    pub base_prefix: Option<String>,
    pub ssh_host: Option<String>,
    pub ssh_port: Option<i32>,
    pub ssh_username: Option<String>,
    pub ssh_password: Option<String>,
    pub ssh_key_file: Option<String>,
    pub source_path: Option<String>,
    pub allowed_extensions: Option<String>,
    pub concurrency: Option<i32>,
    pub overwrite: Option<bool>,
    pub cron_expression: Option<String>,
    pub is_active: Option<bool>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct RunInput {
    #[serde(default)]
    retry_failed: bool,
}

#[derive(Clone)]
struct SshTarget {
    host: String,
    port: i32,
    username: String,
    password: String,
    key_file: String,
}

fn sanitize_job(mut j: S3SyncJobDto) -> S3SyncJobDto {
    j.has_password = !j.ssh_password.is_empty();
    j.has_key_file = !j.ssh_key_file.is_empty();
    if j.has_password {
        j.ssh_password = "********".to_string();
    }
    if j.has_key_file {
        j.ssh_key_file = "********".to_string();
    }
    j
}

fn posix_shell_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

fn matches_extension_filter(rel_path: &str, filter_raw: &str) -> bool {
    let trimmed = filter_raw.trim();
    if trimmed == "*" {
        return true;
    }
    if trimmed.is_empty() {
        return is_supported_key(rel_path);
    }
    let ext = rel_path.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    if ext.is_empty() || ext.len() >= rel_path.len() {
        return false;
    }
    trimmed
        .split(',')
        .map(|s| s.trim().trim_start_matches('.').to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .any(|allowed| allowed == ext)
}

async fn prepare_ssh_key_file(job_id: &str, key_content: &str) -> Result<Option<PathBuf>, String> {
    if key_content.trim().is_empty() {
        return Ok(None);
    }
    let clean_id: String = job_id.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-').collect();
    let key_path = std::env::temp_dir().join(format!("ds_s3sync_key_{clean_id}.pem"));
    let body = if key_content.ends_with('\n') {
        key_content.to_string()
    } else {
        format!("{key_content}\n")
    };
    tokio::fs::write(&key_path, body)
        .await
        .map_err(|e| format!("Gagal menulis SSH key: {e}"))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&key_path, std::fs::Permissions::from_mode(0o600));
    }
    Ok(Some(key_path))
}

fn build_ssh_base_args(
    target: &SshTarget,
    ctrl_path: Option<&str>,
    key_path: Option<&PathBuf>,
) -> Vec<String> {
    let mut args = vec![
        "-o".to_string(),
        "StrictHostKeyChecking=no".to_string(),
        "-o".to_string(),
        "UserKnownHostsFile=/dev/null".to_string(),
        "-o".to_string(),
        "ConnectTimeout=15".to_string(),
        "-o".to_string(),
        "ServerAliveInterval=15".to_string(),
        "-o".to_string(),
        "ServerAliveCountMax=3".to_string(),
        "-o".to_string(),
        "LogLevel=ERROR".to_string(),
        "-p".to_string(),
        target.port.clamp(1, 65535).to_string(),
    ];
    if let Some(cp) = ctrl_path {
        args.extend([
            "-o".to_string(),
            "ControlMaster=auto".to_string(),
            "-o".to_string(),
            format!("ControlPath={cp}"),
            "-o".to_string(),
            "ControlPersist=90".to_string(),
        ]);
    }
    if let Some(kp) = key_path {
        args.extend([
            "-o".to_string(),
            "BatchMode=yes".to_string(),
            "-i".to_string(),
            kp.to_string_lossy().to_string(),
        ]);
    } else if target.password.trim().is_empty() {
        args.extend(["-o".to_string(), "BatchMode=yes".to_string()]);
    }
    args.push(format!("{}@{}", target.username.trim(), target.host.trim()));
    args
}

async fn run_ssh_bytes(
    target: &SshTarget,
    ctrl_path: Option<&str>,
    key_path: Option<&PathBuf>,
    remote_cmd: &str,
) -> Result<Vec<u8>, String> {
    let mut ssh_args = build_ssh_base_args(target, ctrl_path, key_path);
    ssh_args.push(remote_cmd.to_string());

    let output = if key_path.is_none() && !target.password.trim().is_empty() {
        let mut cmd = Command::new("sshpass");
        cmd.arg("-e")
            .arg("ssh")
            .args(&ssh_args)
            .env("SSHPASS", &target.password)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        cmd.output()
            .await
            .map_err(|e| format!("Gagal menjalankan sshpass/ssh: {e}"))?
    } else {
        let mut cmd = Command::new("ssh");
        cmd.args(&ssh_args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        cmd.output()
            .await
            .map_err(|e| format!("Gagal menjalankan ssh: {e}"))?
    };

    if !output.status.success() {
        let err_txt = String::from_utf8_lossy(&output.stderr).trim().to_string();
        return Err(if err_txt.is_empty() {
            format!("SSH keluar dengan kode {:?}", output.status.code())
        } else {
            err_txt
        });
    }
    Ok(output.stdout)
}

async fn close_ssh_master(target: &SshTarget, ctrl_path: &str, key_path: Option<&PathBuf>) {
    let dest = format!("{}@{}", target.username.trim(), target.host.trim());
    let _ = Command::new("ssh")
        .args(["-O", "exit", "-o", &format!("ControlPath={ctrl_path}"), &dest])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .await;
    if let Some(kp) = key_path {
        let _ = tokio::fs::remove_file(kp).await;
    }
}

async fn list_sync_jobs(State(state): State<AppState>) -> impl IntoResponse {
    let rows = sqlx::query_as::<_, S3SyncJobDto>(
        r#"
        SELECT id, name, profile_id, bucket, base_prefix,
               ssh_host, ssh_port, ssh_username, ssh_password, ssh_key_file,
               (ssh_password <> '') AS has_password,
               (ssh_key_file <> '') AS has_key_file,
               source_path, allowed_extensions, concurrency, overwrite,
               cron_expression, is_active, status,
               total_files, uploaded_count, skipped_count, failed_count,
               last_message, last_run_at, created_at, updated_at
        FROM s3_sync_jobs
        ORDER BY created_at DESC
        "#,
    )
    .fetch_all(&state.pg)
    .await;

    match rows {
        Ok(list) => {
            let clean: Vec<S3SyncJobDto> = list.into_iter().map(sanitize_job).collect();
            (StatusCode::OK, Json(serde_json::json!(clean)))
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn find_sync_job(pg: &sqlx::PgPool, id: &str) -> Result<S3SyncJobDto, String> {
    sqlx::query_as::<_, S3SyncJobDto>(
        r#"
        SELECT id, name, profile_id, bucket, base_prefix,
               ssh_host, ssh_port, ssh_username, ssh_password, ssh_key_file,
               (ssh_password <> '') AS has_password,
               (ssh_key_file <> '') AS has_key_file,
               source_path, allowed_extensions, concurrency, overwrite,
               cron_expression, is_active, status,
               total_files, uploaded_count, skipped_count, failed_count,
               last_message, last_run_at, created_at, updated_at
        FROM s3_sync_jobs
        WHERE id = $1
        "#,
    )
    .bind(id)
    .fetch_optional(pg)
    .await
    .map_err(|e| e.to_string())?
    .ok_or_else(|| format!("Sync job tidak ditemukan: {id}"))
}

async fn create_sync_job(
    State(state): State<AppState>,
    Json(input): Json<SyncJobInput>,
) -> impl IntoResponse {
    let id = Uuid::new_v4().to_string();
    let name = input.name.unwrap_or_default().trim().to_string();
    let profile_id = input.profile_id.unwrap_or_default().trim().to_string();
    let bucket = input.bucket.unwrap_or_default().trim().to_string();
    let base_prefix = normalize_folder_prefix(input.base_prefix.as_deref().unwrap_or(""));
    let ssh_host = input.ssh_host.unwrap_or_default().trim().to_string();
    let ssh_port = input.ssh_port.unwrap_or(22).clamp(1, 65535);
    let ssh_username = input.ssh_username.unwrap_or_default().trim().to_string();
    let ssh_password = input.ssh_password.unwrap_or_default();
    let ssh_key_file = input.ssh_key_file.unwrap_or_default();
    let source_path = input.source_path.unwrap_or_default().trim().to_string();
    let allowed_extensions = input.allowed_extensions.unwrap_or_default().trim().to_string();
    let concurrency = input.concurrency.unwrap_or(6).clamp(1, 20);
    let overwrite = input.overwrite.unwrap_or(false);
    let cron_expression = input.cron_expression.unwrap_or_default().trim().to_string();
    let is_active = input.is_active.unwrap_or(false);

    if name.is_empty() || profile_id.is_empty() || bucket.is_empty() || ssh_host.is_empty() || ssh_username.is_empty() || source_path.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": "Nama, S3 Profile, Bucket, SSH Host, Username, dan Folder Sumber wajib diisi." })),
        );
    }

    let res = sqlx::query(
        r#"
        INSERT INTO s3_sync_jobs (
            id, name, profile_id, bucket, base_prefix,
            ssh_host, ssh_port, ssh_username, ssh_password, ssh_key_file,
            source_path, allowed_extensions, concurrency, overwrite,
            cron_expression, is_active, status
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,'IDLE')
        "#,
    )
    .bind(&id)
    .bind(&name)
    .bind(&profile_id)
    .bind(&bucket)
    .bind(&base_prefix)
    .bind(&ssh_host)
    .bind(ssh_port)
    .bind(&ssh_username)
    .bind(&ssh_password)
    .bind(&ssh_key_file)
    .bind(&source_path)
    .bind(&allowed_extensions)
    .bind(concurrency)
    .bind(overwrite)
    .bind(&cron_expression)
    .bind(is_active)
    .execute(&state.pg)
    .await;

    match res {
        Ok(_) => match find_sync_job(&state.pg, &id).await {
            Ok(j) => (StatusCode::OK, Json(serde_json::json!(sanitize_job(j)))),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": e }))),
        },
        Err(e) => (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "error": e.to_string() }))),
    }
}

async fn update_sync_job(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(input): Json<SyncJobInput>,
) -> impl IntoResponse {
    let existing = match find_sync_job(&state.pg, &id).await {
        Ok(j) => j,
        Err(e) => return (StatusCode::NOT_FOUND, Json(serde_json::json!({ "error": e }))),
    };

    let name = input.name.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).unwrap_or(existing.name);
    let profile_id = input.profile_id.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).unwrap_or(existing.profile_id);
    let bucket = input.bucket.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).unwrap_or(existing.bucket);
    let base_prefix = input
        .base_prefix
        .map(|s| normalize_folder_prefix(&s))
        .unwrap_or(existing.base_prefix);
    let ssh_host = input.ssh_host.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).unwrap_or(existing.ssh_host);
    let ssh_port = input.ssh_port.unwrap_or(existing.ssh_port).clamp(1, 65535);
    let ssh_username = input.ssh_username.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).unwrap_or(existing.ssh_username);
    let ssh_password = match input.ssh_password {
        Some(p) if p.trim() != "********" => p,
        _ => existing.ssh_password,
    };
    let ssh_key_file = match input.ssh_key_file {
        Some(k) if k.trim() != "********" => k,
        _ => existing.ssh_key_file,
    };
    let source_path = input.source_path.map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).unwrap_or(existing.source_path);
    let allowed_extensions = input.allowed_extensions.map(|s| s.trim().to_string()).unwrap_or(existing.allowed_extensions);
    let concurrency = input.concurrency.unwrap_or(existing.concurrency).clamp(1, 20);
    let overwrite = input.overwrite.unwrap_or(existing.overwrite);
    let cron_expression = input.cron_expression.map(|s| s.trim().to_string()).unwrap_or(existing.cron_expression);
    let is_active = input.is_active.unwrap_or(existing.is_active);

    let res = sqlx::query(
        r#"
        UPDATE s3_sync_jobs
        SET name = $1, profile_id = $2, bucket = $3, base_prefix = $4,
            ssh_host = $5, ssh_port = $6, ssh_username = $7, ssh_password = $8, ssh_key_file = $9,
            source_path = $10, allowed_extensions = $11, concurrency = $12, overwrite = $13,
            cron_expression = $14, is_active = $15, updated_at = CURRENT_TIMESTAMP
        WHERE id = $16
        "#,
    )
    .bind(&name)
    .bind(&profile_id)
    .bind(&bucket)
    .bind(&base_prefix)
    .bind(&ssh_host)
    .bind(ssh_port)
    .bind(&ssh_username)
    .bind(&ssh_password)
    .bind(&ssh_key_file)
    .bind(&source_path)
    .bind(&allowed_extensions)
    .bind(concurrency)
    .bind(overwrite)
    .bind(&cron_expression)
    .bind(is_active)
    .bind(&id)
    .execute(&state.pg)
    .await;

    match res {
        Ok(_) => match find_sync_job(&state.pg, &id).await {
            Ok(j) => (StatusCode::OK, Json(serde_json::json!(sanitize_job(j)))),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": e }))),
        },
        Err(e) => (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "error": e.to_string() }))),
    }
}

async fn delete_sync_job(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    if let Some(flag) = running_jobs_map().lock().await.get(&id).cloned() {
        flag.store(true, Ordering::Relaxed);
    }
    let _ = sqlx::query("DELETE FROM s3_sync_checkpoints WHERE job_id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await;
    let _ = sqlx::query("DELETE FROM s3_sync_jobs WHERE id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await;
    (StatusCode::OK, Json(serde_json::json!({ "success": true })))
}

async fn test_sync_connection(
    State(state): State<AppState>,
    Json(input): Json<SyncJobInput>,
) -> impl IntoResponse {
    let mut pw = input.ssh_password.unwrap_or_default();
    let mut kf = input.ssh_key_file.unwrap_or_default();
    if (pw.trim() == "********" || kf.trim() == "********")
        && input.name.as_deref().is_some()
    {
        // Optionally passed job id inside profile_id or base_prefix? Not needed if frontend passes id via separate field,
        // so keep fallback clean if masked values are not used.
        if pw.trim() == "********" {
            pw.clear();
        }
        if kf.trim() == "********" {
            kf.clear();
        }
    }
    let _ = &state;
    let target = SshTarget {
        host: input.ssh_host.unwrap_or_default().trim().to_string(),
        port: input.ssh_port.unwrap_or(22).clamp(1, 65535),
        username: input.ssh_username.unwrap_or_default().trim().to_string(),
        password: pw,
        key_file: kf,
    };
    let src_path = input.source_path.unwrap_or_default().trim().to_string();
    if target.host.is_empty() || target.username.is_empty() || src_path.is_empty() {
        return (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "success": false, "error": "SSH Host, Username, dan Folder Sumber wajib diisi." })),
        );
    }

    let test_id = format!("test_{}", Uuid::new_v4().simple());
    let key_path = match prepare_ssh_key_file(&test_id, &target.key_file).await {
        Ok(p) => p,
        Err(e) => return (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "success": false, "error": e }))),
    };

    let q_src = posix_shell_quote(&src_path);
    let remote_cmd = format!(
        "if [ ! -d {q_src} ]; then echo '__MISSING_DIR__'; exit 2; fi; find {q_src} -type f | wc -l; find {q_src} -type f -printf '%P\\n' | head -n 5"
    );
    let res = run_ssh_bytes(&target, None, key_path.as_ref(), &remote_cmd).await;
    if let Some(kp) = &key_path {
        let _ = tokio::fs::remove_file(kp).await;
    }

    match res {
        Ok(out) => {
            let text = String::from_utf8_lossy(&out);
            let mut lines = text.lines().map(str::trim).filter(|s| !s.is_empty());
            let total_files: i64 = lines.next().and_then(|s| s.parse().ok()).unwrap_or(0);
            let sample: Vec<&str> = lines.collect();
            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "success": true,
                    "totalFiles": total_files,
                    "sampleFiles": sample
                })),
            )
        }
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "success": false, "error": e })),
        ),
    }
}

async fn trigger_sync_job(
    State(state): State<AppState>,
    Path(id): Path<String>,
    body: Option<Json<RunInput>>,
) -> impl IntoResponse {
    if find_sync_job(&state.pg, &id).await.is_err() {
        return (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "Sync job tidak ditemukan." })),
        );
    }
    let retry_failed = body.map(|b| b.retry_failed).unwrap_or(false);
    {
        let map = running_jobs_map().lock().await;
        if map.contains_key(&id) {
            return (
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": "Sync job ini sedang berjalan di background." })),
            );
        }
    }
    let st = state.clone();
    let jid = id.clone();
    tokio::spawn(async move {
        run_s3_sync_job(st, jid, retry_failed).await;
    });
    (
        StatusCode::OK,
        Json(serde_json::json!({ "success": true, "message": "Sync dimulai di background." })),
    )
}

async fn pause_sync_job(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    if let Some(flag) = running_jobs_map().lock().await.get(&id).cloned() {
        flag.store(true, Ordering::Relaxed);
        let _ = sqlx::query("UPDATE s3_sync_jobs SET last_message = 'Menghentikan worker secara aman...' WHERE id = $1")
            .bind(&id)
            .execute(&state.pg)
            .await;
        return (
            StatusCode::OK,
            Json(serde_json::json!({ "success": true, "message": "Permintaan pause dikirim." })),
        );
    }
    let _ = sqlx::query("UPDATE s3_sync_jobs SET status = 'PAUSED', updated_at = CURRENT_TIMESTAMP WHERE id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await;
    (
        StatusCode::OK,
        Json(serde_json::json!({ "success": true, "message": "Job diset PAUSED." })),
    )
}

async fn get_sync_job_logs(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let rows = sqlx::query(
        r#"
        SELECT rel_path, file_size, s3_key, status, error_message, updated_at
        FROM s3_sync_checkpoints
        WHERE job_id = $1 AND status IN ('FAILED', 'UPLOADED', 'SKIPPED')
        ORDER BY CASE WHEN status = 'FAILED' THEN 0 ELSE 1 END, updated_at DESC
        LIMIT 100
        "#,
    )
    .bind(&id)
    .fetch_all(&state.pg)
    .await;

    match rows {
        Ok(list) => {
            let out: Vec<serde_json::Value> = list
                .into_iter()
                .map(|r| {
                    serde_json::json!({
                        "relPath": r.try_get::<String, _>("rel_path").unwrap_or_default(),
                        "fileSize": r.try_get::<i64, _>("file_size").unwrap_or(0),
                        "s3Key": r.try_get::<String, _>("s3_key").unwrap_or_default(),
                        "status": r.try_get::<String, _>("status").unwrap_or_default(),
                        "errorMessage": r.try_get::<String, _>("error_message").unwrap_or_default(),
                        "updatedAt": r.try_get::<Option<chrono::NaiveDateTime>, _>("updated_at").ok().flatten(),
                    })
                })
                .collect();
            (StatusCode::OK, Json(serde_json::json!(out)))
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn refresh_job_counts(pg: &sqlx::PgPool, job_id: &str) -> (i64, i64, i64, i64) {
    let row = sqlx::query(
        r#"
        SELECT
            COUNT(*)::bigint AS total,
            COUNT(*) FILTER (WHERE status = 'UPLOADED')::bigint AS uploaded,
            COUNT(*) FILTER (WHERE status = 'SKIPPED')::bigint AS skipped,
            COUNT(*) FILTER (WHERE status = 'FAILED')::bigint AS failed
        FROM s3_sync_checkpoints
        WHERE job_id = $1
        "#,
    )
    .bind(job_id)
    .fetch_one(pg)
    .await;

    match row {
        Ok(r) => (
            r.try_get("total").unwrap_or(0),
            r.try_get("uploaded").unwrap_or(0),
            r.try_get("skipped").unwrap_or(0),
            r.try_get("failed").unwrap_or(0),
        ),
        Err(_) => (0, 0, 0, 0),
    }
}

pub async fn run_s3_sync_job(state: AppState, job_id: String, retry_failed: bool) {
    let cancel_flag = Arc::new(AtomicBool::new(false));
    {
        let mut map = running_jobs_map().lock().await;
        if map.contains_key(&job_id) {
            return;
        }
        map.insert(job_id.clone(), cancel_flag.clone());
    }

    let result = execute_sync_job_inner(&state, &job_id, retry_failed, &cancel_flag).await;
    if let Err(err) = result {
        let _ = sqlx::query(
            "UPDATE s3_sync_jobs SET status = 'FAILED', last_message = $1, updated_at = CURRENT_TIMESTAMP WHERE id = $2",
        )
        .bind(&err)
        .bind(&job_id)
        .execute(&state.pg)
        .await;
    }

    running_jobs_map().lock().await.remove(&job_id);
}

async fn execute_sync_job_inner(
    state: &AppState,
    job_id: &str,
    retry_failed: bool,
    cancel_flag: &Arc<AtomicBool>,
) -> Result<(), String> {
    let job = find_sync_job(&state.pg, job_id).await?;
    let prof = find_profile(state, &job.profile_id).await?;

    let _ = sqlx::query(
        "UPDATE s3_sync_jobs SET status = 'SCANNING', last_run_at = CURRENT_TIMESTAMP, last_message = 'Memindai folder sumber via SSH...', updated_at = CURRENT_TIMESTAMP WHERE id = $1",
    )
    .bind(job_id)
    .execute(&state.pg)
    .await;

    if retry_failed {
        let _ = sqlx::query(
            "UPDATE s3_sync_checkpoints SET status = 'PENDING', error_message = '' WHERE job_id = $1 AND status = 'FAILED'",
        )
        .bind(job_id)
        .execute(&state.pg)
        .await;
    }

    let target = SshTarget {
        host: job.ssh_host.clone(),
        port: job.ssh_port,
        username: job.ssh_username.clone(),
        password: job.ssh_password.clone(),
        key_file: job.ssh_key_file.clone(),
    };
    let clean_jid: String = job_id.chars().filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-').collect();
    let ctrl_path = format!("/tmp/ds_s3sync_{clean_jid}");
    let key_path = prepare_ssh_key_file(job_id, &target.key_file).await?;

    let res = execute_with_ssh_session(
        state,
        &job,
        &prof,
        &target,
        &ctrl_path,
        key_path.as_ref(),
        cancel_flag,
    )
    .await;

    close_ssh_master(&target, &ctrl_path, key_path.as_ref()).await;
    res
}

async fn execute_with_ssh_session(
    state: &AppState,
    job: &S3SyncJobDto,
    prof: &crate::infra::s3_service::S3Profile,
    target: &SshTarget,
    ctrl_path: &str,
    key_path: Option<&PathBuf>,
    cancel_flag: &Arc<AtomicBool>,
) -> Result<(), String> {
    let q_src = posix_shell_quote(&job.source_path);
    let scan_cmd = format!(
        "if [ ! -d {q_src} ]; then echo '__MISSING_DIR__' >&2; exit 2; fi; find {q_src} -type f -printf '%P\\t%s\\t%T@\\n'"
    );
    let scan_bytes = run_ssh_bytes(target, Some(ctrl_path), key_path, &scan_cmd).await?;
    let scan_text = String::from_utf8_lossy(&scan_bytes);

    let base_prefix = normalize_folder_prefix(&job.base_prefix);
    let mut batch_paths: Vec<String> = Vec::with_capacity(1000);
    let mut batch_sizes: Vec<i64> = Vec::with_capacity(1000);
    let mut batch_mtimes: Vec<i64> = Vec::with_capacity(1000);
    let mut batch_keys: Vec<String> = Vec::with_capacity(1000);

    for line in scan_text.lines() {
        if cancel_flag.load(Ordering::Relaxed) {
            break;
        }
        let mut parts = line.splitn(3, '\t');
        let Some(rel_raw) = parts.next() else { continue };
        let rel = rel_raw.trim().trim_start_matches("./").trim_start_matches('/');
        if rel.is_empty() || rel.contains("..") || !matches_extension_filter(rel, &job.allowed_extensions) {
            continue;
        }
        let size: i64 = parts.next().and_then(|s| s.trim().parse().ok()).unwrap_or(0);
        let mtime: i64 = parts
            .next()
            .and_then(|s| s.trim().split('.').next())
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        let s3_key = format!("{base_prefix}{rel}");

        batch_paths.push(rel.to_string());
        batch_sizes.push(size);
        batch_mtimes.push(mtime);
        batch_keys.push(s3_key);

        if batch_paths.len() >= 1000 {
            flush_checkpoint_batch(&state.pg, &job.id, &batch_paths, &batch_sizes, &batch_mtimes, &batch_keys, job.overwrite).await?;
            batch_paths.clear();
            batch_sizes.clear();
            batch_mtimes.clear();
            batch_keys.clear();
        }
    }
    if !batch_paths.is_empty() {
        flush_checkpoint_batch(&state.pg, &job.id, &batch_paths, &batch_sizes, &batch_mtimes, &batch_keys, job.overwrite).await?;
    }

    let (total, _all_uploaded, _all_skipped, _all_failed) = refresh_job_counts(&state.pg, &job.id).await;
    let unchanged_skipped: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::bigint FROM s3_sync_checkpoints WHERE job_id = $1 AND status IN ('UPLOADED', 'SKIPPED')",
    )
    .bind(&job.id)
    .fetch_one(&state.pg)
    .await
    .unwrap_or(0);
    let run_uploaded = Arc::new(AtomicI64::new(0));
    let run_skipped = Arc::new(AtomicI64::new(unchanged_skipped));
    let run_failed = Arc::new(AtomicI64::new(0));

    let _ = sqlx::query(
        "UPDATE s3_sync_jobs SET status = 'RUNNING', total_files = $1, uploaded_count = 0, skipped_count = $2, failed_count = 0, last_message = 'Mengunggah file ke S3...', updated_at = CURRENT_TIMESTAMP WHERE id = $3",
    )
    .bind(total)
    .bind(unchanged_skipped)
    .bind(&job.id)
    .execute(&state.pg)
    .await;

    let src_root = job.source_path.trim_end_matches('/');
    let concurrency = job.concurrency.clamp(1, 20) as usize;
    let processed_since_flush = Arc::new(AtomicUsize::new(0));

    while !cancel_flag.load(Ordering::Relaxed) {
        let pending_rows = sqlx::query(
            "SELECT rel_path, s3_key FROM s3_sync_checkpoints WHERE job_id = $1 AND status = 'PENDING' ORDER BY rel_path ASC LIMIT 500",
        )
        .bind(&job.id)
        .fetch_all(&state.pg)
        .await
        .map_err(|e| e.to_string())?;

        if pending_rows.is_empty() {
            break;
        }

        let items: Vec<(String, String)> = pending_rows
            .into_iter()
            .map(|r| {
                (
                    r.try_get::<String, _>("rel_path").unwrap_or_default(),
                    r.try_get::<String, _>("s3_key").unwrap_or_default(),
                )
            })
            .collect();

        stream::iter(items)
            .for_each_concurrent(concurrency, |(rel_path, s3_key)| {
                let st = state.clone();
                let tgt = target.clone();
                let p = prof.clone();
                let bucket = job.bucket.clone();
                let jid = job.id.clone();
                let cp = ctrl_path.to_string();
                let kp_owned = key_path.cloned();
                let src_base = src_root.to_string();
                let overwrite = job.overwrite;
                let cflag = cancel_flag.clone();
                let counter = processed_since_flush.clone();
                let r_up = run_uploaded.clone();
                let r_skip = run_skipped.clone();
                let r_fail = run_failed.clone();

                async move {
                    if cflag.load(Ordering::Relaxed) {
                        return;
                    }
                    let full_remote = format!("{src_base}/{rel_path}");
                    let cat_cmd = format!("cat -- {}", posix_shell_quote(&full_remote));
                    let outcome: Result<&'static str, String> = match run_ssh_bytes(&tgt, Some(&cp), kp_owned.as_ref(), &cat_cmd).await {
                        Ok(bytes) => {
                            if bytes.is_empty() {
                                Err("File kosong (0 bytes)".to_string())
                            } else {
                                match st.s3.put_exact_object(&p, &bucket, &s3_key, bytes, overwrite).await {
                                    Ok(true) => Ok("UPLOADED"),
                                    Ok(false) => Ok("SKIPPED"),
                                    Err(e) => Err(e),
                                }
                            }
                        }
                        Err(e) => Err(e),
                    };

                    match outcome {
                        Ok(status_str) => {
                            if status_str == "UPLOADED" {
                                r_up.fetch_add(1, Ordering::Relaxed);
                            } else {
                                r_skip.fetch_add(1, Ordering::Relaxed);
                            }
                            let _ = sqlx::query(
                                "UPDATE s3_sync_checkpoints SET status = $1, error_message = '', updated_at = CURRENT_TIMESTAMP WHERE job_id = $2 AND rel_path = $3",
                            )
                            .bind(status_str)
                            .bind(&jid)
                            .bind(&rel_path)
                            .execute(&st.pg)
                            .await;
                        }
                        Err(err_msg) => {
                            r_fail.fetch_add(1, Ordering::Relaxed);
                            let _ = sqlx::query(
                                "UPDATE s3_sync_checkpoints SET status = 'FAILED', error_message = $1, updated_at = CURRENT_TIMESTAMP WHERE job_id = $2 AND rel_path = $3",
                            )
                            .bind(&err_msg)
                            .bind(&jid)
                            .bind(&rel_path)
                            .execute(&st.pg)
                            .await;
                        }
                    }

                    let n = counter.fetch_add(1, Ordering::Relaxed) + 1;
                    if n % 25 == 0 {
                        let (t, _, _, _) = refresh_job_counts(&st.pg, &jid).await;
                        let _ = sqlx::query(
                            "UPDATE s3_sync_jobs SET total_files = $1, uploaded_count = $2, skipped_count = $3, failed_count = $4, updated_at = CURRENT_TIMESTAMP WHERE id = $5",
                        )
                        .bind(t)
                        .bind(r_up.load(Ordering::Relaxed))
                        .bind(r_skip.load(Ordering::Relaxed))
                        .bind(r_fail.load(Ordering::Relaxed))
                        .bind(&jid)
                        .execute(&st.pg)
                        .await;
                    }
                }
            })
            .await;
    }

    let (total, _, _, _) = refresh_job_counts(&state.pg, &job.id).await;
    let uploaded = run_uploaded.load(Ordering::Relaxed);
    let skipped = run_skipped.load(Ordering::Relaxed);
    let failed = run_failed.load(Ordering::Relaxed);
    let was_cancelled = cancel_flag.load(Ordering::Relaxed);
    let final_status = if was_cancelled { "PAUSED" } else { "COMPLETED" };
    let final_msg = if was_cancelled {
        format!("Dijeda: {uploaded} diupload, {skipped} dilewati, {failed} gagal dari {total} file.")
    } else if failed > 0 {
        format!("Selesai dengan catatan: {uploaded} diupload, {skipped} dilewati, {failed} gagal dari {total} file.")
    } else {
        format!("Selesai: {uploaded} diupload, {skipped} dilewati dari {total} file.")
    };

    let _ = sqlx::query(
        "UPDATE s3_sync_jobs SET status = $1, total_files = $2, uploaded_count = $3, skipped_count = $4, failed_count = $5, last_message = $6, updated_at = CURRENT_TIMESTAMP WHERE id = $7",
    )
    .bind(final_status)
    .bind(total)
    .bind(uploaded)
    .bind(skipped)
    .bind(failed)
    .bind(&final_msg)
    .bind(&job.id)
    .execute(&state.pg)
    .await;

    Ok(())
}

async fn flush_checkpoint_batch(
    pg: &sqlx::PgPool,
    job_id: &str,
    paths: &[String],
    sizes: &[i64],
    mtimes: &[i64],
    keys: &[String],
    overwrite: bool,
) -> Result<(), String> {
    sqlx::query(
        r#"
        INSERT INTO s3_sync_checkpoints (job_id, rel_path, file_size, mtime_sec, s3_key, status)
        SELECT $1, p, s, m, k, 'PENDING'
        FROM UNNEST($2::text[], $3::bigint[], $4::bigint[], $5::text[]) AS t(p, s, m, k)
        ON CONFLICT (job_id, rel_path) DO UPDATE
        SET file_size = EXCLUDED.file_size,
            mtime_sec = EXCLUDED.mtime_sec,
            s3_key = EXCLUDED.s3_key,
            status = CASE
                WHEN s3_sync_checkpoints.status IN ('UPLOADED', 'SKIPPED')
                     AND s3_sync_checkpoints.file_size = EXCLUDED.file_size
                     AND s3_sync_checkpoints.mtime_sec = EXCLUDED.mtime_sec
                     AND NOT $6
                THEN s3_sync_checkpoints.status
                ELSE 'PENDING'
            END,
            updated_at = CURRENT_TIMESTAMP
        "#,
    )
    .bind(job_id)
    .bind(paths)
    .bind(sizes)
    .bind(mtimes)
    .bind(keys)
    .bind(overwrite)
    .execute(pg)
    .await
    .map_err(|e| e.to_string())?;
    Ok(())
}
