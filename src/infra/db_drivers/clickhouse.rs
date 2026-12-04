use reqwest::Client;
use serde_json::Value;
use std::time::Duration;
use super::spec::*;
use crate::infra::ssh_tunnel::SshTunnelManager;

pub async fn clickhouse_execute_raw(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    sql: &str,
) -> Result<String, String> {
    let (host, port) = resolve_effective_endpoint(spec, ssh_mgr).await?;
    let scheme = if spec.ssl_mode.trim().eq_ignore_ascii_case("require")
        || spec.ssl_mode.trim().eq_ignore_ascii_case("verify-full")
        || port == 8443
    {
        "https"
    } else {
        "http"
    };
    let db_q = if spec.database.trim().is_empty() {
        String::new()
    } else {
        format!("?database={}", urlencoding::encode(spec.database.trim()))
    };
    let url = format!("{scheme}://{host}:{port}/{db_q}");
    let client = Client::builder()
        .timeout(Duration::from_secs(600))
        .danger_accept_invalid_certs(spec.ssl_mode.trim().eq_ignore_ascii_case("require"))
        .build()
        .map_err(|e| format!("{e}"))?;

    let mut req = client.post(&url).body(sql.to_string());
    if !spec.username.trim().is_empty() {
        req = req.header("X-ClickHouse-User", spec.username.trim());
    }
    if !spec.password.is_empty() {
        req = req.header("X-ClickHouse-Key", &spec.password);
    }

    let resp = req.send().await.map_err(|e| format!("{e}"))?;
    let status = resp.status();
    let text = resp.text().await.map_err(|e| format!("{e}"))?;
    if !status.is_success() {
        return Err(format!("ClickHouse HTTP {}: {}", status.as_u16(), text));
    }
    Ok(text)
}

pub async fn clickhouse_query_json(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    sql: &str,
) -> Result<Value, String> {
    let clean = sql.trim().trim_end_matches(';');
    let wrapped = if clean.to_ascii_uppercase().contains("FORMAT ") {
        clean.to_string()
    } else {
        format!("{clean} FORMAT JSON")
    };
    let text = clickhouse_execute_raw(spec, ssh_mgr, &wrapped).await?;
    serde_json::from_str::<Value>(&text).map_err(|e| format!("ClickHouse JSON parse error: {e}"))
}

pub async fn clickhouse_insert_json_each_row(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
    table: &str,
    rows_ndjson: &str,
) -> Result<(), String> {
    let payload = format!("INSERT INTO {table} FORMAT JSONEachRow\n{rows_ndjson}");
    let _ = clickhouse_execute_raw(spec, ssh_mgr, &payload).await?;
    Ok(())
}

