#[allow(unused_imports)]
use crate::infra::ssh_tunnel::{SshTunnelConfig, SshTunnelManager};
use base64::{engine::general_purpose::STANDARD as B64_STD, Engine};
use serde_json::{Map, Value};
use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions, MySqlSslMode};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use sqlx::{PgPool, Row};
use std::time::Duration;
use tiberius::{AuthMethod, Client as MssqlClient, Config as MssqlConfig, EncryptionLevel};
use tokio::net::TcpStream;
use tokio_util::compat::TokioAsyncWriteCompatExt;

#[derive(Clone, Debug)]
pub struct TargetConnSpec {
    pub id: String,
    pub db_type: String,
    pub host: String,
    pub port: i32,
    pub database: String,
    pub schema: String,
    pub username: String,
    pub password: String,
    pub ssl_mode: String,
    pub use_ssh: bool,
    pub ssh_host: String,
    pub ssh_port: i32,
    pub ssh_username: String,
    pub ssh_password: String,
    pub ssh_key_file: String,
}

#[derive(Clone, Debug)]
pub struct ColumnDetailedInfo {
    pub name: String,
    pub data_type: String,
    pub nullable: bool,
    pub column_size: Option<i64>,
    pub is_pk: bool,
}

#[derive(Clone, Debug)]
pub struct NamedExecResult {
        pub rows: Vec<Map<String, Value>>,
    pub rows_affected: u64,
    pub has_result_set: bool,
}

pub fn decode_b64_if_encoded(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    match B64_STD.decode(trimmed) {
        Ok(bytes) => match String::from_utf8(bytes) {
            Ok(decoded) if !decoded.contains('\u{FFFD}') && decoded.chars().all(|c| (c as u32) >= 32 || matches!(c, '\t' | '\n' | '\r')) => decoded,
            _ => trimmed.to_string(),
        },
        Err(_) => trimmed.to_string(),
    }
}

pub fn normalized_driver(raw: &str) -> String {
    match raw.trim().to_ascii_lowercase().as_str() {
        "postgres" | "postgresql" => "postgresql".to_string(),
        "mysql" => "mysql".to_string(),
        "mariadb" => "mariadb".to_string(),
        "clickhouse" => "clickhouse".to_string(),
        "sqlserver" | "mssql" => "sqlserver".to_string(),
        other => other.to_string(),
    }
}

pub async fn load_conn_spec_by_id(pg: &PgPool, id: &str) -> Result<TargetConnSpec, String> {
    let row = sqlx::query(
        r#"
        SELECT id, type AS db_type, host, port, database_name, schema_name, username, password,
               ssl_mode, use_ssh, ssh_host, ssh_port, ssh_username, ssh_password, ssh_key_file
        FROM connections WHERE id = $1
        "#,
    )
    .bind(id)
    .fetch_optional(pg)
    .await
    .map_err(|e| format!("{e}"))?
    .ok_or_else(|| format!("Connection '{id}' not found"))?;

    Ok(TargetConnSpec {
        id: row.try_get::<String, _>("id").unwrap_or_default(),
        db_type: row.try_get::<String, _>("db_type").unwrap_or_default(),
        host: row.try_get::<String, _>("host").unwrap_or_default(),
        port: row.try_get::<i32, _>("port").unwrap_or(5432),
        database: row.try_get::<String, _>("database_name").unwrap_or_default(),
        schema: row.try_get::<Option<String>, _>("schema_name").ok().flatten().unwrap_or_default(),
        username: row.try_get::<String, _>("username").unwrap_or_default(),
        password: decode_b64_if_encoded(
            &row.try_get::<Option<String>, _>("password").ok().flatten().unwrap_or_default(),
        ),
        ssl_mode: row
            .try_get::<Option<String>, _>("ssl_mode")
            .ok()
            .flatten()
            .unwrap_or_else(|| "disable".to_string()),
        use_ssh: row.try_get::<Option<bool>, _>("use_ssh").ok().flatten().unwrap_or(false),
        ssh_host: row.try_get::<Option<String>, _>("ssh_host").ok().flatten().unwrap_or_default(),
        ssh_port: row.try_get::<Option<i32>, _>("ssh_port").ok().flatten().unwrap_or(22),
        ssh_username: row
            .try_get::<Option<String>, _>("ssh_username")
            .ok()
            .flatten()
            .unwrap_or_default(),
        ssh_password: decode_b64_if_encoded(
            &row.try_get::<Option<String>, _>("ssh_password")
                .ok()
                .flatten()
                .unwrap_or_default(),
        ),
        ssh_key_file: decode_b64_if_encoded(
            &row.try_get::<Option<String>, _>("ssh_key_file")
                .ok()
                .flatten()
                .unwrap_or_default(),
        ),
    })
}

/// Resolves a ConnectionDetails JSON payload (hydrating missing credentials from DB if `id` is set).
pub async fn resolve_conn_from_json(pg: &PgPool, val: &Value) -> Result<TargetConnSpec, String> {
    let id_opt = val.get("id").and_then(|v| v.as_str()).map(str::trim).filter(|s| !s.is_empty());
    let db_spec = if let Some(id) = id_opt {
        load_conn_spec_by_id(pg, id).await.ok()
    } else {
        None
    };

    let host_from_val = val.get("host").and_then(|v| v.as_str()).unwrap_or("").trim();
    if host_from_val.is_empty() {
        if let Some(s) = db_spec {
            return Ok(s);
        }
        return Err("Host connection wajib diisi.".to_string());
    }

    let db_type = val
        .get("type")
        .or_else(|| val.get("dbType"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| db_spec.as_ref().map(|s| s.db_type.clone()))
        .unwrap_or_else(|| "postgresql".to_string());

    let port = val
        .get("port")
        .and_then(|v| {
            v.as_i64()
                .map(|n| n as i32)
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i32>().ok()))
        })
        .or_else(|| db_spec.as_ref().map(|s| s.port))
        .unwrap_or(5432);

    let database = val
        .get("database")
        .or_else(|| val.get("databaseName"))
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| db_spec.as_ref().map(|s| s.database.clone()))
        .unwrap_or_default();

    let schema = val
        .get("schema")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| db_spec.as_ref().map(|s| s.schema.clone()))
        .unwrap_or_default();

    let username = val
        .get("username")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| db_spec.as_ref().map(|s| s.username.clone()))
        .unwrap_or_default();

    let pw_val = val.get("password").and_then(|v| v.as_str()).unwrap_or("");
    let password = if !pw_val.is_empty() {
        decode_b64_if_encoded(pw_val)
    } else {
        db_spec.as_ref().map(|s| s.password.clone()).unwrap_or_default()
    };

    let ssl_mode = val
        .get("sslMode")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| db_spec.as_ref().map(|s| s.ssl_mode.clone()))
        .unwrap_or_else(|| "disable".to_string());

    let use_ssh = val
        .get("useSsh")
        .and_then(|v| v.as_bool())
        .or_else(|| db_spec.as_ref().map(|s| s.use_ssh))
        .unwrap_or(false);

    let ssh_host = val
        .get("sshHost")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| db_spec.as_ref().map(|s| s.ssh_host.clone()))
        .unwrap_or_default();

    let ssh_port = val
        .get("sshPort")
        .and_then(|v| {
            v.as_i64()
                .map(|n| n as i32)
                .or_else(|| v.as_str().and_then(|s| s.trim().parse::<i32>().ok()))
        })
        .or_else(|| db_spec.as_ref().map(|s| s.ssh_port))
        .unwrap_or(22);

    let ssh_username = val
        .get("sshUsername")
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
        .or_else(|| db_spec.as_ref().map(|s| s.ssh_username.clone()))
        .unwrap_or_default();

    let ssh_pw_val = val.get("sshPassword").and_then(|v| v.as_str()).unwrap_or("");
    let ssh_password = if !ssh_pw_val.is_empty() {
        decode_b64_if_encoded(ssh_pw_val)
    } else {
        db_spec.as_ref().map(|s| s.ssh_password.clone()).unwrap_or_default()
    };

    let ssh_key_val = val.get("sshKeyFile").and_then(|v| v.as_str()).unwrap_or("");
    let ssh_key_file = if !ssh_key_val.is_empty() {
        decode_b64_if_encoded(ssh_key_val)
    } else {
        db_spec.as_ref().map(|s| s.ssh_key_file.clone()).unwrap_or_default()
    };

    Ok(TargetConnSpec {
        id: id_opt.unwrap_or("inline").to_string(),
        db_type,
        host: host_from_val.to_string(),
        port,
        database,
        schema,
        username,
        password,
        ssl_mode,
        use_ssh,
        ssh_host,
        ssh_port,
        ssh_username,
        ssh_password,
        ssh_key_file,
    })
}

pub(super) async fn resolve_effective_endpoint(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
) -> Result<(String, u16), String> {
    if spec.use_ssh {
        let ssh_cfg = SshTunnelConfig {
            ssh_host: spec.ssh_host.clone(),
            ssh_port: if spec.ssh_port > 0 { spec.ssh_port as u16 } else { 22 },
            ssh_username: spec.ssh_username.clone(),
            ssh_password: spec.ssh_password.clone(),
            ssh_key_file: spec.ssh_key_file.clone(),
            remote_host: spec.host.clone(),
            remote_port: spec.port as u16,
        };
        let local_port = ssh_mgr.get_or_open_tunnel(&spec.id, &ssh_cfg).await?;
        Ok(("127.0.0.1".to_string(), local_port))
    } else {
        Ok((spec.host.trim().to_string(), spec.port as u16))
    }
}

pub async fn connect_pg(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
) -> Result<PgPool, String> {
    let (host, port) = resolve_effective_endpoint(spec, ssh_mgr).await?;
    let ssl = match spec.ssl_mode.trim().to_ascii_lowercase().as_str() {
        "require" => PgSslMode::Require,
        "verify-ca" => PgSslMode::VerifyCa,
        "verify-full" => PgSslMode::VerifyFull,
        "prefer" => PgSslMode::Prefer,
        _ => PgSslMode::Disable,
    };
    let mut opts = PgConnectOptions::new()
        .host(&host)
        .port(port)
        .database(spec.database.trim())
        .username(spec.username.trim())
        .password(&spec.password)
        .ssl_mode(ssl);

    if !spec.schema.trim().is_empty() {
        opts = opts.options([("search_path", format!("{},public", spec.schema.trim()))]);
    }

    PgPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10))
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                sqlx::query("SET TIME ZONE 'Asia/Jakarta'")
                    .execute(&mut *conn)
                    .await?;
                Ok(())
            })
        })
        .connect_with(opts)
        .await
        .map_err(|e| format!("{e}"))
}

pub(super) async fn connect_mysql(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
) -> Result<sqlx::MySqlPool, String> {
    let (host, port) = resolve_effective_endpoint(spec, ssh_mgr).await?;
    let ssl = match spec.ssl_mode.trim().to_ascii_lowercase().as_str() {
        "require" => MySqlSslMode::Required,
        "verify-ca" => MySqlSslMode::VerifyCa,
        "verify-full" => MySqlSslMode::VerifyIdentity,
        "prefer" => MySqlSslMode::Preferred,
        _ => MySqlSslMode::Disabled,
    };
    let opts = MySqlConnectOptions::new()
        .host(&host)
        .port(port)
        .database(spec.database.trim())
        .username(spec.username.trim())
        .password(&spec.password)
        .ssl_mode(ssl);

    MySqlPoolOptions::new()
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10))
        .connect_with(opts)
        .await
        .map_err(|e| format!("{e}"))
}

pub(super) async fn connect_mssql(
    spec: &TargetConnSpec,
    ssh_mgr: &SshTunnelManager,
) -> Result<MssqlClient<tokio_util::compat::Compat<TcpStream>>, String> {
    let (host, port) = resolve_effective_endpoint(spec, ssh_mgr).await?;
    let mut cfg = MssqlConfig::new();
    cfg.host(&host);
    cfg.port(port);
    cfg.database(spec.database.trim());
    cfg.authentication(AuthMethod::sql_server(
        spec.username.trim(),
        &spec.password,
    ));
    match spec.ssl_mode.trim().to_ascii_lowercase().as_str() {
        "require" | "verify-full" | "verify-ca" => {
            cfg.encryption(EncryptionLevel::Required);
            if spec.ssl_mode.trim().eq_ignore_ascii_case("require") {
                cfg.trust_cert();
            }
        }
        _ => {
            cfg.encryption(EncryptionLevel::NotSupported);
            cfg.trust_cert();
        }
    }

    let tcp = tokio::time::timeout(Duration::from_secs(10), TcpStream::connect((host.as_str(), port)))
        .await
        .map_err(|_| "SQL Server TCP connect timeout".to_string())?
        .map_err(|e| format!("SQL Server TCP connect error: {e}"))?;
    tcp.set_nodelay(true).ok();

    MssqlClient::connect(cfg, tcp.compat_write())
        .await
        .map_err(|e| format!("SQL Server TDS error: {e}"))
}

pub fn default_schema(spec: &TargetConnSpec) -> String {
    if !spec.schema.trim().is_empty() && !spec.schema.eq_ignore_ascii_case("null") {
        return spec.schema.trim().to_string();
    }
    match normalized_driver(&spec.db_type).as_str() {
        "mysql" | "mariadb" | "clickhouse" => {
            if !spec.database.trim().is_empty() {
                spec.database.trim().to_string()
            } else {
                "default".to_string()
            }
        }
        "sqlserver" => "dbo".to_string(),
        _ => "public".to_string(),
    }
}

pub fn split_schema_table(spec: &TargetConnSpec, schema: &str, table: &str) -> (String, String) {
    let t = table.trim();
    if let Some((s, tbl)) = t.split_once('.') {
        return (
            s.trim_matches(|c| c == '"' || c == '`' || c == '[' || c == ']').to_string(),
            tbl.trim_matches(|c| c == '"' || c == '`' || c == '[' || c == ']').to_string(),
        );
    }
    let eff_schema = if schema.trim().is_empty() || schema.eq_ignore_ascii_case("null") {
        default_schema(spec)
    } else {
        schema.trim().to_string()
    };
    (eff_schema, t.trim_matches(|c| c == '"' || c == '`' || c == '[' || c == ']').to_string())
}

pub fn format_qualified_table(spec: &TargetConnSpec, schema: &str, table: &str) -> String {
    let (s, t) = split_schema_table(spec, schema, table);
    match normalized_driver(&spec.db_type).as_str() {
        "mysql" | "mariadb" | "clickhouse" => format!("`{}`.`{}`", s.replace('`', ""), t.replace('`', "")),
        "sqlserver" => format!("[{}].[{}]", s.replace(']', ""), t.replace(']', "")),
        _ => format!("\"{}\".\"{}\"", s.replace('"', ""), t.replace('"', "")),
    }
}

pub fn json_scalar_to_string(v: &Value) -> String {
    match v {
        Value::Null => "".to_string(),
        Value::String(s) => s.clone(),
        Value::Bool(b) => b.to_string(),
        Value::Number(n) => n.to_string(),
        other => other.to_string(),
    }
}
