use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post, put},
    Json, Router,
};
use base64::{engine::general_purpose::STANDARD as B64_STD, Engine};
use serde::{Deserialize, Deserializer, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

use crate::infra::db_drivers::{self, TargetConnSpec};
use crate::features::AppState;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/connections", get(list_connections).post(create_connection))
        .route(
            "/api/connections/:id",
            put(update_connection).delete(delete_connection),
        )
        .route("/api/test-connection", post(test_connection))
        .route("/api/connections/test", post(test_connection))
        .route("/api/connections/:id/schemas", get(list_schemas))
        .route(
            "/api/connections/:id/schemas/:schema/tables",
            get(list_tables),
        )
        .route(
            "/api/connections/:id/schemas/:schema/tables/:table/columns",
            get(list_columns),
        )
}

fn de_port<'de, D>(deserializer: D) -> Result<i32, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum PortVal {
        Num(i32),
        Str(String),
    }
    match PortVal::deserialize(deserializer)? {
        PortVal::Num(n) => Ok(n),
        PortVal::Str(s) => s.trim().parse::<i32>().map_err(serde::de::Error::custom),
    }
}

fn de_opt_port<'de, D>(deserializer: D) -> Result<Option<i32>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum OptPort {
        Null,
        Num(i32),
        Str(String),
    }
    match Option::<OptPort>::deserialize(deserializer)? {
        None | Some(OptPort::Null) => Ok(None),
        Some(OptPort::Num(n)) => Ok(Some(n)),
        Some(OptPort::Str(s)) => {
            let t = s.trim();
            if t.is_empty() {
                Ok(None)
            } else {
                t.parse::<i32>().map(Some).map_err(serde::de::Error::custom)
            }
        }
    }
}

#[derive(Clone, Debug, Serialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionRecord {
    pub id: String,
    pub name: String,
    #[serde(rename = "type")]
    #[sqlx(rename = "type")]
    pub db_type: String,
    pub host: String,
    pub port: i32,
    #[serde(rename = "database")]
    #[sqlx(rename = "database_name")]
    pub database_name: String,
    #[serde(rename = "schema")]
    #[sqlx(rename = "schema_name")]
    pub schema_name: Option<String>,
    pub username: String,
    #[serde(skip_serializing)]
    pub password: Option<String>,
    pub ssl_mode: Option<String>,
    pub is_dwh_source: Option<bool>,
    pub use_ssh: Option<bool>,
    pub ssh_host: Option<String>,
    pub ssh_port: Option<i32>,
    pub ssh_username: Option<String>,
    #[serde(skip_serializing)]
    pub ssh_password: Option<String>,
    #[serde(skip_serializing)]
    pub ssh_key_file: Option<String>,
    pub read_only: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionPayload {
    pub id: Option<String>,
    pub name: Option<String>,
    #[serde(rename = "type", alias = "dbType")]
    pub db_type: String,
    pub host: String,
    #[serde(deserialize_with = "de_port")]
    pub port: i32,
    #[serde(rename = "database", alias = "databaseName")]
    pub database: String,
    #[serde(rename = "schema")]
    pub schema_name: Option<String>,
    pub username: String,
    pub password: Option<String>,
    pub ssl_mode: Option<String>,
    pub is_dwh_source: Option<bool>,
    #[serde(alias = "sshEnabled")]
    pub use_ssh: Option<bool>,
    pub ssh_host: Option<String>,
    #[serde(default, deserialize_with = "de_opt_port")]
    pub ssh_port: Option<i32>,
    pub ssh_username: Option<String>,
    pub ssh_password: Option<String>,
    pub ssh_key_file: Option<String>,
    pub ssh_passphrase: Option<String>,
    pub ssl_ca_file: Option<String>,
    pub ssl_cert_file: Option<String>,
    pub ssl_key_file: Option<String>,
    pub read_only: Option<bool>,
}

fn decode_b64_if_encoded(raw: &str) -> String {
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

async fn load_connection(
    pg: &PgPool,
    id: &str,
) -> Result<ConnectionRecord, (StatusCode, Json<serde_json::Value>)> {
    match sqlx::query_as::<_, ConnectionRecord>(
        "SELECT id, name, type, host, port, database_name, schema_name, username, password, ssl_mode, is_dwh_source, use_ssh, ssh_host, ssh_port, ssh_username, ssh_password, ssh_key_file, read_only FROM connections WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(pg)
    .await
    {
        Ok(Some(c)) => Ok(c),
        Ok(None) => Err((
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({ "error": "Connection not found" })),
        )),
        Err(e) => Err((
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": e.to_string() })),
        )),
    }
}

fn record_to_spec(c: &ConnectionRecord) -> TargetConnSpec {
    TargetConnSpec {
        id: c.id.clone(),
        db_type: c.db_type.clone(),
        host: c.host.clone(),
        port: c.port,
        database: c.database_name.clone(),
        schema: c.schema_name.clone().unwrap_or_default(),
        username: c.username.clone(),
        password: decode_b64_if_encoded(c.password.as_deref().unwrap_or("")),
        ssl_mode: c.ssl_mode.clone().unwrap_or_else(|| "disable".to_string()),
        use_ssh: c.use_ssh.unwrap_or(false),
        ssh_host: c.ssh_host.clone().unwrap_or_default(),
        ssh_port: c.ssh_port.unwrap_or(22),
        ssh_username: c.ssh_username.clone().unwrap_or_default(),
        ssh_password: decode_b64_if_encoded(c.ssh_password.as_deref().unwrap_or("")),
        ssh_key_file: decode_b64_if_encoded(c.ssh_key_file.as_deref().unwrap_or("")),
    }
}

async fn list_connections(State(state): State<AppState>) -> impl IntoResponse {
    let res = sqlx::query_as::<_, ConnectionRecord>(
        "SELECT id, name, type, host, port, database_name, schema_name, username, password, ssl_mode, is_dwh_source, use_ssh, ssh_host, ssh_port, ssh_username, ssh_password, ssh_key_file, read_only FROM connections ORDER BY name ASC",
    )
    .fetch_all(&state.pg)
    .await;

    match res {
        Ok(rows) => (StatusCode::OK, Json(serde_json::json!(rows))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn create_connection(
    State(state): State<AppState>,
    Json(req): Json<ConnectionPayload>,
) -> impl IntoResponse {
    let id = req
        .id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string())
        .unwrap_or_else(|| format!("conn-{}", &Uuid::new_v4().to_string()[..8]));

    let name = req.name.clone().unwrap_or_else(|| req.database.clone());
    let ssl_mode = req.ssl_mode.clone().unwrap_or_else(|| "disable".to_string());
    let is_dwh = req.is_dwh_source.unwrap_or(false);
    let use_ssh = req.use_ssh.unwrap_or(false);
    let ssh_port = req.ssh_port.unwrap_or(22);
    let read_only = req.read_only.unwrap_or(false);

    let res = sqlx::query(
        r#"
        INSERT INTO connections (
            id, name, type, host, port, database_name, schema_name, username, password,
            ssl_mode, is_dwh_source, use_ssh, ssh_host, ssh_port, ssh_username, ssh_password,
            ssh_key_file, ssh_passphrase, ssl_ca_file, ssl_cert_file, ssl_key_file, read_only
        )
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22)
        "#,
    )
    .bind(&id)
    .bind(&name)
    .bind(&req.db_type)
    .bind(&req.host)
    .bind(req.port)
    .bind(&req.database)
    .bind(req.schema_name.as_deref().unwrap_or(""))
    .bind(&req.username)
    .bind(decode_b64_if_encoded(req.password.as_deref().unwrap_or("")))
    .bind(&ssl_mode)
    .bind(is_dwh)
    .bind(use_ssh)
    .bind(req.ssh_host.as_deref().unwrap_or(""))
    .bind(ssh_port)
    .bind(req.ssh_username.as_deref().unwrap_or(""))
    .bind(decode_b64_if_encoded(req.ssh_password.as_deref().unwrap_or("")))
    .bind(decode_b64_if_encoded(req.ssh_key_file.as_deref().unwrap_or("")))
    .bind(decode_b64_if_encoded(req.ssh_passphrase.as_deref().unwrap_or("")))
    .bind(req.ssl_ca_file.as_deref().unwrap_or(""))
    .bind(req.ssl_cert_file.as_deref().unwrap_or(""))
    .bind(req.ssl_key_file.as_deref().unwrap_or(""))
    .bind(read_only)
    .execute(&state.pg)
    .await;

    match res {
        Ok(_) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "success": true,
                "connection": {
                    "id": id,
                    "name": name,
                    "type": req.db_type,
                    "host": req.host,
                    "port": req.port,
                    "database": req.database,
                    "schema": req.schema_name,
                    "username": req.username,
                    "sslMode": ssl_mode,
                    "isDwhSource": is_dwh,
                    "useSsh": use_ssh
                }
            })),
        ),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn update_connection(
    State(state): State<AppState>,
    Path(id): Path<String>,
    Json(req): Json<ConnectionPayload>,
) -> impl IntoResponse {
    let name = req.name.clone().unwrap_or_else(|| req.database.clone());
    let ssl_mode = req.ssl_mode.clone().unwrap_or_else(|| "disable".to_string());
    let is_dwh = req.is_dwh_source.unwrap_or(false);
    let use_ssh = req.use_ssh.unwrap_or(false);
    let ssh_port = req.ssh_port.unwrap_or(22);
    let read_only = req.read_only.unwrap_or(false);

    let res = sqlx::query(
        r#"
        UPDATE connections
        SET name = $2,
            type = $3,
            host = $4,
            port = $5,
            database_name = $6,
            schema_name = $7,
            username = $8,
            password = CASE WHEN $9 = '' THEN password ELSE $9 END,
            ssl_mode = $10,
            is_dwh_source = $11,
            use_ssh = $12,
            ssh_host = $13,
            ssh_port = $14,
            ssh_username = $15,
            ssh_password = CASE WHEN $16 = '' THEN ssh_password ELSE $16 END,
            ssh_key_file = CASE WHEN $17 = '' THEN ssh_key_file ELSE $17 END,
            ssh_passphrase = CASE WHEN $18 = '' THEN ssh_passphrase ELSE $18 END,
            ssl_ca_file = $19,
            ssl_cert_file = $20,
            ssl_key_file = $21,
            read_only = $22
        WHERE id = $1
        "#,
    )
    .bind(&id)
    .bind(&name)
    .bind(&req.db_type)
    .bind(&req.host)
    .bind(req.port)
    .bind(&req.database)
    .bind(req.schema_name.as_deref().unwrap_or(""))
    .bind(&req.username)
    .bind(decode_b64_if_encoded(req.password.as_deref().unwrap_or("")))
    .bind(&ssl_mode)
    .bind(is_dwh)
    .bind(use_ssh)
    .bind(req.ssh_host.as_deref().unwrap_or(""))
    .bind(ssh_port)
    .bind(req.ssh_username.as_deref().unwrap_or(""))
    .bind(decode_b64_if_encoded(req.ssh_password.as_deref().unwrap_or("")))
    .bind(decode_b64_if_encoded(req.ssh_key_file.as_deref().unwrap_or("")))
    .bind(decode_b64_if_encoded(req.ssh_passphrase.as_deref().unwrap_or("")))
    .bind(req.ssl_ca_file.as_deref().unwrap_or(""))
    .bind(req.ssl_cert_file.as_deref().unwrap_or(""))
    .bind(req.ssl_key_file.as_deref().unwrap_or(""))
    .bind(read_only)
    .execute(&state.pg)
    .await;

    match res {
        Ok(_) => (
            StatusCode::OK,
            Json(serde_json::json!({
                "success": true,
                "connection": {
                    "id": id,
                    "name": name,
                    "type": req.db_type,
                    "host": req.host,
                    "port": req.port,
                    "database": req.database,
                    "schema": req.schema_name,
                    "username": req.username,
                    "sslMode": ssl_mode,
                    "isDwhSource": is_dwh,
                    "useSsh": use_ssh
                }
            })),
        ),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn delete_connection(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let res = sqlx::query("DELETE FROM connections WHERE id = $1")
        .bind(&id)
        .execute(&state.pg)
        .await;

    match res {
        Ok(_) => (StatusCode::OK, Json(serde_json::json!({ "success": true, "deleted": id }))),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({ "error": e.to_string() })),
        ),
    }
}

async fn test_connection(
    State(state): State<AppState>,
    Json(req): Json<ConnectionPayload>,
) -> impl IntoResponse {
    let mut spec = TargetConnSpec {
        id: req.id.clone().unwrap_or_else(|| "test-temp".to_string()),
        db_type: req.db_type.clone(),
        host: req.host.clone(),
        port: req.port,
        database: req.database.clone(),
        schema: req.schema_name.clone().unwrap_or_default(),
        username: req.username.clone(),
        password: decode_b64_if_encoded(req.password.as_deref().unwrap_or("")),
        ssl_mode: req.ssl_mode.clone().unwrap_or_else(|| "disable".to_string()),
        use_ssh: req.use_ssh.unwrap_or(false),
        ssh_host: req.ssh_host.clone().unwrap_or_default(),
        ssh_port: req.ssh_port.unwrap_or(22),
        ssh_username: req.ssh_username.clone().unwrap_or_default(),
        ssh_password: decode_b64_if_encoded(req.ssh_password.as_deref().unwrap_or("")),
        ssh_key_file: decode_b64_if_encoded(req.ssh_key_file.as_deref().unwrap_or("")),
    };
    if let Some(ref cid) = req.id.as_deref().filter(|s| !s.trim().is_empty()) {
        if let Ok(stored) = db_drivers::load_conn_spec_by_id(&state.pg, cid).await {
            if spec.password.trim().is_empty() { spec.password = stored.password; }
            if spec.ssh_password.trim().is_empty() { spec.ssh_password = stored.ssh_password; }
            if spec.ssh_key_file.trim().is_empty() { spec.ssh_key_file = stored.ssh_key_file; }
        }
    }

    match db_drivers::test_connection(&spec, &state.ssh).await {
        Ok(msg) => (
            StatusCode::OK,
            Json(serde_json::json!({ "success": true, "message": msg })),
        ),
        Err(msg) => (
            StatusCode::OK,
            Json(serde_json::json!({ "success": false, "message": msg })),
        ),
    }
}

async fn list_schemas(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> impl IntoResponse {
    let conn = match load_connection(&state.pg, &id).await {
        Ok(c) => c,
        Err(err) => return err,
    };
    let spec = record_to_spec(&conn);
    match db_drivers::list_schemas(&spec, &state.ssh).await {
        Ok(rows) => (StatusCode::OK, Json(serde_json::json!(rows))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e })),
        ),
    }
}

async fn list_tables(
    State(state): State<AppState>,
    Path((id, schema)): Path<(String, String)>,
) -> impl IntoResponse {
    let conn = match load_connection(&state.pg, &id).await {
        Ok(c) => c,
        Err(err) => return err,
    };
    let spec = record_to_spec(&conn);
    match db_drivers::list_tables(&spec, &state.ssh, &schema).await {
        Ok(rows) => (StatusCode::OK, Json(serde_json::json!(rows))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e })),
        ),
    }
}

async fn list_columns(
    State(state): State<AppState>,
    Path((id, schema, table)): Path<(String, String, String)>,
) -> impl IntoResponse {
    let conn = match load_connection(&state.pg, &id).await {
        Ok(c) => c,
        Err(err) => return err,
    };
    let spec = record_to_spec(&conn);
    match db_drivers::list_columns(&spec, &state.ssh, &schema, &table).await {
        Ok(rows) => (StatusCode::OK, Json(serde_json::json!(rows))),
        Err(e) => (
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({ "error": e })),
        ),
    }
}

