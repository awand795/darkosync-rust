use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize, sqlx::FromRow)]
#[serde(rename_all = "camelCase")]
pub struct ApiEndpointDto {
    #[serde(default)]
    pub id: String,
    pub name: String,
    pub method: String,
    pub endpoint_path: String,
    #[serde(default)]
    pub connection_id: String,
    #[serde(default)]
    pub sql_query: String,
    pub parameters: Option<String>,
    #[serde(default)]
    pub enable_pagination: bool,
    #[serde(alias = "public", default)]
    pub is_public: bool,
    #[serde(default)]
    pub allow_raw_sql: bool,
    pub ip_allowlist: Option<String>,
    #[serde(default = "def_general")]
    pub group_name: String,
    pub auth_token: Option<String>,
    pub required_app_id: Option<String>,
    #[serde(default = "def_api_key")]
    pub security_mode: String,
    pub allowed_roles: Option<String>,
    pub success_message: Option<String>,
    pub validation_rules: Option<String>,
    #[serde(default = "def_none")]
    pub auth_action: String,
    #[serde(default = "def_password")]
    pub password_param: String,
    #[serde(default = "def_pw_hash")]
    pub password_hash_column: String,
    #[serde(default = "def_15")]
    pub token_ttl_minutes: i32,
    #[serde(default = "def_30")]
    pub refresh_token_ttl_days: i32,
    #[serde(default)]
    pub enable_email_verification: bool,
    #[serde(default = "def_email")]
    pub email_param: String,
    pub verification_token_column: Option<String>,
    pub verification_status_column: Option<String>,
    pub verification_user_table: Option<String>,
    pub verification_mail_from: Option<String>,
    pub verification_email_subject: Option<String>,
    pub verification_email_template: Option<String>,
    pub verification_success_url: Option<String>,
    pub verification_endpoint_path: Option<String>,
    #[serde(default)]
    pub enable_file_upload: bool,
    #[serde(default = "def_foto")]
    pub file_param_name: String,
    #[serde(default = "def_exts")]
    pub allowed_extensions: String,
    #[serde(default = "def_10")]
    pub max_file_size_mb: i32,
    #[serde(default = "def_true")]
    pub auto_compress_image: bool,
    #[serde(default = "def_80")]
    pub image_quality_percent: i32,
    #[serde(default = "def_1920")]
    pub image_max_width: i32,
    #[serde(default = "def_1920")]
    pub image_max_height: i32,
    #[serde(default = "def_db")]
    pub file_storage_target: String,
    pub s3_token_id: Option<String>,
    pub s3_folder: Option<String>,
    pub s3_file_name_template: Option<String>,
    #[serde(default)]
    pub cron_enabled: bool,
    pub cron_expression: Option<String>,
    pub target_endpoint_id: Option<String>,
    pub target_url: Option<String>,
    #[serde(default = "def_post")]
    pub target_method: String,
    pub target_headers: Option<String>,
    pub notification_channel_id: Option<String>,
    #[serde(default)]
    pub notify_on_success: bool,
    #[serde(default = "def_true")]
    pub notify_on_failure: bool,
    pub last_push_at: Option<NaiveDateTime>,
    pub last_push_status: Option<String>,
    pub last_push_message: Option<String>,
    #[serde(default = "def_db")]
    pub endpoint_type: String,
    pub gateway_config: Option<String>,
    pub created_at: Option<NaiveDateTime>,
    pub updated_at: Option<NaiveDateTime>,
}

fn def_general() -> String { "General".into() }
fn def_api_key() -> String { "API_KEY".into() }
fn def_none() -> String { "NONE".into() }
fn def_password() -> String { "password".into() }
fn def_pw_hash() -> String { "password_hash".into() }
fn def_email() -> String { "email".into() }
fn def_foto() -> String { "foto".into() }
fn def_exts() -> String { "jpg,jpeg,png,webp".into() }
fn def_db() -> String { "DATABASE".into() }
fn def_post() -> String { "POST".into() }
fn def_15() -> i32 { 15 }
fn def_30() -> i32 { 30 }
fn def_10() -> i32 { 10 }
fn def_80() -> i32 { 80 }
fn def_1920() -> i32 { 1920 }
fn def_true() -> bool { true }

pub const SELECT_ALL_COLS: &str = r#"
SELECT id, name, method, endpoint_path, connection_id, sql_query, parameters,
       enable_pagination, is_public, allow_raw_sql, ip_allowlist, group_name,
       auth_token, required_app_id, security_mode, allowed_roles, success_message,
       validation_rules, auth_action, password_param, password_hash_column,
       token_ttl_minutes, refresh_token_ttl_days, enable_email_verification,
       email_param, verification_token_column, verification_status_column,
       verification_user_table, verification_mail_from, verification_email_subject,
       verification_email_template, verification_success_url, verification_endpoint_path,
       enable_file_upload, file_param_name, allowed_extensions, max_file_size_mb,
       auto_compress_image, image_quality_percent, image_max_width, image_max_height,
       file_storage_target, s3_token_id, s3_folder, s3_file_name_template,
       cron_enabled, cron_expression, target_endpoint_id, target_url, target_method,
       target_headers, notification_channel_id, notify_on_success, notify_on_failure,
       last_push_at, last_push_status, last_push_message, endpoint_type, gateway_config,
       created_at, updated_at
FROM api_endpoints
"#;

