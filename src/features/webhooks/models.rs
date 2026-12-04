use chrono::NaiveDateTime;
use serde::{Deserialize, Serialize};
use sqlx::Row;

pub const WEBHOOK_QUEUE_KEY: &str = "darkosync:webhooks:queue";
pub const WEBHOOK_DLQ_KEY: &str = "darkosync:webhooks:dlq";

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookConfigDto {
    #[serde(default)]
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub slug: String,
    pub description: Option<String>,
    #[serde(default = "default_group")]
    pub group_name: Option<String>,
    pub secret_header_name: Option<String>,
    pub secret_header_value: Option<String>,
    pub ip_allowlist: Option<String>,
    pub target_connection_id: Option<String>,
    pub target_table: Option<String>,
    #[serde(default = "default_kode")]
    pub kode_data: Option<String>,
    #[serde(default)]
    pub enable_enrichment: bool,
    pub enrichment_filter_status: Option<String>,
    pub enrichment_target_connection_id: Option<String>,
    pub enrichment_target_table: Option<String>,
    pub enrichment_kode_data: Option<String>,
    pub enrichment_ginee_access_key: Option<String>,
    pub enrichment_ginee_secret_key: Option<String>,
    pub trigger_api_scheduler_id: Option<String>,
    #[serde(default)]
    pub trigger_api_scheduler_id_list: Vec<String>,
    pub trigger_filter_key: Option<String>,
    pub trigger_filter_value: Option<String>,
    pub trigger_param_key: Option<String>,
    pub trigger_param_target: Option<String>,
    pub trigger_filter_rules: Option<String>,
    pub trigger_param_mapping: Option<String>,
    pub notification_channel_id: Option<String>,
    #[serde(default = "default_true", alias = "isActive")]
    pub active: bool,
    pub created_at: Option<NaiveDateTime>,
    pub updated_at: Option<NaiveDateTime>,
    pub last_triggered_at: Option<NaiveDateTime>,
    pub last_status: Option<String>,
    pub last_message: Option<String>,
    #[serde(default)]
    pub total_requests: i64,
    #[serde(default)]
    pub success_count: i64,
    #[serde(default)]
    pub failure_count: i64,
}

fn default_group() -> Option<String> {
    Some("General".into())
}
fn default_kode() -> Option<String> {
    Some("WEBHOOK".into())
}
fn default_true() -> bool {
    true
}

pub fn row_to_webhook(r: &sqlx::postgres::PgRow) -> WebhookConfigDto {
    let trig_id: Option<String> = r.try_get("trigger_api_scheduler_id").ok().flatten();
    let trig_list: Vec<String> = trig_id
        .as_deref()
        .unwrap_or("")
        .split(|c: char| c == ',' || c == ';' || c.is_whitespace())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    WebhookConfigDto {
        id: r.try_get("id").unwrap_or_default(),
        name: r.try_get("name").unwrap_or_default(),
        slug: r.try_get("slug").unwrap_or_default(),
        description: r.try_get("description").ok().flatten(),
        group_name: Some(
            r.try_get::<Option<String>, _>("group_name")
                .ok()
                .flatten()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| "General".into()),
        ),
        secret_header_name: r.try_get("secret_header_name").ok().flatten(),
        secret_header_value: r.try_get("secret_header_value").ok().flatten(),
        ip_allowlist: r.try_get("ip_allowlist").ok().flatten(),
        target_connection_id: r.try_get("target_connection_id").ok().flatten(),
        target_table: r.try_get("target_table").ok().flatten(),
        kode_data: r.try_get("kode_data").ok().flatten(),
        enable_enrichment: r.try_get("enable_enrichment").unwrap_or(false),
        enrichment_filter_status: r.try_get("enrichment_filter_status").ok().flatten(),
        enrichment_target_connection_id: r.try_get("enrichment_target_connection_id").ok().flatten(),
        enrichment_target_table: r.try_get("enrichment_target_table").ok().flatten(),
        enrichment_kode_data: r.try_get("enrichment_kode_data").ok().flatten(),
        enrichment_ginee_access_key: r.try_get("enrichment_ginee_access_key").ok().flatten(),
        enrichment_ginee_secret_key: r.try_get("enrichment_ginee_secret_key").ok().flatten(),
        trigger_api_scheduler_id: trig_id,
        trigger_api_scheduler_id_list: trig_list,
        trigger_filter_key: r.try_get("trigger_filter_key").ok().flatten(),
        trigger_filter_value: r.try_get("trigger_filter_value").ok().flatten(),
        trigger_param_key: r.try_get("trigger_param_key").ok().flatten(),
        trigger_param_target: r.try_get("trigger_param_target").ok().flatten(),
        trigger_filter_rules: r.try_get("trigger_filter_rules").ok().flatten(),
        trigger_param_mapping: r.try_get("trigger_param_mapping").ok().flatten(),
        notification_channel_id: r.try_get("notification_channel_id").ok().flatten(),
        active: r.try_get("is_active").unwrap_or(true),
        created_at: r.try_get("created_at").ok().flatten(),
        updated_at: r.try_get("updated_at").ok().flatten(),
        last_triggered_at: r.try_get("last_triggered_at").ok().flatten(),
        last_status: r.try_get("last_status").ok().flatten(),
        last_message: r.try_get("last_message").ok().flatten(),
        total_requests: r.try_get("total_requests").unwrap_or(0),
        success_count: r.try_get("success_count").unwrap_or(0),
        failure_count: r.try_get("failure_count").unwrap_or(0),
    }
}

pub fn sanitize_slug(raw: &str) -> String {
    let mut s = raw
        .trim()
        .to_ascii_lowercase()
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '-' })
        .collect::<String>();
    while s.contains("--") {
        s = s.replace("--", "-");
    }
    s.trim_matches('-').to_string()
}

