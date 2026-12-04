use axum::{
    routing::{delete, get, post, put},
    Router,
};

use crate::features::AppState;

pub mod endpoint_targets;
pub mod file_upload;
pub mod groups;
pub mod konsolidasi;
pub mod notifications;
pub mod realtime;
pub mod sequences;
pub mod system_monitor;
pub mod templates;

pub use groups::ensure_app_group;
pub use notifications::send_notification_to_channels;
pub use realtime::broadcast_realtime_event;
pub use system_monitor::collect_system_metrics;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/templates", get(templates::list_templates).post(templates::create_template))
        .route("/api/templates/:id", put(templates::update_template).delete(templates::delete_template))
        .route("/api/groups", get(groups::list_groups).post(groups::create_group).delete(groups::delete_group))
        .route("/api/groups/rename", put(groups::rename_group))
        .route("/api/groups/telegram/assign", post(groups::assign_telegram_group))
        .route("/api/notification-channels", get(notifications::list_channels).post(notifications::create_channel))
        .route("/api/notification-channels/:id", put(notifications::update_channel).delete(notifications::delete_channel))
        .route("/api/endpoint-targets", get(endpoint_targets::list_targets).post(endpoint_targets::create_target))
        .route("/api/endpoint-targets/:id", get(endpoint_targets::get_target).put(endpoint_targets::update_target).delete(endpoint_targets::delete_target))
        .route("/api/endpoint-targets/test", post(endpoint_targets::test_target))
        .route("/api/sequence/list", get(sequences::list_sequences))
        .route("/api/sequence/create", post(sequences::create_sequence))
        .route("/api/sequence/next", post(sequences::next_sequence))
        .route("/api/sequence/preview", get(sequences::preview_sequence))
        .route("/api/sequence/:key", delete(sequences::delete_sequence))
        .route("/api/sequence/reset/:key", post(sequences::reset_sequence))
        .route("/api/realtime/stream", get(realtime::realtime_stream))
        .route("/api/realtime/broadcast", post(realtime::realtime_broadcast))
        .route("/api/system-monitor/metrics", get(system_monitor::system_metrics))
        .route("/api/system-alert-schedules", get(system_monitor::list_system_alerts).post(system_monitor::create_system_alert))
        .route("/api/system-alert-schedules/:id", get(system_monitor::get_system_alert).put(system_monitor::update_system_alert).delete(system_monitor::delete_system_alert))
        .route("/api/system-alert-schedules/:id/active", put(system_monitor::toggle_system_alert))
        .route("/api/system-alert-schedules/:id/test", post(system_monitor::test_system_alert))
        .route("/api/file-upload/upload", post(file_upload::file_upload_csv_excel))
        .route("/api/file-upload/tables", get(file_upload::list_uploaded_tables))
        .route("/api/file-upload/tables/:table_name/preview", get(file_upload::preview_uploaded_table))
        .route("/api/file-upload/tables/:table_name", put(file_upload::update_uploaded_table).delete(file_upload::delete_uploaded_table))
        .route("/api/konsolidasi", post(konsolidasi::konsolidasi_dispatch))
        .route("/konsolidasi/api", post(konsolidasi::konsolidasi_dispatch))
}
