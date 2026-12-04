use axum::{routing::{get, patch, post, put}, Router};
use crate::features::AppState;

pub mod crud;
pub mod ingestion;
pub mod models;

pub use ingestion::process_webhook_ingestion;
pub use models::{row_to_webhook, WebhookConfigDto, WEBHOOK_DLQ_KEY, WEBHOOK_QUEUE_KEY};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/v1/webhooks/catch/:slug", post(ingestion::catch_webhook).get(crud::probe_webhook))
        .route("/api/webhooks/catch/:slug", post(ingestion::catch_webhook).get(crud::probe_webhook))
        .route("/api/webhooks", get(crud::list_webhooks).post(crud::create_webhook))
        .route("/api/webhooks/groups/rename", put(crud::rename_webhook_group))
        .route("/api/webhooks/queue/stats", get(crud::get_queue_stats))
        .route("/api/webhooks/dlq/replay", post(crud::replay_dlq))
        .route("/api/webhooks/:id", get(crud::get_webhook).put(crud::update_webhook).delete(crud::delete_webhook))
        .route("/api/webhooks/:id/toggle-active", patch(crud::toggle_active))
        .route("/api/webhooks/:id/group", patch(crud::patch_group))
        .route("/api/webhooks/:id/logs", get(crud::get_logs).delete(crud::clear_logs))
        .route("/api/webhooks/:id/test-alert", post(crud::test_alert))
}
