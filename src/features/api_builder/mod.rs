use axum::{
    routing::{any, delete, get, patch, post, put},
    Router,
};

use crate::features::AppState;

pub mod crud;
pub mod gateway;
pub mod js_engine;
pub mod models;
pub mod runtime;
pub mod upload;

pub use crud::execute_endpoint_push_by_id;
pub use upload::{extract_client_ip, is_ip_allowed};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/api-builder", get(crud::list_endpoints).post(crud::create_endpoint))
        .route("/api/api-builder/groups/rename", put(crud::rename_endpoint_group))
        .route("/api/api-builder/groups/:group_name", delete(crud::delete_endpoint_group))
        .route("/api/api-builder/test-query", post(crud::test_query))
        .route("/api/api-builder/test-push", post(crud::test_push))
        .route("/api/api-builder/:id", get(crud::get_endpoint).put(crud::update_endpoint).delete(crud::delete_endpoint))
        .route("/api/api-builder/:id/ip-allowlist", patch(crud::patch_ip_allowlist))
        .route("/api/api-builder/:id/group", patch(crud::patch_group))
        .route("/api/api-builder/:id/share", post(crud::create_share_token))
        .route("/api/api-builder/:id/run-cron-now", post(crud::run_cron_now))
        .route("/api/share/:token", get(crud::consume_share_token))
        .route("/api/data/*path", any(runtime::dynamic_data_handler))
}
