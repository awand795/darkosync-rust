use axum::{
    routing::{delete, get, post, put},
    Router,
};

use crate::features::AppState;

pub mod clickhouse_ops;
pub mod deploy;
pub mod kafka_client;
pub mod optimize;
pub mod pipelines;
pub mod wal_alerts;

pub use optimize::run_clickhouse_optimize;
pub use wal_alerts::evaluate_wal_schedule;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/dwh/deploy", post(deploy::deploy_pipeline))
        .route("/api/dwh/pipelines", get(pipelines::list_pipelines))
        .route("/api/dwh/pipelines/:connector_name/action", post(pipelines::connector_action))
        .route("/api/dwh/pipelines/:connector_name", delete(pipelines::delete_connector))
        .route("/api/dwh/pipelines/:connector_name/config", get(pipelines::get_connector_config).put(pipelines::update_connector_config))
        .route("/api/dwh/pipelines/:connector_name/peek", get(pipelines::peek_topic))
        .route("/api/dwh/pipelines/group/:deploy_id", delete(clickhouse_ops::delete_pipeline_group))
        .route("/api/dwh/pipelines/query/:deploy_id", get(pipelines::get_pipeline_query))
        .route("/api/dwh/pipelines/metadata/:deploy_id", get(pipelines::get_pipeline_metadata))
        .route("/api/dwh/pipelines/sources/:deploy_id", get(pipelines::get_pipeline_sources))
        .route("/api/dwh/pipelines/add-source/:deploy_id", post(pipelines::add_source_to_pipeline))
        .route("/api/dwh/pipelines/resync/:deploy_id", post(clickhouse_ops::resync_pipeline))
        .route("/api/dwh/pipelines/backfill-cdc/:deploy_id", post(clickhouse_ops::backfill_cdc_pipeline))
        .route("/api/dwh/pipelines/update-query/:deploy_id", post(clickhouse_ops::update_pipeline_query))
        .route("/api/dwh/pipelines/rename/:deploy_id", post(clickhouse_ops::rename_pipeline))
        .route("/api/dwh/pipelines/progress/:deploy_id", get(pipelines::get_pipeline_progress))
        .route("/api/dwh/replication-slots", get(wal_alerts::list_replication_slots))
        .route("/api/dwh/replication-slots/cleanup", post(wal_alerts::cleanup_replication_slots))
        .route("/api/dwh/optimize-schedules", get(optimize::list_optimize_schedules).post(optimize::create_optimize_schedule))
        .route("/api/dwh/optimize-schedules/:id", put(optimize::update_optimize_schedule).delete(optimize::delete_optimize_schedule))
        .route("/api/dwh/optimize-schedules/:id/active", put(optimize::toggle_optimize_schedule))
        .route("/api/dwh/optimize-schedules/:id/run", post(optimize::run_optimize_schedule_now))
        .route("/api/wal-alert-schedules", get(wal_alerts::list_wal_schedules).post(wal_alerts::create_wal_schedule))
        .route("/api/wal-alert-schedules/:id", get(wal_alerts::get_wal_schedule).put(wal_alerts::update_wal_schedule).delete(wal_alerts::delete_wal_schedule))
        .route("/api/wal-alert-schedules/:id/active", put(wal_alerts::toggle_wal_schedule))
        .route("/api/wal-alert-schedules/:id/test", post(wal_alerts::test_wal_schedule))
}
