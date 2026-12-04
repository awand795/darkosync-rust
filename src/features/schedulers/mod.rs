use axum::{routing::{delete, get, patch, post, put}, Router};
use crate::features::AppState;

pub mod api_schedulers;
pub mod compare_jobs;
pub mod mv_pipelines;

pub use api_schedulers::{
    bundle_payload_as_rows, execute_api_scheduler_and_save, execute_dlq_replay,
    execute_trigger_with_params, ingest_rows_to_target, push_trigger_retry_zset,
    TRIGGER_DLQ_KEY, TRIGGER_RETRY_ZSET_KEY,
};
pub use compare_jobs::execute_compare_job;

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/api-schedulers", get(api_schedulers::list_api_schedulers).post(api_schedulers::create_api_scheduler))
        .route("/api/api-schedulers/groups/rename", put(api_schedulers::rename_api_scheduler_group))
        .route("/api/api-schedulers/groups/:group_name", delete(api_schedulers::delete_api_scheduler_group))
        .route("/api/api-schedulers/test", post(api_schedulers::test_api_scheduler))
        .route("/api/api-schedulers/mv-pipelines", get(mv_pipelines::list_mv_pipelines))
        .route("/api/api-schedulers/mv-pipelines/tables", get(mv_pipelines::list_mv_tables))
        .route("/api/api-schedulers/mv-pipelines/inspect", get(mv_pipelines::inspect_mv_source))
        .route("/api/api-schedulers/mv-pipelines/deploy", post(mv_pipelines::deploy_mv_pipeline))
        .route("/api/api-schedulers/mv-pipelines/:mv_name", delete(mv_pipelines::delete_mv_pipeline))
        .route("/api/api-schedulers/:id", get(api_schedulers::get_api_scheduler).put(api_schedulers::update_api_scheduler).delete(api_schedulers::delete_api_scheduler))
        .route("/api/api-schedulers/:id/group", patch(api_schedulers::patch_api_scheduler_group))
        .route("/api/api-schedulers/:id/run-now", post(api_schedulers::run_api_scheduler_now))
        .route("/api/schedules", get(compare_jobs::list_schedules).post(compare_jobs::create_schedule))
        .route("/api/schedules/groups/rename", put(compare_jobs::rename_schedule_group))
        .route("/api/schedules/groups/:group_name", delete(compare_jobs::delete_schedule_group))
        .route("/api/schedules/results/:result_id/rows", get(compare_jobs::get_schedule_result_rows))
        .route("/api/schedules/:id", put(compare_jobs::update_schedule).delete(compare_jobs::delete_schedule))
        .route("/api/schedules/:id/group", patch(compare_jobs::patch_schedule_group))
        .route("/api/schedules/:id/results", get(compare_jobs::get_schedule_results).delete(compare_jobs::clear_schedule_results))
        .route("/api/schedules/:id/trigger", post(compare_jobs::trigger_schedule_job))
}
