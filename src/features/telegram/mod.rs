use axum::{routing::{delete, get, post, put}, Router};
use crate::features::AppState;

pub mod bots_contacts;
pub mod commands;
pub mod external;
pub mod logs;
pub mod schedules;
pub mod sender;
pub mod watchers;

pub use schedules::run_telegram_schedule_now;
pub use sender::{
    schedule_telegram_retry_or_dlq, send_telegram_message_with_markup,
    send_telegram_message_with_outcome, SendOutcome, TelegramRateLimiter, TELEGRAM_QUEUE_KEY,
    TELEGRAM_RETRY_ZSET_KEY,
};
pub use watchers::{execute_watcher_polling_cycle, row_to_watcher};

pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/telegram/bots", get(bots_contacts::list_bots).post(bots_contacts::create_bot))
        .route("/api/telegram/bots/test", post(bots_contacts::test_bot_token))
        .route("/api/telegram/bots/:id", put(bots_contacts::update_bot).delete(bots_contacts::delete_bot))
        .route("/api/telegram/bots/:id/polling", put(bots_contacts::toggle_bot_polling))
        .route("/api/telegram/webhook/:bot_id", post(crate::workers::telegram_workers::telegram_webhook_handler))
        .route("/api/telegram/commands", get(commands::list_commands).post(commands::create_command))
        .route("/api/telegram/commands/:id", put(commands::update_command).delete(commands::delete_command))
        .route("/api/telegram/commands/sync/:bot_id", post(commands::sync_commands_now))
        .route("/api/telegram/contacts", get(bots_contacts::list_contacts).post(bots_contacts::upsert_contact))
        .route("/api/telegram/contacts/:id", put(bots_contacts::update_contact).delete(bots_contacts::delete_contact))
        .route("/api/telegram/contacts/:id/toggle", put(bots_contacts::toggle_contact))
        .route("/api/telegram/preview", post(schedules::preview_message))
        .route("/api/telegram/send-manual", post(schedules::send_manual))
        .route("/api/telegram/schedules", get(schedules::list_schedules).post(schedules::create_schedule))
        .route("/api/telegram/schedules/:id", put(schedules::update_schedule).delete(schedules::delete_schedule))
        .route("/api/telegram/schedules/:id/toggle", put(schedules::toggle_schedule))
        .route("/api/telegram/schedules/:id/run-now", post(schedules::run_schedule_now))
        .route("/api/telegram/logs", get(logs::list_logs).delete(logs::clear_logs))
        .route("/api/telegram/watchers", get(watchers::list_watchers).post(watchers::create_watcher))
        .route("/api/telegram/watchers/:id", put(watchers::update_watcher).delete(watchers::delete_watcher))
        .route("/api/telegram/watchers/:id/toggle", put(watchers::toggle_watcher))
        .route("/api/telegram/watchers/:id/run-now", post(watchers::run_watcher_now))
        .route("/api/telegram/watchers/:id/reset-watermark", post(watchers::reset_watcher_watermark))
        .route("/api/telegram/external/tokens", get(external::list_api_tokens))
        .route("/api/telegram/external/tokens/generate", post(external::generate_api_token))
        .route("/api/telegram/external/tokens/:id/toggle", put(external::toggle_api_token))
        .route("/api/telegram/external/tokens/:id", delete(external::delete_api_token))
        .route("/api/telegram/external/test", post(external::external_test_send))
        .route("/api/telegram/external/send", post(external::external_send))
        .route("/api/v1/telegram/external/send", post(external::external_send))
        .route("/api/telegram/external/trigger/:watcher_id", post(external::external_trigger_watcher))
        .route("/api/v1/telegram/external/trigger/:watcher_id", post(external::external_trigger_watcher))
        .route("/api/telegram/external/watchers", get(external::ext_list_watchers).post(external::ext_create_watcher))
        .route("/api/v1/telegram/external/watchers", get(external::ext_list_watchers).post(external::ext_create_watcher))
        .route("/api/telegram/external/watchers/:id", put(external::ext_update_watcher).delete(external::ext_delete_watcher))
        .route("/api/v1/telegram/external/watchers/:id", put(external::ext_update_watcher).delete(external::ext_delete_watcher))
        .route("/api/telegram/external/watchers/:id/toggle", put(external::ext_toggle_watcher))
        .route("/api/v1/telegram/external/watchers/:id/toggle", put(external::ext_toggle_watcher))
        .route("/api/telegram/external/overview", get(external::ext_overview))
        .route("/api/v1/telegram/external/overview", get(external::ext_overview))
        .route("/api/telegram/external/contacts", get(external::ext_contacts))
        .route("/api/v1/telegram/external/contacts", get(external::ext_contacts))
        .route("/api/telegram/external/connections", get(external::ext_connections))
        .route("/api/v1/telegram/external/connections", get(external::ext_connections))
        .route("/api/telegram/external/bots", get(external::ext_bots))
        .route("/api/v1/telegram/external/bots", get(external::ext_bots))
        .route("/api/telegram/external/schedules", get(external::ext_list_schedules).post(external::ext_create_schedule))
        .route("/api/v1/telegram/external/schedules", get(external::ext_list_schedules).post(external::ext_create_schedule))
        .route("/api/telegram/external/schedules/:id", delete(external::ext_delete_schedule))
        .route("/api/v1/telegram/external/schedules/:id", delete(external::ext_delete_schedule))
        .route("/api/telegram/external/schedules/:id/toggle", put(external::ext_toggle_schedule))
        .route("/api/v1/telegram/external/schedules/:id/toggle", put(external::ext_toggle_schedule))
        .route("/api/telegram/external/schedules/:id/run-now", post(external::ext_run_schedule))
        .route("/api/v1/telegram/external/schedules/:id/run-now", post(external::ext_run_schedule))
}
