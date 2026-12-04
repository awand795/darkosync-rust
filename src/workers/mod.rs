pub mod cron_dispatcher;
pub mod queues;
pub mod telegram_workers;

use crate::features::AppState;

pub fn spawn_background_workers(state: AppState) {
    if !state.config.scheduling_enabled {
        tracing::info!("Background schedulers & workers DISABLED (APP_SCHEDULING_ENABLED=false)");
        return;
    }
    tracing::info!("Starting background schedulers & Redis queue workers...");

    tokio::spawn(queues::webhook_queue_loop(state.clone()));
    tokio::spawn(queues::trigger_retry_loop(state.clone()));
    tokio::spawn(queues::trigger_dlq_loop(state.clone()));
    tokio::spawn(queues::telegram_queue_loop(state.clone()));
    tokio::spawn(queues::telegram_retry_loop(state.clone()));
    tokio::spawn(telegram_workers::telegram_polling_loop(state.clone()));
    tokio::spawn(telegram_workers::telegram_watcher_loop(state.clone()));
    tokio::spawn(telegram_workers::pg_listen_notify_watcher_loop(state.clone()));
    tokio::spawn(cron_dispatcher::debezium_auto_heal_loop(state.clone()));
    tokio::spawn(cron_dispatcher::cron_dispatcher_loop(state.clone()));
    tokio::spawn(cron_dispatcher::token_cleanup_loop(state));
}
