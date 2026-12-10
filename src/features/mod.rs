use axum::{extract::State, response::IntoResponse, routing::get, Json, Router};
use serde_json::Value;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{broadcast, RwLock};

pub mod api_builder;
pub mod auth;
pub mod compare;
pub mod connections;
pub mod core;
pub mod dwh;
pub mod s3_gallery;
pub mod schedulers;
pub mod telegram;
pub mod webhooks;

use crate::infra::config::AppConfig;
use crate::infra::s3_service::S3Service;
use crate::infra::ssh_tunnel::SshTunnelManager;

#[derive(Clone, Debug)]
pub struct RealtimeEvent {
    pub event: String,
    pub data: Value,
}

#[derive(Clone)]
pub struct AppState {
    pub config: AppConfig,
    pub pg: PgPool,
    pub redis: redis::Client,
    pub s3: S3Service,
    pub ssh: SshTunnelManager,
    pub http: reqwest::Client,
    pub realtime_hub: Arc<RwLock<HashMap<String, broadcast::Sender<RealtimeEvent>>>>,
    pub tg_rate_limiter: telegram::TelegramRateLimiter,
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/api/health", get(health))
        .merge(connections::router())
        .merge(compare::router())
        .merge(core::router())
        .merge(auth::router())
        .merge(api_builder::router())
        .merge(schedulers::router())
        .merge(webhooks::router())
        .merge(telegram::router())
        .merge(dwh::router())
        .merge(s3_gallery::admin::router())
        .merge(s3_gallery::folder_sync::router())
        .merge(s3_gallery::public::router())
        .with_state(state)
}

async fn health(State(state): State<AppState>) -> impl IntoResponse {
    let db_ok = sqlx::query_scalar::<_, i32>("SELECT 1")
        .fetch_one(&state.pg)
        .await
        .is_ok();

    let redis_ok = match state.redis.get_multiplexed_async_connection().await {
        Ok(mut conn) => redis::cmd("PING")
            .query_async::<String>(&mut conn)
            .await
            .map(|s| s.eq_ignore_ascii_case("PONG"))
            .unwrap_or(false),
        Err(_) => false,
    };

    Json(serde_json::json!({
        "status": if db_ok && redis_ok { "UP" } else { "DEGRADED" },
        "engine": "darkosync-rust (axum)",
        "schedulingEnabled": state.config.scheduling_enabled,
        "dbConnected": db_ok,
        "redisConnected": redis_ok
    }))
}
