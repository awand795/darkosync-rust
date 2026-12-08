#![recursion_limit = "256"]

mod features;
mod infra;
mod workers;

use axum::extract::DefaultBodyLimit;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tower_http::cors::{Any, CorsLayer};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use crate::features::telegram::TelegramRateLimiter;
use crate::features::{build_router, AppState};
use crate::infra::config::AppConfig;
use crate::infra::s3_service::S3Service;
use crate::infra::ssh_tunnel::SshTunnelManager;

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();

    tracing_subscriber::registry()
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "darkosync_rust=info,tower_http=info".into()),
        )
        .with(tracing_subscriber::fmt::layer())
        .init();

    let config = AppConfig::from_env();
    tracing::info!(
        "Starting DarkoSync Rust Backend on port {} (scheduling_enabled={})",
        config.port,
        config.scheduling_enabled
    );

    let pg = infra::db::connect_postgres(&config.database_url, &config.db_schema)
        .await
        .expect("Failed to connect to local PostgreSQL");
    tracing::info!("Connected to local PostgreSQL metadata DB");

    let redis = redis::Client::open(config.redis_url.clone()).expect("Invalid REDIS_URL");

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("reqwest client");

    let state = AppState {
        config: config.clone(),
        pg,
        redis,
        s3: S3Service::new(),
        ssh: SshTunnelManager::new(),
        http,
        realtime_hub: Arc::new(RwLock::new(HashMap::new())),
        tg_rate_limiter: TelegramRateLimiter::new(),
    };

    workers::spawn_background_workers(state.clone());

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    let app = build_router(state)
        .layer(DefaultBodyLimit::max(50 * 1024 * 1024))
        .layer(cors);
    let addr = SocketAddr::from(([0, 0, 0, 0], config.port));

    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .expect("Failed to bind TCP port");

    axum::serve(listener, app)
        .await
        .expect("Server error");
}
