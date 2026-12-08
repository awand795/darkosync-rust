use std::env;

#[derive(Clone, Debug)]
pub struct AppConfig {
    pub port: u16,
    pub database_url: String,
    pub db_schema: String,
    pub redis_url: String,
    pub scheduling_enabled: bool,
    pub jwt_secret: String,
    pub debezium_base_url: String,
    pub kafka_bootstrap_servers: String,
    pub consolidation_db_url: Option<String>,
    #[allow(dead_code)]
    pub consolidation_db_user: Option<String>,
    #[allow(dead_code)]
    pub consolidation_db_password: Option<String>,
    pub ginee_base_url: String,
    pub public_backend_url: String,
    pub smtp_host: Option<String>,
    pub smtp_port: u16,
    pub smtp_user: Option<String>,
    pub smtp_pass: Option<String>,
    pub smtp_from: Option<String>,
    pub smtp_from_name: String,
}

impl AppConfig {
    pub fn from_env() -> Self {
        let port = env::var("PORT")
            .ok()
            .and_then(|v| v.parse::<u16>().ok())
            .unwrap_or(8081);

        let db_schema = env::var("DB_SCHEMA")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "sch_sync".to_string());

        let database_url = env::var("DATABASE_URL")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| {
                if let Some(db_host) = env::var("DB_HOST").ok().map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) {
                    let db_port = env::var("DB_PORT").unwrap_or_else(|_| "5432".into());
                    let db_name = env::var("DB_NAME").unwrap_or_else(|_| "data_setting_sync".into());
                    let db_user = env::var("DB_USER").unwrap_or_else(|_| "postgres".into());
                    let db_pass = env::var("DB_PASSWORD").unwrap_or_default();
                    let eu = urlencoding::encode(&db_user);
                    let ep = urlencoding::encode(&db_pass);
                    let search_opt = format!("-c search_path={db_schema},public");
                    let opts = urlencoding::encode(&search_opt);
                    format!("postgres://{eu}:{ep}@{db_host}:{db_port}/{db_name}?options={opts}")
                } else {
                    "postgres://postgres:rustlocal@127.0.0.1:5433/darkosync_rust".to_string()
                }
            });

        let redis_url = env::var("REDIS_URL")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| {
                if let Some(r_host) = env::var("REDIS_HOST").ok().map(|s| s.trim().to_string()).filter(|s| !s.is_empty()) {
                    let r_port = env::var("REDIS_PORT").unwrap_or_else(|_| "6379".into());
                    let r_pass = env::var("REDIS_PASSWORD").unwrap_or_default();
                    if r_pass.is_empty() {
                        format!("redis://{r_host}:{r_port}")
                    } else {
                        let ep = urlencoding::encode(&r_pass);
                        format!("redis://:{ep}@{r_host}:{r_port}")
                    }
                } else {
                    "redis://127.0.0.1:6380".to_string()
                }
            });

        let scheduling_enabled = env::var("APP_SCHEDULING_ENABLED")
            .map(|v| v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);

        let jwt_secret = env::var("JWT_SECRET")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "CHANGE_ME_IN_PRODUCTION_use_env_var".to_string());

        let debezium_base_url = env::var("DEBEZIUM_BASE_URL")
            .unwrap_or_else(|_| "http://debezium:8083".to_string());

        let kafka_bootstrap_servers = env::var("KAFKA_BOOTSTRAP_SERVERS")
            .unwrap_or_else(|_| "kafka:9092".to_string());

        let consolidation_db_url = env::var("CONSOLIDATION_DB_URL")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let consolidation_db_user = env::var("CONSOLIDATION_DB_USER")
            .ok()
            .filter(|s| !s.trim().is_empty());
        let consolidation_db_password = env::var("CONSOLIDATION_DB_PASSWORD")
            .ok()
            .filter(|s| !s.trim().is_empty());

        let ginee_base_url = env::var("GINEE_BASE_URL")
            .unwrap_or_else(|_| "https://api.ginee.com".to_string());

        let public_backend_url = env::var("PUBLIC_BACKEND_URL")
            .unwrap_or_else(|_| format!("http://localhost:{port}"));

        let smtp_host = env::var("MAIL_HOST")
            .or_else(|_| env::var("SMTP_HOST"))
            .ok()
            .filter(|s| !s.trim().is_empty());
        let smtp_port = env::var("MAIL_PORT")
            .or_else(|_| env::var("SMTP_PORT"))
            .ok()
            .and_then(|v| v.parse::<u16>().ok())
            .unwrap_or(587);
        let smtp_user = env::var("MAIL_USERNAME")
            .or_else(|_| env::var("SMTP_USER"))
            .ok()
            .filter(|s| !s.trim().is_empty());
        let smtp_pass = env::var("MAIL_PASSWORD")
            .or_else(|_| env::var("SMTP_PASS"))
            .ok()
            .filter(|s| !s.trim().is_empty());
        let smtp_from = env::var("MAIL_FROM_ADDRESS")
            .or_else(|_| env::var("SMTP_FROM"))
            .ok()
            .filter(|s| !s.trim().is_empty());
        let smtp_from_name = env::var("MAIL_FROM_NAME")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "Darkotech".to_string());

        Self {
            port,
            database_url,
            db_schema,
            redis_url,
            scheduling_enabled,
            jwt_secret,
            debezium_base_url,
            kafka_bootstrap_servers,
            consolidation_db_url,
            consolidation_db_user,
            consolidation_db_password,
            ginee_base_url,
            public_backend_url,
            smtp_host,
            smtp_port,
            smtp_user,
            smtp_pass,
            smtp_from,
            smtp_from_name,
        }
    }
}
