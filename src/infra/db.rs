use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use std::time::Duration;

pub async fn connect_postgres(database_url: &str, db_schema: &str) -> Result<PgPool, sqlx::Error> {
    let schema = db_schema.trim().to_string();
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .min_connections(1)
        .acquire_timeout(Duration::from_secs(10))
        .after_connect(move |conn, _meta| {
            let schema = schema.clone();
            Box::pin(async move {
                sqlx::query("SET TIME ZONE 'Asia/Jakarta'")
                    .execute(&mut *conn)
                    .await?;
                if !schema.is_empty() {
                    let sql = format!("SET search_path TO {schema}, public");
                    sqlx::query(&sql).execute(&mut *conn).await?;
                }
                Ok(())
            })
        })
        .connect(database_url)
        .await?;

    init_schema(&pool).await?;
    Ok(pool)
}

async fn init_schema(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS connections (
            id VARCHAR(64) PRIMARY KEY,
            name VARCHAR(150) NOT NULL,
            type VARCHAR(50) NOT NULL,
            host VARCHAR(255) NOT NULL,
            port INTEGER NOT NULL,
            database_name VARCHAR(150) NOT NULL,
            schema_name VARCHAR(150),
            username VARCHAR(150) NOT NULL,
            password TEXT,
            ssl_mode VARCHAR(50) DEFAULT 'disable',
            is_dwh_source BOOLEAN DEFAULT FALSE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
    )
    .execute(pool)
    .await?;

    for alter_sql in [
        "ALTER TABLE connections ADD COLUMN IF NOT EXISTS schema_name VARCHAR(150)",
        "ALTER TABLE connections ADD COLUMN IF NOT EXISTS ssl_mode VARCHAR(50) DEFAULT 'disable'",
        "ALTER TABLE connections ADD COLUMN IF NOT EXISTS is_dwh_source BOOLEAN DEFAULT FALSE",
        "ALTER TABLE connections ADD COLUMN IF NOT EXISTS use_ssh BOOLEAN DEFAULT FALSE",
        "ALTER TABLE connections ADD COLUMN IF NOT EXISTS ssh_host VARCHAR(255)",
        "ALTER TABLE connections ADD COLUMN IF NOT EXISTS ssh_port INTEGER DEFAULT 22",
        "ALTER TABLE connections ADD COLUMN IF NOT EXISTS ssh_username VARCHAR(150)",
        "ALTER TABLE connections ADD COLUMN IF NOT EXISTS ssh_password TEXT",
        "ALTER TABLE connections ADD COLUMN IF NOT EXISTS ssh_key_file TEXT",
        "ALTER TABLE connections ADD COLUMN IF NOT EXISTS ssh_passphrase TEXT",
        "ALTER TABLE connections ADD COLUMN IF NOT EXISTS ssl_ca_file TEXT",
        "ALTER TABLE connections ADD COLUMN IF NOT EXISTS ssl_cert_file TEXT",
        "ALTER TABLE connections ADD COLUMN IF NOT EXISTS ssl_key_file TEXT",
        "ALTER TABLE connections ADD COLUMN IF NOT EXISTS read_only BOOLEAN DEFAULT FALSE",
    ] {
        let _ = sqlx::query(alter_sql).execute(pool).await;
    }

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS s3_profiles (
            id VARCHAR(64) PRIMARY KEY,
            name VARCHAR(150) NOT NULL,
            access_key VARCHAR(255) NOT NULL,
            secret_key TEXT NOT NULL,
            region VARCHAR(64) NOT NULL DEFAULT 'ap-southeast-1',
            endpoint_url TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
    )
    .execute(pool)
    .await?;

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS s3_api_tokens (
            id VARCHAR(64) PRIMARY KEY,
            name VARCHAR(150) NOT NULL,
            token VARCHAR(128) NOT NULL UNIQUE,
            profile_id VARCHAR(64) NOT NULL,
            bucket VARCHAR(255) NOT NULL,
            base_prefix TEXT,
            allow_get BOOLEAN NOT NULL DEFAULT TRUE,
            allow_upload BOOLEAN NOT NULL DEFAULT TRUE,
            allow_delete BOOLEAN NOT NULL DEFAULT TRUE,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
    )
    .execute(pool)
    .await?;

    let ddl_statements = [
        "CREATE SCHEMA IF NOT EXISTS sch_sync",
        "CREATE SCHEMA IF NOT EXISTS sch_excel",
        r#"
        CREATE TABLE IF NOT EXISTS templates (
            id VARCHAR(50) PRIMARY KEY,
            name VARCHAR(200) NOT NULL,
            app_mode VARCHAR(20) NOT NULL,
            source_connection_id VARCHAR(50),
            target_connection_id VARCHAR(50),
            table_mappings TEXT,
            custom_query_source TEXT,
            custom_query_target TEXT,
            query_primary_keys TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS app_groups (
            id SERIAL PRIMARY KEY,
            module VARCHAR(50) NOT NULL,
            name VARCHAR(100) NOT NULL,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT uq_app_groups_module_name UNIQUE (module, name)
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS notification_channels (
            id VARCHAR(255) PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            type VARCHAR(50) NOT NULL,
            bot_token TEXT,
            chat_id VARCHAR(255),
            webhook_url TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS endpoint_targets (
            id VARCHAR(50) PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            url TEXT NOT NULL,
            method VARCHAR(20) DEFAULT 'POST',
            headers TEXT,
            description TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS sch_sync.sequence_registry (
            id BIGSERIAL PRIMARY KEY,
            seq_key VARCHAR(100) NOT NULL UNIQUE,
            description TEXT,
            prefix VARCHAR(50) DEFAULT '',
            suffix VARCHAR(50) DEFAULT '',
            current_value BIGINT NOT NULL DEFAULT 0,
            pad_length INT NOT NULL DEFAULT 3,
            reset_type VARCHAR(20) NOT NULL DEFAULT 'NEVER',
            date_format VARCHAR(30) DEFAULT '',
            date_separator VARCHAR(5) DEFAULT '-',
            last_reset_date DATE,
            created_at TIMESTAMP DEFAULT NOW(),
            updated_at TIMESTAMP DEFAULT NOW()
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS system_alert_schedules (
            id VARCHAR(255) PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            target_disk VARCHAR(255) DEFAULT '/dev/sda2',
            disk_threshold_percent INT DEFAULT 70,
            ram_threshold_percent INT DEFAULT 80,
            check_disk BOOLEAN DEFAULT TRUE,
            check_ram BOOLEAN DEFAULT TRUE,
            cron_expression VARCHAR(255) NOT NULL DEFAULT '0 */5 * * * *',
            channel_ids TEXT,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            cooldown_minutes INT DEFAULT 30,
            last_run TIMESTAMP,
            last_status VARCHAR(50),
            last_alert_time TIMESTAMP,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS sch_excel._file_uploads (
            table_name VARCHAR(255) PRIMARY KEY,
            original_filename VARCHAR(255),
            file_type VARCHAR(50),
            description TEXT,
            row_count INT DEFAULT 0,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS api_endpoints (
            id VARCHAR(50) PRIMARY KEY,
            name VARCHAR(200) NOT NULL,
            method VARCHAR(10) NOT NULL,
            endpoint_path VARCHAR(255) NOT NULL UNIQUE,
            connection_id VARCHAR(50) NOT NULL,
            sql_query TEXT NOT NULL,
            parameters TEXT,
            enable_pagination BOOLEAN DEFAULT FALSE,
            is_public BOOLEAN DEFAULT FALSE,
            allow_raw_sql BOOLEAN DEFAULT FALSE,
            ip_allowlist TEXT,
            group_name VARCHAR(100) DEFAULT 'General',
            auth_token VARCHAR(255),
            required_app_id VARCHAR(100),
            security_mode VARCHAR(50) DEFAULT 'API_KEY',
            allowed_roles TEXT,
            success_message TEXT,
            validation_rules TEXT,
            auth_action VARCHAR(50) DEFAULT 'NONE',
            password_param VARCHAR(50) DEFAULT 'password',
            password_hash_column VARCHAR(50) DEFAULT 'password_hash',
            token_ttl_minutes INT DEFAULT 15,
            refresh_token_ttl_days INT DEFAULT 30,
            enable_email_verification BOOLEAN DEFAULT FALSE,
            email_param VARCHAR(50) DEFAULT 'email',
            verification_token_column VARCHAR(100),
            verification_status_column VARCHAR(100),
            verification_user_table VARCHAR(100),
            verification_mail_from TEXT,
            verification_email_subject TEXT,
            verification_email_template TEXT,
            verification_success_url TEXT,
            verification_endpoint_path VARCHAR(255),
            enable_file_upload BOOLEAN DEFAULT FALSE,
            file_param_name VARCHAR(100) DEFAULT 'foto',
            allowed_extensions VARCHAR(255) DEFAULT 'jpg,jpeg,png,webp',
            max_file_size_mb INT DEFAULT 10,
            auto_compress_image BOOLEAN DEFAULT TRUE,
            image_quality_percent INT DEFAULT 80,
            image_max_width INT DEFAULT 1920,
            image_max_height INT DEFAULT 1920,
            file_storage_target VARCHAR(30) DEFAULT 'DATABASE',
            s3_token_id VARCHAR(100),
            s3_folder TEXT,
            s3_file_name_template TEXT,
            cron_enabled BOOLEAN DEFAULT FALSE,
            cron_expression VARCHAR(255),
            target_endpoint_id VARCHAR(255),
            target_url TEXT,
            target_method VARCHAR(50) DEFAULT 'POST',
            target_headers TEXT,
            notification_channel_id TEXT,
            notify_on_success BOOLEAN DEFAULT FALSE,
            notify_on_failure BOOLEAN DEFAULT TRUE,
            last_push_at TIMESTAMP,
            last_push_status VARCHAR(50),
            last_push_message TEXT,
            endpoint_type VARCHAR(30) DEFAULT 'DATABASE',
            gateway_config TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS api_share_tokens (
            id VARCHAR(50) PRIMARY KEY,
            api_endpoint_id VARCHAR(50) NOT NULL REFERENCES api_endpoints(id) ON DELETE CASCADE,
            token VARCHAR(100) NOT NULL UNIQUE,
            is_used BOOLEAN DEFAULT FALSE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            used_at TIMESTAMP
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS sch_sync.auth_apps (
            id VARCHAR(100) PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            description TEXT,
            allowed_roles TEXT NOT NULL,
            access_token_ttl_minutes INT DEFAULT 15,
            refresh_token_ttl_days INT DEFAULT 30,
            is_active BOOLEAN DEFAULT TRUE,
            created_at TIMESTAMP DEFAULT NOW(),
            updated_at TIMESTAMP DEFAULT NOW()
        )
        "#,
        r#"
        INSERT INTO sch_sync.auth_apps (id, name, description, allowed_roles, access_token_ttl_minutes, refresh_token_ttl_days, is_active)
        VALUES ('bengkel-kim3', 'Bengkel KIM3', 'Default Multi-Tenant Auth App', 'CUSTOMER,SECURITY,SA,FOREMAN,MEKANIK,WAREHOUSE,ADMIN_INVOICE,ADMIN', 15, 30, TRUE)
        ON CONFLICT (id) DO NOTHING
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS sch_sync.users (
            id VARCHAR(255) PRIMARY KEY,
            app_id VARCHAR(100) NOT NULL DEFAULT 'bengkel-kim3',
            user_type VARCHAR(20) NOT NULL,
            role VARCHAR(50) NOT NULL,
            company_id VARCHAR(255),
            name VARCHAR(255) NOT NULL,
            email VARCHAR(255) NOT NULL,
            password_hash TEXT NOT NULL,
            phone VARCHAR(50),
            is_active BOOLEAN DEFAULT TRUE,
            created_at TIMESTAMP DEFAULT NOW(),
            updated_at TIMESTAMP DEFAULT NOW()
        )
        "#,
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_users_app_email ON sch_sync.users(app_id, LOWER(email))",
        r#"
        CREATE TABLE IF NOT EXISTS sch_sync.companies (
            id VARCHAR(255) PRIMARY KEY,
            app_id VARCHAR(100) NOT NULL DEFAULT 'bengkel-kim3',
            name VARCHAR(255) NOT NULL,
            phone VARCHAR(50),
            email VARCHAR(255),
            address TEXT,
            created_at TIMESTAMP DEFAULT NOW()
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_companies_app_id ON sch_sync.companies(app_id)",
        r#"
        CREATE TABLE IF NOT EXISTS sch_sync.refresh_tokens (
            id VARCHAR(255) PRIMARY KEY,
            app_id VARCHAR(100) NOT NULL DEFAULT 'bengkel-kim3',
            user_id VARCHAR(255) NOT NULL,
            token_hash TEXT NOT NULL,
            expires_at TIMESTAMP NOT NULL,
            revoked BOOLEAN DEFAULT FALSE,
            created_at TIMESTAMP DEFAULT NOW(),
            replaced_by VARCHAR(255),
            user_metadata TEXT
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_refresh_tokens_hash ON sch_sync.refresh_tokens(token_hash)",
        "CREATE INDEX IF NOT EXISTS idx_refresh_tokens_app_user ON sch_sync.refresh_tokens(app_id, user_id)",
        r#"
        CREATE TABLE IF NOT EXISTS api_scheduler_configs (
            id VARCHAR(255) PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            method VARCHAR(50) NOT NULL,
            url TEXT NOT NULL,
            query_params TEXT,
            headers TEXT,
            auth_type VARCHAR(100),
            auth_username VARCHAR(255),
            auth_password VARCHAR(255),
            auth_token TEXT,
            body_type VARCHAR(50),
            body_content TEXT,
            target_connection_id VARCHAR(255),
            target_table VARCHAR(255),
            kode_data VARCHAR(255),
            cron_expression VARCHAR(255),
            notification_channel_id TEXT,
            group_name VARCHAR(100) DEFAULT 'General',
            is_active BOOLEAN DEFAULT TRUE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            last_run_at TIMESTAMP,
            last_run_status VARCHAR(50),
            last_run_message TEXT
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS schedules (
            id VARCHAR(50) PRIMARY KEY,
            name VARCHAR(200) NOT NULL,
            source_connection_id VARCHAR(50) NOT NULL,
            target_connection_id VARCHAR(50) NOT NULL,
            source_table VARCHAR(200),
            target_table VARCHAR(200),
            cron_expression VARCHAR(100) NOT NULL,
            telegram_bot_token VARCHAR(255),
            telegram_chat_id VARCHAR(100),
            discord_webhook_url VARCHAR(500),
            telegram_channel_id VARCHAR(50),
            discord_channel_id VARCHAR(50),
            custom_query_source TEXT,
            custom_query_target TEXT,
            primary_keys VARCHAR(500),
            exclude_columns VARCHAR(500),
            sort_columns VARCHAR(500),
            mappings TEXT,
            save_full_data BOOLEAN DEFAULT FALSE,
            notify_only_on_diff BOOLEAN DEFAULT FALSE,
            disable_on_error BOOLEAN DEFAULT FALSE,
            is_active BOOLEAN DEFAULT TRUE,
            group_name VARCHAR(100) DEFAULT 'General',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            last_run TIMESTAMP
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS schedule_results (
            id VARCHAR(50) PRIMARY KEY,
            schedule_id VARCHAR(50) NOT NULL REFERENCES schedules(id) ON DELETE CASCADE,
            run_time TIMESTAMP NOT NULL,
            match_count INT DEFAULT 0,
            different_count INT DEFAULT 0,
            source_only_count INT DEFAULT 0,
            target_only_count INT DEFAULT 0,
            error_message TEXT,
            details TEXT
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS schedule_result_rows (
            id SERIAL PRIMARY KEY,
            result_id VARCHAR(50) NOT NULL REFERENCES schedule_results(id) ON DELETE CASCADE,
            row_key VARCHAR(255),
            status VARCHAR(50),
            data_json TEXT,
            table_name VARCHAR(200)
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS webhook_configs (
            id VARCHAR(255) PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            slug VARCHAR(255) NOT NULL UNIQUE,
            description TEXT,
            group_name VARCHAR(100) DEFAULT 'General',
            secret_header_name VARCHAR(255),
            secret_header_value TEXT,
            ip_allowlist TEXT,
            target_connection_id VARCHAR(255),
            target_table VARCHAR(255),
            kode_data VARCHAR(255) DEFAULT 'WEBHOOK',
            enable_enrichment BOOLEAN DEFAULT FALSE,
            enrichment_filter_status VARCHAR(100) DEFAULT 'READY_TO_SHIP',
            enrichment_target_connection_id VARCHAR(255),
            enrichment_target_table VARCHAR(255),
            enrichment_kode_data VARCHAR(255) DEFAULT 'GINEE_READY_TO_SHIP',
            enrichment_ginee_access_key VARCHAR(255),
            enrichment_ginee_secret_key VARCHAR(255),
            trigger_api_scheduler_id VARCHAR(255),
            trigger_filter_key VARCHAR(255) DEFAULT 'orderStatus',
            trigger_filter_value VARCHAR(255) DEFAULT 'READY_TO_SHIP',
            trigger_param_key VARCHAR(255) DEFAULT 'orderId',
            trigger_param_target VARCHAR(255) DEFAULT '{{orderId}}',
            trigger_filter_rules TEXT,
            trigger_param_mapping TEXT,
            notification_channel_id TEXT,
            is_active BOOLEAN DEFAULT TRUE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            last_triggered_at TIMESTAMP,
            last_status VARCHAR(50),
            last_message TEXT,
            total_requests BIGINT DEFAULT 0,
            success_count BIGINT DEFAULT 0,
            failure_count BIGINT DEFAULT 0
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS webhook_logs (
            id VARCHAR(255) PRIMARY KEY,
            webhook_id VARCHAR(255) NOT NULL,
            webhook_slug VARCHAR(255),
            received_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            source_ip VARCHAR(100),
            http_method VARCHAR(50),
            headers TEXT,
            payload TEXT,
            status VARCHAR(50),
            status_code INT,
            error_message TEXT,
            duration_ms BIGINT,
            target_table VARCHAR(255),
            rows_inserted INT DEFAULT 0
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_webhook_logs_wid ON webhook_logs(webhook_id, received_at DESC)",
        r#"
        CREATE TABLE IF NOT EXISTS telegram_bot_configs (
            id VARCHAR(255) PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            bot_token TEXT NOT NULL,
            bot_username VARCHAR(255),
            is_polling_active BOOLEAN DEFAULT TRUE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS telegram_contacts (
            id VARCHAR(255) PRIMARY KEY,
            bot_id VARCHAR(255) NOT NULL,
            chat_id VARCHAR(255) NOT NULL,
            phone_number VARCHAR(50),
            first_name VARCHAR(255),
            last_name VARCHAR(255),
            username VARCHAR(255),
            is_active BOOLEAN DEFAULT TRUE,
            registered_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT uq_telegram_contact_bot_chat UNIQUE (bot_id, chat_id)
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS telegram_logs (
            id VARCHAR(255) PRIMARY KEY,
            execution_id VARCHAR(255),
            schedule_id VARCHAR(255),
            schedule_name VARCHAR(255),
            bot_id VARCHAR(255),
            bot_name VARCHAR(255),
            trigger_type VARCHAR(50),
            total_rows INTEGER DEFAULT 0,
            messages_sent INTEGER DEFAULT 0,
            messages_failed INTEGER DEFAULT 0,
            status VARCHAR(50),
            details TEXT,
            recipient_name VARCHAR(255),
            recipient_phone VARCHAR(50),
            message_text TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS telegram_schedules (
            id VARCHAR(255) PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            bot_id VARCHAR(255) NOT NULL,
            connection_id VARCHAR(255) NOT NULL,
            sql_query TEXT NOT NULL,
            template_message TEXT NOT NULL,
            recipient_mode VARCHAR(50) NOT NULL,
            master_recipient_ids TEXT,
            phone_column_name VARCHAR(255),
            cron_expression VARCHAR(255),
            max_rows INTEGER DEFAULT 50,
            is_active BOOLEAN DEFAULT TRUE,
            schema_name VARCHAR(255),
            view_name VARCHAR(255),
            filter_schedule VARCHAR(50),
            filter_kode_notifikasi VARCHAR(255),
            filter_kode_cabang VARCHAR(255),
            group_name VARCHAR(255) DEFAULT 'General',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            last_run_at TIMESTAMP,
            last_run_status VARCHAR(50),
            last_run_message TEXT
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS telegram_watchers (
            id VARCHAR(255) PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            bot_id VARCHAR(255) NOT NULL,
            connection_id VARCHAR(255),
            watcher_type VARCHAR(50) NOT NULL DEFAULT 'POLLING_WATERMARK',
            sql_query TEXT,
            watermark_column VARCHAR(255) DEFAULT 'id',
            last_watermark VARCHAR(500),
            poll_interval_seconds INTEGER DEFAULT 5,
            flag_update_sql TEXT,
            pg_channel_name VARCHAR(255),
            template_message TEXT NOT NULL,
            recipient_mode VARCHAR(50) NOT NULL DEFAULT 'MASTER',
            master_recipient_ids TEXT,
            phone_column_name VARCHAR(255),
            is_active BOOLEAN DEFAULT TRUE,
            group_name VARCHAR(255) DEFAULT 'General',
            total_sent_count BIGINT DEFAULT 0,
            last_triggered_at TIMESTAMP,
            last_status VARCHAR(50),
            last_message TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS telegram_api_tokens (
            id VARCHAR(255) PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            token VARCHAR(255) UNIQUE NOT NULL,
            is_active BOOLEAN DEFAULT TRUE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            last_used_at TIMESTAMP
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS data_warehouse_pipelines (
            deploy_id VARCHAR(100) PRIMARY KEY,
            query TEXT,
            source_connection_id VARCHAR(50),
            target_table VARCHAR(200),
            target_connection_id VARCHAR(50),
            target_database VARCHAR(100),
            source_connection_ids TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS clickhouse_optimize_schedules (
            id VARCHAR(255) PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            connection_id VARCHAR(255),
            database_name VARCHAR(255) NOT NULL DEFAULT 'dw_erp',
            include_cdc_tables BOOLEAN NOT NULL DEFAULT TRUE,
            table_pattern VARCHAR(255),
            cron_expression VARCHAR(255) NOT NULL DEFAULT '0 0 3 1 */5 *',
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            last_run TIMESTAMP,
            last_status VARCHAR(50),
            last_summary TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS wal_alert_schedules (
            id VARCHAR(255) PRIMARY KEY,
            name VARCHAR(255) NOT NULL,
            connection_id VARCHAR(255),
            threshold_mb INT NOT NULL DEFAULT 500,
            cron_expression VARCHAR(255) NOT NULL DEFAULT '0 */10 * * * *',
            channel_ids TEXT,
            is_active BOOLEAN NOT NULL DEFAULT TRUE,
            last_run TIMESTAMP,
            last_status VARCHAR(50),
            last_alert_time TIMESTAMP,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS s3_sync_jobs (
            id VARCHAR(64) PRIMARY KEY,
            name VARCHAR(200) NOT NULL,
            profile_id VARCHAR(64) NOT NULL,
            bucket VARCHAR(255) NOT NULL,
            base_prefix TEXT NOT NULL DEFAULT '',
            ssh_host VARCHAR(255) NOT NULL,
            ssh_port INT NOT NULL DEFAULT 22,
            ssh_username VARCHAR(150) NOT NULL,
            ssh_password TEXT NOT NULL DEFAULT '',
            ssh_key_file TEXT NOT NULL DEFAULT '',
            source_path TEXT NOT NULL,
            allowed_extensions TEXT NOT NULL DEFAULT '',
            concurrency INT NOT NULL DEFAULT 6,
            overwrite BOOLEAN NOT NULL DEFAULT FALSE,
            cron_expression VARCHAR(120) NOT NULL DEFAULT '',
            is_active BOOLEAN NOT NULL DEFAULT FALSE,
            status VARCHAR(32) NOT NULL DEFAULT 'IDLE',
            total_files BIGINT NOT NULL DEFAULT 0,
            uploaded_count BIGINT NOT NULL DEFAULT 0,
            skipped_count BIGINT NOT NULL DEFAULT 0,
            failed_count BIGINT NOT NULL DEFAULT 0,
            last_message TEXT NOT NULL DEFAULT '',
            last_run_at TIMESTAMP,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
        r#"
        CREATE TABLE IF NOT EXISTS s3_sync_checkpoints (
            job_id VARCHAR(64) NOT NULL,
            rel_path TEXT NOT NULL,
            file_size BIGINT NOT NULL DEFAULT 0,
            mtime_sec BIGINT NOT NULL DEFAULT 0,
            s3_key TEXT NOT NULL DEFAULT '',
            status VARCHAR(16) NOT NULL DEFAULT 'PENDING',
            error_message TEXT NOT NULL DEFAULT '',
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (job_id, rel_path)
        )
        "#,
        "CREATE INDEX IF NOT EXISTS idx_s3_sync_cp_job_status ON s3_sync_checkpoints (job_id, status)",
        "ALTER TABLE telegram_contacts ADD COLUMN IF NOT EXISTS email VARCHAR(255)",
        "ALTER TABLE telegram_contacts ADD COLUMN IF NOT EXISTS email_verified BOOLEAN DEFAULT FALSE",
        "ALTER TABLE telegram_contacts ADD COLUMN IF NOT EXISTS email_otp VARCHAR(16)",
        "ALTER TABLE telegram_contacts ADD COLUMN IF NOT EXISTS email_otp_expires_at TIMESTAMP",
        "ALTER TABLE telegram_contacts ADD COLUMN IF NOT EXISTS email_otp_last_sent_at TIMESTAMP",
        "ALTER TABLE telegram_contacts ADD COLUMN IF NOT EXISTS email_otp_resend_count INT DEFAULT 0",
        "ALTER TABLE telegram_contacts ADD COLUMN IF NOT EXISTS email_otp_window_start TIMESTAMP",
        "ALTER TABLE telegram_contacts ADD COLUMN IF NOT EXISTS reg_state VARCHAR(64)",
        "ALTER TABLE telegram_contacts ADD COLUMN IF NOT EXISTS language VARCHAR(10) DEFAULT 'id'",
        "CREATE INDEX IF NOT EXISTS idx_telegram_contacts_bot_email ON telegram_contacts (bot_id, LOWER(email))",
        r#"
        CREATE TABLE IF NOT EXISTS telegram_interactive_messages (
            id VARCHAR(64) PRIMARY KEY,
            bot_id VARCHAR(255) NOT NULL,
            chat_id VARCHAR(255) NOT NULL,
            telegram_message_id BIGINT,
            recap_text TEXT NOT NULL,
            reply_markup_json TEXT NOT NULL,
            button_details_json TEXT NOT NULL,
            connection_id VARCHAR(255),
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
        "#,
        "ALTER TABLE telegram_interactive_messages ADD COLUMN IF NOT EXISTS connection_id VARCHAR(255)",
        r#"
        CREATE TABLE IF NOT EXISTS telegram_bot_commands (
            id VARCHAR(64) PRIMARY KEY,
            bot_id VARCHAR(255) NOT NULL,
            watcher_id VARCHAR(255),
            command VARCHAR(64) NOT NULL,
            description VARCHAR(255) NOT NULL,
            connection_id VARCHAR(255),
            sql_query TEXT NOT NULL,
            template_message TEXT DEFAULT '{{pesan}}',
            allowed_chat_ids TEXT,
            is_active BOOLEAN DEFAULT TRUE,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
            CONSTRAINT uq_telegram_bot_command UNIQUE (bot_id, command)
        )
        "#,
    ];

    for stmt in ddl_statements {
        sqlx::query(stmt).execute(pool).await?;
    }

    let _ = sqlx::query(
        "UPDATE s3_sync_jobs SET status = 'PAUSED', last_message = 'Server restarted; siap dilanjutkan.' WHERE status IN ('RUNNING', 'SCANNING')",
    )
    .execute(pool)
    .await;

    // Seed default telegram_api_tokens row if empty
    let tg_tok_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM telegram_api_tokens")
        .fetch_one(pool)
        .await
        .unwrap_or(0);
    if tg_tok_count == 0 {
        let tid = uuid::Uuid::new_v4().to_string();
        let tok = format!("dks_live_{}", uuid::Uuid::new_v4().to_string().replace('-', ""));
        let _ = sqlx::query(
            "INSERT INTO telegram_api_tokens (id, name, token, is_active) VALUES ($1, 'Default External Token', $2, TRUE)",
        )
        .bind(&tid)
        .bind(&tok)
        .execute(pool)
        .await;
    }

    // Seed default clickhouse_optimize_schedules row if empty
    let ch_opt_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM clickhouse_optimize_schedules")
            .fetch_one(pool)
            .await
            .unwrap_or(0);
    if ch_opt_count == 0 {
        let _ = sqlx::query(
            r#"
            INSERT INTO clickhouse_optimize_schedules
                (id, name, database_name, include_cdc_tables, cron_expression, is_active)
            VALUES
                ('default-ch-5month-optimize', 'All & CDC Version Cleanup (Every 5 Months @ 03:00 WIB)', 'dw_erp', TRUE, '0 0 3 1 */5 *', TRUE)
            ON CONFLICT (id) DO NOTHING
            "#,
        )
        .execute(pool)
        .await;
    }

    Ok(())
}
